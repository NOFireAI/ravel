//! `ravel-cli cluster status` (ADR-5647 decision 7): the library function on a
//! bucket real servers and seeded records share, and the built binary.

#![allow(clippy::expect_used, clippy::panic)]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::io::Write as _;
use std::net::SocketAddr;
use std::process::{Command, Output};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use prost::Message as _;
use ravel_cli::cluster::{
    self, KEY_FILE_HINT, Report, SECTION_UNREAD_EXIT, StatusOptions, cluster_status, exit_code,
    gateway_key, hash_tenant, render,
};
use ravel_commit::keys;
use ravel_commit::publish::{self, RetryPolicy};
use ravel_commit::record::{self, NewCommitRecord};
use ravel_fleet::claim::{
    Acquisition, ClaimConfig, ClaimListCaps, ClaimOwner, WorkIdentity, acquire,
    compaction_claim_key, mark_completed, renew,
};
use ravel_fleet::cluster_status::{
    ClaimRow, ClaimRowState, ClaimUnit, Claims, ClusterStatus, Gateway, GatewayState, Gateways,
    KeySource, MaintainWorker, MaintainWorkerState, MaintainWorkers, Ownership, OwnershipMembers,
    QueryWorker, QueryWorkerState, Reason, Responder, Section, TenantUnits, UnitRow, UnreadSignal,
    WorkerUnits,
};
use ravel_fleet::gateway_workers::{GatewayRecordKey, GatewayWorker, gateway_worker_key};
use ravel_fleet::query_workers::{QueryWorkers, RecordKeys, query_worker_key};
use ravel_fleet::record_auth::{RecordReject, RejectedRecord};
use ravel_fleet::worker_info::ProcessInfo;
use ravel_fleet::worker_set::{
    MaintainMembership, MaintainRecordKeys, WorkerSet, heartbeat_key, owner, unit_key,
};
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{AttrValue, LogRecord, RlogConfig, RlogWriter, stream_attrs_bytes};
use ravel_maintain::FixedClock;
use ravel_object_store::fault::{FaultKind, FaultPlan, FaultStore, Op, Rule, ScriptedFault};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, MultipartUpload, ObjectMeta,
    ObjectStoreBackend, PageToken, PutOptions, PutOutcome, StoreError, StoreMetrics, list_all,
};
use ravel_proto::sys::v1::{GatewayHeartbeat, WorkerHeartbeat, WorkerInfo};
use ravel_segment::{IngestBounds, SegmentIdentity, SegmentWriter, SeriesInput};
use ravel_server::config::DistribSettings;
use ravel_server::{Mode, Running, ServerConfig};
use ravel_types::logstream::log_stream_id;
use ravel_types::{
    ConfiguredScheme, Label, LabelSet, METRIC_NAME_LABEL, Sample, SeriesId, Signal, TenantHash,
    TenantHashScheme, TenantId,
};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use uuid::Uuid;

#[path = "../../ravel-server/tests/support/clock.rs"]
mod clock;
#[path = "../../ravel-server/tests/support/fragment_pem.rs"]
mod fragment_pem;

use clock::{SteppedClock, T0_NS};

const MAINTAIN: &str = "sys/maintain/workers/";
const QUERY: &str = "sys/query/workers/";
const GATEWAY: &str = "sys/gateway/workers/";
const CLAIMS: &str = "sys/maintain/claims/compaction/";

const NS_PER_SEC: i64 = 1_000_000_000;
const NS_PER_MIN: i64 = 60 * NS_PER_SEC;
const NS_PER_HOUR: i64 = 60 * NS_PER_MIN;
/// The ingest hour of [`T0`].
const HOUR: u32 = 500_000;
/// Half past an hour, so an hour bucket rounded the wrong way is another one.
const T0: i64 = HOUR as i64 * NS_PER_HOUR + 30 * NS_PER_MIN;
/// The window of a 60 s heartbeat and a factor of 3.
const WINDOW_NS: i64 = 3 * NS_PER_MIN;
/// The signals the maintenance loop walks, in its order.
const SIGNALS: [Signal; 3] = [Signal::Metrics, Signal::Logs, Signal::Spans];

fn id(n: u128) -> Uuid {
    Uuid::from_u128(n)
}

fn maintain_keys(byte: u8) -> MaintainRecordKeys {
    MaintainRecordKeys::from_file_keys(&[[byte; 32]]).expect("one key")
}

fn query_keys(byte: u8) -> RecordKeys {
    RecordKeys::from_file_keys(&[[byte; 32]]).expect("one key")
}

/// A key file whose one key is `byte` 32 times.
fn key_file(byte: u8) -> tempfile::NamedTempFile {
    let mut file = tempfile::NamedTempFile::new().expect("temp file");
    writeln!(file, "# cluster status test\n{}", hex::encode([byte; 32])).expect("write key file");
    file
}

fn set_clock(store: &MemoryStore, now_ns: i64) {
    store.set_clock_ms(u64::try_from(now_ns / 1_000_000).expect("after 1970"));
}

/// A maintain record under key `key_byte`, stamped `stamp_age` before [`T0`] in
/// an object last written `object_age` before it.
async fn beat(store: &MemoryStore, n: u128, key_byte: u8, stamp_age: i64, object_age: i64) {
    set_clock(store, T0 - object_age);
    WorkerSet::with_defaults(T0 - 2 * NS_PER_HOUR)
        .with_process_id(id(n))
        .write_heartbeat(
            store,
            &MaintainMembership::new(maintain_keys(key_byte)),
            T0 - stamp_age,
        )
        .await
        .expect("write a heartbeat");
    set_clock(store, T0);
}

/// A query worker record written at `age` before [`T0`]; its id.
async fn query_beat(store: &MemoryStore, key_byte: u8, age: i64) -> QueryWorkers {
    let worker = QueryWorkers::with_defaults("10.0.0.1:9443", 3, query_keys(key_byte));
    set_clock(store, T0 - age);
    worker
        .write_heartbeat(store, T0 - age)
        .await
        .expect("write a query heartbeat");
    set_clock(store, T0);
    worker
}

/// The writer of gateway process `n`'s record, which reports `address`, under
/// the deployment key `key_byte` 32 times or under none.
fn gateway(n: u128, key_byte: Option<u8>, address: &str) -> GatewayWorker {
    GatewayWorker::new(
        id(n),
        ProcessInfo {
            build_version: "0.42.0".to_string(),
            mode: "gateway".to_string(),
            advertised_address: address.to_string(),
        },
        T0 - 2 * NS_PER_HOUR,
        key_byte.map(|byte| GatewayRecordKey::from_deployment_key(&[byte; 32])),
    )
    .expect("inside the caps")
}

/// Write gateway `n`'s record under key `key_byte`, stamped `stamp_age` before
/// [`T0`] in an object last written `object_age` before it.
async fn gateway_beat(
    store: &MemoryStore,
    n: u128,
    key_byte: Option<u8>,
    stamp_age: i64,
    object_age: i64,
) {
    set_clock(store, T0 - object_age);
    gateway(n, key_byte, "")
        .write_heartbeat(store, T0 - stamp_age)
        .await
        .expect("write a gateway heartbeat");
    set_clock(store, T0);
}

/// A file with the deployment key `byte` 32 times, as `--tenant-hash-key-file`
/// takes it.
fn deployment_key_file(byte: u8) -> tempfile::NamedTempFile {
    let file = tempfile::NamedTempFile::new().expect("temp file");
    std::fs::write(file.path(), hex::encode([byte; 32])).expect("write a deployment key");
    file
}

/// The options of a run with `--tenant-hash-key-file` naming `file`.
fn with_deployment_key(file: &tempfile::NamedTempFile) -> StatusOptions {
    let configured = ravel_cli::tenancy::configured_scheme_from_flags(Some(file.path()), false)
        .expect("a deployment key file");
    StatusOptions {
        gateway_key: gateway_key(&configured),
        ..StatusOptions::default()
    }
}

/// Take the claim on `unit` for process `n`, `age` before [`T0`].
async fn claim(store: &MemoryStore, unit: WorkIdentity, n: u128, age: i64) -> Acquisition {
    set_clock(store, T0 - age);
    let taken = acquire(
        store,
        &unit,
        &ClaimOwner::new(id(n), id(n + 100), T0 - age),
        &ClaimConfig::default(),
    )
    .await
    .expect("acquire");
    set_clock(store, T0);
    assert!(matches!(taken, Acquisition::Acquired { .. }), "{taken:?}");
    taken
}

async fn provision(store: &dyn ObjectStoreBackend, tenant: &TenantHash, signal: Signal, n: u32) {
    ravel_catalog::validate_or_adopt(
        store,
        tenant,
        signal,
        n,
        T0,
        ravel_catalog::AbsentPolicy::CreateFromConfig,
    )
    .await
    .expect("provision");
}

async fn run(store: &dyn ObjectStoreBackend, options: &StatusOptions) -> Report {
    cluster_status(store, &FixedClock::new(T0), options).await
}

fn ok<T: Debug>(section: &Section<T>) -> &T {
    match section {
        Section::Ok { content, .. } => content,
        other => panic!("not ok: {other:#?}"),
    }
}

fn unavailable<T>(reason: Reason) -> Section<T> {
    Section::Unavailable {
        reason,
        error: None,
    }
}

/// The error of a section that must be `unavailable` with `store_error`.
fn unread<T: Debug>(section: &Section<T>) -> &str {
    match section {
        Section::Unavailable {
            reason: Reason::StoreError,
            error: Some(error),
        } => error,
        other => panic!("not store_error: {other:#?}"),
    }
}

async fn all_keys(store: &dyn ObjectStoreBackend) -> BTreeSet<String> {
    list_all(store, "")
        .await
        .expect("list the bucket")
        .into_iter()
        .map(|meta| meta.key)
        .collect()
}

/// Records every request, then passes it on.
struct Recorder<S> {
    inner: S,
    log: Mutex<Vec<(&'static str, String)>>,
}

impl<S> Recorder<S> {
    fn new(inner: S) -> Self {
        Recorder {
            inner,
            log: Mutex::default(),
        }
    }

    fn note(&self, op: &'static str, key: &str) {
        self.log.lock().expect("log").push((op, key.to_string()));
    }

    /// How often each `(operation, key or prefix)` was requested.
    fn counts(&self) -> BTreeMap<(&'static str, String), usize> {
        let mut counts = BTreeMap::new();
        for request in self.log.lock().expect("log").iter() {
            *counts.entry(request.clone()).or_default() += 1;
        }
        counts
    }
}

#[async_trait]
impl<S: ObjectStoreBackend> ObjectStoreBackend for Recorder<S> {
    async fn put(&self, k: &str, d: Bytes, o: PutOptions) -> Result<PutOutcome, StoreError> {
        self.note("PUT", k);
        self.inner.put(k, d, o).await
    }
    async fn get(&self, k: &str, r: GetRange) -> Result<GetOutcome, StoreError> {
        self.note("GET", k);
        self.inner.get(k, r).await
    }
    async fn put_multipart<'a>(
        &'a self,
        k: &str,
    ) -> Result<Box<dyn MultipartUpload + 'a>, StoreError> {
        self.note("PUT", k);
        self.inner.put_multipart(k).await
    }
    async fn head(&self, k: &str) -> Result<ObjectMeta, StoreError> {
        self.note("HEAD", k);
        self.inner.head(k).await
    }
    async fn list(&self, p: &str, t: Option<PageToken>) -> Result<ListPage, StoreError> {
        self.note("LIST", p);
        self.inner.list(p, t).await
    }
    async fn list_after(
        &self,
        p: &str,
        start_after: Option<&str>,
        t: Option<PageToken>,
    ) -> Result<ListPage, StoreError> {
        self.note("LIST", p);
        self.inner.list_after(p, start_after, t).await
    }
    async fn list_delimited(&self, p: &str) -> Result<DelimitedList, StoreError> {
        self.note("LIST", p);
        self.inner.list_delimited(p).await
    }
    async fn delete(&self, k: &str) -> Result<(), StoreError> {
        self.note("DELETE", k);
        self.inner.delete(k).await
    }
    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }
}

fn counts(expected: &[(&'static str, String, usize)]) -> BTreeMap<(&'static str, String), usize> {
    expected
        .iter()
        .map(|(op, key, n)| ((*op, key.clone()), *n))
        .collect()
}

// ---------------------------------------------------------------------------
// Beside real servers
// ---------------------------------------------------------------------------

const SHARDS: u32 = 8;
/// Short, so that two servers see each other soon. A server's own liveness
/// window is three of these and not configurable; [`settled`] polls past a
/// stall that is longer, and the command runs with [`WINDOW_NS`] instead.
const HEARTBEAT: Duration = Duration::from_secs(2);

/// A server whose only periodic work is the maintenance loop, on a 1 s cycle.
fn server_config(mode: Mode, worker_record_keys: Option<MaintainRecordKeys>) -> ServerConfig {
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
        shard_count: SHARDS,
        tenant_resolver: ravel_server::tenant::build_resolver(Default::default(), false),
        mtls_listener: None,
        fold_tenants: Vec::new(),
        fold: ravel_server::FoldTaskConfig {
            enabled: false,
            ..Default::default()
        },
        maintain: ravel_server::MaintenanceTaskConfig {
            enabled: true,
            interval: Duration::from_secs(1),
            shard_count: SHARDS,
            heartbeat_interval: HEARTBEAT,
            worker_record_keys,
            ..Default::default()
        },
        alerting: Default::default(),
        oidc_refresh: None,
        otap: false,
        otap_max_decoded_batch_bytes: ravel_server::config::DEFAULT_OTAP_MAX_DECODED_BATCH_BYTES,
        metrics_tenant_labels: false,
        limits: Default::default(),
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

async fn start(config: ServerConfig, store: &Arc<MemoryStore>) -> Running {
    let backend: Arc<dyn ObjectStoreBackend> = store.clone();
    ravel_server::start_with_admin_listener(
        config,
        backend.clone(),
        backend,
        Arc::new(StoreMetrics::default()),
        None,
        "127.0.0.1:0".parse().expect("loopback"),
    )
    .await
    .expect("server starts")
}

/// `GET /api/v1/admin/cluster` for one tenant's rows.
async fn route(address: SocketAddr, tenant: &TenantHash) -> ClusterStatus {
    let mut stream = tokio::net::TcpStream::connect(address)
        .await
        .expect("connect");
    let request = format!(
        "GET /api/v1/admin/cluster?tenant_hash={} HTTP/1.1\r\nHost: test\r\n\
         Connection: close\r\n\r\n",
        tenant.to_hex()
    );
    stream.write_all(request.as_bytes()).await.expect("send");
    let mut answer = Vec::new();
    stream.read_to_end(&mut answer).await.expect("receive");
    let end = answer
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .expect("a header block");
    let head = String::from_utf8_lossy(&answer[..end]).to_lowercase();
    assert!(head.starts_with("http/1.1 200"), "{head}");
    assert!(!head.contains("transfer-encoding"), "{head}");
    serde_json::from_slice(&answer[end + 4..]).expect("the answer decodes")
}

/// Poll the route until it lists `members` live workers and an enumeration, for
/// up to 2 min.
async fn settled(running: &Running, tenant: &TenantHash, members: usize) -> ClusterStatus {
    let address = running.admin_addr.expect("an admin listener");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(120);
    loop {
        let status = route(address, tenant).await;
        if let (Section::Ok { content, .. }, Section::Ok { .. }) =
            (&status.maintain_workers, &status.ownership)
            && live_ids(content).len() == members
        {
            return status;
        }
        assert!(tokio::time::Instant::now() < deadline, "last: {status:#?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn live_ids(workers: &MaintainWorkers) -> Vec<Uuid> {
    workers
        .workers
        .iter()
        .filter(|worker| worker.state == MaintainWorkerState::Live)
        .map(|worker| worker.id)
        .collect()
}

async fn registered(store: &MemoryStore) -> Vec<Uuid> {
    list_all(store, MAINTAIN)
        .await
        .expect("list the registry")
        .iter()
        .map(|meta| meta.key[MAINTAIN.len()..].parse().expect("a uuid key"))
        .collect()
}

/// One metrics object and its commit record in shard 0, so that discovery finds
/// the tenant. Its hour has not ended, so nothing compacts it.
async fn publish_segment(store: &MemoryStore, tenant: &TenantId, hour: u32) {
    let tenant_hash = tenant.hash();
    let writer_id = id(7);
    let at = i64::from(hour) * NS_PER_HOUR;
    let labels = LabelSet::new(vec![Label {
        name: METRIC_NAME_LABEL.to_string(),
        value: "cpu".to_string(),
    }])
    .expect("labels");
    let written = SegmentWriter::write(
        vec![SeriesInput {
            series_id: SeriesId::compute(tenant, "cpu", &labels).expect("series id"),
            labels,
            samples: vec![Sample {
                ts_ns: at,
                value: 1.0,
            }],
        }],
        SegmentIdentity {
            tenant_hash: tenant_hash.0,
            shard: 0,
            writer_id: writer_id.to_string(),
            writer_epoch: 1,
            writer_seq: 1,
        },
        IngestBounds {
            min_ingest_ts_ns: at,
            max_ingest_ts_ns: at,
        },
    )
    .expect("write segment");
    let commit = record::build(NewCommitRecord {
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
        min_ingest_ts_ns: at,
        max_ingest_ts_ns: at,
        segment_format_version: 1,
        created_unix_ns: at,
        ingest_hour_bucket: hour,
    })
    .expect("valid record");
    publish_record(store, &commit, written.bytes).await;
}

/// One log object and its commit record in shard 0, in the same hour.
async fn publish_log_object(store: &MemoryStore, tenant: &TenantId, hour: u32) {
    let tenant_hash = tenant.hash();
    let writer_id = id(11);
    let at = i64::from(hour) * NS_PER_HOUR;
    let resource = vec![(
        "service.name".to_string(),
        AttrValue::Str("api".to_string()),
    )];
    let mut writer = RlogWriter::new(
        RlogConfig::default(),
        ObjectIdentity {
            tenant_hash: tenant_hash.0,
            shard: 0,
            writer_id: writer_id.into_bytes(),
            writer_epoch: 1,
            writer_seq: 1,
        },
    );
    writer
        .push(LogRecord {
            stream_id: log_stream_id(&resource, "scope", "1.0", &[]),
            stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
            ts_ns: at,
            observed_ts_ns: at,
            severity_num: 9,
            severity_text: "INFO".to_string(),
            body: "one".to_string(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: Vec::new(),
        })
        .expect("push log record");
    let bytes = writer.finish().expect("finish log object");
    let commit = record::build(NewCommitRecord {
        tenant_hash,
        signal: Signal::Logs,
        shard: 0,
        writer_id,
        writer_epoch: 1,
        writer_seq: 1,
        object_size: bytes.len() as u64,
        content_hash: *blake3::hash(&bytes).as_bytes(),
        sample_count: 1,
        series_count: 1,
        min_event_ts_ns: at,
        max_event_ts_ns: at,
        min_ingest_ts_ns: at,
        max_ingest_ts_ns: at,
        segment_format_version: u32::from(ravel_ingest::LOG_SEGMENT_FORMAT_VERSION),
        created_unix_ns: at,
        ingest_hour_bucket: hour,
    })
    .expect("valid record");
    publish_record(store, &commit, Bytes::from(bytes)).await;
}

async fn publish_record(
    store: &MemoryStore,
    commit: &ravel_proto::commit::v1::CommitRecord,
    data: Bytes,
) {
    store
        .put(
            &keys::reconstruct_data_key(commit).expect("data key"),
            data,
            PutOptions::default(),
        )
        .await
        .expect("put data object");
    publish::publish(store, commit, &RetryPolicy::default())
        .await
        .expect("publish");
}

/// `section` as JSON without `fields`, at the top and in every worker row.
fn without(section: &impl serde::Serialize, fields: &[&str]) -> Value {
    let mut value = serde_json::to_value(section).expect("serialize");
    let strip = |object: &mut Value| {
        let object = object.as_object_mut().expect("an object");
        for field in fields {
            object.remove(*field);
        }
    };
    strip(&mut value);
    for worker in value["workers"].as_array_mut().expect("worker rows") {
        strip(worker);
    }
    value
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cluster_status_matches_two_running_servers() {
    let store = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("two-servers");
    let hash = tenant.hash();
    let now = ravel_cli::now_ns().expect("clock");
    let hour = u32::try_from(now / NS_PER_HOUR).expect("an hour") + 1;
    publish_segment(&store, &tenant, hour).await;
    publish_log_object(&store, &tenant, hour).await;
    // The loop records the shard count of the two signals with data. A signal
    // with none has no record until its first write, and the bucket then does
    // not hold the count the servers assume for it.
    provision(store.as_ref(), &hash, Signal::Spans, SHARDS).await;

    let a = start(
        server_config(Mode::Maintain, Some(maintain_keys(1))),
        &store,
    )
    .await;
    let b = start(
        server_config(Mode::Maintain, Some(maintain_keys(1))),
        &store,
    )
    .await;
    let from_a = settled(&a, &hash, 2).await;
    let from_b = settled(&b, &hash, 2).await;

    let file = key_file(1);
    let options = StatusOptions {
        tenant: Some(Ok(hash)),
        maintain_keys: cluster::load_maintain_keys(Some(file.path())).expect("key file"),
        maintain_window_ns: WINDOW_NS,
        ..StatusOptions::default()
    };
    let recorder = Recorder::new(store.clone());
    let clock = FixedClock::new(ravel_cli::now_ns().expect("clock"));
    let report = cluster_status(&recorder, &clock, &options).await;

    let mut out = Vec::new();
    ravel_cli::agents::emit(&mut out, true, &report.status, |_| render(&report)).expect("emit");
    let status: ClusterStatus = serde_json::from_slice(&out).expect("--json is a ClusterStatus");
    assert_eq!(status, report.status);
    assert_eq!(exit_code(&status), 0);

    // The two servers and nothing else: the command is not a member.
    let ids = registered(&store).await;
    assert_eq!(ids.len(), 2);
    assert_eq!(
        ids.iter().copied().collect::<BTreeSet<_>>(),
        BTreeSet::from([ok(&from_a.responder).id, ok(&from_b.responder).id])
    );
    let workers = ok(&status.maintain_workers);
    assert_eq!(live_ids(workers), ids);
    assert_eq!(workers.workers.len(), 2);
    assert_eq!(workers.key_source, KeySource::File);
    assert_eq!(status.responder, unavailable(Reason::NoServer));

    let mut expected = Vec::new();
    for signal in SIGNALS {
        for shard in 0..SHARDS {
            expected.push(UnitRow {
                signal,
                shard: Some(shard),
                owner: owner(&unit_key(&hash, signal, shard), &ids),
                not_enumerated: false,
            });
        }
    }
    let expected = TenantUnits {
        tenant_hash: hash,
        unknown_tenant: false,
        units: expected,
    };
    let ownership = ok(&status.ownership);
    assert_eq!(ownership.tenant.as_ref(), Some(&expected));

    // Differ by design: the time of the read and every age, and the heartbeat
    // time, which a server gives for itself as the time of its read and which
    // moves on between two reads. The responder and the discovery cycle are the
    // server's own, and so is its liveness window, which is pinned beside the
    // command's.
    let by_design = [
        "read_unix_ns",
        "age_ns",
        "heartbeat_unix_ns",
        "liveness_window_ns",
    ];
    assert_eq!(workers.liveness_window_ns, WINDOW_NS);
    for from_server in [&from_a, &from_b] {
        assert_eq!(
            ok(&from_server.maintain_workers).liveness_window_ns,
            6 * NS_PER_SEC
        );
        assert_eq!(
            without(&status.maintain_workers, &by_design),
            without(&from_server.maintain_workers, &by_design)
        );
        let theirs = ok(&from_server.ownership);
        assert_eq!(ownership.tenant, theirs.tenant);
        assert_eq!(ownership.share, theirs.share);
        assert_eq!(ownership.members, theirs.members);
        assert_eq!(ownership.scope, theirs.scope);
        assert_eq!(
            from_server.gateways,
            unavailable(Reason::AdminRoleOnly),
            "the command alone reads this registry"
        );
    }
    assert_eq!(
        *ok(&status.gateways),
        Gateways {
            liveness_window_ns: WINDOW_NS,
            workers: vec![],
            rejects: vec![],
        },
        "a maintaining process writes no gateway record"
    );

    // With no server left to write, the bucket is the same before and after.
    a.shutdown().await.expect("clean shutdown");
    b.shutdown().await.expect("clean shutdown");
    let before = all_keys(store.as_ref()).await;
    cluster_status(&recorder, &clock, &options).await;
    assert_eq!(all_keys(store.as_ref()).await, before);
    let operations: BTreeSet<_> = recorder.counts().into_keys().map(|(op, _)| op).collect();
    assert_eq!(operations, BTreeSet::from(["GET", "LIST"]));
}

/// The command reads what a maintaining process and a query worker wrote about
/// themselves, and gives the values the route of a third process gives.
#[tokio::test]
async fn the_command_shows_what_running_processes_wrote_about_themselves() {
    let store = Arc::new(MemoryStore::new());
    let clock = SteppedClock::new(&store);
    let described = |mode, keys, address: &str| {
        let mut config = clock.drive(server_config(mode, keys));
        config.maintain.advertised_address = Some(address.to_string());
        config
    };
    let distrib = || DistribSettings {
        fragment_keys: vec![[2; 32]],
        sql_ticket_keys: Some(vec![[3; 32]]),
        max_inflight_fragments: 32,
        max_inflight_federated_resolves: 8,
        thresholds: Default::default(),
        fragment_listener: fragment_pem::listener_settings(),
        advertise_endpoint: None,
    };
    let nobody = TenantId::new("nobody").hash();
    let answer = async |server: &Running, ready: fn(&ClusterStatus, i64) -> bool| {
        for _ in 0..3_000 {
            let status = route(server.admin_addr.expect("bound"), &nobody).await;
            if ready(&status, clock.now_ns()) {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the registries were not read in 3000 polls");
    };
    fn read_at<T>(section: &Section<T>, now: i64) -> bool {
        matches!(section, Section::Ok { read_unix_ns, .. } if *read_unix_ns == now)
    }
    let maintain_read = |status: &ClusterStatus, now| read_at(&status.maintain_workers, now);
    let query_read = |status: &ClusterStatus, now| read_at(&status.query_workers, now);

    let keys = || Some(maintain_keys(1));
    let maintaining = start(described(Mode::Maintain, keys(), "node-a:4320"), &store).await;
    let maintain_id = ok(&answer(&maintaining, maintain_read).await.responder).id;
    let mut config = described(Mode::Query, None, "node-q:4320");
    config.distrib = Some(distrib());
    let querying = start(config, &store).await;
    answer(&querying, query_read).await;
    // The query worker beats again a minute after it started.
    clock.advance(&store, Duration::from_secs(60)).await;
    let now = clock.now_ns();
    let status = answer(&querying, query_read).await;
    let query_id = ok(&status.responder).query_worker_id.expect("an id");

    let row = |verified| MaintainWorker {
        id: maintain_id,
        state: MaintainWorkerState::Live,
        verified,
        started_unix_ns: Some(T0_NS),
        heartbeat_unix_ns: Some(T0_NS),
        last_modified_unix_ns: None,
        age_ns: Some(NS_PER_MIN),
        version: Some(ravel_server_version()),
        mode: Some("maintain".to_string()),
        advertised_address: Some("node-a:4320".to_string()),
        info_rejected: false,
    };
    let query_row = |verified| QueryWorker {
        id: query_id,
        state: QueryWorkerState::Live,
        verified,
        fragment_endpoint: Some(querying.fragment_addr.expect("bound").to_string()),
        protocol_version: Some(ravel_query::distrib::codec::PROTOCOL_VERSION),
        started_unix_ns: Some(T0_NS),
        heartbeat_unix_ns: Some(now),
        last_modified_unix_ns: None,
        age_ns: Some(0),
        version: Some(ravel_server_version()),
        mode: Some("query".to_string()),
        info_rejected: false,
    };
    let (maintain_file, query_file) = (key_file(1), key_file(2));
    let with_keys = StatusOptions {
        maintain_keys: cluster::load_maintain_keys(Some(maintain_file.path())).expect("key file"),
        query_keys: cluster::load_query_keys(Some(query_file.path())).expect("key file"),
        ..StatusOptions::default()
    };
    for (options, verified) in [(with_keys, true), (StatusOptions::default(), false)] {
        let recorder = Recorder::new(store.clone());
        let report = cluster_status(&recorder, &FixedClock::new(now), &options).await;
        assert_eq!(
            ok(&report.status.maintain_workers).workers,
            [row(verified)],
            "verified={verified}"
        );
        assert_eq!(
            ok(&report.status.query_workers).workers,
            [query_row(verified)],
            "verified={verified}"
        );
        // The block costs no request.
        assert_eq!(
            recorder.counts(),
            counts(&[
                ("LIST", MAINTAIN.to_string(), 1),
                ("GET", heartbeat_key(&maintain_id), 1),
                ("LIST", QUERY.to_string(), 1),
                ("GET", query_worker_key(&query_id.to_string()), 1),
                ("LIST", GATEWAY.to_string(), 1),
                ("LIST", CLAIMS.to_string(), 1),
            ])
        );
    }

    // A third process that reads both registries gives the same two rows.
    let mut config = described(Mode::All, keys(), "node-b:4320");
    config.distrib = Some(distrib());
    let asked = start(config, &store).await;
    let status = answer(&asked, |status, now| {
        read_at(&status.maintain_workers, now) && read_at(&status.query_workers, now)
    })
    .await;
    assert!(
        ok(&status.maintain_workers).workers.contains(&row(true)),
        "{status:#?}"
    );
    assert!(
        ok(&status.query_workers).workers.contains(&query_row(true)),
        "{status:#?}"
    );
    for server in [asked, querying, maintaining] {
        server.shutdown().await.expect("clean shutdown");
    }
}

/// A started gateway on a keyed bucket is a row with the values its own route
/// reports, as verified as the command's key makes it, and `drained` once it
/// stopped.
#[tokio::test]
async fn cluster_status_lists_a_gateway_with_its_version_and_verification() {
    let store = Arc::new(MemoryStore::new());
    let clock = SteppedClock::new(&store);
    let mut config = clock.drive(server_config(Mode::Gateway, None));
    config.maintain.advertised_address = Some("gateway-0.internal:4320".to_string());
    config.deployment_key = Some(Box::new([9; 32]));
    let running = start(config, &store).await;
    // The second heartbeat comes a minute after the start, so that the start
    // time and the heartbeat time differ.
    let beaten = async |at: i64| {
        for _ in 0..3_000 {
            for meta in list_all(store.as_ref(), GATEWAY).await.expect("list") {
                let got = store.get(&meta.key, GetRange::Full).await.expect("get");
                let record = GatewayHeartbeat::decode(got.data).expect("decodes");
                if record.heartbeat_unix_ns == at {
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("no gateway record stamped {at} in 3000 polls");
    };
    beaten(T0_NS).await;
    clock.advance(&store, Duration::from_secs(60)).await;
    beaten(T0_NS + NS_PER_MIN).await;

    let nobody = TenantId::new("nobody").hash();
    let answer = route(running.admin_addr.expect("bound"), &nobody).await;
    assert_eq!(answer.gateways, unavailable(Reason::AdminRoleOnly));
    let process: Responder = ok(&answer.responder).clone();
    assert_eq!(process.mode, "gateway");
    assert_eq!(process.version, ravel_server_version());
    assert_eq!(process.started_unix_ns, T0_NS);
    assert_eq!(
        process.advertised_address.as_deref(),
        Some("gateway-0.internal:4320")
    );
    let live = Gateway {
        id: process.id,
        state: GatewayState::Live,
        verified: true,
        started_unix_ns: Some(process.started_unix_ns),
        heartbeat_unix_ns: Some(T0_NS + NS_PER_MIN),
        last_modified_unix_ns: None,
        age_ns: Some(5 * NS_PER_SEC),
        version: Some(process.version),
        mode: Some(process.mode),
        advertised_address: process.advertised_address,
        info_rejected: false,
    };
    let drained = Gateway {
        state: GatewayState::Drained,
        heartbeat_unix_ns: None,
        age_ns: None,
        ..live.clone()
    };

    let file = deployment_key_file(9);
    let keyed = with_deployment_key(&file);
    let now = FixedClock::new(T0_NS + NS_PER_MIN + 5 * NS_PER_SEC);
    let shown = async |expected: &Gateway| {
        for (options, verified) in [(&keyed, true), (&StatusOptions::default(), false)] {
            let report = cluster_status(store.as_ref(), &now, options).await;
            let row = Gateway {
                verified,
                ..expected.clone()
            };
            assert_eq!(
                *ok(&report.status.gateways),
                Gateways {
                    liveness_window_ns: WINDOW_NS,
                    workers: vec![row],
                    rejects: vec![],
                },
                "verified={verified}"
            );
            assert_eq!(exit_code(&report.status), 0);
            let note = "  no --tenant-hash-key-file was given: every record below is unverified\n";
            assert_eq!(render(&report).contains(note), !verified);
        }
    };
    shown(&live).await;
    running.shutdown().await.expect("clean shutdown");
    shown(&drained).await;
}

/// The version the servers of this test report: every crate of the workspace
/// has one version.
fn ravel_server_version() -> String {
    env!("CARGO_PKG_VERSION").to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_keyless_mode_all_server_is_bad_mac_with_a_key_and_unverified_without() {
    let store = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("keyless");
    provision(store.as_ref(), &tenant.hash(), Signal::Logs, 1).await;
    let running = start(server_config(Mode::All, None), &store).await;
    let own = ok(&settled(&running, &tenant.hash(), 1).await.responder).id;
    assert_eq!(registered(&store).await, [own]);

    let clock = FixedClock::new(ravel_cli::now_ns().expect("clock"));
    let with_key = StatusOptions {
        maintain_keys: Some(maintain_keys(1)),
        ..StatusOptions::default()
    };
    let report = cluster_status(store.as_ref(), &clock, &with_key).await;
    let workers = ok(&report.status.maintain_workers);
    assert_eq!(workers.workers, []);
    assert_eq!(
        workers.rejects,
        [RejectedRecord {
            key: heartbeat_key(&own),
            reason: RecordReject::BadMac,
        }]
    );
    assert_eq!(workers.hint.as_deref(), Some(KEY_FILE_HINT));

    let report = cluster_status(store.as_ref(), &clock, &StatusOptions::default()).await;
    let workers = ok(&report.status.maintain_workers);
    let rows: Vec<_> = workers
        .workers
        .iter()
        .map(|worker| (worker.id, worker.state, worker.verified))
        .collect();
    assert_eq!(rows, [(own, MaintainWorkerState::Live, false)]);
    assert_eq!(workers.rejects, []);
    assert_eq!(workers.hint, None);
    running.shutdown().await.expect("clean shutdown");
}

// ---------------------------------------------------------------------------
// Registries
// ---------------------------------------------------------------------------

#[tokio::test]
async fn cluster_status_without_a_key_reports_unverified_not_bad_mac() {
    let store = MemoryStore::new();
    beat(&store, 1, 1, 0, 0).await;
    beat(&store, 2, 1, NS_PER_SEC, 0).await;
    let worker = query_beat(&store, 1, 0).await.process_id();

    let report = run(&store, &StatusOptions::default()).await;
    let row = |n, age_ns| MaintainWorker {
        id: id(n),
        state: MaintainWorkerState::Live,
        verified: false,
        started_unix_ns: Some(T0 - 2 * NS_PER_HOUR),
        heartbeat_unix_ns: Some(T0 - age_ns),
        last_modified_unix_ns: None,
        age_ns: Some(age_ns),
        version: None,
        mode: None,
        advertised_address: None,
        info_rejected: false,
    };
    assert_eq!(
        report.status.maintain_workers,
        Section::Ok {
            read_unix_ns: T0,
            age_ns: 0,
            content: MaintainWorkers {
                key_source: KeySource::None,
                hint: None,
                liveness_window_ns: WINDOW_NS,
                workers: vec![row(1, 0), row(2, NS_PER_SEC)],
                rejects: vec![],
            },
        }
    );
    let query = ok(&report.status.query_workers);
    assert_eq!(
        query.workers,
        [QueryWorker {
            id: worker,
            state: QueryWorkerState::Live,
            verified: false,
            fragment_endpoint: Some("10.0.0.1:9443".to_string()),
            protocol_version: Some(3),
            started_unix_ns: None,
            heartbeat_unix_ns: Some(T0),
            last_modified_unix_ns: None,
            age_ns: Some(0),
            version: None,
            mode: None,
            info_rejected: false,
        }]
    );
    assert_eq!(query.rejects, []);

    let (maintain_file, query_file) = (key_file(9), key_file(9));
    let other = StatusOptions {
        maintain_keys: cluster::load_maintain_keys(Some(maintain_file.path())).expect("key file"),
        query_keys: cluster::load_query_keys(Some(query_file.path())).expect("key file"),
        ..StatusOptions::default()
    };
    let report = run(&store, &other).await;
    let bad_mac = |key| RejectedRecord {
        key,
        reason: RecordReject::BadMac,
    };
    assert_eq!(
        *ok(&report.status.maintain_workers),
        MaintainWorkers {
            key_source: KeySource::File,
            hint: Some(
                "a record is signed under a key this file does not hold. A server started \
                 without --maintain-key-file always produces this, because it signs with a key \
                 made at start"
                    .to_string()
            ),
            liveness_window_ns: WINDOW_NS,
            workers: vec![],
            rejects: vec![
                bad_mac(heartbeat_key(&id(1))),
                bad_mac(heartbeat_key(&id(2)))
            ],
        }
    );
    let query = ok(&report.status.query_workers);
    assert_eq!(query.workers, []);
    assert_eq!(
        query.rejects,
        [bad_mac(query_worker_key(&worker.to_string()))]
    );
}

#[tokio::test]
async fn stale_forms_are_told_apart_and_an_old_key_is_not_fetched() {
    let store = MemoryStore::new();
    beat(&store, 1, 1, NS_PER_HOUR, 0).await;
    beat(&store, 2, 1, 4 * NS_PER_MIN, 4 * NS_PER_MIN).await;
    let old = query_beat(&store, 1, 4 * NS_PER_MIN).await.process_id();
    let drained = query_beat(&store, 1, 0).await;
    drained.mark_drained(&store).await.expect("drain");
    let drained = drained.process_id();

    let recorder = Recorder::new(store);
    let options = StatusOptions {
        maintain_keys: Some(maintain_keys(1)),
        query_keys: Some(query_keys(1)),
        ..StatusOptions::default()
    };
    let report = run(&recorder, &options).await;
    assert_eq!(
        ok(&report.status.maintain_workers).workers,
        [
            MaintainWorker {
                id: id(1),
                state: MaintainWorkerState::Stale,
                verified: true,
                started_unix_ns: Some(T0 - 2 * NS_PER_HOUR),
                heartbeat_unix_ns: Some(T0 - NS_PER_HOUR),
                last_modified_unix_ns: None,
                age_ns: Some(NS_PER_HOUR),
                version: None,
                mode: None,
                advertised_address: None,
                info_rejected: false,
            },
            MaintainWorker {
                id: id(2),
                state: MaintainWorkerState::Stale,
                verified: false,
                started_unix_ns: None,
                heartbeat_unix_ns: None,
                last_modified_unix_ns: Some(T0 - 4 * NS_PER_MIN),
                age_ns: Some(4 * NS_PER_MIN),
                version: None,
                mode: None,
                advertised_address: None,
                info_rejected: false,
            },
        ]
    );
    assert_eq!(
        ok(&report.status.query_workers).workers,
        [
            QueryWorker {
                id: drained,
                state: QueryWorkerState::Drained,
                verified: true,
                fragment_endpoint: Some("10.0.0.1:9443".to_string()),
                protocol_version: Some(3),
                started_unix_ns: None,
                heartbeat_unix_ns: None,
                last_modified_unix_ns: None,
                age_ns: None,
                version: None,
                mode: None,
                info_rejected: false,
            },
            QueryWorker {
                id: old,
                state: QueryWorkerState::Stale,
                verified: false,
                fragment_endpoint: None,
                protocol_version: None,
                started_unix_ns: None,
                heartbeat_unix_ns: None,
                last_modified_unix_ns: Some(T0 - 4 * NS_PER_MIN),
                age_ns: Some(4 * NS_PER_MIN),
                version: None,
                mode: None,
                info_rejected: false,
            },
        ]
    );
    let requests = recorder.counts();
    let gets = |key: String| requests.get(&("GET", key)).copied().unwrap_or(0);
    assert_eq!(gets(heartbeat_key(&id(1))), 1);
    assert_eq!(gets(heartbeat_key(&id(2))), 0);
    assert_eq!(gets(query_worker_key(&drained.to_string())), 1);
    assert_eq!(gets(query_worker_key(&old.to_string())), 0);
}

/// A host clock wrong by more than the window, either way, makes a worker that
/// beats look stale.
#[tokio::test]
async fn liveness_is_judged_against_the_given_clock() {
    let store = MemoryStore::new();
    beat(&store, 1, 1, 0, 0).await;
    for (skew, state) in [
        (0, MaintainWorkerState::Live),
        (WINDOW_NS, MaintainWorkerState::Live),
        (-WINDOW_NS, MaintainWorkerState::Live),
        (WINDOW_NS + NS_PER_SEC, MaintainWorkerState::Stale),
        (-WINDOW_NS - NS_PER_SEC, MaintainWorkerState::Stale),
    ] {
        let clock = FixedClock::new(T0 + skew);
        let report = cluster_status(&store, &clock, &StatusOptions::default()).await;
        let workers = &ok(&report.status.maintain_workers).workers;
        assert_eq!(workers.len(), 1);
        assert_eq!((workers[0].state, workers[0].age_ns), (state, Some(skew)));
    }
}

/// The window of the options is the one a heartbeat is judged by and the one
/// the report names. The command has no flag for it.
#[tokio::test]
async fn a_shorter_maintain_liveness_window_makes_an_older_heartbeat_stale() {
    let store = MemoryStore::new();
    let tenant = TenantId::new("owned").hash();
    let age = 2 * NS_PER_MIN;
    beat(&store, 1, 1, 0, 0).await;
    beat(&store, 2, 1, age, 0).await;
    provision(&store, &tenant, Signal::Logs, 16).await;

    let default = StatusOptions {
        tenant: Some(Ok(tenant)),
        ..StatusOptions::default()
    };
    assert_eq!(default.maintain_window_ns, WINDOW_NS);
    let short = StatusOptions {
        maintain_window_ns: NS_PER_MIN,
        ..default.clone()
    };
    for (options, state, live, printed) in [
        (default, MaintainWorkerState::Live, vec![id(1), id(2)], "3m"),
        (short, MaintainWorkerState::Stale, vec![id(1)], "1m"),
    ] {
        let report = run(&store, &options).await;
        let row = |n, state, age_ns| MaintainWorker {
            id: id(n),
            state,
            verified: false,
            started_unix_ns: Some(T0 - 2 * NS_PER_HOUR),
            heartbeat_unix_ns: Some(T0 - age_ns),
            last_modified_unix_ns: None,
            age_ns: Some(age_ns),
            version: None,
            mode: None,
            advertised_address: None,
            info_rejected: false,
        };
        assert_eq!(
            *ok(&report.status.maintain_workers),
            MaintainWorkers {
                key_source: KeySource::None,
                hint: None,
                liveness_window_ns: options.maintain_window_ns,
                workers: vec![row(1, MaintainWorkerState::Live, 0), row(2, state, age)],
                rejects: vec![],
            }
        );
        let members: Vec<Uuid> = ok(&report.status.ownership)
            .share
            .workers
            .iter()
            .map(|worker| worker.id)
            .collect();
        assert_eq!(members, live, "a stale worker owns nothing");
        let text = render(&report);
        let line = format!("\nliveness_window maintain={printed} query=3m gateway=3m\n");
        assert!(text.contains(&line), "{text}");
    }
}

/// A record whose block is good, one whose block was changed after it was
/// signed, and a drained one, in the rows, the text and the ownership.
#[tokio::test]
async fn the_information_block_and_the_drained_state_are_in_the_rows_and_the_text() {
    let store = MemoryStore::new();
    let tenant = TenantId::new("described").hash();
    provision(&store, &tenant, Signal::Logs, 4).await;
    set_clock(&store, T0);
    let described = |n, address: &str| {
        WorkerSet::with_defaults(T0 - NS_PER_HOUR)
            .with_process_id(id(n))
            .with_info(ProcessInfo {
                build_version: "0.9.1".to_string(),
                mode: "maintain".to_string(),
                advertised_address: address.to_string(),
            })
            .expect("inside the caps")
    };
    let membership = MaintainMembership::new(maintain_keys(1));
    // Control characters are escaped in the text.
    for worker in [described(1, "a\u{1b}[2J:1"), described(3, "a:3")] {
        worker
            .write_heartbeat(&store, &membership, T0)
            .await
            .expect("write a heartbeat");
    }
    described(2, "")
        .mark_drained(&store, &membership)
        .await
        .expect("drain");
    let bad = heartbeat_key(&id(3));
    let signed = store.get(&bad, GetRange::Full).await.expect("read it back");
    let mut record = WorkerHeartbeat::decode(signed.data).expect("a heartbeat");
    record.info.as_mut().expect("a block").build_version = "6.6.6".to_string();
    store
        .put(&bad, record.encode_to_vec().into(), PutOptions::default())
        .await
        .expect("spoil the block");

    let keyed = StatusOptions {
        maintain_keys: Some(maintain_keys(1)),
        ..claims_for(tenant, 1)
    };
    let row = |n: u128, state, address: Option<&str>| MaintainWorker {
        id: id(n),
        state,
        verified: true,
        started_unix_ns: Some(T0 - NS_PER_HOUR),
        heartbeat_unix_ns: Some(T0),
        last_modified_unix_ns: None,
        age_ns: Some(0),
        version: Some("0.9.1".to_string()),
        mode: Some("maintain".to_string()),
        advertised_address: address.map(str::to_string),
        info_rejected: false,
    };
    let live = row(1, MaintainWorkerState::Live, Some("a\u{1b}[2J:1"));
    let drained = MaintainWorker {
        heartbeat_unix_ns: None,
        age_ns: None,
        ..row(2, MaintainWorkerState::Drained, None)
    };
    let rejected = MaintainWorker {
        version: None,
        mode: None,
        info_rejected: true,
        ..row(3, MaintainWorkerState::Live, None)
    };
    let report = run(&store, &keyed).await;
    let workers = ok(&report.status.maintain_workers);
    assert_eq!(workers.workers, [live.clone(), rejected, drained.clone()]);
    assert_eq!(workers.rejects, []);
    let members: Vec<Uuid> = ok(&report.status.ownership)
        .share
        .workers
        .iter()
        .map(|worker| worker.id)
        .collect();
    assert_eq!(members, [id(1), id(3)], "a drained worker owns nothing");

    let text = render(&report);
    let at = "2027-01-15T08:30:00.000Z";
    let started = "2027-01-15T07:30:00.000Z";
    for line in [
        format!(
            "\n  worker {} state=live verified=true age=0s heartbeat={at} started={started} \
             last_modified=- version=0.9.1 mode=maintain \
             advertised_address=a\\u{{1b}}[2J:1 info_rejected=-\n",
            id(1)
        ),
        format!(
            "\n  worker {} state=live verified=true age=0s heartbeat={at} started={started} \
             last_modified=- version=- mode=- advertised_address=- info_rejected=true\n",
            id(3)
        ),
        format!(
            "\n  worker {} state=drained verified=true age=- heartbeat=- started={started} \
             last_modified=- version=0.9.1 mode=maintain advertised_address=- info_rejected=-\n",
            id(2)
        ),
    ] {
        assert!(text.contains(&line), "{line:?} in {text}");
    }

    // Without a key no block is checked, so none is rejected and each value is
    // shown on an unverified row, the changed one too.
    let report = run(&store, &StatusOptions::default()).await;
    let unverified = |worker: MaintainWorker| MaintainWorker {
        verified: false,
        ..worker
    };
    let changed = MaintainWorker {
        version: Some("6.6.6".to_string()),
        ..row(3, MaintainWorkerState::Live, Some("a:3"))
    };
    assert_eq!(
        ok(&report.status.maintain_workers).workers,
        [live, changed, drained].map(unverified)
    );
}

/// Put `record` as gateway `n`'s object, whatever it says.
async fn put_gateway(store: &MemoryStore, n: u128, record: Vec<u8>) {
    store
        .put(
            &gateway_worker_key(&id(n)),
            record.into(),
            PutOptions::default(),
        )
        .await
        .expect("put a gateway record");
}

/// The JSON text of the `gateways` section for every kind of record, with the
/// bucket's key, without one and with another one.
#[tokio::test]
async fn gateway_records_have_the_pinned_json_text() {
    let store = MemoryStore::new();
    set_clock(&store, T0);
    gateway(1, Some(9), "gateway-1:4320")
        .write_heartbeat(&store, T0 - 5 * NS_PER_SEC)
        .await
        .expect("write a live record");
    gateway(2, Some(9), "")
        .mark_drained(&store)
        .await
        .expect("write a drained record");
    gateway_beat(&store, 3, Some(9), NS_PER_HOUR, 0).await;
    gateway_beat(&store, 4, Some(9), 4 * NS_PER_MIN, 4 * NS_PER_MIN).await;
    // A block of a later version, whose MAC no key of this build can check.
    let later = GatewayHeartbeat {
        format_version: 1,
        process_id: id(5).as_bytes().to_vec(),
        heartbeat_unix_ns: T0,
        info: Some(WorkerInfo {
            info_version: 2,
            build_version: "9.9.9".to_string(),
            ..WorkerInfo::default()
        }),
        mac: vec![7; 32],
    };
    put_gateway(&store, 5, later.encode_to_vec()).await;

    let (t0, started) = (T0, T0 - 2 * NS_PER_HOUR);
    let beat = T0 - 5 * NS_PER_SEC;
    let old = T0 - NS_PER_HOUR;
    let modified = T0 - 4 * NS_PER_MIN;
    let uuid = |n: u128| id(n).to_string();
    let about = r#""version":"0.42.0","mode":"gateway""#;
    let head = format!(
        r#"{{"status":"ok","read_unix_ns":{t0},"age_ns":0,"liveness_window_ns":180000000000,"workers":["#
    );
    let unread = format!(
        r#"{{"id":"{}","state":"stale","verified":false,"last_modified_unix_ns":{modified},"age_ns":240000000000}}"#,
        uuid(4)
    );
    let rejected_block = format!(
        r#"{{"id":"{}","state":"live","verified":false,"heartbeat_unix_ns":{t0},"age_ns":0,"info_rejected":true}}"#,
        uuid(5)
    );
    let rows = |verified: bool| {
        [
            format!(
                r#"{{"id":"{}","state":"live","verified":{verified},"started_unix_ns":{started},"heartbeat_unix_ns":{beat},"age_ns":5000000000,{about},"advertised_address":"gateway-1:4320"}}"#,
                uuid(1)
            ),
            rejected_block.clone(),
            format!(
                r#"{{"id":"{}","state":"drained","verified":{verified},"started_unix_ns":{started},{about}}}"#,
                uuid(2)
            ),
            format!(
                r#"{{"id":"{}","state":"stale","verified":{verified},"started_unix_ns":{started},"heartbeat_unix_ns":{old},"age_ns":3600000000000,{about}}}"#,
                uuid(3)
            ),
            unread.clone(),
        ]
        .join(",")
    };
    let bad_mac = [1, 2, 3]
        .map(|n| format!(r#"{{"key":"{GATEWAY}{}","reason":"bad_mac"}}"#, uuid(n)))
        .join(",");
    let (right, wrong) = (deployment_key_file(9), deployment_key_file(8));
    for (name, options, rows, rejects) in [
        (
            "the key",
            with_deployment_key(&right),
            rows(true),
            String::new(),
        ),
        (
            "no key",
            StatusOptions::default(),
            rows(false),
            String::new(),
        ),
        (
            "a wrong key",
            with_deployment_key(&wrong),
            format!("{rejected_block},{unread}"),
            bad_mac,
        ),
    ] {
        let report = run(&store, &options).await;
        let text = serde_json::to_string(&report.status.gateways).expect("serialize");
        assert_eq!(
            text,
            format!(r#"{head}{rows}],"rejects":[{rejects}]}}"#),
            "{name}"
        );
        let whole = serde_json::to_string(&report.status).expect("serialize");
        assert!(whole.contains(&format!(r#""gateways":{text}"#)), "{name}");
        let back: ClusterStatus = serde_json::from_str(&whole).expect("parses back");
        assert_eq!(back, report.status, "{name}");
        assert_eq!(exit_code(&report.status), 0, "{name}");
    }
}

/// On an unkeyed bucket the record has no MAC: a row without a key, and a
/// `missing_mac` reject with one.
#[tokio::test]
async fn a_gateway_record_of_an_unkeyed_bucket_is_missing_mac_to_a_key() {
    let store = MemoryStore::new();
    gateway_beat(&store, 1, None, 0, 0).await;
    let report = run(&store, &StatusOptions::default()).await;
    let gateways = ok(&report.status.gateways);
    assert_eq!(gateways.workers.len(), 1);
    assert!(!gateways.workers[0].verified);
    assert_eq!(gateways.workers[0].version.as_deref(), Some("0.42.0"));

    let report = run(&store, &with_deployment_key(&deployment_key_file(9))).await;
    let gateways = ok(&report.status.gateways);
    assert_eq!(gateways.workers, []);
    assert_eq!(
        gateways.rejects,
        [RejectedRecord {
            key: gateway_worker_key(&id(1)),
            reason: RecordReject::MissingMac,
        }]
    );
    let text = render(&report);
    let block = format!(
        "\ngateways: ok\n  reject {} reason=missing_mac\n\n",
        gateway_worker_key(&id(1))
    );
    assert!(text.contains(&block), "{text}");
}

/// The gateway window of the options judges the gateway records and no other.
#[tokio::test]
async fn a_shorter_gateway_liveness_window_makes_an_older_gateway_stale() {
    let store = MemoryStore::new();
    let age = 2 * NS_PER_MIN;
    beat(&store, 1, 1, age, 0).await;
    gateway_beat(&store, 1, Some(9), age, 0).await;
    let default = StatusOptions::default();
    assert_eq!(default.gateway_window_ns, WINDOW_NS);
    let short = StatusOptions {
        gateway_window_ns: NS_PER_MIN,
        ..default.clone()
    };
    for (options, state, printed) in [
        (default, GatewayState::Live, "3m"),
        (short, GatewayState::Stale, "1m"),
    ] {
        let report = run(&store, &options).await;
        let gateways = ok(&report.status.gateways);
        assert_eq!(gateways.liveness_window_ns, options.gateway_window_ns);
        assert_eq!(
            (gateways.workers[0].state, gateways.workers[0].age_ns),
            (state, Some(age))
        );
        assert_eq!(live_ids(ok(&report.status.maintain_workers)), [id(1)]);
        let line = format!("\nliveness_window maintain=3m query=3m gateway={printed}\n");
        let text = render(&report);
        assert!(text.contains(&line), "{text}");
    }
}

/// Text from a record that anyone with the gateway role's grant wrote reaches
/// the terminal escaped, and a value over its cap not at all.
#[tokio::test]
async fn hostile_gateway_text_is_escaped_and_an_over_long_value_is_left_out() {
    let store = MemoryStore::new();
    set_clock(&store, T0);
    let hostile = |n, build_version: &str, mode: &str, address: &str| {
        GatewayHeartbeat {
            format_version: 1,
            process_id: id(n).as_bytes().to_vec(),
            heartbeat_unix_ns: T0,
            info: Some(WorkerInfo {
                info_version: 1,
                build_version: build_version.to_string(),
                mode: mode.to_string(),
                advertised_address: address.to_string(),
                process_started_unix_ns: T0,
            }),
            mac: Vec::new(),
        }
        .encode_to_vec()
    };
    let forged = "1\r\n  gateway forged";
    put_gateway(
        &store,
        1,
        hostile(1, forged, "\u{1b}]0;x\u{7}", "\u{1b}[2J\u{9b}1m\u{202e}"),
    )
    .await;
    put_gateway(&store, 2, hostile(2, &"v".repeat(65), "gateway", "a:1")).await;
    // Past the record size bound, where the block is not decoded at all.
    put_gateway(&store, 3, hostile(3, "v", "gateway", &"a".repeat(5_000))).await;
    store
        .put(
            "sys/gateway/workers/not-a-process",
            Bytes::from_static(b"x"),
            PutOptions::default(),
        )
        .await
        .expect("put a key that names no process");

    let report = run(&store, &StatusOptions::default()).await;
    let text = render(&report);
    let raw: Vec<char> = text
        .chars()
        .filter(|c| *c != '\n' && (c.is_control() || *c == '\u{202e}'))
        .collect();
    assert!(raw.is_empty(), "{raw:?} in {text:?}");
    assert!(!text.contains("not-a-process"), "{text}");
    let at = "2027-01-15T08:30:00.000Z";
    let block = format!(
        "\ngateways: ok\n  \
         no --tenant-hash-key-file was given: every record below is unverified\n  \
         on a bucket with a deployment key, pass it before the subcommand: ravel-cli \
         --tenant-hash-key-file <PATH> cluster status\n  \
         gateway {} state=live verified=false age=0s heartbeat={at} started={at} \
         last_modified=- version=1\\r\\n  gateway forged mode=\\u{{1b}}]0;x\\u{{7}} \
         advertised_address=\\u{{1b}}[2J\\u{{9b}}1m\\u{{202e}} info_rejected=-\n  \
         gateway {} state=live verified=false age=0s heartbeat={at} started=- \
         last_modified=- version=- mode=- advertised_address=- info_rejected=true\n  \
         reject {} reason=oversize\n\n",
        id(1),
        id(2),
        gateway_worker_key(&id(3)),
    );
    assert!(text.contains(&block), "{block}\nin\n{text}");
}

// ---------------------------------------------------------------------------
// Ownership
// ---------------------------------------------------------------------------

#[tokio::test]
async fn owners_are_live_admitted_members_only() {
    let store = MemoryStore::new();
    let tenant = TenantId::new("owned").hash();
    beat(&store, 1, 1, 0, 0).await;
    beat(&store, 2, 1, 0, 0).await;
    // Stale and verified, stale and unfetched, and signed under another key.
    beat(&store, 3, 1, NS_PER_HOUR, 0).await;
    beat(&store, 4, 1, NS_PER_HOUR, NS_PER_HOUR).await;
    beat(&store, 5, 2, 0, 0).await;
    provision(&store, &tenant, Signal::Metrics, 16).await;
    provision(&store, &tenant, Signal::Logs, 4).await;

    let units: Vec<(Signal, u32)> = (0..16)
        .map(|shard| (Signal::Metrics, shard))
        .chain((0..4).map(|shard| (Signal::Logs, shard)))
        .collect();
    let owned_by = |members: &[Uuid]| -> Vec<Uuid> {
        units
            .iter()
            .map(|(signal, shard)| {
                owner(&unit_key(&tenant, *signal, *shard), members).expect("one")
            })
            .collect()
    };
    let everyone = owned_by(&[id(1), id(2), id(3), id(4), id(5)]);
    for listed in [3, 4, 5] {
        assert!(everyone.contains(&id(listed)), "{listed} would own a unit");
    }

    for (key, members, live) in [
        (Some(1), OwnershipMembers::Verified, vec![id(1), id(2)]),
        (
            None,
            OwnershipMembers::Unverified,
            vec![id(1), id(2), id(5)],
        ),
    ] {
        let options = StatusOptions {
            tenant: Some(Ok(tenant)),
            maintain_keys: key.map(maintain_keys),
            ..StatusOptions::default()
        };
        let report = run(&store, &options).await;
        let owners = owned_by(&live);
        let mut rows: Vec<UnitRow> = units
            .iter()
            .zip(&owners)
            .map(|((signal, shard), owner)| UnitRow {
                signal: *signal,
                shard: Some(*shard),
                owner: Some(*owner),
                not_enumerated: false,
            })
            .collect();
        // Spans has no shard count in the bucket.
        rows.push(UnitRow {
            signal: Signal::Spans,
            shard: None,
            owner: None,
            not_enumerated: true,
        });
        let split: Vec<WorkerUnits> = live
            .iter()
            .map(|id| WorkerUnits {
                id: *id,
                units: owners.iter().filter(|owner| *owner == id).count() as u64,
            })
            .collect();
        let largest = split.iter().map(|worker| worker.units).max().expect("one");
        let ownership = ok(&report.status.ownership);
        assert_eq!(
            *ownership,
            Ownership {
                scope: "(tenant, signal, shard) units of the discovery loop".to_string(),
                members,
                cycle: None,
                complete: false,
                tenants_left_out: 1,
                pairs_left_out: 1,
                share: ravel_fleet::cluster_status::OwnershipShare {
                    largest_over_mean: Some(largest as f64 * split.len() as f64 / 20.0),
                    workers: split,
                    unread_signals: vec![],
                },
                tenant: Some(TenantUnits {
                    tenant_hash: tenant,
                    unknown_tenant: false,
                    units: rows,
                }),
            }
        );
    }
}

/// The widest generation counts, as it does for the maintenance loop.
#[tokio::test]
async fn a_resharded_signal_has_the_units_of_its_widest_generation() {
    let store = MemoryStore::new();
    let tenant = TenantId::new("resharded").hash();
    beat(&store, 1, 1, 0, 0).await;
    provision(&store, &tenant, Signal::Logs, 4).await;
    ravel_catalog::append_generation(&store, &tenant, Signal::Logs, 2, HOUR + 5, T0)
        .await
        .expect("reshard");
    let report = run(
        &store,
        &StatusOptions {
            tenant: Some(Ok(tenant)),
            ..StatusOptions::default()
        },
    )
    .await;
    let ownership = ok(&report.status.ownership);
    assert_eq!(
        ownership.share.workers,
        [WorkerUnits {
            id: id(1),
            units: 4
        }]
    );
}

#[tokio::test]
async fn ownership_needs_a_tenant_and_marks_an_unknown_one() {
    let store = MemoryStore::new();
    beat(&store, 1, 1, 0, 0).await;
    let report = run(&store, &StatusOptions::default()).await;
    assert_eq!(report.status.ownership, unavailable(Reason::NeedsTenant));
    assert_eq!(exit_code(&report.status), 0);
    assert!(
        render(&report).contains(
            "\nownership: unavailable reason=needs_tenant\n  \
             ownership is computed for one tenant: pass --tenant\n"
        ),
        "{}",
        render(&report)
    );

    let tenant = TenantId::new("nobody").hash();
    let options = StatusOptions {
        tenant: Some(Ok(tenant)),
        ..StatusOptions::default()
    };
    let report = run(&store, &options).await;
    let ownership = ok(&report.status.ownership);
    assert_eq!(
        ownership.tenant,
        Some(TenantUnits {
            tenant_hash: tenant,
            unknown_tenant: true,
            units: vec![],
        })
    );
    assert!(ownership.complete);
    assert_eq!(ownership.share.largest_over_mean, None);
    assert!(render(&report).contains("  unknown_tenant: "));

    // Data and no shard count record: known, with nothing enumerated.
    store
        .put(
            &format!("t/{}/config", tenant.to_hex()),
            Bytes::from_static(b"x"),
            PutOptions::default(),
        )
        .await
        .expect("put");
    let report = run(&store, &options).await;
    let ownership = ok(&report.status.ownership);
    let row = |signal| UnitRow {
        signal,
        shard: None,
        owner: None,
        not_enumerated: true,
    };
    assert_eq!(
        ownership.tenant,
        Some(TenantUnits {
            tenant_hash: tenant,
            unknown_tenant: false,
            units: SIGNALS.map(row).to_vec(),
        })
    );
    assert_eq!((ownership.complete, ownership.pairs_left_out), (false, 3));
}

// ---------------------------------------------------------------------------
// Requests
// ---------------------------------------------------------------------------

/// ADR-5647 decision 8 with the gateway registry of ADR-5812, on pages of two
/// keys.
#[tokio::test]
async fn cluster_status_issues_the_pre_registered_requests() {
    let store = MemoryStore::with_page_size(2);
    let tenant = TenantId::new("counted").hash();
    // Five maintain keys, three of them fresh.
    for n in 1..=3 {
        beat(&store, n, 1, 0, 0).await;
    }
    for n in 4..=5 {
        beat(&store, n, 1, NS_PER_HOUR, NS_PER_HOUR).await;
    }
    // Three query keys, one of them fresh.
    let fresh = query_beat(&store, 1, 0).await.process_id();
    query_beat(&store, 1, NS_PER_HOUR).await;
    query_beat(&store, 1, NS_PER_HOUR).await;
    // Five gateway keys, two of them fresh.
    for n in 1..=2 {
        gateway_beat(&store, n, Some(9), 0, 0).await;
    }
    for n in 3..=5 {
        gateway_beat(&store, n, Some(9), NS_PER_HOUR, NS_PER_HOUR).await;
    }
    // Seven claims, one of them past the 24 h lease cap.
    let mut recent = BTreeSet::new();
    for shard in 0..6 {
        let unit = WorkIdentity::new(tenant, Signal::Logs, shard, HOUR);
        claim(&store, unit, 1, 0).await;
        recent.insert(compaction_claim_key(&unit.work_id()));
    }
    let ancient = WorkIdentity::new(tenant, Signal::Logs, 6, HOUR - 40);
    claim(&store, ancient, 1, 25 * NS_PER_HOUR).await;
    for signal in SIGNALS {
        provision(&store, &tenant, signal, 8).await;
    }
    let listed: Vec<String> = all_keys(&store)
        .await
        .into_iter()
        .filter(|key| key.starts_with(CLAIMS))
        .collect();
    let recorder = Recorder::new(store);

    let registries = |mut rows: Vec<(&'static str, String, usize)>| {
        // Pages of the prefix, then one GET per fresh key, no key skipped as
        // the reader's own.
        rows.push(("LIST", MAINTAIN.to_string(), 3));
        rows.push(("LIST", QUERY.to_string(), 2));
        rows.extend((1..=3).map(|n| ("GET", heartbeat_key(&id(n)), 1)));
        rows.push(("GET", query_worker_key(&fresh.to_string()), 1));
        rows.push(("LIST", GATEWAY.to_string(), 3));
        rows.extend((1..=2).map(|n| ("GET", gateway_worker_key(&id(n)), 1)));
        rows
    };

    // Uncapped: 4 pages of claims and a GET for each of the 6 recent ones.
    let report = run(&recorder, &StatusOptions::default()).await;
    let mut rows = registries(vec![("LIST", CLAIMS.to_string(), 4)]);
    rows.extend(recent.iter().map(|key| ("GET", key.clone(), 1)));
    // Equal as a whole: no PUT, no DELETE, no HEAD and no other key.
    assert_eq!(recorder.counts(), counts(&rows));
    let total = |op: &str| -> usize {
        let counts = recorder.counts();
        let of_op = counts.iter().filter(|((seen, _), _)| *seen == op);
        of_op.map(|(_, n)| n).sum()
    };
    assert_eq!((total("LIST"), total("GET")), (12, 12));
    let claims = ok(&report.status.claims);
    assert_eq!(claims.claims.len(), 6);
    assert_eq!(claims.claims.past_lease_cap, 1);
    assert!(!claims.truncated);

    // Capped at 2 pages and 1 GET, for a tenant: the shard count reads are one
    // GET of `t/<hash>/<signal>/prov` for each of the 3 maintained signals,
    // whatever the shard counts are.
    recorder.log.lock().expect("log").clear();
    let report = run(
        &recorder,
        &StatusOptions {
            tenant: Some(Ok(tenant)),
            claim_caps: ClaimListCaps {
                max_list_pages: 2,
                max_gets: 1,
            },
            ..StatusOptions::default()
        },
    )
    .await;
    let mut rows = registries(vec![("LIST", CLAIMS.to_string(), 2)]);
    rows.extend(SIGNALS.map(|signal| ("GET", ravel_catalog::provisioning_key(&tenant, signal), 1)));
    let first_pages: Vec<&String> = listed[..4]
        .iter()
        .filter(|key| recent.contains(*key))
        .collect();
    rows.push(("GET", first_pages[0].clone(), 1));
    assert_eq!(recorder.counts(), counts(&rows));
    let claims = ok(&report.status.claims);
    assert!(claims.truncated && claims.list_incomplete);
    assert_eq!(claims.not_fetched, first_pages.len() as u64 - 1);

    // A tenant with no shard count record costs one LIST page more, which
    // tells an unknown tenant from one with data.
    recorder.log.lock().expect("log").clear();
    let nobody = TenantId::new("nobody").hash();
    run(
        &recorder,
        &StatusOptions {
            tenant: Some(Ok(nobody)),
            claim_caps: ClaimListCaps {
                max_list_pages: 0,
                max_gets: 0,
            },
            ..StatusOptions::default()
        },
    )
    .await;
    let mut rows = registries(vec![("LIST", format!("t/{}/", nobody.to_hex()), 1)]);
    rows.extend(SIGNALS.map(|signal| ("GET", ravel_catalog::provisioning_key(&nobody, signal), 1)));
    assert_eq!(recorder.counts(), counts(&rows));
}

// ---------------------------------------------------------------------------
// Claims
// ---------------------------------------------------------------------------

fn claims_for(tenant: TenantHash, claim_hours: u32) -> StatusOptions {
    StatusOptions {
        tenant: Some(Ok(tenant)),
        claim_hours,
        ..StatusOptions::default()
    }
}

fn row(claims: &Claims, unit: WorkIdentity) -> &ClaimRow {
    let work_id = unit.work_id();
    claims
        .claims
        .iter()
        .find(|row| row.work_id == work_id)
        .expect("every fetched claim has a row")
}

#[tokio::test]
async fn a_claim_is_named_inside_the_claim_hours_of_its_tenant_only() {
    let store = MemoryStore::new();
    let tenant = TenantId::new("claimed").hash();
    let other = TenantId::new("somebody-else").hash();
    for tenant in [&tenant, &other] {
        provision(&store, tenant, Signal::Logs, 4).await;
    }
    let current = WorkIdentity::new(tenant, Signal::Logs, 1, HOUR);
    let oldest = WorkIdentity::new(tenant, Signal::Logs, 3, HOUR - 71);
    let foreign = WorkIdentity::new(other, Signal::Logs, 3, HOUR);
    claim(&store, current, 1, 10 * NS_PER_SEC).await;
    claim(&store, foreign, 1, 10 * NS_PER_SEC).await;
    // Renewed twice, last six minutes ago, on a five-minute lease.
    let Acquisition::Acquired {
        key,
        mut version,
        mut payload,
        ..
    } = claim(&store, oldest, 2, 8 * NS_PER_MIN).await
    else {
        panic!("acquired above");
    };
    for minutes in [7, 6] {
        let at = T0 - minutes * NS_PER_MIN;
        set_clock(&store, at);
        match renew(&store, &key, &version, &payload, at)
            .await
            .expect("renew")
        {
            ravel_fleet::claim::Renewal::Renewed {
                version: next,
                payload: renewed,
            } => (version, payload) = (next, renewed),
            other => panic!("not renewed: {other:?}"),
        }
    }
    set_clock(&store, T0);

    let expected_row = |unit: WorkIdentity, named: bool| ClaimRow {
        work_id: unit.work_id(),
        unit: named.then_some(ClaimUnit {
            tenant_hash: unit.tenant_hash,
            signal: unit.signal,
            shard: unit.shard,
            hour: unit.ingest_hour_bucket,
        }),
        unidentified: !named,
        state: ClaimRowState::Running,
        owner_process_id: Some(id(1)),
        attempt_id: Some(id(101)),
        renewed_count: Some(0),
        age_ns: Some(10 * NS_PER_SEC),
        lease_ns: Some(5 * NS_PER_MIN),
        lease_expired: false,
    };
    let expired = |named| ClaimRow {
        owner_process_id: Some(id(2)),
        attempt_id: Some(id(102)),
        renewed_count: Some(2),
        age_ns: Some(6 * NS_PER_MIN),
        lease_expired: true,
        ..expected_row(oldest, named)
    };
    // The window is the current hour and the 71 before it, or 70.
    for (hours, named) in [(72, true), (71, false)] {
        let report = run(&store, &claims_for(tenant, hours)).await;
        let claims = ok(&report.status.claims);
        assert_eq!(claims.claims.len(), 3, "no fetched claim is dropped");
        assert_eq!(*row(claims, current), expected_row(current, true));
        assert_eq!(*row(claims, foreign), expected_row(foreign, false));
        assert_eq!(*row(claims, oldest), expired(named), "{hours} hours");
        assert_eq!(
            (claims.truncated, claims.not_fetched, claims.list_incomplete),
            (false, 0, false)
        );
    }
    // One hour is the current one, and none names nothing.
    for (hours, named) in [(1, true), (0, false)] {
        let report = run(&store, &claims_for(tenant, hours)).await;
        let claims = ok(&report.status.claims);
        assert_eq!(*row(claims, current), expected_row(current, named));
    }

    // Without a tenant every claim is still a row.
    let report = run(&store, &StatusOptions::default()).await;
    let claims = ok(&report.status.claims);
    assert_eq!(claims.claims.len(), 3);
    assert!(claims.claims.iter().all(|row| row.unidentified));
}

#[tokio::test]
async fn completed_and_unreadable_claims_keep_their_rows_and_other_keys_are_counted() {
    let store = MemoryStore::new();
    let tenant = TenantId::new("claimed").hash();
    let done = WorkIdentity::new(tenant, Signal::Logs, 0, HOUR);
    let Acquisition::Acquired {
        key,
        version,
        payload,
        ..
    } = claim(&store, done, 1, 0).await
    else {
        panic!("acquired above");
    };
    mark_completed(&store, &key, &version, &payload, T0)
        .await
        .expect("complete");
    let garbled = WorkIdentity::new(tenant, Signal::Logs, 1, HOUR);
    // Field 1, the format version, set to 9.
    let newer = WorkIdentity::new(tenant, Signal::Logs, 2, HOUR);
    for (key, body) in [
        (compaction_claim_key(&garbled.work_id()), &b"\xff\xff"[..]),
        (compaction_claim_key(&newer.work_id()), &b"\x08\x09"[..]),
        (format!("{CLAIMS}not-a-work-id"), &b"x"[..]),
    ] {
        store
            .put(&key, Bytes::from_static(body), PutOptions::default())
            .await
            .expect("put");
    }

    let report = run(&store, &StatusOptions::default()).await;
    let claims = ok(&report.status.claims);
    assert_eq!(claims.claims.len(), 3);
    let summary = |unit| {
        let row = row(claims, unit);
        (row.state, row.owner_process_id, row.lease_ns)
    };
    assert_eq!(
        summary(done),
        (ClaimRowState::Completed, Some(id(1)), Some(5 * NS_PER_MIN))
    );
    assert_eq!(
        summary(garbled),
        (ClaimRowState::Malformed, None, Some(24 * NS_PER_HOUR))
    );
    assert_eq!(
        summary(newer),
        (ClaimRowState::VersionProtected, None, None)
    );
    assert_eq!(claims.claims.foreign_keys, 1);
    assert_eq!(claims.claims.past_lease_cap, 0);
    assert_eq!(claims.claims.vanished, 0);
    let said = "  foreign_keys=1 keys under the claims prefix name no work id\n";
    assert!(render(&report).contains(said), "{}", render(&report));

    // A claim deleted after the LIST showed it.
    let store = FaultStore::new(
        store,
        FaultPlan::empty()
            .with_rule(Rule::new(Op::Get, ScriptedFault::NotFoundBlip).with_key_contains(key)),
    );
    let report = run(&store, &StatusOptions::default()).await;
    assert_eq!(store.fault_count(Op::Get, FaultKind::NotFoundBlip), 1);
    let claims = ok(&report.status.claims);
    assert_eq!((claims.claims.len(), claims.claims.vanished), (2, 1));
    let said = "  vanished=1 claims were deleted between the LIST and the GET\n";
    assert!(render(&report).contains(said), "{}", render(&report));
}

#[tokio::test]
async fn each_claim_cap_is_marked_with_its_exact_count() {
    let store = MemoryStore::with_page_size(2);
    let tenant = TenantId::new("capped").hash();
    for shard in 0..5 {
        claim(
            &store,
            WorkIdentity::new(tenant, Signal::Logs, shard, HOUR),
            1,
            0,
        )
        .await;
    }
    let capped = |max_list_pages, max_gets| StatusOptions {
        claim_caps: ClaimListCaps {
            max_list_pages,
            max_gets,
        },
        ..StatusOptions::default()
    };
    let lower_bound = "a lower bound: the listing stopped at the page cap";
    // (pages, gets): (rows, truncated, not_fetched, list_incomplete).
    for (pages, gets, expected) in [
        (3, 5, (5, false, 0, false)),
        (3, 2, (2, true, 3, false)),
        (2, 5, (4, true, 0, true)),
        (2, 1, (1, true, 3, true)),
    ] {
        let report = run(&store, &capped(pages, gets)).await;
        let claims = ok(&report.status.claims);
        assert_eq!(
            (
                claims.claims.len(),
                claims.truncated,
                claims.not_fetched,
                claims.list_incomplete
            ),
            expected,
            "{pages} pages, {gets} gets"
        );
        let text = render(&report);
        assert_eq!(text.contains("  truncated: "), expected.1, "{text}");
        assert_eq!(text.contains(lower_bound), expected.3, "{text}");
        assert_eq!(text.contains("  list_incomplete: "), expected.3, "{text}");
        assert_eq!(
            text.contains("raise --max-claim-gets"),
            expected.2 > 0,
            "{text}"
        );
        if expected.1 {
            let count = format!("  truncated: not_fetched={}", expected.2);
            assert!(text.contains(&count), "{text}");
        }
    }
}

// ---------------------------------------------------------------------------
// Store failures
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_failed_prefix_is_its_own_unavailable_section_and_a_non_zero_exit() {
    let tenant = TenantId::new("faulted").hash();
    for prefix in [MAINTAIN, QUERY, GATEWAY, CLAIMS] {
        let store = MemoryStore::new();
        beat(&store, 1, 1, 0, 0).await;
        query_beat(&store, 1, 0).await;
        gateway_beat(&store, 1, Some(9), 0, 0).await;
        claim(
            &store,
            WorkIdentity::new(tenant, Signal::Logs, 0, HOUR),
            1,
            0,
        )
        .await;
        provision(&store, &tenant, Signal::Logs, 2).await;
        let store = FaultStore::new(
            store,
            FaultPlan::empty().with_rule(
                Rule::new(
                    Op::List,
                    ScriptedFault::Transient("scripted outage".to_string()),
                )
                .with_key_contains(prefix),
            ),
        );
        let report = run(&store, &claims_for(tenant, 72)).await;
        assert_eq!(store.fault_count(Op::List, FaultKind::Transient), 1);
        assert_eq!(exit_code(&report.status), 3, "{prefix}");
        assert_eq!(SECTION_UNREAD_EXIT, 3);

        let ClusterStatus {
            maintain_workers,
            query_workers,
            gateways,
            ownership,
            claims,
            ..
        } = &report.status;
        let text = render(&report);
        let printed = |section: &str, error: &str| {
            let block = format!("\n{section}: unavailable reason=store_error\n  error: {error}\n");
            assert!(text.contains(&block), "{text}");
        };
        if prefix == MAINTAIN {
            assert!(unread(maintain_workers).contains("scripted outage"));
            printed("maintain_workers", unread(maintain_workers));
            // Owners are computed over the workers that could not be read.
            assert!(unread(ownership).contains("scripted outage"));
            printed("ownership", unread(ownership));
        } else {
            assert_eq!(live_ids(ok(maintain_workers)), [id(1)]);
            assert_eq!(
                ok(ownership).share.workers,
                [WorkerUnits {
                    id: id(1),
                    units: 2
                }]
            );
        }
        if prefix == QUERY {
            assert!(unread(query_workers).contains("scripted outage"));
            printed("query_workers", unread(query_workers));
        } else {
            assert_eq!(ok(query_workers).workers.len(), 1);
        }
        if prefix == GATEWAY {
            assert!(unread(gateways).contains("scripted outage"));
            printed("gateways", unread(gateways));
        } else {
            assert_eq!(ok(gateways).workers.len(), 1);
        }
        if prefix == CLAIMS {
            assert!(unread(claims).contains("scripted outage"));
            printed("claims", unread(claims));
        } else {
            assert_eq!(ok(claims).claims.len(), 1);
            assert!(!ok(claims).claims[0].unidentified);
        }
    }
}

/// One failed LIST or one failed GET of the gateway records changes no other
/// section, and is the only reason for the exit code.
#[tokio::test]
async fn a_failed_read_of_the_gateway_records_leaves_the_other_sections_as_they_were() {
    let tenant = TenantId::new("faulted").hash();
    let store = Arc::new(MemoryStore::new());
    beat(&store, 1, 1, 0, 0).await;
    query_beat(&store, 1, 0).await;
    gateway_beat(&store, 1, Some(9), 0, 0).await;
    gateway_beat(&store, 2, Some(9), 0, 0).await;
    claim(
        &store,
        WorkIdentity::new(tenant, Signal::Logs, 0, HOUR),
        1,
        0,
    )
    .await;
    provision(store.as_ref(), &tenant, Signal::Logs, 2).await;
    let options = claims_for(tenant, 72);
    let healthy = run(store.as_ref(), &options).await;
    assert_eq!(ok(&healthy.status.gateways).workers.len(), 2);
    assert_eq!(exit_code(&healthy.status), 0);

    // The GET that fails is the second one: the record read before it is not
    // reported as the whole registry.
    for (op, key) in [
        (Op::List, GATEWAY.to_string()),
        (Op::Get, gateway_worker_key(&id(2))),
    ] {
        let outage = ScriptedFault::Transient("scripted outage".to_string());
        let faulty = FaultStore::new(
            store.clone(),
            FaultPlan::empty().with_rule(Rule::new(op, outage).with_key_contains(&key)),
        );
        let report = run(&faulty, &options).await;
        assert_eq!(faulty.fault_count(op, FaultKind::Transient), 1, "{op:?}");
        let error = "transient error: scripted outage";
        assert_eq!(unread(&report.status.gateways), error, "{op:?}");
        assert_eq!(exit_code(&report.status), 3, "{op:?}");
        let text = render(&report);
        let block = format!("\ngateways: unavailable reason=store_error\n  error: {error}\n");
        assert!(text.contains(&block), "{text}");
        let others = ClusterStatus {
            gateways: healthy.status.gateways.clone(),
            ..report.status
        };
        assert_eq!(others, healthy.status, "{op:?}");
    }
}

/// What the bucket answers for one signal's shard count.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Count {
    Known(u32),
    NoRecord,
    /// A record this build cannot decode.
    Garbled,
    /// A record whose GET fails.
    Failed,
}

/// The error text of a [`Count::Failed`] read.
fn outage(tenant: &TenantHash, signal: Signal) -> String {
    let name = printed_signal(signal);
    format!(
        "object store error on provisioning record \"{}\": transient error: scripted outage of \
         {name}",
        ravel_catalog::provisioning_key(tenant, signal)
    )
}

/// One live worker, one running claim on shard 0 of each signal, and `counts`
/// for metrics, logs and spans.
async fn shard_counts(
    tenant: &TenantHash,
    counts: [Count; 3],
) -> Recorder<FaultStore<MemoryStore>> {
    let store = MemoryStore::new();
    beat(&store, 1, 1, 0, 0).await;
    let mut plan = FaultPlan::empty();
    for (signal, count) in SIGNALS.into_iter().zip(counts) {
        claim(&store, WorkIdentity::new(*tenant, signal, 0, HOUR), 1, 0).await;
        let key = ravel_catalog::provisioning_key(tenant, signal);
        match count {
            Count::Known(shards) => provision(&store, tenant, signal, shards).await,
            Count::NoRecord => {}
            Count::Garbled => {
                store
                    .put(&key, Bytes::from_static(b"\xff"), PutOptions::default())
                    .await
                    .expect("put");
            }
            Count::Failed => {
                // The record exists: a read that fails must not look like a
                // record that is absent.
                provision(&store, tenant, signal, 2).await;
                let error = outage(tenant, signal);
                let (_, message) = error.split_once("transient error: ").expect("a prefix");
                plan = plan.with_rule(
                    Rule::new(Op::Get, ScriptedFault::Transient(message.to_string()))
                        .with_key_contains(key),
                );
            }
        }
    }
    Recorder::new(FaultStore::new(store, plan))
}

fn tenant_lists(store: &Recorder<impl ObjectStoreBackend>, tenant: &TenantHash) -> usize {
    let prefix = format!("t/{}/", tenant.to_hex());
    store.counts().get(&("LIST", prefix)).copied().unwrap_or(0)
}

/// Which of the claims [`shard_counts`] made are named.
fn named_claims(report: &Report, tenant: &TenantHash) -> [bool; 3] {
    let claims = ok(&report.status.claims);
    assert_eq!(claims.claims.len(), 3, "no claim is dropped");
    SIGNALS.map(|signal| {
        let row = row(claims, WorkIdentity::new(*tenant, signal, 0, HOUR));
        assert_eq!(row.unit.is_none(), row.unidentified);
        !row.unidentified
    })
}

fn naming_incomplete(signal: &str) -> String {
    format!(
        "  naming incomplete for signal={signal}: its shard count could not be read, so a claim \
         of this tenant on it is listed as unidentified\n"
    )
}

/// The report's JSON as `--json` prints it.
fn printed_json(report: &Report) -> Value {
    let mut out = Vec::new();
    ravel_cli::agents::emit(&mut out, true, &report.status, |_| String::new()).expect("emit");
    serde_json::from_slice(&out).expect("JSON")
}

/// A failed read with no known count beside it says nothing about the tenant:
/// not that it has data, not that it is unknown.
#[tokio::test]
async fn a_failed_shard_count_read_with_no_known_count_makes_ownership_unavailable() {
    use Count::{Failed, Garbled, NoRecord};
    let tenant = TenantId::new("faulted").hash();
    for counts in [
        [NoRecord, Failed, NoRecord],
        [Failed, NoRecord, Failed],
        [Garbled, Failed, NoRecord],
        [Failed, Failed, Failed],
    ] {
        let store = shard_counts(&tenant, counts).await;
        let report = run(&store, &claims_for(tenant, 72)).await;
        let failed: Vec<Signal> = SIGNALS
            .into_iter()
            .zip(counts)
            .filter_map(|(signal, count)| (count == Failed).then_some(signal))
            .collect();
        assert_eq!(
            store.inner.fault_count(Op::Get, FaultKind::Transient),
            failed.len() as u64,
            "{counts:?}"
        );
        let errors: Vec<String> = failed
            .iter()
            .map(|signal| outage(&tenant, *signal))
            .collect();
        let error = format!("reading the tenant's shard counts: {}", errors.join("; "));
        assert_eq!(tenant_lists(&store, &tenant), 0, "{counts:?}");
        assert_eq!(unread(&report.status.ownership), error, "{counts:?}");
        assert_eq!(exit_code(&report.status), 3, "{counts:?}");
        assert_eq!(
            printed_json(&report)["ownership"],
            serde_json::json!({
                "status": "unavailable",
                "reason": "store_error",
                "error": error,
            })
        );
        let text = render(&report);
        let block = format!("\nownership: unavailable reason=store_error\n  error: {error}\n");
        assert!(text.contains(&block), "{text}");
        assert!(!text.contains("unknown_tenant"), "{text}");
        assert_eq!(named_claims(&report, &tenant), [false; 3], "{counts:?}");
        for (signal, count) in SIGNALS.into_iter().zip(counts) {
            assert_eq!(
                text.contains(&naming_incomplete(&printed_signal(signal))),
                count == Failed,
                "{signal:?} of {counts:?}: {text}"
            );
        }
    }
}

/// The rows, the counts and the named claims of the signals that are known are
/// kept; the failed ones are named with their error.
#[tokio::test]
async fn a_failed_shard_count_read_beside_a_known_one_keeps_the_known_rows_and_exits_3() {
    use Count::{Failed, Known, NoRecord};
    let tenant = TenantId::new("faulted").hash();
    for (counts, left_out) in [
        ([Known(2), Failed, Known(3)], 1),
        ([Failed, Failed, Known(1)], 2),
        ([NoRecord, Known(4), Failed], 2),
    ] {
        let store = shard_counts(&tenant, counts).await;
        let report = run(&store, &claims_for(tenant, 72)).await;
        let mut rows = Vec::new();
        let mut unread_signals = Vec::new();
        for (signal, count) in SIGNALS.into_iter().zip(counts) {
            if let Known(shards) = count {
                rows.extend((0..shards).map(|shard| UnitRow {
                    signal,
                    shard: Some(shard),
                    owner: Some(id(1)),
                    not_enumerated: false,
                }));
                continue;
            }
            rows.push(UnitRow {
                signal,
                shard: None,
                owner: None,
                not_enumerated: true,
            });
            if count == Failed {
                unread_signals.push(UnreadSignal {
                    signal,
                    error: outage(&tenant, signal),
                });
            }
        }
        assert_eq!(
            store.inner.fault_count(Op::Get, FaultKind::Transient),
            unread_signals.len() as u64
        );
        let units = rows.iter().filter(|row| !row.not_enumerated).count() as u64;
        assert_eq!(
            *ok(&report.status.ownership),
            Ownership {
                scope: "(tenant, signal, shard) units of the discovery loop".to_string(),
                members: OwnershipMembers::Unverified,
                cycle: None,
                complete: false,
                tenants_left_out: 1,
                pairs_left_out: left_out,
                share: ravel_fleet::cluster_status::OwnershipShare {
                    workers: vec![WorkerUnits { id: id(1), units }],
                    largest_over_mean: Some(1.0),
                    unread_signals,
                },
                tenant: Some(TenantUnits {
                    tenant_hash: tenant,
                    unknown_tenant: false,
                    units: rows,
                }),
            },
            "{counts:?}"
        );
        assert_eq!(exit_code(&report.status), 3, "{counts:?}");
        assert_eq!(tenant_lists(&store, &tenant), 0, "{counts:?}");
        assert_eq!(
            named_claims(&report, &tenant),
            counts.map(|count| matches!(count, Known(_))),
            "{counts:?}"
        );
        let text = render(&report);
        for (signal, count) in SIGNALS.into_iter().zip(counts) {
            let name = printed_signal(signal);
            let error = format!(
                "  unit signal={name} not_enumerated: the shard count could not be read: {}\n",
                outage(&tenant, signal)
            );
            assert_eq!(text.contains(&error), count == Failed, "{text}");
            assert_eq!(
                text.contains(&naming_incomplete(&name)),
                count == Failed,
                "{text}"
            );
            let no_record = format!(
                "  unit signal={name} not_enumerated: the bucket has no readable shard count for \
                 this signal\n"
            );
            assert_eq!(text.contains(&no_record), count == NoRecord, "{text}");
        }
    }

    // The JSON of the first case, by field name.
    let store = shard_counts(&tenant, [Known(2), Failed, Known(3)]).await;
    let json = printed_json(&run(&store, &claims_for(tenant, 72)).await);
    let ownership = &json["ownership"];
    assert_eq!(ownership["status"], "ok");
    assert_eq!(ownership["complete"], false);
    assert_eq!(ownership["pairs_left_out"], 1);
    assert_eq!(
        ownership["unread_signals"],
        serde_json::json!([{ "signal": "logs", "error": outage(&tenant, Signal::Logs) }])
    );
}

fn printed_signal(signal: Signal) -> String {
    format!("{signal:?}").to_lowercase()
}

/// No record is not a failure, beside known counts or alone; nor is a record
/// this build cannot use, which the store did give.
#[tokio::test]
async fn a_signal_with_no_record_and_no_failed_read_exits_0() {
    use Count::{Garbled, Known, NoRecord};
    let tenant = TenantId::new("faulted").hash();
    for (counts, left_out, lists) in [
        ([Known(2), NoRecord, Known(3)], 1, 0),
        ([Known(2), Garbled, Known(3)], 1, 0),
        ([NoRecord, NoRecord, NoRecord], 0, 1),
    ] {
        let store = shard_counts(&tenant, counts).await;
        let report = run(&store, &claims_for(tenant, 72)).await;
        assert_eq!(store.inner.fault_count(Op::Get, FaultKind::Transient), 0);
        assert_eq!(exit_code(&report.status), 0, "{counts:?}");
        assert_eq!(tenant_lists(&store, &tenant), lists, "{counts:?}");
        let ownership = ok(&report.status.ownership);
        assert_eq!(
            (ownership.complete, ownership.pairs_left_out),
            (left_out == 0, left_out)
        );
        assert_eq!(ownership.share.unread_signals, []);
        let units = ownership.tenant.as_ref().expect("rows");
        assert_eq!(units.unknown_tenant, lists == 1, "{counts:?}");
        assert_eq!(
            units
                .units
                .iter()
                .map(|row| (row.signal, row.shard, row.owner, row.not_enumerated))
                .collect::<Vec<_>>(),
            if lists == 1 {
                vec![]
            } else {
                vec![
                    (Signal::Metrics, Some(0), Some(id(1)), false),
                    (Signal::Metrics, Some(1), Some(id(1)), false),
                    (Signal::Logs, None, None, true),
                    (Signal::Spans, Some(0), Some(id(1)), false),
                    (Signal::Spans, Some(1), Some(id(1)), false),
                    (Signal::Spans, Some(2), Some(id(1)), false),
                ]
            },
            "{counts:?}"
        );
        assert_eq!(
            named_claims(&report, &tenant),
            counts.map(|count| matches!(count, Known(_)))
        );
        let text = render(&report);
        assert!(!text.contains("naming incomplete"), "{text}");
        assert!(printed_json(&report)["ownership"]["unread_signals"].is_null());
    }
}

/// Records this build cannot decode are not failed reads, and they show that
/// the tenant exists, so nothing is listed.
#[tokio::test]
async fn undecodable_records_for_every_signal_leave_ownership_ok_with_no_listing() {
    let tenant = TenantId::new("faulted").hash();
    let store = shard_counts(&tenant, [Count::Garbled; 3]).await;
    let report = run(&store, &claims_for(tenant, 72)).await;
    assert_eq!(store.inner.fault_count(Op::Get, FaultKind::Transient), 0);
    for signal in SIGNALS {
        let key = ravel_catalog::provisioning_key(&tenant, signal);
        assert_eq!(store.counts().get(&("GET", key)), Some(&1), "{signal:?}");
    }
    assert_eq!(tenant_lists(&store, &tenant), 0);
    assert_eq!(
        *ok(&report.status.ownership),
        Ownership {
            scope: "(tenant, signal, shard) units of the discovery loop".to_string(),
            members: OwnershipMembers::Unverified,
            cycle: None,
            complete: false,
            tenants_left_out: 1,
            pairs_left_out: 3,
            share: ravel_fleet::cluster_status::OwnershipShare {
                workers: vec![WorkerUnits {
                    id: id(1),
                    units: 0
                }],
                largest_over_mean: None,
                unread_signals: vec![],
            },
            tenant: Some(TenantUnits {
                tenant_hash: tenant,
                unknown_tenant: false,
                units: SIGNALS
                    .map(|signal| UnitRow {
                        signal,
                        shard: None,
                        owner: None,
                        not_enumerated: true,
                    })
                    .to_vec(),
            }),
        }
    );
    assert_eq!(exit_code(&report.status), 0);
}

/// Owners need the maintain registry and the tenant's records: when reads of
/// both fail, the one error names both, the registry first.
#[tokio::test]
async fn a_failed_registry_and_a_failed_tenant_read_are_both_named() {
    use Count::{Failed, Garbled, Known, NoRecord};
    let tenant = TenantId::new("faulted").hash();
    let registry = "owners are computed over the maintain workers, which could not be read: \
                    transient error: registry outage";
    let logs = outage(&tenant, Signal::Logs);
    let spans = outage(&tenant, Signal::Spans);
    let listing = "listing the tenant's prefix: transient error: listing outage";
    for (counts, list_fails, error) in [
        (
            [NoRecord, Failed, NoRecord],
            false,
            format!("{registry}; reading the tenant's shard counts: {logs}"),
        ),
        // A known count does not hide the failed ones: no row is reported.
        (
            [Known(2), Failed, Failed],
            false,
            format!("{registry}; reading the tenant's shard counts: {logs}; {spans}"),
        ),
        ([NoRecord; 3], true, format!("{registry}; {listing}")),
        // The registry alone.
        ([Known(2), Garbled, NoRecord], false, registry.to_string()),
        ([NoRecord; 3], false, registry.to_string()),
    ] {
        let Recorder { inner, .. } = shard_counts(&tenant, counts).await;
        let outage_of = |prefix: String, text: &str| {
            Rule::new(Op::List, ScriptedFault::Transient(text.to_string()))
                .with_key_contains(prefix)
        };
        let mut plan =
            FaultPlan::empty().with_rule(outage_of(MAINTAIN.to_string(), "registry outage"));
        if list_fails {
            plan = plan.with_rule(outage_of(
                format!("t/{}/", tenant.to_hex()),
                "listing outage",
            ));
        }
        let store = FaultStore::new(inner, plan);
        let report = run(&store, &claims_for(tenant, 72)).await;
        assert_eq!(
            store.fault_count(Op::List, FaultKind::Transient),
            1 + u64::from(list_fails),
            "{counts:?}"
        );
        assert_eq!(
            store.inner().fault_count(Op::Get, FaultKind::Transient),
            counts.iter().filter(|count| **count == Failed).count() as u64,
            "{counts:?}"
        );
        assert_eq!(unread(&report.status.ownership), error, "{counts:?}");
        assert_eq!(printed_json(&report)["ownership"]["error"], error);
        let text = render(&report);
        let block = format!("\nownership: unavailable reason=store_error\n  error: {error}\n");
        assert!(text.contains(&block), "{text}");
        assert_eq!(exit_code(&report.status), 3, "{counts:?}");
    }
}

/// The LIST that tells an unknown tenant from one with data is a read like any
/// other.
#[tokio::test]
async fn a_failed_listing_of_the_tenant_makes_ownership_unavailable() {
    let tenant = TenantId::new("faulted").hash();
    let store = MemoryStore::new();
    beat(&store, 1, 1, 0, 0).await;
    let store = FaultStore::new(
        store,
        FaultPlan::empty().with_rule(
            Rule::new(
                Op::List,
                ScriptedFault::Transient("scripted outage".to_string()),
            )
            .with_key_contains(format!("t/{}/", tenant.to_hex())),
        ),
    );
    let report = run(&store, &claims_for(tenant, 72)).await;
    assert_eq!(store.fault_count(Op::List, FaultKind::Transient), 1);
    assert_eq!(
        unread(&report.status.ownership),
        "listing the tenant's prefix: transient error: scripted outage"
    );
    assert_eq!(exit_code(&report.status), 3);
}

/// Without the tenant hash scheme there is no tenant hash, and everything that
/// needs none is still reported.
#[tokio::test]
async fn a_failed_read_of_the_tenant_hash_scheme_leaves_the_other_sections() {
    let store = shard_counts(&TenantId::new("acme").hash(), [Count::Known(1); 3]).await;
    let Recorder { inner, .. } = store;
    let store = Recorder::new(FaultStore::new(
        inner,
        FaultPlan::empty().with_rule(
            Rule::new(
                Op::Get,
                ScriptedFault::Transient("scripted outage".to_string()),
            )
            .with_key_contains("sys/tenancy"),
        ),
    ));
    let tenant = hash_tenant(&store, ConfiguredScheme::Unspecified, "acme")
        .await
        .expect("a store failure is not a refusal");
    let failed = "failed to fetch sys/tenancy: transient error: scripted outage";
    assert_eq!(tenant, Err(failed.to_string()));
    assert_eq!(store.inner.fault_count(Op::Get, FaultKind::Transient), 1);
    assert_eq!(
        store.counts(),
        counts(&[("GET", "sys/tenancy".to_string(), 1)])
    );

    let options = StatusOptions {
        tenant: Some(tenant),
        ..StatusOptions::default()
    };
    let report = run(&store, &options).await;
    let error = format!("hashing the tenant: {failed}");
    assert_eq!(unread(&report.status.ownership), error);
    assert_eq!(exit_code(&report.status), 3);
    assert_eq!(live_ids(ok(&report.status.maintain_workers)), [id(1)]);
    assert_eq!(ok(&report.status.query_workers).workers, []);
    let claims = ok(&report.status.claims);
    assert_eq!(claims.claims.len(), 3);
    assert!(claims.claims.iter().all(|row| row.unidentified));
    // No request names a tenant.
    for (op, key) in store.counts().keys() {
        assert!(!key.starts_with("t/"), "{op} {key}");
    }
    let text = render(&report);
    for said in [
        format!("\nownership: unavailable reason=store_error\n  error: {error}\n"),
        "  unidentified: the tenant could not be hashed, so none of its claims is named\n"
            .to_string(),
    ] {
        assert!(text.contains(&said), "{said:?} in {text}");
    }
    assert!(!text.contains("tenant_hash="), "{text}");
}

/// The scheme decision is the one every other command makes: the bucket's
/// marker decides, and a flag that disagrees with it is refused.
#[tokio::test]
async fn hash_tenant_follows_the_marker_and_refuses_a_flag_that_disagrees() {
    use prost::Message as _;
    let key = [5u8; 32];
    let keyed = || ConfiguredScheme::Keyed(Box::new(key));
    let acme = TenantId::new("acme");
    let unkeyed = TenantHashScheme::V1Unkeyed.hash(&acme);

    let store = MemoryStore::new();
    let hashed = hash_tenant(&store, ConfiguredScheme::Unspecified, "acme").await;
    assert_eq!(hashed.expect("no marker"), Ok(unkeyed));
    let refused = hash_tenant(&store, keyed(), "acme").await;
    let refused = refused.expect_err("a key and no marker").to_string();
    assert!(
        refused.contains("refusing to hash tenants under a key"),
        "{refused}"
    );

    let marker = ravel_proto::sys::v1::TenancyMarker {
        format_version: 1,
        scheme: ravel_proto::sys::v1::TenantHashScheme::V2Keyed as i32,
        key_fingerprint: ravel_types::tenant_key_fingerprint(&key).to_vec(),
        created_unix_ns: 1,
    };
    store
        .put(
            "sys/tenancy",
            marker.encode_to_vec().into(),
            PutOptions::default(),
        )
        .await
        .expect("put the marker");
    let hashed = hash_tenant(&store, keyed(), "acme").await;
    let expected = TenantHashScheme::v2_from_deployment_key(&key).hash(&acme);
    assert_ne!(expected, unkeyed);
    assert_eq!(hashed.expect("the bucket's key"), Ok(expected));
    hash_tenant(&store, ConfiguredScheme::Unspecified, "acme")
        .await
        .expect_err("a keyed bucket needs its key");
}

/// A marker that was read and does not decode is not a failed read.
#[tokio::test]
async fn a_tenancy_marker_that_does_not_decode_is_refused() {
    let store = MemoryStore::new();
    store
        .put(
            "sys/tenancy",
            Bytes::from_static(GARBLED_MARKER.as_bytes()),
            PutOptions::default(),
        )
        .await
        .expect("put the marker");
    let refused = hash_tenant(&store, ConfiguredScheme::Unspecified, "acme")
        .await
        .expect_err("a marker that does not decode")
        .to_string();
    assert!(
        refused.starts_with("sys/tenancy failed to decode: "),
        "{refused}"
    );
}

// ---------------------------------------------------------------------------
// Text
// ---------------------------------------------------------------------------

/// The whole text of a report that has every kind of line but the caps' and the
/// failures', which their own tests cover.
#[tokio::test]
async fn the_text_report_says_what_the_json_does() {
    let store = MemoryStore::new();
    let tenant = TenantId::new("printed").hash();
    beat(&store, 1, 1, 5 * NS_PER_SEC, 0).await;
    beat(&store, 2, 1, NS_PER_HOUR, 0).await;
    beat(&store, 3, 1, 4 * NS_PER_MIN, 4 * NS_PER_MIN).await;
    beat(&store, 4, 2, 0, 0).await;
    let query = query_beat(&store, 1, NS_PER_SEC).await.process_id();
    gateway_beat(&store, 1, Some(9), 5 * NS_PER_SEC, 0).await;
    gateway(2, Some(9), "gateway-2:4320")
        .mark_drained(&store)
        .await
        .expect("drain");
    gateway_beat(&store, 3, Some(9), 4 * NS_PER_MIN, 4 * NS_PER_MIN).await;
    provision(&store, &tenant, Signal::Logs, 1).await;
    let unit = WorkIdentity::new(tenant, Signal::Logs, 0, HOUR - 2);
    claim(&store, unit, 1, 10 * NS_PER_SEC).await;
    claim(
        &store,
        WorkIdentity::new(tenant, Signal::Logs, 0, HOUR - 30),
        1,
        25 * NS_PER_HOUR,
    )
    .await;

    let options = StatusOptions {
        maintain_keys: Some(maintain_keys(1)),
        ..claims_for(tenant, 72)
    };
    let expected = format!(
        "\
now=2027-01-15T08:30:00.000Z now_unix_ns=1800001800000000000 (this host's clock; liveness is judged against it)
liveness_window maintain=3m query=3m gateway=3m
tenant_hash={tenant}

responder: unavailable reason=no_server
  the answer was read from the bucket; no server answered

maintain_workers: ok
  key_source=file
  worker 00000000-0000-0000-0000-000000000001 state=live verified=true age=5s heartbeat=2027-01-15T08:29:55.000Z started=2027-01-15T06:30:00.000Z last_modified=- version=- mode=- advertised_address=- info_rejected=-
  worker 00000000-0000-0000-0000-000000000002 state=stale verified=true age=1h heartbeat=2027-01-15T07:30:00.000Z started=2027-01-15T06:30:00.000Z last_modified=- version=- mode=- advertised_address=- info_rejected=-
  worker 00000000-0000-0000-0000-000000000003 state=stale verified=false age=4m heartbeat=- started=- last_modified=2027-01-15T08:26:00.000Z version=- mode=- advertised_address=- info_rejected=-
  reject sys/maintain/workers/00000000-0000-0000-0000-000000000004 reason=bad_mac
  hint: {KEY_FILE_HINT}

query_workers: ok
  no --fragment-key-file was given: every record below is unverified
  worker {query} state=live verified=false age=1s heartbeat=2027-01-15T08:29:59.000Z started=- last_modified=- fragment_endpoint=10.0.0.1:9443 protocol_version=3 version=- mode=- info_rejected=-

gateways: ok
  no --tenant-hash-key-file was given: every record below is unverified
  on a bucket with a deployment key, pass it before the subcommand: ravel-cli --tenant-hash-key-file <PATH> cluster status
  gateway 00000000-0000-0000-0000-000000000001 state=live verified=false age=5s heartbeat=2027-01-15T08:29:55.000Z started=2027-01-15T06:30:00.000Z last_modified=- version=0.42.0 mode=gateway advertised_address=- info_rejected=-
  gateway 00000000-0000-0000-0000-000000000002 state=drained verified=false age=- heartbeat=- started=2027-01-15T06:30:00.000Z last_modified=- version=0.42.0 mode=gateway advertised_address=gateway-2:4320 info_rejected=-
  gateway 00000000-0000-0000-0000-000000000003 state=stale verified=false age=4m heartbeat=- started=- last_modified=2027-01-15T08:26:00.000Z version=- mode=- advertised_address=- info_rejected=-

ownership: ok
  scope=(tenant, signal, shard) units of the discovery loop
  members=verified complete=false
  pairs_left_out=2: the counts below leave out that many signals of the tenant
  worker 00000000-0000-0000-0000-000000000001 units=1
  largest_over_mean=1.00
  unit signal=metrics not_enumerated: the bucket has no readable shard count for this signal
  unit signal=logs shard=0 owner=00000000-0000-0000-0000-000000000001
  unit signal=spans not_enumerated: the bucket has no readable shard count for this signal

claims: ok
  claim {work_id} signal=logs shard=0 hour=499998 (2027-01-15T06:00:00.000Z) state=running owner=00000000-0000-0000-0000-000000000001 attempt=00000000-0000-0000-0000-000000000065 renewals=0 age=10s lease=5m lease_expired=false
  past_lease_cap=1 claims last written more than 24 h ago were not read
",
        tenant = tenant.to_hex(),
        work_id = unit.work_id().hex(),
    );
    let report = run(&store, &options).await;
    assert_eq!(render(&report), expected);

    // The same report's JSON, by field name.
    let mut out = Vec::new();
    ravel_cli::agents::emit(&mut out, true, &report.status, |_| String::new()).expect("emit");
    let json: Value = serde_json::from_slice(&out).expect("JSON");
    let maintain = &json["maintain_workers"];
    let claims = &json["claims"];
    for (value, expected) in [
        (&json["schema"], Value::from(2)),
        (&json["responder"]["status"], "unavailable".into()),
        (&json["responder"]["reason"], "no_server".into()),
        (&maintain["status"], "ok".into()),
        (&maintain["read_unix_ns"], T0.into()),
        (&maintain["key_source"], "file".into()),
        (&maintain["hint"], KEY_FILE_HINT.into()),
        (&maintain["liveness_window_ns"], WINDOW_NS.into()),
        (&maintain["workers"][0]["state"], "live".into()),
        (&maintain["workers"][0]["verified"], true.into()),
        (&maintain["rejects"][0]["reason"], "bad_mac".into()),
        (
            &json["query_workers"]["workers"][0]["verified"],
            false.into(),
        ),
        (&json["gateways"]["status"], "ok".into()),
        (&json["gateways"]["workers"][0]["mode"], "gateway".into()),
        (&json["ownership"]["members"], "verified".into()),
        (&json["ownership"]["complete"], false.into()),
        (
            &json["ownership"]["tenant"]["units"][0]["not_enumerated"],
            true.into(),
        ),
        (&claims["claims"][0]["unidentified"], false.into()),
        (&claims["claims"][0]["lease_expired"], false.into()),
        (&claims["claims"][0]["unit"]["hour"], (HOUR - 2).into()),
        (&claims["past_lease_cap"], 1.into()),
        (&claims["truncated"], false.into()),
        (&claims["not_fetched"], 0.into()),
        (&claims["list_incomplete"], false.into()),
    ] {
        assert_eq!(*value, expected, "{json:#}");
    }

    // Without a key and a tenant the text says what that means.
    let text = render(&run(&store, &StatusOptions::default()).await);
    for said in [
        "  key_source=none\n  no --maintain-key-file was given: every record below is unverified\n",
        " unidentified state=running ",
        "  unidentified: pass --tenant to name that tenant's claims\n",
    ] {
        assert!(text.contains(said), "{said:?} in {text}");
    }
    assert!(!text.contains("tenant_hash="), "{text}");
    let unkeyed = render(&run(&store, &claims_for(tenant, 1)).await);
    for said in [
        "  members=unverified complete=false\n  \
         the owners below are computed from unverified members\n",
        "  unidentified: not a claim of this tenant in the last 1 hours (--claim-hours) on a \
         shard listed under ownership\n",
    ] {
        assert!(unkeyed.contains(said), "{said:?} in {unkeyed}");
    }
}

// ---------------------------------------------------------------------------
// The binary
// ---------------------------------------------------------------------------

/// The built binary with no store flag or credential from the environment.
fn binary(args: &[&str]) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_ravel-cli"));
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("RAVEL_") {
            command.env_remove(name);
        }
    }
    command.args(args).output().expect("run ravel-cli")
}

fn stdout(output: &Output) -> String {
    String::from_utf8(output.stdout.clone()).expect("utf-8")
}

#[test]
fn cluster_status_refuses_the_default_memory_store() {
    for tail in [&[][..], &["--json"][..], &["--tenant", "acme"][..]] {
        let args: Vec<&str> = ["cluster", "status"].iter().chain(tail).copied().collect();
        let output = binary(&args);
        assert_eq!(output.status.code(), Some(1), "{args:?}");
        assert_eq!(stdout(&output), "", "{args:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("cluster status needs --store"),
            "{args:?}: {stderr}"
        );
    }
}

/// An empty store the operator chose is read and reported as empty.
#[test]
fn the_binary_reports_a_chosen_store_on_stdout() {
    let (maintain, query) = (key_file(1), key_file(2));
    let path = |file: &tempfile::NamedTempFile| file.path().display().to_string();
    let output = binary(&[
        "--store",
        "memory",
        "cluster",
        "status",
        "--json",
        "--tenant",
        "acme",
        "--claim-hours",
        "5",
        "--maintain-key-file",
        &path(&maintain),
        "--fragment-key-file",
        &path(&query),
        "--max-claim-pages",
        "0",
        "--max-claim-gets",
        "7",
    ]);
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let status: ClusterStatus = serde_json::from_str(&stdout(&output)).expect("a ClusterStatus");
    assert_eq!(ok(&status.maintain_workers).key_source, KeySource::File);
    assert_eq!(ok(&status.maintain_workers).liveness_window_ns, WINDOW_NS);
    assert_eq!(ok(&status.query_workers).liveness_window_ns, WINDOW_NS);
    assert_eq!(ok(&status.gateways).liveness_window_ns, WINDOW_NS);
    let ownership = ok(&status.ownership);
    assert_eq!(
        ownership.tenant,
        Some(TenantUnits {
            tenant_hash: TenantId::new("acme").hash(),
            unknown_tenant: true,
            units: vec![],
        })
    );
    assert!(ok(&status.claims).list_incomplete, "zero pages");

    let output = binary(&["--store", "memory", "cluster", "status"]);
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let text = stdout(&output);
    assert!(text.starts_with("now="), "{text}");
    for section in [
        "\nmaintain_workers: ok\n  key_source=none\n",
        "\nquery_workers: ok\n",
        "\ngateways: ok\n  no gateway records: a process that runs the maintenance loop, as \
         --mode all does by default, writes none\n  a running gateway with no record is of an \
         earlier release or cannot write it: see its log\n\n",
        "\nclaims: ok\n  no claims read\n",
        "  no worker records\n",
    ] {
        assert!(text.contains(section), "{section:?} in {text}");
    }

    let output = binary(&[
        "--store",
        "memory",
        "cluster",
        "status",
        "--maintain-key-file",
        "/nonexistent/key",
    ]);
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("failed to read --maintain-key-file /nonexistent/key"),
        "{stderr}"
    );

    // The deployment key is read without `--tenant` too: gateway records are
    // verified with it.
    for (flags, refusal) in [
        (
            &["--tenant-hash-key-file", "/nonexistent/key"][..],
            "could not read --tenant-hash-key-file",
        ),
        (
            &["--tenant-hash-key-file", "k", "--tenant-hash-unkeyed"][..],
            "are mutually exclusive",
        ),
    ] {
        let args: Vec<&str> = ["--store", "memory"]
            .iter()
            .chain(flags)
            .chain(&["cluster", "status"])
            .copied()
            .collect();
        let output = binary(&args);
        assert_eq!(output.status.code(), Some(1), "{args:?}");
        assert_eq!(stdout(&output), "", "{args:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(refusal), "{args:?}: {stderr}");
    }
}

/// Bytes that are no protobuf message: field 0 with wire type 7.
const GARBLED_MARKER: &str = "\x07";
const REFUSED: (u16, &str) = (403, "<Error><Code>AccessDenied</Code></Error>");
const ABSENT: (u16, &str) = (404, "<Error><Code>NoSuchKey</Code></Error>");
const EMPTY_LIST: (u16, &str) = (
    200,
    "<ListBucketResult><IsTruncated>false</IsTruncated><KeyCount>0</KeyCount></ListBucketResult>",
);

/// `cluster status` with `tail`, against an S3 endpoint that gives `answer` for
/// each request line; the output and the request lines. A 206 answer is the
/// whole object, for a range that ends past it.
fn against_s3<B: AsRef<[u8]>>(
    top: &[&str],
    tail: &[&str],
    answer: impl Fn(&str) -> (u16, B) + Send + Sync + 'static,
) -> (Output, Vec<String>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let endpoint = format!("http://{}", listener.local_addr().expect("address"));
    let lines = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&lines);
    let answer = Arc::new(answer);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { return };
            let (seen, answer) = (Arc::clone(&seen), Arc::clone(&answer));
            std::thread::spawn(move || {
                use std::io::BufRead as _;
                let mut reader = std::io::BufReader::new(stream);
                let mut request = String::new();
                let _ = reader.read_line(&mut request);
                let mut header = String::new();
                while reader.read_line(&mut header).is_ok_and(|read| read > 2) {
                    header.clear();
                }
                let (code, body) = answer(&request);
                seen.lock().expect("lines").push(request);
                let body = body.as_ref();
                let range = if code == 206 {
                    format!(
                        "Content-Range: bytes 0-{}/{1}\r\n",
                        body.len() - 1,
                        body.len()
                    )
                } else {
                    String::new()
                };
                let mut stream = reader.into_inner();
                let _ = write!(
                    stream,
                    "HTTP/1.1 {code} Scripted\r\nContent-Type: application/xml\r\n\
                     ETag: \"scripted\"\r\nLast-Modified: Fri, 15 Jan 2027 08:00:00 GMT\r\n\
                     {range}Content-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(body);
            });
        }
    });
    let store = [
        "--store",
        "s3",
        "--s3-bucket",
        "scripted",
        "--s3-endpoint",
        &endpoint,
        "--s3-access-key",
        "test",
        "--s3-secret-key",
        "test",
    ];
    let args: Vec<&str> = store
        .iter()
        .chain(top)
        .chain(&["cluster", "status"])
        .chain(tail)
        .copied()
        .collect();
    let output = binary(&args);
    let lines = lines.lock().expect("lines").clone();
    (output, lines)
}

/// A store that refuses every request: each prefix is an unread section, the
/// report is still printed, and the exit code is 3.
#[test]
fn the_binary_exits_3_with_its_report_when_the_store_refuses() {
    for (tail, ownership) in [
        (&[][..], "reason=needs_tenant\n"),
        (
            &["--tenant", "acme"][..],
            "reason=store_error\n  error: hashing the tenant: failed to fetch sys/tenancy: ",
        ),
    ] {
        let (output, _) = against_s3(&[], tail, |_| REFUSED);
        assert_eq!(output.status.code(), Some(3), "{output:?}");
        let text = stdout(&output);
        for section in ["maintain_workers", "query_workers", "gateways", "claims"] {
            let block = format!("\n{section}: unavailable reason=store_error\n  error: ");
            assert!(text.contains(&block), "{section} in {text}");
        }
        let block = format!("\nownership: unavailable {ownership}");
        assert!(text.contains(&block), "{block:?} in {text}");
    }
}

/// `sys/tenancy` alone refused: the sections that need no tenant hash are
/// read and printed.
#[test]
fn the_binary_reports_the_other_sections_when_sys_tenancy_is_refused() {
    let (output, requests) = against_s3(&[], &["--json", "--tenant", "acme"], |request| {
        if request.contains("list-type=2") {
            EMPTY_LIST
        } else {
            REFUSED
        }
    });
    assert_eq!(output.status.code(), Some(3), "{output:?}");
    let status: ClusterStatus = serde_json::from_str(&stdout(&output)).expect("a ClusterStatus");
    assert_eq!(ok(&status.maintain_workers).workers, []);
    assert_eq!(ok(&status.query_workers).workers, []);
    assert_eq!(ok(&status.gateways).workers, []);
    assert_eq!(ok(&status.claims).claims.len(), 0);
    let error = unread(&status.ownership);
    assert!(
        error.starts_with("hashing the tenant: failed to fetch sys/tenancy: access denied: "),
        "{error}"
    );
    let gets: Vec<&String> = requests
        .iter()
        .filter(|request| !request.contains("list-type=2"))
        .collect();
    assert_eq!(gets, ["GET /scripted/sys/tenancy HTTP/1.1\r\n"]);

    // A refusal of the flags is not a store failure.
    let key = deployment_key_file(1);
    let path = key.path().display().to_string();
    let (output, _) = against_s3(
        &["--tenant-hash-key-file", &path],
        &["--tenant", "acme"],
        |_| ABSENT,
    );
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert_eq!(stdout(&output), "");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("refusing to hash tenants under a key"),
        "{stderr}"
    );
}

/// The top-level `--tenant-hash-key-file` reaches the gateway records, also
/// without `--tenant`, and costs no request.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_binary_verifies_gateway_records_with_the_tenant_hash_key_file() {
    // The binary judges age by the wall clock. A drained record has no age, and
    // a modification time in the future is always fetched, so the time the
    // three runs take does not matter.
    let store = MemoryStore::new();
    gateway(1, Some(9), "gateway-1:4320")
        .mark_drained(&store)
        .await
        .expect("write the drained stamp");
    let key = gateway_worker_key(&id(1));
    let got = store.get(&key, GetRange::Full).await.expect("read it back");
    let record = got.data.to_vec();
    let listing = format!(
        "<ListBucketResult><IsTruncated>false</IsTruncated><KeyCount>1</KeyCount><Contents>\
         <Key>{key}</Key><LastModified>2200-01-01T00:00:00.000Z</LastModified>\
         <ETag>\"scripted\"</ETag>\
         <Size>{}</Size></Contents></ListBucketResult>",
        record.len()
    );
    let (right, wrong) = (deployment_key_file(9), deployment_key_file(8));
    let path = |file: &tempfile::NamedTempFile| file.path().display().to_string();
    for (top, verified) in [
        (vec![], Some(false)),
        (
            vec!["--tenant-hash-key-file".to_string(), path(&right)],
            Some(true),
        ),
        (
            vec!["--tenant-hash-key-file".to_string(), path(&wrong)],
            None,
        ),
    ] {
        let (listing, record) = (listing.clone(), record.clone());
        let top: Vec<&str> = top.iter().map(String::as_str).collect();
        let (output, requests) = against_s3(&top, &["--json"], move |request| {
            if request.contains("prefix=sys%2Fgateway%2Fworkers%2F") {
                (200, listing.clone().into_bytes())
            } else if request.contains("list-type=2") {
                (EMPTY_LIST.0, EMPTY_LIST.1.as_bytes().to_vec())
            } else {
                (206, record.clone())
            }
        });
        assert_eq!(output.status.code(), Some(0), "{top:?}: {output:?}");
        let status: ClusterStatus =
            serde_json::from_str(&stdout(&output)).expect("a ClusterStatus");
        let gateways = ok(&status.gateways);
        let rows: Vec<_> = gateways
            .workers
            .iter()
            .map(|row| (row.id, row.state, row.verified, row.version.as_deref()))
            .collect();
        match verified {
            Some(verified) => {
                assert_eq!(
                    rows,
                    [(id(1), GatewayState::Drained, verified, Some("0.42.0"))]
                );
                assert_eq!(gateways.rejects, []);
            }
            None => {
                assert_eq!(rows, []);
                assert_eq!(
                    gateways.rejects,
                    [RejectedRecord {
                        key: key.clone(),
                        reason: RecordReject::BadMac,
                    }]
                );
            }
        }
        let gets: Vec<&String> = requests
            .iter()
            .filter(|request| !request.contains("list-type=2"))
            .collect();
        assert_eq!(gets, [&format!("GET /scripted/{key} HTTP/1.1\r\n")]);
    }
}

#[test]
fn the_binary_exits_1_with_no_report_when_sys_tenancy_does_not_decode() {
    let (output, requests) = against_s3(&[], &["--tenant", "acme"], |request| {
        if request.contains("list-type=2") {
            EMPTY_LIST
        } else if request.contains("/sys/tenancy ") {
            (200, GARBLED_MARKER)
        } else {
            ABSENT
        }
    });
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert_eq!(stdout(&output), "");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("sys/tenancy failed to decode: "),
        "{stderr}"
    );
    assert_eq!(requests, ["GET /scripted/sys/tenancy HTTP/1.1\r\n"]);
}

/// The one record a tenant has cannot be read.
#[test]
fn the_binary_exits_3_when_one_shard_count_is_refused() {
    let logs = ravel_catalog::provisioning_key(&TenantId::new("acme").hash(), Signal::Logs);
    let logs = format!("GET /scripted/{logs} ");
    let (output, requests) = against_s3(&[], &["--tenant", "acme"], move |request| {
        if request.contains("list-type=2") {
            EMPTY_LIST
        } else if request.starts_with(&logs) {
            REFUSED
        } else {
            ABSENT
        }
    });
    assert_eq!(output.status.code(), Some(3), "{output:?}");
    let text = stdout(&output);
    let block = "\nownership: unavailable reason=store_error\n  error: reading the tenant's shard \
                 counts: object store error on provisioning record ";
    assert!(text.contains(block), "{text}");
    assert!(text.contains("access denied: "), "{text}");
    for section in ["maintain_workers", "query_workers", "gateways", "claims"] {
        assert!(text.contains(&format!("\n{section}: ok\n")), "{text}");
    }
    assert!(
        !requests
            .iter()
            .any(|request| request.contains("list-type=2") && request.contains("prefix=t%2F")),
        "{requests:?}"
    );
    let provisioning = requests
        .iter()
        .filter(|request| request.contains("/prov "))
        .count();
    assert_eq!(provisioning, 3, "{requests:?}");
}

#[test]
fn help_names_every_flag_its_default_and_the_exit_codes() {
    let output = binary(&["cluster", "status", "--help"]);
    assert_eq!(output.status.code(), Some(0));
    let help = stdout(&output);
    let words = help.split_whitespace().collect::<Vec<_>>().join(" ");
    for flag in [
        "--json",
        "--tenant <TENANT>",
        "--claim-hours <N>",
        "--maintain-key-file <PATH>",
        "--fragment-key-file <PATH>",
        "--max-claim-pages <N>",
        "--max-claim-gets <N>",
    ] {
        assert!(help.contains(flag), "{flag} in {help}");
    }
    for said in [
        "[default: 72]",
        "[default: 100]",
        "[default: 1000]",
        "Exit codes: 0 when every section that was attempted was read, 3 when the report was \
         printed and at least one section is `unavailable` with `store_error` or `ownership` lists \
         `unread_signals`, 1 for any other error, 2 for a usage error",
        "Refuses to run without `--store`",
        "Gateway process records are verified with the deployment key of the top-level \
         `--tenant-hash-key-file`, given before the subcommand. Without it those records are \
         shown as unverified.",
    ] {
        assert!(words.contains(said), "{said:?} in {words}");
    }
}

/// The generated reference has the command and each of its flags.
#[test]
fn the_flag_reference_has_the_command() {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../docs/reference/ravel-cli-flags.md"
    );
    let doc = std::fs::read_to_string(path).expect("the reference");
    let (_, section) = doc
        .split_once("### cluster status\n")
        .expect("a heading for the command");
    let section = section.split("\n## ").next().expect("a section");
    for flag in [
        "--json",
        "--tenant",
        "--claim-hours",
        "--maintain-key-file",
        "--fragment-key-file",
        "--max-claim-pages",
        "--max-claim-gets",
    ] {
        assert!(section.contains(&format!("`{flag}")), "{flag} in {section}");
    }
}
