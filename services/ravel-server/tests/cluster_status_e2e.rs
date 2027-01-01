//! `GET /api/v1/admin/cluster` on the admin listener (ADR-5647), through real
//! server starts and HTTP. Every expected owner, count and reason is computed
//! from the bucket or written out, not read back from the route.
//!
//! A test that needs a tick, an age or a maintenance pass moves one
//! [`SteppedClock`], which the server, its store and tokio's timers share, and
//! waits for the answer to carry the new time. The two tests of a refused start
//! and the one of the public listener keep the wall clock: none of them waits
//! for a tick or reads an age.

#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/fragment_tls.rs"]
mod fragment_tls;
#[path = "support/stepped_clock.rs"]
mod stepped_clock;
#[path = "support/maintain_mode_all.rs"]
mod support;

use std::collections::{BTreeMap, HashMap};
use std::fmt::Debug;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{keys, publish, record};
use ravel_fleet::cluster_status::{
    ClaimRowState, ClaimUnit, ClusterStatus, KeySource, MaintainWorker, MaintainWorkerState,
    MaintainWorkers, Ownership, OwnershipMembers, QueryWorker, QueryWorkerState, Reason, Section,
    TenantUnits, UnitRow, WorkerUnits,
};
use ravel_fleet::gateway_workers::{GATEWAY_WORKERS_PREFIX, GatewayWorker};
use ravel_fleet::record_auth::{RecordReject, RejectedRecord};
use ravel_fleet::worker_info::ProcessInfo;
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{AttrValue, LogRecord, RlogConfig, RlogWriter, stream_attrs_bytes};
use ravel_maintain::worker_set::{
    MaintainMembership, MaintainRecordKeys, WorkerSet, heartbeat_key, owner, unit_key,
};
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault, Sequence,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, MultipartUpload, ObjectMeta,
    ObjectStoreBackend, PageToken, PutOptions, PutOutcome, StoreError, StoreMetrics, list_all,
};
use ravel_segment::{IngestBounds, SegmentIdentity, SegmentWriter, SeriesInput};
use ravel_server::cluster::{CYCLE_PANICKED_ERROR, EPHEMERAL_KEY_HINT, FILE_KEY_HINT};
use ravel_server::config::DistribSettings;
use ravel_server::health_listener::{HealthListener, Heartbeat};
use ravel_server::{Mode, MtlsListenerConfig, Running, ServerConfig};
use ravel_types::logstream::log_stream_id;
use ravel_types::{
    Label, LabelSet, METRIC_NAME_LABEL, Sample, SeriesId, Signal, TenantHash, TenantId,
};
use uuid::Uuid;

use stepped_clock::{
    HEARTBEAT, HEARTBEAT_NS, PASS_INTERVAL, ROUTE, SteppedClock, T0_NS, cluster, get, read_now,
    registry_current, start, step, stop, wait_cluster, wait_held, wait_until,
};
use support::{WORKERS_PREFIX, registered, sample_value, scrape};

const NS_PER_SEC: i64 = 1_000_000_000;
const NS_PER_MIN: i64 = 60 * NS_PER_SEC;
const NS_PER_HOUR: i64 = 60 * NS_PER_MIN;
const SHARDS: u32 = 8;
/// The signals the maintenance loop walks for every tenant, in its order.
const SIGNALS: [Signal; 3] = [Signal::Metrics, Signal::Logs, Signal::Spans];
/// Units per tenant: 3 signals of 8 shards.
const UNITS_PER_TENANT: u64 = 24;
const SCOPE: &str = "(tenant, signal, shard) units of the discovery loop";
const UNITS_OWNED: &str = "ravel_maintain_units_owned{mode=\"maintain\"}";
/// Three times the heartbeat interval of [`config`].
const WINDOW_NS: i64 = 3 * HEARTBEAT_NS;

fn key(byte: u8) -> Option<MaintainRecordKeys> {
    Some(MaintainRecordKeys::from_file_keys(&[[byte; 32]]).expect("one key"))
}

/// Eight shards, a heartbeat and a maintenance pass per [`HEARTBEAT`], every
/// tenant in the bucket maintained, and no loop besides the maintenance loop
/// that lists the registry or the tenants while a test moves the clock by less
/// than the hour of a scrub tick.
fn config(mode: Mode, keys: Option<MaintainRecordKeys>) -> ServerConfig {
    let mut config = support::config(mode, &TenantId::new("unused"), true, keys);
    config.shard_count = SHARDS;
    config.maintain.shard_count = SHARDS;
    config.fold_tenants = Vec::new();
    config.maintain.interval = PASS_INTERVAL;
    config.maintain.heartbeat_interval = HEARTBEAT;
    config.scrub_period = Duration::from_secs(7 * 86_400);
    config
}

/// [`config`] on `clock`.
fn clocked(clock: &SteppedClock, mode: Mode, keys: Option<MaintainRecordKeys>) -> ServerConfig {
    let mut config = config(mode, keys);
    config.maintain.clock = clock.shared();
    config
}

fn distrib_settings() -> DistribSettings {
    DistribSettings {
        fragment_keys: vec![[0x5a; 32]],
        sql_ticket_keys: Some(vec![[0x5c; 32]]),
        max_inflight_fragments: 32,
        max_inflight_federated_resolves: 8,
        thresholds: Default::default(),
        fragment_listener: fragment_tls::listener_settings(),
        advertise_endpoint: None,
    }
}

/// The version every server of this test runs and reports.
fn this_version() -> Option<String> {
    Some(env!("CARGO_PKG_VERSION").to_string())
}

/// The content of a section that must be `ok`.
fn ok<T: Debug>(section: &Section<T>) -> &T {
    match section {
        Section::Ok { content, .. } => content,
        other => panic!("not ok: {other:#?}"),
    }
}

/// `(read_unix_ns, content)` of an `ok` section.
fn read_at<T: Debug>(section: &Section<T>) -> (i64, &T) {
    match section {
        Section::Ok {
            read_unix_ns,
            content,
            ..
        } => (*read_unix_ns, content),
        other => panic!("not ok: {other:#?}"),
    }
}

fn is_ok<T>(section: &Section<T>) -> bool {
    matches!(section, Section::Ok { .. })
}

fn is_degraded<T>(section: &Section<T>) -> bool {
    matches!(section, Section::Degraded { .. })
}

fn unavailable<T>(reason: Reason) -> Section<T> {
    Section::Unavailable {
        reason,
        error: None,
    }
}

/// The ids of a registry section's live workers.
fn live_ids(workers: &MaintainWorkers) -> Vec<Uuid> {
    workers
        .workers
        .iter()
        .filter(|w| w.state == MaintainWorkerState::Live)
        .map(|w| w.id)
        .collect()
}

fn live_count(status: &ClusterStatus) -> usize {
    match &status.maintain_workers {
        Section::Ok { content, .. } => live_ids(content).len(),
        _ => 0,
    }
}

/// The units `(signal, shards)` of `tenants`, with their owner among `ids`.
fn owners(tenants: &[TenantHash], ids: &[Uuid], skip: Option<(TenantHash, Signal)>) -> Vec<Uuid> {
    let mut owners = Vec::new();
    for tenant in tenants {
        for signal in SIGNALS {
            if skip == Some((*tenant, signal)) {
                continue;
            }
            for shard in 0..SHARDS {
                owners.push(owner(&unit_key(tenant, signal, shard), ids).expect("an owner"));
            }
        }
    }
    owners
}

/// How many of `owners` each of `ids` is, sorted by id.
fn split(owners: &[Uuid], ids: &[Uuid]) -> Vec<WorkerUnits> {
    let mut counts: BTreeMap<Uuid, u64> = ids.iter().map(|id| (*id, 0)).collect();
    for id in owners {
        *counts.get_mut(id).expect("an owner is a member") += 1;
    }
    counts
        .into_iter()
        .map(|(id, units)| WorkerUnits { id, units })
        .collect()
}

fn total(ownership: &Ownership) -> u64 {
    ownership.share.workers.iter().map(|w| w.units).sum()
}

fn by_tenant(tenant: &TenantHash) -> String {
    format!("?tenant_hash={}", tenant.to_hex())
}

/// One log object and its commit record in `(tenant, Logs, shard 0)`.
async fn publish_log_object(store: &dyn ObjectStoreBackend, tenant: &TenantId) {
    let tenant_hash = tenant.hash();
    let writer_id = Uuid::from_u128(11);
    let hour = 500_000_u32;
    let ts_ns = i64::from(hour) * NS_PER_HOUR;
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
            ts_ns,
            observed_ts_ns: ts_ns,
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
    let rec = record::build(NewCommitRecord {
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
        min_event_ts_ns: ts_ns,
        max_event_ts_ns: ts_ns,
        min_ingest_ts_ns: ts_ns,
        max_ingest_ts_ns: ts_ns,
        segment_format_version: u32::from(ravel_ingest::LOG_SEGMENT_FORMAT_VERSION),
        created_unix_ns: ts_ns,
        ingest_hour_bucket: hour,
    })
    .expect("valid record");
    publish_record(store, &rec, Bytes::from(bytes)).await;
}

async fn publish_record(
    store: &dyn ObjectStoreBackend,
    rec: &ravel_proto::commit::v1::CommitRecord,
    data: Bytes,
) {
    let data_key = keys::reconstruct_data_key(rec).expect("data key");
    store
        .put(&data_key, data, PutOptions::default())
        .await
        .expect("put data object");
    publish::publish(store, rec, &RetryPolicy::default())
        .await
        .expect("publish commit record");
}

/// A tenant with one metrics segment and one log object.
async fn publish_two_signals(store: &MemoryStore, tenant: &TenantId) {
    support::publish_segment(store, tenant).await;
    publish_log_object(store, tenant).await;
}

/// Records every request before passing it on, and fails the tenant listing, or
/// panics in it, while told to.
struct Probe {
    inner: Arc<dyn ObjectStoreBackend>,
    log: Mutex<Vec<(Op, String)>>,
    fail_tenant_listing: AtomicBool,
    panic_tenant_listing: AtomicBool,
    tenant_listings_failed: AtomicU64,
}

impl Probe {
    fn new(inner: Arc<dyn ObjectStoreBackend>) -> Arc<Self> {
        Arc::new(Probe {
            inner,
            log: Mutex::default(),
            fail_tenant_listing: AtomicBool::new(false),
            panic_tenant_listing: AtomicBool::new(false),
            tenant_listings_failed: AtomicU64::new(0),
        })
    }

    fn note(&self, op: Op, key: &str) {
        self.log.lock().expect("log").push((op, key.to_string()));
    }

    fn requests(&self) -> Vec<(Op, String)> {
        self.log.lock().expect("log").clone()
    }

    /// How often the maintain registry was listed.
    fn registry_lists(&self) -> usize {
        let log = self.log.lock().expect("log");
        let is_list = |(op, key): &&(Op, String)| *op == Op::List && key == WORKERS_PREFIX;
        log.iter().filter(is_list).count()
    }

    fn list_fault(&self, prefix: &str) -> Result<(), StoreError> {
        if prefix == "t/" && self.panic_tenant_listing.load(Ordering::SeqCst) {
            panic!("injected discovery cycle panic (test)");
        }
        if prefix == "t/" && self.fail_tenant_listing.load(Ordering::SeqCst) {
            self.tenant_listings_failed.fetch_add(1, Ordering::SeqCst);
            return Err(StoreError::Transient("tenant listing down".to_string()));
        }
        Ok(())
    }
}

#[async_trait]
impl ObjectStoreBackend for Probe {
    async fn put(&self, k: &str, d: Bytes, o: PutOptions) -> Result<PutOutcome, StoreError> {
        self.note(Op::Put, k);
        self.inner.put(k, d, o).await
    }
    async fn get(&self, k: &str, r: GetRange) -> Result<GetOutcome, StoreError> {
        self.note(Op::Get, k);
        self.inner.get(k, r).await
    }
    async fn put_multipart<'a>(
        &'a self,
        k: &str,
    ) -> Result<Box<dyn MultipartUpload + 'a>, StoreError> {
        self.note(Op::Put, k);
        self.inner.put_multipart(k).await
    }
    async fn head(&self, k: &str) -> Result<ObjectMeta, StoreError> {
        self.note(Op::Head, k);
        self.inner.head(k).await
    }
    async fn list(&self, p: &str, t: Option<PageToken>) -> Result<ListPage, StoreError> {
        self.note(Op::List, p);
        self.list_fault(p)?;
        self.inner.list(p, t).await
    }
    async fn list_after(
        &self,
        p: &str,
        start_after: Option<&str>,
        t: Option<PageToken>,
    ) -> Result<ListPage, StoreError> {
        self.note(Op::List, p);
        self.list_fault(p)?;
        self.inner.list_after(p, start_after, t).await
    }
    async fn list_delimited(&self, p: &str) -> Result<DelimitedList, StoreError> {
        self.note(Op::List, p);
        self.list_fault(p)?;
        self.inner.list_delimited(p).await
    }
    async fn delete(&self, k: &str) -> Result<(), StoreError> {
        self.note(Op::Delete, k);
        self.inner.delete(k).await
    }
    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }
}

/// Five records of processes that are not running, over a store clock left at
/// `now`: id 1 beats now under key 1, id 2 now under key 2, id 3's stamp is 60
/// heartbeat intervals old in an object written now, id 4 last beat 4
/// intervals ago and id 5 ten intervals ago. The liveness window is 3 intervals
/// and the reap horizon 6.
async fn seed_registry(store: &MemoryStore, now: i64) {
    for (id, key_byte, stamp_age, object_age) in [
        (1_u128, 1_u8, 0, 0),
        (2, 2, 0, 0),
        (3, 1, 60 * HEARTBEAT_NS, 0),
        (4, 1, 4 * HEARTBEAT_NS, 4 * HEARTBEAT_NS),
        (5, 1, 10 * HEARTBEAT_NS, 10 * HEARTBEAT_NS),
    ] {
        store.set_clock_ms(((now - object_age) / 1_000_000) as u64);
        WorkerSet::with_defaults(now - 100 * HEARTBEAT_NS)
            .with_process_id(Uuid::from_u128(id))
            .write_heartbeat(
                store,
                &MaintainMembership::new(key(key_byte).expect("a key")),
                now - stamp_age,
            )
            .await
            .expect("seed a record");
    }
    store.set_clock_ms((now / 1_000_000) as u64);
}

/// A loopback address that was free a moment ago.
fn free_addr() -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("reserve an address");
    listener.local_addr().expect("address")
}

/// `start_with_admin_listener` refuses an admin address that collides with
/// its HTTP address, with no task spawned and the HTTP address still free.
#[tokio::test]
async fn a_start_with_a_colliding_admin_address_binds_and_spawns_nothing() {
    let http = free_addr();
    let wildcard = SocketAddr::from(([0, 0, 0, 0], http.port()));
    for (admin, relation) in [(http, "equal"), (wildcard, "overlap")] {
        let mut config = config(Mode::Gateway, None);
        config.listen_http = http;
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let refusal = ravel_server::start_with_admin_listener(
            config,
            store.clone(),
            store,
            Arc::new(StoreMetrics::default()),
            None,
            admin,
        )
        .await
        .err()
        .expect("a colliding admin address is refused")
        .to_string();
        assert_eq!(
            tokio::runtime::Handle::current()
                .metrics()
                .num_alive_tasks(),
            0,
            "a refused start spawned a task: {refusal}"
        );
        assert!(
            refusal.contains(&format!(
                "--admin-listener '{admin}' must not {relation} --listen-http '{http}'"
            )),
            "{refusal}"
        );
        std::net::TcpListener::bind(http).expect("the HTTP address is still free");
    }
}

/// The entry point `main` uses makes the check itself, over every listener
/// address its config holds.
#[tokio::test]
async fn the_binarys_start_checks_every_listener_in_its_config() {
    let addr = |port: u16| SocketAddr::from(([127, 0, 0, 1], port));
    for (flag, port) in [
        ("--listen-http", 9001),
        ("--listen-grpc", 9002),
        ("--mtls-listener", 9003),
        ("--fragment-listener", 9004),
    ] {
        let mut config = config(Mode::All, None);
        config.listen_http = addr(9001);
        config.listen_grpc = addr(9002);
        config.mtls_listener = Some(MtlsListenerConfig {
            addr: addr(9003),
            resolver: config.tenant_resolver.clone(),
        });
        let mut distrib = distrib_settings();
        distrib.fragment_listener.addr = addr(9004);
        config.distrib = Some(distrib);
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let refusal = ravel_server::start_with_heartbeat_and_ipcrypt(
            config,
            store.clone(),
            store,
            Arc::new(StoreMetrics::default()),
            None,
            Heartbeat::new(Arc::new(ravel_ingest::SystemClock)),
            ravel_server::ipcrypt::IpcryptPolicy::disabled(),
            ravel_server::logs_direct::DirectDecode::On,
            Some(addr(port)),
            ravel_server::startup_retry::StartupRetry::disabled(),
        )
        .await
        .err()
        .expect("a colliding admin address is refused")
        .to_string();
        let admin = addr(port);
        assert!(
            refusal.contains(&format!(
                "--admin-listener '{admin}' must not equal {flag} '{admin}'"
            )),
            "{refusal}"
        );
    }
}

#[tokio::test]
async fn two_maintaining_servers_report_the_same_members_and_owners() {
    let store = Arc::new(MemoryStore::new());
    let tenant = TenantId::new("two-signals");
    let hash = tenant.hash();
    publish_two_signals(&store, &tenant).await;
    let clock = SteppedClock::new(&store);
    let a = start(clocked(&clock, Mode::Maintain, key(1)), &store).await;
    let b = start(clocked(&clock, Mode::Maintain, key(1)), &store).await;
    registry_current(&clock, &[&a, &b]).await;
    // Both records are written, so both servers see both members at the next
    // tick, and the pass after that runs over both.
    step(&clock, &store, &[&a, &b]).await;
    step(&clock, &store, &[&a, &b]).await;

    let query = by_tenant(&hash);
    let from_a = cluster(&a, &query).await;
    let from_b = cluster(&b, &query).await;

    let ids: Vec<Uuid> = registered(&store).await.into_iter().collect();
    assert_eq!(ids.len(), 2, "two processes write two records");
    let unit_owners = owners(&[hash], &ids, None);
    let expected_split = split(&unit_owners, &ids);
    let mut unit_owners = unit_owners.into_iter();
    let mut expected_rows = Vec::new();
    for signal in SIGNALS {
        for shard in 0..SHARDS {
            expected_rows.push(UnitRow {
                signal,
                shard: Some(shard),
                owner: unit_owners.next(),
                not_enumerated: false,
            });
        }
    }

    for (server, status) in [(&a, &from_a), (&b, &from_b)] {
        let workers = ok(&status.maintain_workers);
        assert_eq!(live_ids(workers), ids);
        assert_eq!(workers.workers.len(), 2);
        assert!(workers.workers.iter().all(|w| w.verified));
        assert_eq!(workers.key_source, KeySource::File);
        assert_eq!(workers.hint, None);
        assert_eq!(workers.rejects, Vec::new());
        assert_eq!(workers.liveness_window_ns, WINDOW_NS);

        let ownership = ok(&status.ownership);
        assert_eq!(ownership.scope, SCOPE);
        assert_eq!(ownership.members, OwnershipMembers::Verified);
        assert!(ownership.complete);
        assert_eq!(
            (ownership.tenants_left_out, ownership.pairs_left_out),
            (0, 0)
        );
        assert_eq!(ownership.share.workers, expected_split);
        assert_eq!(total(ownership), UNITS_PER_TENANT);
        let largest = expected_split.iter().map(|w| w.units).max().unwrap();
        assert_eq!(
            ownership.share.largest_over_mean,
            Some(largest as f64 * 2.0 / UNITS_PER_TENANT as f64)
        );
        assert_eq!(
            ownership.tenant,
            Some(TenantUnits {
                tenant_hash: hash,
                unknown_tenant: false,
                units: expected_rows.clone(),
            })
        );

        // A pass sets the gauge before it publishes its enumeration, and no
        // pass has run since the answer above.
        let id = ok(&status.responder).id;
        let owned = expected_split.iter().find(|w| w.id == id).unwrap().units;
        assert_eq!(
            sample_value(&scrape(server).await, UNITS_OWNED),
            Some(owned),
            "units_owned of {id}"
        );
    }
    assert_ne!(ok(&from_a.responder).id, ok(&from_b.responder).id);

    // Without a tenant the rows are left out and the counts are the same.
    let without = cluster(&a, "").await;
    assert_eq!(ok(&without.ownership).tenant, None);
    assert_eq!(ok(&without.ownership).share.workers, expected_split);
    stop(a).await;
    stop(b).await;
}

/// Both servers list only themselves and reject the other's record as
/// `bad_mac`, with the key source and hint given.
async fn assert_each_rejects_the_other(
    clock: &SteppedClock,
    store: &MemoryStore,
    servers: [&Running; 2],
    key_source: KeySource,
    hint: &str,
) {
    // Both records are written once both have read the registry, so the next
    // tick of each reads the other's.
    registry_current(clock, &servers).await;
    clock.advance(store, HEARTBEAT).await;
    registry_current(clock, &servers).await;
    let mut answers = Vec::new();
    for server in servers {
        let status = cluster(server, "").await;
        answers.push((ok(&status.responder).id, status));
    }
    let ids = [answers[0].0, answers[1].0];
    assert_ne!(ids[0], ids[1]);
    assert_eq!(registered(store).await, ids.into_iter().collect());
    for ((own, status), other) in answers.iter().zip([ids[1], ids[0]]) {
        let workers = ok(&status.maintain_workers);
        assert_eq!(workers.key_source, key_source);
        assert_eq!(live_ids(workers), [*own]);
        assert_eq!(workers.workers.len(), 1);
        assert_eq!(
            workers.rejects,
            [RejectedRecord {
                key: heartbeat_key(&other),
                reason: RecordReject::BadMac,
            }]
        );
        assert_eq!(workers.hint.as_deref(), Some(hint));
    }
}

#[tokio::test]
async fn different_key_files_name_the_other_record_as_bad_mac() {
    let store = Arc::new(MemoryStore::new());
    let clock = SteppedClock::new(&store);
    let a = start(clocked(&clock, Mode::Maintain, key(1)), &store).await;
    let b = start(clocked(&clock, Mode::Maintain, key(2)), &store).await;
    let hint = "a record is signed under a key this process does not hold: the process that wrote \
                it has a different --maintain-key-file or none. Each side leaves the other out of \
                its live set, so both sides maintain the same units";
    assert_eq!(FILE_KEY_HINT, hint);
    assert_each_rejects_the_other(&clock, &store, [&a, &b], KeySource::File, hint).await;
    stop(a).await;
    stop(b).await;
}

#[tokio::test]
async fn two_keyless_all_servers_name_the_other_record_as_bad_mac() {
    let store = Arc::new(MemoryStore::new());
    let clock = SteppedClock::new(&store);
    let a = start(clocked(&clock, Mode::All, None), &store).await;
    let b = start(clocked(&clock, Mode::All, None), &store).await;
    let hint = "this process was started without --maintain-key-file: it signs with a key made at \
                start, admits no other process, and compacts every unit itself";
    assert_eq!(EPHEMERAL_KEY_HINT, hint);
    assert_ne!(EPHEMERAL_KEY_HINT, FILE_KEY_HINT);
    assert_each_rejects_the_other(&clock, &store, [&a, &b], KeySource::Ephemeral, hint).await;
    stop(a).await;
    stop(b).await;
}

#[tokio::test]
async fn a_server_that_leaves_no_drained_stamp_turns_stale_after_the_liveness_window() {
    let store = Arc::new(MemoryStore::new());
    let clock = SteppedClock::new(&store);
    support::publish_segment(&store, &TenantId::new("stale")).await;
    // Its third registry PUT is the drained stamp, after two heartbeats. The
    // store refuses it, so the record is what a crash leaves.
    let refuse_the_stamp = Rule::new(Op::Put, ScriptedFault::Transient("down".to_string()))
        .with_key_contains(WORKERS_PREFIX)
        .with_occurrence(Occurrence::Nth(3));
    let a_store = Arc::new(FaultStore::new(
        store.clone(),
        FaultPlan::empty().with_rule(refuse_the_stamp),
    ));
    let a = start(clocked(&clock, Mode::Maintain, key(1)), &a_store).await;
    let b = start(clocked(&clock, Mode::Maintain, key(1)), &store).await;
    registry_current(&clock, &[&a, &b]).await;
    step(&clock, &store, &[&a, &b]).await;
    let both = cluster(&b, "").await;
    assert_eq!(live_count(&both), 2);
    let b_id = ok(&both.responder).id;
    let a_id = ok(&cluster(&a, "").await.responder).id;
    assert_eq!(ok(&both.ownership).share.workers.len(), 2);

    stop(a).await;
    assert_eq!(a_store.fault_count(Op::Put, FaultKind::Transient), 1);
    let modified_ns = clock.now_ns();
    let key_meta = list_all(store.as_ref(), &heartbeat_key(&a_id))
        .await
        .expect("list a's key");
    assert_eq!(
        key_meta[0].last_modified_unix_ms * 1_000_000,
        modified_ns,
        "a's last beat was at the instant it stopped"
    );
    let record_of = |status: &ClusterStatus| {
        ok(&status.maintain_workers)
            .workers
            .iter()
            .find(|w| w.id == a_id)
            .cloned()
    };
    // Up to the window, the last read at exactly its end, a stays live.
    for age in 1..=3 {
        step(&clock, &store, &[&b]).await;
        let status = cluster(&b, "").await;
        let record = record_of(&status).expect("a is listed");
        assert_eq!(
            (record.state, record.age_ns),
            (MaintainWorkerState::Live, Some(age * HEARTBEAT_NS))
        );
    }
    // Past the window by its modification time, so its record is not fetched.
    step(&clock, &store, &[&b]).await;
    let status = cluster(&b, "").await;
    let (read_ns, workers) = read_at(&status.maintain_workers);
    assert_eq!(read_ns - modified_ns, WINDOW_NS + HEARTBEAT_NS);
    let stale = record_of(&status).unwrap();
    assert_eq!(
        stale,
        MaintainWorker {
            id: a_id,
            state: MaintainWorkerState::Stale,
            verified: false,
            started_unix_ns: None,
            heartbeat_unix_ns: None,
            last_modified_unix_ns: Some(modified_ns),
            age_ns: Some(WINDOW_NS + HEARTBEAT_NS),
            version: None,
            mode: None,
            advertised_address: None,
            info_rejected: false,
        }
    );
    assert_eq!(live_ids(workers), [b_id]);
    assert_eq!(
        ok(&status.ownership).share.workers,
        [WorkerUnits {
            id: b_id,
            units: UNITS_PER_TENANT
        }],
        "a stale worker owns nothing"
    );

    // Kept up to the reap horizon of two windows, and gone past it.
    for age in 5..=6 {
        step(&clock, &store, &[&b]).await;
        let record = record_of(&cluster(&b, "").await).expect("a is listed");
        assert_eq!(
            (record.state, record.age_ns),
            (MaintainWorkerState::Stale, Some(age * HEARTBEAT_NS))
        );
    }
    step(&clock, &store, &[&b]).await;
    let status = cluster(&b, "").await;
    let (read_ns, _) = read_at(&status.maintain_workers);
    assert_eq!(read_ns - modified_ns, 2 * WINDOW_NS + HEARTBEAT_NS);
    assert_eq!(record_of(&status), None, "gone past the horizon");
    assert_eq!(registered(&store).await, [b_id].into_iter().collect());
    stop(b).await;

    // A verified record stamped outside the window in an object written inside
    // it is stale too, and keeps its stamps.
    let store = Arc::new(MemoryStore::new());
    let clock = SteppedClock::new(&store);
    let now = clock.now_ns();
    seed_registry(&store, now).await;
    let c = start(clocked(&clock, Mode::Maintain, key(1)), &store).await;
    let status = wait_cluster(&c, "", "the first registry read", |status| {
        is_ok(&status.maintain_workers)
    })
    .await;
    let c_id = ok(&status.responder).id;
    let workers = ok(&status.maintain_workers);
    assert_eq!(workers.liveness_window_ns, WINDOW_NS);
    let mut live = [Uuid::from_u128(1), c_id];
    live.sort_unstable();
    assert_eq!(live_ids(workers), live);
    let rows: Vec<_> = workers
        .workers
        .iter()
        .filter(|w| w.state == MaintainWorkerState::Stale)
        .map(|w| {
            (
                w.id,
                w.verified,
                w.started_unix_ns,
                w.heartbeat_unix_ns,
                w.last_modified_unix_ns,
            )
        })
        .collect();
    assert_eq!(
        rows,
        [
            (
                Uuid::from_u128(3),
                true,
                Some(now - 100 * HEARTBEAT_NS),
                Some(now - 60 * HEARTBEAT_NS),
                None
            ),
            (
                Uuid::from_u128(4),
                false,
                None,
                None,
                Some(now - 4 * HEARTBEAT_NS)
            ),
        ],
        "id 5 is past the horizon and reaped by the same tick"
    );
    assert_eq!(
        workers.rejects,
        [RejectedRecord {
            key: heartbeat_key(&Uuid::from_u128(2)),
            reason: RecordReject::BadMac,
        }]
    );
    stop(c).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_route_is_absent_from_the_public_listener() {
    const TOKEN: &str = "acme-token";
    let resolver = || {
        let tokens = HashMap::from([(TOKEN.to_string(), TenantId::new("acme"))]);
        ravel_server::tenant::build_resolver(tokens, false)
    };
    let mut config = config(Mode::All, None);
    config.tenant_resolver = resolver();
    config.mtls_listener = Some(MtlsListenerConfig {
        addr: "127.0.0.1:0".parse().expect("loopback"),
        resolver: resolver(),
    });
    let store = Arc::new(MemoryStore::new());
    let running = start(config, &store).await;
    let health = HealthListener::bind(
        "127.0.0.1:0".parse().expect("loopback"),
        Heartbeat::new(Arc::new(ravel_ingest::SystemClock)),
    )
    .expect("health listener binds");

    let client = reqwest::Client::new();
    let mtls_addr = running.mtls_addr.expect("an mTLS listener is bound");
    // The credential is good on both tenant listeners.
    for addr in [running.http_addr, mtls_addr] {
        let labels = client
            .get(format!("http://{addr}/api/v1/labels"))
            .bearer_auth(TOKEN)
            .send()
            .await
            .expect("request");
        assert_eq!(labels.status(), 200, "{addr}");
    }
    for addr in [running.http_addr, mtls_addr, health.local_addr()] {
        for authorized in [false, true] {
            let mut request = client.get(format!("http://{addr}{ROUTE}"));
            if authorized {
                request = request.bearer_auth(TOKEN);
            }
            let response = request.send().await.expect("request");
            assert_eq!(response.status(), 404, "{addr} authorized={authorized}");
        }
    }

    let admin = running.admin_addr.expect("an admin listener is bound");
    assert_eq!(get(admin, ROUTE).await.status(), 200);
    let with_bad_credential = client
        .get(format!("http://{admin}{ROUTE}"))
        .bearer_auth("no-such-token")
        .send()
        .await
        .expect("request");
    assert_eq!(with_bad_credential.status(), 200, "no header is read");
    let post = client
        .post(format!("http://{admin}{ROUTE}"))
        .send()
        .await
        .expect("request");
    assert_eq!(post.status(), 405);
    for path in [
        "/",
        "/metrics",
        "/healthz",
        "/api/v1/labels",
        "/api/v1/admin",
    ] {
        assert_eq!(get(admin, path).await.status(), 404, "{path}");
    }
    health.shutdown().expect("health listener stops");
    stop(running).await;
}

#[tokio::test]
async fn the_route_issues_no_store_request() {
    let memory = Arc::new(MemoryStore::new());
    let clock = SteppedClock::new(&memory);
    seed_registry(&memory, clock.now_ns()).await;
    let tenant = TenantId::new("counted");
    support::publish_segment(&memory, &tenant).await;
    let faults = Arc::new(FaultStore::new(memory.clone(), FaultPlan::empty()));
    let probe = Probe::new(faults.clone());

    // The heartbeat ticks once at start. A pass is due in each step below,
    // which together are far shorter than the heartbeat interval, and every
    // other timed loop is slower still.
    const PASS_STEP: Duration = Duration::from_secs(20);
    let mut config = clocked(&clock, Mode::Maintain, key(1));
    config.maintain.interval = Duration::from_secs(10);
    config.store_probe_interval = Duration::from_secs(3_600);
    let running = start(config, &probe).await;
    let query = by_tenant(&tenant.hash());
    registry_current(&clock, &[&running]).await;
    clock.advance(&memory, PASS_STEP).await;
    wait_cluster(&running, &query, "a read and an enumeration", |status| {
        is_ok(&status.maintain_workers) && is_ok(&status.ownership)
    })
    .await;

    // Park the maintenance loop on its next tenant listing, so that nothing in
    // the process issues a request while the calls run.
    let parked = faults.hold(Op::List, Some("t/".to_string()), Occurrence::Always);
    clock.advance(&memory, PASS_STEP).await;
    wait_held(&parked, "the next pass lists the tenants").await;
    let mut before = probe.requests();
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(300)).await;
        let now = probe.requests();
        if now == before {
            break;
        }
        before = now;
    }
    for _ in 0..25 {
        cluster(&running, "").await;
        cluster(&running, &query).await;
    }
    let after = probe.requests();
    assert_eq!(after[before.len()..], [], "50 calls issue 0 requests");

    // The one heartbeat tick up to here: this process's own PUT, one LIST page
    // of six keys, one GET for each of ids 1, 2 and 3 (id 4 and id 5 are
    // skipped by modification time, this process's own key by id), and the
    // reap of id 5.
    let own = heartbeat_key(&ok(&cluster(&running, "").await.responder).id);
    let sibling = |id: u128| heartbeat_key(&Uuid::from_u128(id));
    let tick: Vec<(Op, String)> = after
        .into_iter()
        .filter(|(_, key)| key.starts_with(WORKERS_PREFIX))
        .collect();
    assert_eq!(
        tick,
        [
            (Op::Put, own),
            (Op::List, WORKERS_PREFIX.to_string()),
            (Op::Get, sibling(1)),
            (Op::Get, sibling(2)),
            (Op::Get, sibling(3)),
            (Op::Delete, sibling(5)),
        ]
    );

    for (id, ..) in parked.held_details() {
        parked.release(id);
    }
    drop(parked);
    // The gate holds every later tenant listing, which a graceful stop would
    // wait for.
    drop(running);
}

/// With a gateway record in the bucket, no process reads it: each answers that
/// only the Admin role can, and the calls send the store nothing.
#[tokio::test]
async fn every_mode_says_that_only_the_admin_role_reads_the_gateway_records() {
    for (mode, maintains) in [
        (Mode::Gateway, false),
        (Mode::Maintain, true),
        (Mode::Query, false),
        (Mode::All, true),
        (Mode::All, false),
    ] {
        let name = format!("{mode:?} maintains={maintains}");
        let memory = Arc::new(MemoryStore::new());
        let clock = SteppedClock::new(&memory);
        GatewayWorker::new(Uuid::from_u128(1), info("gateway-1:4320"), T0_NS, None)
            .expect("inside the caps")
            .write_heartbeat(memory.as_ref(), T0_NS)
            .await
            .expect("seed a gateway record");
        let probe = Probe::new(memory.clone());
        let mut config = clocked(&clock, mode, key(1));
        config.maintain.enabled = maintains;
        // A maintenance pass lists the gateway prefix to reap dead records.
        config.maintain.interval = Duration::from_secs(86_400);
        config.store_probe_interval = Duration::from_secs(3_600);
        if mode == Mode::Query {
            config.distrib = Some(distrib_settings());
        }
        let running = start(config, &probe).await;
        if maintains {
            registry_current(&clock, &[&running]).await;
        }

        // A loop on a wall clock timer can put a request between two of the
        // calls. One that the calls themselves sent would be in every round.
        let mut quiet = false;
        for _ in 0..50 {
            let before = probe.requests().len();
            for _ in 0..25 {
                let addr = running.admin_addr.expect("bound");
                let body: serde_json::Value = get(addr, ROUTE).await.json().await.expect("json");
                assert_eq!(
                    body["gateways"],
                    serde_json::json!({"status": "unavailable", "reason": "admin_role_only"}),
                    "{name}"
                );
            }
            quiet = probe.requests().len() == before;
            if quiet {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(quiet, "{name}: {:?}", probe.requests());
        let status = cluster(&running, "").await;
        assert_eq!(status.gateways, unavailable(Reason::AdminRoleOnly));
        let reads: Vec<_> = probe
            .requests()
            .into_iter()
            .filter(|(op, key)| *op != Op::Put && key.starts_with(GATEWAY_WORKERS_PREFIX))
            .collect();
        assert_eq!(reads, [], "{name}");
        stop(running).await;
    }
}

#[tokio::test]
async fn a_gateway_answers_the_responder_section_and_marks_the_rest_unavailable() {
    let store = Arc::new(MemoryStore::new());
    let clock = SteppedClock::new(&store);
    let gateway = start(clocked(&clock, Mode::Gateway, None), &store).await;
    clock.advance(&store, Duration::from_secs(5)).await;
    let addr = gateway.admin_addr.expect("bound");
    let body: serde_json::Value = get(addr, ROUTE).await.json().await.expect("json");

    let responder = &body["responder"];
    assert_eq!(responder["status"], "ok");
    assert_eq!(responder["mode"], "gateway");
    assert_eq!(responder["version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(responder["age_ns"], 0);
    assert!(responder.get("query_worker_id").is_none());
    assert!(responder.get("advertised_address").is_none());
    Uuid::parse_str(responder["id"].as_str().expect("id")).expect("a UUID");
    let read = responder["read_unix_ns"].as_i64().expect("read time");
    let started = responder["started_unix_ns"].as_i64().expect("start time");
    assert_eq!((started, read), (T0_NS, T0_NS + 5 * NS_PER_SEC));
    assert_eq!(responder["uptime_ns"], 5 * NS_PER_SEC);
    assert_eq!(
        serde_json::json!({
            "schema": body["schema"],
            "maintain_workers": body["maintain_workers"],
            "query_workers": body["query_workers"],
            "gateways": body["gateways"],
            "ownership": body["ownership"],
            "claims": body["claims"],
        }),
        serde_json::json!({
            "schema": 2,
            "maintain_workers": {"status": "unavailable", "reason": "not_maintaining"},
            "query_workers": {"status": "unavailable", "reason": "not_distributed_query"},
            "gateways": {"status": "unavailable", "reason": "admin_role_only"},
            "ownership": {"status": "unavailable", "reason": "not_maintaining"},
            "claims": {"status": "unavailable", "reason": "not_maintaining"},
        })
    );
    assert_eq!(body.as_object().expect("object").len(), 7);
    stop(gateway).await;

    let mut config = clocked(&clock, Mode::Query, None);
    config.distrib = Some(distrib_settings());
    let query = start(config, &store).await;
    let status = wait_cluster(&query, "", "the first query registry read", |status| {
        is_ok(&status.query_workers)
    })
    .await;
    let responder = ok(&status.responder);
    assert_eq!(responder.mode, "query");
    let worker_id = responder.query_worker_id.expect("a query worker id");
    assert_ne!(worker_id, responder.id);
    let (_, workers) = read_at(&status.query_workers);
    assert_eq!(workers.liveness_window_ns, 3 * NS_PER_MIN);
    assert_eq!(workers.rejects, Vec::new());
    assert_eq!(
        workers.workers,
        [QueryWorker {
            id: worker_id,
            state: QueryWorkerState::Live,
            verified: true,
            fragment_endpoint: Some(query.fragment_addr.expect("bound").to_string()),
            protocol_version: Some(ravel_query::distrib::codec::PROTOCOL_VERSION),
            started_unix_ns: Some(clock.now_ns()),
            heartbeat_unix_ns: Some(clock.now_ns()),
            last_modified_unix_ns: None,
            age_ns: Some(0),
            version: this_version(),
            mode: Some("query".to_string()),
            info_rejected: false,
        }]
    );
    assert_eq!(status.maintain_workers, unavailable(Reason::NotMaintaining));
    assert_eq!(status.ownership, unavailable(Reason::NotMaintaining));
    assert_eq!(status.claims, unavailable(Reason::NotMaintaining));
    stop(query).await;
}

#[tokio::test]
async fn a_failed_registry_read_keeps_the_last_good_one_as_degraded() {
    let memory = Arc::new(MemoryStore::new());
    let clock = SteppedClock::new(&memory);
    support::publish_segment(&memory, &TenantId::new("degraded")).await;
    let other = start(clocked(&clock, Mode::Maintain, key(1)), &memory).await;
    registry_current(&clock, &[&other]).await;
    let other_id = ok(&cluster(&other, "").await.responder).id;

    // One registry LIST per heartbeat tick: two fail, three pass, three fail,
    // and the rest pass.
    let down = || ScriptedFault::Transient("registry down".to_string());
    let faults = Arc::new(FaultStore::new(
        memory.clone(),
        FaultPlan::empty().with_sequence(
            Sequence::new(Op::List)
                .with_key_contains(WORKERS_PREFIX)
                .then_fault(down())
                .then_fault(down())
                .then_passthrough()
                .then_passthrough()
                .then_passthrough()
                .then_fault(down())
                .then_fault(down())
                .then_fault(down()),
        ),
    ));
    let running = start(clocked(&clock, Mode::Maintain, key(1)), &faults).await;

    let assert_unavailable = |status: &ClusterStatus| match &status.maintain_workers {
        Section::Unavailable { reason, error } => {
            assert_eq!(*reason, Reason::StoreError);
            assert!(error.as_ref().unwrap().contains("registry down"));
        }
        other => panic!("unavailable before any good read: {other:#?}"),
    };
    let status = wait_cluster(&running, "", "the first read to fail", |status| {
        matches!(
            &status.maintain_workers,
            Section::Unavailable { error: Some(_), .. }
        )
    })
    .await;
    assert_unavailable(&status);
    // The other server makes its tick at the new time before each step ends, so
    // its record is never older than one interval at `running`'s next read.
    clock.advance(&memory, HEARTBEAT).await;
    registry_current(&clock, &[&other]).await;
    wait_until("the second read", || faults.sequence_progress(0) == 2).await;
    assert_unavailable(&cluster(&running, "").await);

    let mut both = [ok(&status.responder).id, other_id];
    both.sort_unstable();
    for _ in 0..3 {
        step(&clock, &memory, &[&other, &running]).await;
        let good = cluster(&running, "").await;
        assert_eq!(live_ids(ok(&good.maintain_workers)), both);
    }

    let last_good = clock.now_ns();
    for (progress, failed) in (6..).zip(1..=3) {
        clock.advance(&memory, HEARTBEAT).await;
        registry_current(&clock, &[&other]).await;
        wait_until("the next read", || faults.sequence_progress(0) == progress).await;
        let degraded = wait_cluster(&running, "", "a failed read and a pass", |status| {
            is_degraded(&status.maintain_workers) && read_now(&status.ownership, clock.now_ns())
        })
        .await;
        let Section::Degraded {
            read_unix_ns,
            age_ns,
            reason,
            error,
            content,
        } = &degraded.maintain_workers
        else {
            panic!("the wait above ends on a degraded answer");
        };
        assert_eq!(*read_unix_ns, last_good, "the time of the last good read");
        assert_eq!(*age_ns, failed * HEARTBEAT_NS);
        assert_eq!(*reason, Reason::StoreError);
        assert!(error.contains("registry down"), "{error}");
        assert_eq!(live_ids(content), both, "both records are kept");
        let members: Vec<Uuid> = ok(&degraded.ownership)
            .share
            .workers
            .iter()
            .map(|w| w.id)
            .collect();
        assert_eq!(members, both, "ownership keeps the membership too");
    }

    step(&clock, &memory, &[&other, &running]).await;
    let recovered = cluster(&running, "").await;
    let (recovered_ns, workers) = read_at(&recovered.maintain_workers);
    assert_eq!(recovered_ns, last_good + 4 * HEARTBEAT_NS);
    assert_eq!(live_ids(workers), both);
    assert_eq!(faults.fault_count(Op::List, FaultKind::Transient), 5);
    stop(running).await;
    stop(other).await;
}

#[tokio::test]
async fn a_pair_whose_shard_count_cannot_be_read_is_reported_as_left_out() {
    let memory = Arc::new(MemoryStore::new());
    let clock = SteppedClock::new(&memory);
    let (partial, whole) = (TenantId::new("partial"), TenantId::new("whole"));
    publish_two_signals(&memory, &partial).await;
    publish_two_signals(&memory, &whole).await;
    let provisioning = ravel_catalog::provisioning_key(&partial.hash(), Signal::Logs);
    let faults = Arc::new(FaultStore::new(
        memory.clone(),
        FaultPlan::empty().with_rule(
            Rule::new(
                Op::Get,
                ScriptedFault::Transient("no shard count".to_string()),
            )
            .with_key_contains(provisioning),
        ),
    ));
    let running = start(clocked(&clock, Mode::Maintain, key(1)), &faults).await;
    registry_current(&clock, &[&running]).await;
    step(&clock, &memory, &[&running]).await;
    let status = cluster(&running, &by_tenant(&partial.hash())).await;
    assert!(faults.fault_count(Op::Get, FaultKind::Transient) >= 1);

    let own = ok(&status.responder).id;
    let ownership = ok(&status.ownership);
    assert!(!ownership.complete);
    assert_eq!(ownership.pairs_left_out, 1);
    assert_eq!(ownership.tenants_left_out, 1);
    // Two tenants of three signals, less the one pair, times eight shards.
    assert_eq!(
        ownership.share.workers,
        [WorkerUnits { id: own, units: 40 }]
    );
    let rows = ownership.tenant.as_ref().expect("rows").units.clone();
    let left_out: Vec<_> = rows.iter().filter(|row| row.not_enumerated).collect();
    assert_eq!(
        left_out,
        [&UnitRow {
            signal: Signal::Logs,
            shard: None,
            owner: None,
            not_enumerated: true,
        }]
    );
    for signal in [Signal::Metrics, Signal::Spans] {
        let shards: Vec<_> = rows
            .iter()
            .filter(|row| row.signal == signal)
            .map(|row| (row.shard, row.owner))
            .collect();
        let expected: Vec<_> = (0..SHARDS).map(|s| (Some(s), Some(own))).collect();
        assert_eq!(shards, expected, "{signal:?}");
    }
    assert_eq!(rows.len(), 17, "16 units and the row of the left-out pair");

    let other = cluster(&running, &by_tenant(&whole.hash())).await;
    let rows = &ok(&other.ownership).tenant.as_ref().expect("rows").units;
    assert_eq!(rows.len(), 24);
    assert!(rows.iter().all(|row| !row.not_enumerated));
    stop(running).await;
}

#[tokio::test]
async fn a_failed_tenant_listing_keeps_the_last_enumeration() {
    let memory = Arc::new(MemoryStore::new());
    let clock = SteppedClock::new(&memory);
    support::publish_segment(&memory, &TenantId::new("listed")).await;
    let probe = Probe::new(memory.clone());
    probe.fail_tenant_listing.store(true, Ordering::SeqCst);
    let running = start(clocked(&clock, Mode::Maintain, key(1)), &probe).await;
    registry_current(&clock, &[&running]).await;

    clock.advance(&memory, HEARTBEAT).await;
    let status = wait_cluster(&running, "", "the first cycle to fail", |status| {
        status.ownership != unavailable(Reason::NotReadYet)
    })
    .await;
    match &status.ownership {
        Section::Unavailable { reason, error } => {
            assert_eq!(*reason, Reason::StoreError);
            assert!(error.as_ref().unwrap().contains("tenant listing down"));
        }
        other => panic!("nothing was enumerated yet: {other:#?}"),
    }

    probe.fail_tenant_listing.store(false, Ordering::SeqCst);
    registry_current(&clock, &[&running]).await;
    step(&clock, &memory, &[&running]).await;
    let good = cluster(&running, "").await;
    assert_eq!(total(ok(&good.ownership)), UNITS_PER_TENANT);
    let failed = probe.tenant_listings_failed.load(Ordering::SeqCst);
    assert_eq!(failed, 1, "one pass, one listing");
    assert_eq!(
        ok(&good.ownership).cycle,
        Some(failed + 1),
        "failed cycles are counted"
    );

    probe.fail_tenant_listing.store(true, Ordering::SeqCst);
    let (last_good, last_ownership) = read_at(&good.ownership);
    assert_eq!(last_good, clock.now_ns());
    clock.advance(&memory, HEARTBEAT).await;
    let degraded = wait_cluster(&running, "", "a later listing to fail", |status| {
        is_degraded(&status.ownership) && read_now(&status.maintain_workers, clock.now_ns())
    })
    .await;
    let Section::Degraded {
        read_unix_ns,
        age_ns,
        reason,
        error,
        content,
    } = &degraded.ownership
    else {
        panic!("the wait above ends on a degraded answer");
    };
    assert_eq!(*reason, Reason::StoreError);
    assert!(error.contains("tenant listing down"), "{error}");
    assert_eq!((*read_unix_ns, *age_ns), (last_good, HEARTBEAT_NS));
    assert_eq!(content, last_ownership);
    assert!(is_ok(&degraded.maintain_workers), "sections fail alone");
    assert!(!is_degraded(&degraded.claims));

    probe.fail_tenant_listing.store(false, Ordering::SeqCst);
    step(&clock, &memory, &[&running]).await;
    let recovered = cluster(&running, "").await;
    assert_eq!(ok(&recovered.ownership).cycle, Some(4));
    stop(running).await;
}

/// Run the next pass, which panics, and wait until the supervisor has started
/// the loop again. The step is longer than a jittered pass interval and shorter
/// than a heartbeat, so the one registry LIST it makes due is that of the
/// restarted loop, which arms its pass timer before it.
async fn panicking_pass(
    clock: &SteppedClock,
    store: &MemoryStore,
    probe: &Probe,
    running: &Running,
) -> ClusterStatus {
    probe.panic_tenant_listing.store(true, Ordering::SeqCst);
    let lists = probe.registry_lists();
    clock.advance(store, Duration::from_secs(270)).await;
    let status = wait_cluster(running, "", "the cycle to panic", |status| {
        !is_ok(&status.ownership) && status.ownership != unavailable(Reason::NotReadYet)
    })
    .await;
    probe.panic_tenant_listing.store(false, Ordering::SeqCst);
    wait_until("the loop to restart", || {
        probe.registry_lists() == lists + 1
    })
    .await;
    registry_current(clock, &[running]).await;
    status
}

#[tokio::test]
async fn a_panicked_cycle_is_its_own_reason_until_the_next_good_cycle() {
    const PANICS: &str = "ravel_maintain_loop_panics_total{mode=\"maintain\"}";
    let memory = Arc::new(MemoryStore::new());
    let clock = SteppedClock::new(&memory);
    support::publish_segment(&memory, &TenantId::new("panicked")).await;
    let probe = Probe::new(memory.clone());
    let running = start(clocked(&clock, Mode::Maintain, key(1)), &probe).await;
    registry_current(&clock, &[&running]).await;

    // The first cycle of the process.
    let first = panicking_pass(&clock, &memory, &probe, &running).await;
    assert_eq!(
        first.ownership,
        Section::Unavailable {
            reason: Reason::CyclePanicked,
            error: Some(CYCLE_PANICKED_ERROR.to_string()),
        }
    );
    assert!(is_ok(&first.maintain_workers), "sections fail alone");
    assert!(is_ok(&first.claims));

    step(&clock, &memory, &[&running]).await;
    let good = cluster(&running, "").await;
    let (last_good, last_ownership) = read_at(&good.ownership);
    assert_eq!(last_good, clock.now_ns());
    assert_eq!(total(last_ownership), UNITS_PER_TENANT);
    assert_eq!(last_ownership.cycle, Some(2), "the panicked one is counted");

    // A cycle after a good one.
    let degraded = panicking_pass(&clock, &memory, &probe, &running).await;
    let Section::Degraded {
        read_unix_ns,
        age_ns,
        reason,
        error,
        content,
    } = &degraded.ownership
    else {
        panic!("not degraded: {degraded:#?}");
    };
    assert_eq!(*reason, Reason::CyclePanicked);
    assert_eq!(error, CYCLE_PANICKED_ERROR);
    assert_eq!((*read_unix_ns, *age_ns), (last_good, 270 * NS_PER_SEC));
    assert_eq!(content, last_ownership);
    assert!(is_ok(&degraded.maintain_workers));

    step(&clock, &memory, &[&running]).await;
    let recovered = cluster(&running, "").await;
    assert_eq!(ok(&recovered.ownership).cycle, Some(4));
    assert_eq!(sample_value(&scrape(&running).await, PANICS), Some(2));
    stop(running).await;
}

fn info(address: &str) -> ProcessInfo {
    ProcessInfo {
        build_version: "0.9.1".to_string(),
        mode: "maintain".to_string(),
        advertised_address: address.to_string(),
    }
}

/// A maintaining process and a query worker started a minute before the server
/// that is asked, which reads both from the bucket.
#[tokio::test]
async fn the_route_shows_the_release_mode_address_and_start_of_other_processes() {
    let store = Arc::new(MemoryStore::new());
    let clock = SteppedClock::new(&store);
    let mut config = clocked(&clock, Mode::Maintain, key(1));
    config.maintain.advertised_address = Some("node-a.internal:4320".to_string());
    let maintaining = start(config, &store).await;
    registry_current(&clock, &[&maintaining]).await;
    let mut config = clocked(&clock, Mode::Query, None);
    config.distrib = Some(distrib_settings());
    config.maintain.advertised_address = Some("node-q.internal:4320".to_string());
    let querying = start(config, &store).await;
    let query_current = async |server: &Running| {
        wait_cluster(server, "", "a query registry read at this instant", |s| {
            read_now(&s.query_workers, clock.now_ns())
        })
        .await
    };
    query_current(&querying).await;

    // The query worker beats once more here, and the maintaining process, whose
    // interval is 300 s, does not.
    const MINUTE: Duration = Duration::from_secs(60);
    clock.advance(&store, MINUTE).await;
    let from_query = query_current(&querying).await;

    let mut config = clocked(&clock, Mode::All, key(1));
    config.distrib = Some(distrib_settings());
    config.maintain.advertised_address = Some("[fd00::1]:4320".to_string());
    let asked = start(config, &store).await;
    registry_current(&clock, &[&asked]).await;
    let status = query_current(&asked).await;

    let maintain_row = |id, started, mode: &str, address: &str| MaintainWorker {
        id,
        state: MaintainWorkerState::Live,
        verified: true,
        started_unix_ns: Some(started),
        heartbeat_unix_ns: Some(started),
        last_modified_unix_ns: None,
        age_ns: Some(clock.now_ns() - started),
        version: this_version(),
        mode: Some(mode.to_string()),
        advertised_address: Some(address.to_string()),
        info_rejected: false,
    };
    let own = ok(&status.responder);
    let from_maintaining = cluster(&maintaining, "").await;
    let other = ok(&from_maintaining.responder);
    let mut expected = [
        maintain_row(other.id, T0_NS, "maintain", "node-a.internal:4320"),
        maintain_row(own.id, clock.now_ns(), "all", "[fd00::1]:4320"),
    ];
    expected.sort_by_key(|row| row.id);
    assert_eq!(ok(&status.maintain_workers).workers, expected);

    let query_row = |id, endpoint: &Running, started, mode: &str| QueryWorker {
        id,
        state: QueryWorkerState::Live,
        verified: true,
        fragment_endpoint: Some(endpoint.fragment_addr.expect("bound").to_string()),
        protocol_version: Some(ravel_query::distrib::codec::PROTOCOL_VERSION),
        started_unix_ns: Some(started),
        heartbeat_unix_ns: Some(clock.now_ns()),
        last_modified_unix_ns: None,
        age_ns: Some(0),
        version: this_version(),
        mode: Some(mode.to_string()),
        info_rejected: false,
    };
    let query_id = ok(&from_query.responder).query_worker_id.expect("an id");
    let own_query_id = own.query_worker_id.expect("an id");
    let mut expected = [
        query_row(query_id, &querying, T0_NS, "query"),
        query_row(own_query_id, &asked, clock.now_ns(), "all"),
    ];
    expected.sort_by_key(|row| row.id);
    assert_eq!(ok(&status.query_workers).workers, expected);

    // Each process says of itself what the others read.
    for (responder, address) in [
        (own, "[fd00::1]:4320"),
        (other, "node-a.internal:4320"),
        (ok(&from_query.responder), "node-q.internal:4320"),
    ] {
        assert_eq!(responder.advertised_address.as_deref(), Some(address));
        assert_eq!(Some(&responder.version), this_version().as_ref());
    }
    assert_eq!(own.started_unix_ns, T0_NS + NS_PER_MIN);
    assert_eq!(other.started_unix_ns, T0_NS);

    // A query worker that stops leaves its block on the drained record.
    stop(querying).await;
    clock.advance(&store, MINUTE).await;
    let status = query_current(&asked).await;
    let drained = ok(&status.query_workers)
        .workers
        .iter()
        .find(|row| row.id == query_id)
        .expect("the drained worker is listed");
    assert_eq!(
        (
            drained.state,
            drained.started_unix_ns,
            drained.heartbeat_unix_ns,
            drained.age_ns,
            drained.version.clone(),
            drained.mode.as_deref(),
        ),
        (
            QueryWorkerState::Drained,
            Some(T0_NS),
            None,
            None,
            this_version(),
            Some("query")
        )
    );
    stop(asked).await;
    stop(maintaining).await;
}

/// Four records of processes that are not running: one with no information
/// block, as the release before it writes them; one drained; one whose block
/// was changed after it was signed; and one the drained worker's row must not be
/// taken for, live with a block.
#[tokio::test]
async fn records_without_a_block_drained_and_with_a_bad_block_have_their_own_rows() {
    use prost::Message as _;
    use ravel_proto::sys::v1::WorkerHeartbeat;

    let store = Arc::new(MemoryStore::new());
    let clock = SteppedClock::new(&store);
    support::publish_segment(&store, &TenantId::new("rows")).await;
    let membership = MaintainMembership::new(key(1).expect("a key"));
    let worker = |n| clock.worker().with_process_id(Uuid::from_u128(n));
    let described = |n| worker(n).with_info(info("old:1")).expect("inside the caps");
    for worker in [worker(1), described(3), described(4)] {
        worker
            .write_heartbeat(store.as_ref(), &membership, T0_NS)
            .await
            .expect("seed a record");
    }
    described(2)
        .mark_drained(store.as_ref(), &membership)
        .await
        .expect("seed a drained record");
    let bad = heartbeat_key(&Uuid::from_u128(3));
    let signed = store.get(&bad, GetRange::Full).await.expect("read it back");
    let mut record = WorkerHeartbeat::decode(signed.data).expect("a heartbeat");
    record.info.as_mut().expect("a block").build_version = "6.6.6".to_string();
    store
        .put(&bad, record.encode_to_vec().into(), PutOptions::default())
        .await
        .expect("spoil the block");

    let running = start(clocked(&clock, Mode::Maintain, key(1)), &store).await;
    registry_current(&clock, &[&running]).await;
    step(&clock, &store, &[&running]).await;
    let own = ok(&cluster(&running, "").await.responder).id;
    let addr = running.admin_addr.expect("bound");
    let body: serde_json::Value = get(addr, ROUTE).await.json().await.expect("json");
    let rows = body["maintain_workers"]["workers"]
        .as_array()
        .expect("rows");
    let row = |id: Uuid| {
        rows.iter()
            .find(|row| row["id"] == id.to_string())
            .unwrap_or_else(|| panic!("{id} has a row: {body:#}"))
    };
    let seeded = |n: u128| row(Uuid::from_u128(n)).clone();
    let live = |n: u128| {
        serde_json::json!({
            "id": Uuid::from_u128(n).to_string(),
            "state": "live",
            "verified": true,
            "started_unix_ns": T0_NS,
            "heartbeat_unix_ns": T0_NS,
            "age_ns": HEARTBEAT_NS,
        })
    };
    assert_eq!(seeded(1), live(1), "no new field at all");
    let mut rejected = live(3);
    rejected["info_rejected"] = true.into();
    assert_eq!(seeded(3), rejected, "the mark and none of the values");
    let mut shown = live(4);
    shown["version"] = "0.9.1".into();
    shown["mode"] = "maintain".into();
    shown["advertised_address"] = "old:1".into();
    assert_eq!(seeded(4), shown);
    assert_eq!(
        seeded(2),
        serde_json::json!({
            "id": Uuid::from_u128(2).to_string(),
            "state": "drained",
            "verified": true,
            "started_unix_ns": T0_NS,
            "version": "0.9.1",
            "mode": "maintain",
            "advertised_address": "old:1",
        })
    );
    assert_eq!(row(own)["version"], env!("CARGO_PKG_VERSION"));
    assert!(row(own).get("advertised_address").is_none(), "flag unset");
    assert_eq!(rows.len(), 5);
    assert_eq!(body["maintain_workers"]["rejects"], serde_json::json!([]));

    // A bad block costs no membership, and a drained worker has none.
    let mut members: Vec<Uuid> = [1, 3, 4].map(Uuid::from_u128).to_vec();
    members.push(own);
    members.sort_unstable();
    let status = cluster(&running, "").await;
    assert_eq!(live_ids(ok(&status.maintain_workers)), members);
    let owners: Vec<Uuid> = ok(&status.ownership)
        .share
        .workers
        .iter()
        .map(|worker| worker.id)
        .collect();
    assert_eq!(owners, members);
    stop(running).await;
}

/// `start` refuses a value a record could not carry, in the two modes that write
/// one and in one that does not.
#[tokio::test]
async fn a_start_with_an_address_over_the_cap_is_refused() {
    for mode in [Mode::Maintain, Mode::Gateway, Mode::Query] {
        let mut config = config(mode, key(1).filter(|_| mode == Mode::Maintain));
        config.maintain.advertised_address = Some("a".repeat(256));
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let refusal = ravel_server::start(
            config,
            store.clone(),
            store,
            Arc::new(StoreMetrics::default()),
            None,
        )
        .await
        .err()
        .expect("refused")
        .to_string();
        assert_eq!(
            refusal,
            "this process cannot describe itself in a registry record: advertised_address is 256 \
             bytes long, more than the 255 a registry record carries"
        );
    }
}

#[tokio::test]
async fn an_unmaintained_tenant_is_marked_unknown_and_a_malformed_hash_is_refused() {
    let store = Arc::new(MemoryStore::new());
    let clock = SteppedClock::new(&store);
    let (kept, excluded) = (TenantId::new("kept"), TenantId::new("excluded"));
    publish_two_signals(&store, &kept).await;
    publish_two_signals(&store, &excluded).await;
    let mut config = clocked(&clock, Mode::Maintain, key(1));
    config.fold_tenants = vec![kept.hash()];
    let running = start(config, &store).await;
    registry_current(&clock, &[&running]).await;
    step(&clock, &store, &[&running]).await;

    for hash in [TenantId::new("never-seen").hash(), excluded.hash()] {
        let status = cluster(&running, &by_tenant(&hash)).await;
        let ownership = ok(&status.ownership);
        assert_eq!(
            ownership.tenant,
            Some(TenantUnits {
                tenant_hash: hash,
                unknown_tenant: true,
                units: Vec::new(),
            })
        );
        assert!(ownership.complete);
        assert_eq!(total(ownership), UNITS_PER_TENANT);
    }

    let admin = running.admin_addr.expect("bound");
    let hash = kept.hash().to_hex();
    for bad in [
        "?tenant_hash=".to_string(),
        "?tenant_hash=acme".to_string(),
        format!("?tenant_hash={}", &hash[1..]),
        format!("?tenant_hash={hash}00"),
        format!("?tenant_hash=zz{}", &hash[2..]),
    ] {
        let response = get(admin, &format!("{ROUTE}{bad}")).await;
        assert_eq!(response.status(), 400, "{bad}");
        let body: serde_json::Value = response.json().await.expect("json");
        assert_eq!(
            body,
            serde_json::json!({
                "status": "error",
                "errorType": "bad_data",
                "error": "tenant_hash must be 32 hex characters",
            }),
            "{bad}"
        );
    }
    let twice = get(
        admin,
        &format!("{ROUTE}?tenant_hash={hash}&tenant_hash={hash}"),
    )
    .await;
    assert_eq!(twice.status(), 400);
    stop(running).await;
}

/// One metrics segment in `(tenant, shard 0, hour)`.
async fn publish_l0(store: &dyn ObjectStoreBackend, tenant: &TenantId, hour: u32, seq: u64) {
    let tenant_hash = tenant.hash();
    let writer_id = Uuid::from_u128(9);
    let created_unix_ns = i64::from(hour) * NS_PER_HOUR + NS_PER_SEC;
    let labels = LabelSet::new(vec![Label {
        name: METRIC_NAME_LABEL.to_string(),
        value: "cpu".to_string(),
    }])
    .expect("valid labels");
    let written = SegmentWriter::write(
        vec![SeriesInput {
            series_id: SeriesId::compute(tenant, "cpu", &labels).expect("series id"),
            labels,
            samples: vec![Sample {
                ts_ns: created_unix_ns + seq as i64,
                value: 1.0,
            }],
        }],
        SegmentIdentity {
            tenant_hash: tenant_hash.0,
            shard: 0,
            writer_id: writer_id.to_string(),
            writer_epoch: 1,
            writer_seq: seq,
        },
        IngestBounds {
            min_ingest_ts_ns: created_unix_ns,
            max_ingest_ts_ns: created_unix_ns,
        },
    )
    .expect("write segment");
    let rec = record::build(NewCommitRecord {
        tenant_hash,
        signal: Signal::Metrics,
        shard: 0,
        writer_id,
        writer_epoch: 1,
        writer_seq: seq,
        object_size: written.bytes.len() as u64,
        content_hash: written.summary.blake3,
        sample_count: written.summary.sample_count,
        series_count: written.summary.series_count,
        min_event_ts_ns: written.summary.min_event_ts_ns,
        max_event_ts_ns: written.summary.max_event_ts_ns,
        min_ingest_ts_ns: created_unix_ns,
        max_ingest_ts_ns: created_unix_ns,
        segment_format_version: 1,
        created_unix_ns,
        ingest_hour_bucket: hour,
    })
    .expect("valid record");
    publish_record(store, &rec, written.bytes).await;
}

/// Two metrics segments in shard 0 of an ingest hour that ended hours before
/// `clock`'s time. The hour, and its commit prefix.
async fn publish_compactable(
    store: &MemoryStore,
    clock: &SteppedClock,
    tenant: &TenantId,
) -> (u32, String) {
    let hour = (clock.now_ns() / NS_PER_HOUR) as u32 - 5;
    publish_l0(store, tenant, hour, 1).await;
    publish_l0(store, tenant, hour, 2).await;
    let bucket = keys::commit_shard_hour_prefix(&tenant.hash(), Signal::Metrics, 0, hour)
        .expect("bucket prefix");
    (hour, bucket)
}

#[tokio::test]
async fn a_compaction_in_flight_is_the_one_claim_listed() {
    let memory = Arc::new(MemoryStore::new());
    let clock = SteppedClock::new(&memory);
    let tenant = TenantId::new("claimed");
    let (hour, bucket) = publish_compactable(&memory, &clock, &tenant).await;
    let store = Arc::new(FaultStore::new(memory.clone(), FaultPlan::empty()));
    // The compaction record's PUT, the last write the claim covers.
    let gate = store.hold(Op::Put, Some(format!("{bucket}l1.")), Occurrence::Nth(1));

    let running = start(clocked(&clock, Mode::Maintain, key(1)), &store).await;
    registry_current(&clock, &[&running]).await;
    clock.advance(&memory, HEARTBEAT).await;
    wait_held(&gate, "the maintenance pass compacts the bucket").await;
    // The claim was taken at this instant; 4 s on it is 4 s old.
    clock.advance(&memory, Duration::from_secs(4)).await;
    let status = cluster(&running, "").await;
    let claims = ok(&status.claims);
    assert_eq!(claims.claims.len(), 1, "{claims:#?}");
    let claim = &claims.claims[0];
    assert_eq!(
        claim.unit,
        Some(ClaimUnit {
            tenant_hash: tenant.hash(),
            signal: Signal::Metrics,
            shard: 0,
            hour,
        })
    );
    assert_eq!(claim.state, ClaimRowState::Running);
    assert_eq!(claim.lease_ns, Some(300 * NS_PER_SEC), "the default lease");
    assert!(!claim.lease_expired);
    assert!(!claim.unidentified);
    assert!(claim.attempt_id.is_some());
    assert_eq!(claim.owner_process_id, None);
    assert_eq!(claim.age_ns, Some(4 * NS_PER_SEC));
    assert_eq!(
        (claims.truncated, claims.not_fetched, claims.list_incomplete),
        (false, 0, false)
    );

    let held = gate.held_details();
    assert!(gate.release(held[0].0));
    wait_cluster(&running, "", "the claim to be released", |status| {
        ok(&status.claims).claims.is_empty()
    })
    .await;
    let records = list_all(store.as_ref(), &format!("{bucket}l1."))
        .await
        .expect("list the bucket");
    assert_eq!(records.len(), 1, "the compaction completed");
    stop(running).await;
}

/// The age of the compaction backlog on `/metrics` is the config's clock at
/// the scrape minus the instant the waiting bucket became plannable.
#[tokio::test]
async fn the_backlog_age_is_computed_on_the_configs_clock() {
    const AGE: &str = "ravel_maintain_compaction_backlog_oldest_age_seconds{mode=\"maintain\",signal=\"metrics\"}";
    let memory = Arc::new(MemoryStore::new());
    let clock = SteppedClock::new(&memory);
    let (hour, bucket) = publish_compactable(&memory, &clock, &TenantId::new("waiting")).await;
    let store = Arc::new(FaultStore::new(memory.clone(), FaultPlan::empty()));
    let gate = store.hold(Op::Put, Some(format!("{bucket}l1.")), Occurrence::Nth(1));

    let holder = start(clocked(&clock, Mode::Maintain, key(1)), &store).await;
    registry_current(&clock, &[&holder]).await;
    clock.advance(&memory, HEARTBEAT).await;
    wait_held(&gate, "the holder compacts the bucket under its claim").await;

    // Under another key each server maintains every unit alone, so this one
    // meets the live claim of the first and leaves the bucket waiting. Its
    // pass comes long before the claim's 300 s lease ends.
    let mut config = clocked(&clock, Mode::Maintain, key(2));
    config.maintain.interval = Duration::from_secs(10);
    let waiting = start(config, &store).await;
    registry_current(&clock, &[&waiting]).await;
    clock.advance(&memory, Duration::from_secs(20)).await;
    wait_cluster(&waiting, "", "a maintenance pass", |s| is_ok(&s.ownership)).await;

    // Plannable once the hour has ended and the default flush lifetime of an
    // hour and clock skew allowance of 300 s have passed.
    let plannable_ns = i64::from(hour + 2) * NS_PER_HOUR + 300 * NS_PER_SEC;
    for _ in 0..2 {
        let age = (clock.now_ns() - plannable_ns) / NS_PER_SEC;
        assert_eq!(
            sample_value(&scrape(&waiting).await, AGE),
            Some(age.unsigned_abs())
        );
        clock.advance(&memory, Duration::from_secs(7)).await;
    }

    stop(waiting).await;
    let held = gate.held_details();
    assert!(gate.release(held[0].0));
    stop(holder).await;
}
