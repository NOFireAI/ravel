//! The record a process that serves ingest and runs no maintenance loop keeps
//! under `sys/gateway/workers/` (ADR-5812 decision 4), through started servers:
//! the heartbeat task, the drained stamp of `Running::shutdown`, and the reap by
//! the maintain tier. The servers, the bucket and tokio's timers share one
//! [`SteppedClock`]; [`elapse`] moves tokio's timers alone, which is what the
//! shutdown deadlines run on.

#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/fragment_tls.rs"]
mod fragment_tls;
#[path = "support/stepped_clock.rs"]
mod stepped_clock;
#[path = "support/maintain_mode_all.rs"]
mod support;

use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::metrics::v1::metric::Data as MetricData;
use opentelemetry_proto::tonic::metrics::v1::number_data_point::Value as NumberValue;
use opentelemetry_proto::tonic::metrics::v1::{
    Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics,
};
use prost::Message as _;
use ravel_fleet::cluster_status::{Responder, Section};
use ravel_fleet::gateway_workers::{
    GATEWAY_WORKERS_PREFIX, GatewayRecordKey, GatewayRegistryRead, GatewayWorker,
    GatewayWorkerRecord, gateway_worker_key, read_gateway_registry,
};
use ravel_fleet::query_workers::{QUERY_WORKERS_PREFIX, QueryWorkers, RecordKeys};
use ravel_fleet::record_auth::DRAINED_STAMP_NS;
use ravel_fleet::worker_info::{InfoBlock, ProcessInfo, ReportedInfo};
use ravel_fleet::worker_set::DEFAULT_HEARTBEAT_INTERVAL as BEAT;
use ravel_maintain::worker_set::{MaintainRecordKeys, owner};
use ravel_object_store::fault::{FaultPlan, FaultStore, GateHandle, Occurrence, Op, Sequence};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError, list_all,
};
use ravel_proto::sys::v1::GatewayHeartbeat;
use ravel_server::config::DistribSettings;
use ravel_server::{Mode, Running, ServerConfig};
use ravel_types::TenantId;
use tokio::task::JoinHandle;
use uuid::Uuid;

use stepped_clock::{
    POLL_PAUSE, SteppedClock, T0_NS, cluster, get, pass_current, process_id, registry_current,
    start, stop, wait_held, wait_until,
};

const BEAT_NS: i64 = BEAT.as_nanos() as i64;
/// The liveness window of a record written every [`BEAT`].
const WINDOW_NS: i64 = 3 * BEAT_NS;
const DEPLOYMENT_KEY: [u8; 32] = [9; 32];
const TOKEN: &str = "testtoken";
const ADDRESS: &str = "gateway-0.internal:4320";
/// `--shutdown-timeout` of every server here: ten times the default, so a stall
/// of the test process does not use up a deadline.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(250);
/// What bounds the drained stamp: a tenth of [`SHUTDOWN_TIMEOUT`].
const STAMP_BOUND: Duration = Duration::from_secs(25);

type Bucket = Arc<MemoryStore>;
type Store = Arc<FaultStore<Bucket>>;

fn bucket() -> (Bucket, SteppedClock) {
    let bucket = Arc::new(MemoryStore::new());
    let clock = SteppedClock::new(&bucket);
    (bucket, clock)
}

fn store_with(bucket: &Bucket, plan: FaultPlan) -> Store {
    Arc::new(FaultStore::new(bucket.clone(), plan))
}

/// Counts the calls of `op` under `prefix`, up to 1000, and changes none.
fn counted(op: Op, prefix: &str) -> Sequence {
    (0..1_000).fold(
        Sequence::new(op).with_key_contains(prefix),
        |sequence, _| sequence.then_passthrough(),
    )
}

fn tenant() -> TenantId {
    TenantId::new("acme")
}

/// A keyed bucket's `mode` process on `clock`. With `maintains`, a maintenance
/// pass and a maintain heartbeat fall due once in every step of [`BEAT`].
fn config(clock: &SteppedClock, mode: Mode, maintains: bool) -> ServerConfig {
    let keys = maintains.then(|| MaintainRecordKeys::from_file_keys(&[[7; 32]]).expect("one key"));
    let mut config = clock.drive(support::config(mode, &tenant(), maintains, keys));
    config.maintain.interval = Duration::from_secs(50);
    config.maintain.heartbeat_interval = BEAT;
    config.maintain.advertised_address = Some(ADDRESS.to_string());
    config.deployment_key = Some(Box::new(DEPLOYMENT_KEY));
    config.shutdown_timeout = SHUTDOWN_TIMEOUT;
    // Only a strict write or the shutdown flushes.
    config.max_flush_delay_idle = Duration::from_secs(3_599);
    config.tenant_resolver =
        ravel_server::tenant::build_resolver(HashMap::from([(TOKEN.to_string(), tenant())]), false);
    config
}

fn distributed(mut config: ServerConfig) -> ServerConfig {
    config.distrib = Some(DistribSettings {
        fragment_keys: vec![[0x5a; 32]],
        sql_ticket_keys: Some(vec![[0x5c; 32]]),
        max_inflight_fragments: 32,
        max_inflight_federated_resolves: 8,
        thresholds: Default::default(),
        fragment_listener: fragment_tls::listener_settings(),
        advertise_endpoint: None,
    });
    config
}

async fn read(bucket: &Bucket, now_ns: i64) -> GatewayRegistryRead {
    let key = GatewayRecordKey::from_deployment_key(&DEPLOYMENT_KEY);
    read_gateway_registry(bucket.as_ref(), Some(&key), now_ns, WINDOW_NS)
        .await
        .expect("read the gateway registry")
}

/// The one record of the bucket as stored, or `None`.
async fn stored(bucket: &Bucket) -> Option<GatewayHeartbeat> {
    let keys = keys_under(bucket, GATEWAY_WORKERS_PREFIX).await;
    assert!(keys.len() <= 1, "one gateway at most: {keys:?}");
    let got = bucket.get(keys.first()?, GetRange::Full).await;
    Some(GatewayHeartbeat::decode(got.expect("the record").data).expect("decodes"))
}

async fn stamp(bucket: &Bucket) -> Option<i64> {
    stored(bucket).await.map(|record| record.heartbeat_unix_ns)
}

async fn wait_stamp(bucket: &Bucket, want: i64) {
    for _ in 0..stepped_clock::MAX_POLLS {
        if stamp(bucket).await == Some(want) {
            return;
        }
        tokio::time::sleep(POLL_PAUSE).await;
    }
    panic!("no record stamped {want}: {:?}", stored(bucket).await);
}

async fn keys_under(bucket: &Bucket, prefix: &str) -> Vec<String> {
    let listed = list_all(bucket.as_ref(), prefix).await.expect("list");
    listed.into_iter().map(|meta| meta.key).collect()
}

async fn responder(running: &Running) -> Responder {
    match cluster(running, "").await.responder {
        Section::Ok { content, .. } => content,
        other => panic!("no responder: {other:#?}"),
    }
}

/// What a reader with the key shows for a record of `process` stamped
/// `heartbeat_unix_ns`.
fn verified(process: &Responder, heartbeat_unix_ns: i64) -> GatewayWorkerRecord {
    GatewayWorkerRecord {
        process_id: process.id,
        heartbeat_unix_ns,
        verified: true,
        info: InfoBlock::Verified(ReportedInfo {
            process: ProcessInfo {
                build_version: process.version.clone(),
                mode: process.mode.clone(),
                advertised_address: process.advertised_address.clone().unwrap_or_default(),
            },
            process_started_unix_ns: process.started_unix_ns,
        }),
    }
}

/// Move tokio's timers on by `time`, and neither the servers' clock nor the
/// bucket's.
async fn elapse(time: Duration) {
    tokio::time::pause();
    tokio::time::advance(time).await;
    tokio::time::resume();
}

/// Let the tasks that are ready run.
async fn settle() {
    for _ in 0..20 {
        tokio::time::sleep(POLL_PAUSE).await;
    }
}

/// Start `running`'s shutdown and return once its listeners are closed.
async fn begin_stop(running: Running) -> JoinHandle<anyhow::Result<()>> {
    let addr = running.http_addr;
    let stopping = tokio::spawn(running.shutdown());
    for _ in 0..stepped_clock::MAX_POLLS {
        if tokio::net::TcpStream::connect(addr).await.is_err() {
            return stopping;
        }
        tokio::time::sleep(POLL_PAUSE).await;
    }
    panic!("the listener never closed");
}

/// The shutdown returned inside `--shutdown-timeout`: one cut off there is an
/// error.
async fn stopped_in_time(stopping: JoinHandle<anyhow::Result<()>>) {
    tokio::time::timeout(Duration::from_secs(20), stopping)
        .await
        .expect("the shutdown returns")
        .expect("the shutdown does not panic")
        .expect("no overrun of --shutdown-timeout");
}

fn hold_record_put(store: &Store) -> GateHandle {
    store.hold(
        Op::Put,
        Some(GATEWAY_WORKERS_PREFIX.to_string()),
        Occurrence::Nth(1),
    )
}

/// The WARN lines of this thread, which is where a `#[tokio::test]` runtime
/// runs every task of the servers.
#[derive(Clone, Default)]
struct CapturedLog(Arc<Mutex<Vec<u8>>>);

impl CapturedLog {
    fn install(&self) -> tracing::subscriber::DefaultGuard {
        let log = self.clone();
        tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_writer(move || log.clone())
                .with_max_level(tracing::Level::WARN)
                .with_ansi(false)
                .finish(),
        )
    }

    fn lines(&self, needle: &str) -> Vec<String> {
        String::from_utf8_lossy(&self.0.lock().expect("log buffer lock"))
            .lines()
            .filter(|line| line.contains(needle))
            .map(str::to_string)
            .collect()
    }
}

impl io::Write for CapturedLog {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().expect("log lock").extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Export one point in the given ingest mode; an accepted one is a 200.
async fn export(running: &Running, ingest_mode: &str) {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("after the epoch");
    let body = ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![Metric {
                    name: "accepted".to_string(),
                    data: Some(MetricData::Gauge(Gauge {
                        data_points: vec![NumberDataPoint {
                            time_unix_nano: now.as_nanos() as u64,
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
    };
    let response = reqwest::Client::new()
        .post(format!("http://{}/v1/metrics", running.http_addr))
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("content-type", "application/x-protobuf")
        .header("x-ravel-ingest-mode", ingest_mode)
        .body(body.encode_to_vec())
        .send()
        .await
        .expect("the export completes");
    assert_eq!(response.status(), 200, "{ingest_mode}");
}

/// `t/<tenant>/m/<level>/`.
fn metrics_prefix(level: &str) -> String {
    format!("t/{}/m/{level}/", tenant().hash().to_hex())
}

#[tokio::test]
async fn a_gateway_process_writes_its_record_and_a_maintain_process_reaps_it() {
    let (bucket, clock) = bucket();
    let calls = [Op::Get, Op::Head, Op::Delete].map(|op| counted(op, GATEWAY_WORKERS_PREFIX));
    let plan = calls
        .into_iter()
        .fold(FaultPlan::empty(), |plan, calls| plan.with_sequence(calls));
    let store = store_with(&bucket, plan);
    let maintain = start(config(&clock, Mode::Maintain, true), &store).await;
    let gateway = start(config(&clock, Mode::Gateway, false), &store).await;
    registry_current(&clock, &[&maintain]).await;
    wait_stamp(&bucket, T0_NS).await;

    let process = responder(&gateway).await;
    assert_eq!(process.mode, "gateway");
    assert_eq!(process.version, env!("CARGO_PKG_VERSION"));
    assert_eq!(process.started_unix_ns, T0_NS);
    assert_eq!(process.advertised_address.as_deref(), Some(ADDRESS));
    let live = |stamp| GatewayRegistryRead {
        live: vec![verified(&process, stamp)],
        ..Default::default()
    };
    assert_eq!(read(&bucket, clock.now_ns()).await, live(T0_NS));

    // The second heartbeat, one interval after the first.
    clock.advance(&bucket, BEAT).await;
    wait_stamp(&bucket, T0_NS + BEAT_NS).await;
    pass_current(&clock, &[&maintain]).await;
    assert_eq!(read(&bucket, clock.now_ns()).await, live(T0_NS + BEAT_NS));

    drop(gateway);
    settle().await;
    for _ in 0..6 {
        clock.advance(&bucket, BEAT).await;
        pass_current(&clock, &[&maintain]).await;
        assert_eq!(
            stamp(&bucket).await,
            Some(T0_NS + BEAT_NS),
            "neither rewritten nor reaped at {} s",
            (clock.now_ns() - T0_NS - BEAT_NS) / 1_000_000_000
        );
    }
    assert_eq!(clock.now_ns(), T0_NS + BEAT_NS + 360 * 1_000_000_000);
    clock.advance(&bucket, BEAT).await;
    pass_current(&clock, &[&maintain]).await;
    assert_eq!(stamp(&bucket).await, None, "reaped past 360 s");

    let [gets, heads, deletes] = [0, 1, 2].map(|sequence| store.sequence_progress(sequence));
    assert_eq!((gets, heads, deletes), (0, 0, 1));
    stop(maintain).await;
}

#[tokio::test]
async fn a_planned_stop_leaves_a_drained_record_that_is_reaped_by_its_age() {
    let (bucket, clock) = bucket();
    let maintain = start(config(&clock, Mode::Maintain, true), &bucket).await;
    let gateway = start(config(&clock, Mode::Gateway, false), &bucket).await;
    registry_current(&clock, &[&maintain]).await;
    wait_stamp(&bucket, T0_NS).await;
    let process = responder(&gateway).await;
    stop(gateway).await;
    let drained = GatewayRegistryRead {
        drained: vec![verified(&process, DRAINED_STAMP_NS)],
        ..Default::default()
    };
    assert_eq!(read(&bucket, clock.now_ns()).await, drained);

    for _ in 0..6 {
        clock.advance(&bucket, BEAT).await;
        pass_current(&clock, &[&maintain]).await;
        assert_eq!(stamp(&bucket).await, Some(DRAINED_STAMP_NS));
    }
    clock.advance(&bucket, BEAT).await;
    pass_current(&clock, &[&maintain]).await;
    assert_eq!(stamp(&bucket).await, None);
    stop(maintain).await;
}

/// The store holds the second heartbeat PUT when the shutdown starts. The stamp
/// waits for it, and is given up at its bound when the store never answers.
#[tokio::test]
async fn no_live_stamp_follows_the_drained_one_with_a_heartbeat_put_held_at_shutdown() {
    for answered in [true, false] {
        let log = CapturedLog::default();
        let _guard = log.install();
        let (bucket, clock) = bucket();
        let store = store_with(&bucket, FaultPlan::empty());
        let gateway = start(config(&clock, Mode::Gateway, false), &store).await;
        wait_stamp(&bucket, T0_NS).await;
        let gate = hold_record_put(&store);
        clock.advance(&bucket, BEAT).await;
        wait_held(&gate, "the heartbeat PUT").await;

        let stopping = begin_stop(gateway).await;
        settle().await;
        assert_eq!(stamp(&bucket).await, Some(T0_NS), "the stamp waits");
        assert!(!stopping.is_finished());
        let last = if answered {
            stepped_clock::release(&gate);
            stopped_in_time(stopping).await;
            DRAINED_STAMP_NS
        } else {
            elapse(STAMP_BOUND).await;
            stopped_in_time(stopping).await;
            assert_eq!(stamp(&bucket).await, Some(T0_NS), "no stamp was written");
            assert_eq!(log.lines("did not finish within its bound").len(), 1);
            stepped_clock::release(&gate);
            settle().await;
            T0_NS + BEAT_NS
        };
        assert_eq!(stamp(&bucket).await, Some(last), "answered={answered}");
        clock.advance(&bucket, BEAT).await;
        settle().await;
        assert_eq!(stamp(&bucket).await, Some(last), "nothing follows it");
    }
}

/// The stamp is written after the acknowledged data is stored, and not at all
/// when storing it uses up the drain.
#[tokio::test]
async fn the_drained_stamp_waits_for_the_acknowledged_data() {
    for stored_in_time in [true, false] {
        let (bucket, clock) = bucket();
        let store = store_with(&bucket, FaultPlan::empty());
        let gateway = start(config(&clock, Mode::Gateway, false), &store).await;
        wait_stamp(&bucket, T0_NS).await;
        export(&gateway, "buffered").await;
        let gate = store.hold(Op::Put, Some(metrics_prefix("l0")), Occurrence::Always);

        let stopping = begin_stop(gateway).await;
        wait_held(&gate, "the data PUT of the drain").await;
        settle().await;
        assert_eq!(
            stamp(&bucket).await,
            Some(T0_NS),
            "no stamp before the data"
        );
        if stored_in_time {
            stepped_clock::release(&gate);
            stopped_in_time(stopping).await;
            assert_eq!(keys_under(&bucket, &metrics_prefix("c")).await.len(), 1);
            assert_eq!(stamp(&bucket).await, Some(DRAINED_STAMP_NS));
        } else {
            elapse(SHUTDOWN_TIMEOUT).await;
            let outcome = stopping.await.expect("the shutdown does not panic");
            outcome.expect_err("the drain overran");
            settle().await;
            assert_eq!(stamp(&bucket).await, Some(T0_NS), "no time was left");
        }
    }
}

/// A stamp the store holds delays neither the metadata sink's last flush nor
/// the shutdown past the stamp's bound.
#[tokio::test]
async fn a_held_stamp_takes_no_time_from_the_metadata_flush() {
    let (bucket, clock) = bucket();
    let store = store_with(&bucket, FaultPlan::empty());
    let gateway = start(config(&clock, Mode::Gateway, false), &store).await;
    wait_stamp(&bucket, T0_NS).await;
    let hash = tenant().hash();
    gateway.metadata_sink.as_ref().expect("a sink").observe(
        &tenant(),
        hash,
        [ravel_otlp::metadata::MetricMetadata {
            family_name: "accepted".to_string(),
            kind: ravel_otlp::metadata::MetricKind::Gauge,
            help: "points".to_string(),
            unit: String::new(),
        }],
    );
    let metadata = format!("t/{}/m/meta", hash.to_hex());
    assert!(bucket.head(&metadata).await.is_err(), "not flushed yet");

    let gate = hold_record_put(&store);
    let stopping = begin_stop(gateway).await;
    wait_held(&gate, "the stamp's PUT").await;
    settle().await;
    assert!(bucket.head(&metadata).await.is_ok(), "flushed meanwhile");
    assert!(!stopping.is_finished());
    elapse(STAMP_BOUND).await;
    stopped_in_time(stopping).await;
    assert_eq!(stamp(&bucket).await, Some(T0_NS));
}

/// Which processes write a record, and which mode it names.
#[tokio::test]
async fn only_a_process_that_serves_ingest_and_runs_no_maintenance_loop_writes_one() {
    for (mode, maintains, distributes, want) in [
        (Mode::Gateway, false, false, Some("gateway")),
        (Mode::All, false, false, Some("all")),
        (Mode::All, false, true, Some("all")),
        (Mode::All, true, false, None),
        (Mode::Maintain, true, false, None),
        (Mode::Query, false, false, None),
        (Mode::Query, false, true, None),
    ] {
        let case = format!("{mode:?} maintains={maintains} distributes={distributes}");
        let (bucket, clock) = bucket();
        let mut config = config(&clock, mode, maintains);
        if distributes {
            config = distributed(config);
        }
        let running = start(config, &bucket).await;
        let id = process_id(&running).await;
        clock.advance(&bucket, BEAT).await;
        settle().await;
        let mode_of = |record: GatewayHeartbeat| record.info.expect("a block").mode;
        let written = stored(&bucket).await.map(mode_of);
        assert_eq!(written.as_deref(), want, "{case}");
        stop(running).await;
        let left = keys_under(&bucket, GATEWAY_WORKERS_PREFIX).await;
        let expected: Vec<String> = want.iter().map(|_| gateway_worker_key(&id)).collect();
        assert_eq!(left, expected, "{case}: after the shutdown");
    }
}

#[tokio::test]
async fn an_unkeyed_process_writes_an_empty_mac() {
    let (bucket, clock) = bucket();
    let mut config = config(&clock, Mode::Gateway, false);
    config.deployment_key = None;
    let gateway = start(config, &bucket).await;
    wait_stamp(&bucket, T0_NS).await;
    let live = stored(&bucket).await.expect("a record");
    assert!(live.mac.is_empty(), "{live:?}");
    let process = responder(&gateway).await;
    assert_eq!(live.process_id, process.id.as_bytes());
    stop(gateway).await;
    let drained = stored(&bucket).await.expect("a record");
    assert_eq!(drained.heartbeat_unix_ns, DRAINED_STAMP_NS);
    assert!(drained.mac.is_empty(), "{drained:?}");
}

/// Denies the first `left` PUTs of a gateway record, as S3 does for a role
/// without the grant.
struct DenyRecordPuts {
    bucket: Bucket,
    left: AtomicU64,
    denied: AtomicU64,
}

#[async_trait]
impl ObjectStoreBackend for DenyRecordPuts {
    async fn put(&self, k: &str, d: Bytes, o: PutOptions) -> Result<PutOutcome, StoreError> {
        if k.starts_with(GATEWAY_WORKERS_PREFIX) && self.left.load(Ordering::SeqCst) > 0 {
            self.left.fetch_sub(1, Ordering::SeqCst);
            self.denied.fetch_add(1, Ordering::SeqCst);
            return Err(StoreError::AccessDenied("no s3:PutObject".to_string()));
        }
        self.bucket.put(k, d, o).await
    }
    async fn get(&self, k: &str, r: GetRange) -> Result<GetOutcome, StoreError> {
        self.bucket.get(k, r).await
    }
    async fn head(&self, k: &str) -> Result<ObjectMeta, StoreError> {
        self.bucket.head(k).await
    }
    async fn list(&self, p: &str, t: Option<PageToken>) -> Result<ListPage, StoreError> {
        self.bucket.list(p, t).await
    }
    async fn list_delimited(&self, p: &str) -> Result<DelimitedList, StoreError> {
        self.bucket.list_delimited(p).await
    }
    async fn delete(&self, k: &str) -> Result<(), StoreError> {
        self.bucket.delete(k).await
    }
    fn capabilities(&self) -> Capabilities {
        self.bucket.capabilities()
    }
}

/// The store denies the first two PUTs of the record and then grants them.
#[tokio::test]
async fn a_denied_put_is_logged_once_and_the_gateway_serves_as_before() {
    let log = CapturedLog::default();
    let _guard = log.install();
    let (bucket, clock) = bucket();
    let store = Arc::new(DenyRecordPuts {
        bucket: bucket.clone(),
        left: AtomicU64::new(2),
        denied: AtomicU64::new(0),
    });
    let denied = || store.denied.load(Ordering::SeqCst);
    let gateway = start(config(&clock, Mode::Gateway, false), &store).await;
    wait_until("the first PUT", || denied() == 1).await;
    assert_eq!(get(gateway.http_addr, "/readyz").await.status(), 200);
    export(&gateway, "strict-arrival").await;
    assert_eq!(keys_under(&bucket, &metrics_prefix("c")).await.len(), 1);

    clock.advance(&bucket, BEAT).await;
    wait_until("the second PUT", || denied() == 2).await;
    settle().await;
    let warnings = log.lines("gateway heartbeat write failed");
    assert_eq!(warnings.len(), 1, "{warnings:#?}");
    let key = gateway_worker_key(&process_id(&gateway).await);
    assert!(
        warnings[0].contains(&key) && warnings[0].contains("no s3:PutObject"),
        "{warnings:#?}"
    );
    assert_eq!(get(gateway.http_addr, "/readyz").await.status(), 200);
    assert_eq!(stamp(&bucket).await, None);

    clock.advance(&bucket, BEAT).await;
    wait_stamp(&bucket, T0_NS + 2 * BEAT_NS).await;
    stop(gateway).await;
}

/// The first PUT never returns: the start does not wait for it, no second PUT is
/// issued beside it, and the shutdown gives up on it.
#[tokio::test]
async fn a_put_that_hangs_delays_neither_the_start_nor_the_shutdown() {
    let log = CapturedLog::default();
    let _guard = log.install();
    let (bucket, clock) = bucket();
    let store = store_with(&bucket, FaultPlan::empty());
    let gate = store.hold(
        Op::Put,
        Some(GATEWAY_WORKERS_PREFIX.to_string()),
        Occurrence::Always,
    );
    let starting = start(config(&clock, Mode::Gateway, false), &store);
    let gateway = tokio::time::timeout(Duration::from_secs(20), starting)
        .await
        .expect("the start does not wait for the PUT");
    wait_held(&gate, "the first PUT").await;
    assert_eq!(get(gateway.http_addr, "/readyz").await.status(), 200);

    assert!(log.lines("has had no answer").is_empty());
    for _ in 0..3 {
        clock.advance(&bucket, BEAT).await;
        settle().await;
        assert_eq!(gate.held_count(), 1, "one PUT is outstanding");
        let warnings = log.lines("has had no answer");
        assert_eq!(warnings.len(), 1, "{warnings:#?}");
        assert!(warnings[0].contains(GATEWAY_WORKERS_PREFIX));
    }
    export(&gateway, "strict-arrival").await;

    let stopping = begin_stop(gateway).await;
    settle().await;
    elapse(STAMP_BOUND).await;
    stopped_in_time(stopping).await;
    assert_eq!(gate.held_count(), 1, "no stamp beside the held PUT");
    assert_eq!(stamp(&bucket).await, None);
}

/// Two maintain processes that see each other: per pass, the owner of a
/// registry's unit lists that registry and deletes its dead key, and the other
/// process sends it no request.
#[tokio::test]
async fn one_maintain_process_of_a_fleet_reaps_each_registry() {
    const REGISTRIES: [&str; 2] = [QUERY_WORKERS_PREFIX, GATEWAY_WORKERS_PREFIX];
    let (bucket, clock) = bucket();
    let plan = || {
        REGISTRIES.iter().fold(FaultPlan::empty(), |plan, prefix| {
            plan.with_sequence(counted(Op::List, prefix))
                .with_sequence(counted(Op::Delete, prefix))
        })
    };
    let stores = [store_with(&bucket, plan()), store_with(&bucket, plan())];
    let a = start(config(&clock, Mode::Maintain, true), &stores[0]).await;
    let b = start(config(&clock, Mode::Maintain, true), &stores[1]).await;
    let both = [&a, &b];
    // After the first step each has read the other's record, and the pass of the
    // second step uses that live set.
    for _ in 0..2 {
        registry_current(&clock, &both).await;
        clock.advance(&bucket, BEAT).await;
        pass_current(&clock, &both).await;
    }
    registry_current(&clock, &both).await;

    // A record of each registry, last written 420 s ago.
    let ms = |ns: i64| u64::try_from(ns / 1_000_000).expect("after the epoch");
    bucket.set_clock_ms(ms(clock.now_ns() - 7 * BEAT_NS));
    GatewayWorker::new(Uuid::from_u128(1), ProcessInfo::default(), 0, None)
        .expect("no value over its cap")
        .write_heartbeat(bucket.as_ref(), 0)
        .await
        .expect("a dead gateway record");
    let query_keys = RecordKeys::from_file_keys(&[[0x5a; 32]]).expect("one key");
    QueryWorkers::with_defaults("10.0.0.1:9443", 1, query_keys)
        .write_heartbeat(bucket.as_ref(), 0)
        .await
        .expect("a dead query worker record");
    bucket.set_clock_ms(ms(clock.now_ns()));

    let calls = || {
        stores
            .each_ref()
            .map(|s| [0, 1, 2, 3].map(|i| s.sequence_progress(i)))
    };
    let before = calls();
    clock.advance(&bucket, BEAT).await;
    pass_current(&clock, &both).await;
    let after = calls();
    let ids = [process_id(&a).await, process_id(&b).await];
    for (process, id) in ids.iter().enumerate() {
        for (registry, prefix) in REGISTRIES.iter().enumerate() {
            let mut live = ids.to_vec();
            live.sort();
            let owns = u64::from(owner(prefix.as_bytes(), &live) == Some(*id));
            let made = [0, 1].map(|call| {
                let sequence = 2 * registry + call;
                after[process][sequence] - before[process][sequence]
            });
            assert_eq!(made, [owns, owns], "LISTs and DELETEs of {id} on {prefix}");
        }
    }
    for prefix in REGISTRIES {
        assert_eq!(keys_under(&bucket, prefix).await, Vec::<String>::new());
    }
    stop(a).await;
    stop(b).await;
}

/// A gateway beside a maintain and a distributed query process: each of those
/// two sees itself alone in its live set.
#[tokio::test]
async fn a_gateway_is_in_no_live_set() {
    let (bucket, clock) = bucket();
    let gateway = start(config(&clock, Mode::Gateway, false), &bucket).await;
    wait_stamp(&bucket, T0_NS).await;
    let maintain = start(config(&clock, Mode::Maintain, true), &bucket).await;
    let query = distributed(config(&clock, Mode::Query, false));
    let query = start(query, &bucket).await;
    // Each waits for the tick at this instant, whose timer the next step fires.
    let query_read = async || {
        stepped_clock::wait_cluster(&query, "", "a query registry read", |status| {
            stepped_clock::read_now(&status.query_workers, clock.now_ns())
        })
        .await
    };
    for _ in 0..2 {
        registry_current(&clock, &[&maintain]).await;
        query_read().await;
        clock.advance(&bucket, BEAT).await;
        pass_current(&clock, &[&maintain]).await;
    }
    registry_current(&clock, &[&maintain]).await;
    wait_stamp(&bucket, clock.now_ns()).await;

    let gateway_id = process_id(&gateway).await;
    let maintain_id = process_id(&maintain).await;
    let seen = cluster(&maintain, "").await;
    let Section::Ok { content, .. } = &seen.maintain_workers else {
        panic!("{seen:#?}");
    };
    let ids: Vec<Uuid> = content.workers.iter().map(|worker| worker.id).collect();
    assert_eq!((ids, content.rejects.len()), (vec![maintain_id], 0));
    let Section::Ok { content, .. } = &seen.ownership else {
        panic!("{seen:#?}");
    };
    let owners: Vec<Uuid> = content.share.workers.iter().map(|w| w.id).collect();
    assert_eq!(owners, [maintain_id]);

    let query_id = responder(&query).await.query_worker_id;
    let seen = query_read().await;
    let Section::Ok { content, .. } = &seen.query_workers else {
        panic!("{seen:#?}");
    };
    let ids: Vec<Option<Uuid>> = content.workers.iter().map(|w| Some(w.id)).collect();
    assert_eq!((ids, content.rejects.len()), (vec![query_id], 0));
    assert_ne!(query_id, Some(gateway_id));
    for running in [gateway, maintain, query] {
        stop(running).await;
    }
}
