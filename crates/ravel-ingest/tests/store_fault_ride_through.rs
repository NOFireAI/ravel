//! A buffered flush that meets a retryable object-store fault keeps retrying
//! until its deadline (issue #5664), for all three signals and both PUTs. The
//! retry settings are the shipped defaults throughout; every wait is on the
//! injected clock.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use common::{TestClock, make_point, span_on_shard, tenant};
use ravel_commit::record;
use ravel_ingest::{
    AckedLossCause, AckedRowsSnapshot, IngestByteBudget, IngestByteBudgetLimit, IngestConfig,
    IngestRouter, LogIngestRouter, LogWriteError, PendingAckBudget, SpanIngestRouter, WriteMode,
};
use ravel_logseg::stream_attrs_bytes;
use ravel_object_store::fault::{FaultKind, FaultPlan, FaultStore, Op, Rule, ScriptedFault};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError, list_all,
};
use ravel_otlp::logs_normalize::NormalizedLogRecord;
use ravel_types::Signal;
use ravel_types::logstream::{AttrValue, log_stream_id};

const BASE_NS: i64 = 1_700_000_000_000_000_000;
const STEP_NS: i64 = 100_000_000;
const DATA_PUT: &str = "/l0/";
const COMMIT_PUT: &str = "/c/";

/// The fault lasts this many clock steps: 30 s.
const FAULT_STEPS: usize = 300;
/// One write every half second of injected time.
const STEPS_PER_WRITE: usize = 5;
const ROWS_PER_WRITE: u64 = 3;

/// A store whose [`FaultStore`] rules apply only while it is down, with the
/// faulted PUTs counted by key. A flush pins its keys, so one key is one flush.
struct Outage {
    faults: FaultStore<MemoryStore>,
    down: AtomicBool,
    faulted_puts: Mutex<BTreeMap<String, u64>>,
}

impl Outage {
    fn new(key_contains: &str, fault: ScriptedFault) -> Arc<Self> {
        let plan =
            FaultPlan::empty().with_rule(Rule::new(Op::Put, fault).with_key_contains(key_contains));
        Arc::new(Outage {
            faults: FaultStore::new(MemoryStore::new(), plan),
            down: AtomicBool::new(false),
            faulted_puts: Mutex::new(BTreeMap::new()),
        })
    }

    fn set_down(&self, down: bool) {
        self.down.store(down, Ordering::SeqCst);
    }

    fn most_faults_on_one_key(&self) -> u64 {
        let by_key = self.faulted_puts.lock().unwrap();
        by_key.values().copied().max().unwrap_or(0)
    }

    fn faults_over_all_keys(&self) -> u64 {
        self.faulted_puts.lock().unwrap().values().sum()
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
        let outcome = self.faults.put(key, data, opts).await;
        if outcome.is_err() {
            *self
                .faulted_puts
                .lock()
                .unwrap()
                .entry(key.to_string())
                .or_insert(0) += 1;
        }
        outcome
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

enum Router {
    Metrics(IngestRouter),
    Logs(LogIngestRouter),
    Spans(SpanIngestRouter),
}

/// The counters the assertions read, in one shape for the three signals.
#[derive(Debug)]
struct Counts {
    abandoned_retry_exhausted: u64,
    put_retries: u64,
    acked_rows: AckedRowsSnapshot,
}

struct Rig {
    router: Router,
    store: Arc<Outage>,
    clock: Arc<TestClock>,
    budget: Arc<IngestByteBudget>,
    next_ts_ns: i64,
}

impl Rig {
    fn new(
        signal: Signal,
        config: IngestConfig,
        limit: IngestByteBudgetLimit,
        store: Arc<Outage>,
    ) -> Self {
        let clock = TestClock::new(BASE_NS);
        let budget = IngestByteBudget::shared(limit);
        let acks = Arc::new(PendingAckBudget::new(0));
        let router = match signal {
            Signal::Metrics => Router::Metrics(
                IngestRouter::new(config, store.clone(), signal, clock.clone(), acks)
                    .with_budget(budget.clone()),
            ),
            Signal::Logs => Router::Logs(
                LogIngestRouter::new(config, store.clone(), clock.clone(), acks)
                    .with_budget(budget.clone()),
            ),
            Signal::Spans => Router::Spans(
                SpanIngestRouter::new(config, store.clone(), clock.clone(), acks)
                    .with_budget(budget.clone()),
            ),
            other => panic!("no ingest router for {other:?}"),
        };
        Rig {
            router,
            store,
            clock,
            budget,
            next_ts_ns: 1_000,
        }
    }

    /// Sends one buffered write of `rows` rows, each with its own timestamp.
    /// True when it was acknowledged; a refusal must be retryable.
    async fn write(&mut self, rows: u64) -> bool {
        let first_ns = self.next_ts_ns;
        self.next_ts_ns += rows as i64;
        let stamps = (0..rows as i64).map(|i| first_ns + i);
        let acme = tenant("acme");
        let mode = WriteMode::Buffered;
        let deadline = Duration::from_secs(5);
        let refused = match &self.router {
            Router::Metrics(router) => {
                let points = stamps
                    .map(|ts| make_point(&acme, "cpu", &[("host", "a")], ts, 1.0))
                    .collect();
                let written = router.write(acme.clone(), points, mode, deadline).await;
                written.err().map(|e| (e.is_retryable(), e.to_string()))
            }
            Router::Logs(router) => {
                let records = stamps.map(log_record).collect();
                let written = router.write(acme, records, mode, deadline).await;
                written.err().map(|e| (e.is_retryable(), e.to_string()))
            }
            Router::Spans(router) => {
                let spans = stamps.map(|ts| span_on_shard(0, 1, ts)).collect();
                let written = router.write(acme, spans, mode, deadline).await;
                written.err().map(|e| (e.is_retryable(), e.to_string()))
            }
        };
        if let Some((retryable, error)) = &refused {
            assert!(retryable, "a refused write must be retryable: {error}");
        }
        settle().await;
        refused.is_none()
    }

    fn counts(&self) -> Counts {
        macro_rules! counts {
            ($snapshot:expr) => {{
                let snapshot = $snapshot;
                Counts {
                    abandoned_retry_exhausted: snapshot.abandoned_retry_exhausted,
                    put_retries: snapshot.put_retries,
                    acked_rows: snapshot.acked_rows,
                }
            }};
        }
        match &self.router {
            Router::Metrics(router) => counts!(router.metrics_snapshot()),
            Router::Logs(router) => counts!(router.metrics_snapshot()),
            Router::Spans(router) => counts!(router.metrics_snapshot()),
        }
    }

    async fn advance(&self, steps: usize) {
        for _ in 0..steps {
            self.clock.advance_ns(STEP_NS);
            settle().await;
        }
    }

    /// Rows in the store's commit records, each of whose data object must be
    /// there at the size the record names.
    async fn committed_rows(&self) -> u64 {
        let store = self.store.faults.inner();
        let mut rows = 0;
        for object in list_all(store, "t/").await.expect("list") {
            if !object.key.contains(COMMIT_PUT) {
                continue;
            }
            let bytes = store
                .get(&object.key, GetRange::Full)
                .await
                .expect("get commit record")
                .data;
            let commit = record::decode(&bytes).expect("decode commit record");
            let data = store.head(&commit.object_key).await.expect("data object");
            assert_eq!(data.size, commit.object_size);
            rows += commit.sample_count;
        }
        rows
    }

    async fn shutdown(self) {
        match self.router {
            Router::Metrics(router) => router.shutdown().await,
            Router::Logs(router) => router.shutdown().await,
            Router::Spans(router) => router.shutdown().await,
        }
    }
}

/// Lets every task that can run do so. The test runtime has one thread, so
/// yielding hands it to the shard actor and its flush tasks.
async fn settle() {
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
}

fn log_record(ts_ns: i64) -> NormalizedLogRecord {
    let resource = vec![("service.name".to_string(), AttrValue::Str("api".into()))];
    NormalizedLogRecord {
        stream_id: log_stream_id(&resource, "scope", "", &[]),
        stream_attrs: stream_attrs_bytes(&resource, "scope", "", &[]).into(),
        ts_ns,
        observed_ts_ns: ts_ns,
        severity_num: 9,
        severity_text: "INFO".to_string(),
        body: "checkout".to_string(),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs: Vec::new(),
    }
}

/// Every write asks for a flush of its own. The retry count, base delay and cap
/// stay at their defaults.
fn flush_per_write() -> IngestConfig {
    IngestConfig {
        shard_count: 1,
        target_bytes: 1,
        ..IngestConfig::default()
    }
}

fn transient() -> ScriptedFault {
    ScriptedFault::Transient("connection reset".into())
}

/// Writes steadily through a 30 s fault on every PUT whose key holds
/// `key_contains`, then through its end, and checks that each acknowledged row
/// is in a committed object. Returns the rows acknowledged and the writes
/// refused while the fault lasted.
async fn ride_out(signal: Signal, key_contains: &str, limit: IngestByteBudgetLimit) -> (u64, u64) {
    let label = format!("{signal:?} {key_contains}");
    let store = Outage::new(key_contains, transient());
    let mut rig = Rig::new(signal, flush_per_write(), limit, store);

    let mut acked = 0;
    for _ in 0..4 {
        assert!(rig.write(ROWS_PER_WRITE).await, "{label}: healthy store");
        acked += ROWS_PER_WRITE;
        rig.advance(STEPS_PER_WRITE).await;
    }
    assert_eq!(rig.committed_rows().await, acked, "{label}: before");

    rig.store.set_down(true);
    let down_at_ns = rig.clock.now();
    let (mut acked_in_fault, mut refused) = (0, 0);
    for _ in 0..FAULT_STEPS / STEPS_PER_WRITE {
        if rig.write(ROWS_PER_WRITE).await {
            acked_in_fault += ROWS_PER_WRITE;
        } else {
            refused += 1;
        }
        rig.advance(STEPS_PER_WRITE).await;
    }
    assert_eq!(rig.clock.now() - down_at_ns, 30_000_000_000, "{label}");
    assert_eq!(
        rig.committed_rows().await,
        acked,
        "{label}: nothing commits while the fault lasts"
    );
    let most = rig.store.most_faults_on_one_key();
    assert!(
        most > 9,
        "{label}: one flush must meet the fault more than 9 times, met it {most} times"
    );
    assert_eq!(
        rig.store.faults.fault_count(Op::Put, FaultKind::Transient),
        rig.store.faults_over_all_keys(),
        "{label}: every faulted PUT is counted under its key"
    );
    acked += acked_in_fault;

    rig.store.set_down(false);
    // 2 s is the backoff cap, so every parked retry has run by then.
    rig.advance(25).await;
    for _ in 0..4 {
        assert!(rig.write(ROWS_PER_WRITE).await, "{label}: store is back");
        acked += ROWS_PER_WRITE;
        rig.advance(STEPS_PER_WRITE).await;
    }

    let counts = rig.counts();
    assert_eq!(counts.abandoned_retry_exhausted, 0, "{label}");
    assert_eq!(
        counts.acked_rows,
        AckedRowsSnapshot::default(),
        "{label}: no acknowledged row is lost or still unwritten"
    );
    assert_eq!(
        rig.committed_rows().await,
        acked,
        "{label}: rows acknowledged against rows in committed objects"
    );
    assert_eq!(rig.budget.in_flight_bytes(), 0, "{label}");
    rig.shutdown().await;
    (acked_in_fault, refused)
}

/// The byte limit holds 20 writes. The flushes in flight and the rows behind
/// them keep their charges while the fault lasts, so the 21st write and each
/// one after it is refused.
#[tokio::test]
async fn logs_ride_out_a_data_put_fault_of_thirty_seconds() {
    let charge = one_write_charge(Signal::Logs).await;
    let limit = IngestByteBudgetLimit::Bounded(20 * charge);
    let (acked_rows, refused_writes) = ride_out(Signal::Logs, DATA_PUT, limit).await;
    assert_eq!((acked_rows, refused_writes), (20 * ROWS_PER_WRITE, 40));
}

#[tokio::test]
async fn logs_ride_out_a_commit_put_fault_of_thirty_seconds() {
    ride_out_unlimited(Signal::Logs, COMMIT_PUT).await;
}

#[tokio::test]
async fn metrics_ride_out_a_put_fault_of_thirty_seconds() {
    for put in [DATA_PUT, COMMIT_PUT] {
        ride_out_unlimited(Signal::Metrics, put).await;
    }
}

#[tokio::test]
async fn spans_ride_out_a_put_fault_of_thirty_seconds() {
    for put in [DATA_PUT, COMMIT_PUT] {
        ride_out_unlimited(Signal::Spans, put).await;
    }
}

/// [`ride_out`] with no byte limit, so all 60 writes of the fault are
/// acknowledged.
async fn ride_out_unlimited(signal: Signal, key_contains: &str) {
    let limit = IngestByteBudgetLimit::Unlimited;
    let (acked_rows, refused_writes) = ride_out(signal, key_contains, limit).await;
    assert_eq!((acked_rows, refused_writes), (60 * ROWS_PER_WRITE, 0));
}

/// The bytes one write of [`ROWS_PER_WRITE`] rows charges while its flush
/// retries.
async fn one_write_charge(signal: Signal) -> u64 {
    let store = Outage::new(DATA_PUT, transient());
    store.set_down(true);
    let limit = IngestByteBudgetLimit::Unlimited;
    let mut rig = Rig::new(signal, flush_per_write(), limit, store);
    assert!(rig.write(ROWS_PER_WRITE).await);
    rig.budget.in_flight_bytes()
}

/// `rows` lost under `retry_exhausted`, none under another cause, none left.
fn only_retry_exhausted(rows: u64) -> AckedRowsSnapshot {
    let mut expected = AckedRowsSnapshot::default();
    for (cause, lost) in AckedLossCause::ALL.iter().zip(&mut expected.lost_by_cause) {
        if *cause == AckedLossCause::RetryExhausted {
            *lost = rows;
        }
    }
    expected
}

const EVERY_FLUSH_PUT: [(Signal, &str); 6] = [
    (Signal::Logs, DATA_PUT),
    (Signal::Logs, COMMIT_PUT),
    (Signal::Metrics, DATA_PUT),
    (Signal::Metrics, COMMIT_PUT),
    (Signal::Spans, DATA_PUT),
    (Signal::Spans, COMMIT_PUT),
];

/// The flush is still retrying one step before its deadline and abandoned once
/// the backoff that spans the deadline (2 s at most) has ended.
#[tokio::test]
async fn a_fault_longer_than_the_flush_deadline_still_abandons() {
    const LIFETIME_STEPS: usize = 100;
    const ROWS: u64 = 7;
    for (signal, put) in EVERY_FLUSH_PUT {
        let label = format!("{signal:?} {put}");
        let store = Outage::new(put, transient());
        store.set_down(true);
        let config = IngestConfig {
            max_flush_lifetime: Duration::from_nanos(LIFETIME_STEPS as u64 * STEP_NS as u64),
            ..flush_per_write()
        };
        let mut rig = Rig::new(signal, config, IngestByteBudgetLimit::Unlimited, store);
        assert!(rig.write(ROWS).await, "{label}");

        rig.advance(LIFETIME_STEPS - 1).await;
        let counts = rig.counts();
        assert_eq!(counts.abandoned_retry_exhausted, 0, "{label}: in time");
        assert_eq!(counts.acked_rows.unwritten, ROWS, "{label}: in time");

        rig.advance(22).await;
        let counts = rig.counts();
        assert_eq!(counts.abandoned_retry_exhausted, 1, "{label}");
        assert_eq!(counts.acked_rows, only_retry_exhausted(ROWS), "{label}");
        let faults = rig.store.faults.fault_count(Op::Put, FaultKind::Transient);
        assert!(
            faults > 5,
            "{label}: more than five attempts, saw {faults} faults"
        );
        assert_eq!(rig.store.most_faults_on_one_key(), faults, "{label}");
        assert_eq!(rig.committed_rows().await, 0, "{label}");
        assert_eq!(rig.budget.in_flight_bytes(), 0, "{label}");
        rig.shutdown().await;
    }
}

/// A strict write whose ack deadline passes during the fault is answered
/// `AckTimeout`, and its flush still commits once the store is back.
#[tokio::test]
async fn a_strict_write_times_out_while_its_flush_keeps_retrying() {
    let store = Outage::new(DATA_PUT, transient());
    store.set_down(true);
    let limit = IngestByteBudgetLimit::Unlimited;
    let rig = Rig::new(Signal::Logs, flush_per_write(), limit, store);
    let Router::Logs(router) = &rig.router else {
        panic!("a log rig holds a log router");
    };
    let ack_deadline = Duration::from_millis(50);
    let answer = router
        .write(
            tenant("acme"),
            vec![log_record(1_000)],
            WriteMode::Strict,
            ack_deadline,
        )
        .await;
    assert!(
        matches!(answer, Err(LogWriteError::AckTimeout)),
        "{answer:?}"
    );
    rig.advance(FAULT_STEPS).await;
    let faults = rig.store.most_faults_on_one_key();
    assert!(
        faults > 9,
        "the flush must keep retrying, tried {faults} times"
    );
    assert_eq!(rig.committed_rows().await, 0);
    assert_eq!(rig.counts().abandoned_retry_exhausted, 0);

    rig.store.set_down(false);
    rig.advance(25).await;
    assert_eq!(rig.committed_rows().await, 1);
    assert_eq!(rig.counts().abandoned_retry_exhausted, 0);
    rig.shutdown().await;
}

/// The clock never moves, so no backoff could have ended: the first answer
/// abandons the flush.
#[tokio::test]
async fn a_non_retryable_error_still_abandons_at_once() {
    const ROWS: u64 = 7;
    for (signal, put) in EVERY_FLUSH_PUT {
        let label = format!("{signal:?} {put}");
        let store = Outage::new(put, ScriptedFault::Permanent("access denied".into()));
        store.set_down(true);
        let limit = IngestByteBudgetLimit::Unlimited;
        let mut rig = Rig::new(signal, flush_per_write(), limit, store);
        assert!(rig.write(ROWS).await, "{label}");

        let counts = rig.counts();
        assert_eq!(counts.abandoned_retry_exhausted, 1, "{label}");
        assert_eq!(counts.put_retries, 0, "{label}");
        assert_eq!(counts.acked_rows, only_retry_exhausted(ROWS), "{label}");
        assert_eq!(
            rig.store.faults.fault_count(Op::Put, FaultKind::Permanent),
            1,
            "{label}"
        );
        assert_eq!(rig.committed_rows().await, 0, "{label}");
        rig.shutdown().await;
    }
}
