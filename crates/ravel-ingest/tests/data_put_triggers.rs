//! Data-object PUTs and their bytes by flush trigger (ADR-5559 decision 3),
//! on the metrics, log, and span shard actors over a `MemoryStore`: the count
//! moves when the store accepts the object and not when the flush opens,
//! under the trigger that opened the flush, by the size of the stored object.
//!
//! All three actors raise size, age, age-floor, arrival, and manual flushes.
//! Only the metrics actor raises the adaptive one: the log and span actors
//! read no `adaptive_flush_delay`, so no input makes them return it.
//!
//! The clock is injected, so a trigger fires only where a test advances it.
#![allow(clippy::expect_used)]

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{TestClock, make_point, tenant};
use ravel_ingest::{
    DataPutTotals, DataPutsSnapshot, IngestByteBudget, IngestByteBudgetLimit, IngestConfig,
    IngestRouter, LogIngestRouter, PendingAckBudget, SpanIngestRouter, WriteMode,
};
use ravel_logseg::stream_attrs_bytes;
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, list_all};
use ravel_otlp::NormalizedPoint;
use ravel_otlp::logs_normalize::NormalizedLogRecord;
use ravel_otlp::traces_normalize::NormalizedSpan;
use ravel_rspan::StatusCode;
use ravel_types::logstream::{AttrValue, log_stream_id};
use ravel_types::{Signal, TenantId};

const BASE_NS: i64 = 1_700_000_000_000_000_000;
const MS: i64 = 1_000_000;
/// Past `max_flush_delay` (50 ms).
const PAST_DELAY_NS: i64 = 100 * MS;
/// Rows whose object estimate passes `config()`'s `target_bytes` on every
/// signal; the few-row writes stay far below it.
const SIZE_ROWS: usize = 400;

fn config() -> IngestConfig {
    IngestConfig {
        shard_count: 1,
        target_bytes: 4096,
        max_flush_delay: Duration::from_millis(50),
        flush_tick: Duration::from_millis(10),
        max_inflight_flushes: 4,
        put_retry_max_attempts: 2,
        put_retry_base_delay: Duration::ZERO,
        put_retry_max_delay: Duration::ZERO,
        ..IngestConfig::default()
    }
}

type Faults = Arc<FaultStore<MemoryStore>>;

fn fault_store(plan: FaultPlan) -> (Faults, Arc<dyn ObjectStoreBackend>) {
    let faults = Arc::new(FaultStore::new(MemoryStore::new(), plan));
    (faults.clone(), faults)
}

/// Polls `probe` cooperatively. The real-time bound only turns a state that is
/// never reached into a failure instead of a hang.
async fn until(what: &str, mut probe: impl FnMut() -> bool) {
    let reached = tokio::time::timeout(Duration::from_secs(30), async {
        while !probe() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(reached.is_ok(), "not reached within 30s: {what}");
}

/// The data objects `tenant` has in the store, counted and sized by a listing.
async fn stored(store: &dyn ObjectStoreBackend, tenant: &TenantId) -> DataPutTotals {
    let prefix = format!("t/{}/", tenant.hash().to_hex());
    let sizes: Vec<u64> = list_all(store, &prefix)
        .await
        .expect("list")
        .iter()
        .filter(|object| object.key.contains("/l0/"))
        .map(|object| object.size)
        .collect();
    DataPutTotals {
        puts: sizes.len() as u64,
        bytes: sizes.iter().sum(),
    }
}

/// The five triggers every actor raises, each on a tenant of its own so the
/// listing attributes the stored objects, then the abandoned, failed and
/// retried flushes.
macro_rules! data_put_tests {
    ($router:ident, $new:ident, $items:ident, $buffered:ident) => {
        fn spawn(
            router: &Arc<$router>,
            tenant: &TenantId,
            rows: usize,
            mode: WriteMode,
        ) -> tokio::task::JoinHandle<bool> {
            let router = Arc::clone(router);
            let tenant = tenant.clone();
            tokio::spawn(async move {
                let items = $items(&tenant, rows);
                router
                    .write(tenant, items, mode, Duration::from_secs(60))
                    .await
                    .is_ok()
            })
        }

        #[tokio::test]
        async fn puts_and_bytes_count_under_the_trigger_when_the_put_answers() {
            let (faults, store) = fault_store(FaultPlan::empty());
            let clock = TestClock::new(BASE_NS);
            let config = IngestConfig {
                idle_flush_byte_floor: 2048,
                ..config()
            };
            let hold_ns = config.max_flush_lifetime.as_nanos() as i64;
            let router = Arc::new($new(config, Arc::clone(&store), clock.clone()));
            let puts = || router.metrics().snapshot().data_puts;
            let buffered = || router.metrics().snapshot().$buffered;
            let [size, arrival, age, floor, manual] =
                ["size", "arrival", "age", "floor", "manual"].map(tenant);
            let mut expected = DataPutsSnapshot::default();

            assert!(
                spawn(&router, &size, SIZE_ROWS, WriteMode::Buffered)
                    .await
                    .expect("write task")
            );
            until("the size flush puts", || puts().by_size.puts == 1).await;
            expected.by_size = stored(store.as_ref(), &size).await;
            assert_eq!(puts(), expected);

            // Held between its open and its PUT's answer, the flush is in
            // `flushes_by_arrival` and in no data-PUT counter.
            let gate = faults.hold(Op::Put, Some("/l0/".to_string()), Occurrence::Nth(1));
            let write = spawn(&router, &arrival, 1, WriteMode::StrictArrival);
            gate.wait_until_held(1).await;
            assert_eq!(router.metrics().snapshot().flushes_by_arrival, 1);
            assert_eq!(puts(), expected, "the store has not answered");
            for id in gate.held() {
                gate.release(id);
            }
            assert!(write.await.expect("write task"));
            assert!(
                spawn(&router, &arrival, 2, WriteMode::StrictArrival)
                    .await
                    .expect("write task")
            );
            expected.by_arrival = stored(store.as_ref(), &arrival).await;
            assert_eq!(expected.by_arrival.puts, 2);
            assert_eq!(puts(), expected);

            let before = buffered();
            let write = spawn(&router, &age, 3, WriteMode::Strict);
            until("the strict write buffers", || buffered() == before + 3).await;
            clock.advance_ns(PAST_DELAY_NS);
            assert!(write.await.expect("write task"));
            expected.by_age = stored(store.as_ref(), &age).await;
            assert_eq!(expected.by_age.puts, 1);
            assert_eq!(puts(), expected);

            assert!(
                spawn(&router, &floor, 4, WriteMode::Buffered)
                    .await
                    .expect("write task")
            );
            until("the floor write buffers", || buffered() == before + 7).await;
            clock.advance_ns(hold_ns);
            until("the floor flush puts", || puts().by_age_floor.puts == 1).await;
            expected.by_age_floor = stored(store.as_ref(), &floor).await;
            assert_eq!(puts(), expected);

            for rows in [5, 6, 7] {
                assert!(
                    spawn(&router, &manual, rows, WriteMode::Buffered)
                        .await
                        .expect("write task")
                );
                router.flush_all().await;
            }
            expected.manual = stored(store.as_ref(), &manual).await;
            assert_eq!(expected.manual.puts, 3);
            assert_eq!(puts(), expected);

            // Every stored object is accounted for, and the byte figures all
            // differ, so no two triggers could be swapped unseen.
            let mut bytes = [
                expected.by_size.bytes,
                expected.by_arrival.bytes,
                expected.by_age.bytes,
                expected.by_age_floor.bytes,
                expected.manual.bytes,
            ];
            bytes.sort_unstable();
            assert!(
                bytes[0] > 0 && bytes.windows(2).all(|w| w[0] < w[1]),
                "{bytes:?}"
            );
            let snapshot = router.metrics().snapshot();
            assert_eq!(
                (
                    snapshot.flushes_by_size,
                    snapshot.flushes_by_arrival,
                    snapshot.flushes_by_age,
                    snapshot.flushes_by_age_floor,
                    snapshot.flushes_manual,
                ),
                (1, 2, 1, 1, 3)
            );
        }

        /// One permit: the first flush's data PUT is held past its deadline,
        /// so it is abandoned at the PUT, and the second is granted the permit
        /// past its hour's bound, so it is abandoned before any PUT.
        #[tokio::test]
        async fn a_flush_abandoned_before_its_put_is_not_counted() {
            let (faults, store) = fault_store(FaultPlan::empty());
            let clock = TestClock::new(BASE_NS);
            let config = IngestConfig {
                max_inflight_flushes: 1,
                ..config()
            };
            let lifetime_ns = config.max_flush_lifetime.as_nanos() as i64;
            let router = Arc::new($new(config, Arc::clone(&store), clock.clone()));
            let gate = faults.hold(Op::Put, Some("/l0/".to_string()), Occurrence::Always);

            let first = spawn(&router, &tenant("first"), 1, WriteMode::StrictArrival);
            gate.wait_until_held(1).await;
            let second = spawn(&router, &tenant("second"), 1, WriteMode::StrictArrival);
            until("both flushes open", || {
                router.metrics().snapshot().in_flight_flushes_total == 2
            })
            .await;
            // An hour past the end of the longest the pinned hour can run.
            clock.advance_ns(lifetime_ns + 2 * 3600 * 1000 * MS);
            assert!(!first.await.expect("write task"), "abandoned at its PUT");
            assert!(
                !second.await.expect("write task"),
                "abandoned before its PUT"
            );

            let snapshot = router.metrics().snapshot();
            assert_eq!(snapshot.flushes_by_arrival, 2);
            assert_eq!(snapshot.abandoned_retry_exhausted, 1);
            assert_eq!(snapshot.abandoned_hour_bound, 1);
            assert_eq!(snapshot.data_puts, DataPutsSnapshot::default());
        }

        #[tokio::test]
        async fn a_flush_whose_put_fails_is_not_counted() {
            let (faults, store) = fault_store(
                FaultPlan::empty().with_rule(
                    Rule::new(Op::Put, ScriptedFault::Transient("down".into()))
                        .with_key_contains("/l0/"),
                ),
            );
            let router = Arc::new($new(config(), store.clone(), TestClock::new(BASE_NS)));
            let write = spawn(&router, &tenant("acme"), 1, WriteMode::StrictArrival);
            assert!(!write.await.expect("write task"));

            assert_eq!(
                faults.fault_count(Op::Put, FaultKind::Transient),
                3,
                "the first attempt and both retries were refused"
            );
            let snapshot = router.metrics().snapshot();
            assert_eq!(snapshot.flushes_by_arrival, 1);
            assert_eq!(snapshot.abandoned_retry_exhausted, 1);
            assert_eq!(snapshot.data_puts, DataPutsSnapshot::default());
            assert_eq!(stored(store.as_ref(), &tenant("acme")).await.puts, 0);
        }

        /// A refused attempt, and one the store applied but whose answer was
        /// lost so the retry finds the object there: one object each, counted
        /// once each.
        #[tokio::test]
        async fn a_retried_put_is_counted_once() {
            for (fault, kind) in [
                (
                    ScriptedFault::Transient("blip".into()),
                    FaultKind::Transient,
                ),
                (
                    ScriptedFault::DuplicateDelivery,
                    FaultKind::DuplicateDelivery,
                ),
            ] {
                let (faults, store) = fault_store(
                    FaultPlan::empty().with_rule(
                        Rule::new(Op::Put, fault)
                            .with_key_contains("/l0/")
                            .with_occurrence(Occurrence::Nth(1)),
                    ),
                );
                let router = Arc::new($new(config(), store.clone(), TestClock::new(BASE_NS)));
                let write = spawn(&router, &tenant("acme"), 1, WriteMode::StrictArrival);
                assert!(write.await.expect("write task"));

                assert_eq!(faults.fault_count(Op::Put, kind), 1, "{kind:?}");
                let snapshot = router.metrics().snapshot();
                assert_eq!(snapshot.put_retries, 1, "{kind:?}");
                let by_arrival = stored(store.as_ref(), &tenant("acme")).await;
                assert_eq!(by_arrival.puts, 1, "{kind:?}");
                let expected = DataPutsSnapshot {
                    by_arrival,
                    ..Default::default()
                };
                assert_eq!(snapshot.data_puts, expected, "{kind:?}");
            }
        }

        /// The data object landed, so its PUT counts although the flush is
        /// then abandoned at the commit record.
        #[tokio::test]
        async fn a_put_whose_commit_record_then_fails_is_counted() {
            let (faults, store) = fault_store(
                FaultPlan::empty().with_rule(
                    Rule::new(Op::Put, ScriptedFault::Transient("down".into()))
                        .with_key_contains("/c/"),
                ),
            );
            let router = Arc::new($new(config(), store.clone(), TestClock::new(BASE_NS)));
            let write = spawn(&router, &tenant("acme"), 1, WriteMode::StrictArrival);
            assert!(!write.await.expect("write task"));

            assert_eq!(faults.fault_count(Op::Put, FaultKind::Transient), 3);
            let snapshot = router.metrics().snapshot();
            assert_eq!(snapshot.abandoned_retry_exhausted, 1);
            let by_arrival = stored(store.as_ref(), &tenant("acme")).await;
            assert_eq!(by_arrival.puts, 1);
            let expected = DataPutsSnapshot {
                by_arrival,
                ..Default::default()
            };
            assert_eq!(snapshot.data_puts, expected);
        }
    };
}

mod metrics {
    use super::*;
    data_put_tests!(
        IngestRouter,
        new_metrics_router,
        points,
        buffered_points_total
    );

    /// The sixth trigger. Two buffered points 900 ms apart give the tenant an
    /// arrival gap above the 500 ms fixed delay while their buffer waits on
    /// the idle delay; the strict point then puts that buffer on the adaptive
    /// threshold, which the gap has passed.
    #[tokio::test]
    async fn an_adaptive_age_flush_counts_under_its_own_trigger() {
        let (_faults, store) = fault_store(FaultPlan::empty());
        let clock = TestClock::new(BASE_NS);
        let config = IngestConfig {
            adaptive_flush_delay: true,
            max_flush_delay: Duration::from_millis(500),
            max_flush_delay_idle: Duration::from_secs(1000),
            ..config()
        };
        let router = Arc::new(new_metrics_router(
            config,
            Arc::clone(&store),
            clock.clone(),
        ));
        let buffered = || router.metrics().snapshot().buffered_points_total;

        // One flush first: with no observed PUT round trip the threshold
        // stays at the fixed delay.
        let warm = tenant("warm");
        assert!(
            spawn(&router, &warm, 1, WriteMode::StrictArrival)
                .await
                .expect("write task")
        );

        let trickle = tenant("trickle");
        for (rows_after, advance_ns) in [(2, 900 * MS), (3, 0)] {
            spawn(&router, &trickle, 1, WriteMode::Buffered)
                .await
                .expect("write task");
            until("the point buffers", || buffered() == rows_after).await;
            clock.advance_ns(advance_ns);
        }
        let write = spawn(&router, &trickle, 1, WriteMode::Strict);
        until("the strict point buffers", || buffered() == 4).await;
        clock.advance_ns(30 * MS);
        assert!(write.await.expect("write task"));

        let snapshot = router.metrics().snapshot();
        assert_eq!(snapshot.flushes_by_age_adaptive, 1);
        let expected = DataPutsSnapshot {
            by_arrival: stored(store.as_ref(), &warm).await,
            by_age_adaptive: stored(store.as_ref(), &trickle).await,
            ..Default::default()
        };
        assert_eq!(expected.by_age_adaptive.puts, 1);
        assert_eq!(snapshot.data_puts, expected);
    }
}

mod logs {
    use super::*;
    data_put_tests!(
        LogIngestRouter,
        new_log_router,
        records,
        buffered_records_total
    );
}

mod spans {
    use super::*;
    data_put_tests!(
        SpanIngestRouter,
        new_span_router,
        spans,
        buffered_spans_total
    );
}

fn unlimited() -> Arc<IngestByteBudget> {
    IngestByteBudget::shared(IngestByteBudgetLimit::Unlimited)
}

fn new_metrics_router(
    config: IngestConfig,
    store: Arc<dyn ObjectStoreBackend>,
    clock: Arc<TestClock>,
) -> IngestRouter {
    let acks = Arc::new(PendingAckBudget::new(0));
    IngestRouter::new(config, store, Signal::Metrics, clock, acks).with_budget(unlimited())
}

fn new_log_router(
    config: IngestConfig,
    store: Arc<dyn ObjectStoreBackend>,
    clock: Arc<TestClock>,
) -> LogIngestRouter {
    let acks = Arc::new(PendingAckBudget::new(0));
    LogIngestRouter::new(config, store, clock, acks).with_budget(unlimited())
}

fn new_span_router(
    config: IngestConfig,
    store: Arc<dyn ObjectStoreBackend>,
    clock: Arc<TestClock>,
) -> SpanIngestRouter {
    let acks = Arc::new(PendingAckBudget::new(0));
    SpanIngestRouter::new(config, store, clock, acks).with_budget(unlimited())
}

fn points(tenant: &TenantId, rows: usize) -> Vec<NormalizedPoint> {
    (0..rows)
        .map(|i| {
            let host = format!("h{i}");
            make_point(tenant, "cpu_usage", &[("host", &host)], 1_000, i as f64)
        })
        .collect()
}

fn records(_tenant: &TenantId, rows: usize) -> Vec<NormalizedLogRecord> {
    let res = vec![(
        "service.name".to_string(),
        AttrValue::Str("api".to_string()),
    )];
    (0..rows)
        .map(|i| NormalizedLogRecord {
            stream_id: log_stream_id(&res, "scope", "", &[]),
            stream_attrs: stream_attrs_bytes(&res, "scope", "", &[]).into(),
            ts_ns: 1_000 + i as i64,
            observed_ts_ns: 1_000 + i as i64,
            severity_num: 9,
            severity_text: "INFO".to_string(),
            body: format!("line {i}"),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: Vec::new(),
        })
        .collect()
}

fn spans(_tenant: &TenantId, rows: usize) -> Vec<NormalizedSpan> {
    (0..rows)
        .map(|i| {
            let mut trace_id = [0u8; 16];
            trace_id[..8].copy_from_slice(&(i as u64 + 1).to_be_bytes());
            NormalizedSpan {
                trace_id,
                span_id: (i as u64 + 1).to_be_bytes(),
                parent_span_id: None,
                name: format!("handle-{i}"),
                start_ts_ns: 1_000 + i as i64,
                end_ts_ns: 1_100 + i as i64,
                status_code: StatusCode::Unset,
                status_message: None,
                attrs: vec![("service.name".to_string(), "checkout".to_string())],
            }
        })
        .collect()
}
