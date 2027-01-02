//! The age of a router's oldest unwritten row (ADR-5567 task 7a) on the
//! metrics, log and span routers.
//!
//! Everything runs on a paused tokio clock that is also the routers' injected
//! clock, on one thread, so every age asserted here is exact. The actors' flush
//! tick is at each multiple of 20 ms; no write and no reading is on one.
#![allow(clippy::expect_used)]

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{
    FlushPut, Hold, HoldRule, PutClass, SplitBrainOnFirstCommit, TokioClock, WindowFaultStore,
    make_point, tenant,
};
use ravel_ingest::{
    AckedLossCause, Clock, IngestConfig, IngestRouter, LogIngestRouter, PendingAckBudget,
    SpanIngestRouter, WriteMode,
};
use ravel_logseg::stream_attrs_bytes;
use ravel_object_store::ObjectStoreBackend;
use ravel_object_store::memory::MemoryStore;
use ravel_otlp::NormalizedPoint;
use ravel_otlp::logs_normalize::NormalizedLogRecord;
use ravel_otlp::traces_normalize::NormalizedSpan;
use ravel_rspan::StatusCode;
use ravel_types::logstream::{AttrValue, log_stream_id};
use ravel_types::{Signal, TenantId};

const BASE_NS: i64 = 1_700_000_000_000_000_000;

/// The data and the commit PUT of a flush that nothing holds.
const FLUSH_MS: u64 = 60 + 50;

fn ms(millis: u64) -> Duration {
    Duration::from_millis(millis)
}

/// One shard, no size trigger, and no age trigger inside a test's run.
fn config() -> IngestConfig {
    IngestConfig {
        shard_count: 1,
        target_bytes: 8 * 1024 * 1024,
        max_flush_delay: Duration::from_secs(600),
        max_flush_delay_idle: Duration::from_secs(600),
        min_flush_bytes: 1,
        flush_tick: ms(20),
        max_flush_lifetime: Duration::from_secs(30),
        put_retry_base_delay: Duration::ZERO,
        put_retry_max_delay: Duration::ZERO,
        ..IngestConfig::default()
    }
}

/// [`config`] with every buffer due for a flush 50 ms after its first row.
fn aged_config() -> IngestConfig {
    IngestConfig {
        max_flush_delay: ms(50),
        ..config()
    }
}

/// A store that holds the data PUT of flush 0 for `held`.
fn holds_first_flush(clock: &Arc<TokioClock>, held: Duration) -> Arc<dyn ObjectStoreBackend> {
    Arc::new(WindowFaultStore::new(
        MemoryStore::new(),
        Arc::clone(clock) as Arc<dyn Clock>,
        i64::MIN..i64::MAX,
        vec![HoldRule {
            selects: |put: &FlushPut| put.class == PutClass::Data && put.flush == 0,
            hold: Hold::ThenStore(held),
        }],
    ))
}

fn points(tenant: &TenantId) -> Vec<NormalizedPoint> {
    vec![make_point(tenant, "cpu_usage", &[("host", "a")], 1, 1.0)]
}

fn records(_tenant: &TenantId) -> Vec<NormalizedLogRecord> {
    let res = vec![(
        "service.name".to_string(),
        AttrValue::Str("api".to_string()),
    )];
    vec![NormalizedLogRecord {
        stream_id: log_stream_id(&res, "scope", "", &[]),
        stream_attrs: stream_attrs_bytes(&res, "scope", "", &[]).into(),
        ts_ns: 1_000,
        observed_ts_ns: 1_000,
        severity_num: 9,
        severity_text: "INFO".to_string(),
        body: "line".to_string(),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs: Vec::new(),
    }]
}

fn spans(_tenant: &TenantId) -> Vec<NormalizedSpan> {
    vec![NormalizedSpan {
        trace_id: [1; 16],
        span_id: [2; 8],
        parent_span_id: None,
        name: "handle".to_string(),
        start_ts_ns: 1_000,
        end_ts_ns: 1_100,
        status_code: StatusCode::Unset,
        status_message: None,
        attrs: Vec::new(),
    }]
}

fn metrics_router(
    config: IngestConfig,
    store: Arc<dyn ObjectStoreBackend>,
    clock: Arc<TokioClock>,
) -> IngestRouter {
    let acks = Arc::new(PendingAckBudget::new(0));
    IngestRouter::new(config, store, Signal::Metrics, clock, acks)
}

fn log_router(
    config: IngestConfig,
    store: Arc<dyn ObjectStoreBackend>,
    clock: Arc<TokioClock>,
) -> LogIngestRouter {
    LogIngestRouter::new(config, store, clock, Arc::new(PendingAckBudget::new(0)))
}

fn span_router(
    config: IngestConfig,
    store: Arc<dyn ObjectStoreBackend>,
    clock: Arc<TokioClock>,
) -> SpanIngestRouter {
    SpanIngestRouter::new(config, store, clock, Arc::new(PendingAckBudget::new(0)))
}

macro_rules! age_tests {
    ($router:ident, $new:ident, $rows:ident, $signal:expr) => {
        struct Rig {
            clock: Arc<TokioClock>,
            router: Arc<$router>,
        }

        impl Rig {
            fn new(config: IngestConfig, held: Duration) -> Self {
                let clock = TokioClock::new(BASE_NS);
                let store = holds_first_flush(&clock, held);
                Rig::on(config, store, clock)
            }

            fn on(
                config: IngestConfig,
                store: Arc<dyn ObjectStoreBackend>,
                clock: Arc<TokioClock>,
            ) -> Self {
                let router = Arc::new($new(config, store, Arc::clone(&clock)));
                Rig { clock, router }
            }

            /// Waits for `at_ms` on the clock, which starts at 0.
            async fn until(&self, at_ms: u64) {
                let at = self.clock.at(ms(at_ms));
                let left = u64::try_from(at - self.clock.now_ns()).expect("still ahead");
                self.clock.sleep(Duration::from_nanos(left)).await;
            }

            async fn write(&self, tenant: &TenantId, mode: WriteMode) -> bool {
                let wait = Duration::from_secs(60);
                let rows = $rows(tenant);
                let written = self.router.write(tenant.clone(), rows, mode, wait).await;
                written.is_ok()
            }

            /// Opens a flush of one strict row at once, and does not wait for
            /// its answer.
            fn open_flush(&self, tenant: &TenantId) {
                let (router, tenant) = (Arc::clone(&self.router), tenant.clone());
                tokio::spawn(async move {
                    let (rows, mode) = ($rows(&tenant), WriteMode::StrictArrival);
                    let _ = router
                        .write(tenant, rows, mode, Duration::from_secs(60))
                        .await;
                });
            }

            fn age_ms(&self) -> u64 {
                let age_ns = self.router.unwritten_oldest_age_ns();
                assert_eq!(age_ns % 1_000_000, 0);
                age_ns / 1_000_000
            }

            fn unwritten(&self) -> u64 {
                self.router.metrics().snapshot().acked_rows.unwritten
            }
        }

        /// The flush is the older of the two, and it ends first.
        #[tokio::test(start_paused = true)]
        async fn a_held_flush_outranks_a_newer_buffer() {
            let rig = Rig::new(config(), ms(1_000));
            let acme = tenant("acme");
            assert_eq!(rig.age_ms(), 0, "no row yet");
            rig.until(5).await;
            rig.open_flush(&acme);
            rig.until(305).await;
            assert!(rig.write(&acme, WriteMode::Buffered).await);
            for now in [611, 617, 1_011] {
                rig.until(now).await;
                assert_eq!(rig.age_ms(), now - 5);
            }
            // The flush ends at 1,115 ms; the next tick is at 1,120 ms.
            assert_eq!(5 + 1_000 + FLUSH_MS, 1_115);
            rig.until(1_131).await;
            assert_eq!(rig.age_ms(), 1_131 - 305);
            rig.router.flush_all().await;
            assert_eq!(rig.age_ms(), 0, "and no tick since the drain ended");
        }

        #[tokio::test(start_paused = true)]
        async fn an_abandoned_flush_leaves_no_age() {
            let lifetime = ms(2_000);
            let config = IngestConfig {
                max_flush_lifetime: lifetime,
                ..aged_config()
            };
            let rig = Rig::new(config, Duration::from_secs(60));
            rig.until(5).await;
            assert!(rig.write(&tenant("acme"), WriteMode::Buffered).await);
            // The tick at 60 ms opens the flush, and it gives up 2 s later.
            rig.until(2_051).await;
            assert_eq!((rig.age_ms(), rig.unwritten()), (2_046, 1));
            rig.until(2_091).await;
            assert_eq!((rig.age_ms(), rig.unwritten()), (0, 0));
            let acked = rig.router.metrics().snapshot().acked_rows;
            assert_eq!(acked.lost(AckedLossCause::RetryExhausted), 1);
        }

        /// The second buffer is refused a flush at every tick from 360 ms until
        /// the first flush has ended.
        #[tokio::test(start_paused = true)]
        async fn a_buffer_whose_trigger_was_refused_keeps_its_arrival() {
            let config = IngestConfig {
                max_inflight_flushes: 1,
                max_queued_flushes: 1,
                ..aged_config()
            };
            let rig = Rig::new(config, ms(1_000));
            let acme = tenant("acme");
            rig.until(5).await;
            rig.open_flush(&acme);
            rig.until(305).await;
            assert!(rig.write(&acme, WriteMode::Buffered).await);
            rig.until(1_111).await;
            let deferred = rig.router.metrics().flush_trigger_deferred_total();
            assert_eq!(deferred, 38, "the ticks from 360 to 1,100 ms");
            assert_eq!(rig.age_ms(), 1_111 - 5);
            // The tick at 1,120 ms opens its flush, which ends at 1,230 ms.
            for now in [1_131, 1_221] {
                rig.until(now).await;
                assert_eq!(rig.age_ms(), now - 305);
            }
            rig.until(1_251).await;
            assert_eq!(rig.age_ms(), 0);
        }

        /// Eight tenants, the first of them the oldest, whatever order the
        /// shard's map has them in.
        #[tokio::test(start_paused = true)]
        async fn the_oldest_buffer_wins_whichever_tenant_has_it() {
            let rig = Rig::new(config(), Duration::ZERO);
            let tenants: Vec<TenantId> = (0..8).map(|i| tenant(&format!("tenant-{i}"))).collect();
            for (i, tenant) in (0u64..).zip(&tenants) {
                rig.until(5 + 10 * i).await;
                assert!(rig.write(tenant, WriteMode::Buffered).await);
                assert_eq!(rig.age_ms(), 10 * i, "before a tick too");
            }
            rig.until(611).await;
            assert_eq!(rig.age_ms(), 606);
            // Another flush of a newer tenant changes nothing.
            rig.open_flush(&tenants[3]);
            rig.until(911).await;
            assert_eq!(rig.age_ms(), 906);
        }

        /// No tick runs inside a drain, so each flush it reaps publishes.
        #[tokio::test(start_paused = true)]
        async fn a_drain_publishes_as_each_flush_ends() {
            let rig = Rig::new(config(), ms(1_000));
            rig.until(5).await;
            rig.open_flush(&tenant("held"));
            rig.until(105).await;
            assert!(rig.write(&tenant("acme"), WriteMode::Buffered).await);
            let router = Arc::clone(&rig.router);
            let drain = tokio::spawn(async move { router.flush_all().await });
            // `acme`'s flush ends at 215 ms and the held one at 1,115 ms.
            rig.until(1_111).await;
            assert_eq!((rig.age_ms(), rig.unwritten()), (1_106, 0));
            drain.await.expect("drain");
            assert_eq!(rig.age_ms(), 0);
        }

        /// The rows of a flush that panics are in neither the gauge nor the age
        /// when a strict write brought them; what other buffers held is in both.
        #[tokio::test(start_paused = true)]
        async fn a_dead_shard_leaves_what_the_unwritten_gauge_keeps() {
            for (buffered, strict_only) in [(false, true), (true, true), (true, false)] {
                let clock = TokioClock::new(BASE_NS);
                let store = Arc::new(SplitBrainOnFirstCommit::new("/c/", $signal));
                let config = if strict_only { config() } else { aged_config() };
                let rig = Rig::on(config, store, clock);
                // With `strict_only` the flush that dies holds one strict row;
                // without it, the age trigger opens the buffered row's own.
                rig.until(5).await;
                if buffered {
                    assert!(rig.write(&tenant("buffered"), WriteMode::Buffered).await);
                }
                rig.until(45).await;
                if strict_only {
                    assert!(!rig.write(&tenant("strict"), WriteMode::StrictArrival).await);
                }
                for now in [611, 5_011] {
                    rig.until(now).await;
                    let left = if buffered { (now - 5, 1) } else { (0, 0) };
                    let case = (buffered, strict_only, now);
                    assert_eq!((rig.age_ms(), rig.unwritten()), left, "{case:?}");
                }
                // A metrics shard is started again and the others are not. The
                // new actor's rows come and go beside what the dead one left.
                rig.write(&tenant("again"), WriteMode::StrictArrival).await;
                let more = rig.write(&tenant("again"), WriteMode::StrictArrival).await;
                assert_eq!(more, $signal == Signal::Metrics);
                rig.until(9_011).await;
                let left = if buffered { (9_006, 1) } else { (0, 0) };
                assert_eq!((rig.age_ms(), rig.unwritten()), left);
                let open = u64::from($signal != Signal::Metrics);
                let snapshot = rig.router.metrics().snapshot();
                assert_eq!(snapshot.flushes_queued_total, open);
            }
        }

        #[tokio::test(start_paused = true)]
        async fn flush_permits_are_the_configured_ones() {
            let config = IngestConfig {
                max_inflight_flushes: 3,
                ..config()
            };
            let rig = Rig::new(config, Duration::ZERO);
            assert_eq!(rig.router.flush_permits(), 3);
        }
    };
}

mod metrics {
    use super::*;
    age_tests!(IngestRouter, metrics_router, points, Signal::Metrics);
}

mod logs {
    use super::*;
    age_tests!(LogIngestRouter, log_router, records, Signal::Logs);
}

mod spans {
    use super::*;
    age_tests!(SpanIngestRouter, span_router, spans, Signal::Spans);
}
