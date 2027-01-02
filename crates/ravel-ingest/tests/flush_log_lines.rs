//! The two log lines of a flush (ADR-5567 task 1b), `flush upload slow` and
//! `flush committed`, on the metrics, log, and span routers.
//!
//! Everything runs on a paused tokio clock that is also the routers' injected
//! clock, on one thread, so every time asserted here is exact.
#![allow(clippy::expect_used)]

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, Once};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use common::{
    FlushPut, Hold, HoldRule, PutClass, TokioClock, WindowFaultStore, make_point, tenant,
};
use ravel_ingest::{
    Clock, IngestByteBudget, IngestByteBudgetLimit, IngestConfig, IngestRouter, LogIngestRouter,
    PendingAckBudget, SpanIngestRouter, WriteMode,
};
use ravel_logseg::stream_attrs_bytes;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError, tally_request,
};
use ravel_otlp::NormalizedPoint;
use ravel_otlp::logs_normalize::NormalizedLogRecord;
use ravel_otlp::traces_normalize::NormalizedSpan;
use ravel_rspan::StatusCode;
use ravel_types::logstream::{AttrValue, log_stream_id};
use ravel_types::{Signal, TenantId};
use tracing::Level;
use tracing_subscriber::layer::{Context, SubscriberExt};

const BASE_NS: i64 = 1_700_000_000_000_000_000;
const SLOW: &str = "flush upload slow";
const COMMITTED: &str = "flush committed";
/// The target docs/guides/observability.md gives for both.
const TARGET: &str = "ravel_ingest::flush_log";

/// HTTP requests each data PUT and each commit PUT of [`TallyingStore`] tallies.
const DATA_REQUESTS: u64 = 3;
const COMMIT_REQUESTS: u64 = 1;

/// Items of every write, all of one series, stream or trace: one flush of this
/// many rows.
const ITEMS: u64 = 3;

fn ms(millis: u64) -> Duration {
    Duration::from_millis(millis)
}

/// Whole milliseconds of the injected clock since its reading `from_ns`.
fn ms_since(clock: &TokioClock, from_ns: i64) -> u64 {
    u64::try_from((clock.now_ns() - from_ns) / 1_000_000).expect("the clock moves forward")
}

/// One event's fields by name, its message under `message`.
type Fields = BTreeMap<String, String>;

#[derive(Clone, Default)]
struct Capture {
    events: Arc<Mutex<Vec<(Level, Fields)>>>,
}

impl Capture {
    /// This thread's default subscriber until the guard is dropped. The
    /// process-wide default goes in first: with thread-local subscribers alone,
    /// one that a test on another thread drops can leave a callsite disabled
    /// for this one.
    fn install() -> (Self, tracing::subscriber::DefaultGuard) {
        static GLOBAL: Once = Once::new();
        GLOBAL.call_once(|| {
            let _ = tracing::subscriber::set_global_default(tracing_subscriber::registry());
        });
        let capture = Capture::default();
        let guard =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(capture.clone()));
        (capture, guard)
    }

    fn lines(&self, level: Level, message: &str) -> Vec<Fields> {
        let events = self.events.lock().expect("events");
        events
            .iter()
            .filter(|(at, fields)| *at == level && fields["message"] == message)
            .map(|(_, fields)| fields.clone())
            .collect()
    }

    fn slow(&self) -> Vec<Fields> {
        self.lines(Level::INFO, SLOW)
    }

    fn committed(&self) -> Vec<Fields> {
        self.lines(Level::DEBUG, COMMITTED)
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Capture {
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
        if event.metadata().target() != TARGET {
            return;
        }
        let mut visitor = FieldVisitor::default();
        event.record(&mut visitor);
        let mut events = self.events.lock().expect("events");
        events.push((*event.metadata().level(), visitor.0));
    }
}

#[derive(Default)]
struct FieldVisitor(Fields);

impl tracing::field::Visit for FieldVisitor {
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.insert(field.name().to_string(), value.to_string());
    }

    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0
            .insert(field.name().to_string(), format!("{value:?}"));
    }
}

fn fields<const N: usize>(pairs: [(&str, String); N]) -> Fields {
    pairs
        .into_iter()
        .map(|(name, value)| (name.to_string(), value))
        .collect()
}

fn number(line: &Fields, field: &str) -> u64 {
    line[field].parse().expect("a number")
}

/// A [`WindowFaultStore`] whose flush PUTs tally requests from the future the
/// flush awaits, as an HTTP adapter's do.
struct TallyingStore(WindowFaultStore);

#[async_trait]
impl ObjectStoreBackend for TallyingStore {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        let requests = match key {
            _ if key.contains("/l0/") => DATA_REQUESTS,
            _ if key.contains("/c/") => COMMIT_REQUESTS,
            _ => 0,
        };
        for _ in 0..requests {
            tally_request();
        }
        self.0.put(key, data, opts).await
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        self.0.get(key, range).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.0.head(key).await
    }

    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        self.0.list(prefix, page).await
    }

    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        self.0.list_delimited(prefix).await
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.0.delete(key).await
    }

    fn capabilities(&self) -> Capabilities {
        self.0.capabilities()
    }
}

/// A store on `clock` whose flush PUTs `rules` select are held, whenever they
/// arrive.
fn store(clock: &Arc<TokioClock>, rules: Vec<HoldRule>) -> Arc<TallyingStore> {
    Arc::new(TallyingStore(WindowFaultStore::new(
        MemoryStore::new(),
        Arc::clone(clock) as Arc<dyn Clock>,
        i64::MIN..i64::MAX,
        rules,
    )))
}

/// The hold that makes a data PUT return `open` after it was called.
fn data_open(open: Duration) -> Hold {
    Hold::ThenStore(open - WindowFaultStore::DATA_PUT)
}

/// Every write flushes on its first record, whatever its mode.
fn config() -> IngestConfig {
    IngestConfig {
        shard_count: 1,
        target_bytes: 1,
        max_flush_delay: Duration::from_secs(3600),
        flush_tick: ms(20),
        max_flush_lifetime: Duration::from_secs(30),
        put_retry_base_delay: Duration::ZERO,
        put_retry_max_delay: Duration::ZERO,
        ..IngestConfig::default()
    }
}

/// A router and the writes of one pipeline, under one name for the three.
macro_rules! pipeline {
    ($pipeline:ident, $router:ident, $new:ident, $items:ident) => {
        struct $pipeline($router);

        impl $pipeline {
            fn new(
                config: IngestConfig,
                store: &Arc<TallyingStore>,
                clock: &Arc<TokioClock>,
            ) -> Self {
                let store = Arc::clone(store) as Arc<dyn ObjectStoreBackend>;
                let unlimited = IngestByteBudget::shared(IngestByteBudgetLimit::Unlimited);
                $pipeline($new(config, store, Arc::clone(clock)).with_budget(unlimited))
            }

            /// One strict write of [`ITEMS`] items; whether it was
            /// acknowledged.
            async fn write(&self, tenant: &TenantId, salt: u8) -> bool {
                let wait = Duration::from_secs(120);
                let items = $items(tenant, salt);
                self.0
                    .write(tenant.clone(), items, WriteMode::Strict, wait)
                    .await
                    .is_ok()
            }

            /// The estimated bytes of every buffer, summed since the start.
            fn buffered_bytes(&self) -> u64 {
                self.0.metrics().snapshot().buffered_bytes_total
            }

            fn triggers_deferred(&self) -> u64 {
                let skew = self.0.metrics().shard_skew_by_shard();
                skew.iter().map(|(_, s)| s.flush_trigger_deferred).sum()
            }
        }
    };
}

pipeline!(Metrics, IngestRouter, new_metrics_router, points);
pipeline!(Logs, LogIngestRouter, new_log_router, records);
pipeline!(Spans, SpanIngestRouter, new_span_router, spans);

/// Holds the PUT `class` of flush `flush` at its first call.
macro_rules! hold {
    ($class:ident, $flush:literal, $hold:expr) => {
        HoldRule {
            selects: |put: &FlushPut| {
                put.class == PutClass::$class && put.flush == $flush && put.call == 1
            },
            hold: $hold,
        }
    };
}

macro_rules! line_tests {
    ($pipeline:ident, $signal:literal) => {
        #[tokio::test(start_paused = true)]
        async fn slow_upload_and_commit_lines_carry_their_fields() {
            let (capture, _default) = Capture::install();
            let clock = TokioClock::new(BASE_NS);
            let store = store(
                &clock,
                vec![
                    hold!(Data, 1, data_open(ms(1500))),
                    hold!(Data, 2, data_open(ms(999))),
                    hold!(Data, 3, data_open(ms(1000))),
                    hold!(Data, 4, Hold::ThenTransient(ms(1200))),
                    hold!(
                        Commit,
                        5,
                        Hold::ThenStore(ms(2000) - WindowFaultStore::COMMIT_PUT)
                    ),
                    hold!(Data, 6, Hold::ThenStore(Duration::from_secs(60))),
                ],
            );
            // One permit, so flush 1 is sealed with flush 0 and encodes only
            // once flush 0 has ended.
            let config = IngestConfig {
                max_inflight_flushes: 1,
                ..config()
            };
            let router = $pipeline::new(config, &store, &clock);
            let acme = tenant("acme");
            let slow_line = |seq: u64, put: &str, open_ms: u64, requests: u64, outcome: &str| {
                fields([
                    ("message", SLOW.to_string()),
                    ("signal", $signal.to_string()),
                    ("shard", "0".to_string()),
                    ("tenant_hash", acme.hash().to_hex()),
                    ("writer_seq", seq.to_string()),
                    ("put", put.to_string()),
                    ("open_ms", open_ms.to_string()),
                    ("requests", requests.to_string()),
                    ("outcome", outcome.to_string()),
                    ("left_out", "0".to_string()),
                ])
            };

            // Flush 0 takes 110 ms. Flush 1 is sealed 10 ms into it, so it
            // waits 100 ms for the permit, then has a data PUT of 1500 ms and
            // a commit of 50 ms.
            let other = tenant("other");
            let (first, second) = tokio::join!(router.write(&other, 1), async {
                tokio::time::sleep(ms(10)).await;
                router.write(&acme, 1).await
            });
            assert!(first && second);
            let own_ms = ms_since(&clock, clock.at(ms(10)));
            assert_eq!(own_ms, 100 + 1500 + 50);
            assert_eq!(capture.slow(), [slow_line(1, "data", 1500, 3, "ok")]);
            let input_bytes = router.buffered_bytes() / 2;
            assert!(input_bytes > 0);
            let committed_line = |seq: u64, seal_to_commit_ms: u64, data_requests: u64| {
                fields([
                    ("message", COMMITTED.to_string()),
                    ("signal", $signal.to_string()),
                    ("shard", "0".to_string()),
                    ("writer_seq", seq.to_string()),
                    ("rows", ITEMS.to_string()),
                    ("input_bytes", input_bytes.to_string()),
                    ("trigger", "size".to_string()),
                    ("deferred_ms", "0".to_string()),
                    ("seal_to_commit_ms", seal_to_commit_ms.to_string()),
                    ("data_requests", data_requests.to_string()),
                    ("commit_requests", "1".to_string()),
                ])
            };
            assert_eq!(
                capture.committed(),
                [committed_line(0, 110, 3), committed_line(1, own_ms, 3)]
            );

            // Flush 2, 1 ms under the threshold, and flush 3, on it.
            assert!(router.write(&acme, 1).await);
            assert_eq!(capture.slow().len(), 1, "a call open 999 ms is not slow");
            assert!(router.write(&acme, 1).await);
            assert_eq!(capture.slow()[1..], [slow_line(3, "data", 1000, 3, "ok")]);

            // Flush 4: a first data call that fails after 1200 ms, and a second
            // that stores. Each tallies 3, and the flush had both.
            assert!(router.write(&acme, 1).await);
            assert_eq!(
                capture.slow()[2..],
                [slow_line(4, "data", 1200, 3, "error")]
            );
            assert_eq!(
                capture.committed()[2..],
                [
                    committed_line(2, 999 + 50, 3),
                    committed_line(3, 1000 + 50, 3),
                    committed_line(4, 1200 + 60 + 50, 6),
                ]
            );

            // Flush 5: a slow commit call.
            assert!(router.write(&acme, 1).await);
            assert_eq!(capture.slow()[3..], [slow_line(5, "commit", 2000, 1, "ok")]);

            // Flush 6: a data call cut off at the 30 s flush deadline.
            assert!(!router.write(&acme, 1).await);
            assert_eq!(
                capture.slow()[4..],
                [slow_line(6, "data", 30_000, 3, "deadline")]
            );
            assert_eq!(
                capture.committed()[5..],
                [committed_line(5, 60 + 2000, 3)],
                "and no line for flush 6, which published nothing"
            );
            assert_eq!(store.0.counts().holds, 6);
        }

        /// A second write of a tenant whose flush holds the shard's only slot:
        /// its age trigger is refused until flush 0 has ended, and a tick after
        /// that opens it.
        #[tokio::test(start_paused = true)]
        async fn a_deferred_flush_says_how_long_it_was_refused_a_slot() {
            let (capture, _default) = Capture::install();
            let clock = TokioClock::new(BASE_NS);
            let store = store(&clock, vec![hold!(Data, 0, data_open(ms(700)))]);
            let config = IngestConfig {
                target_bytes: 8 * 1024 * 1024,
                max_flush_delay: ms(50),
                max_inflight_flushes: 1,
                max_queued_flushes: 1,
                ..config()
            };
            let router = $pipeline::new(config, &store, &clock);
            let acme = tenant("acme");
            let (first, second, refused_ns) = tokio::join!(
                router.write(&acme, 1),
                async {
                    tokio::time::sleep(ms(100)).await;
                    router.write(&acme, 1).await
                },
                async {
                    while router.triggers_deferred() == 0 {
                        tokio::time::sleep(ms(1)).await;
                    }
                    clock.now_ns()
                },
            );
            assert!(first && second);

            let own_ms = ms_since(&clock, refused_ns);
            let lines = capture.committed();
            assert_eq!(lines.len(), 2);
            assert_eq!(number(&lines[0], "deferred_ms"), 0);
            assert_eq!(number(&lines[1], "seal_to_commit_ms"), 60 + 50);
            let deferred_ms = number(&lines[1], "deferred_ms");
            assert!(deferred_ms > 500, "{deferred_ms}");
            // The refusal is seen within the 1 ms between two looks at it.
            assert!(
                (deferred_ms + 110).abs_diff(own_ms) <= 1,
                "{deferred_ms} + 110 against {own_ms}"
            );
        }
    };
}

mod metrics {
    use super::*;
    line_tests!(Metrics, "Metrics");
}

mod logs {
    use super::*;
    line_tests!(Logs, "Logs");
}

mod spans {
    use super::*;
    line_tests!(Spans, "Spans");
}

/// 25 flushes of each signal over four shards, whose data PUTs all end inside
/// one second, the three signals at once.
#[tokio::test(start_paused = true)]
async fn slow_upload_lines_are_limited() {
    const CALLS: u8 = 25;
    let (capture, _default) = Capture::install();
    let clock = TokioClock::new(BASE_NS);
    let all_data_slow = || {
        vec![HoldRule {
            selects: |put: &FlushPut| put.class == PutClass::Data,
            hold: data_open(ms(1500)),
        }]
    };
    let stores = [(); 3].map(|()| store(&clock, all_data_slow()));
    let config = IngestConfig {
        shard_count: 4,
        max_inflight_flushes: 32,
        ..config()
    };
    let metrics = Metrics::new(config, &stores[0], &clock);
    let logs = Logs::new(config, &stores[1], &clock);
    let spans = Spans::new(config, &stores[2], &clock);
    let write_all = async |salt: u8| {
        let tenant = tenant(&format!("tenant-{salt}"));
        let acknowledged = tokio::join!(
            metrics.write(&tenant, salt),
            logs.write(&tenant, salt),
            spans.write(&tenant, salt),
        );
        assert_eq!(acknowledged, (true, true, true));
    };
    let of = |signal: &str| -> Vec<Fields> {
        let lines = capture.slow().into_iter();
        lines.filter(|line| line["signal"] == signal).collect()
    };
    let signals = ["Metrics", "Logs", "Spans"];

    // One call every 30 ms, so the last ends 720 ms after the first.
    let started_ns = clock.now_ns();
    futures::future::join_all((0..CALLS).map(|salt| {
        let write_all = &write_all;
        async move {
            tokio::time::sleep(ms(30) * u32::from(salt)).await;
            write_all(salt).await;
        }
    }))
    .await;
    assert_eq!(clock.now_ns() - started_ns, (720 + 1500 + 50) * 1_000_000);
    for (signal, store) in signals.iter().zip(&stores) {
        assert_eq!(store.0.counts().holds, u64::from(CALLS), "{signal}");
        let lines = of(signal);
        assert_eq!(lines.len(), 20, "{signal}");
        for line in &lines {
            assert_eq!(
                (number(line, "open_ms"), number(line, "left_out")),
                (1500, 0)
            );
        }
        let shards: BTreeSet<&String> = lines.iter().map(|line| &line["shard"]).collect();
        assert!(shards.len() > 1, "{signal}: one limit over all its shards");
    }

    write_all(CALLS).await;
    write_all(CALLS + 1).await;
    for signal in signals {
        let left_out: Vec<u64> = of(signal)[20..]
            .iter()
            .map(|line| number(line, "left_out"))
            .collect();
        assert_eq!(left_out, [5, 0], "{signal}");
    }
}

fn new_metrics_router(
    config: IngestConfig,
    store: Arc<dyn ObjectStoreBackend>,
    clock: Arc<TokioClock>,
) -> IngestRouter {
    let acks = Arc::new(PendingAckBudget::new(0));
    IngestRouter::new(config, store, Signal::Metrics, clock, acks)
}

fn new_log_router(
    config: IngestConfig,
    store: Arc<dyn ObjectStoreBackend>,
    clock: Arc<TokioClock>,
) -> LogIngestRouter {
    LogIngestRouter::new(config, store, clock, Arc::new(PendingAckBudget::new(0)))
}

fn new_span_router(
    config: IngestConfig,
    store: Arc<dyn ObjectStoreBackend>,
    clock: Arc<TokioClock>,
) -> SpanIngestRouter {
    SpanIngestRouter::new(config, store, clock, Arc::new(PendingAckBudget::new(0)))
}

fn points(tenant: &TenantId, salt: u8) -> Vec<NormalizedPoint> {
    let host = format!("host-{salt}");
    (1..=ITEMS)
        .map(|item| {
            let ts_ns = i64::try_from(item).expect("fits") * 1_000_000;
            make_point(tenant, "cpu_usage", &[("host", &host)], ts_ns, 1.0)
        })
        .collect()
}

fn records(_tenant: &TenantId, salt: u8) -> Vec<NormalizedLogRecord> {
    let service = AttrValue::Str(format!("api-{salt}"));
    let res = vec![("service.name".to_string(), service)];
    let record = NormalizedLogRecord {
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
    };
    (0..ITEMS).map(|_| record.clone()).collect()
}

fn spans(_tenant: &TenantId, salt: u8) -> Vec<NormalizedSpan> {
    (1..=ITEMS)
        .map(|item| NormalizedSpan {
            trace_id: [salt.wrapping_add(1); 16],
            span_id: item.to_be_bytes(),
            parent_span_id: None,
            name: "handle".to_string(),
            start_ts_ns: 1_000,
            end_ts_ns: 1_100,
            status_code: StatusCode::Unset,
            status_message: None,
            attrs: vec![("service.name".to_string(), "checkout".to_string())],
        })
        .collect()
}
