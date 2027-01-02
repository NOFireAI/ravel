//! The HTTP requests of a flush's two store calls, by call (ADR-5567 task 1b),
//! on the metrics, log, and span routers over a `GcsStore` against an
//! in-process fake GCS endpoint: what is counted is requests on the wire, the
//! store client's own retries and the commit's read-back included, and a call
//! cut off at the flush deadline is counted too.
//!
//! The router's clock is injected and moves only where a test advances it. The
//! HTTP exchange and the store client's 1 ms retry backoff run in real time,
//! and nothing here asserts on it.
#![allow(clippy::expect_used)]

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{TestClock, make_point, tenant};
use ravel_ingest::{
    FlushStoreRequestsSnapshot, IngestByteBudget, IngestByteBudgetLimit, IngestConfig,
    IngestRouter, LogIngestRouter, PendingAckBudget, SpanIngestRouter, WriteMode,
};
use ravel_logseg::stream_attrs_bytes;
use ravel_object_store::ObjectStoreBackend;
use ravel_object_store::gcs::GcsStore;
use ravel_object_store::gcs::fake::{FakeGcs, ScriptedAnswer};
use ravel_otlp::NormalizedPoint;
use ravel_otlp::logs_normalize::NormalizedLogRecord;
use ravel_otlp::traces_normalize::NormalizedSpan;
use ravel_rspan::StatusCode;
use ravel_types::logstream::{AttrValue, log_stream_id};
use ravel_types::{Signal, TenantId};

const BASE_SECS: i64 = 1_700_000_000;
const BASE_NS: i64 = BASE_SECS * 1_000_000_000;
/// In the key of every data object, and of no commit record.
const DATA: &str = "/l0/";
/// In the key of every commit record, and of no data object.
const COMMIT: &str = "/c/";

fn config() -> IngestConfig {
    IngestConfig {
        shard_count: 1,
        put_retry_max_attempts: 2,
        put_retry_base_delay: Duration::ZERO,
        put_retry_max_delay: Duration::ZERO,
        ..IngestConfig::default()
    }
}

/// A fake endpoint whose `Date` agrees with the router's clock, so the flush
/// does not see its own clock lag the store's, and a store on it.
async fn fake_store() -> (FakeGcs, Arc<dyn ObjectStoreBackend>) {
    let fake = FakeGcs::start("bucket").await.expect("bind loopback");
    fake.set_date_unix_secs(BASE_SECS);
    let store = GcsStore::new(fake.config()).expect("store for the fake");
    (fake, Arc::new(store))
}

/// The methods of the requests the fake received for keys containing `part`,
/// in arrival order.
fn sent(fake: &FakeGcs, part: &str) -> Vec<String> {
    fake.requests()
        .into_iter()
        .filter(|request| request.path.replace("%2F", "/").contains(part))
        .map(|request| request.method)
        .collect()
}

/// How many PUTs the fake received for keys containing `part`. The instrumented
/// build also reads the data object after the commit, outside the count, so a
/// test of every request names the ones it expects first.
fn puts(fake: &FakeGcs, part: &str) -> usize {
    let methods = sent(fake, part);
    methods.iter().filter(|method| *method == "PUT").count()
}

fn counts(data: u64, commit: u64) -> FlushStoreRequestsSnapshot {
    FlushStoreRequestsSnapshot { data, commit }
}

macro_rules! flush_store_request_tests {
    ($router:ident, $new:ident, $items:ident) => {
        /// One strict write on a fresh tenant: one flush. Whether it was
        /// acknowledged.
        async fn write(router: &$router) -> bool {
            let tenant = tenant("acme");
            let items = $items(&tenant);
            router
                .write(
                    tenant,
                    items,
                    WriteMode::StrictArrival,
                    Duration::from_secs(60),
                )
                .await
                .is_ok()
        }

        #[tokio::test]
        async fn flush_store_requests_count_requests_not_calls() {
            let (fake, store) = fake_store().await;
            let router = $new(config(), store, TestClock::new(BASE_NS));
            assert_eq!(
                router.metrics().snapshot().flush_store_requests,
                counts(0, 0)
            );
            fake.script_next_matching("PUT", DATA, 2, ScriptedAnswer::Fail(503));

            assert!(write(&router).await);

            let snapshot = router.metrics().snapshot();
            assert_eq!(snapshot.flush_store_requests, counts(3, 1));
            assert_eq!(snapshot.put_retries, 0, "the three requests are one call");
            assert_eq!((puts(&fake, DATA), puts(&fake, COMMIT)), (3, 1));
        }

        #[tokio::test]
        async fn commit_request_count_includes_the_read_back() {
            let (fake, store) = fake_store().await;
            let router = $new(config(), store, TestClock::new(BASE_NS));
            fake.script_next_matching("PUT", COMMIT, 1, ScriptedAnswer::ServeThenFail(503));

            assert!(write(&router).await);

            let snapshot = router.metrics().snapshot();
            assert_eq!(snapshot.flush_store_requests, counts(1, 3));
            assert_eq!(snapshot.put_retries, 0, "the three requests are one call");
            assert_eq!(sent(&fake, COMMIT)[..3], ["PUT", "PUT", "GET"]);
            assert_eq!(puts(&fake, DATA), 1);
        }

        #[tokio::test]
        async fn a_call_cut_off_at_the_deadline_is_counted() {
            let (fake, store) = fake_store().await;
            let clock = TestClock::new(BASE_NS);
            let config = config();
            let lifetime_ns = config.max_flush_lifetime.as_nanos() as i64;
            let router = $new(config, store, clock.clone());
            // Longer than the test runs, so only the deadline ends the call.
            let held = ScriptedAnswer::Hold(Duration::from_secs(3600));
            fake.script_next_matching("PUT", DATA, 1, held);

            let (acknowledged, ()) = tokio::join!(write(&router), async {
                while fake.holds_fired() == 0 {
                    tokio::task::yield_now().await;
                }
                assert_eq!(
                    router.metrics().snapshot().flush_store_requests,
                    counts(0, 0),
                    "a call is counted when it ends"
                );
                clock.advance_ns(lifetime_ns + 1);
            });

            assert!(!acknowledged);
            let snapshot = router.metrics().snapshot();
            assert_eq!(snapshot.flush_store_requests, counts(1, 0));
            assert_eq!(snapshot.abandoned_retry_exhausted, 1);
            assert_eq!(snapshot.put_retries, 0);
            assert_eq!(sent(&fake, DATA), ["PUT"]);
            assert!(sent(&fake, COMMIT).is_empty());
        }

        /// Each attempt of ingest's own retry loop adds its own requests: a
        /// first call that used up the store client's three sends, then one
        /// that needed one.
        #[tokio::test]
        async fn a_second_call_adds_to_the_first() {
            let (fake, store) = fake_store().await;
            let router = $new(config(), store, TestClock::new(BASE_NS));
            fake.script_next_matching("PUT", DATA, 3, ScriptedAnswer::Fail(503));
            fake.script_next_matching("PUT", COMMIT, 3, ScriptedAnswer::Fail(503));

            assert!(write(&router).await);

            let snapshot = router.metrics().snapshot();
            assert_eq!(snapshot.flush_store_requests, counts(4, 4));
            assert_eq!(snapshot.put_retries, 2);
        }
    };
}

mod metrics {
    use super::*;
    flush_store_request_tests!(IngestRouter, new_metrics_router, points);
}

mod logs {
    use super::*;
    flush_store_request_tests!(LogIngestRouter, new_log_router, records);
}

mod spans {
    use super::*;
    flush_store_request_tests!(SpanIngestRouter, new_span_router, spans);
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

fn points(tenant: &TenantId) -> Vec<NormalizedPoint> {
    vec![make_point(
        tenant,
        "cpu_usage",
        &[("host", "a")],
        1_000,
        1.0,
    )]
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
        span_id: [1; 8],
        parent_span_id: None,
        name: "handle".to_string(),
        start_ts_ns: 1_000,
        end_ts_ns: 1_100,
        status_code: StatusCode::Unset,
        status_message: None,
        attrs: vec![("service.name".to_string(), "checkout".to_string())],
    }]
}
