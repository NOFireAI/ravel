use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use object_store::client::{HttpConnector, HttpRequestBody};
use object_store::gcp::GcpCredential;
use object_store::{ClientOptions, StaticCredentialProvider};

use super::fake::{FakeGcs, RecordedRequest, ScriptedAnswer, hex as fake_hex, md5 as fake_md5};
use super::{GcsConfig, GcsStore, is_generation, list_client, store_authority};
use crate::attempt_latency::assert_agrees_with_billed_counts;
use crate::conformance::{Property, run_conformance_suite_with_seeder};
use crate::event_capture::EventCapture;
use crate::instrument::LATENCY_BUCKET_BOUNDS_MICROS;
use crate::s3::connector::{self, ObservedStoreTime, S3HttpConnector};
use crate::{
    ATTEMPT_KIND_COUNT, AttemptKind, Count, GetRange, InstrumentedStore, ObjectStoreBackend,
    OpBilledSnapshot, PageToken, Pin, PutMode, PutOptions, RequestTally, Sent, StoreError,
    StoreMetrics, StoreOp, Version,
};

const BUCKET: &str = "ravel-fake";

async fn fake() -> FakeGcs {
    FakeGcs::start(BUCKET).await.expect("bind the fake")
}

fn store(fake: &FakeGcs) -> GcsStore {
    GcsStore::new(fake.config()).expect("store for the fake")
}

fn cas(version: &Version) -> PutOptions {
    PutOptions {
        mode: PutMode::CasVersion(version.clone()),
        checksum: None,
    }
}

fn is_list_request(request: &RecordedRequest) -> bool {
    request.method == "GET" && request.path == format!("/storage/v1/b/{BUCKET}/o")
}

fn puts_of(fake: &FakeGcs, key: &str) -> Vec<RecordedRequest> {
    fake.requests()
        .into_iter()
        .filter(|r| r.method == "PUT" && r.is_object(BUCKET, key))
        .collect()
}

#[tokio::test]
async fn create_if_absent_sends_generation_zero() {
    let fake = fake().await;
    let store = store(&fake);

    let first = store
        .put(
            "c/k",
            Bytes::from_static(b"first"),
            PutOptions::create_if_absent(),
        )
        .await
        .expect("an absent key is created");
    let second = store
        .put(
            "c/k",
            Bytes::from_static(b"second"),
            PutOptions::create_if_absent(),
        )
        .await;

    assert!(
        matches!(second, Err(StoreError::AlreadyExists)),
        "a 412 under CreateIfAbsent is AlreadyExists: {second:?}"
    );
    let puts = puts_of(&fake, "c/k");
    assert_eq!(
        puts.len(),
        2,
        "one request per put, the refused one not retried"
    );
    for put in &puts {
        assert_eq!(put.header("x-goog-if-generation-match"), Some("0"));
    }
    assert_eq!(fake.data_of("c/k").as_deref(), Some(&b"first"[..]));
    assert_eq!(
        first.version.0,
        fake.generation_of("c/k").expect("stored").to_string()
    );
}

/// Under the production retry settings one `put` against a store that answers
/// 503 at once is one request and ten retries. The error is one ingest retries,
/// so the next eleven requests are another `put`'s. The backoff is real time.
#[tokio::test]
async fn one_put_call_under_constant_503_sends_eleven_requests() {
    let fake = fake().await;
    fake.script_next_matching("PUT", "", usize::MAX, ScriptedAnswer::Fail(503));
    let config = fake.config_with_production_retries();
    assert!(config.retry.is_none(), "object_store's defaults");
    let store = GcsStore::new(config).expect("store for the fake");

    let data = Bytes::from_static(b"object");
    let answer = store
        .put("l0/k", data, PutOptions::create_if_absent())
        .await;

    let error = answer.expect_err("every request fails");
    assert!(error.is_retryable(), "{error:?}");
    assert_eq!(puts_of(&fake, "l0/k").len(), 11);
    assert_eq!(fake.requests().len(), 11, "no request but those PUTs");
    assert_eq!(fake.data_of("l0/k"), None);
}

#[tokio::test]
async fn cas_sends_the_expected_generation() {
    let fake = fake().await;
    let store = store(&fake);
    let created = store
        .put("cas/k", Bytes::from_static(b"v1"), PutOptions::default())
        .await
        .expect("overwrite");
    fake.clear_requests();

    let updated = store
        .put("cas/k", Bytes::from_static(b"v2"), cas(&created.version))
        .await
        .expect("a CAS on the current generation applies");
    let stale = store
        .put("cas/k", Bytes::from_static(b"v3"), cas(&created.version))
        .await;

    assert!(
        matches!(stale, Err(StoreError::PreconditionFailed)),
        "a 412 under CasVersion is PreconditionFailed: {stale:?}"
    );
    let puts = puts_of(&fake, "cas/k");
    assert_eq!(puts.len(), 2);
    for put in &puts {
        assert_eq!(
            put.header("x-goog-if-generation-match"),
            Some(created.version.0.as_str()),
            "PutMode::Update sends the expected generation as the precondition"
        );
    }
    assert_ne!(updated.version, created.version);
    assert_eq!(fake.data_of("cas/k").as_deref(), Some(&b"v2"[..]));
}

#[tokio::test]
async fn cas_with_a_token_that_is_not_a_generation_sends_nothing() {
    let fake = fake().await;
    let store = store(&fake);
    let created = store
        .put("cas/etag", Bytes::from_static(b"v1"), PutOptions::default())
        .await
        .expect("overwrite");
    fake.clear_requests();

    let refused = store
        .put(
            "cas/etag",
            Bytes::from_static(b"v2"),
            cas(&Version(created.etag.0.clone())),
        )
        .await;

    assert!(
        matches!(refused, Err(StoreError::Permanent(_))),
        "{refused:?}"
    );
    assert!(fake.requests().is_empty(), "{:?}", fake.requests());
}

#[tokio::test]
async fn cas_token_is_the_generation_not_the_etag() {
    let fake = fake().await;
    let store = store(&fake);
    let x = Bytes::from_static(b"identical bytes");

    let first = store
        .put("tok/k", x.clone(), PutOptions::default())
        .await
        .expect("first write");
    let second = store
        .put("tok/k", x.clone(), PutOptions::default())
        .await
        .expect("identical rewrite");

    assert_eq!(
        first.etag, second.etag,
        "an identical rewrite keeps the MD5 ETag"
    );
    assert_ne!(
        first.version, second.version,
        "an identical rewrite moves the token"
    );
    let current = fake.generation_of("tok/k").expect("stored").to_string();
    assert_eq!(second.version.0, current);
    let head = store.head("tok/k").await.expect("head");
    assert_eq!(head.version.0, current);
    let (_, pin) = store.pin_of("tok/k").await.expect("pin_of");
    assert_eq!(pin.version.as_deref(), Some(current.as_str()));
    let got = store.get("tok/k", GetRange::Full).await.expect("get");
    assert_eq!(got.version.0, current);
    let page = store.list("tok/", None).await.expect("list");
    assert_eq!(page.objects.len(), 1);
    assert_eq!(page.objects[0].version.0, current);

    let stale = store
        .put(
            "tok/k",
            Bytes::from_static(b"lost update"),
            cas(&first.version),
        )
        .await;
    assert!(
        matches!(stale, Err(StoreError::PreconditionFailed)),
        "a CAS from the first state cannot overwrite the second: {stale:?}"
    );
    assert_eq!(fake.data_of("tok/k"), Some(x));
}

#[tokio::test]
async fn conformance_suite_passes_against_fake_gcs() {
    let fake = fake().await;
    let mut config = fake.config();
    config.list_page_size = 2;
    let store = GcsStore::new(config).expect("store");
    // A composite object in the bucket for the whole run, beside the suite's
    // root so its exact listings are unchanged.
    let composite = "sys/qualify/composite/blob";
    fake.insert_composite(composite, Bytes::from_static(b"composed"), 2);

    let report =
        run_conformance_suite_with_seeder(&store, "sys/qualify/fake-gcs/", 2, Some(&fake)).await;

    // Every listed ETag, the composite's included, is the one head reports.
    let mut keys = Vec::new();
    let mut page_token = None;
    loop {
        let page = store.list("", page_token).await.expect("list page");
        for listed in &page.objects {
            keys.push(listed.key.clone());
            let head = store.head(&listed.key).await.expect("head");
            assert_eq!(listed.etag, head.etag, "{}", listed.key);
            assert_eq!(listed.version, head.version, "{}", listed.key);
        }
        match page.next {
            Some(next) => page_token = Some(next),
            None => break,
        }
    }
    assert!(keys.iter().any(|key| key == composite), "{keys:?}");

    assert!(report.not_run.is_empty(), "{:?}", report.not_run);
    let failures: Vec<_> = report
        .failures()
        .map(|r| format!("{}: {}", r.property.name(), r.detail))
        .collect();
    assert!(report.passed(), "{failures:#?}");
    let single_winner = report
        .results
        .iter()
        .find(|r| r.property == Property::ConcurrentCreateIfAbsentSingleWinner)
        .expect("the single-winner property is probed");
    assert!(single_winner.passed, "{}", single_winner.detail);
}

#[tokio::test]
async fn attempts_and_observed_store_time_are_recorded() {
    let fake = fake().await;
    let metrics = Arc::new(StoreMetrics::default());
    let store = InstrumentedStore::with_metrics(
        GcsStore::with_metrics(fake.config(), Arc::clone(&metrics)).expect("store"),
        Arc::clone(&metrics),
    );
    assert_eq!(store.observed_store_time_ns(), None);
    fake.set_date_unix_secs(1_800_000_000);

    fake.fail_next(503, 1);
    store
        .put("m/k", Bytes::from_static(b"v"), PutOptions::default())
        .await
        .expect("one 503 is retried");
    assert_eq!(store.observed_store_time_ns(), Some(fake.date_unix_ns()));
    assert_eq!(fake.date_unix_ns(), 1_800_000_000_000_000_000);

    fake.set_date_unix_secs(1_800_000_060);
    store.get("m/k", GetRange::Full).await.expect("get");
    store.head("m/k").await.expect("head");
    store.list("m/", None).await.expect("list");
    store.list_delimited("m/").await.expect("list_delimited");
    store.delete("m/k").await.expect("delete");
    assert_eq!(store.observed_store_time_ns(), Some(fake.date_unix_ns()));

    let snapshot = metrics.snapshot();
    let attempts = |op| snapshot.op(op).attempts;
    let calls = |op| snapshot.op(op).calls;
    assert_eq!(attempts(StoreOp::Put), 2, "the 503 and the retry");
    assert_eq!(calls(StoreOp::Put), 1);
    assert_eq!(attempts(StoreOp::Get), 1);
    assert_eq!(
        attempts(StoreOp::Head),
        2,
        "the XML HEAD and the JSON timeCreated read"
    );
    assert_eq!(calls(StoreOp::Head), 1);
    assert_eq!(attempts(StoreOp::List), 1);
    assert_eq!(attempts(StoreOp::ListDelimited), 1);
    assert_eq!(attempts(StoreOp::Delete), 1);
    assert_eq!(fake.requests().len(), 8, "every attempt counted, no more");
}

/// The adapter's connector records the kind, the retries and the wire bytes.
/// `cancelled` is the decorator's: without one it is not counted, not zero.
#[tokio::test]
async fn the_gcs_adapter_records_every_billed_count_but_cancelled() {
    let fake = fake().await;
    let metrics = Arc::new(StoreMetrics::default());
    let store = GcsStore::with_metrics(fake.config(), Arc::clone(&metrics)).expect("store");
    let billed = |op| metrics.snapshot().billed.op(op);
    for op in StoreOp::ALL {
        let counted = Count::Counted(0);
        let nothing_yet = OpBilledSnapshot {
            attempts_by_kind: [counted; ATTEMPT_KIND_COUNT],
            retries: counted,
            cancelled: Count::NotCounted,
            wire_bytes_sent: counted,
            wire_bytes_received: counted,
        };
        assert_eq!(billed(op), nothing_yet, "{op:?}");
    }

    fake.fail_next(503, 1);
    let data = Bytes::from_static(b"value");
    store
        .put("b/k", data, PutOptions::default())
        .await
        .expect("put");
    fake.fail_next(503, 1);
    store.get("b/k", GetRange::Range(1, 4)).await.expect("get");
    fake.fail_next(503, 2);
    store.list("b/", None).await.expect("list");
    store.head("b/k").await.expect("head");
    store.delete("b/k").await.expect("delete");

    let retries = StoreOp::ALL.map(|op| billed(op).retries.counted());
    assert_eq!(retries, [1, 1, 0, 2, 0, 0].map(Some));
    assert_eq!(
        billed(StoreOp::Get).attempts(AttemptKind::Range),
        Count::Counted(2)
    );
    assert_eq!(
        billed(StoreOp::Head).attempts(AttemptKind::Whole),
        Count::Counted(2)
    );
    assert_eq!(billed(StoreOp::Put).wire_bytes_sent, Count::Counted(10));
    let received = |op| billed(op).wire_bytes_received.counted().expect("counted");
    assert!(received(StoreOp::Get) >= 3, "the range");
    assert!(received(StoreOp::List) > 0, "the page");
}

/// How many requests of each [`Sent`] the histogram has for `op`.
fn observed(metrics: &StoreMetrics, op: StoreOp) -> [u64; 3] {
    Sent::ALL.map(|sent| metrics.attempt_latency(op, sent).count())
}

/// A put whose first request hangs 300 ms, fails and is sent again is one call
/// and two observations, the slow one under `first`. A put dropped while its
/// request is open is one more observation and no call.
#[tokio::test]
async fn store_attempt_histogram_times_each_request() {
    let fake = fake().await;
    let metrics = Arc::new(StoreMetrics::default());
    let store = InstrumentedStore::with_metrics(
        GcsStore::with_metrics(fake.config(), Arc::clone(&metrics)).expect("store"),
        Arc::clone(&metrics),
    );
    let put = |key| store.put(key, Bytes::from_static(b"v"), PutOptions::default());

    fake.hold_next(Duration::from_millis(300), 1);
    fake.fail_next(503, 1);
    put("h/slow").await.expect("the 503 is retried");

    assert_eq!(fake.holds_fired(), 1);
    assert_eq!(puts_of(&fake, "h/slow").len(), 2, "the 503 and the resend");
    assert_eq!(observed(&metrics, StoreOp::Put), [1, 1, 0]);
    let first = metrics.attempt_latency(StoreOp::Put, Sent::First);
    assert!(first.nanos_total >= 300_000_000, "{first:?}");
    for (bound, count) in LATENCY_BUCKET_BOUNDS_MICROS
        .iter()
        .zip(first.micros_buckets)
        .filter(|(bound, _)| **bound <= 250_000)
    {
        assert_eq!(count, 0, "bucket {bound} us: {first:?}");
    }
    let calls = || {
        let put = metrics.snapshot().put;
        let count: u64 = put.latency_micros_buckets.iter().sum();
        (count, put.latency_nanos_total)
    };
    let (count, nanos) = calls();
    assert_eq!(count, 1, "one call");
    assert!(nanos >= 300_000_000, "{nanos}");
    for op in StoreOp::ALL.into_iter().filter(|op| *op != StoreOp::Put) {
        assert_eq!(observed(&metrics, op), [0, 0, 0], "{op:?}");
    }

    fake.hold_next(Duration::from_secs(5), 1);
    let dropped = tokio::time::timeout(Duration::from_millis(200), put("h/dropped")).await;
    assert!(dropped.is_err(), "the put is still held: {dropped:?}");

    assert_eq!(fake.holds_fired(), 2);
    assert_eq!(observed(&metrics, StoreOp::Put), [2, 1, 0]);
    let with_dropped = metrics.attempt_latency(StoreOp::Put, Sent::First);
    let open = with_dropped.nanos_total - first.nanos_total;
    assert!(open >= 100_000_000, "{open}");
    let billed = metrics.snapshot().billed.op(StoreOp::Put);
    assert_eq!(billed.cancelled, Count::Counted(1));
    assert_eq!(calls(), (count, nanos), "a dropped call has no latency");
    assert_agrees_with_billed_counts(&metrics);
}

#[tokio::test]
async fn attempt_histogram_retry_count_equals_the_retries_family() {
    let fake = fake().await;
    let metrics = Arc::new(StoreMetrics::default());
    let store = GcsStore::with_metrics(fake.config(), Arc::clone(&metrics)).expect("store");

    fake.fail_next(503, 1);
    let data = Bytes::from_static(b"value");
    store
        .put("a/k", data, PutOptions::default())
        .await
        .expect("put");
    fake.fail_next(503, 1);
    store.get("a/k", GetRange::Range(1, 4)).await.expect("get");
    fake.fail_next(503, 2);
    store.list("a/", None).await.expect("list");
    store.head("a/k").await.expect("head");
    store.delete("a/k").await.expect("delete");

    let retries = StoreOp::ALL.map(|op| metrics.attempt_latency(op, Sent::Retry).count());
    assert_eq!(retries, [1, 1, 0, 2, 0, 0]);
    assert_agrees_with_billed_counts(&metrics);
}

/// The connector's own client, observing requests to `authority` only.
fn connector_client(
    metrics: &Arc<StoreMetrics>,
    authority: &str,
) -> object_store::client::HttpClient {
    S3HttpConnector::new(Arc::clone(metrics), Arc::new(ObservedStoreTime::default()))
        .only_for_authority(authority)
        .connect(&ClientOptions::new().with_allow_http(true))
        .expect("client")
}

fn get_request(url: String) -> object_store::client::HttpRequest {
    axum::http::Request::builder()
        .uri(url)
        .body(HttpRequestBody::from(Bytes::new()))
        .expect("request")
}

#[tokio::test]
async fn a_send_outside_one_request_is_observed_as_unknown() {
    let fake = fake().await;
    let metrics = Arc::new(StoreMetrics::default());
    let authority = store_authority(Some(fake.endpoint())).expect("authority");
    let client = connector_client(&metrics, &authority);

    let sent = client.execute(get_request(format!("{}/{BUCKET}/k", fake.endpoint())));
    let answer = connector::scope(StoreOp::Get, sent).await;
    assert!(answer.is_ok(), "{answer:?}");

    assert_eq!(observed(&metrics, StoreOp::Get), [0, 0, 1]);
    let billed = metrics.snapshot().billed.op(StoreOp::Get);
    assert_eq!(billed.retries, Count::NotCounted);
}

#[tokio::test]
async fn a_request_to_another_authority_is_not_observed() {
    let elsewhere = FakeGcs::start("token").await.expect("bind");
    let metrics = Arc::new(StoreMetrics::default());
    let client = connector_client(&metrics, "store.example");

    let sent = client.execute(get_request(format!("{}/token/k", elsewhere.endpoint())));
    let answer = connector::scope(StoreOp::Get, connector::one_request(sent)).await;
    assert!(answer.is_ok(), "{answer:?}");

    assert_eq!(elsewhere.requests().len(), 1, "it was sent");
    for op in StoreOp::ALL {
        assert_eq!(observed(&metrics, op), [0, 0, 0], "{op:?}");
        assert_eq!(metrics.snapshot().op(op).attempts, 0, "{op:?}");
    }
}

#[tokio::test]
async fn a_put_request_open_one_second_logs_store_request_slow() {
    let (capture, _default) = EventCapture::install();
    let fake = fake().await;
    let store = store(&fake);
    let put = |key| store.put(key, Bytes::from_static(b"v"), PutOptions::default());
    put("s/quick").await.expect("put");

    fake.hold_next(Duration::from_millis(1_100), 2);
    let (slow, read) = tokio::join!(put("s/slow"), store.get("s/quick", GetRange::Full));
    slow.expect("put");
    read.expect("get");
    assert_eq!(fake.holds_fired(), 2, "the put and the get");

    let events = capture.events(tracing::Level::DEBUG, "store request slow");
    assert_eq!(events.len(), 1, "{events:?}");
    let field = |name: &str| events[0].get(name).map(String::as_str);
    let sent = puts_of(&fake, "s/slow");
    assert_eq!(field("key"), Some(sent[0].path.as_str()));
    assert_eq!(field("sent"), Some("first"));
    assert_eq!(field("outcome"), Some("200"));
    let open_ms: u64 = field("open_ms")
        .expect("open_ms")
        .parse()
        .expect("a number");
    assert!(open_ms >= 1_000, "{open_ms}");
    assert_eq!(
        field("remote_addr"),
        fake.endpoint().strip_prefix("http://")
    );
}

/// A hold and a failure go to the requests in the order they arrive: the held
/// request keeps the failure queued with it, and one that arrives during the
/// wait gets neither.
#[tokio::test]
async fn a_held_request_gets_its_own_failure() {
    let fake = fake().await;
    let store = store(&fake);
    fake.insert_object("f/k", &b"v"[..]);
    fake.hold_next(Duration::from_millis(200), 1);
    fake.fail_next(403, 1);

    let held = store.get("f/k", GetRange::Full);
    let later = async {
        while fake.holds_fired() == 0 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        store.get("f/k", GetRange::Full).await
    };
    let (held, later) = tokio::join!(held, later);
    assert!(matches!(held, Err(StoreError::AccessDenied(_))), "{held:?}");
    assert!(later.is_ok(), "{later:?}");
    assert_eq!(fake.holds_fired(), 1);
}

#[tokio::test]
async fn multipart_requests_are_put_attempts_of_no_call() {
    let fake = fake().await;
    let metrics = Arc::new(StoreMetrics::default());
    let store = InstrumentedStore::with_metrics(
        GcsStore::with_metrics(fake.config(), Arc::clone(&metrics)).expect("store"),
        Arc::clone(&metrics),
    );
    let mut upload = store.put_multipart("m/mp").await.expect("open");
    upload
        .put_part(Bytes::from_static(b"part"), None)
        .await
        .expect("part");
    upload.complete().await.expect("complete");
    assert_eq!(fake.requests().len(), 3, "initiate, one part, complete");
    let mut upload = store.put_multipart("m/aborted").await.expect("open");
    upload.abort().await.expect("abort");
    assert_eq!(fake.requests().len(), 5, "initiate, abort");

    let snapshot = metrics.snapshot();
    for op in StoreOp::ALL {
        let attempts = if op == StoreOp::Put { 5 } else { 0 };
        assert_eq!(snapshot.op(op).attempts, attempts, "{op:?}");
        assert_eq!(snapshot.op(op).calls, 0, "{op:?}");
    }
    let kinds = snapshot.billed.op(StoreOp::Put).attempts_by_kind;
    assert_eq!(kinds, [0, 0, 2, 1, 1, 1].map(Count::Counted));
}

#[tokio::test]
async fn throttle_and_not_found_classification() {
    let fake = fake().await;
    let store = store(&fake);

    for status in [429, 503] {
        // The initial request and both retries.
        fake.fail_next(status, 3);
        let err = store.get("t/k", GetRange::Full).await;
        assert!(
            matches!(err, Err(StoreError::Throttled { .. })),
            "{status}: {err:?}"
        );
    }
    // A bare 429, with no `SlowDown` code in the body, is throttling too.
    fake.fail_next_without_code(429, 3);
    let err = store.get("t/k", GetRange::Full).await;
    assert!(
        matches!(err, Err(StoreError::Throttled { .. })),
        "bare 429 on get: {err:?}"
    );
    fake.fail_next_without_code(429, 3);
    let err = store.list("t/", None).await;
    assert!(
        matches!(err, Err(StoreError::Throttled { .. })),
        "bare 429 on list: {err:?}"
    );
    for status in [401, 403] {
        fake.fail_next(status, 1);
        let err = store.head("t/k").await;
        assert!(
            matches!(err, Err(StoreError::AccessDenied(_))),
            "{status} on head: {err:?}"
        );
        fake.fail_next(status, 1);
        let err = store
            .put("t/k", Bytes::from_static(b"v"), PutOptions::default())
            .await;
        assert!(
            matches!(err, Err(StoreError::AccessDenied(_))),
            "{status} on put: {err:?}"
        );
    }

    let get = store.get("t/missing", GetRange::Full).await;
    assert!(matches!(get, Err(StoreError::NotFound)), "{get:?}");
    let ranged = store.get("t/missing", GetRange::Suffix(4)).await;
    assert!(matches!(ranged, Err(StoreError::NotFound)), "{ranged:?}");
    let head = store.head("t/missing").await;
    assert!(matches!(head, Err(StoreError::NotFound)), "{head:?}");
    store
        .delete("t/missing")
        .await
        .expect("deleting a missing key succeeds");

    let elsewhere = GcsStore::new(fake.config_for_bucket("no-such-bucket")).expect("store");
    let get = elsewhere.get("t/k", GetRange::Full).await;
    assert!(matches!(get, Err(StoreError::Permanent(_))), "{get:?}");
    let put = elsewhere
        .put("t/k", Bytes::from_static(b"v"), PutOptions::default())
        .await;
    assert!(matches!(put, Err(StoreError::Permanent(_))), "{put:?}");
    let list = elsewhere.list("t/", None).await;
    assert!(matches!(list, Err(StoreError::Permanent(_))), "{list:?}");
    let head = elsewhere.head("t/k").await;
    assert!(matches!(head, Err(StoreError::NotFound)), "{head:?}");
    let delete = elsewhere.delete("t/k").await;
    assert!(
        matches!(delete, Err(StoreError::Permanent(_))),
        "{delete:?}"
    );
}

#[tokio::test]
async fn ranged_reads_select_the_requested_bytes() {
    let fake = fake().await;
    let store = store(&fake);
    store
        .put(
            "r/k",
            Bytes::from_static(b"0123456789"),
            PutOptions::default(),
        )
        .await
        .expect("put");

    let middle = store
        .get("r/k", GetRange::Range(2, 5))
        .await
        .expect("range");
    assert_eq!(&middle.data[..], b"234");
    assert_eq!(middle.total_size, 10);
    let tail = store.get("r/k", GetRange::Suffix(3)).await.expect("suffix");
    assert_eq!(&tail.data[..], b"789");
    let past = store.get("r/k", GetRange::Range(10, 12)).await;
    assert!(matches!(past, Err(StoreError::InvalidRange(_))), "{past:?}");
    let inverted = store.get("r/k", GetRange::Range(5, 5)).await;
    assert!(matches!(inverted, Err(StoreError::InvalidRange(_))));
    assert_eq!(store.get_unverified(), 0, "ranged reads are not counted");
    store.get("r/k", GetRange::Full).await.expect("full");
    assert_eq!(store.get_unverified(), 1);
}

#[tokio::test]
async fn unverified_reads_are_recorded_on_the_shared_store_metrics() {
    let fake = fake().await;
    let metrics = Arc::new(StoreMetrics::default());
    let store = GcsStore::with_metrics(fake.config(), Arc::clone(&metrics)).expect("store");
    store
        .put("u/k", Bytes::from_static(b"v"), PutOptions::default())
        .await
        .expect("put");

    assert_eq!(metrics.get_unverified(), 0);
    store.get("u/k", GetRange::Full).await.expect("full");
    assert_eq!(
        metrics.get_unverified(),
        1,
        "a full read must count on the shared StoreMetrics, not only on \
         GcsStore's own private counter"
    );
    store.get("u/k", GetRange::Full).await.expect("full");
    assert_eq!(metrics.get_unverified(), 2);
}

#[tokio::test]
async fn pinned_reads_select_the_generation_and_send_the_etag() {
    let fake = fake().await;
    let store = store(&fake);
    store
        .put("p/k", Bytes::from_static(b"one"), PutOptions::default())
        .await
        .expect("put");
    let (_, pin) = store.pin_of("p/k").await.expect("pin_of");
    fake.clear_requests();

    let read = store
        .get_pinned("p/k", GetRange::Full, &pin)
        .await
        .expect("the pinned generation is current");
    assert_eq!(&read.outcome.data[..], b"one");
    assert_eq!(read.pin, pin);
    let requests = fake.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].query_param("generation"),
        pin.version.as_deref()
    );
    assert_eq!(requests[0].header("if-match"), Some(pin.etag.as_str()));

    // Same bytes, same ETag: only the generation tells the two apart.
    store
        .put("p/k", Bytes::from_static(b"one"), PutOptions::default())
        .await
        .expect("identical rewrite");
    let gone = store.get_pinned("p/k", GetRange::Full, &pin).await;
    assert!(matches!(gone, Err(StoreError::NotFound)), "{gone:?}");
}

#[tokio::test]
async fn list_and_head_agree_on_the_etag_of_single_and_composite_objects() {
    let fake = fake().await;
    let store = store(&fake);
    fake.insert_object("e/single", Bytes::from_static(b"one upload"));
    fake.insert_composite("e/composite", Bytes::from_static(b"two parts"), 2);
    let composite_etag = fake.etag_of("e/composite").expect("planted");
    assert!(composite_etag.starts_with("\"-"), "{composite_etag}");

    let page = store.list("e/", None).await.expect("list");
    let delimited = store.list_delimited("e/").await.expect("delimited");

    let listed: Vec<_> = page.objects.iter().map(|o| o.key.as_str()).collect();
    assert_eq!(listed, ["e/composite", "e/single"]);
    for (from_list, from_delimited) in page.objects.iter().zip(&delimited.objects) {
        let (head, pin) = store.pin_of(&from_list.key).await.expect("pin_of");
        assert_eq!(from_list.etag, head.etag, "{}", from_list.key);
        assert_eq!(from_delimited.etag, head.etag, "{}", from_list.key);
        assert_eq!(Some(from_list.etag.0.clone()), fake.etag_of(&from_list.key));
        // The listed ETag and generation are a pin that reads the object.
        let listed_pin =
            Pin::from_store(from_list.etag.0.clone(), Some(from_list.version.0.clone()));
        assert_eq!(listed_pin, pin);
        store
            .get_pinned(&from_list.key, GetRange::Full, &listed_pin)
            .await
            .expect("the listed pin reads the object");
    }
    assert_eq!(page.objects[0].etag.0, composite_etag);
}

#[tokio::test]
async fn listing_asks_for_only_the_fields_it_reads_and_the_fake_cuts_to_them() {
    let fake = fake().await;
    fake.insert_object("f/k", Bytes::from_static(b"v"));
    let store = store(&fake);
    store.list("f/", None).await.expect("list");
    let lists: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(is_list_request)
        .collect();
    assert_eq!(lists.len(), 1);
    assert_eq!(
        lists[0].query_param("fields"),
        Some(
            "items(name,generation,size,timeCreated,etag,md5Hash,componentCount),prefixes,\
             nextPageToken"
        )
    );

    let client = reqwest::Client::new();
    let url = format!("{}/storage/v1/b/{BUCKET}/o", fake.endpoint());
    let cut = client
        .get(format!(
            "{url}?fields=items%28name%2Csize%29%2CnextPageToken"
        ))
        .send()
        .await
        .expect("send")
        .text()
        .await
        .expect("body");
    let cut: serde_json::Value = serde_json::from_str(&cut).expect("json");
    assert_eq!(
        cut,
        serde_json::json!({ "items": [{ "name": "f/k", "size": "1" }] })
    );
    let refused = client
        .get(format!("{url}?fields=items%28name"))
        .send()
        .await
        .expect("send");
    assert_eq!(refused.status(), reqwest::StatusCode::BAD_REQUEST);
}

const WRITTEN_AT: i64 = 1_790_000_000;
const PATCHED_AT: i64 = 1_790_003_600;

#[tokio::test]
async fn stamp_is_time_created_across_metadata_update() {
    let fake = fake().await;
    let store = store(&fake);
    fake.set_date_unix_secs(WRITTEN_AT);
    let written = store
        .put("s/k", Bytes::from_static(b"v"), PutOptions::default())
        .await
        .expect("put");
    fake.set_date_unix_secs(PATCHED_AT);
    assert!(fake.patch_metadata("s/k"));
    assert_eq!(
        fake.times_of("s/k"),
        Some((WRITTEN_AT, PATCHED_AT)),
        "the patch moved updated and left timeCreated"
    );

    let page = store.list("s/", None).await.expect("list");
    assert_eq!(page.objects.len(), 1);
    let listed = &page.objects[0];
    assert_eq!(listed.last_modified_unix_ms, WRITTEN_AT * 1000);
    assert_eq!(
        listed.version, written.version,
        "a patch is no new generation"
    );
    let delimited = store.list_delimited("s/").await.expect("delimited");
    assert_eq!(
        delimited.objects[0].last_modified_unix_ms,
        WRITTEN_AT * 1000
    );

    let head = store.head("s/k").await.expect("head");
    assert_eq!(head.last_modified_unix_ms, WRITTEN_AT * 1000);
    let (pinned, _) = store.pin_of("s/k").await.expect("pin_of");
    assert_eq!(pinned.last_modified_unix_ms, WRITTEN_AT * 1000);
}

#[tokio::test]
async fn a_copy_is_stamped_with_its_own_creation_time() {
    let fake = fake().await;
    let store = store(&fake);
    fake.set_date_unix_secs(WRITTEN_AT);
    store
        .put("c/source", Bytes::from_static(b"v"), PutOptions::default())
        .await
        .expect("put");
    fake.set_date_unix_secs(PATCHED_AT);
    fake.copy_object("c/source", "c/target").expect("copied");

    let page = store.list("c/", None).await.expect("list");
    let stamps: Vec<(&str, i64)> = page
        .objects
        .iter()
        .map(|meta| (meta.key.as_str(), meta.last_modified_unix_ms))
        .collect();
    assert_eq!(
        stamps,
        [
            ("c/source", WRITTEN_AT * 1000),
            ("c/target", PATCHED_AT * 1000)
        ]
    );
    let head = store.head("c/target").await.expect("head");
    assert_eq!(head.last_modified_unix_ms, PATCHED_AT * 1000);
}

#[tokio::test]
async fn head_reads_the_heads_generation_creation_time_from_the_json_api() {
    let fake = fake().await;
    let store = store(&fake);
    let written = store
        .put("h/k", Bytes::from_static(b"v"), PutOptions::default())
        .await
        .expect("put");
    fake.clear_requests();
    store.head("h/k").await.expect("head");
    let requests = fake.requests();
    assert_eq!(requests.len(), 2, "{requests:?}");
    assert_eq!(requests[0].method, "HEAD");
    assert_eq!(requests[1].method, "GET");
    assert_eq!(
        requests[1].path,
        format!("/storage/v1/b/{BUCKET}/o/h%2Fk"),
        "{requests:?}"
    );
    assert_eq!(requests[1].query_param("fields"), Some("timeCreated"));
    assert_eq!(
        requests[1].query_param("generation"),
        Some(written.version.0.as_str())
    );
}

#[tokio::test]
async fn head_repeats_when_the_generation_is_replaced_before_its_stamp_read() {
    let fake = fake().await;
    let store = store(&fake);
    store
        .put("r/k", Bytes::from_static(b"v"), PutOptions::default())
        .await
        .expect("put");

    fake.rewrite_before_next_json_gets(1);
    fake.clear_requests();
    let head = store.head("r/k").await.expect("head");
    assert_eq!(fake.requests().len(), 4, "two HEAD-and-stamp rounds");
    assert_eq!(
        head.version.0,
        fake.generation_of("r/k").expect("stored").to_string(),
        "the meta is the replacing generation's"
    );

    fake.rewrite_before_next_json_gets(3);
    fake.clear_requests();
    let refused = store.head("r/k").await;
    assert!(
        matches!(&refused, Err(StoreError::Transient(m)) if m.contains("replaced")),
        "{refused:?}"
    );
    assert_eq!(
        fake.requests().len(),
        7,
        "three rounds, then the HEAD that tells a replacement from a delete"
    );
}

#[tokio::test]
async fn head_of_an_object_deleted_before_its_stamp_read_is_not_found_on_every_round() {
    for rewrites in 0..3 {
        let fake = fake().await;
        let store = store(&fake);
        store
            .put("d/k", Bytes::from_static(b"v"), PutOptions::default())
            .await
            .expect("put");

        fake.rewrite_before_next_json_gets(rewrites);
        fake.delete_before_a_later_json_get();
        fake.clear_requests();
        let deleted = store.head("d/k").await;
        assert!(
            matches!(deleted, Err(StoreError::NotFound)),
            "deleted on round {}: {deleted:?}",
            rewrites + 1
        );
        let requests = fake.requests();
        assert_eq!(
            requests.len() as u64,
            2 * (rewrites + 1) + 1,
            "{requests:?}"
        );
        assert_eq!(requests.last().map(|r| r.method.as_str()), Some("HEAD"));
        assert!(fake.generation_of("d/k").is_none(), "the fake deleted it");
    }
}

#[tokio::test]
async fn a_cas_version_overwrite_moves_the_head_and_listed_stamps() {
    let fake = fake().await;
    let store = store(&fake);
    fake.set_date_unix_secs(WRITTEN_AT);
    let first = store
        .put("o/k", Bytes::from_static(b"v1"), PutOptions::default())
        .await
        .expect("put");
    fake.set_date_unix_secs(PATCHED_AT);
    let second = store
        .put("o/k", Bytes::from_static(b"v2"), cas(&first.version))
        .await
        .expect("overwrite");
    assert_ne!(second.version, first.version, "a new generation");

    let head = store.head("o/k").await.expect("head");
    assert_eq!(head.version, second.version);
    assert_eq!(head.last_modified_unix_ms, PATCHED_AT * 1000);
    let page = store.list("o/", None).await.expect("list");
    assert_eq!(page.objects.len(), 1);
    assert_eq!(page.objects[0].version, second.version);
    assert_eq!(page.objects[0].last_modified_unix_ms, PATCHED_AT * 1000);
    let delimited = store.list_delimited("o/").await.expect("delimited");
    assert_eq!(
        delimited.objects[0].last_modified_unix_ms,
        PATCHED_AT * 1000
    );
}

/// The production path: a listing client holding a credential provider sends
/// its bearer token on every request.
#[tokio::test]
async fn the_listing_client_sends_the_credential_providers_bearer_token() {
    let fake = fake().await;
    fake.insert_object("auth/k", Bytes::from_static(b"v"));
    let mut config = fake.config();
    config.skip_signature = false;
    let credentials = Arc::new(StaticCredentialProvider::new(GcpCredential {
        bearer: "listing-bearer".to_string(),
    }));
    let lister = list_client(
        &config,
        Arc::default(),
        Arc::default(),
        store_authority(config.base_url.as_deref()).expect("authority"),
        Some(credentials),
    )
    .expect("list client");

    let page = lister.list_page("auth/", None).await.expect("list");
    lister
        .list_delimited("auth/", crate::MAX_LIST_PAGES)
        .await
        .expect("delimited");

    assert_eq!(page.objects.len(), 1);
    let lists: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(is_list_request)
        .collect();
    assert_eq!(lists.len(), 2);
    for list in &lists {
        assert_eq!(list.header("authorization"), Some("Bearer listing-bearer"));
    }
}

#[tokio::test]
async fn listing_pages_carry_generations_and_report_unaddressable_keys() {
    let fake = fake().await;
    let mut config = fake.config();
    config.list_page_size = 2;
    let store = GcsStore::new(config).expect("store");
    for key in ["l/a", "l/b", "l/c", "l/d/e"] {
        store
            .put(key, Bytes::from_static(b"v"), PutOptions::default())
            .await
            .expect("put");
    }
    fake.insert_object("l//foreign", Bytes::from_static(b"x"));

    let mut keys = Vec::new();
    let mut unaddressable = Vec::new();
    let mut page_token = None;
    loop {
        let page = store.list("l/", page_token).await.expect("list page");
        for object in &page.objects {
            assert_eq!(
                object.version.0,
                fake.generation_of(&object.key).expect("listed").to_string()
            );
            assert_eq!(Some(object.etag.0.clone()), fake.etag_of(&object.key));
        }
        keys.extend(page.objects.into_iter().map(|o| o.key));
        unaddressable.extend(page.unaddressable.into_iter().map(|u| u.key));
        match page.next {
            Some(next) => page_token = Some(next),
            None => break,
        }
    }
    assert_eq!(keys, ["l/a", "l/b", "l/c", "l/d/e"]);
    assert_eq!(unaddressable, ["l//foreign"]);
    let lists = fake
        .requests()
        .into_iter()
        .filter(is_list_request)
        .collect::<Vec<_>>();
    assert!(!lists.is_empty());
    assert!(
        lists
            .iter()
            .all(|r| r.query_param("maxResults") == Some("2")),
        "{lists:?}"
    );

    let after = store
        .list_after("l/", Some("l/b"), None)
        .await
        .expect("after");
    assert_eq!(after.objects.first().map(|o| o.key.as_str()), Some("l/c"));

    let delimited = store.list_delimited("l/").await.expect("delimited");
    let direct: Vec<_> = delimited.objects.iter().map(|o| o.key.as_str()).collect();
    assert_eq!(direct, ["l/a", "l/b", "l/c"]);
    assert_eq!(delimited.common_prefixes, ["l/d/"]);
}

#[tokio::test]
async fn capabilities_declare_multipart_and_no_upload_checksum() {
    let fake = fake().await;
    let store = store(&fake);
    let caps = store.capabilities();
    assert!(caps.multipart);
    assert!(!caps.upload_checksum);
    assert!(caps.consistent_read && caps.consistent_list);
    assert!(caps.create_if_absent && caps.cas_version);
    assert!(caps.suffix_range && caps.prefix_list);
    assert!(fake.requests().is_empty(), "{:?}", fake.requests());
}

fn filled(len: usize, seed: u8) -> Bytes {
    Bytes::from(
        (0..len)
            .map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed))
            .collect::<Vec<u8>>(),
    )
}

/// The requests a multipart upload sent for `key`, as `METHOD query`, with
/// the upload id replaced by `X` so the sequence can be compared whole.
fn multipart_requests(fake: &FakeGcs, key: &str) -> Vec<String> {
    fake.requests()
        .into_iter()
        .filter(|r| r.is_object(BUCKET, key) && r.method != "GET" && r.method != "HEAD")
        .map(|r| {
            let query: Vec<String> = r
                .query
                .iter()
                .map(|(name, value)| match name.as_str() {
                    "uploadId" => "uploadId=X".to_string(),
                    _ if value.is_empty() => name.clone(),
                    _ => format!("{name}={value}"),
                })
                .collect();
            format!("{} ?{}", r.method, query.join("&"))
        })
        .collect()
}

#[tokio::test]
async fn multipart_three_parts_complete_to_the_concatenated_bytes() {
    let fake = fake().await;
    let store = store(&fake);
    let parts = [
        filled(crate::MULTIPART_MIN_PART_SIZE, 1),
        filled(crate::MULTIPART_MIN_PART_SIZE, 2),
        filled(1000, 3),
    ];

    let mut upload = store
        .put_multipart("mp/three")
        .await
        .expect("a backend declaring multipart opens an upload");
    for part in &parts {
        upload.put_part(part.clone(), None).await.expect("part");
    }
    assert_eq!(
        fake.data_of("mp/three"),
        None,
        "nothing visible before complete"
    );
    let outcome = upload.complete().await.expect("complete");

    let expected: Vec<u8> = parts.iter().flat_map(|p| p.iter().copied()).collect();
    let got = store.get("mp/three", GetRange::Full).await.expect("get");
    assert_eq!(got.data.len(), expected.len());
    assert!(
        got.data[..] == expected[..],
        "the parts, concatenated in order"
    );
    let head = store.head("mp/three").await.expect("head");
    assert_eq!(head.version, outcome.version);
    assert_eq!(
        Some(outcome.version.0.as_str()),
        fake.generation_of("mp/three")
            .map(|g| g.to_string())
            .as_deref(),
        "the version is the generation the completion assigned"
    );
    assert_eq!(
        multipart_requests(&fake, "mp/three"),
        [
            "POST ?uploads",
            "PUT ?partNumber=1&uploadId=X",
            "PUT ?partNumber=2&uploadId=X",
            "PUT ?partNumber=3&uploadId=X",
            "POST ?uploadId=X",
        ]
    );
    assert_eq!(fake.open_uploads(), 0);
}

#[tokio::test]
async fn multipart_abort_after_two_parts_leaves_no_object() {
    let fake = fake().await;
    let store = store(&fake);

    let mut upload = store.put_multipart("mp/aborted").await.expect("open");
    for seed in [1, 2] {
        upload
            .put_part(filled(crate::MULTIPART_MIN_PART_SIZE, seed), None)
            .await
            .expect("part");
    }
    upload.abort().await.expect("abort");

    assert!(
        matches!(store.head("mp/aborted").await, Err(StoreError::NotFound)),
        "an aborted upload publishes nothing"
    );
    assert_eq!(fake.open_uploads(), 0, "the abort reached the fake");
    assert_eq!(
        multipart_requests(&fake, "mp/aborted")
            .last()
            .map(String::as_str),
        Some("DELETE ?uploadId=X")
    );
}

#[tokio::test]
async fn multipart_short_non_final_part_fails_complete_and_publishes_nothing() {
    let fake = fake().await;
    let store = store(&fake);

    let mut upload = store.put_multipart("mp/short").await.expect("open");
    upload
        .put_part(filled(1024, 1), None)
        .await
        .expect("a short part is legal while it may be the last");
    let next = upload
        .put_part(filled(crate::MULTIPART_MIN_PART_SIZE, 2), None)
        .await;
    assert!(
        matches!(next, Err(StoreError::Permanent(_))),
        "a part after a short one makes it non-final: {next:?}"
    );
    let completed = upload.complete().await;
    assert!(
        matches!(completed, Err(StoreError::Permanent(_))),
        "{completed:?}"
    );
    upload.abort().await.expect("abort stays callable");

    assert!(matches!(
        store.head("mp/short").await,
        Err(StoreError::NotFound)
    ));
    assert_eq!(
        multipart_requests(&fake, "mp/short"),
        [
            "POST ?uploads",
            "PUT ?partNumber=1&uploadId=X",
            "DELETE ?uploadId=X",
        ],
        "neither the refused part nor a completion reached the store"
    );
}

/// The fake refuses a completion whose non-final part is below the minimum,
/// as GCS does, when a client skips the local sequence check.
#[tokio::test]
async fn fake_refuses_a_short_non_final_part_at_completion() {
    let fake = fake().await;
    let store = store(&fake);
    use object_store::ObjectStoreExt as _;
    let path = object_store::path::Path::from("mp/raw-short");

    let mut upload = store.store.put_multipart(&path).await.expect("open");
    upload
        .put_part(filled(1024, 1).into())
        .await
        .expect("part 1");
    upload
        .put_part(filled(1024, 2).into())
        .await
        .expect("part 2");
    let completed = upload.complete().await;

    let error = format!("{:?}", completed.expect_err("a short non-final part"));
    assert!(error.contains("EntityTooSmall"), "{error}");
    assert_eq!(fake.data_of("mp/raw-short"), None);
    assert_eq!(
        fake.open_uploads(),
        1,
        "a refused completion leaves the upload open"
    );
}

/// The fake's XML multipart answers on the wire, each refusal publishing
/// nothing, and the completed object's headers, body and JSON resource.
#[tokio::test]
async fn fake_multipart_answers_on_the_wire() {
    let fake = fake().await;
    let client = reqwest::Client::new();
    let url = format!("{}/{BUCKET}/mp/wire", fake.endpoint());
    let code_of = |body: &str| {
        body.split_once("<Code>")
            .and_then(|(_, rest)| rest.split_once("</Code>"))
            .map(|(code, _)| code.to_string())
    };

    let initiated = client
        .post(format!("{url}?uploads"))
        .send()
        .await
        .expect("initiate")
        .text()
        .await
        .expect("body");
    let id = initiated
        .split_once("<UploadId>")
        .and_then(|(_, rest)| rest.split_once("</UploadId>"))
        .map(|(id, _)| id.to_string())
        .expect("an UploadId");

    let refused = client
        .put(format!("{url}?partNumber=0&uploadId={id}"))
        .body("x")
        .send()
        .await
        .expect("part 0");
    assert_eq!(refused.status(), reqwest::StatusCode::BAD_REQUEST);
    assert_eq!(
        code_of(&refused.text().await.expect("body")).as_deref(),
        Some("InvalidArgument")
    );
    let unknown = client
        .put(format!("{url}?partNumber=1&uploadId=other"))
        .body("x")
        .send()
        .await
        .expect("unknown upload");
    assert_eq!(unknown.status(), reqwest::StatusCode::NOT_FOUND);
    assert_eq!(
        code_of(&unknown.text().await.expect("body")).as_deref(),
        Some("NoSuchUpload")
    );

    let other_method = client
        .get(format!("{url}?uploadId={id}"))
        .send()
        .await
        .expect("get with an upload id");
    assert_eq!(other_method.status(), reqwest::StatusCode::NOT_IMPLEMENTED);
    let replaced = client
        .put(format!("{url}?partNumber=2&uploadId={id}"))
        .body("replaced below")
        .send()
        .await
        .expect("part 2");
    assert_eq!(replaced.status(), reqwest::StatusCode::OK);

    let mut etags = Vec::new();
    for (number, data) in [(1, "first"), (2, "second")] {
        let part = client
            .put(format!("{url}?partNumber={number}&uploadId={id}"))
            .body(data)
            .send()
            .await
            .expect("part");
        assert_eq!(part.status(), reqwest::StatusCode::OK);
        let etag = part.headers()["etag"].to_str().expect("ascii").to_string();
        assert_eq!(
            etag,
            format!("\"{}\"", fake_hex(&fake_md5(data.as_bytes())))
        );
        etags.push(etag);
    }
    let body = |parts: &[(u32, &str)]| {
        let mut xml = String::from("<CompleteMultipartUpload>");
        for (number, etag) in parts {
            let etag = etag.replace('"', "&quot;");
            xml.push_str(&format!(
                "<Part><ETag>{etag}</ETag><PartNumber>{number}</PartNumber></Part>"
            ));
        }
        xml.push_str("</CompleteMultipartUpload>");
        xml
    };
    let complete = |xml: String| client.post(format!("{url}?uploadId={id}")).body(xml).send();
    for (xml, status, code) in [
        ("<NotIt/>".to_string(), 400, "MalformedXML"),
        (body(&[]), 400, "InvalidPartOrder"),
        (
            body(&[(2, &etags[1]), (1, &etags[0])]),
            400,
            "InvalidPartOrder",
        ),
        (body(&[(1, &etags[1])]), 400, "NoSuchPart"),
        (body(&[(3, &etags[0])]), 400, "NoSuchPart"),
        (
            body(&[(1, &etags[0]), (2, &etags[1])]),
            400,
            "EntityTooSmall",
        ),
    ] {
        let response = complete(xml).await.expect("complete");
        assert_eq!(response.status().as_u16(), status);
        assert_eq!(
            code_of(&response.text().await.expect("body")).as_deref(),
            Some(code)
        );
        assert_eq!(fake.data_of("mp/wire"), None, "{code} publishes nothing");
        assert_eq!(fake.open_uploads(), 1, "{code} leaves the upload open");
    }

    let done = complete(body(&[(2, &etags[1])])).await.expect("complete");
    assert_eq!(done.status(), reqwest::StatusCode::OK);
    let headers = done.headers().clone();
    let generation = fake.generation_of("mp/wire").expect("published");
    assert_eq!(
        headers["x-goog-generation"],
        generation.to_string().as_str()
    );
    assert_eq!(headers["x-goog-metageneration"], "1");
    assert_eq!(headers["x-goog-stored-content-length"], "6");
    assert!(headers.get("etag").is_none(), "{headers:?}");
    assert!(
        headers["x-goog-hash"]
            .to_str()
            .expect("ascii")
            .starts_with("crc32c="),
        "{headers:?}"
    );
    let etag = fake.etag_of("mp/wire").expect("etag");
    let digest = fake_hex(&fake_md5(&fake_md5(b"second")));
    assert_eq!(etag, format!("\"{digest}-1\""));
    let text = done.text().await.expect("body");
    assert!(
        text.contains(&format!("<ETag>{}</ETag>", etag.replace('"', "&quot;"))),
        "{text}"
    );
    assert_eq!(fake.data_of("mp/wire").as_deref(), Some(&b"second"[..]));
    assert_eq!(fake.open_uploads(), 0);

    let listed: serde_json::Value = client
        .get(format!(
            "{}/storage/v1/b/{BUCKET}/o?prefix=mp/",
            fake.endpoint()
        ))
        .send()
        .await
        .expect("list")
        .json()
        .await
        .expect("json");
    let item = &listed["items"][0];
    assert_eq!(item["name"], "mp/wire");
    assert!(item.get("md5Hash").is_none(), "{item}");
    assert!(item.get("componentCount").is_none(), "{item}");

    let reopened = client
        .post(format!("{url}?uploads"))
        .send()
        .await
        .expect("initiate")
        .text()
        .await
        .expect("body");
    let id = reopened
        .split_once("<UploadId>")
        .and_then(|(_, rest)| rest.split_once("</UploadId>"))
        .map(|(id, _)| id.to_string())
        .expect("an UploadId");
    let aborted = client
        .delete(format!("{url}?uploadId={id}"))
        .send()
        .await
        .expect("abort");
    assert_eq!(aborted.status(), reqwest::StatusCode::NO_CONTENT);
    let again = client
        .delete(format!("{url}?uploadId={id}"))
        .send()
        .await
        .expect("abort again");
    assert_eq!(again.status(), reqwest::StatusCode::NOT_FOUND);
    assert_eq!(fake.data_of("mp/wire").as_deref(), Some(&b"second"[..]));
}

/// A listing over an object an XML multipart upload completed fails, since
/// its item carries neither `md5Hash` nor `componentCount` and the listing
/// cannot know the ETag `head` reports. This pins the open gap the module
/// doc names, against the fake's model of GCS.
#[tokio::test]
async fn listing_over_a_multipart_object_fails_the_call() {
    let fake = fake().await;
    let store = store(&fake);
    let mut upload = store.put_multipart("mp/listed").await.expect("open");
    upload
        .put_part(Bytes::from_static(b"only part"), None)
        .await
        .expect("part");
    upload.complete().await.expect("complete");

    let listed = store.list("mp/", None).await;
    match listed {
        Err(StoreError::Permanent(message)) => {
            assert!(message.contains("componentCount"), "{message}");
        }
        other => panic!("expected the listing to refuse the item, got {other:?}"),
    }
}

#[test]
fn config_refuses_test_only_settings_without_a_base_url() {
    let mut http = GcsConfig::new("b");
    http.allow_http = true;
    let mut unsigned = GcsConfig::new("b");
    unsigned.skip_signature = true;
    let mut no_page = GcsConfig::new("b");
    no_page.list_page_size = 0;
    for config in [GcsConfig::new(""), http, unsigned, no_page] {
        assert!(
            matches!(config.validate(), Err(StoreError::Permanent(_))),
            "{config:?}"
        );
    }
    let defaults = GcsConfig::new("b");
    assert!(defaults.validate().is_ok());
    assert_eq!(defaults.request_timeout, std::time::Duration::from_secs(20));
    assert_eq!(defaults.connect_timeout, std::time::Duration::from_secs(3));
}

#[test]
fn the_store_authority_is_the_base_urls_host_and_port() {
    let authority = |url| store_authority(url).expect("an authority");
    assert_eq!(authority(None), "storage.googleapis.com");
    assert_eq!(authority(Some("http://127.0.0.1:4443")), "127.0.0.1:4443");
    assert_eq!(
        authority(Some("https://gcs.example:8443/base?x@y#z")),
        "gcs.example:8443"
    );
    assert!(matches!(
        store_authority(Some("http:///path")),
        Err(StoreError::Permanent(_))
    ));
}

#[test]
fn a_base_url_with_userinfo_is_refused_without_echoing_it() {
    for url in [
        "https://user:hunter2@gcs.example:8443/base",
        "https://hunter2@gcs.example",
    ] {
        match store_authority(Some(url)) {
            Err(StoreError::Permanent(message)) => {
                assert!(message.contains("userinfo"), "{message}");
                assert!(!message.contains("hunter2"), "{message}");
            }
            other => panic!("{url}: {other:?}"),
        }
        let mut config = GcsConfig::new("b");
        config.base_url = Some(url.to_string());
        match GcsStore::new(config) {
            Err(StoreError::Permanent(message)) => assert!(!message.contains("hunter2")),
            other => panic!("{url}: {other:?}"),
        }
    }
}

#[test]
fn generations_are_positive_int64_decimals() {
    for token in ["1", "1790000000000001", "9223372036854775807"] {
        assert!(is_generation(token), "{token:?}");
    }
    for token in [
        "",
        "0",
        "00",
        "012",
        "abc",
        "+1",
        "-1",
        " 1",
        "1 ",
        "9223372036854775808",
    ] {
        assert!(!is_generation(token), "{token:?}");
    }
}

/// The GCS client sends its credential requests through the same connector;
/// a request to any host but the store's is neither an attempt nor a reading
/// of the store's clock.
#[tokio::test]
async fn requests_to_another_host_are_not_store_attempts() {
    let store_fake = fake().await;
    let token_endpoint = FakeGcs::start("token").await.expect("bind");
    token_endpoint.set_date_unix_secs(1_000_000_000);
    let metrics = Arc::new(StoreMetrics::default());
    let store_time = Arc::new(ObservedStoreTime::default());
    let authority = store_authority(Some(store_fake.endpoint())).expect("authority");
    let client = S3HttpConnector::new(Arc::clone(&metrics), Arc::clone(&store_time))
        .only_for_authority(authority)
        .connect(&ClientOptions::new().with_allow_http(true))
        .expect("client");
    let request = |url: String| {
        axum::http::Request::builder()
            .uri(url)
            .body(HttpRequestBody::from(Bytes::new()))
            .expect("request")
    };

    let tally = RequestTally::new();
    tally
        .scope(connector::scope(StoreOp::Get, async {
            let elsewhere = client
                .execute(request(format!("{}/token/k", token_endpoint.endpoint())))
                .await;
            assert!(elsewhere.is_ok(), "{elsewhere:?}");
            assert_eq!(metrics.snapshot().op(StoreOp::Get).attempts, 0);
            assert_eq!(tally.requests(), 0, "nor a tallied request");
            assert_eq!(store_time.latest(), None);

            let to_store = client
                .execute(request(format!("{}/{BUCKET}/k", store_fake.endpoint())))
                .await;
            assert!(to_store.is_ok(), "{to_store:?}");
        }))
        .await;

    assert_eq!(token_endpoint.requests().len(), 1);
    assert_eq!(store_fake.requests().len(), 1);
    assert_eq!(metrics.snapshot().op(StoreOp::Get).attempts, 1);
    assert_eq!(tally.requests(), 1);
    assert_eq!(store_time.latest(), Some(store_fake.date_unix_ns()));
}

/// A read fills the caller's request tally (ADR-5171 decision 1): one request
/// for a full, bounded or suffix read on any of the three read methods, and
/// one more when the first attempt is answered 503 and retried.
#[tokio::test]
async fn a_get_fills_the_request_tally() {
    let fake = fake().await;
    let metrics = Arc::new(StoreMetrics::default());
    let store = GcsStore::with_metrics(fake.config(), Arc::clone(&metrics)).expect("store");
    fake.insert_object("t/k", &b"0123456789"[..]);
    let (_, pin) = store.pin_of("t/k").await.expect("pin_of");
    let get_attempts = || metrics.snapshot().op(StoreOp::Get).attempts;

    for range in [GetRange::Full, GetRange::Range(2, 5), GetRange::Suffix(3)] {
        fake.clear_requests();
        let attempts_before = get_attempts();
        let tally = RequestTally::new();
        tally.scope(store.get("t/k", range)).await.expect("get");
        assert_eq!(tally.requests(), 1, "{range:?}");
        assert_eq!(fake.requests().len(), 1, "{range:?}");
        assert_eq!(get_attempts() - attempts_before, 1, "{range:?}");
    }

    fake.clear_requests();
    let with_pin = RequestTally::new();
    with_pin
        .scope(store.get_with_pin("t/k", GetRange::Full))
        .await
        .expect("get_with_pin");
    assert_eq!(with_pin.requests(), 1);
    let pinned = RequestTally::new();
    pinned
        .scope(store.get_pinned("t/k", GetRange::Full, &pin))
        .await
        .expect("get_pinned");
    assert_eq!(pinned.requests(), 1);
    assert_eq!(fake.requests().len(), 2);

    fake.clear_requests();
    fake.fail_next(503, 1);
    let attempts_before = get_attempts();
    let retried = RequestTally::new();
    retried
        .scope(store.get("t/k", GetRange::Full))
        .await
        .expect("one 503 is retried");
    assert_eq!(retried.requests(), 2, "the 503 and the retry");
    assert_eq!(fake.requests().len(), 2);
    assert_eq!(get_attempts() - attempts_before, 2);
}

fn paged_store(fake: &FakeGcs, page_size: usize) -> GcsStore {
    let mut config = fake.config();
    config.list_page_size = page_size;
    GcsStore::new(config).expect("store")
}

#[tokio::test]
async fn listing_reports_xml_illegal_and_unaddressable_names_without_failing_the_page() {
    let fake = fake().await;
    let store = paged_store(&fake, 2);
    let xml_illegal = "x/b\u{1}";
    let unaddressable_name = "x/c//d";
    assert!(!crate::is_addressable_key(xml_illegal));
    assert!(!crate::is_addressable_key(unaddressable_name));
    for key in ["x/a", xml_illegal, "x/c", unaddressable_name, "x/e", "x/f"] {
        fake.insert_object(key, Bytes::from_static(b"v"));
    }

    let (keys, unaddressable, per_call) = list_counting_requests(&store, &fake, "x/").await;

    assert_eq!(keys, ["x/a", "x/c", "x/e", "x/f"]);
    assert_eq!(unaddressable, [xml_illegal, unaddressable_name]);
    // Each resumed response holds the start name and one more, which ends the
    // call: five calls of one request each, never a second request per call.
    assert_eq!(per_call, [1, 1, 1, 1, 1]);
    let requests = fake.requests();
    assert!(
        requests
            .iter()
            .all(|r| r.query_param("list-type").is_none()),
        "no S3-style listing: {requests:?}"
    );
}

/// Follows `list` to the end, returning the keys and the unaddressable names
/// in the order the pages reported them, and the `objects.list` requests each
/// call sent.
async fn list_counting_requests(
    store: &GcsStore,
    fake: &FakeGcs,
    prefix: &str,
) -> (Vec<String>, Vec<String>, Vec<usize>) {
    let mut keys = Vec::new();
    let mut unaddressable = Vec::new();
    let mut per_call = Vec::new();
    let mut page_token = None;
    let mut sent = 0;
    loop {
        let page = store.list(prefix, page_token).await.expect("list page");
        let total = fake.requests().into_iter().filter(is_list_request).count();
        per_call.push(total - sent);
        sent = total;
        keys.extend(page.objects.into_iter().map(|o| o.key));
        unaddressable.extend(page.unaddressable.into_iter().map(|u| u.key));
        match page.next {
            Some(next) => page_token = Some(next),
            None => break,
        }
    }
    (keys, unaddressable, per_call)
}

/// Ten names at three a page: the first call returns three names, each later
/// one two (its response's other name is the inclusive start name), so the
/// drain is five calls of one request each, five requests in all.
#[tokio::test]
async fn a_resumed_call_returns_a_short_page_rather_than_a_second_request() {
    let fake = fake().await;
    let store = paged_store(&fake, 3);
    let names: Vec<String> = ('a'..='j').map(|c| format!("n/{c}")).collect();
    for name in &names {
        fake.insert_object(name, Bytes::from_static(b"v"));
    }

    let mut pages = Vec::new();
    let mut per_call = Vec::new();
    let mut page_token = None;
    loop {
        fake.clear_requests();
        let page = store.list("n/", page_token).await.expect("list page");
        per_call.push(fake.requests().into_iter().filter(is_list_request).count());
        pages.push(
            page.objects
                .iter()
                .map(|o| o.key.trim_start_matches("n/").to_string())
                .collect::<String>(),
        );
        match page.next {
            Some(next) => page_token = Some(next),
            None => break,
        }
    }

    assert_eq!(pages, ["abc", "de", "fg", "hi", "j"]);
    assert_eq!(per_call, [1, 1, 1, 1, 1]);
}

#[tokio::test]
async fn list_after_skips_the_start_key() {
    let fake = fake().await;
    let store = paged_store(&fake, 2);
    for key in ["s/a", "s/b", "s/c", "s/d"] {
        fake.insert_object(key, Bytes::from_static(b"v"));
    }

    let page = store
        .list_after("s/", Some("s/b"), None)
        .await
        .expect("list_after");

    // The one response holds `s/b` (startOffset is inclusive) and `s/c`; the
    // call returns `s/c` alone rather than sending a second request.
    let keys: Vec<_> = page.objects.iter().map(|o| o.key.as_str()).collect();
    assert_eq!(keys, ["s/c"]);
    assert_eq!(page.next, Some(PageToken("s/c".to_string())));
    let lists: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(is_list_request)
        .collect();
    assert_eq!(lists.len(), 1, "{lists:?}");
    assert_eq!(lists[0].query_param("startOffset"), Some("s/b"));
    assert_eq!(lists[0].query_param("pageToken"), None);

    let rest = store
        .list_after("s/", Some("s/b"), page.next)
        .await
        .expect("list_after");
    let keys: Vec<_> = rest.objects.iter().map(|o| o.key.as_str()).collect();
    assert_eq!(keys, ["s/d"]);
    assert_eq!(rest.next, None);
}

#[tokio::test]
async fn listing_sends_the_page_size_and_the_prefix_unsigned() {
    let fake = fake().await;
    let store = paged_store(&fake, 3);
    // Three entries a page: the first ends at `d/c`, the second holds `d/d`.
    for key in ["d/a", "d/b", "d/c", "d/d"] {
        fake.insert_object(key, Bytes::from_static(b"v"));
    }

    let page = store.list("d/", None).await.expect("list");
    let direct: Vec<_> = page.objects.iter().map(|o| o.key.as_str()).collect();
    assert_eq!(direct, ["d/a", "d/b", "d/c"]);
    let rest = store
        .list_after("d/", Some("d/c"), None)
        .await
        .expect("list_after");
    let after: Vec<_> = rest.objects.iter().map(|o| o.key.as_str()).collect();
    assert_eq!(after, ["d/d"]);

    let lists: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(is_list_request)
        .collect();
    assert_eq!(lists.len(), 2, "{lists:?}");
    for list in &lists {
        assert_eq!(list.query_param("maxResults"), Some("3"));
        assert_eq!(list.query_param("prefix"), Some("d/"));
        assert_eq!(
            list.header("authorization"),
            None,
            "skip_signature lists unsigned"
        );
    }
}

/// At page size 1 a resumed first response holds only the inclusive start
/// name, so the call follows `nextPageToken` and the second request must
/// carry it as `pageToken`.
#[tokio::test]
async fn resumed_listing_follows_the_page_token_on_the_second_request() {
    let fake = fake().await;
    let store = paged_store(&fake, 1);
    for key in ["t/a", "t/b", "t/c"] {
        fake.insert_object(key, Bytes::from_static(b"v"));
    }

    let page = store.list_after("t/", Some("t/a"), None).await;

    let lists: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(is_list_request)
        .collect();
    assert_eq!(lists.len(), 2, "{lists:?}");
    assert_eq!(lists[0].query_param("pageToken"), None);
    let token = fake.page_token_for("t/a");
    assert_eq!(lists[1].query_param("pageToken"), Some(token.as_str()));
    let page = page.expect("list_after");
    let keys: Vec<_> = page.objects.iter().map(|o| o.key.as_str()).collect();
    assert_eq!(keys, ["t/b"]);
    assert_eq!(page.next, Some(PageToken("t/b".to_string())));
}

/// `list_delimited` drains every response regardless of the store's
/// configured page size, so it asks for the wire maximum rather than the
/// configured one (ADR-3456 decision 1).
#[tokio::test]
async fn delimited_listing_sends_the_wire_maximum_not_the_page_size() {
    let fake = fake().await;
    let store = paged_store(&fake, 2);
    for key in ["d/a", "d/b", "d/sub/x"] {
        fake.insert_object(key, Bytes::from_static(b"v"));
    }

    let delimited = store.list_delimited("d/").await.expect("delimited");
    let direct: Vec<_> = delimited.objects.iter().map(|o| o.key.as_str()).collect();
    assert_eq!(direct, ["d/a", "d/b"]);
    assert_eq!(delimited.common_prefixes, ["d/sub/"]);

    let lists: Vec<_> = fake
        .requests()
        .into_iter()
        .filter(is_list_request)
        .collect();
    assert_eq!(lists.len(), 1, "{lists:?}");
    assert_eq!(lists[0].query_param("maxResults"), Some("1000"));
    assert_eq!(lists[0].query_param("delimiter"), Some("/"));
}

#[tokio::test]
async fn cas_rejects_a_non_generation_token_before_any_request() {
    let fake = fake().await;
    let store = store(&fake);
    store
        .put("cas/t", Bytes::from_static(b"v1"), PutOptions::default())
        .await
        .expect("overwrite");
    fake.clear_requests();

    for token in [
        "0",
        "00",
        "012",
        "",
        "abc",
        "+1",
        "-1",
        " 1",
        "9223372036854775808",
    ] {
        let refused = store
            .put(
                "cas/t",
                Bytes::from_static(b"v2"),
                cas(&Version(token.to_string())),
            )
            .await;
        assert!(
            fake.requests().is_empty(),
            "{token:?}: {:?}",
            fake.requests()
        );
        assert!(
            matches!(refused, Err(StoreError::Permanent(_))),
            "{token:?}: {refused:?}"
        );
    }
    assert_eq!(fake.data_of("cas/t").as_deref(), Some(&b"v1"[..]));
}

#[tokio::test]
async fn pinned_read_ordering() {
    let fake = fake().await;
    let store = store(&fake);
    let bytes = Bytes::from_static(b"pinned");

    let absent = Pin::from_store("\"0123456789abcdef0123456789abcdef\"", Some("1".into()));
    let read = store.get_pinned("o/absent", GetRange::Full, &absent).await;
    assert!(
        matches!(read, Err(StoreError::NotFound)),
        "absent key with a pin: {read:?}"
    );

    store
        .put("o/k", bytes.clone(), PutOptions::default())
        .await
        .expect("put");
    let (_, live) = store.pin_of("o/k").await.expect("pin_of");
    let wrong_etag = Pin::from_store("\"0123456789abcdef0123456789abcdef\"", live.version.clone());
    let read = store.get_pinned("o/k", GetRange::Full, &wrong_etag).await;
    assert!(
        matches!(read, Err(StoreError::PreconditionFailed)),
        "live generation, wrong ETag: {read:?}"
    );

    let read = store
        .get_pinned("o/k", GetRange::Full, &live)
        .await
        .expect("live generation, its own ETag");
    assert_eq!(read.outcome.data, bytes);

    // Identical bytes keep the ETag, so only the generation is stale.
    store
        .put("o/k", bytes.clone(), PutOptions::default())
        .await
        .expect("identical rewrite");
    let (_, replaced) = store.pin_of("o/k").await.expect("pin_of");
    assert_eq!(replaced.etag, live.etag);
    assert_ne!(replaced.version, live.version);
    let read = store.get_pinned("o/k", GetRange::Full, &live).await;
    assert!(
        matches!(read, Err(StoreError::NotFound)),
        "replaced generation, its stale ETag: {read:?}"
    );

    // Different bytes move the ETag too: the old pin's generation and its ETag
    // are both stale, and the generation is decided first.
    store
        .put(
            "o/k",
            Bytes::from_static(b"other bytes"),
            PutOptions::default(),
        )
        .await
        .expect("rewrite with other bytes");
    let (_, rewritten) = store.pin_of("o/k").await.expect("pin_of");
    assert_ne!(rewritten.etag, replaced.etag);
    let read = store.get_pinned("o/k", GetRange::Full, &replaced).await;
    assert!(
        matches!(read, Err(StoreError::NotFound)),
        "replaced generation, a different stale ETag: {read:?}"
    );
}
