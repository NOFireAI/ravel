//! The probe client on the wire, against [`FakeGcs`] and an S3 endpoint that
//! answers from a script.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};

use object_store::CredentialProvider;
use object_store::gcp::{GcpCredential, GoogleCloudStorageBuilder};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, Semaphore, mpsc, watch};

use super::*;
use crate::gcs::fake::{FakeGcs, ScriptedAnswer};
use crate::s3::S3AuthMode;

const KEY: &str = "probe/r/0/r.00000000";

/// Counts its readings, so every stamp is known and differs from every other.
#[derive(Default)]
struct StepClock(AtomicU64);

impl MonotonicClock for StepClock {
    fn now_nanos(&self) -> u64 {
        self.0.fetch_add(1, Ordering::Relaxed)
    }
}

fn clock() -> Arc<dyn MonotonicClock> {
    Arc::new(StepClock::default())
}

fn s3_config(endpoint: &str) -> S3Config {
    S3Config {
        bucket: "b".into(),
        region: "us-east-1".into(),
        endpoint: Some(endpoint.into()),
        access_key_id: "test".into(),
        secret_access_key: "test".into(),
        allow_http: true,
        force_path_style: true,
        kms_key_id: None,
        session_token: None,
        credentials_file: None,
        auth: S3AuthMode::Static,
        instance_metadata_endpoint: None,
    }
}

fn s3_probe(endpoint: &str, request_timeout: Duration) -> CreateProbe {
    let http = S3HttpConfig {
        request_timeout,
        ..S3HttpConfig::default()
    };
    CreateProbe::s3(s3_config(endpoint), http, clock()).expect("probe builds")
}

/// A GCS probe for an endpoint that is not [`FakeGcs`].
fn gcs_probe(endpoint: &str) -> CreateProbe {
    let mut config = GcsConfig::new("b");
    config.base_url = Some(endpoint.into());
    config.allow_http = true;
    config.skip_signature = true;
    CreateProbe::gcs(config, clock()).expect("probe builds")
}

/// What the scripted endpoint does with a request it has read whole.
#[derive(Clone)]
enum Act {
    Answer(u16, &'static str, &'static [u8]),
    /// Close the connection.
    Close,
    /// Never answer.
    Hang,
}

/// An endpoint that reads each request whole and takes the next [`Act`]. The
/// requests it read, as `METHOD path`, come out of the receiver.
async fn scripted(acts: Vec<Act>) -> (String, mpsc::UnboundedReceiver<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let endpoint = format!("http://{}", listener.local_addr().expect("addr"));
    let acts = Arc::new(Mutex::new(VecDeque::from(acts)));
    let (seen, requests) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let (acts, seen) = (Arc::clone(&acts), seen.clone());
            tokio::spawn(async move {
                while let Some((head, got)) = read_head(&mut stream).await {
                    let len = content_length(&head);
                    let mut rest = vec![0; len - got.len()];
                    if stream.read_exact(&mut rest).await.is_err() {
                        return;
                    }
                    let line: Vec<&str> = head.split(' ').take(2).collect();
                    let _ = seen.send(decoded(&line.join(" ")));
                    // One more request than the script has is answered 501.
                    let act = acts.lock().pop_front().unwrap_or(Act::Answer(501, "", b""));
                    match act {
                        Act::Answer(status, headers, body) => {
                            let head = format!(
                                "HTTP/1.1 {status} X\r\ncontent-length: {}\r\n{headers}\r\n",
                                body.len()
                            );
                            let _ = stream.write_all(head.as_bytes()).await;
                            let _ = stream.write_all(body).await;
                        }
                        Act::Close => return,
                        Act::Hang => std::future::pending().await,
                    }
                }
            });
        }
    });
    (endpoint, requests)
}

/// GCS object paths arrive with the separators of the key encoded.
fn decoded(line: &str) -> String {
    line.replace("%2F", "/").replace("%2E", ".")
}

/// One request head and what arrived of its body with it.
async fn read_head(stream: &mut TcpStream) -> Option<(String, Vec<u8>)> {
    let mut buf = Vec::new();
    loop {
        if let Some(at) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            let rest = buf.split_off(at + 4);
            return Some((String::from_utf8_lossy(&buf).into_owned(), rest));
        }
        if stream.read_buf(&mut buf).await.ok()? == 0 {
            return None;
        }
    }
}

fn header<'a>(head: &'a str, name: &str) -> Option<&'a str> {
    head.lines().find_map(|line| {
        let (n, value) = line.split_once(':')?;
        n.eq_ignore_ascii_case(name).then(|| value.trim())
    })
}

fn content_length(head: &str) -> usize {
    header(head, "content-length").map_or(0, |v| v.parse().expect("a number"))
}

/// Every request the endpoint has read so far.
fn drain(requests: &mut mpsc::UnboundedReceiver<String>) -> Vec<String> {
    std::iter::from_fn(|| requests.try_recv().ok()).collect()
}

const LONG: Duration = Duration::from_secs(20);

/// Each answer is reported as the wire gave it, a 409 apart from a 412, and
/// each call is one request: no retry of the 500, no HEAD after the conflict.
#[tokio::test]
async fn an_s3_create_is_one_request_and_keeps_its_status() {
    let refused = b"<Error><Code>X</Code></Error>";
    for (status, body) in [
        (200, &b""[..]),
        (409, refused),
        (412, refused),
        (500, refused),
        (503, refused),
        (403, refused),
    ] {
        let (endpoint, mut requests) =
            scripted(vec![Act::Answer(status, "etag: \"e\"\r\n", body)]).await;
        let probe = s3_probe(&endpoint, LONG);
        let answer = probe.create(KEY, Bytes::from_static(b"x"), None).await;
        assert_eq!(answer.result, CreateResult::Status(status));
        assert_eq!(answer.result.is_created(), status == 200);
        // Reading 0 is the call's own; the request took the next two.
        assert_eq!((answer.sent_nanos, answer.ended_nanos), (1, 2));
        assert_eq!(drain(&mut requests), [format!("PUT /b/{KEY}")], "{status}");
    }
}

#[tokio::test]
async fn a_gcs_create_is_one_request_and_keeps_its_status() {
    let fake = FakeGcs::start("b").await.expect("fake GCS starts");
    // This configuration asks for two retries; the probe sends none.
    let probe = CreateProbe::gcs(fake.config(), clock()).expect("probe builds");
    for status in [409, 412, 500, 503] {
        fake.clear_requests();
        fake.script_next_matching("PUT", KEY, 1, ScriptedAnswer::Fail(status));
        let answer = probe.create(KEY, Bytes::from_static(b"x"), None).await;
        assert_eq!(answer.result, CreateResult::Status(status));
        let requests = fake.requests();
        assert_eq!(requests.len(), 1, "{status}: {requests:?}");
        assert_eq!(requests[0].header("x-goog-if-generation-match"), Some("0"));
        assert_eq!(fake.data_of(KEY), None);
    }
    for status in [200, 412] {
        let answer = probe.create(KEY, Bytes::from_static(b"x"), None).await;
        assert_eq!(answer.result, CreateResult::Status(status));
    }
}

/// A request that hangs ends with the configured timeout, after one request.
#[tokio::test]
async fn a_timeout_is_one_request() {
    let short = Duration::from_millis(50);
    let fake = FakeGcs::start("b").await.expect("fake GCS starts");
    let mut config = fake.config();
    config.request_timeout = short;
    let gcs = CreateProbe::gcs(config, clock()).expect("probe builds");
    let held = fake.hold_until_released("PUT", KEY);
    let answer = gcs.create(KEY, Bytes::from_static(b"x"), None).await;
    assert_failed(&answer, FailureKind::Timeout);
    assert!(held.has_arrived());
    assert_eq!(fake.requests().len(), 1);

    let (endpoint, mut requests) = scripted(vec![Act::Hang]).await;
    let s3 = s3_probe(&endpoint, short);
    let answer = s3.create(KEY, Bytes::from_static(b"x"), None).await;
    assert_failed(&answer, FailureKind::Timeout);
    assert_eq!(drain(&mut requests).len(), 1);
}

#[track_caller]
fn assert_failed(answer: &CreateAnswer, want: FailureKind) {
    match &answer.result {
        CreateResult::Failed { kind, detail } => {
            assert_eq!(*kind, want, "{detail}");
            assert!(
                !detail.contains("127.0.0.1:"),
                "the URL is left out: {detail}"
            );
        }
        other => panic!("expected {want:?}, got {other:?}"),
    }
}

#[tokio::test]
async fn a_closed_connection_is_dropped_and_a_refused_one_is_connect() {
    let (endpoint, mut requests) = scripted(vec![Act::Close]).await;
    let answer = s3_probe(&endpoint, LONG)
        .create(KEY, Bytes::from_static(b"x"), None)
        .await;
    assert_failed(&answer, FailureKind::Dropped);
    assert_eq!(drain(&mut requests).len(), 1);

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let endpoint = format!("http://{}", listener.local_addr().expect("addr"));
    drop(listener);
    let answer = s3_probe(&endpoint, LONG)
        .create(KEY, Bytes::from_static(b"x"), None)
        .await;
    match answer.result {
        CreateResult::Failed { kind, .. } => assert_eq!(kind, FailureKind::Connect),
        other => panic!("expected a failure, got {other:?}"),
    }
}

/// The lookup never ends, so the client gives up with no connection.
#[tokio::test]
async fn a_connect_timeout_is_connect_and_not_a_timeout() {
    struct NeverResolves;
    impl reqwest::dns::Resolve for NeverResolves {
        fn resolve(&self, _: reqwest::dns::Name) -> reqwest::dns::Resolving {
            Box::pin(std::future::pending())
        }
    }
    let client = reqwest::Client::builder()
        .no_proxy()
        .dns_resolver(Arc::new(NeverResolves))
        .connect_timeout(Duration::from_millis(10))
        .build()
        .expect("client builds");
    let e = client
        .put("http://store.invalid/b/k")
        .send()
        .await
        .expect_err("no connection");
    assert!(e.is_timeout() && e.is_connect(), "{e:?}");
    assert_eq!(failure_kind(&e), FailureKind::Connect);
}

/// A followed redirect would be a second request.
#[tokio::test]
async fn a_redirect_is_an_answer_and_is_not_followed() {
    for probe in [|e: &str| s3_probe(e, LONG), gcs_probe] {
        let moved = Act::Answer(307, "location: /b/elsewhere\r\n", b"");
        let (endpoint, mut requests) = scripted(vec![moved]).await;
        let answer = probe(&endpoint)
            .create(KEY, Bytes::from_static(b"x"), None)
            .await;
        assert_eq!(answer.result, CreateResult::Status(307));
        assert_eq!(drain(&mut requests), [format!("PUT /b/{KEY}")]);
    }
}

/// A caller learns of the hand-over while the store holds the request, and is
/// given the stamp of the later answer.
#[tokio::test]
async fn the_hand_over_is_told_while_the_request_is_open() {
    let fake = FakeGcs::start("b").await.expect("fake GCS starts");
    let probe = CreateProbe::gcs(fake.config(), clock()).expect("probe builds");
    let held = fake.hold_until_released("PUT", KEY);
    let (tell, mut told) = oneshot::channel();
    let create = tokio::spawn(async move {
        probe
            .create(KEY, Bytes::from_static(b"x"), Some(tell))
            .await
    });
    held.arrived().await;
    let sent = told.try_recv().expect("told while the request is open");
    assert!(!create.is_finished());
    held.release();
    let answer = create.await.expect("join");
    assert_eq!(answer.result, CreateResult::Status(200));
    assert_eq!(sent, answer.sent_nanos);
}

/// A credential the test gives out, as a token that has to be fetched.
#[derive(Debug)]
struct HeldToken {
    asked: Notify,
    given: Semaphore,
}

#[async_trait]
impl CredentialProvider for HeldToken {
    type Credential = GcpCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<GcpCredential>> {
        self.asked.notify_one();
        match self.given.acquire().await {
            Ok(_) => Ok(Arc::new(GcpCredential {
                bearer: "token".into(),
            })),
            Err(closed) => Err(object_store::Error::Generic {
                store: "GCS",
                source: closed.into(),
            }),
        }
    }
}

/// A create that waits for its access token has handed nothing over, and one
/// that gets no token never does.
#[tokio::test]
async fn nothing_is_handed_over_while_a_token_is_fetched() {
    let fake = FakeGcs::start("b").await.expect("fake GCS starts");
    let token = Arc::new(HeldToken {
        asked: Notify::new(),
        given: Semaphore::new(0),
    });
    let clock = clock();
    let connector = ProbeConnector {
        store: store_client(&S3HttpConfig::default(), true).expect("client builds"),
        store_authority: Some(gcs::store_authority(Some(fake.endpoint())).expect("a host")),
        clock: Arc::clone(&clock),
    };
    let store = GoogleCloudStorageBuilder::new()
        .with_bucket_name("b")
        .with_base_url(fake.endpoint())
        .with_client_options(ClientOptions::new().with_allow_http(true))
        .with_retry(no_retry())
        .with_credentials(Arc::clone(&token) as _)
        .with_http_connector(connector)
        .build()
        .expect("client builds");
    let probe = Arc::new(CreateProbe {
        store: Arc::new(store),
        clock,
        request_timeout: LONG,
    });
    let start = || {
        let (tell, told) = oneshot::channel();
        let probe = Arc::clone(&probe);
        let create = tokio::spawn(async move {
            probe
                .create(KEY, Bytes::from_static(b"x"), Some(tell))
                .await
        });
        (create, told)
    };

    let (create, mut told) = start();
    token.asked.notified().await;
    assert_eq!(told.try_recv(), Err(oneshot::error::TryRecvError::Empty));
    assert!(fake.requests().is_empty());
    token.given.add_permits(1);
    let answer = create.await.expect("join");
    assert_eq!(answer.result, CreateResult::Status(200));
    assert_eq!(told.await, Ok(answer.sent_nanos));

    fake.clear_requests();
    token.given.close();
    let (create, told) = start();
    let answer = create.await.expect("join");
    assert!(told.await.is_err(), "no request, so no hand-over");
    assert!(
        matches!(
            answer.result,
            CreateResult::Failed {
                kind: FailureKind::NotSent,
                ..
            }
        ),
        "{answer:?}"
    );
    assert!(fake.requests().is_empty());
}

/// A key the client would rewrite is refused before a request, and the answer
/// says so.
#[tokio::test]
async fn an_unaddressable_name_sends_nothing() {
    let (endpoint, mut requests) = scripted(vec![]).await;
    let probe = s3_probe(&endpoint, LONG);
    let (tell, told) = oneshot::channel();
    let answer = probe
        .create("probe//x", Bytes::from_static(b"x"), Some(tell))
        .await;
    assert!(told.await.is_err(), "no request, so no hand-over");
    let CreateResult::Failed { kind, detail } = answer.result else {
        panic!("expected a failure");
    };
    assert_eq!(kind, FailureKind::NotSent);
    assert!(detail.starts_with("not sent: "), "{detail}");
    assert!(drain(&mut requests).is_empty());
}

#[tokio::test]
async fn a_read_tells_absent_same_other_and_failed_apart() {
    let fake = FakeGcs::start("b").await.expect("fake GCS starts");
    let probe = CreateProbe::gcs(fake.config(), clock()).expect("probe builds");
    let expected = Bytes::from_static(b"x");
    assert_eq!(probe.read(KEY, &expected).await, ReadAnswer::Absent);
    fake.insert_object(KEY, expected.clone());
    assert_eq!(probe.read(KEY, &expected).await, ReadAnswer::Same);
    fake.insert_object(KEY, Bytes::from_static(b"y"));
    assert_eq!(probe.read(KEY, &expected).await, ReadAnswer::Other);
    fake.clear_requests();
    fake.script_next_matching("GET", KEY, 1, ScriptedAnswer::Fail(503));
    let failed = probe.read(KEY, &expected).await;
    assert!(matches!(failed, ReadAnswer::Failed(_)), "{failed:?}");
    assert_eq!(fake.requests().len(), 1, "a read is not retried");

    // A bucket that is not there is not an absent object.
    let other = CreateProbe::gcs(fake.config_for_bucket("nope"), clock()).expect("probe builds");
    let failed = other.read(KEY, &expected).await;
    assert!(matches!(failed, ReadAnswer::Failed(_)), "{failed:?}");

    let (endpoint, mut requests) = scripted(vec![
        Act::Answer(404, "", b"<Error><Code>NoSuchKey</Code></Error>"),
        Act::Answer(
            200,
            "etag: \"e\"\r\nlast-modified: Wed, 21 Oct 2020 07:28:00 GMT\r\n",
            b"x",
        ),
    ])
    .await;
    let s3 = s3_probe(&endpoint, LONG);
    assert_eq!(s3.read(KEY, &expected).await, ReadAnswer::Absent);
    assert_eq!(s3.read(KEY, &expected).await, ReadAnswer::Same);
    assert_eq!(
        drain(&mut requests),
        [format!("GET /b/{KEY}"), format!("GET /b/{KEY}")]
    );
}

/// An endpoint for one create with a held tail: `received` is how many body
/// bytes are in, and the task gives the head and the body when all of them
/// are.
async fn counting() -> (
    String,
    watch::Receiver<usize>,
    tokio::task::JoinHandle<(String, Vec<u8>)>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let endpoint = format!("http://{}", listener.local_addr().expect("addr"));
    let (count, received) = watch::channel(0);
    let served = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.expect("accept");
        let (head, mut body) = read_head(&mut stream).await.expect("a request");
        let len = content_length(&head);
        count.send_replace(body.len());
        while body.len() < len {
            assert_ne!(stream.read_buf(&mut body).await.expect("read"), 0);
            count.send_replace(body.len());
        }
        stream
            .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\netag: \"e\"\r\n\r\n")
            .await
            .expect("answer");
        (head, body)
    });
    (endpoint, received, served)
}

/// The server has all of the body but the last 64 KiB before the release, and
/// the rest after it, in a transfer of the full length that is not chunked.
#[tokio::test]
async fn a_held_tail_reaches_the_wire_after_the_release() {
    let data: Bytes = (0..780_000u32).map(|n| (n % 251) as u8).collect();
    let before = data.len() - HELD_TAIL_BYTES;
    for probe in [|e: &str| s3_probe(e, LONG), gcs_probe] {
        let (endpoint, mut received, served) = counting().await;
        let probe = probe(&endpoint);
        let (release, released) = oneshot::channel();
        let (tell, mut told) = oneshot::channel();
        let create = tokio::spawn({
            let data = data.clone();
            async move {
                probe
                    .create_with_held_tail(KEY, data, released, Some(tell))
                    .await
            }
        });
        received
            .wait_for(|n| *n >= before)
            .await
            .expect("the endpoint is up");
        // Everything the client can do without the release, it does now.
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        assert_eq!(*received.borrow(), before);
        assert!(!create.is_finished());
        let sent = told.try_recv().expect("told before the release");
        release.send(()).expect("the create waits");
        let answer = create.await.expect("join");
        assert_eq!(sent, answer.sent_nanos);
        assert_eq!(answer.result, CreateResult::Status(200));
        let (head, body) = served.await.expect("join");
        assert_eq!(header(&head, "content-length"), Some("780000"));
        assert_eq!(header(&head, "transfer-encoding"), None);
        assert!(
            decoded(&head).starts_with(&format!("PUT /b/{KEY} ")),
            "{head}"
        );
        assert_eq!(body, data, "the body arrives whole and in order");
    }
}

/// A body no longer than the tail is held whole, and a dropped sender
/// releases it.
#[tokio::test]
async fn a_short_body_is_held_whole_and_a_dropped_sender_releases() {
    let (endpoint, received, served) = counting().await;
    let (release, released) = oneshot::channel();
    let probe = s3_probe(&endpoint, LONG);
    let create = tokio::spawn(async move {
        probe
            .create_with_held_tail(KEY, Bytes::from_static(b"short"), released, None)
            .await
    });
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
    assert_eq!(*received.borrow(), 0);
    drop(release);
    let answer = create.await.expect("join");
    assert_eq!(answer.result, CreateResult::Status(200));
    assert_eq!(served.await.expect("join").1, b"short");
}
