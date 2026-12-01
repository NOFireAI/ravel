//! A connection reset mid-PUT, observed from the other end of a raw socket.
//!
//! #3829: on real S3, `maintain compact-tenant` failed the create-if-absent
//! PUT of a later L1 part in about 1 ms with "HTTP error: error sending
//! request", and the text dropped the cause. The box signature is: exactly one
//! request (no "after N retries"), a large body, and a part that follows
//! earlier requests on the same logical operation. The leading hypothesis is
//! that the PUT reused a pooled keep-alive connection the server had closed or
//! reset, the body write failed at once with `object_store`'s `Interrupted`
//! transport kind, and `object_store` does not retry a non-idempotent create
//! PUT on `Interrupted`.
//!
//! `axum` cannot reset a kept-alive socket, so this file stands up a raw
//! `tokio` `TcpListener` endpoint that speaks just enough HTTP/1.1 for
//! [`S3Store::put`] and `get`: it reads the request head, reads a
//! `Content-Length` body, answers `200` with an `ETag` and `Last-Modified`,
//! and keeps the connection alive. It records, per request, the connection id,
//! the index of the request on that connection, the method and the key, so a
//! test can assert that a PUT reused a connection a previous request opened. A
//! per-test policy picks which request to reset: the fake reads that request's
//! head only and drops the socket with the body unread, so the kernel sends an
//! `RST` (a close with unread data in the receive buffer is abortive).
//!
//! These tests prove local behavior only; nothing here proves the box failure
//! fixed. See the task report for what a real-S3 run still has to show.
//!
//! Integration-test binary, so `[lints] workspace = true` applies (including
//! `clippy::expect_used` as a hard error under `-D warnings`); the crate-level
//! allow matches the sibling fault-injection suites.
#![allow(clippy::expect_used)]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use ravel_object_store::ObjectStoreBackend;
use ravel_object_store::s3::{S3Config, S3HttpConfig, S3Store};
use ravel_object_store::{GetRange, PutMode, PutOptions, StoreError};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// Bucket the fake serves. `force_path_style: true` makes `object_store` emit
/// `/{bucket}/{key}`, so the first path segment is the bucket.
const BUCKET: &str = "ravel-reset-bucket";

/// Fixed `Last-Modified` for every response. `object_store`'s S3 header config
/// does not require it, but a real endpoint always sends one.
const LAST_MODIFIED: &str = "Wed, 21 Oct 2015 07:28:00 GMT";

// ---------------------------------------------------------------------------
// Fake raw-socket S3 endpoint
// ---------------------------------------------------------------------------

/// One request the fake saw, enough to prove connection reuse.
#[derive(Clone, Debug)]
struct Seen {
    /// Monotonic id of the TCP connection the request arrived on.
    conn_id: u64,
    /// 0-based index of this request within its connection. A value >= 1 means
    /// the connection was reused (the client did not open it for this request).
    req_index: usize,
    method: String,
    key: String,
}

/// What the fake does with one request.
enum Action {
    /// Read the body, answer `200`, keep the connection alive.
    Respond,
    /// Read the head only and drop the socket with the body unread, so the
    /// kernel sends an `RST`.
    Reset,
    /// Answer `200`, wait the given delay, then close the connection
    /// gracefully (`FIN`). `Duration::ZERO` closes right after the response.
    FinClose(Duration),
}

/// A spawned fake endpoint and the log of what it saw.
struct Fake {
    addr: SocketAddr,
    log: Arc<Mutex<Vec<Seen>>>,
}

impl Fake {
    fn seen(&self) -> Vec<Seen> {
        self.log.lock().expect("log").clone()
    }

    /// PUT requests the fake saw for `key`, in order.
    fn puts(&self, key: &str) -> Vec<Seen> {
        self.seen()
            .into_iter()
            .filter(|s| s.method == "PUT" && s.key == key)
            .collect()
    }
}

type Policy = Arc<dyn Fn(&Seen) -> Action + Send + Sync>;

/// Spawn the fake on its own OS thread with a dedicated runtime, so it keeps
/// serving (and can FIN-close on a timer) even while the test's single-threaded
/// runtime is blocked by `std::thread::sleep`. Used only by case e.
fn spawn_fake_threaded(objects: HashMap<String, Vec<u8>>, policy: Policy) -> Fake {
    let log = Arc::new(Mutex::new(Vec::new()));
    let thread_log = Arc::clone(&log);
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("fake runtime builds");
        runtime.block_on(async move {
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind loopback");
            tx.send(listener.local_addr().expect("addr"))
                .expect("send addr");
            let objects = Arc::new(objects);
            let conn_counter = Arc::new(AtomicU64::new(0));
            loop {
                let stream = match listener.accept().await {
                    Ok((stream, _)) => stream,
                    Err(_) => return,
                };
                let conn_id = conn_counter.fetch_add(1, Ordering::SeqCst);
                let log = Arc::clone(&thread_log);
                let objects = Arc::clone(&objects);
                let policy = Arc::clone(&policy);
                tokio::spawn(async move {
                    handle_conn(stream, conn_id, log, objects, policy).await;
                });
            }
        });
    });
    let addr = rx.recv().expect("fake reports its address");
    Fake { addr, log }
}

/// Spawn the fake on an ephemeral loopback port. `objects` seeds GET-able
/// bodies; `policy` decides each request's [`Action`] from its [`Seen`] record.
async fn spawn_fake(objects: HashMap<String, Vec<u8>>, policy: Policy) -> Fake {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let addr = listener.local_addr().expect("addr");
    let log = Arc::new(Mutex::new(Vec::new()));
    let objects = Arc::new(objects);
    let conn_counter = Arc::new(AtomicU64::new(0));

    let accept_log = Arc::clone(&log);
    tokio::spawn(async move {
        loop {
            let stream = match listener.accept().await {
                Ok((stream, _)) => stream,
                Err(_) => return,
            };
            let conn_id = conn_counter.fetch_add(1, Ordering::SeqCst);
            let log = Arc::clone(&accept_log);
            let objects = Arc::clone(&objects);
            let policy = Arc::clone(&policy);
            tokio::spawn(async move {
                handle_conn(stream, conn_id, log, objects, policy).await;
            });
        }
    });

    Fake { addr, log }
}

/// Serve requests on one connection until it closes or a policy ends it.
async fn handle_conn(
    mut stream: TcpStream,
    conn_id: u64,
    log: Arc<Mutex<Vec<Seen>>>,
    objects: Arc<HashMap<String, Vec<u8>>>,
    policy: Policy,
) {
    let mut buf: Vec<u8> = Vec::new();
    let mut req_index = 0usize;
    loop {
        let head_end = match read_head(&mut stream, &mut buf).await {
            Some(end) => end,
            None => return,
        };
        let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
        let (method, path) = request_line(&head);
        let key = key_from_path(&path);
        let content_length = header(&head, "content-length")
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(0);
        let expects_continue =
            header(&head, "expect").is_some_and(|v| v.eq_ignore_ascii_case("100-continue"));

        let seen = Seen {
            conn_id,
            req_index,
            method: method.clone(),
            key: key.clone(),
        };
        log.lock().expect("log").push(seen.clone());
        let action = policy(&seen);

        if let Action::Reset = &action {
            // Read the head only and drop the socket with the body unread.
            // Closing a TCP socket that still has unread data in its receive
            // buffer makes the kernel send an RST (RFC 1122 4.2.2.13), and the
            // 32 MiB body guarantees unread data, so the client's in-flight
            // write fails at once rather than seeing a clean FIN.
            return;
        }

        if expects_continue
            && stream
                .write_all(b"HTTP/1.1 100 Continue\r\n\r\n")
                .await
                .is_err()
        {
            return;
        }

        // Consume the request body (if any), then drop head+body from `buf`,
        // leaving any pipelined next-request bytes for the following iteration.
        let body_end = head_end + content_length;
        if content_length > 0 && !fill(&mut stream, &mut buf, body_end).await {
            return;
        }
        buf.drain(..body_end);

        let response = response_for(&method, &key, &objects);
        if stream.write_all(&response).await.is_err() {
            return;
        }
        let _ = stream.flush().await;

        if let Action::FinClose(delay) = &action {
            if !delay.is_zero() {
                tokio::time::sleep(*delay).await;
            }
            let _ = stream.shutdown().await;
            return;
        }
        req_index += 1;
    }
}

/// Read into `buf` until it contains CRLFCRLF; return the index just past it,
/// or `None` on EOF before a full head.
async fn read_head(stream: &mut TcpStream, buf: &mut Vec<u8>) -> Option<usize> {
    loop {
        if let Some(pos) = find(buf, b"\r\n\r\n") {
            return Some(pos + 4);
        }
        let mut tmp = [0u8; 16384];
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&tmp[..n]);
    }
}

/// Read from `stream` until `buf` holds at least `need` bytes. `false` on EOF.
async fn fill(stream: &mut TcpStream, buf: &mut Vec<u8>, need: usize) -> bool {
    while buf.len() < need {
        let mut tmp = [0u8; 16384];
        match stream.read(&mut tmp).await {
            Ok(0) | Err(_) => return false,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
        }
    }
    true
}

fn response_for(method: &str, key: &str, objects: &HashMap<String, Vec<u8>>) -> Vec<u8> {
    match method {
        "GET" => match objects.get(key) {
            Some(body) => {
                let mut response = format!(
                    "HTTP/1.1 200 OK\r\nETag: \"fake-etag\"\r\nLast-Modified: {LAST_MODIFIED}\r\n\
                     Accept-Ranges: bytes\r\nContent-Length: {}\r\n\r\n",
                    body.len()
                )
                .into_bytes();
                response.extend_from_slice(body);
                response
            }
            None => not_found(key),
        },
        "HEAD" => {
            let len = objects.get(key).map_or(0, Vec::len);
            format!(
                "HTTP/1.1 200 OK\r\nETag: \"fake-etag\"\r\nLast-Modified: {LAST_MODIFIED}\r\n\
                 Content-Length: {len}\r\n\r\n"
            )
            .into_bytes()
        }
        // PUT (and any other write): a bare 200 with an ETag, no body.
        _ => format!(
            "HTTP/1.1 200 OK\r\nETag: \"fake-etag\"\r\nLast-Modified: {LAST_MODIFIED}\r\n\
             Content-Length: 0\r\n\r\n"
        )
        .into_bytes(),
    }
}

fn not_found(key: &str) -> Vec<u8> {
    let body =
        format!("<?xml version=\"1.0\"?><Error><Code>NoSuchKey</Code><Key>{key}</Key></Error>");
    format!(
        "HTTP/1.1 404 Not Found\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .into_bytes()
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn request_line(head: &str) -> (String, String) {
    let line = head.lines().next().unwrap_or("");
    let mut parts = line.split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let path = parts.next().unwrap_or("").to_string();
    (method, path)
}

fn header(head: &str, name: &str) -> Option<String> {
    head.lines().skip(1).find_map(|line| {
        let (key, value) = line.split_once(':')?;
        key.trim()
            .eq_ignore_ascii_case(name)
            .then(|| value.trim().to_string())
    })
}

/// The object key from a path-style request path `/{bucket}/{key}`, with any
/// query string dropped. Keys here are simple ASCII, so no percent-decoding.
fn key_from_path(path: &str) -> String {
    let path = path.split('?').next().unwrap_or(path);
    let path = path.strip_prefix('/').unwrap_or(path);
    match path.split_once('/') {
        Some((_bucket, key)) => key.to_string(),
        None => path.to_string(),
    }
}

fn reset_store(fake: &Fake) -> S3Store {
    reset_store_with(fake, S3HttpConfig::default())
}

fn reset_store_with(fake: &Fake, http: S3HttpConfig) -> S3Store {
    S3Store::with_http_config(
        S3Config {
            bucket: BUCKET.to_string(),
            region: "us-east-1".to_string(),
            endpoint: Some(format!("http://{}", fake.addr)),
            access_key_id: "fake-access-key".to_string(),
            secret_access_key: "fake-secret-key".to_string(),
            allow_http: true,
            force_path_style: true,
            kms_key_id: None,
            session_token: None,
            credentials_file: None,
            auth: Default::default(),
            instance_metadata_endpoint: None,
        },
        http,
    )
    .expect("a fake-endpoint S3Store must build")
}

/// Reset the first request matching `method`/`key`, respond to the rest.
fn reset_first(method: &'static str, key: &'static str) -> Policy {
    let done = Arc::new(AtomicBool::new(false));
    Arc::new(move |seen: &Seen| {
        if seen.method == method && seen.key == key && !done.swap(true, Ordering::SeqCst) {
            Action::Reset
        } else {
            Action::Respond
        }
    })
}

/// A 32 MiB create PUT body: large enough that the reset lands while the body
/// write is still in flight, as the box failure's large L1 parts were.
fn big_body() -> Bytes {
    Bytes::from(vec![b'a'; 32 * 1024 * 1024])
}

// ---------------------------------------------------------------------------
// Cases
// ---------------------------------------------------------------------------

/// Case a. A create (`CreateIfAbsent`) PUT that reuses a pooled connection the
/// fake resets surfaces `Transient` after exactly one request: `object_store`
/// does not retry a non-idempotent create PUT whose transport failed. This
/// pins the box signature as `main` produces it.
#[tokio::test(flavor = "multi_thread")]
async fn create_put_reset_on_reused_connection_is_not_retried() {
    let fake = spawn_fake(HashMap::new(), reset_first("PUT", "obj-b")).await;
    let store = reset_store(&fake);

    // key a establishes a pooled keep-alive connection.
    store
        .put("obj-a", big_body(), PutOptions::create_if_absent())
        .await
        .expect("key a PUT succeeds and leaves a reusable connection");

    // key b reuses that connection and is reset mid-write.
    let result = store
        .put("obj-b", big_body(), PutOptions::create_if_absent())
        .await;

    // Reuse precondition: fail loudly if b opened a new connection, because
    // then the test is not exercising a reset on a *reused* connection.
    let a = fake
        .puts("obj-a")
        .pop()
        .expect("a PUT for obj-a was recorded");
    let b = fake.puts("obj-b");
    assert_eq!(
        b.len(),
        1,
        "exactly one PUT for obj-b (a non-idempotent create is not retried); saw {b:?}"
    );
    let b = &b[0];
    assert!(
        b.req_index >= 1 && b.conn_id == a.conn_id,
        "obj-b must reuse obj-a's connection (reuse precondition); a={a:?} b={b:?}"
    );

    let err = result.expect_err("a reset create PUT fails");
    let StoreError::Transient(text) = &err else {
        panic!("a reset create PUT must be Transient, got {err:?}");
    };
    assert!(
        text.contains("Error performing PUT"),
        "text must name the operation: {text}"
    );
    assert!(
        text.contains(" - HTTP error: error sending request"),
        "text must carry object_store's bare transport line: {text}"
    );
    assert!(
        !text.contains("after"),
        "one attempt only, so no \", after N retries\" suffix: {text}"
    );
    // After the #3829 fix the dropped cause is recovered: the message names
    // object_store's typed transport kind and the OS-level cause.
    assert!(
        text.contains("transport kind Interrupted"),
        "the enriched text must name the transport kind: {text}"
    );
    assert!(
        text.contains("os error"),
        "the enriched text must carry the OS-level cause: {text}"
    );
}

/// Case b, control. A single-shot `Overwrite` PUT (16 MiB, at the multipart
/// threshold, so still one request) in the same scenario: `object_store`
/// treats an overwrite as idempotent and retries the reset on a new
/// connection, so the PUT returns `Ok` and the fake saw two requests for the
/// key on two connections.
#[tokio::test(flavor = "multi_thread")]
async fn overwrite_put_reset_is_retried_on_a_new_connection() {
    let fake = spawn_fake(HashMap::new(), reset_first("PUT", "obj-b")).await;
    let store = reset_store(&fake);

    store
        .put("obj-a", big_body(), PutOptions::create_if_absent())
        .await
        .expect("key a PUT establishes a reusable connection");

    let overwrite = PutOptions {
        mode: PutMode::Overwrite,
        checksum: None,
    };
    let body = Bytes::from(vec![b'b'; 16 * 1024 * 1024]);
    store
        .put("obj-b", body, overwrite)
        .await
        .expect("an overwrite PUT is idempotent, so object_store retries the reset");

    let b = fake.puts("obj-b");
    assert_eq!(
        b.len(),
        2,
        "obj-b: one reset attempt and one retry that succeeds; saw {b:?}"
    );
    assert_ne!(
        b[0].conn_id, b[1].conn_id,
        "the retry runs on a new connection: {b:?}"
    );
}

/// Case c, control. The fake drops the connection after reading a GET's
/// request. A GET has no body, so nothing is left unread and the drop is a
/// clean close rather than a reset; it does not exercise the `Interrupted`
/// rule. The GET is retried and returns the seeded bytes.
#[tokio::test(flavor = "multi_thread")]
async fn get_reset_is_retried_and_returns_the_bytes() {
    let payload = vec![b'z'; 4096];
    let mut objects = HashMap::new();
    objects.insert("seed".to_string(), payload.clone());
    let fake = spawn_fake(objects, reset_first("GET", "seed")).await;
    let store = reset_store(&fake);

    let outcome = store
        .get("seed", GetRange::Full)
        .await
        .expect("a reset GET is retried and returns the bytes");
    assert_eq!(outcome.data.as_ref(), payload.as_slice());

    let gets = fake
        .seen()
        .into_iter()
        .filter(|s| s.method == "GET" && s.key == "seed")
        .count();
    assert_eq!(gets, 2, "one reset attempt and one retry");
}

/// Case d, control. The fake answers the first request on a connection and
/// then closes it cleanly (`FIN`). After the client waits long enough to
/// notice, a create PUT still succeeds: the pool drops the closed connection
/// and opens a new one rather than reusing a dead socket.
#[tokio::test(flavor = "multi_thread")]
async fn pool_drops_a_fin_closed_connection_before_a_create_put() {
    let first = Arc::new(AtomicBool::new(false));
    let policy: Policy = {
        let first = Arc::clone(&first);
        Arc::new(move |_seen: &Seen| {
            if !first.swap(true, Ordering::SeqCst) {
                Action::FinClose(Duration::ZERO)
            } else {
                Action::Respond
            }
        })
    };
    let mut objects = HashMap::new();
    objects.insert("seed".to_string(), vec![b'z'; 4096]);
    let fake = spawn_fake(objects, policy).await;
    let store = reset_store(&fake);

    store
        .get("seed", GetRange::Full)
        .await
        .expect("the first GET is answered before the FIN close");

    // Long enough for the FIN to arrive and the pool to notice it.
    tokio::time::sleep(Duration::from_millis(200)).await;

    store
        .put(
            "obj-x",
            Bytes::from(vec![b'x'; 4096]),
            PutOptions::create_if_absent(),
        )
        .await
        .expect("a create PUT after an idle FIN-closed connection opens a fresh one");
}

/// Case e. On a single-threaded runtime, the fake FIN-closes the connection
/// 100 ms after the first response while the client blocks the one runtime
/// thread for 300 ms (`std::thread::sleep`, as an inline part encode does when
/// compact-tenant sets no read gate), then issues a create PUT. Run by hand,
/// the PUT succeeded: the pool opened a fresh connection instead of reusing
/// the cleanly closed one.
///
/// Ignored because the outcome depends on a 200 ms wall-clock gap between the
/// fake's thread and this one: if the fake is delayed past the block, the PUT
/// reaches the live connection, the fake then drops it with the body unread,
/// and a create PUT is not retried. Run it with `--ignored`.
#[tokio::test(flavor = "current_thread")]
#[ignore = "timing-dependent: rests on a 200 ms gap between two threads"]
async fn blocked_current_thread_then_create_put_after_server_close() {
    let first = Arc::new(AtomicBool::new(false));
    let policy: Policy = {
        let first = Arc::clone(&first);
        Arc::new(move |_seen: &Seen| {
            if !first.swap(true, Ordering::SeqCst) {
                Action::FinClose(Duration::from_millis(100))
            } else {
                Action::Respond
            }
        })
    };
    let mut objects = HashMap::new();
    objects.insert("seed".to_string(), vec![b'z'; 4096]);
    let fake = spawn_fake_threaded(objects, policy);
    let store = reset_store(&fake);

    store
        .get("seed", GetRange::Full)
        .await
        .expect("the first GET is answered before the delayed FIN close");

    // Block the one runtime thread past the server's close, so the reactor
    // cannot process the FIN until after the block ends.
    std::thread::sleep(Duration::from_millis(300));

    store
        .put(
            "obj-e",
            Bytes::from(vec![b'e'; 4096]),
            PutOptions::create_if_absent(),
        )
        .await
        .expect("a clean FIN close is detected as EOF, so the pool opens fresh");
}
