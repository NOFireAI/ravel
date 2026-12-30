//! HTTP-layer fault injection for [`S3Store`].
//!
//! `src/s3.rs`'s own unit tests pin error *classification* against synthetic
//! `object_store::Error` values: they prove `classify_generic` turns a "503
//! Service Unavailable" text into `Throttled`, but nothing there proves `S3Store` ever issues a
//! second HTTP request after a 503, that the pause between attempts grows, or
//! that a multipart upload whose part fails leaves no object at the key. Those
//! are properties of the whole stack (adapter + `object_store` client +
//! transport), so they can only be observed from the other end of a socket.
//!
//! This file stands up a minimal fake S3 endpoint on 127.0.0.1 (axum, already a
//! workspace dependency), points `S3Store` at it through the *existing*
//! [`S3Config::endpoint`] override, and scripts per-request faults: 503, 429, an
//! S3 `SlowDown` error body (both as a 503 body and as the 200-with-error body
//! S3 documents for `CompleteMultipartUpload`), 403 `AccessDenied`, a connection
//! dropped mid-response, and a multipart sequence that fails after some parts
//! have already succeeded. Every request is timestamped, so the tests assert on
//! what the server *saw* (attempt counts, inter-attempt gaps) rather than only
//! on what the caller got back.
//!
//! The conformance target is docs/object-store-contract.md:
//!
//! - "Retry classification: `Throttled`, `Timeout`, `Transient` are retryable
//!   with jittered exponential backoff. ... `AccessDenied` is permanent."
//! - "Nothing is readable at `key` until `complete` returns `Ok`; an
//!   incomplete, aborted, dropped, or crashed upload never becomes a visible
//!   object, not even a truncated one."
//! - Handle poisoning: after a failed part, `complete` fails `Permanent` and
//!   `abort` stays callable.
//!
//! Retry policy itself lives in `object_store`'s client (the contract's
//! "Nothing retries internally beyond what `object_store`'s client already
//! does per request"), and `S3Config` deliberately exposes no knob for it, so
//! these tests run against its defaults: max 10 retries, decorrelated-jitter
//! backoff whose first pause is exactly `init_backoff` (100 ms) and whose later
//! pauses are drawn from `[init_backoff, 2 * previous)`. The backoff assertions
//! below are written against that shape without depending on any exact value;
//! see [`backoff_growth_verdict`].
//!
//! Integration-test binary, so `[lints] workspace = true` applies (including
//! `clippy::expect_used` as a hard error under `-D warnings`); the crate-level
//! allow matches `tests/contract.rs` and `tests/instrument.rs`.
#![allow(clippy::expect_used)]

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::extract::connect_info::Connected;
use axum::extract::{ConnectInfo, DefaultBodyLimit, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, Uri, header};
use axum::response::Response;
use axum::serve::{IncomingStream, Listener};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use parking_lot::Mutex;
use ravel_object_store::conformance::{
    ForeignKeySeeder, Property, run_conformance_suite_with_seeder,
};
use ravel_object_store::fault::{FaultPlan, FaultStore};
use ravel_object_store::get_latency::{GetPhase, InGetPhase};
use ravel_object_store::s3::{
    MULTIPART_PART_SIZE, MULTIPART_THRESHOLD, S3AuthMode, S3Config, S3HttpConfig, S3Store,
    UploadIntegrity,
};
use ravel_object_store::scheduling::{ClassedStore, SchedulerConfig};
use ravel_object_store::{
    ATTEMPT_KIND_COUNT, AttemptKind, Count, ForTask, GetRange, InstrumentedStore, KmsRoutingStore,
    ListPage, ObjectStoreBackend, OpBilledSnapshot, Pin, PutOptions, RequestTally, Sent,
    StoreError, StoreMetrics, StoreOp, StoreTask, is_addressable_key, list_all_reporting,
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::Notify;

/// Bucket name the fake serves. Path-style requests put it in the first path
/// segment (`/{bucket}/{key}`), which is what `force_path_style: true` makes
/// `object_store` emit.
const BUCKET: &str = "ravel-fault-bucket";

/// Fixed `Last-Modified` for every response. `object_store`'s S3 header config
/// does not require it, but a real endpoint always sends one and parsing it is
/// part of the path under test.
const LAST_MODIFIED: &str = "Wed, 21 Oct 2015 07:28:00 GMT";

/// Fixed `x-amz-version-id` on every GET and HEAD response, as a bucket with
/// versioning on reports one. It differs from every ETag the fake issues, so
/// `Pin::from_store` keeps it as a selector. The fake does not model versions
/// beyond the header: it serves the current object whatever `versionId` a
/// request names, and an overwrite keeps this same id, so a `versionId` is
/// observable in the request log and nowhere else.
const VERSION_ID: &str = "fake-version-1";

/// Body cap for a request the fake reads. Above any part these tests upload
/// (8 MiB) with room to spare; a request over it is truncated to empty rather
/// than allocating without bound.
const MAX_REQUEST_BODY: usize = 64 * 1024 * 1024;

// ---------------------------------------------------------------------------
// Fake S3 endpoint
// ---------------------------------------------------------------------------

/// The S3 request kinds this fake understands, which is exactly the set
/// [`S3Store`] issues. Faults are scripted per kind, so a test can fail
/// `UploadPart` while leaving `CreateMultipartUpload` and
/// `CompleteMultipartUpload` healthy.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
enum Op {
    Get,
    Put,
    Head,
    Delete,
    /// `DeleteObjects` (`POST /?delete`), which is what `S3Store::delete`
    /// sends: `object_store` routes a single-key delete through its bulk
    /// path unless bulk delete is disabled, and Ravel never disables it.
    DeleteObjects,
    CreateMultipart,
    UploadPart,
    CompleteMultipart,
    AbortMultipart,
    /// `ListObjectsV2`: the next scripted [`FakeState::list_bodies`] entry if
    /// there is one, else a listing of the stored objects that honors
    /// `prefix`, `start-after`, `continuation-token`, `max-keys`, `delimiter`
    /// and `encoding-type=url` the way S3 does.
    List,
}

/// One scripted misbehavior. Each maps to a response a real S3-compatible
/// endpoint can produce; the comment on each names what the client is supposed
/// to do with it per docs/object-store-contract.md.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum Fault {
    /// Not a fault: serve the request normally. Exists so a script can put a
    /// success *between* faults, which is how a test makes some parts of a
    /// multipart upload succeed before one fails.
    Pass,
    /// 503 with an `<Error><Code>ServiceUnavailable</Code>` body: retryable.
    ServiceUnavailable,
    /// 429 with an `<Error><Code>TooManyRequests</Code>` body: retryable
    /// throttling.
    TooManyRequests,
    /// 503 with an `<Error><Code>SlowDown</Code>` body: S3's explicit
    /// throttle signal, retryable.
    SlowDown,
    /// 200 whose *body* carries `SlowDown`. S3 documents this for
    /// `CompleteMultipartUpload`, and it is the case that makes SlowDown "a
    /// protocol signal, not a raw error": the status line says success.
    OkWithSlowDownBody,
    /// 403 `AccessDenied`: permanent, must not be retried at all.
    AccessDenied,
    /// 403 with this `<Error><Code>`: `RequestTimeTooSkewed` from a request
    /// whose signing time is too far from the store's clock,
    /// `SignatureDoesNotMatch` from a bad secret. A HEAD response carries no
    /// body, so on a HEAD the code never reaches the client.
    Forbidden(&'static str),
    /// 301 with no `Location`, the redirect S3 answers a request sent to the
    /// wrong region with: permanent, never retried.
    MovedPermanently,
    /// 301 with a `Location` naming this URL, the form of the redirect a
    /// client that follows redirects acts on.
    MovedPermanentlyTo(&'static str),
    /// 400 `InvalidArgument`: permanent, never retried.
    BadRequest,
    /// `DeleteObjects` only: a 200 whose `DeleteResult` carries an `<Error>`
    /// with this code and message for every requested key. S3 reports a
    /// per-key refusal (a deny policy, a missing `s3:DeleteObject`) this way,
    /// not with an error status, so no retry layer sees it.
    DeleteKeyError {
        code: &'static str,
        message: &'static str,
    },
    /// A 200 whose body starts, then the connection dies before the declared
    /// `Content-Length` is delivered. The response headers already succeeded,
    /// so no retry layer covers this: it surfaces to the caller, and the
    /// contract requires it to surface as something retryable.
    DropMidResponse,
    /// A 409 with an `<Error><Code>ConditionalRequestConflict</Code>` body, the
    /// response S3 returns when two `If-None-Match: *` PUTs race the same key.
    /// `object_store` 0.14 maps a raw 409 to `AlreadyExists` and does not retry
    /// a create conflict, so the S3 adapter's HEAD disambiguation is what turns
    /// an absent-key 409 into a retryable `Transient` (#1302).
    ConditionalConflict,
    /// A whole-request 404 whose `<Error><Code>` is this code: `NoSuchBucket`
    /// from a bucket that does not exist or was deleted, `NoSuchKey` from a
    /// missing key. A HEAD response carries no body, so on a HEAD the code
    /// never reaches the client.
    NotFoundCode(&'static str),
    /// A 200 HEAD whose `Last-Modified` cannot be parsed. The status line says
    /// success, but `object_store` cannot turn the response into `ObjectMeta`,
    /// so the HEAD determined nothing about whether the key is present. That
    /// parse happens after `object_store`'s retry loop returns, so it is not
    /// retried internally: exactly one HEAD reaches the endpoint, and the
    /// adapter classifies it as a retryable `Transient`. This is the
    /// inconclusive-probe case the create-conflict disambiguation must surface
    /// as retryable rather than as a terminal `AlreadyExists` (#1302).
    InconclusiveHead,
    /// `get` only: a 200/206 whose body has one byte flipped, served with the
    /// `x-amz-checksum-crc64nvme` of the *stored* object. Models a bit flipped
    /// at rest or on the wire below a checksum S3 still reports honestly, which
    /// is exactly what ADR-1696's read-side verification must catch: the
    /// adapter recomputes the digest over what arrived and must refuse with
    /// `Corrupted` instead of handing the bytes to a decoder.
    CorruptGetBody,
    /// `get` only: the body is served correctly but no `x-amz-checksum-*`
    /// header comes back, as from an endpoint that stores no checksum or
    /// ignores `x-amz-checksum-mode`. ADR-1696 decision 3 serves it and counts
    /// it, so this is the fault that moves `ravel_store_get_unverified_total`.
    NoGetChecksum,
    /// Not a fault either: serve the request normally under this exact `Date`
    /// header, so a test can pin what the store's clock said (ADR-1685
    /// decision 1) instead of racing the host clock hyper would otherwise
    /// stamp. `"not-a-valid-date"` is how a response with no *usable* `Date`
    /// is scripted: hyper adds one of its own to any response that carries
    /// none, so an absent header cannot be produced from this side, and an
    /// unparseable one exercises the same branch of the connector.
    FixedDate(&'static str),
    /// `get` only, and not a fault on the request it answers: serve it
    /// normally, then replace the stored object with one of the same length
    /// whose last byte differs, so every later request sees a new ETag. This is
    /// the owner overwriting the key between a split read's first request and
    /// its continuations, placed deterministically.
    OverwriteAfterServing,
    /// `get` only: the status, headers and `Content-Length` of a normal
    /// response, then the first half of the body, then the connection dies.
    /// Unlike [`Fault::DropMidResponse`] the response carries the stored
    /// object's own ETag and a true prefix of the bytes asked for, so
    /// `object_store` can re-request the rest by range and splice it on.
    CutGetBody,
    /// Record the request and never answer it.
    Stall,
    /// `get` only: the response of [`Fault::CutGetBody`] (normal status and
    /// headers, the whole body's `Content-Length`, the first half of the
    /// body), after which the connection stays open and nothing more is sent.
    StallGetBody,
    /// `get` only: [`Fault::CutGetBody`], with the stored object replaced
    /// (same length, last byte differs) once the response is built, so a
    /// request for the rest of the body finds a new ETag.
    OverwriteThenCutGetBody,
}

/// How a GET is served once faults have been resolved: the two ADR-1696 read
/// paths a test needs to script are variations of a *successful* response, not
/// error statuses, so they ride here rather than short-circuiting in `handle`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
enum GetBehavior {
    /// Correct body, with the stored object's CRC-64/NVME attached when the
    /// request is one a MinIO-style endpoint answers with a checksum.
    Normal,
    /// Correct checksum header, one byte of the body flipped.
    CorruptBody,
    /// Correct body, no checksum header at all.
    NoChecksum,
    /// Correct headers, the whole body's `Content-Length` and half of the
    /// body. `handle` cuts the connection after that half, or leaves it open
    /// and sends nothing more.
    CutBody,
}

/// One request as the server saw it: which operation, which key, when, which
/// fault (if any) was served for it, and the byte range it asked for.
///
/// `range` is what makes "the adapter bounded this read" observable from the
/// server side rather than inferred from the bytes that came back.
#[derive(Clone, Debug)]
struct Seen {
    op: Op,
    key: String,
    at: Instant,
    fault: Option<Fault>,
    /// Inclusive `[start, end]` from the request's `Range` header, absent for
    /// an unranged request.
    range: Option<(u64, u64)>,
    /// The value of the `x-amz-checksum-{crc64nvme,sha256,...}` request header,
    /// if the client attached a server-verified upload checksum (#863). Absent
    /// under `UploadIntegrity::Off`. The `x-amz-checksum-algorithm` header is
    /// deliberately not what this captures: the value header is what carries the
    /// digest S3 verifies.
    checksum_header: Option<(String, String)>,
    /// The `x-amz-checksum-mode` request header's value, if the client asked S3
    /// to return the checksum it stored at upload (ADR-1696 decision 2).
    checksum_mode: Option<String>,
    /// The request carried an `x-amz-*` header missing from its SigV4
    /// `SignedHeaders`, and was refused 403 for it.
    unsigned_amz_header: bool,
    /// The `If-Match` request header's value, which is the precondition half of
    /// a [`Pin`] on the wire (ADR-2040 decision 1).
    if_match: Option<String>,
    /// The `versionId` query parameter, which is the selector half of a `Pin`
    /// on the wire. Ravel's own reads never send it; an external pinned read
    /// does when the grant recorded a version.
    version_id: Option<String>,
    /// The raw request body of a `DeleteObjects` request, which is where its
    /// keys and any `VersionId` go. `None` for every other operation.
    delete_body: Option<String>,
    /// The query parameters, percent-decoded: what a `ListObjectsV2` request
    /// asked for (`prefix`, `start-after`, `continuation-token`, ...).
    query: HashMap<String, String>,
}

impl Seen {
    /// Bytes this request asked for, or `None` if it was unranged (i.e. asked
    /// for the whole object, however large that turns out to be).
    fn range_len(&self) -> Option<u64> {
        self.range.map(|(start, end)| end - start + 1)
    }
}

#[derive(Default)]
struct FakeState {
    /// Visible objects. A multipart upload only lands here on a successful
    /// `CompleteMultipartUpload`, which is what makes "no truncated object
    /// becomes visible" an observable property rather than an assumption.
    objects: Mutex<HashMap<String, Bytes>>,
    /// In-flight multipart uploads: upload id -> (part number, bytes).
    uploads: Mutex<HashMap<String, Vec<(u32, Bytes)>>>,
    /// Per-operation fault queue, consumed one entry per matching request.
    scripted: Mutex<HashMap<Op, VecDeque<Fault>>>,
    /// Per-operation fault applied to *every* matching request, after the
    /// scripted queue for that operation is empty.
    always: Mutex<HashMap<Op, Fault>>,
    /// `ListBucketResult` bodies served verbatim, one per `ListObjectsV2`
    /// request that draws no fault, before the fake lists `objects` itself.
    list_bodies: Mutex<VecDeque<String>>,
    log: Mutex<Vec<Seen>>,
    next_upload_id: Mutex<u64>,
    /// Requests the handler has logged and is serving right now, and the most
    /// it has ever served at once.
    in_flight: AtomicUsize,
    peak_in_flight: AtomicUsize,
    /// Woken whenever `in_flight` changes.
    in_flight_changed: Notify,
    /// When set, a request of one of these ops waits before answering until
    /// this many requests have been in flight at once (now or earlier) or the
    /// grace period passes, so every request a client sends concurrently
    /// overlaps at the server.
    hold: Mutex<Option<(Vec<Op>, usize, Duration)>>,
}

/// One request's slot in [`FakeState::in_flight`], released on drop so a
/// handler future the client abandoned still leaves the count.
struct InFlight<'a>(&'a FakeState);

impl<'a> InFlight<'a> {
    fn enter(state: &'a FakeState) -> Self {
        let now = state.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        state.peak_in_flight.fetch_max(now, Ordering::SeqCst);
        state.in_flight_changed.notify_waiters();
        InFlight(state)
    }
}

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        self.0.in_flight.fetch_sub(1, Ordering::SeqCst);
        self.0.in_flight_changed.notify_waiters();
    }
}

impl FakeState {
    /// Wait until `count` (`in_flight` or `peak_in_flight`) reads at least
    /// `target`.
    async fn wait_for(&self, count: &AtomicUsize, target: usize) {
        loop {
            let changed = self.in_flight_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if count.load(Ordering::SeqCst) >= target {
                return;
            }
            changed.await;
        }
    }

    /// Pop the fault for this request: scripted queue first, then the
    /// per-operation persistent fault, else serve normally.
    fn take_fault(&self, op: Op) -> Option<Fault> {
        if let Some(queued) = self
            .scripted
            .lock()
            .get_mut(&op)
            .and_then(VecDeque::pop_front)
        {
            return Some(queued);
        }
        self.always.lock().get(&op).copied()
    }

    /// Log one request as the server saw it, stamped with the time it arrived.
    fn record(
        &self,
        op: Op,
        key: &str,
        fault: Option<Fault>,
        headers: &HeaderMap,
        query: &HashMap<String, String>,
        body: &[u8],
    ) {
        self.log.lock().push(Seen {
            op,
            key: key.to_string(),
            at: Instant::now(),
            fault,
            range: requested_range(headers),
            checksum_header: checksum_header(headers),
            checksum_mode: headers
                .get("x-amz-checksum-mode")
                .and_then(|value| value.to_str().ok())
                .map(str::to_string),
            unsigned_amz_header: has_unsigned_amz_header(headers),
            if_match: headers
                .get(header::IF_MATCH)
                .and_then(|value| value.to_str().ok())
                .map(str::to_string),
            version_id: query.get("versionId").cloned(),
            delete_body: (op == Op::DeleteObjects)
                .then(|| String::from_utf8_lossy(body).into_owned()),
            query: query.clone(),
        });
    }
}

/// A running fake S3 endpoint plus the handles a test needs to script it and
/// to inspect what it saw.
struct FakeS3 {
    addr: SocketAddr,
    state: Arc<FakeState>,
}

impl FakeS3 {
    /// Bind an ephemeral port on the loopback interface and serve until the
    /// test's runtime shuts down. Ephemeral so tests never collide on a port.
    async fn start() -> FakeS3 {
        let state = Arc::new(FakeState::default());
        let app = Router::new()
            .fallback(handle)
            // The extractor-level 2 MiB default would reject the 8 MiB parts
            // `put()`'s multipart path sends; this handler reads the body
            // itself under MAX_REQUEST_BODY instead.
            .layer(DefaultBodyLimit::disable())
            .with_state(Arc::clone(&state));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("the fake endpoint must bind a loopback port");
        let addr = listener
            .local_addr()
            .expect("a bound listener must report its address");
        tokio::spawn(async move {
            let _ = axum::serve(
                CuttableListener(listener),
                app.into_make_service_with_connect_info::<ConnCut>(),
            )
            .await;
        });
        FakeS3 { addr, state }
    }

    /// An [`S3Store`] pointed at this endpoint through the existing
    /// [`S3Config::endpoint`] override. No new configuration surface: this is
    /// the same field a RustFS deployment sets.
    fn store(&self) -> S3Store {
        S3Store::new(self.config()).expect("a fake-endpoint S3Store must build")
    }

    /// An [`S3Store`] pointed at this endpoint that records billed HTTP requests
    /// (attempts, retries included) into `metrics` via its counting connector
    /// (issue #928). The same `Arc` is shared with an
    /// [`InstrumentedStore::with_metrics`] in the tests, so `attempts` and
    /// `calls` land in one snapshot.
    fn store_with_metrics(&self, metrics: Arc<StoreMetrics>) -> S3Store {
        S3Store::with_metrics(self.config(), metrics)
            .expect("a fake-endpoint S3Store must build with attempt metrics")
    }

    /// The same store under an explicit [`S3HttpConfig`]. Used by the split
    /// whole-object read tests, which set a small
    /// [`S3HttpConfig::max_whole_read_bytes`] to exercise splitting on a
    /// test-sized object.
    fn store_with_http(&self, http: S3HttpConfig) -> S3Store {
        S3Store::with_http_config(self.config(), http).expect("a fake-endpoint S3Store must build")
    }

    /// [`Self::store_with_http`] reporting into `metrics`, for a split-read
    /// test that asserts on the metrics snapshot rather than on the store.
    fn store_with_http_and_metrics(
        &self,
        http: S3HttpConfig,
        metrics: Arc<StoreMetrics>,
    ) -> S3Store {
        S3Store::with_http_config_and_metrics(self.config(), http, metrics)
            .expect("a fake-endpoint S3Store must build with metrics")
    }

    /// The same store with a write-time upload-integrity mode configured
    /// (#863), so `put` attaches a server-verified `x-amz-checksum-*` header.
    fn store_with_upload_integrity(&self, mode: UploadIntegrity) -> S3Store {
        let http = S3HttpConfig {
            upload_integrity: mode,
            ..Default::default()
        };
        S3Store::with_http_config(self.config(), http).expect("a fake-endpoint S3Store must build")
    }

    fn config(&self) -> S3Config {
        S3Config {
            bucket: BUCKET.to_string(),
            region: "us-east-1".to_string(),
            endpoint: Some(format!("http://{}", self.addr)),
            access_key_id: "fake-access-key".to_string(),
            secret_access_key: "fake-secret-key".to_string(),
            allow_http: true,
            force_path_style: true,
            kms_key_id: None,
            session_token: None,
            credentials_file: None,
            auth: Default::default(),
            instance_metadata_endpoint: None,
        }
    }

    /// Serve `faults` in order for the next N requests of `op`, then serve
    /// normally.
    fn script(&self, op: Op, faults: impl IntoIterator<Item = Fault>) {
        self.state
            .scripted
            .lock()
            .insert(op, faults.into_iter().collect());
    }

    /// Serve `fault` for every request of `op`, without limit.
    fn always(&self, op: Op, fault: Fault) {
        self.state.always.lock().insert(op, fault);
    }

    /// Put an object into the fake's storage without going through the client,
    /// so a GET test's request counts contain only the requests it made.
    fn seed(&self, key: &str, data: &[u8]) {
        self.state
            .objects
            .lock()
            .insert(key.to_string(), Bytes::copy_from_slice(data));
    }

    /// What is visible at `key` right now, server-side. `None` is the strong
    /// form of "no object became visible": it is checked in the fake's own
    /// storage, not only through a GET the client could have mis-served.
    fn object(&self, key: &str) -> Option<Bytes> {
        self.state.objects.lock().get(key).cloned()
    }

    fn requests(&self, op: Op) -> Vec<Seen> {
        self.state
            .log
            .lock()
            .iter()
            .filter(|seen| seen.op == op)
            .cloned()
            .collect()
    }

    fn count(&self, op: Op) -> usize {
        self.requests(op).len()
    }

    /// Serve `bodies` verbatim, in order, to the next `ListObjectsV2` requests
    /// that draw no fault.
    fn script_list(&self, bodies: impl IntoIterator<Item = String>) {
        self.state.list_bodies.lock().extend(bodies);
    }

    /// The decoded query of every `ListObjectsV2` request, in arrival order.
    fn list_queries(&self) -> Vec<HashMap<String, String>> {
        self.requests(Op::List)
            .into_iter()
            .map(|seen| seen.query)
            .collect()
    }

    /// Every request the endpoint has seen, of any kind.
    fn total_requests(&self) -> usize {
        self.state.log.lock().len()
    }

    /// A [`ForeignKeySeeder`] writing straight into this fake's storage, which
    /// is how a key `S3Store` refuses gets into a bucket it lists.
    fn seeder(&self) -> FakeSeeder {
        FakeSeeder(Arc::clone(&self.state))
    }

    /// Hold every request of the `ops` until `target` requests have been in
    /// flight at once or `grace` passes, whichever comes first.
    fn hold(&self, ops: &[Op], target: usize, grace: Duration) {
        *self.state.hold.lock() = Some((ops.to_vec(), target, grace));
    }

    /// Wait until at least `target` requests are in flight.
    async fn wait_in_flight(&self, target: usize) {
        self.state.wait_for(&self.state.in_flight, target).await;
    }

    /// The most requests of any kind the endpoint has served at once.
    fn peak_in_flight(&self) -> usize {
        self.state.peak_in_flight.load(Ordering::SeqCst)
    }

    /// Wall-clock gaps between consecutive requests of `op`, as the server
    /// observed them. For a single client call these are the client's backoff
    /// pauses plus a sub-millisecond loopback round trip.
    fn gaps(&self, op: Op) -> Vec<Duration> {
        let seen = self.requests(op);
        seen.windows(2)
            .map(|pair| pair[1].at.saturating_duration_since(pair[0].at))
            .collect()
    }
}

/// Writes into the fake's storage directly, bypassing `S3Store`'s key rules.
struct FakeSeeder(Arc<FakeState>);

#[async_trait::async_trait]
impl ForeignKeySeeder for FakeSeeder {
    async fn seed(&self, key: &str, data: Bytes) -> Result<(), StoreError> {
        self.0.objects.lock().insert(key.to_string(), data);
        Ok(())
    }

    async fn remove(&self, key: &str) -> Result<(), StoreError> {
        self.0.objects.lock().remove(key);
        Ok(())
    }
}

/// `%XX` to the byte it names, and `+` to a space when `plus_is_space`. A
/// malformed escape is kept as text.
fn percent_decode(text: &str, plus_is_space: bool) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let escaped = (bytes[i] == b'%')
            .then(|| text.get(i + 1..i + 3))
            .flatten()
            .and_then(|hex| u8::from_str_radix(hex, 16).ok());
        match (bytes[i], escaped) {
            (_, Some(byte)) => {
                out.push(byte);
                i += 3;
            }
            (b'+', None) if plus_is_space => {
                out.push(b' ');
                i += 1;
            }
            (byte, None) => {
                out.push(byte);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Split `/{bucket}/{key...}` into the key, percent-decoded: `object_store`
/// escapes every byte outside the unreserved set and `/` in a request path.
fn key_of(path: &str) -> String {
    let trimmed = path.trim_start_matches('/');
    match trimmed.split_once('/') {
        Some((_bucket, key)) => percent_decode(key, false),
        None => String::new(),
    }
}

/// Query string to percent-decoded pairs.
fn query_pairs(query: &str) -> HashMap<String, String> {
    query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| match pair.split_once('=') {
            Some((name, value)) => (percent_decode(name, true), percent_decode(value, true)),
            None => (percent_decode(pair, true), String::new()),
        })
        .collect()
}

fn classify(method: &Method, query: &HashMap<String, String>) -> Option<Op> {
    let has_upload_id = query.contains_key("uploadId");
    match *method {
        Method::POST if query.contains_key("delete") => Some(Op::DeleteObjects),
        Method::POST if query.contains_key("uploads") => Some(Op::CreateMultipart),
        Method::POST if has_upload_id => Some(Op::CompleteMultipart),
        Method::PUT if has_upload_id => Some(Op::UploadPart),
        Method::DELETE if has_upload_id => Some(Op::AbortMultipart),
        Method::PUT => Some(Op::Put),
        Method::GET if query.contains_key("list-type") => Some(Op::List),
        Method::GET => Some(Op::Get),
        Method::HEAD => Some(Op::Head),
        Method::DELETE => Some(Op::Delete),
        _ => None,
    }
}

fn version_id_header() -> header::HeaderName {
    header::HeaderName::from_static("x-amz-version-id")
}

fn etag_of(data: &[u8]) -> String {
    format!("\"{:08x}\"", crc32c::crc32c(data))
}

/// CRC-64/NVME, the digest behind `x-amz-checksum-crc64nvme`, written here as
/// the plain bitwise loop: reflected polynomial `0x9a6c9329ac4bc9b5` (the bit
/// reverse of the catalogue's `0xad93d23594c93659`), all-ones init and final
/// xor.
///
/// Deliberately a second, independent implementation rather than a call into
/// the adapter's table-driven one. The fake endpoint is the other side of the
/// wire, and a test that computed the digest with the same code under test
/// would agree with it even if both were a different CRC than S3's. The
/// catalogue `check` vector is asserted below so this side is pinned too.
fn crc64_nvme(data: &[u8]) -> u64 {
    const POLY: u64 = 0x9a6c_9329_ac4b_c9b5;
    // One table entry per byte value, each built by the bitwise definition, so
    // an object of tens of MiB is digested in well under a second in a debug
    // build.
    static TABLE: std::sync::OnceLock<[u64; 256]> = std::sync::OnceLock::new();
    let table = TABLE.get_or_init(|| {
        let mut table = [0u64; 256];
        for (byte, entry) in table.iter_mut().enumerate() {
            let mut crc = byte as u64;
            for _ in 0..8 {
                let mask = (crc & 1).wrapping_neg();
                crc = (crc >> 1) ^ (POLY & mask);
            }
            *entry = crc;
        }
        table
    });
    let mut crc = !0u64;
    for &byte in data {
        crc = table[((crc ^ u64::from(byte)) & 0xff) as usize] ^ (crc >> 8);
    }
    !crc
}

/// The catalogue `check` value for CRC-64/NVME. Without this the fake could
/// serve a self-consistent wrong digest and every verification test would still
/// pass.
#[test]
fn the_fake_endpoints_crc64_matches_the_catalogue_check_vector() {
    assert_eq!(crc64_nvme(b"123456789"), 0xae8b_1486_0a79_9888);
}

fn s3_error_body(code: &str, message: &str) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
         <Error><Code>{code}</Code><Message>{message}</Message>\
         <RequestId>fake-request-id</RequestId></Error>"
    )
}

fn build(status: StatusCode, headers: Vec<(header::HeaderName, String)>, body: Body) -> Response {
    let mut builder = Response::builder().status(status);
    for (name, value) in headers {
        builder = builder.header(name, value);
    }
    builder
        .body(body)
        .expect("the fake's responses are well formed")
}

fn error_response(status: StatusCode, code: &str, message: &str) -> Response {
    build(
        status,
        vec![(header::CONTENT_TYPE, "application/xml".to_string())],
        Body::from(s3_error_body(code, message)),
    )
}

/// The keys a `DeleteObjects` body names, in request order. Ravel's keys are
/// plain ASCII with no XML metacharacters, so no unescaping is needed.
fn delete_objects_keys(body: &[u8]) -> Vec<String> {
    let text = String::from_utf8_lossy(body);
    text.split("<Key>")
        .skip(1)
        .filter_map(|rest| rest.split_once("</Key>").map(|(key, _)| key.to_string()))
        .collect()
}

/// The inner text of every `<Object>` element a `DeleteObjects` body carries,
/// in request order.
fn delete_objects_entries(body: &str) -> Vec<&str> {
    body.split("<Object>")
        .skip(1)
        .filter_map(|rest| rest.split_once("</Object>").map(|(entry, _)| entry))
        .collect()
}

/// Whether `body` holds a `VersionId` element anywhere, inside or outside an
/// `Object`: an open tag, a self-closing one, or one carrying attributes.
fn has_version_id_element(body: &str) -> bool {
    body.split("<VersionId").skip(1).any(|rest| {
        rest.chars()
            .next()
            .is_some_and(|c| c == '>' || c == '/' || c.is_whitespace())
    })
}

/// A 200 `DeleteResult` carrying `entries` (`<Deleted>` and `<Error>`
/// elements), the shape S3 answers every `DeleteObjects` request with.
fn delete_result(entries: &str) -> Response {
    build(
        StatusCode::OK,
        vec![(header::CONTENT_TYPE, "application/xml".to_string())],
        Body::from(format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
             <DeleteResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
             {entries}</DeleteResult>"
        )),
    )
}

/// A response whose body starts and then stops short of the declared
/// `Content-Length`. hyper aborts the connection when the body stream errors,
/// so the client sees a message that ended early.
///
/// Answers a ranged request 206 with a matching `Content-Range`, exactly as a
/// real endpoint would. Serving 200 to a ranged request instead would be
/// rejected as a non-partial response before the body was ever read, so the
/// injected mid-body drop would never be what the test exercised.
fn drop_mid_response(headers: &HeaderMap) -> Response {
    let stream = futures::stream::iter(vec![
        Ok::<Bytes, std::io::Error>(Bytes::from_static(b"partial-object-prefix")),
        Err(std::io::Error::other(
            "injected mid-response connection drop",
        )),
    ]);
    let mut response_headers = vec![
        (header::ETAG, "\"dropped\"".to_string()),
        (header::LAST_MODIFIED, LAST_MODIFIED.to_string()),
    ];
    // Declared length is far more than the stream delivers in either case, so
    // the client's read ends early rather than looking like a complete short
    // object.
    let status = match requested_range(headers) {
        Some((start, end)) => {
            response_headers.push((
                header::CONTENT_RANGE,
                format!("bytes {start}-{end}/{}", end + 1),
            ));
            response_headers.push((header::CONTENT_LENGTH, (end - start + 1).to_string()));
            StatusCode::PARTIAL_CONTENT
        }
        None => {
            response_headers.push((header::CONTENT_LENGTH, "65536".to_string()));
            StatusCode::OK
        }
    };
    build(status, response_headers, Body::from_stream(stream))
}

/// A body that delivers `sent` and then nothing more, on a connection that is
/// shut down once `sent` is on the wire. hyper queues each chunk in its write
/// buffer before it polls the body again, so the poll after `sent` arms the
/// connection's cut with all of `sent` already queued. [`CuttableStream`] shuts
/// the socket down at the next flush, which hyper makes only once its buffer is
/// written out: the client receives the headers and exactly `sent`, then end of
/// stream short of the declared `Content-Length`.
fn cut_after(sent: Body, conn: &ConnCut) -> Body {
    let conn = conn.clone();
    let then_cut = futures::stream::once(async move {
        conn.arm();
        std::future::pending::<Result<Bytes, axum::Error>>().await
    });
    Body::from_stream(futures::StreamExt::chain(sent.into_data_stream(), then_cut))
}

/// A body that delivers `sent` and then nothing more, on a connection left
/// open. hyper writes `sent` out while the rest of the body is pending, so the
/// client receives the headers and exactly `sent`, then silence.
fn stall_after(sent: Body) -> Body {
    let then_nothing = futures::stream::once(std::future::pending::<Result<Bytes, axum::Error>>());
    Body::from_stream(futures::StreamExt::chain(
        sent.into_data_stream(),
        then_nothing,
    ))
}

/// Replace the object at `key` with one of the same length whose last byte
/// differs, so it has a new ETag.
fn overwrite_last_byte(state: &FakeState, key: &str) {
    if let Some(object) = state.objects.lock().get_mut(key) {
        let mut replaced = object.to_vec();
        let last = replaced
            .last_mut()
            .expect("an overwrite fault needs a non-empty object to replace");
        *last ^= 0x01;
        *object = Bytes::from(replaced);
    }
}

/// One accepted connection's cut switch, shared by its [`CuttableStream`] and
/// by the handler serving a request on it (as its `ConnectInfo`).
#[derive(Clone, Debug, Default)]
struct ConnCut(Arc<AtomicBool>);

impl ConnCut {
    fn arm(&self) {
        self.0.store(true, Ordering::SeqCst);
    }

    fn is_armed(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

impl Connected<IncomingStream<'_, CuttableListener>> for ConnCut {
    fn connect_info(stream: IncomingStream<'_, CuttableListener>) -> Self {
        stream.remote_addr().clone()
    }
}

/// The fake's listener: a loopback TCP listener whose connections can be cut
/// by the handler serving them.
struct CuttableListener(tokio::net::TcpListener);

impl Listener for CuttableListener {
    type Io = CuttableStream;
    type Addr = ConnCut;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            match self.0.accept().await {
                Ok((inner, _)) => {
                    let cut = ConnCut::default();
                    return (
                        CuttableStream {
                            inner,
                            cut: cut.clone(),
                        },
                        cut,
                    );
                }
                Err(_) => tokio::task::yield_now().await,
            }
        }
    }

    fn local_addr(&self) -> std::io::Result<Self::Addr> {
        Ok(ConnCut::default())
    }
}

/// A TCP connection that passes every read and write through, and shuts its
/// write side down at the first flush after its [`ConnCut`] is armed, once the
/// flush has completed.
struct CuttableStream {
    inner: tokio::net::TcpStream,
    cut: ConnCut,
}

impl AsyncRead for CuttableStream {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for CuttableStream {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        std::task::ready!(std::pin::Pin::new(&mut self.inner).poll_flush(cx))?;
        if self.cut.is_armed() {
            return std::pin::Pin::new(&mut self.inner).poll_shutdown(cx);
        }
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// The inclusive `[start, end]` a `Range: bytes=start-end` header asks for.
/// `None` for an absent header or any form this fake does not need to parse
/// (an open-ended or suffix range), which the adapter's bounded reads never
/// send.
fn requested_range(headers: &HeaderMap) -> Option<(u64, u64)> {
    let spec = headers.get(header::RANGE)?.to_str().ok()?;
    let (start, end) = spec.strip_prefix("bytes=")?.split_once('-')?;
    Some((start.parse().ok()?, end.parse().ok()?))
}

/// The upload-checksum value header the client attached, if any (#863):
/// `x-amz-checksum-crc64nvme` / `-sha256` / etc., returned as `(name, value)`.
/// Two `x-amz-checksum-*` headers are skipped because neither carries a digest:
/// `-algorithm` names an algorithm, and `-mode` is the read-side
/// `ENABLED` request flag the adapter sends on every request (ADR-1696
/// decision 2), which would otherwise read as an upload checksum here.
fn checksum_header(headers: &HeaderMap) -> Option<(String, String)> {
    headers.iter().find_map(|(name, value)| {
        let name = name.as_str();
        if name.starts_with("x-amz-checksum-")
            && name != "x-amz-checksum-algorithm"
            && name != "x-amz-checksum-mode"
        {
            Some((name.to_string(), value.to_str().ok()?.to_string()))
        } else {
            None
        }
    })
}

/// Serve a `Range` header against `data`, or the whole object when absent.
/// Returns the response body slice plus the `Content-Range` header value for a
/// partial response.
fn apply_range(data: &Bytes, headers: &HeaderMap) -> Option<(Bytes, Option<String>)> {
    let Some(raw) = headers.get(header::RANGE) else {
        return Some((data.clone(), None));
    };
    let spec = raw.to_str().ok()?.strip_prefix("bytes=")?;
    let (start_text, end_text) = spec.split_once('-')?;
    let total = data.len() as u64;
    let (start, end_inclusive) = if start_text.is_empty() {
        // Suffix: the last N bytes.
        let suffix: u64 = end_text.parse().ok()?;
        (total.saturating_sub(suffix), total.saturating_sub(1))
    } else {
        let start: u64 = start_text.parse().ok()?;
        let end = match end_text.is_empty() {
            true => total.saturating_sub(1),
            false => end_text.parse::<u64>().ok()?.min(total.saturating_sub(1)),
        };
        (start, end)
    };
    if start > end_inclusive || start >= total {
        return None;
    }
    let slice = data.slice(start as usize..(end_inclusive as usize + 1));
    Some((
        slice,
        Some(format!("bytes {start}-{end_inclusive}/{total}")),
    ))
}

async fn handle(
    State(state): State<Arc<FakeState>>,
    ConnectInfo(conn): ConnectInfo<ConnCut>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let query = query_pairs(uri.query().unwrap_or_default());
    let key = key_of(uri.path());
    let Some(op) = classify(&method, &query) else {
        return error_response(
            StatusCode::BAD_REQUEST,
            "MethodNotAllowed",
            "the fake endpoint does not implement this request",
        );
    };
    // Read the request body before deciding anything: a fault response that
    // left an unread request body on the wire would look like a transport
    // failure to the client rather than the scripted status.
    let data = axum::body::to_bytes(body, MAX_REQUEST_BODY)
        .await
        .unwrap_or_default();
    // A DeleteObjects request names its keys in the body, not the path.
    let key = if op == Op::DeleteObjects {
        delete_objects_keys(&data).join(",")
    } else {
        key
    };

    let fault = state.take_fault(op);
    state.record(op, &key, fault, &headers, &query, &data);
    // Counted only once it is logged, so that a test which waits for a number
    // of requests in flight finds them all in the log.
    let _in_flight = InFlight::enter(&state);
    let hold = state.hold.lock().clone();
    if let Some((ops, target, grace)) = hold
        && ops.contains(&op)
    {
        let _ = tokio::time::timeout(grace, state.wait_for(&state.peak_in_flight, target)).await;
    }
    if has_unsigned_amz_header(&headers) {
        return error_response(
            StatusCode::FORBIDDEN,
            "AccessDenied",
            "There were headers present in the request which were not signed",
        );
    }

    match fault {
        Some(Fault::ServiceUnavailable) => error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "ServiceUnavailable",
            "Reduce your request rate.",
        ),
        Some(Fault::TooManyRequests) => error_response(
            StatusCode::TOO_MANY_REQUESTS,
            "TooManyRequests",
            "Too many requests.",
        ),
        Some(Fault::SlowDown) => error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "SlowDown",
            "Please reduce your request rate.",
        ),
        Some(Fault::OkWithSlowDownBody) => build(
            StatusCode::OK,
            vec![(header::CONTENT_TYPE, "application/xml".to_string())],
            Body::from(s3_error_body(
                "SlowDown",
                "Please reduce your request rate.",
            )),
        ),
        Some(Fault::AccessDenied) => error_response(
            StatusCode::FORBIDDEN,
            "AccessDenied",
            "Access Denied by the fake endpoint.",
        ),
        Some(Fault::Forbidden(code)) => {
            error_response(StatusCode::FORBIDDEN, code, "Refused by the fake endpoint.")
        }
        Some(Fault::MovedPermanently) => {
            build(StatusCode::MOVED_PERMANENTLY, vec![], Body::empty())
        }
        Some(Fault::MovedPermanentlyTo(location)) => build(
            StatusCode::MOVED_PERMANENTLY,
            vec![(header::LOCATION, location.to_string())],
            Body::empty(),
        ),
        Some(Fault::BadRequest) => error_response(
            StatusCode::BAD_REQUEST,
            "InvalidArgument",
            "Invalid argument.",
        ),
        Some(Fault::DeleteKeyError { code, message }) => {
            let errors: String = delete_objects_keys(&data)
                .iter()
                .map(|key| {
                    format!(
                        "<Error><Key>{key}</Key><Code>{code}</Code>\
                         <Message>{message}</Message></Error>"
                    )
                })
                .collect();
            delete_result(&errors)
        }
        Some(Fault::DropMidResponse) => drop_mid_response(&headers),
        Some(Fault::ConditionalConflict) => error_response(
            StatusCode::CONFLICT,
            "ConditionalRequestConflict",
            "The conditional request could not be satisfied.",
        ),
        Some(Fault::NotFoundCode(code)) => {
            error_response(StatusCode::NOT_FOUND, code, "The resource does not exist.")
        }
        Some(Fault::InconclusiveHead) => build(
            StatusCode::OK,
            vec![
                (header::ETAG, "\"inconclusive\"".to_string()),
                // An RFC2822 date object_store cannot parse: the 200 arrives
                // but header_meta fails, so the probe yields no verdict about
                // the key's presence.
                (header::LAST_MODIFIED, "not-a-valid-date".to_string()),
                (header::CONTENT_LENGTH, "7".to_string()),
            ],
            Body::empty(),
        ),
        Some(Fault::CorruptGetBody) => serve(
            &state,
            op,
            &key,
            &query,
            &headers,
            data,
            GetBehavior::CorruptBody,
        ),
        Some(Fault::NoGetChecksum) => serve(
            &state,
            op,
            &key,
            &query,
            &headers,
            data,
            GetBehavior::NoChecksum,
        ),
        Some(Fault::FixedDate(date)) => {
            let mut response = serve(
                &state,
                op,
                &key,
                &query,
                &headers,
                data,
                GetBehavior::Normal,
            );
            // hyper only stamps its own `Date` on a response that carries
            // none, so setting one here is what the client sees.
            response
                .headers_mut()
                .insert(header::DATE, HeaderValue::from_static(date));
            response
        }
        Some(Fault::OverwriteAfterServing) => {
            let response = serve(
                &state,
                op,
                &key,
                &query,
                &headers,
                data,
                GetBehavior::Normal,
            );
            overwrite_last_byte(&state, &key);
            response
        }
        Some(Fault::CutGetBody) => serve(
            &state,
            op,
            &key,
            &query,
            &headers,
            data,
            GetBehavior::CutBody,
        )
        .map(|sent| cut_after(sent, &conn)),
        Some(Fault::StallGetBody) => serve(
            &state,
            op,
            &key,
            &query,
            &headers,
            data,
            GetBehavior::CutBody,
        )
        .map(stall_after),
        Some(Fault::OverwriteThenCutGetBody) => {
            let response = serve(
                &state,
                op,
                &key,
                &query,
                &headers,
                data,
                GetBehavior::CutBody,
            );
            overwrite_last_byte(&state, &key);
            response.map(|sent| cut_after(sent, &conn))
        }
        Some(Fault::Stall) => std::future::pending().await,
        Some(Fault::Pass) | None => serve(
            &state,
            op,
            &key,
            &query,
            &headers,
            data,
            GetBehavior::Normal,
        ),
    }
}

fn serve(
    state: &FakeState,
    op: Op,
    key: &str,
    query: &HashMap<String, String>,
    headers: &HeaderMap,
    data: Bytes,
    get_behavior: GetBehavior,
) -> Response {
    match op {
        Op::Put => {
            let etag = etag_of(&data);
            state.objects.lock().insert(key.to_string(), data);
            build(
                StatusCode::OK,
                vec![
                    (header::ETAG, etag),
                    (header::LAST_MODIFIED, LAST_MODIFIED.to_string()),
                ],
                Body::empty(),
            )
        }
        Op::Get => {
            let Some(object) = state.objects.lock().get(key).cloned() else {
                return error_response(
                    StatusCode::NOT_FOUND,
                    "NoSuchKey",
                    "The specified key does not exist.",
                );
            };
            let etag = etag_of(&object);
            // `If-Match` is evaluated by the endpoint, before any body is sent,
            // so a pin the adapter attached to the wrong request or to none at
            // all is visible here and not only in the request log.
            if let Some(expected) = headers.get(header::IF_MATCH)
                && expected.as_bytes() != etag.as_bytes()
            {
                return error_response(
                    StatusCode::PRECONDITION_FAILED,
                    "PreconditionFailed",
                    "At least one of the pre-conditions you specified did not hold",
                );
            }
            let Some((body, content_range)) = apply_range(&object, headers) else {
                return error_response(
                    StatusCode::RANGE_NOT_SATISFIABLE,
                    "InvalidRange",
                    "The requested range is not satisfiable.",
                );
            };
            let mut response_headers = vec![
                (header::ETAG, etag),
                (header::LAST_MODIFIED, LAST_MODIFIED.to_string()),
                (version_id_header(), VERSION_ID.to_string()),
            ];
            // The stored whole-object checksum, returned the way MinIO (and the
            // MinIO-derived RustFS) returns it: only when the request asked with
            // `x-amz-checksum-mode: ENABLED` and carried no `Range` header. A
            // ranged GET gets no checksum at all, whatever it covers. Computed
            // over `object`, never over `body`, so a corrupted body is served
            // under an honest checksum.
            let checksum_mode_enabled = headers
                .get("x-amz-checksum-mode")
                .is_some_and(|value| value.as_bytes().eq_ignore_ascii_case(b"ENABLED"));
            let unranged = headers.get(header::RANGE).is_none();
            if get_behavior != GetBehavior::NoChecksum && checksum_mode_enabled && unranged {
                response_headers.push((
                    header::HeaderName::from_static("x-amz-checksum-crc64nvme"),
                    STANDARD.encode(crc64_nvme(&object).to_be_bytes()),
                ));
            }
            let body = match get_behavior {
                GetBehavior::CorruptBody => {
                    let mut flipped = body.to_vec();
                    let first = flipped
                        .first_mut()
                        .expect("a corrupt-body fault needs a non-empty body to corrupt");
                    *first ^= 0x01;
                    Bytes::from(flipped)
                }
                GetBehavior::Normal | GetBehavior::NoChecksum | GetBehavior::CutBody => body,
            };
            let status = match &content_range {
                Some(value) => {
                    response_headers.push((header::CONTENT_RANGE, value.clone()));
                    StatusCode::PARTIAL_CONTENT
                }
                None => StatusCode::OK,
            };
            let body = match get_behavior {
                // The declared length is the whole body's; `handle` cuts the
                // connection once this first half is on the wire.
                GetBehavior::CutBody => {
                    response_headers.push((header::CONTENT_LENGTH, body.len().to_string()));
                    Body::from(body.slice(..body.len() / 2))
                }
                _ => Body::from(body),
            };
            build(status, response_headers, body)
        }
        Op::Head => {
            let Some(object) = state.objects.lock().get(key).cloned() else {
                return error_response(
                    StatusCode::NOT_FOUND,
                    "NoSuchKey",
                    "The specified key does not exist.",
                );
            };
            build(
                StatusCode::OK,
                vec![
                    (header::ETAG, etag_of(&object)),
                    (header::LAST_MODIFIED, LAST_MODIFIED.to_string()),
                    (header::CONTENT_LENGTH, object.len().to_string()),
                    (version_id_header(), VERSION_ID.to_string()),
                ],
                Body::empty(),
            )
        }
        Op::Delete => {
            state.objects.lock().remove(key);
            build(StatusCode::NO_CONTENT, vec![], Body::empty())
        }
        Op::DeleteObjects => {
            let mut deleted = String::new();
            let mut objects = state.objects.lock();
            for key in delete_objects_keys(&data) {
                objects.remove(&key);
                deleted.push_str(&format!("<Deleted><Key>{key}</Key></Deleted>"));
            }
            delete_result(&deleted)
        }
        Op::CreateMultipart => {
            let upload_id = {
                let mut next = state.next_upload_id.lock();
                *next += 1;
                format!("fake-upload-{next}")
            };
            state.uploads.lock().insert(upload_id.clone(), Vec::new());
            build(
                StatusCode::OK,
                vec![(header::CONTENT_TYPE, "application/xml".to_string())],
                Body::from(format!(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
                     <InitiateMultipartUploadResult><Bucket>{BUCKET}</Bucket>\
                     <Key>{key}</Key><UploadId>{upload_id}</UploadId>\
                     </InitiateMultipartUploadResult>"
                )),
            )
        }
        Op::UploadPart => {
            let upload_id = query.get("uploadId").cloned().unwrap_or_default();
            let part_number: u32 = query
                .get("partNumber")
                .and_then(|value| value.parse().ok())
                .unwrap_or(0);
            let etag = etag_of(&data);
            let mut uploads = state.uploads.lock();
            let Some(parts) = uploads.get_mut(&upload_id) else {
                return error_response(
                    StatusCode::NOT_FOUND,
                    "NoSuchUpload",
                    "The specified upload does not exist.",
                );
            };
            parts.push((part_number, data));
            build(StatusCode::OK, vec![(header::ETAG, etag)], Body::empty())
        }
        Op::CompleteMultipart => {
            let upload_id = query.get("uploadId").cloned().unwrap_or_default();
            // Read the parts without removing the upload: a retried complete
            // (the 200-with-SlowDown-body case) must find it again.
            let Some(mut parts) = state.uploads.lock().get(&upload_id).cloned() else {
                return error_response(
                    StatusCode::NOT_FOUND,
                    "NoSuchUpload",
                    "The specified upload does not exist.",
                );
            };
            // Parts are assembled by part number, not by arrival order: an
            // implementation may upload them concurrently.
            parts.sort_by_key(|(number, _)| *number);
            let mut assembled = Vec::new();
            for (_, part) in &parts {
                assembled.extend_from_slice(part);
            }
            let assembled = Bytes::from(assembled);
            let etag = format!("\"{:08x}-{}\"", crc32c::crc32c(&assembled), parts.len());
            state.objects.lock().insert(key.to_string(), assembled);
            state.uploads.lock().remove(&upload_id);
            build(
                StatusCode::OK,
                vec![(header::CONTENT_TYPE, "application/xml".to_string())],
                Body::from(format!(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
                     <CompleteMultipartUploadResult><Bucket>{BUCKET}</Bucket>\
                     <Key>{key}</Key><ETag>{etag}</ETag>\
                     </CompleteMultipartUploadResult>"
                )),
            )
        }
        Op::AbortMultipart => {
            let upload_id = query.get("uploadId").cloned().unwrap_or_default();
            state.uploads.lock().remove(&upload_id);
            build(StatusCode::NO_CONTENT, vec![], Body::empty())
        }
        Op::List => {
            let body = state
                .list_bodies
                .lock()
                .pop_front()
                .unwrap_or_else(|| list_objects(state, query));
            build(
                StatusCode::OK,
                vec![(header::CONTENT_TYPE, "application/xml".to_string())],
                Body::from(body),
            )
        }
    }
}

/// Fixed `LastModified` of every listed object, the ISO-8601 form of
/// [`LAST_MODIFIED`].
const LIST_LAST_MODIFIED: &str = "2015-10-21T07:28:00.000Z";

/// A key as S3 writes it under `encoding-type=url`: a space as `+`, every byte
/// outside the unreserved set and `/` as `%XX`.
fn list_encode(key: &str) -> String {
    let mut out = String::with_capacity(key.len());
    for &byte in key.as_bytes() {
        if byte == b' ' {
            out.push('+');
        } else if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~' | b'/') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

fn xml_escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

fn hex_encode(text: &str) -> String {
    text.bytes().map(|byte| format!("{byte:02x}")).collect()
}

fn hex_decode(text: &str) -> Option<String> {
    let bytes = (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(text.get(i..i + 2)?, 16).ok())
        .collect::<Option<Vec<u8>>>()?;
    String::from_utf8(bytes).ok()
}

/// A `ListBucketResult` body. `contents` and `prefixes` are written verbatim,
/// so a test passes them already encoded the way the response claims.
fn list_body(
    encoding_type: Option<&str>,
    contents: &[&str],
    prefixes: &[&str],
    truncated: bool,
    next_token: Option<&str>,
) -> String {
    let mut body = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
         <ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
         <Name>{BUCKET}</Name><KeyCount>{}</KeyCount><MaxKeys>1000</MaxKeys>\
         <IsTruncated>{truncated}</IsTruncated>",
        contents.len() + prefixes.len()
    );
    if let Some(encoding_type) = encoding_type {
        body.push_str(&format!("<EncodingType>{encoding_type}</EncodingType>"));
    }
    if let Some(token) = next_token {
        body.push_str(&format!(
            "<NextContinuationToken>{token}</NextContinuationToken>"
        ));
    }
    for key in contents {
        body.push_str(&format!(
            "<Contents><Key>{key}</Key><LastModified>{LIST_LAST_MODIFIED}</LastModified>\
             <ETag>\"fake-etag\"</ETag><Size>1</Size><StorageClass>STANDARD</StorageClass>\
             </Contents>"
        ));
    }
    for prefix in prefixes {
        body.push_str(&format!(
            "<CommonPrefixes><Prefix>{prefix}</Prefix></CommonPrefixes>"
        ));
    }
    body.push_str("</ListBucketResult>");
    body
}

/// List the stored objects as S3 would. The continuation token is the hex of
/// the last entry served, a key or a common prefix; resuming from a common
/// prefix skips every key under it.
fn list_objects(state: &FakeState, query: &HashMap<String, String>) -> String {
    let prefix = query.get("prefix").cloned().unwrap_or_default();
    let delimiter = query.get("delimiter").filter(|d| !d.is_empty()).cloned();
    let max_keys: usize = query
        .get("max-keys")
        .and_then(|value| value.parse().ok())
        .unwrap_or(1000);
    let encode = query
        .get("encoding-type")
        .is_some_and(|value| value == "url");
    let token = query.get("continuation-token").and_then(|t| hex_decode(t));
    // S3 ignores `start-after` once a continuation token is present.
    let resume = token.clone().or_else(|| query.get("start-after").cloned());
    let skip_under = token.filter(|t| delimiter.as_ref().is_some_and(|d| t.ends_with(d.as_str())));

    let mut keys: Vec<(String, Bytes)> = state
        .objects
        .lock()
        .iter()
        .filter(|(key, _)| key.starts_with(&prefix))
        .map(|(key, data)| (key.clone(), data.clone()))
        .collect();
    keys.sort_by(|a, b| a.0.cmp(&b.0));
    let mut contents: Vec<(String, Bytes)> = Vec::new();
    let mut prefixes: Vec<String> = Vec::new();
    let mut last: Option<String> = None;
    let mut truncated = false;
    for (key, data) in keys {
        if resume.as_ref().is_some_and(|after| key <= *after)
            || skip_under
                .as_ref()
                .is_some_and(|under| key.starts_with(under.as_str()))
        {
            continue;
        }
        let common = delimiter.as_ref().and_then(|d| {
            key[prefix.len()..]
                .find(d.as_str())
                .map(|at| key[..prefix.len() + at + d.len()].to_string())
        });
        if common.is_some() && prefixes.last() == common.as_ref() {
            continue;
        }
        if contents.len() + prefixes.len() == max_keys {
            truncated = true;
            break;
        }
        match common {
            Some(common) => {
                last = Some(common.clone());
                prefixes.push(common);
            }
            None => {
                last = Some(key.clone());
                contents.push((key, data));
            }
        }
    }
    let write = |text: &str| match encode {
        true => list_encode(text),
        false => xml_escape(text),
    };
    let mut body = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
         <ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
         <Name>{BUCKET}</Name><Prefix>{}</Prefix><KeyCount>{}</KeyCount>\
         <MaxKeys>{max_keys}</MaxKeys><IsTruncated>{truncated}</IsTruncated>",
        write(&prefix),
        contents.len() + prefixes.len()
    );
    if encode {
        body.push_str("<EncodingType>url</EncodingType>");
    }
    if truncated && let Some(last) = &last {
        body.push_str(&format!(
            "<NextContinuationToken>{}</NextContinuationToken>",
            hex_encode(last)
        ));
    }
    for (key, data) in &contents {
        body.push_str(&format!(
            "<Contents><Key>{}</Key><LastModified>{LIST_LAST_MODIFIED}</LastModified>\
             <ETag>{}</ETag><Size>{}</Size>\
             <StorageClass>STANDARD</StorageClass></Contents>",
            write(key),
            etag_of(data),
            data.len()
        ));
    }
    for common in &prefixes {
        body.push_str(&format!(
            "<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>",
            write(common)
        ));
    }
    body.push_str("</ListBucketResult>");
    body
}

/// Whether the request carries an `x-amz-*` header its SigV4 `Authorization`
/// does not list in `SignedHeaders`. S3 and RustFS refuse such a request with
/// 403 `AccessDenied` ("There were headers present in the request which were
/// not signed"), and so does this fake.
fn has_unsigned_amz_header(headers: &HeaderMap) -> bool {
    let signed: Vec<&str> = headers
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|auth| auth.split("SignedHeaders=").nth(1))
        .and_then(|rest| rest.split(',').next())
        .map(|list| list.split(';').collect())
        .unwrap_or_default();
    headers.keys().any(|name| {
        let name = name.as_str();
        name.starts_with("x-amz-") && !signed.contains(&name)
    })
}

// ---------------------------------------------------------------------------
// Backoff-growth check
// ---------------------------------------------------------------------------

/// Lower bound every retry pause must clear. Well under `object_store`'s
/// 100 ms `init_backoff` (its smallest possible pause), and far above the
/// sub-millisecond gap a client that retried immediately would produce.
const MIN_BACKOFF: Duration = Duration::from_millis(60);

/// Decide whether a sequence of observed inter-attempt gaps looks like
/// jittered exponential backoff, as a `Result` so the property can itself be
/// tested against sequences that must be rejected (see
/// [`backoff_check_rejects_a_client_that_does_not_back_off`]).
///
/// No exact timing value is asserted; that would be flaky. What is asserted is
/// relative, and is chosen to be robust against `object_store`'s
/// *decorrelated* jitter, where each pause is drawn from
/// `[init_backoff, 2 * previous)` and so is **not** monotonically increasing:
///
/// 1. Every gap clears [`MIN_BACKOFF`]. A client that did not sleep between
///    attempts fails here.
/// 2. Some later gap exceeds the first one, and the mean of all gaps exceeds
///    the first one. The first pause is the scheme's floor (`init_backoff`
///    exactly, before any jitter is drawn) and every later pause is drawn from
///    a range whose lower end is that same floor, so "later pauses exceed the
///    first" is what growth means here. A fixed-delay client fails both.
fn backoff_growth_verdict(gaps: &[Duration]) -> Result<(), String> {
    if gaps.len() < 3 {
        return Err(format!(
            "need at least 3 observed retry gaps to judge growth, got {}",
            gaps.len()
        ));
    }
    for (index, gap) in gaps.iter().enumerate() {
        if *gap < MIN_BACKOFF {
            return Err(format!(
                "gap {index} was {gap:?}, under the {MIN_BACKOFF:?} floor: \
                 the client did not back off between attempts"
            ));
        }
    }
    let first = gaps[0];
    let largest_later = gaps[1..]
        .iter()
        .copied()
        .max()
        .unwrap_or(Duration::from_secs(0));
    if largest_later <= first {
        return Err(format!(
            "no later gap exceeded the first one ({first:?}); gaps were {gaps:?}: \
             the delay between attempts did not grow"
        ));
    }
    let total: Duration = gaps.iter().sum();
    let mean = total / gaps.len() as u32;
    if mean <= first {
        return Err(format!(
            "mean gap {mean:?} did not exceed the first gap {first:?}; gaps were {gaps:?}"
        ));
    }
    Ok(())
}

/// [`backoff_growth_verdict`] is not vacuous: it rejects the two shapes a
/// broken client produces. Without this, "the gaps grew" could be a property
/// no observation can fail.
#[test]
fn backoff_check_rejects_a_client_that_does_not_back_off() {
    // A client that retries immediately.
    let immediate = vec![Duration::from_micros(200); 6];
    assert!(
        backoff_growth_verdict(&immediate).is_err_and(|why| why.contains("did not back off")),
        "an immediate-retry client must be rejected"
    );

    // A client that sleeps a fixed interval: real delay, no growth.
    let fixed = vec![Duration::from_millis(100); 6];
    assert!(
        backoff_growth_verdict(&fixed).is_err_and(|why| why.contains("did not grow")),
        "a fixed-delay client must be rejected"
    );

    // Too few samples to judge.
    assert!(backoff_growth_verdict(&[Duration::from_millis(100)]).is_err());

    // A jittered, growing sequence of the shape object_store produces passes,
    // including a non-monotonic dip in the middle.
    let jittered = [100, 180, 140, 260, 300, 240]
        .map(Duration::from_millis)
        .to_vec();
    assert_eq!(backoff_growth_verdict(&jittered), Ok(()));
}

// ---------------------------------------------------------------------------
// Retry behavior over HTTP
// ---------------------------------------------------------------------------

/// A GET that meets a 503, a 429, and an S3 `SlowDown` body in turn still
/// returns the object: each is retryable per the contract's retry
/// classification, and the assertion is on the *server's* view (four GETs
/// arrived) so a client that never retried could not pass it.
#[tokio::test]
async fn get_retries_through_503_429_and_slow_down() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    fake.seed("fault/get-retry", b"the object survives throttling");
    fake.script(
        Op::Get,
        [
            Fault::ServiceUnavailable,
            Fault::TooManyRequests,
            Fault::SlowDown,
        ],
    );

    let outcome = store
        .get("fault/get-retry", GetRange::Full)
        .await
        .expect("a retryable 503/429/SlowDown sequence must not fail the get");
    assert_eq!(&outcome.data[..], b"the object survives throttling");

    let attempts = fake.requests(Op::Get);
    assert_eq!(
        attempts.len(),
        4,
        "three retryable faults plus one success must be four GETs, saw {attempts:?}"
    );
    assert_eq!(
        attempts.iter().filter(|seen| seen.fault.is_some()).count(),
        3,
        "all three scripted faults must have been served"
    );
}

/// The same for a PUT: the payload is re-sent on each retry and the object
/// that finally lands is the one the caller offered, not a partial body from a
/// throttled attempt.
#[tokio::test]
async fn put_retries_through_503_and_slow_down() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    fake.script(Op::Put, [Fault::ServiceUnavailable, Fault::SlowDown]);

    store
        .put(
            "fault/put-retry",
            Bytes::from_static(b"payload that outlives two throttles"),
            PutOptions::default(),
        )
        .await
        .expect("a retryable throttle sequence must not fail the put");

    assert_eq!(
        fake.count(Op::Put),
        3,
        "two retryable faults plus one success must be three PUTs"
    );
    assert_eq!(
        fake.object("fault/put-retry").as_deref(),
        Some(&b"payload that outlives two throttles"[..]),
        "the retried PUT must land the caller's exact bytes"
    );
}

/// #863, on the wire: a store built with `UploadIntegrity::Off` attaches no
/// checksum header (today's behavior), and a store built with a non-`Off` mode
/// attaches the corresponding `x-amz-checksum-*` value header so S3 verifies-
/// or-rejects the write. The fake endpoint records the request headers it saw,
/// so this proves the attach reaches the wire and is not merely reflected in
/// `capabilities()`. It also exercises the SigV4 path: `object_store` signs the
/// checksum header, and a signing break would surface as a client error before
/// any request reached the fake (which does not itself verify signatures).
///
/// Reverting the `with_checksum_algorithm` wiring in `S3Store::builder` makes
/// the `Crc64Nvme`/`Sha256` cases send no header, failing this test.
#[tokio::test]
async fn put_attaches_server_verified_checksum_only_when_configured() {
    let fake = FakeS3::start().await;

    // Off: no checksum header on the wire.
    fake.store()
        .put(
            "checksum/off",
            Bytes::from_static(b"no integrity configured"),
            PutOptions::default(),
        )
        .await
        .expect("put must succeed with integrity off");
    let off = fake.requests(Op::Put);
    assert_eq!(off.len(), 1, "one PUT expected");
    assert!(
        off[0].checksum_header.is_none(),
        "UploadIntegrity::Off must attach no x-amz-checksum-* header, got {:?}",
        off[0].checksum_header
    );

    for (mode, expected) in [
        (UploadIntegrity::Crc64Nvme, "x-amz-checksum-crc64nvme"),
        (UploadIntegrity::Sha256, "x-amz-checksum-sha256"),
    ] {
        let fake = FakeS3::start().await;
        let store = fake.store_with_upload_integrity(mode);
        store
            .put(
                "checksum/on",
                Bytes::from_static(b"integrity configured payload"),
                PutOptions::default(),
            )
            .await
            .unwrap_or_else(|e| panic!("put with {mode:?} must succeed: {e:?}"));
        let puts = fake.requests(Op::Put);
        assert_eq!(puts.len(), 1, "one PUT expected for {mode:?}");
        let (name, value) = puts[0]
            .checksum_header
            .as_ref()
            .unwrap_or_else(|| panic!("{mode:?} must attach {expected}, saw no checksum header"));
        assert_eq!(name, expected, "wrong checksum header for {mode:?}");
        assert!(
            !value.is_empty(),
            "the checksum header must carry a base64 digest value"
        );
    }
}

/// ADR-1696 decision 2, on the wire: a full-object GET whose body comes back
/// with one byte flipped, under the `x-amz-checksum-crc64nvme` of the object as
/// stored, must fail with `Corrupted` rather than hand the bytes to the caller.
/// This is the whole mechanism end to end --- the signed request header, the
/// connector reading the response header below `object_store`'s retry loop, and
/// the digest recomputed over the body received --- observed from the far side
/// of a socket.
///
/// The three assertions are separable on purpose. The error pins the outcome;
/// the request-header assertion pins that the adapter actually *asked* for the
/// stored checksum (an endpoint only returns one under checksum mode, so
/// dropping the header would make this test pass for the wrong reason against
/// this fake and fail against real S3); and the unverified counter staying at 0
/// pins that this was a genuine mismatch, not a read that fell through to the
/// serve-and-count path.
///
/// The fake returns the checksum header only on an unranged GET, as MinIO and
/// RustFS do, so this also pins that the first request of a full-object read
/// is unranged. Against an adapter whose first request was
/// `Range: bytes=0-(chunk-1)`, the response carries no checksum, the read is
/// served, and the `expect_err` below fails with the flipped bytes in its
/// message. Removing the `stored.verify(...)` call in
/// `S3Store::verify_full_read` fails the same line.
#[tokio::test]
async fn a_flipped_byte_in_a_get_body_is_corrupted() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    fake.seed("verify/flipped", b"a commit record's worth of bytes");
    fake.always(Op::Get, Fault::CorruptGetBody);

    let error = store
        .get("verify/flipped", GetRange::Full)
        .await
        .expect_err("a body that fails its stored checksum must not be served");
    assert!(
        matches!(error, StoreError::Corrupted(_)),
        "a checksum mismatch must be Corrupted, got {error:?}"
    );

    let gets = fake.requests(Op::Get);
    assert_eq!(gets.len(), 1, "a Corrupted read must not be retried");
    assert_eq!(gets[0].range, None, "the verified request is unranged");
    assert_eq!(
        gets[0].checksum_mode.as_deref(),
        Some("ENABLED"),
        "the adapter must ask S3 for the checksum it stored at upload"
    );
    assert_eq!(
        store.get_unverified(),
        0,
        "a read that was verified and failed is not an unverified read"
    );
}

/// ADR-1696 decision 3: an endpoint that returns no `x-amz-checksum-*` header
/// (it stores no checksum, or ignored checksum mode) is served, not refused,
/// and the read is counted on `ravel_store_get_unverified_total`. Failing
/// closed here would make an upgrade an outage for every object written before
/// upload integrity was on, which is every object in every existing bucket.
///
/// The counter assertion is `by exactly 1`, measured across the call, because
/// "greater than zero" would not distinguish one logical read from one per HTTP
/// request --- and the adapter splits a large whole-object read into several.
/// The verified read at the end is the control: it proves the counter moves for
/// the missing header rather than for every get.
#[tokio::test]
async fn a_get_with_no_checksum_header_is_served_and_counted_unverified() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    let payload = b"served without a stored checksum";
    fake.seed("verify/unchecksummed", payload);
    fake.script(Op::Get, [Fault::NoGetChecksum]);

    let before = store.get_unverified();
    let got = store
        .get("verify/unchecksummed", GetRange::Full)
        .await
        .expect("a response with no checksum header must still be served");
    assert_eq!(
        &got.data[..],
        &payload[..],
        "the bytes must be served unchanged"
    );
    assert_eq!(
        store.get_unverified(),
        before + 1,
        "one full-object read with no stored checksum is exactly one unverified read"
    );

    // Control: the scripted fault is spent, so this read comes back with the
    // checksum header and must not move the counter.
    store
        .get("verify/unchecksummed", GetRange::Full)
        .await
        .expect("the verified read must succeed");
    assert_eq!(
        store.get_unverified(),
        before + 1,
        "a read the adapter verified must not count as unverified"
    );

    // Decision 4, on the wire: a ranged read the caller asked for is outside
    // the check by construction, so it is neither verified nor counted. An
    // endpoint returns no checksum on a ranged response, and a slice could not
    // be compared against the whole-object one anyway, so counting one here
    // would make every suffix read of every segment look like a gap in
    // coverage.
    let ranged = store
        .get("verify/unchecksummed", GetRange::Range(0, 6))
        .await
        .expect("a ranged read must succeed");
    assert_eq!(&ranged.data[..], b"served", "the ranged bytes come back");
    assert_eq!(
        store.get_unverified(),
        before + 1,
        "a caller-issued ranged read is outside the check, not an unverified read"
    );
}

/// A commit-record-sized full-object read is exactly one store request: one
/// unranged GET, no HEAD before it, verified against the checksum it carried.
/// The per-query request budget counts requests, so a HEAD to learn the size
/// first would double the cost of every record read.
#[tokio::test]
async fn a_commit_record_sized_full_read_is_one_unranged_verified_request() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    let record = patterned(200);
    fake.seed("verify/record", &record);

    let outcome = store
        .get("verify/record", GetRange::Full)
        .await
        .expect("a small full-object read must be served");
    assert_eq!(&outcome.data[..], &record[..]);

    let gets = fake.requests(Op::Get);
    assert_eq!(gets.len(), 1, "exactly one GET, saw {gets:?}");
    assert_eq!(gets[0].range, None, "the GET is unranged");
    assert_eq!(fake.count(Op::Head), 0, "no HEAD precedes the read");
    assert_eq!(store.get_unverified(), 0, "the read was verified");
}

/// `x-amz-checksum-mode` is never sent unsigned. `object_store` signs
/// `ClientOptions`' default headers onto PUT, GET and HEAD itself, but
/// not onto LIST, and a reqwest client built from the same options adds them
/// after signing; S3 and RustFS refuse any request with an unsigned `x-amz-*`
/// header, so that would fail every LIST with a 403. The fake refuses the same
/// way. Without the default headers stripped in the S3 connector, the `list`
/// below fails with that 403.
#[tokio::test]
async fn no_request_carries_an_unsigned_checksum_mode_header() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    store
        .put(
            "signed/k",
            Bytes::from_static(b"v"),
            PutOptions::create_if_absent(),
        )
        .await
        .expect("put");
    store.head("signed/k").await.expect("head");
    store.get("signed/k", GetRange::Full).await.expect("get");
    let page = store
        .list("signed/", None)
        .await
        .expect("a LIST must not carry an unsigned header");
    assert_eq!(object_keys(&page), ["signed/k"]);

    let log = fake.state.log.lock().clone();
    for op in [Op::Put, Op::Head, Op::Get, Op::List] {
        assert_eq!(
            log.iter().filter(|seen| seen.op == op).count(),
            1,
            "exactly one {op:?} request, saw {log:?}"
        );
    }
    for seen in &log {
        assert!(
            !seen.unsigned_amz_header,
            "a request carried an unsigned x-amz-* header: {seen:?}"
        );
    }
    let get = log.iter().find(|seen| seen.op == Op::Get).expect("the GET");
    assert_eq!(
        get.checksum_mode.as_deref(),
        Some("ENABLED"),
        "the GET still asks for the stored checksum, signed"
    );
}

/// `S3HttpConfig::request_stored_checksum = false` sends no
/// `x-amz-checksum-mode` header on any request. An endpoint then returns no
/// stored checksum, so a full-object read is served and counted unverified,
/// exactly once, where the default configuration verifies the same object.
#[tokio::test]
async fn disabling_checksum_mode_sends_no_header_and_counts_reads_unverified() {
    let fake = FakeS3::start().await;
    let payload = b"read without asking for the stored checksum";
    fake.seed("verify/mode-off", payload);

    let store = fake.store_with_http(S3HttpConfig {
        request_stored_checksum: false,
        ..Default::default()
    });
    store
        .put(
            "verify/mode-off-put",
            Bytes::from_static(b"x"),
            PutOptions::create_if_absent(),
        )
        .await
        .expect("a put under the disabled mode must succeed");
    let outcome = store
        .get("verify/mode-off", GetRange::Full)
        .await
        .expect("an unverified read is served, not refused");
    assert_eq!(&outcome.data[..], payload);
    assert_eq!(
        store.get_unverified(),
        1,
        "the one full-object read is one unverified read"
    );
    for op in [Op::Put, Op::Get] {
        for seen in fake.requests(op) {
            assert_eq!(
                seen.checksum_mode, None,
                "no request may carry x-amz-checksum-mode when disabled, saw {seen:?}"
            );
        }
    }

    // The default sends it, and the same object is verified.
    let default_store = fake.store();
    default_store
        .get("verify/mode-off", GetRange::Full)
        .await
        .expect("the default read is served");
    assert_eq!(default_store.get_unverified(), 0);
    assert_eq!(
        fake.requests(Op::Get)
            .last()
            .and_then(|seen| seen.checksum_mode.clone())
            .as_deref(),
        Some("ENABLED")
    );
}

/// `AccessDenied` is permanent per the contract, and the proof is that the
/// server sees exactly one request: the same request counter that reads 4 in
/// [`get_retries_through_503_429_and_slow_down`] reads 1 here, so neither
/// number can be an artifact of the harness.
#[tokio::test]
async fn access_denied_is_never_retried() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    fake.seed("fault/forbidden", b"unreachable");
    fake.always(Op::Get, Fault::AccessDenied);

    let error = store
        .get("fault/forbidden", GetRange::Full)
        .await
        .expect_err("a 403 must fail the get");
    assert!(
        matches!(error, StoreError::AccessDenied(_)),
        "403 must map to AccessDenied, got {error:?}"
    );
    assert!(
        !error.is_retryable(),
        "AccessDenied is permanent: {error:?} must not be retryable"
    );
    assert_eq!(
        fake.count(Op::Get),
        1,
        "a permanent error must not be retried at all"
    );
}

/// A 403 whose S3 error code is `RequestTimeTooSkewed` is `ClockSkewed` on
/// the GET, PUT and LIST paths startup reads take, sent once and not
/// retryable, while a 403 `AccessDenied` or `SignatureDoesNotMatch` stays
/// `AccessDenied`. A HEAD 403 has no body, so its code is unknown and it stays
/// `AccessDenied` whatever the store meant.
#[tokio::test]
async fn a_clock_skew_403_is_clock_skewed_and_other_403s_stay_access_denied() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    fake.seed("skew/k", b"present");

    let skewed = |op: &str, error: StoreError| {
        assert!(
            matches!(error, StoreError::ClockSkewed(_)),
            "{op}: a 403 RequestTimeTooSkewed must map to ClockSkewed, got {error:?}"
        );
        assert!(
            !error.is_retryable(),
            "{op}: ClockSkewed is not retryable at runtime: {error:?}"
        );
    };

    fake.script(Op::Get, [Fault::Forbidden("RequestTimeTooSkewed")]);
    skewed(
        "GET",
        store.get("skew/k", GetRange::Full).await.expect_err("get"),
    );
    fake.script(Op::Put, [Fault::Forbidden("RequestTimeTooSkewed")]);
    skewed(
        "PUT",
        store
            .put(
                "skew/new",
                Bytes::from_static(b"payload"),
                PutOptions::create_if_absent(),
            )
            .await
            .expect_err("put"),
    );
    fake.script(Op::List, [Fault::Forbidden("RequestTimeTooSkewed")]);
    skewed("LIST", store.list("skew/", None).await.expect_err("list"));
    assert_eq!(
        fake.count(Op::Get),
        1,
        "a clock-skew 403 GET is not retried"
    );
    assert_eq!(
        fake.count(Op::Put),
        1,
        "a clock-skew 403 PUT is not retried"
    );
    assert_eq!(
        fake.count(Op::List),
        1,
        "a clock-skew 403 LIST is not retried"
    );

    fake.script(Op::Head, [Fault::Forbidden("RequestTimeTooSkewed")]);
    let head = store.head("skew/k").await.expect_err("head");
    assert!(
        matches!(head, StoreError::AccessDenied(_)),
        "a HEAD 403 carries no code, so it stays AccessDenied, got {head:?}"
    );

    for code in ["AccessDenied", "SignatureDoesNotMatch"] {
        fake.script(Op::Get, [Fault::Forbidden(code)]);
        let get = store.get("skew/k", GetRange::Full).await.expect_err("get");
        assert!(
            matches!(get, StoreError::AccessDenied(_)),
            "a GET 403 {code} must stay AccessDenied, got {get:?}"
        );
        fake.script(Op::List, [Fault::Forbidden(code)]);
        let list = store.list("skew/", None).await.expect_err("list");
        assert!(
            matches!(list, StoreError::AccessDenied(_)),
            "a LIST 403 {code} must stay AccessDenied, got {list:?}"
        );
    }
}

/// `S3Store::delete` is one `DeleteObjects` POST naming only the key: never a
/// path `DELETE`, and never a `versionId`, which is why a versioned bucket
/// answers it with a delete marker rather than removing a version.
#[tokio::test]
async fn a_delete_is_one_delete_objects_request_with_no_version_id() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    fake.seed("fault/deleted", b"present");

    store
        .delete("fault/deleted")
        .await
        .expect("a delete the endpoint accepts must succeed");

    let bulk = fake.requests(Op::DeleteObjects);
    assert_eq!(
        bulk.len(),
        1,
        "one delete must be one DeleteObjects request"
    );
    let body = bulk[0]
        .delete_body
        .as_deref()
        .expect("a DeleteObjects request records its body");
    assert_eq!(
        delete_objects_entries(body),
        ["<Key>fault/deleted</Key>"],
        "the body must carry exactly one Object element naming only the key: {body}"
    );
    for planted in [
        "<Delete><VersionId/><Object><Key>k</Key></Object></Delete>",
        "<Delete><Object><Key>k</Key></Object><VersionId id=\"v\">v1</VersionId></Delete>",
        "<Delete><Object><Key>k</Key></Object><VersionId\n>v1</VersionId></Delete>",
    ] {
        assert!(
            has_version_id_element(planted),
            "the VersionId check must see a VersionId element outside Object: {planted}"
        );
    }
    assert!(
        !has_version_id_element("<Delete><Object><Key>k</Key></Object></Delete>"),
        "the VersionId check must pass a body with no VersionId element"
    );
    assert!(
        !has_version_id_element(body),
        "a delete must carry no VersionId element, open, self-closing or \
         attributed, inside or outside Object: {body}"
    );
    assert_eq!(
        bulk[0].version_id, None,
        "a delete must carry no versionId query parameter"
    );
    assert_eq!(fake.count(Op::Delete), 0, "no path DELETE may be sent");
    assert_eq!(fake.object("fault/deleted"), None);
}

/// S3 refuses one key of a `DeleteObjects` request inside a 200 response, and
/// `object_store` surfaces that as an untyped `Generic` error. A per-key
/// `AccessDenied` (a deny policy, a missing `s3:DeleteObject`) must still reach
/// the caller as `AccessDenied`, the class the sweep tolerates per chain,
/// rather than as a retryable error that fails the whole pass.
#[tokio::test]
async fn a_per_key_access_denied_in_delete_objects_is_access_denied() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    fake.seed("fault/denied", b"kept");
    fake.always(
        Op::DeleteObjects,
        Fault::DeleteKeyError {
            code: "AccessDenied",
            message: "Access Denied",
        },
    );

    let error = store
        .delete("fault/denied")
        .await
        .expect_err("a per-key AccessDenied must fail the delete");
    assert!(
        matches!(error, StoreError::AccessDenied(_)),
        "a per-key AccessDenied must map to AccessDenied, got {error:?}"
    );
    assert!(!error.is_retryable(), "{error:?} must not be retryable");
    assert_eq!(fake.count(Op::DeleteObjects), 1, "a refusal is not retried");
    assert!(fake.object("fault/denied").is_some());
}

/// Every per-key code with a mapping, by the HTTP status S3 documents for it,
/// classified the way the single-request path classifies that status: 403 is
/// `AccessDenied`, 404 is the idempotent missing-key success, 412 is
/// `PreconditionFailed`, 503 is `Throttled`. A code with no mapping (here the
/// 400 `InvalidArgument`) keeps the `Generic` classification, `Transient`. A
/// per-key `SlowDown` never reaches the mapping: `object_store` retries the
/// request, so one scripted `SlowDown` costs a second request and succeeds.
#[tokio::test]
async fn per_key_delete_objects_codes_map_by_their_http_status() {
    let fake = FakeS3::start().await;
    let store = fake.store();

    fake.script(
        Op::DeleteObjects,
        [Fault::DeleteKeyError {
            code: "SlowDown",
            message: "Please reduce your request rate.",
        }],
    );
    store
        .delete("fault/codes")
        .await
        .expect("object_store retries a per-key SlowDown");
    assert_eq!(fake.count(Op::DeleteObjects), 2, "SlowDown then success");

    let denied = [
        "AccessDenied",
        "AllAccessDisabled",
        "AccountProblem",
        "InvalidAccessKeyId",
        "InvalidObjectState",
        "SignatureDoesNotMatch",
    ];
    for code in denied {
        fake.script(
            Op::DeleteObjects,
            [Fault::DeleteKeyError {
                code,
                message: "refused",
            }],
        );
        let error = store.delete("fault/codes").await.expect_err(code);
        assert!(
            matches!(error, StoreError::AccessDenied(_)),
            "{code} must map to AccessDenied, got {error:?}"
        );
    }

    fake.script(
        Op::DeleteObjects,
        [Fault::DeleteKeyError {
            code: "NoSuchKey",
            message: "The specified key does not exist.",
        }],
    );
    store
        .delete("fault/codes")
        .await
        .expect("a per-key NoSuchKey is an idempotent delete");

    let cases = [
        ("PreconditionFailed", "precondition"),
        ("ServiceUnavailable", "throttled"),
        ("InvalidArgument", "transient"),
    ];
    for (code, want) in cases {
        fake.script(
            Op::DeleteObjects,
            [Fault::DeleteKeyError {
                code,
                message: "refused",
            }],
        );
        let error = store.delete("fault/codes").await.expect_err(code);
        let got = match error {
            StoreError::PreconditionFailed => "precondition",
            StoreError::Throttled { .. } => "throttled",
            StoreError::Transient(_) => "transient",
            ref other => panic!("{code} mapped to {other:?}"),
        };
        assert_eq!(got, want, "{code} classified as {error:?}");
    }
}

/// A `DeleteObjects` against a bucket that does not exist is refused as a
/// whole: S3 answers 404 `NoSuchBucket` before it looks at any key. That must
/// fail the delete with a non-retryable `Permanent`, never read as the
/// idempotent missing-key success, or a sweep counts every key of a deleted
/// bucket as deleted.
#[tokio::test]
async fn a_delete_answered_no_such_bucket_fails_permanent() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    fake.seed("fault/no-bucket", b"kept");
    fake.always(Op::DeleteObjects, Fault::NotFoundCode("NoSuchBucket"));

    let error = store
        .delete("fault/no-bucket")
        .await
        .expect_err("a delete answered NoSuchBucket must fail");
    assert!(
        matches!(error, StoreError::Permanent(_)),
        "NoSuchBucket on DeleteObjects must map to Permanent, got {error:?}"
    );
    assert!(!error.is_retryable(), "{error:?} must not be retryable");
    assert_eq!(fake.count(Op::DeleteObjects), 1, "a 404 is not retried");
    assert!(fake.object("fault/no-bucket").is_some());
}

/// The same refusal reported per key inside a 200 `DeleteResult`, which an
/// S3-compatible endpoint could send in place of the whole-request 404. A
/// missing bucket must not read as a deleted key on that path either.
#[tokio::test]
async fn a_per_key_no_such_bucket_in_delete_objects_fails_permanent() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    fake.always(
        Op::DeleteObjects,
        Fault::DeleteKeyError {
            code: "NoSuchBucket",
            message: "The specified bucket does not exist",
        },
    );

    let error = store
        .delete("fault/no-bucket-per-key")
        .await
        .expect_err("a per-key NoSuchBucket must fail the delete");
    assert!(
        matches!(error, StoreError::Permanent(_)),
        "a per-key NoSuchBucket must map to Permanent, got {error:?}"
    );
}

/// A whole-request 404 `NoSuchKey` on a delete is still the idempotent
/// missing-key success, and on a get still `NotFound`: only the bucket code
/// changes class.
#[tokio::test]
async fn no_such_key_still_reads_as_not_found_on_delete_and_get() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    fake.seed("fault/no-key", b"served only if the fault is skipped");
    fake.script(Op::DeleteObjects, [Fault::NotFoundCode("NoSuchKey")]);
    fake.script(Op::Get, [Fault::NotFoundCode("NoSuchKey")]);

    store
        .delete("fault/no-key")
        .await
        .expect("a delete answered NoSuchKey is an idempotent success");
    let error = store
        .get("fault/no-key", GetRange::Full)
        .await
        .expect_err("a get answered NoSuchKey must fail");
    assert!(
        matches!(error, StoreError::NotFound),
        "NoSuchKey on GET must map to NotFound, got {error:?}"
    );
    assert_eq!(fake.count(Op::DeleteObjects), 1);
    assert_eq!(fake.count(Op::Get), 1);
}

/// A get answered `NoSuchBucket` is not a missing object: the 404 body carries
/// the code, and the read fails `Permanent` instead of `NotFound`.
#[tokio::test]
async fn a_get_answered_no_such_bucket_is_not_a_missing_object() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    fake.seed("fault/get-no-bucket", b"never served");
    fake.always(Op::Get, Fault::NotFoundCode("NoSuchBucket"));

    let error = store
        .get("fault/get-no-bucket", GetRange::Full)
        .await
        .expect_err("a get answered NoSuchBucket must fail");
    assert!(
        matches!(error, StoreError::Permanent(_)),
        "NoSuchBucket on GET must map to Permanent, got {error:?}"
    );
    assert_eq!(fake.count(Op::Get), 1, "a 404 is not retried");
}

/// A HEAD response has no body, so the `NoSuchBucket` code the endpoint sent
/// never reaches the client, and `head` and `pin_of` cannot tell a missing
/// bucket from a missing key without a second request. This pins that limit:
/// the fault was served, one HEAD went out, and the answer is `NotFound`.
#[tokio::test]
async fn a_head_answered_no_such_bucket_reads_as_not_found_for_lack_of_a_body() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    fake.seed("fault/head-no-bucket", b"never served");
    fake.always(Op::Head, Fault::NotFoundCode("NoSuchBucket"));

    let head = store
        .head("fault/head-no-bucket")
        .await
        .expect_err("a head answered 404 must fail");
    assert!(
        matches!(head, StoreError::NotFound),
        "a bodiless 404 carries no code to classify, got {head:?}"
    );
    let pin = store
        .pin_of("fault/head-no-bucket")
        .await
        .expect_err("a pin_of answered 404 must fail");
    assert!(
        matches!(pin, StoreError::NotFound),
        "a bodiless 404 carries no code to classify, got {pin:?}"
    );
    let heads = fake.requests(Op::Head);
    assert_eq!(heads.len(), 2, "one HEAD per call, no follow-up probe");
    assert!(
        heads
            .iter()
            .all(|seen| seen.fault == Some(Fault::NotFoundCode("NoSuchBucket"))),
        "every HEAD must have been answered NoSuchBucket"
    );
}

/// Every other operation that reaches the bucket fails `Permanent` on
/// `NoSuchBucket`: `put` and multipart creation, part upload and completion
/// (where `object_store` reports the 404 as `NotFound`), and `list` and
/// `list_delimited` (where it reports the 404 as a `Generic` error that would
/// otherwise classify as a retryable `Transient`).
#[tokio::test]
async fn no_such_bucket_is_permanent_on_put_list_and_multipart() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    let permanent = |what: &str, error: StoreError| {
        assert!(
            matches!(error, StoreError::Permanent(_)),
            "NoSuchBucket on {what} must map to Permanent, got {error:?}"
        );
    };

    fake.script(Op::Put, [Fault::NotFoundCode("NoSuchBucket")]);
    let put = store
        .put(
            "fault/put-no-bucket",
            Bytes::from_static(b"payload"),
            PutOptions::default(),
        )
        .await
        .expect_err("put");
    permanent("PUT", put);

    fake.script(Op::List, [Fault::NotFoundCode("NoSuchBucket")]);
    permanent("LIST", store.list("fault/", None).await.expect_err("list"));
    fake.script(Op::List, [Fault::NotFoundCode("NoSuchBucket")]);
    permanent(
        "delimited LIST",
        store
            .list_delimited("fault/")
            .await
            .expect_err("list_delimited"),
    );

    fake.script(Op::CreateMultipart, [Fault::NotFoundCode("NoSuchBucket")]);
    let create = match store.put_multipart("fault/mp-no-bucket").await {
        Ok(_) => panic!("CreateMultipartUpload answered NoSuchBucket must fail"),
        Err(error) => error,
    };
    permanent("CreateMultipartUpload", create);

    fake.script(Op::UploadPart, [Fault::NotFoundCode("NoSuchBucket")]);
    let mut upload = store
        .put_multipart("fault/mp-no-bucket")
        .await
        .expect("CreateMultipartUpload must succeed");
    let part = upload
        .put_part(Bytes::from_static(b"one small part"), None)
        .await
        .expect_err("put_part");
    permanent("UploadPart", part);
    let _ = upload.abort().await;

    fake.script(Op::CompleteMultipart, [Fault::NotFoundCode("NoSuchBucket")]);
    let mut upload = store
        .put_multipart("fault/mp-no-bucket")
        .await
        .expect("CreateMultipartUpload must succeed");
    upload
        .put_part(Bytes::from_static(b"one small part"), None)
        .await
        .expect("the only part must upload");
    let complete = upload.complete().await.expect_err("complete");
    permanent("CompleteMultipartUpload", complete);

    assert_eq!(fake.count(Op::Put), 1, "a 404 is not retried");
    assert_eq!(fake.count(Op::List), 2, "a 404 is not retried");
    assert_eq!(fake.count(Op::CompleteMultipart), 1, "a 404 is not retried");
    assert_eq!(fake.object("fault/put-no-bucket"), None);
    assert_eq!(fake.object("fault/mp-no-bucket"), None);
}

/// An endpoint that throttles forever eventually gives up, and the error that
/// surfaces is retryable (so the caller's own backoff loop can take over)
/// rather than `Permanent`. The attempt count proves the client exhausted a
/// retry budget instead of failing on the first response.
///
/// **Retry classification per docs/object-store-contract.md.** The contract
/// classifies a throttle as `Throttled { retry_after_ms }`, and `s3.rs`'s
/// tier-2 heuristic has a branch for exactly that ("too many requests",
/// "service unavailable", "slow down", "throttl"). Over real HTTP the error
/// text `classify_generic` sees is
/// `object_store`'s `RetryError` `Display`, which writes `", after {retries}
/// retries, max_retries: {n}, retry_timeout: {d} "` whenever `retries != 0`.
/// That literal `retry_timeout` substring once shadowed the throttle branch
/// (the bare `timeout` check ran first), classifying every exhausted-retry
/// throttle as `Timeout`; #1105 reordered the heuristic so the throttle branch
/// wins. The assertion below now pins `Throttled` specifically.
#[tokio::test]
async fn persistent_slow_down_surfaces_throttled_after_retrying() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    fake.seed("fault/always-slow", b"never served");
    fake.always(Op::Get, Fault::SlowDown);

    let error = store
        .get("fault/always-slow", GetRange::Full)
        .await
        .expect_err("an endpoint that only ever throttles must eventually fail the get");
    assert!(
        matches!(error, StoreError::Throttled { .. }),
        "a persistent SlowDown must surface as Throttled per the contract \
         (#1105: retry_timeout no longer shadows the throttle branch), \
         got {error:?}"
    );
    assert!(
        error.is_retryable(),
        "a throttled endpoint must leave the caller a retryable error, got {error:?}"
    );
    // Bounded below rather than pinned: the exact budget is object_store's
    // default (10 retries), which a dependency bump may change; what must not
    // change is that a throttled request is retried many times before the
    // adapter gives up.
    assert!(
        fake.count(Op::Get) >= 4,
        "a throttled GET must be retried repeatedly, saw {} attempts",
        fake.count(Op::Get)
    );
}

/// Repeated throttling makes the pause between attempts grow. Asserted on the
/// gaps the *server* measured between consecutive GETs, through
/// [`backoff_growth_verdict`], which rejects both an immediate-retry client and
/// a fixed-delay one.
#[tokio::test]
async fn backoff_grows_between_throttled_attempts() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    fake.seed("fault/backoff", b"served after six throttles");
    fake.script(Op::Get, [Fault::SlowDown; 6]);

    store
        .get("fault/backoff", GetRange::Full)
        .await
        .expect("the seventh attempt must succeed");

    let gaps = fake.gaps(Op::Get);
    assert_eq!(
        gaps.len(),
        6,
        "six faults plus one success must leave six inter-attempt gaps"
    );
    if let Err(why) = backoff_growth_verdict(&gaps) {
        panic!("observed retry gaps are not exponential backoff: {why}");
    }
}

/// A connection that dies mid-response is not covered by any retry layer (the
/// response headers already said 200), so it reaches the caller. The contract
/// requires it to arrive as a retryable error, which is what lets a caller's
/// own backoff loop recover; a `Permanent` here would strand a healthy object.
#[tokio::test]
async fn connection_dropped_mid_response_surfaces_retryable() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    fake.seed("fault/truncated", b"body the client never fully receives");
    fake.always(Op::Get, Fault::DropMidResponse);

    let error = store
        .get("fault/truncated", GetRange::Full)
        .await
        .expect_err("a truncated response body must not be reported as a successful read");
    assert!(
        error.is_retryable(),
        "a transport failure must be retryable, got {error:?}"
    );
    assert!(
        matches!(
            error,
            StoreError::Transient(_) | StoreError::Timeout | StoreError::Throttled { .. }
        ),
        "a dropped connection must classify as a transport failure, got {error:?}"
    );
}

// ---------------------------------------------------------------------------
// Conditional-write 409 disambiguation (#1302)
// ---------------------------------------------------------------------------

/// The caller-side retry loop the contract names ("Ravel retries a transient
/// conflict"): re-issue a `CreateIfAbsent` PUT while the store returns a
/// retryable error, up to `max_attempts` total tries. Returns the final
/// outcome and the number of PUT calls the loop made. `StoreError::is_retryable`
/// is exactly what routes a `Transient` conditional-request conflict back here,
/// so this stands in for the ingest flush loop and the commit publish path
/// without pulling in either crate.
async fn create_with_retry(
    store: &S3Store,
    key: &str,
    bytes: &'static [u8],
    max_attempts: u32,
) -> (Result<(), StoreError>, u32) {
    let opts = PutOptions::create_if_absent();
    let mut attempts = 0u32;
    loop {
        attempts += 1;
        match store
            .put(key, Bytes::from_static(bytes), opts.clone())
            .await
        {
            Ok(_) => return (Ok(()), attempts),
            Err(e) if e.is_retryable() && attempts < max_attempts => continue,
            Err(e) => return (Err(e), attempts),
        }
    }
}

/// A single 409 `ConditionalRequestConflict` on a `CreateIfAbsent` PUT to an
/// absent key is a transient conflict the AWS PutObject spec says to retry, not
/// a permanent `AlreadyExists`. The adapter's HEAD disambiguation sees the key
/// absent and returns a retryable `Transient`, so the caller loop retries and
/// the second PUT lands the object. The proof is on the server's view: exactly
/// two PUTs (the 409 and the retry) and exactly one HEAD.
///
/// Before the fix, `object_store`'s raw-409-to-`AlreadyExists` mapping surfaced
/// straight through `map_put_error` as `AlreadyExists`, which
/// `create_with_retry` would not retry: the loop would stop at one PUT and the
/// object would never be created.
#[tokio::test]
async fn single_409_on_create_if_absent_is_retried_and_the_put_returns_ok() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    fake.script(Op::Put, [Fault::ConditionalConflict]);

    let (result, attempts) =
        create_with_retry(&store, "conflict/absent", b"created after one conflict", 5).await;
    result.expect("an absent-key 409 must be retried to success");
    assert_eq!(
        attempts, 2,
        "one conflict then one success is exactly two caller attempts"
    );
    assert_eq!(
        fake.count(Op::Put),
        2,
        "exactly two PUTs reached the endpoint: the 409 and the retry"
    );
    assert_eq!(
        fake.count(Op::Head),
        1,
        "exactly one HEAD disambiguated the single 409"
    );
    assert_eq!(
        fake.object("conflict/absent").as_deref(),
        Some(&b"created after one conflict"[..]),
        "the retried PUT landed the caller's exact bytes"
    );
}

/// A 409 on a key that really exists stays `AlreadyExists`: the HEAD finds the
/// key present, so the adapter must not downgrade a genuine collision to a
/// retryable `Transient`. This is the test that keeps the commit-path
/// split-brain guard and the compaction vanished-part guard alive: both rely on
/// a real already-exists surfacing as `AlreadyExists`. Exactly one HEAD, no
/// second PUT, and the stored bytes are the winner's (the split-brain-detection
/// input a caller would GET next is intact).
///
/// Before the fix this passed too (the mapper returned `AlreadyExists`
/// directly); mapping `AlreadyExists` to `Transient` unconditionally — the
/// tempting shortcut the fix deliberately avoids — makes this fail, because the
/// present-key collision would then be retried forever instead of surfacing.
#[tokio::test]
async fn a_409_on_a_key_that_really_exists_stays_already_exists() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    fake.seed("conflict/present", b"the winner's bytes");
    fake.always(Op::Put, Fault::ConditionalConflict);

    let (result, attempts) =
        create_with_retry(&store, "conflict/present", b"the loser's bytes", 5).await;
    let err = result.expect_err("a present-key 409 must surface, not retry to success");
    assert!(
        matches!(err, StoreError::AlreadyExists),
        "a genuine already-exists must stay AlreadyExists, got {err:?}"
    );
    assert!(
        !err.is_retryable(),
        "AlreadyExists is a protocol signal, not a retryable error: {err:?}"
    );
    assert_eq!(
        attempts, 1,
        "AlreadyExists stops the caller loop after exactly one attempt"
    );
    assert_eq!(
        fake.count(Op::Put),
        1,
        "no second PUT: a real collision is never retried"
    );
    assert_eq!(
        fake.count(Op::Head),
        1,
        "exactly one HEAD confirmed the key present"
    );
    assert_eq!(
        fake.object("conflict/present").as_deref(),
        Some(&b"the winner's bytes"[..]),
        "the winner's bytes are untouched, so a subsequent GET sees the collision"
    );
}

/// An endpoint stuck returning 409 for an absent key exhausts the caller's
/// retry budget and surfaces the last conflict as a retryable `Transient`, so
/// the caller's own backoff can take over rather than a permanent
/// `AlreadyExists` stranding the write. The attempt count is pinned exactly:
/// one PUT and one disambiguating HEAD per attempt, and no object ever visible.
#[tokio::test]
async fn persistent_409_surfaces_transient_after_the_retry_budget() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    fake.always(Op::Put, Fault::ConditionalConflict);

    const MAX_ATTEMPTS: u32 = 4;
    let (result, attempts) =
        create_with_retry(&store, "conflict/persistent", b"never lands", MAX_ATTEMPTS).await;
    let err = result.expect_err("a persistent 409 must exhaust the budget and fail");
    assert!(
        matches!(err, StoreError::Transient(_)),
        "each absent-key 409 is a retryable Transient, got {err:?}"
    );
    assert!(
        err.is_retryable(),
        "the surfaced error must be retryable: {err:?}"
    );
    assert_eq!(
        attempts, MAX_ATTEMPTS,
        "the loop ran exactly its budget of attempts"
    );
    assert_eq!(
        fake.count(Op::Put),
        MAX_ATTEMPTS as usize,
        "exactly one PUT per attempt reached the endpoint"
    );
    assert_eq!(
        fake.count(Op::Head),
        MAX_ATTEMPTS as usize,
        "exactly one HEAD disambiguated each 409"
    );
    assert!(
        fake.object("conflict/persistent").is_none(),
        "no object ever became visible under a persistent conflict"
    );
}

/// A 409 whose disambiguating HEAD comes back inconclusive (a 200 the client
/// cannot parse) must surface as a retryable `Transient`, not a terminal
/// `AlreadyExists`: the probe determined nothing, so the key's state is
/// unknown, and the PUT already failed leaving nothing written. The caller
/// loop therefore retries rather than abandoning the write. Counts are pinned
/// exactly: the inconclusive HEAD is not retried inside `object_store` (the
/// header parse fails after its retry loop returns), so each attempt is
/// exactly one PUT and one HEAD.
///
/// This is the discriminating test for the fix. With the pre-fix catch-all
/// (`Err(_) => AlreadyExists`), the inconclusive HEAD's retryable error is
/// swallowed into a terminal `AlreadyExists`: the loop stops after one attempt
/// with a non-retryable error, so the `Transient`, the attempt count, and the
/// HEAD count all change.
#[tokio::test]
async fn a_409_whose_head_probe_is_inconclusive_is_retried_as_transient() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    fake.always(Op::Put, Fault::ConditionalConflict);
    fake.always(Op::Head, Fault::InconclusiveHead);

    const MAX_ATTEMPTS: u32 = 3;
    let (result, attempts) = create_with_retry(
        &store,
        "conflict/inconclusive",
        b"never lands",
        MAX_ATTEMPTS,
    )
    .await;
    let err = result.expect_err("an inconclusive HEAD must not resolve the conflict to success");
    assert!(
        matches!(err, StoreError::Transient(_)),
        "an inconclusive probe leaves the key's state unknown, which is retryable Transient, \
         got {err:?}"
    );
    assert!(
        err.is_retryable(),
        "the surfaced error must be retryable so the caller retries: {err:?}"
    );
    assert_eq!(
        attempts, MAX_ATTEMPTS,
        "a retryable disambiguation must keep the caller loop retrying to its budget"
    );
    assert_eq!(
        fake.count(Op::Put),
        MAX_ATTEMPTS as usize,
        "exactly one PUT per attempt reached the endpoint"
    );
    assert_eq!(
        fake.count(Op::Head),
        MAX_ATTEMPTS as usize,
        "exactly one HEAD per attempt: an inconclusive HEAD is not retried inside object_store"
    );
    assert!(
        fake.object("conflict/inconclusive").is_none(),
        "no object ever became visible: every PUT was refused"
    );
}

/// A 409 whose disambiguating HEAD fails terminally (403 `AccessDenied`) stays
/// `AlreadyExists`: retrying cannot make the probe conclusive, so the
/// conservative terminal verdict is correct and the caller loop stops. The
/// terminal HEAD is not retried inside `object_store` either, so the counts
/// are exactly one PUT and one HEAD.
///
/// Unlike the inconclusive case above, this test also passes under the pre-fix
/// catch-all, which likewise returned `AlreadyExists` for a non-`NotFound`
/// HEAD error: it pins the terminal branch the fix deliberately keeps, so a
/// future change that made a terminal HEAD failure retryable would fail here.
#[tokio::test]
async fn a_409_whose_head_probe_fails_terminally_stays_already_exists() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    fake.always(Op::Put, Fault::ConditionalConflict);
    fake.always(Op::Head, Fault::AccessDenied);

    let (result, attempts) =
        create_with_retry(&store, "conflict/head-denied", b"the loser's bytes", 5).await;
    let err = result.expect_err("a terminal HEAD failure must surface, not retry to success");
    assert!(
        matches!(err, StoreError::AlreadyExists),
        "a terminal HEAD failure cannot make the probe conclusive, so the conservative \
         AlreadyExists stands, got {err:?}"
    );
    assert!(
        !err.is_retryable(),
        "AlreadyExists is a protocol signal, not a retryable error: {err:?}"
    );
    assert_eq!(
        attempts, 1,
        "AlreadyExists stops the caller loop after exactly one attempt"
    );
    assert_eq!(
        fake.count(Op::Put),
        1,
        "no second PUT: a terminal disambiguation is not retried"
    );
    assert_eq!(
        fake.count(Op::Head),
        1,
        "exactly one HEAD: a 403 is not retried inside object_store"
    );
    assert!(
        fake.object("conflict/head-denied").is_none(),
        "no object ever became visible: the PUT was refused"
    );
}

// ---------------------------------------------------------------------------
// Bounded whole-object reads
// ---------------------------------------------------------------------------

/// An [`S3HttpConfig`] whose whole-read cap is 1 MiB, the smallest the adapter
/// uses, so a test-sized object is enough to exercise splitting. The tests
/// that depend on the figure assert it.
fn small_chunk_http() -> S3HttpConfig {
    S3HttpConfig {
        max_whole_read_bytes: 1024 * 1024,
        ..Default::default()
    }
}

/// A distinguishable byte at every offset, so a read that concatenates its
/// pieces in the wrong order, drops one, or overlaps two fails on content and
/// not only on length.
fn patterned(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}

/// A whole-object read of an object above the whole-read cap is split at the
/// cap: no request of it asks for more than the cap.
///
/// The first request is unranged (the only form an endpoint answers with a
/// stored checksum), so the cap is kept by reading `bound` bytes of it and
/// ranging the rest. The assertion is on what the *server* saw: a client that
/// read the unranged body to its end would issue no ranged requests after it,
/// and one that ranged its first request would fail the unranged-first
/// assertion.
#[tokio::test]
async fn whole_object_read_is_split_into_requests_the_timeout_can_carry() {
    let fake = FakeS3::start().await;
    let http = small_chunk_http();
    let bound = http.effective_max_whole_read_bytes();
    assert_eq!(
        bound,
        1024 * 1024,
        "this test's object size is written against a 1 MiB bound"
    );
    let store = fake.store_with_http(http);

    // Deliberately not a multiple of the bound: the final request is short, so
    // an off-by-one in the range arithmetic shows up as wrong bytes.
    let size = 5 * bound + 123;
    let object = patterned(size);
    fake.seed("fault/bounded-read", &object);

    let outcome = store
        .get("fault/bounded-read", GetRange::Full)
        .await
        .expect("a bounded whole-object read must return the object");

    // Complete-object semantics for the caller: same bytes, same total size.
    assert_eq!(outcome.data.len(), size, "every byte of the object arrived");
    assert_eq!(
        &outcome.data[..],
        &object[..],
        "bytes are exact and in order"
    );
    assert_eq!(outcome.total_size, size as u64);

    let gets = fake.requests(Op::Get);
    assert_eq!(
        gets.len(),
        size.div_ceil(bound),
        "the read must be issued as ceil(size / bound) requests, saw {gets:?}"
    );
    // The first request is unranged, so an endpoint that returns a stored
    // checksum only without a `Range` header can return it; the adapter reads
    // `bound` bytes of that body and drops the rest.
    assert_eq!(
        gets[0].range, None,
        "the first request of a whole-object read is unranged, saw {gets:?}"
    );
    for seen in &gets[1..] {
        let len = seen
            .range_len()
            .expect("every request after the first carries a Range header");
        assert!(
            len <= bound as u64,
            "a request asked for {len} bytes, above the {bound}-byte whole-read cap"
        );
    }
    // The ranges pick up exactly where the truncated first body stopped and
    // partition the rest of the object: no gap, no overlap.
    let mut covered: Vec<(u64, u64)> = gets.iter().filter_map(|seen| seen.range).collect();
    covered.sort_unstable();
    let mut next = bound as u64;
    for (start, end) in covered {
        assert_eq!(start, next, "ranges must be contiguous from the bound");
        next = end + 1;
    }
    assert_eq!(
        next, size as u64,
        "the first body and the ranges together must cover exactly the object"
    );
    // No single response carried the whole object, so nothing was verified.
    assert_eq!(
        store.get_unverified(),
        1,
        "a whole-object read split across responses is one unverified read"
    );
    // Unpinned: the continuation requests pin by ETag alone, although the first
    // response reported an `x-amz-version-id` they could have copied (see
    // `the_fake_reports_a_version_id_on_get_and_head`). A `versionId` would need
    // `s3:GetObjectVersion` on Ravel's own versioned bucket, which the shipped
    // IAM templates do not grant.
    for seen in &gets {
        assert_eq!(
            seen.version_id, None,
            "an unpinned whole-object read must send no versionId, saw {seen:?}"
        );
    }
    assert_eq!(
        gets[0].if_match, None,
        "the first request of an unpinned read has no ETag to pin to yet, saw {gets:?}"
    );
    let etag = etag_of(&object);
    for seen in &gets[1..] {
        assert_eq!(
            seen.if_match.as_deref(),
            Some(etag.as_str()),
            "every continuation request pins the first response's ETag, saw {seen:?}"
        );
    }
}

/// Pinning and checksum verification are two independent conditions on one
/// request, not two read paths. So the `get_pinned` form of the split read
/// above must put the caller's pin on *every* request it issues, the unranged
/// first one included: that request pays for a body, and a read whose first
/// request carried no `If-Match` would transfer bytes from whatever version the
/// key holds now and could only compare afterwards. The endpoint here evaluates
/// `If-Match` itself, so a dropped or wrong pin is a 412 on the wire, and the
/// request log pins which requests carried it. The pin comes from `pin_of`, and
/// the fake reports an `x-amz-version-id`, so it carries both halves: every
/// request must carry the ETag as `If-Match` and the version as `versionId`.
///
/// Mutation that fails it: passing `None` instead of `pin` for the first
/// request in `S3Store::get_whole_object` (`self.get_one(key, None, None,
/// Some(self.max_whole_read))`) leaves `gets[0].if_match` at `None`, which the
/// per-request assertion below rejects on its first iteration.
#[tokio::test]
async fn a_caller_pinned_whole_object_read_pins_every_request_including_the_first() {
    let fake = FakeS3::start().await;
    let http = small_chunk_http();
    let bound = http.effective_max_whole_read_bytes();
    let metrics = Arc::new(StoreMetrics::default());
    let store = fake.store_with_http_and_metrics(http, Arc::clone(&metrics));

    // Three requests: the truncated unranged first plus two ranged ones, so the
    // assertion covers a continuation set with more than one member.
    let size = 2 * bound + 77;
    let object = patterned(size);
    fake.seed("fault/pinned-read", &object);

    let (_, pin) = store
        .pin_of("fault/pinned-read")
        .await
        .expect("the pin of a seeded object");
    let etag = etag_of(&object);
    assert_eq!(
        pin.etag, etag,
        "the pin must carry the endpoint's own ETag verbatim"
    );
    assert_eq!(
        pin.version.as_deref(),
        Some(VERSION_ID),
        "pin_of must record the endpoint's x-amz-version-id as the selector"
    );

    let read = store
        .get_pinned("fault/pinned-read", GetRange::Full, &pin)
        .await
        .expect("a matching pin serves the whole object");
    assert_eq!(
        &read.outcome.data[..],
        &object[..],
        "a pinned whole-object read returns every byte, in order"
    );
    assert_eq!(
        read.pin, pin,
        "the read reports the pin it was served under"
    );

    let gets = fake.requests(Op::Get);
    assert_eq!(
        gets.len(),
        size.div_ceil(bound),
        "the pinned read is split the same way an unpinned one is, saw {gets:?}"
    );
    assert_eq!(
        gets[0].range, None,
        "the first request stays unranged, so the endpoint can return its stored \
         checksum, saw {gets:?}"
    );
    for seen in &gets {
        assert_eq!(
            seen.if_match.as_deref(),
            Some(pin.etag.as_str()),
            "every request of a caller-pinned read carries the pin's ETag as \
             If-Match, saw {seen:?}"
        );
        assert_eq!(
            seen.version_id, pin.version,
            "every request of a caller-pinned read selects the pin's version, \
             saw {seen:?}"
        );
    }
    // `ravel_store_get_unverified_total` counts a full-object read once per
    // logical read when no single response carried the whole object under a
    // checksum this adapter can recompute: no checksum header, a digest it
    // cannot recompute, or a read split across bounded requests. A caller's
    // ranged read never counts, and neither does the HEAD behind `pin_of`. This
    // read is split: its unranged first response carries the stored checksum
    // but not the whole object, so the read counts exactly once, not once per
    // request and not zero times.
    assert_eq!(
        metrics.snapshot().get_unverified,
        1,
        "a split pinned read is one unverified read"
    );
}

/// The precondition the two split-read tests above rest on: the fake reports an
/// `x-amz-version-id` on a GET and on a HEAD, and the store surfaces it as a
/// pin's selector. Without it, "no request of an unpinned read carries a
/// `versionId`" would hold of a store that copies whatever version it saw.
#[tokio::test]
async fn the_fake_reports_a_version_id_on_get_and_head() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    fake.seed("fault/versioned", b"a small versioned object");

    let (_, pin) = store
        .pin_of("fault/versioned")
        .await
        .expect("HEAD of a seeded object");
    assert_eq!(
        pin.version.as_deref(),
        Some(VERSION_ID),
        "HEAD, got {pin:?}"
    );

    let read = store
        .get_with_pin("fault/versioned", GetRange::Full)
        .await
        .expect("GET of a seeded object");
    assert_eq!(
        read.pin.version.as_deref(),
        Some(VERSION_ID),
        "GET, got {:?}",
        read.pin
    );
}

/// An object `S3Store`'s split whole-object read uses: three requests at the
/// 1 MiB bound of [`small_chunk_http`], so a continuation set of two follows
/// the unranged first request.
fn seed_split_object(fake: &FakeS3, key: &str) -> Vec<u8> {
    let object = patterned(2 * small_chunk_http().effective_max_whole_read_bytes() + 77);
    fake.seed(key, &object);
    object
}

/// docs/object-store-contract.md: an object overwritten between a split read's
/// first request and its continuations fails the read instead of splicing two
/// versions, and for an *unpinned* read that failure is `Transient`, because a
/// fresh read sees one consistent version. The fake replaces the object right
/// after serving the first request, so every continuation's `If-Match` (the
/// first response's ETag) is refused with a 412.
#[tokio::test]
async fn an_unpinned_split_read_overwritten_mid_read_is_transient() {
    let fake = FakeS3::start().await;
    let store = fake.store_with_http(small_chunk_http());
    let object = seed_split_object(&fake, "fault/overwritten-unpinned");
    fake.script(Op::Get, [Fault::OverwriteAfterServing]);

    let err = store
        .get("fault/overwritten-unpinned", GetRange::Full)
        .await
        .expect_err("a read that spans an overwrite must fail");
    assert!(matches!(err, StoreError::Transient(_)), "got {err:?}");

    let gets = fake.requests(Op::Get);
    assert_eq!(
        gets[0].fault,
        Some(Fault::OverwriteAfterServing),
        "the overwrite must have happened after the first request, saw {gets:?}"
    );
    assert_ne!(
        fake.object("fault/overwritten-unpinned").as_deref(),
        Some(&object[..]),
        "the fake must really hold a different object now"
    );
    let etag = etag_of(&object);
    assert!(
        gets.len() > 1
            && gets[1..]
                .iter()
                .all(|seen| seen.if_match.as_deref() == Some(etag.as_str())),
        "the refused continuations carried the first response's ETag, saw {gets:?}"
    );
}

/// The rule the continuation's error mapping carries: a refused precondition on
/// a *caller-pinned* read stays `PreconditionFailed`, never the `Transient` of
/// the unpinned case above. The caller named one identity, so a retry would
/// only be refused again. The pin is an ETag alone, the pin a grant records on
/// an unversioned bucket, for which the contract makes an overwrite
/// `PreconditionFailed`; this fake does not select by `versionId`, so a pin
/// with a version would get the same 412 here, where a versioned S3 bucket
/// would keep serving the pinned version.
///
/// Mutation that fails it: dropping the `if pin.is_none()` guard from the
/// continuation's `PreconditionFailed` arm in `S3Store::get_whole_object`
/// reports `Transient` here.
#[tokio::test]
async fn a_caller_pinned_split_read_overwritten_mid_read_stays_precondition_failed() {
    let fake = FakeS3::start().await;
    let store = fake.store_with_http(small_chunk_http());
    let object = seed_split_object(&fake, "fault/overwritten-pinned");
    let pin = Pin::etag(etag_of(&object));
    fake.script(Op::Get, [Fault::OverwriteAfterServing]);

    let err = store
        .get_pinned("fault/overwritten-pinned", GetRange::Full, &pin)
        .await
        .expect_err("a pinned read that spans an overwrite must fail");
    assert!(matches!(err, StoreError::PreconditionFailed), "got {err:?}");

    let gets = fake.requests(Op::Get);
    assert_eq!(
        gets[0].fault,
        Some(Fault::OverwriteAfterServing),
        "the first request was served and the overwrite followed it, saw {gets:?}"
    );
    assert!(
        gets.len() > 1,
        "the refusal came from a continuation, not the first request, saw {gets:?}"
    );
}

/// A pin that does not match the object is refused by the first request, the
/// unranged one, before any body is paid for and before any continuation is
/// issued: exactly one GET reaches the endpoint, carrying the wrong ETag.
///
/// Mutation that fails it: passing `None` instead of `pin` for the first
/// request in `S3Store::get_whole_object` lets that request succeed, so the
/// refusal only comes from the continuations and the request count is 3.
#[tokio::test]
async fn a_wrong_etag_pinned_full_read_fails_on_the_first_request() {
    let fake = FakeS3::start().await;
    let store = fake.store_with_http(small_chunk_http());
    seed_split_object(&fake, "fault/wrong-pin");
    let pin = Pin::etag("\"not-this-object\"");

    let err = store
        .get_pinned("fault/wrong-pin", GetRange::Full, &pin)
        .await
        .expect_err("a pin naming another object must be refused");
    assert!(matches!(err, StoreError::PreconditionFailed), "got {err:?}");

    let gets = fake.requests(Op::Get);
    assert_eq!(
        gets.len(),
        1,
        "one refused request and no more, saw {gets:?}"
    );
    assert_eq!(
        gets[0].range, None,
        "the refused request is the unranged first"
    );
    assert_eq!(gets[0].if_match.as_deref(), Some(pin.etag.as_str()));
}

/// The cost of the fix is bounded to objects that need it: an object at or
/// under the chunk bound is still exactly one request, as it was before.
/// Pinned because a request is the expensive unit on this store, and the
/// overwhelming majority of reads here (footers, index objects, commit
/// records) sit far below the bound.
#[tokio::test]
async fn whole_object_read_below_the_bound_stays_one_request() {
    let fake = FakeS3::start().await;
    let http = small_chunk_http();
    let bound = http.effective_max_whole_read_bytes();
    let store = fake.store_with_http(http);

    let object = patterned(bound);
    fake.seed("fault/exactly-one-chunk", &object);

    let outcome = store
        .get("fault/exactly-one-chunk", GetRange::Full)
        .await
        .expect("an object at the bound must read in one request");
    assert_eq!(&outcome.data[..], &object[..]);
    assert_eq!(
        fake.count(Op::Get),
        1,
        "an object at or below the bound costs exactly one request"
    );
    assert_eq!(
        store.get_unverified(),
        0,
        "an object that fits one unranged response is verified"
    );
}

/// A zero-byte object has no satisfiable range, and a ranged request for one is
/// a 416. The unranged first request needs no fallback for it: the empty body
/// is a legal 200, so the read is one request, and the stored checksum of the
/// empty object comes back with it and is verified.
#[tokio::test]
async fn whole_object_read_of_an_empty_object_is_one_unranged_request() {
    let fake = FakeS3::start().await;
    let store = fake.store_with_http(small_chunk_http());
    fake.seed("fault/empty", b"");

    let outcome = store
        .get("fault/empty", GetRange::Full)
        .await
        .expect("a zero-byte object must read as an empty object, not an InvalidRange error");
    assert!(outcome.data.is_empty());
    assert_eq!(outcome.total_size, 0);

    let gets = fake.requests(Op::Get);
    assert_eq!(gets.len(), 1, "one unranged request, saw {gets:?}");
    assert_eq!(gets[0].range, None, "the request must be unranged");
    assert_eq!(store.get_unverified(), 0, "the empty object was verified");
}

/// A caller-supplied range is passed through untouched, however large. The
/// caller sized that request itself, and splitting it here would hide the cost
/// from the code that chose it; the bound exists for `GetRange::Full`, which
/// carries no caller-chosen size.
#[tokio::test]
async fn a_caller_supplied_range_is_never_split() {
    let fake = FakeS3::start().await;
    let http = small_chunk_http();
    let bound = http.effective_max_whole_read_bytes();
    let store = fake.store_with_http(http);

    let object = patterned(4 * bound);
    fake.seed("fault/caller-range", &object);

    let wanted = 3 * bound;
    let outcome = store
        .get("fault/caller-range", GetRange::Range(0, wanted as u64))
        .await
        .expect("a caller range must be served");
    assert_eq!(&outcome.data[..], &object[..wanted]);

    let gets = fake.requests(Op::Get);
    assert_eq!(
        gets.len(),
        1,
        "one caller range is one request, saw {gets:?}"
    );
    assert_eq!(gets[0].range_len(), Some(wanted as u64));
}

/// The whole-read cap is a setting, clamped by the adapter. The default is
/// 64 MiB (67 108 864 bytes), used unclamped. The upper limit is what the
/// request timeout less the 6 s allowance carries at 4.8 MB/s: 67 200 000
/// bytes at the default 20 s, which admits 64 MiB. The lower limit is 1 MiB,
/// and it wins where the two cross.
#[test]
fn the_whole_read_cap_is_a_setting_clamped_to_its_bounds() {
    const MIB: usize = 1024 * 1024;
    let with_cap = |max_whole_read_bytes| S3HttpConfig {
        max_whole_read_bytes,
        ..Default::default()
    };

    let default = S3HttpConfig::default();
    assert_eq!(default.max_whole_read_bytes, 64 * MIB);
    assert_eq!(default.effective_max_whole_read_bytes(), 64 * MIB);
    assert_eq!(default.max_whole_read_bytes_limit(), 67_200_000);
    assert_eq!(default.request_timeout, Duration::from_secs(20));

    for (set, used) in [
        (64 * MIB, 64 * MIB),
        (40 * MIB, 40 * MIB),
        (MIB, MIB),
        (67_200_000, 67_200_000),
        (67_200_001, 67_200_000),
        (usize::MAX, 67_200_000),
        (MIB - 1, MIB),
        (0, MIB),
    ] {
        assert_eq!(
            with_cap(set).effective_max_whole_read_bytes(),
            used,
            "a cap of {set}"
        );
    }

    // The upper limit follows the configured request timeout.
    let longer = S3HttpConfig {
        request_timeout: Duration::from_secs(36),
        max_whole_read_bytes: 128 * MIB,
        ..Default::default()
    };
    assert_eq!(longer.max_whole_read_bytes_limit(), 144_000_000);
    assert_eq!(longer.effective_max_whole_read_bytes(), 128 * MIB);
    let shorter = S3HttpConfig {
        request_timeout: Duration::from_secs(7),
        ..Default::default()
    };
    assert_eq!(shorter.max_whole_read_bytes_limit(), 4_800_000);
    assert_eq!(shorter.effective_max_whole_read_bytes(), 4_800_000);
    // At or under the allowance nothing fits, and the 1 MiB floor is used.
    let tight = S3HttpConfig {
        request_timeout: Duration::from_secs(1),
        ..Default::default()
    };
    assert_eq!(tight.max_whole_read_bytes_limit(), 0);
    assert_eq!(tight.effective_max_whole_read_bytes(), MIB);
}

// ---------------------------------------------------------------------------
// The whole-read cap, and a failed body continued by object_store (ADR-5259)
// ---------------------------------------------------------------------------

const MIB: usize = 1024 * 1024;

/// A store on `http` reporting into a fresh metrics handle.
fn metered_store(fake: &FakeS3, http: S3HttpConfig) -> (S3Store, Arc<StoreMetrics>) {
    let metrics = Arc::new(StoreMetrics::default());
    let store = fake.store_with_http_and_metrics(http, Arc::clone(&metrics));
    (store, metrics)
}

/// Whole-object reads of `sizes` through a store on `http`: each read returns
/// the object, tallies exactly `requests`, which the endpoint logged for the
/// key and which is `ceil(size / cap)`, and is verified exactly when it is
/// one request.
async fn assert_whole_reads_split_at(http: S3HttpConfig, cap: usize, sizes: &[(usize, u64)]) {
    let fake = FakeS3::start().await;
    assert_eq!(http.effective_max_whole_read_bytes(), cap);
    let (store, metrics) = metered_store(&fake, http);

    for (index, &(size, requests)) in sizes.iter().enumerate() {
        assert_eq!(
            size.div_ceil(cap).max(1) as u64,
            requests,
            "{size} bytes at a {cap}-byte cap"
        );
        let key = format!("cap/object-{index}");
        let object = patterned(size);
        fake.seed(&key, &object);
        let attempts_before = get_attempts(&metrics);
        let unverified_before = store.get_unverified();

        let tally = RequestTally::new();
        let outcome = tally
            .scope(store.get(&key, GetRange::Full))
            .await
            .expect("a whole-object read must succeed");

        assert!(outcome.data[..] == object[..], "{size} bytes: wrong bytes");
        assert_eq!(tally.requests(), requests, "{size} bytes");
        let gets = gets_of(&fake, &key);
        assert_eq!(gets.len() as u64, requests, "{size} bytes");
        assert_eq!(gets[0].range, None, "{size} bytes: the first is unranged");
        for seen in &gets[1..] {
            let len = seen.range_len().expect("a continuation is ranged");
            assert!(len <= cap as u64, "{size} bytes: a request asked for {len}");
        }
        assert_eq!(
            get_attempts(&metrics) - attempts_before,
            requests,
            "{size} bytes"
        );
        assert_eq!(
            store.get_unverified() - unverified_before,
            u64::from(requests > 1),
            "{size} bytes: one response is verified, a split read is counted unverified"
        );
    }
}

/// With the cap at 64 MiB a whole-object read at or under it is exactly one
/// request, verified against its stored checksum, and one above it is
/// `ceil(size / cap)` requests. The 40 MiB object is five 8 MiB multipart
/// parts' worth: one request for it means the cap is no longer held at the
/// part size.
#[tokio::test]
async fn at_a_64_mib_cap_an_object_up_to_the_cap_is_one_verified_request() {
    let http = S3HttpConfig {
        max_whole_read_bytes: 64 * MIB,
        ..Default::default()
    };
    assert_whole_reads_split_at(
        http,
        64 * MIB,
        &[(40 * MIB, 1), (64 * MIB, 1), (64 * MIB + 123, 2)],
    )
    .await;
}

/// At an 8 MiB cap, the default before ADR-5259 task T3 and still a value a
/// deployment can set: one request up to 8 MiB, `ceil(size / 8 MiB)` above it.
#[tokio::test]
async fn at_an_8_mib_cap_a_whole_object_read_is_split_at_8_mib() {
    assert_whole_reads_split_at(
        S3HttpConfig {
            max_whole_read_bytes: 8 * MIB,
            ..Default::default()
        },
        8 * MIB,
        &[
            (77, 1),
            (8 * MIB, 1),
            (8 * MIB + 1, 2),
            (16 * MIB, 2),
            (20 * MIB, 3),
        ],
    )
    .await;
}

/// The whole-read cap at 64 MiB under the default 20 s request timeout.
fn cap_64_mib_http() -> S3HttpConfig {
    let http = S3HttpConfig {
        max_whole_read_bytes: 64 * MIB,
        ..Default::default()
    };
    assert_eq!(http.request_timeout, Duration::from_secs(20));
    assert_eq!(http.effective_max_whole_read_bytes(), 64 * MIB);
    http
}

/// With the cap at 64 MiB, a whole read of a 40 MiB object whose body is cut
/// after its first 20 MiB (20 971 520 bytes) completes. `object_store`
/// continues the body: exactly one more request, a ranged GET from byte
/// 20 971 520 to the object's last byte, under the first request's options
/// and so with no `If-Match` and no `versionId` on this unpinned read. The
/// bytes returned are the object, the read is verified against the checksum
/// the first response carried, and the request tally counts 2.
#[tokio::test]
async fn a_whole_read_whose_body_is_cut_is_continued_by_object_store_and_verified() {
    const SIZE: usize = 40 * MIB;
    const CUT_AT: u64 = 20 * MIB as u64;
    assert_eq!(CUT_AT, 20_971_520);

    let fake = FakeS3::start().await;
    let (store, metrics) = metered_store(&fake, cap_64_mib_http());
    let object = patterned(SIZE);
    fake.seed("continue/whole", &object);
    fake.script(Op::Get, [Fault::CutGetBody]);

    let tally = RequestTally::new();
    let outcome = tally
        .scope(store.get("continue/whole", GetRange::Full))
        .await
        .expect("a whole read whose body is cut once is continued");

    assert!(outcome.data[..] == object[..], "wrong bytes");
    assert_eq!(tally.requests(), 2);
    assert_eq!(get_attempts(&metrics), 2);
    let gets = gets_of(&fake, "continue/whole");
    assert_eq!(gets.len(), 2, "saw {gets:?}");
    assert_eq!(gets[0].fault, Some(Fault::CutGetBody));
    assert_eq!(gets[0].range, None, "the first request is unranged");
    assert_eq!(gets[0].if_match, None);
    assert_eq!(gets[1].fault, None);
    assert_eq!(
        gets[1].range,
        Some((CUT_AT, SIZE as u64 - 1)),
        "the continuation starts at the first byte not received"
    );
    assert_eq!(
        gets[1].if_match, None,
        "object_store's continuation repeats the first request's options"
    );
    assert_eq!(gets[1].version_id, None);
    assert_eq!(
        metrics.snapshot().get_unverified,
        0,
        "ravel_store_get_unverified_total did not move: the read was verified"
    );
    assert_eq!(store.get_unverified(), 0);
}

/// The same continuation when the request timeout is what ends the body. The
/// endpoint sends the first half of the body and then nothing, on a connection
/// it keeps open, so the response is unfinished when the 1 s request timeout
/// ends. `object_store` continues it with one ranged GET from the first byte
/// not received, and the read is verified.
///
/// The cap is set to 64 MiB as above, but a 1 s request timeout leaves nothing
/// after the 6 s allowance, so the adapter clamps the cap to its 1 MiB floor.
/// The object is 1 MiB, the largest that is still one whole read there.
#[tokio::test]
async fn a_whole_read_unfinished_at_the_request_timeout_is_continued_and_verified() {
    const REQUEST_TIMEOUT: Duration = Duration::from_secs(1);
    const SIZE: usize = MIB;
    const CUT_AT: u64 = 524_288;

    let http = S3HttpConfig {
        request_timeout: REQUEST_TIMEOUT,
        max_whole_read_bytes: 64 * MIB,
        ..Default::default()
    };
    assert_eq!(http.effective_max_whole_read_bytes(), SIZE);
    let fake = FakeS3::start().await;
    let (store, metrics) = metered_store(&fake, http);
    let object = patterned(SIZE);
    fake.seed("continue/timeout", &object);
    fake.script(Op::Get, [Fault::StallGetBody]);

    // The endpoint never ends the stalled body and never closes the
    // connection, so this read returns only because the request timeout
    // ended the first response.
    let tally = RequestTally::new();
    let outcome = tally
        .scope(store.get("continue/timeout", GetRange::Full))
        .await
        .expect("a whole read whose body outlasts the request timeout is continued");

    assert!(outcome.data[..] == object[..], "wrong bytes");
    assert_eq!(tally.requests(), 2);
    assert_eq!(get_attempts(&metrics), 2);
    let gets = gets_of(&fake, "continue/timeout");
    assert_eq!(gets.len(), 2, "saw {gets:?}");
    assert_eq!(gets[0].fault, Some(Fault::StallGetBody));
    assert_eq!(gets[0].range, None, "the first request is unranged");
    assert_eq!(gets[1].fault, None);
    assert_eq!(gets[1].range, Some((CUT_AT, SIZE as u64 - 1)));
    assert_eq!(gets[1].if_match, None);
    assert_eq!(gets[1].version_id, None);
    assert_eq!(
        metrics.snapshot().get_unverified,
        0,
        "ravel_store_get_unverified_total did not move: the read was verified"
    );
}

/// The object is replaced after the first response is built and before its
/// body is cut, so the continuation is answered from a different version.
/// The read fails and returns no bytes of either version, after exactly two
/// requests:
///
/// - An unpinned read's continuation carries no `If-Match`, so the endpoint
///   serves it. `object_store` sees an ETag that differs from the first
///   response's, drops that response and returns the first body's own error,
///   which the adapter classifies `Transient`. That holds for a whole read
///   and for a caller-sized range alike.
/// - A caller-pinned read's continuation carries the pin's ETag as
///   `If-Match`, and the endpoint refuses it with a 412. `object_store`
///   returns that refusal from inside the body stream as a generic error, so
///   this read fails `Transient` too. The same pinned read issued again is
///   refused on its first request and fails `PreconditionFailed`.
#[tokio::test]
async fn a_continuation_answered_with_a_different_etag_fails_the_read() {
    // (the read, whether it is pinned to the first version, the continuation's
    // range)
    for (range, pinned, rest) in [
        (GetRange::Full, false, (32, 63)),
        (GetRange::Full, true, (32, 63)),
        (GetRange::Range(10, 50), false, (30, 49)),
    ] {
        let fake = FakeS3::start().await;
        let (store, _) = metered_store(&fake, S3HttpConfig::default());
        let object = patterned(64);
        let etag = etag_of(&object);
        fake.seed("continue/overwritten", &object);
        fake.script(Op::Get, [Fault::OverwriteThenCutGetBody]);

        let tally = RequestTally::new();
        let outcome = tally
            .scope(async {
                if pinned {
                    store
                        .get_pinned("continue/overwritten", range, &Pin::etag(etag.clone()))
                        .await
                        .map(|read| read.outcome)
                } else {
                    store.get("continue/overwritten", range).await
                }
            })
            .await;

        let err = outcome.expect_err("a read that spans an overwrite must fail");
        assert!(
            matches!(err, StoreError::Transient(_)),
            "{range:?} pinned {pinned}: got {err:?}"
        );
        assert_ne!(
            fake.object("continue/overwritten").as_deref(),
            Some(&object[..]),
            "the fake holds a different object now"
        );
        assert_eq!(tally.requests(), 2, "{range:?} pinned {pinned}");
        let gets = gets_of(&fake, "continue/overwritten");
        assert_eq!(gets.len(), 2, "{range:?} pinned {pinned}: saw {gets:?}");
        assert_eq!(gets[0].fault, Some(Fault::OverwriteThenCutGetBody));
        assert_eq!(gets[1].fault, None);
        assert_eq!(gets[1].range, Some(rest), "{range:?} pinned {pinned}");
        assert_eq!(
            gets[1].if_match.as_deref(),
            pinned.then_some(etag.as_str()),
            "{range:?} pinned {pinned}: the continuation repeats the first request's options"
        );
        if pinned {
            let again = store
                .get_pinned("continue/overwritten", range, &Pin::etag(etag.clone()))
                .await
                .map(|read| read.outcome)
                .expect_err("the pinned version is gone");
            assert!(
                matches!(again, StoreError::PreconditionFailed),
                "{range:?}: got {again:?}"
            );
            assert_eq!(gets_of(&fake, "continue/overwritten").len(), 3);
        }
    }
}

/// A body cut three times running is continued three times, each from where
/// the one before it stopped, for a whole read and for a caller-sized range:
/// four requests, and the whole read is verified. The continuations draw on
/// `object_store`'s retry budget; nothing in the adapter ends the read after
/// fewer.
#[tokio::test]
async fn a_body_cut_three_times_is_continued_each_time() {
    // (the read, the bytes it returns, the range of each request)
    let object = patterned(64);
    for (range, expected, ranges) in [
        (
            GetRange::Full,
            &object[..],
            [None, Some((32, 63)), Some((48, 63)), Some((56, 63))],
        ),
        (
            GetRange::Range(10, 50),
            &object[10..50],
            [
                Some((10, 49)),
                Some((30, 49)),
                Some((40, 49)),
                Some((45, 49)),
            ],
        ),
    ] {
        let fake = FakeS3::start().await;
        let (store, metrics) = metered_store(&fake, S3HttpConfig::default());
        fake.seed("continue/thrice", &object);
        fake.script(Op::Get, [Fault::CutGetBody; 3]);

        let tally = RequestTally::new();
        let outcome = tally
            .scope(store.get("continue/thrice", range))
            .await
            .unwrap_or_else(|e| panic!("{range:?}: a third cut does not fail the read, got {e:?}"));

        assert_eq!(&outcome.data[..], expected, "{range:?}");
        assert_eq!(tally.requests(), 4, "{range:?}");
        assert_eq!(get_attempts(&metrics), 4, "{range:?}");
        let seen: Vec<_> = gets_of(&fake, "continue/thrice")
            .iter()
            .map(|get| get.range)
            .collect();
        assert_eq!(seen, ranges, "{range:?}");
        assert_eq!(
            metrics.snapshot().get_unverified,
            0,
            "{range:?}: a continued whole read is verified, and a ranged read never counts"
        );
    }
}

/// The verification of a continued whole read is a real check of the
/// reassembled bytes: when the continuation returns a flipped byte, the read
/// is refused as `Corrupted` instead of served.
#[tokio::test]
async fn a_continued_whole_read_with_a_corrupt_tail_is_refused() {
    let fake = FakeS3::start().await;
    let (store, _) = metered_store(&fake, S3HttpConfig::default());
    fake.seed("continue/corrupt", &patterned(64));
    fake.script(Op::Get, [Fault::CutGetBody, Fault::CorruptGetBody]);

    let err = store
        .get("continue/corrupt", GetRange::Full)
        .await
        .expect_err("a corrupt reassembled body must not be served");
    assert!(matches!(err, StoreError::Corrupted(_)), "got {err:?}");
    let gets = gets_of(&fake, "continue/corrupt");
    assert_eq!(gets.len(), 2, "saw {gets:?}");
    assert_eq!(gets[1].fault, Some(Fault::CorruptGetBody));
    assert_eq!(gets[1].range, Some((32, 63)));
}

/// A caller-pinned whole read's continuation carries the caller's pin, both
/// halves: the ETag as `If-Match` and the version as `versionId`, as its first
/// request does.
#[tokio::test]
async fn a_caller_pinned_whole_read_is_continued_under_the_callers_pin() {
    let fake = FakeS3::start().await;
    let (store, metrics) = metered_store(&fake, S3HttpConfig::default());
    let object = patterned(64);
    fake.seed("continue/pinned", &object);
    let (_, pin) = store.pin_of("continue/pinned").await.expect("the pin");
    assert_eq!(pin.version.as_deref(), Some(VERSION_ID));
    fake.script(Op::Get, [Fault::CutGetBody]);

    let read = store
        .get_pinned("continue/pinned", GetRange::Full, &pin)
        .await
        .expect("a pinned read whose body is cut once is continued");

    assert_eq!(&read.outcome.data[..], &object[..]);
    let gets = gets_of(&fake, "continue/pinned");
    assert_eq!(gets.len(), 2, "saw {gets:?}");
    assert_eq!(gets[0].range, None);
    assert_eq!(gets[1].range, Some((32, 63)));
    for seen in &gets {
        assert_eq!(
            seen.if_match.as_deref(),
            Some(pin.etag.as_str()),
            "{seen:?}"
        );
        assert_eq!(seen.version_id, pin.version, "{seen:?}");
    }
    assert_eq!(
        metrics.snapshot().get_unverified,
        0,
        "the continued read was verified"
    );
}

/// Any request of a split read is continued, not only the first. Here the
/// first request passes and one of the two ranged ones is cut after half its
/// body: one more ranged GET asks for the rest of that request's span, under
/// the ETag pin that request carried and with no `versionId`. A split read is
/// counted unverified, continued or not.
#[tokio::test]
async fn a_split_read_continues_the_request_whose_body_was_cut() {
    let fake = FakeS3::start().await;
    let (store, metrics) = metered_store(&fake, small_chunk_http());
    let object = patterned(2 * MIB + 77);
    let etag = etag_of(&object);
    fake.seed("continue/split", &object);
    fake.script(Op::Get, [Fault::Pass, Fault::CutGetBody]);

    let tally = RequestTally::new();
    let outcome = tally
        .scope(store.get("continue/split", GetRange::Full))
        .await
        .expect("a split read whose ranged request is cut once is continued");

    assert!(outcome.data[..] == object[..], "wrong bytes");
    assert_eq!(tally.requests(), 4, "three requests and one continuation");
    let gets = gets_of(&fake, "continue/split");
    assert_eq!(gets.len(), 4, "saw {gets:?}");
    let cut: Vec<&Seen> = gets
        .iter()
        .filter(|seen| seen.fault == Some(Fault::CutGetBody))
        .collect();
    assert_eq!(cut.len(), 1, "saw {gets:?}");
    let (start, end) = cut[0].range.expect("the cut request is ranged");
    // The inclusive span holds `end - start + 1` bytes, and half of them,
    // rounded down, arrived before the cut.
    let continued_from = start + (end - start).div_ceil(2);
    let continuation = gets.last().expect("four requests");
    assert_eq!(
        continuation.range,
        Some((continued_from, end)),
        "saw {gets:?}"
    );
    assert_eq!(continuation.if_match.as_deref(), Some(etag.as_str()));
    assert_eq!(continuation.version_id, None);
    assert_eq!(
        metrics.snapshot().get_unverified,
        1,
        "a split read is not verified"
    );
}

// ---------------------------------------------------------------------------
// Multipart
// ---------------------------------------------------------------------------

/// One 5 MiB part: the contract's minimum for any part but the last, enforced
/// locally by `PartSequence`, so a multi-part upload must send at least this
/// much per non-final part.
fn part_bytes(fill: u8) -> Bytes {
    Bytes::from(vec![fill; ravel_object_store::MULTIPART_MIN_PART_SIZE])
}

/// A multipart upload whose second part fails after the first succeeded: the
/// caller gets `Permanent` from `complete`, `abort` still works, and no object
/// (least of all a one-part truncation of the intended two) ever becomes
/// visible at the key.
#[tokio::test]
async fn multipart_part_failure_yields_permanent_and_no_visible_object() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    // First part succeeds, second is refused permanently: the "fails after
    // some but not all parts have succeeded" sequence.
    let mut upload = store
        .put_multipart("fault/multipart-poison")
        .await
        .expect("CreateMultipartUpload must succeed");

    upload
        .put_part(part_bytes(1), None)
        .await
        .expect("the first part must upload");
    assert_eq!(fake.count(Op::UploadPart), 1);

    // Now fail the next part at the endpoint.
    fake.always(Op::UploadPart, Fault::AccessDenied);
    let failed = upload
        .put_part(part_bytes(2), None)
        .await
        .expect_err("a 403 on UploadPart must fail the part");
    assert!(
        matches!(failed, StoreError::AccessDenied(_)),
        "the first failure must surface the original cause, got {failed:?}"
    );
    assert_eq!(
        fake.count(Op::UploadPart),
        2,
        "a permanently refused part must not be retried on the wire"
    );
    assert!(
        fake.requests(Op::UploadPart)
            .iter()
            .all(|seen| seen.key == "fault/multipart-poison"),
        "every part must have been addressed to the upload's own key"
    );

    // The handle is poisoned: completing it is Permanent, never a publish of
    // the one part that did succeed.
    let completed = upload
        .complete()
        .await
        .expect_err("completing after a failed part must fail");
    assert!(
        matches!(completed, StoreError::Permanent(_)),
        "a poisoned handle must fail Permanent, got {completed:?}"
    );
    assert!(!completed.is_retryable());
    assert_eq!(
        fake.count(Op::CompleteMultipart),
        0,
        "no CompleteMultipartUpload may be issued for a poisoned upload"
    );

    // abort stays callable on a poisoned handle and reaches the endpoint.
    upload.abort().await.expect("abort must still work");
    assert_eq!(fake.count(Op::AbortMultipart), 1);

    // Nothing is visible at the key: not server-side, and not through a read.
    assert!(
        fake.object("fault/multipart-poison").is_none(),
        "a failed multipart upload must leave no object, not even a truncated one"
    );
    let read = store
        .get("fault/multipart-poison", GetRange::Full)
        .await
        .expect_err("the key must not be readable");
    assert!(matches!(read, StoreError::NotFound), "got {read:?}");
}

/// The same guarantee on the path production actually reaches: `S3Store::put`
/// above [`MULTIPART_THRESHOLD`] chunks internally, and a part refused by the
/// endpoint must abort the upload and surface the error with no object at the
/// key.
/// #993 review finding: with upload integrity enabled, an Overwrite put above
/// [`MULTIPART_THRESHOLD`] must NOT take the multipart path: the single-PUT
/// path covers every size to the 5 GiB ceiling, carries one whole-object
/// checksum, and costs one billed request where multipart costs parts + 2.
/// The op counters are the proof.
///
/// Demonstrated failing against the unguarded routing (dropping the
/// `!upload_integrity.is_enabled()` term from `put`): CreateMultipart then
/// counts 1 and the zero assertion fails.
#[tokio::test]
async fn integrity_enabled_put_above_threshold_stays_single_put() {
    let fake = FakeS3::start().await;
    let store = fake.store_with_upload_integrity(UploadIntegrity::Crc64Nvme);
    let payload = Bytes::from(vec![9u8; MULTIPART_THRESHOLD + 1]);
    store
        .put("integrity/large", payload.clone(), PutOptions::default())
        .await
        .expect("a large put under integrity must succeed on the single-PUT path");
    assert_eq!(
        fake.count(Op::CreateMultipart),
        0,
        "under upload integrity the multipart path must not be taken"
    );
    assert_eq!(
        fake.count(Op::Put),
        1,
        "exactly one billed PUT request carries the whole object"
    );
    let got = fake
        .object("integrity/large")
        .expect("the object must be visible");
    assert!(got[..] == payload[..], "byte-identical stored object");
}

#[tokio::test]
async fn put_above_threshold_leaves_no_object_when_a_part_fails() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    // Three parts (8 MiB, 8 MiB, 1 byte), uploaded with bounded concurrency.
    // The first request to arrive is served, every later one is refused: some
    // parts succeed, the upload does not.
    fake.script(Op::UploadPart, [Fault::Pass]);
    fake.always(Op::UploadPart, Fault::AccessDenied);

    let payload = Bytes::from(vec![7u8; MULTIPART_THRESHOLD + 1]);
    let error = store
        .put("fault/big-object", payload, PutOptions::default())
        .await
        .expect_err("a refused part must fail the put");
    assert!(
        !error.is_retryable(),
        "a 403 on a part is permanent, got {error:?}"
    );

    assert_eq!(
        fake.count(Op::CreateMultipart),
        1,
        "the put must have taken the multipart path"
    );
    assert_eq!(
        fake.count(Op::CompleteMultipart),
        0,
        "a failed part must never be completed"
    );
    assert_eq!(
        fake.count(Op::AbortMultipart),
        1,
        "a failed multipart put must abort the upload so parts are not left billed"
    );
    assert!(
        fake.object("fault/big-object").is_none(),
        "no object may be visible at the key of a failed multipart put"
    );
}

/// When the best-effort abort of a failed multipart put *itself* fails, the
/// parts are orphaned on the bucket and billed until the
/// `AbortIncompleteMultipartUpload` lifecycle rule reaps them. #864 makes that
/// invisible failure countable: `multipart_abort_failures` must read exactly 1
/// (not `> 0`) for the one abort that erred, and `multipart_uploads_unreaped`
/// must also read 1 because the upload ended without a successful abort.
#[tokio::test]
async fn failed_multipart_abort_is_counted_exactly_once() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    // One part succeeds, the rest are refused: the put fails and must abort.
    fake.script(Op::UploadPart, [Fault::Pass]);
    fake.always(Op::UploadPart, Fault::AccessDenied);
    // And the abort request itself is refused, so the parts stay orphaned.
    // 403 is permanent, so object_store issues exactly one AbortMultipart.
    fake.always(Op::AbortMultipart, Fault::AccessDenied);

    let payload = Bytes::from(vec![9u8; MULTIPART_THRESHOLD + 1]);
    let error = store
        .put("fault/abort-fails", payload, PutOptions::default())
        .await
        .expect_err("a refused part must fail the put");
    assert!(
        !error.is_retryable(),
        "a 403 on a part is permanent, got {error:?}"
    );

    assert_eq!(
        fake.count(Op::AbortMultipart),
        1,
        "a failed multipart put must attempt exactly one abort"
    );
    assert_eq!(
        store.multipart_abort_failures(),
        1,
        "the one abort that returned an error must be counted exactly once"
    );
    assert_eq!(
        store.multipart_uploads_unreaped(),
        1,
        "an upload whose abort failed ended without a successful abort"
    );
}

/// The counter cannot be firing unconditionally: the same failed-part put with
/// a *healthy* abort endpoint leaves `multipart_abort_failures` at exactly 0.
/// The abort succeeds, so the upload was cleanly reaped and
/// `multipart_uploads_unreaped` is 0 too.
#[tokio::test]
async fn successful_multipart_abort_leaves_failure_counter_at_zero() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    fake.script(Op::UploadPart, [Fault::Pass]);
    fake.always(Op::UploadPart, Fault::AccessDenied);
    // AbortMultipart is left healthy (default Pass), so the abort succeeds.

    let payload = Bytes::from(vec![9u8; MULTIPART_THRESHOLD + 1]);
    store
        .put("fault/abort-ok", payload, PutOptions::default())
        .await
        .expect_err("a refused part must fail the put");

    assert_eq!(
        fake.count(Op::AbortMultipart),
        1,
        "the failed put must still abort so parts are not left billed"
    );
    assert_eq!(
        store.multipart_abort_failures(),
        0,
        "a successful abort must not increment the failed-abort counter"
    );
    assert_eq!(
        store.multipart_uploads_unreaped(),
        0,
        "a cleanly aborted upload did not end without a successful abort"
    );
}

/// The happy path moves neither #864 counter: a multipart upload whose parts
/// and `CompleteMultipartUpload` all succeed is reaped by the completion, so no
/// abort is ever attempted and both counters read exactly 0. Without this, a
/// counter that also fired on success would still pass the two failure tests
/// above; this pins that a clean upload is silent, which is the baseline the
/// failure counts are read against.
#[tokio::test]
async fn successful_multipart_upload_moves_neither_counter() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    // No fault scripted anywhere: every UploadPart and the CompleteMultipart
    // succeed, so the upload is reaped by completion and never aborted.
    let payload = Bytes::from(vec![4u8; MULTIPART_THRESHOLD + 1]);
    store
        .put("multipart/clean", payload.clone(), PutOptions::default())
        .await
        .expect("a clean multipart put must succeed");

    assert_eq!(
        fake.count(Op::CreateMultipart),
        1,
        "the put must have taken the multipart path"
    );
    assert_eq!(
        fake.count(Op::CompleteMultipart),
        1,
        "a clean multipart put completes exactly once"
    );
    assert_eq!(
        fake.count(Op::AbortMultipart),
        0,
        "a completed upload issues no abort"
    );
    assert_eq!(
        store.multipart_abort_failures(),
        0,
        "no abort was attempted, so the failed-abort counter must be exactly 0"
    );
    assert_eq!(
        store.multipart_uploads_unreaped(),
        0,
        "a cleanly completed upload did not end without a successful reap"
    );
    assert_eq!(
        fake.object("multipart/clean").as_deref(),
        Some(&payload[..]),
        "the completed object must hold the uploaded bytes"
    );
}

/// A `put()` above the multipart threshold through a scheduled class handle
/// with upload integrity off keeps exactly as many requests in flight as the
/// permits it holds (issue #2327): one permit when the class has capacity 1,
/// two when the background class has two. The endpoint holds every part until
/// one more than the permits are in flight, or three seconds pass. A put within
/// its permits never reaches that target, so each held part waits the full
/// three seconds and every part the store sends together is in flight at once,
/// even on a loaded runner; a put that over-issues reaches it and shows the
/// extra request in the peak.
#[tokio::test]
async fn scheduled_large_put_keeps_requests_within_its_permits() {
    // (scheduler sizing, use the background handle, permits the put can hold)
    for (config, background, permits) in [
        (SchedulerConfig::new(1, 1, 1), false, 1),
        (SchedulerConfig::new(8, 2, 1), true, 2),
    ] {
        let fake = FakeS3::start().await;
        fake.hold(&[Op::UploadPart], permits + 1, Duration::from_secs(3));
        let classed = ClassedStore::scheduled(Arc::new(fake.store()), config);
        let handle = if background {
            classed.background()
        } else {
            classed.foreground()
        };
        // Five parts: four of 8 MiB and one of a single byte.
        let payload = Bytes::from(vec![3u8; 4 * MULTIPART_PART_SIZE + 1]);
        handle
            .put("scheduled/large", payload.clone(), PutOptions::default())
            .await
            .expect("a scheduled multipart put must succeed");

        assert_eq!(
            fake.count(Op::CreateMultipart),
            1,
            "the put must have taken the multipart path"
        );
        assert_eq!(fake.count(Op::UploadPart), 5, "five parts uploaded");
        let peak = fake.peak_in_flight();
        assert_eq!(
            peak, permits,
            "{peak} requests were in flight at once for a put holding {permits} permit(s) \
             ({config:?}, background: {background})"
        );
        assert_eq!(
            fake.object("scheduled/large").as_deref(),
            Some(&payload[..]),
            "the completed object must hold the uploaded bytes"
        );
    }
}

/// With upload integrity on, `S3Store` sends a large overwrite as one PUT, so a
/// scheduled handle takes exactly one permit for it rather than the multipart
/// fan-out. In a class of five permits, four GETs are issued once the PUT
/// reaches the endpoint, which holds every PUT and GET until five requests have
/// been in flight together, so all five overlap there. A put holding more than one permit
/// leaves fewer than four for the GETs beside it, and after it ends only the
/// four GETs remain, so five are never in flight together.
#[tokio::test]
async fn scheduled_large_put_with_integrity_takes_one_permit() {
    const PERMITS: usize = 5;
    let fake = FakeS3::start().await;
    fake.seed("scheduled/read", b"read beside the put");
    fake.hold(&[Op::Put, Op::Get], PERMITS, Duration::from_secs(5));
    let classed = ClassedStore::scheduled(
        Arc::new(fake.store_with_upload_integrity(UploadIntegrity::Crc64Nvme)),
        SchedulerConfig::new(PERMITS, PERMITS, 1),
    );
    let handle = classed.foreground();
    let payload = Bytes::from(vec![6u8; 4 * MULTIPART_PART_SIZE + 1]);

    let put = handle.put(
        "scheduled/integrity",
        payload.clone(),
        PutOptions::default(),
    );
    let reads = async {
        fake.wait_in_flight(1).await;
        futures::future::join_all(
            (1..PERMITS).map(|_| handle.get("scheduled/read", GetRange::Full)),
        )
        .await
    };
    let (put, reads) = tokio::join!(put, reads);
    put.expect("a scheduled single-PUT put must succeed");
    for read in reads {
        read.expect("a GET beside the put must succeed");
    }

    assert_eq!(
        fake.count(Op::CreateMultipart),
        0,
        "integrity keeps one PUT"
    );
    assert_eq!(fake.count(Op::Put), 1, "exactly one PUT request");
    let peak = fake.peak_in_flight();
    assert_eq!(
        peak, PERMITS,
        "at most {peak} of {PERMITS} requests were ever in flight together, so the put held \
         permits its single PUT does not use"
    );
    assert_eq!(
        fake.object("scheduled/integrity").as_deref(),
        Some(&payload[..]),
        "the object must hold the uploaded bytes"
    );
}

/// A whole-object read above the request body bound, through a scheduled class
/// handle, keeps exactly as many requests in flight as the permits it holds
/// (issue #2493): one when the class has capacity 1, two when the background
/// class has two. The read is one truncated unranged GET and then five ranged
/// ones. The endpoint holds every GET until one more than the permits are in
/// flight, or three seconds pass, as the put test above does: a read within its
/// permits never reaches that target, so every request it sends together is in
/// flight at once; a read that over-issues reaches it and shows the extra
/// request in the peak. Three seconds stays inside the default 20 s
/// `request_timeout`.
#[tokio::test]
async fn scheduled_large_get_keeps_requests_within_its_permits() {
    // (scheduler sizing, use the background handle, permits the read can hold)
    for (config, background, permits) in [
        (SchedulerConfig::new(1, 1, 1), false, 1),
        (SchedulerConfig::new(8, 2, 1), true, 2),
    ] {
        let fake = FakeS3::start().await;
        let http = small_chunk_http();
        let bound = http.effective_max_whole_read_bytes();
        let object = patterned(5 * bound + 123);
        fake.seed("scheduled/large-read", &object);
        fake.hold(&[Op::Get], permits + 1, Duration::from_secs(3));
        let classed = ClassedStore::scheduled(Arc::new(fake.store_with_http(http)), config);
        let handle = if background {
            classed.background()
        } else {
            classed.foreground()
        };

        let outcome = handle
            .get("scheduled/large-read", GetRange::Full)
            .await
            .expect("a scheduled whole-object read must succeed");

        assert_eq!(
            &outcome.data[..],
            &object[..],
            "the read must return the object's exact bytes"
        );
        assert_eq!(
            fake.count(Op::Get),
            6,
            "the read must have been split into one unranged and five ranged requests"
        );
        let peak = fake.peak_in_flight();
        assert_eq!(
            peak, permits,
            "{peak} requests were in flight at once for a read holding {permits} permit(s) \
             ({config:?}, background: {background})"
        );
    }
}

/// A read whose size is known to be one request takes one permit: a
/// whole-object read that fits in one response, and a caller-supplied range or
/// suffix of any size, which is never split. In a class of three permits the
/// endpoint holds every GET until three are in flight together. Three such
/// reads issued at once each take one permit, so all three overlap there; a
/// read taking a second permit would leave the third waiting, and three would
/// never be in flight together.
#[tokio::test]
async fn scheduled_small_and_ranged_gets_take_one_permit() {
    const PERMITS: usize = 3;
    let fake = FakeS3::start().await;
    let http = small_chunk_http();
    let bound = http.effective_max_whole_read_bytes() as u64;
    fake.seed("scheduled/small", b"one response carries this object");
    fake.seed(
        "scheduled/large",
        &patterned(usize::try_from(5 * bound).expect("a 5 MiB size fits a usize")),
    );
    fake.hold(&[Op::Get], PERMITS, Duration::from_secs(5));
    let classed = ClassedStore::scheduled(
        Arc::new(fake.store_with_http(http)),
        SchedulerConfig::new(PERMITS, PERMITS, 1),
    );
    let handle = classed.foreground();

    let (small, ranged, suffix) = tokio::join!(
        handle.get("scheduled/small", GetRange::Full),
        handle.get("scheduled/large", GetRange::Range(0, 3 * bound)),
        handle.get("scheduled/large", GetRange::Suffix(2 * bound)),
    );
    small.expect("a small whole-object read must succeed");
    assert_eq!(
        ranged.expect("a ranged read must succeed").data.len() as u64,
        3 * bound
    );
    assert_eq!(
        suffix.expect("a suffix read must succeed").data.len() as u64,
        2 * bound
    );

    assert_eq!(fake.count(Op::Get), PERMITS, "one request per read");
    let peak = fake.peak_in_flight();
    assert_eq!(
        peak, PERMITS,
        "at most {peak} of {PERMITS} reads were ever in flight together, so a read held \
         permits its single request does not use"
    );
}

/// `SlowDown` inside a 200 response body is S3's documented behavior for
/// `CompleteMultipartUpload`, and it is a protocol signal rather than a
/// success: the client must retry it, and the upload must complete correctly
/// once the endpoint stops throttling.
#[tokio::test]
async fn slow_down_in_a_200_body_retries_complete_multipart() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    fake.script(
        Op::CompleteMultipart,
        [Fault::OkWithSlowDownBody, Fault::OkWithSlowDownBody],
    );

    let mut upload = store
        .put_multipart("fault/slow-complete")
        .await
        .expect("CreateMultipartUpload must succeed");
    // A single part may be any non-empty size: it is the last one.
    upload
        .put_part(Bytes::from_static(b"one small part"), None)
        .await
        .expect("the only part must upload");
    upload
        .complete()
        .await
        .expect("complete must retry through the throttle and succeed");

    assert_eq!(
        fake.count(Op::CompleteMultipart),
        3,
        "two SlowDown bodies plus one success must be three completes"
    );
    assert_eq!(
        fake.object("fault/slow-complete").as_deref(),
        Some(&b"one small part"[..]),
        "the completed object must hold the uploaded part"
    );
}

// ---------------------------------------------------------------------------
// Billed-request (attempt) counting below the retry loop (issue #928)
// ---------------------------------------------------------------------------
//
// `InstrumentedStore` counts completed logical calls; below it, `object_store`
// retries each call, so one `get()` that retried is one `calls` but several
// billed HTTP requests. The counting HTTP connector (`S3Store::with_metrics`)
// records those requests as `attempts`. These tests drive `object_store`'s real
// retry loop over the fake endpoint and assert `attempts` against the count the
// *server* saw, so the figure is the true billed-request count, not an artifact.
//
// The fault-injection here is at the HTTP layer, not the `FaultStore`
// (`ObjectStoreBackend`) decorator the issue text names: `FaultStore` sits
// *above* `object_store`, so it returns one error per call and cannot exercise
// the retry loop *below* the trait boundary that creates the gap. This fake
// endpoint is the fault store for that layer, and `fake.count(op)` is its
// fired-fault counter (asserted below), the same role `FaultStore::fault_count`
// plays one layer up.

/// A GET retried three times records four billed attempts but one completed
/// call, and the attempts equal the requests the server saw. The read is one
/// request, so here the difference is the retry count.
///
/// To watch this assertion fail: change `record_request` in
/// `crates/ravel-object-store/src/s3/connector.rs` from firing once per
/// `HttpService::call` to firing once per `connect` (or delete the call
/// entirely) and `attempts` collapses to 0 (or 1), so the
/// `attempts - calls == 3` line below fails.
#[tokio::test]
async fn attempts_exceed_calls_by_the_exact_retry_count() {
    let fake = FakeS3::start().await;
    let metrics = Arc::new(StoreMetrics::default());
    let store = InstrumentedStore::with_metrics(
        fake.store_with_metrics(Arc::clone(&metrics)),
        Arc::clone(&metrics),
    );
    fake.seed("attempts/get", b"served after three throttles");
    fake.script(
        Op::Get,
        [
            Fault::ServiceUnavailable,
            Fault::TooManyRequests,
            Fault::SlowDown,
        ],
    );

    store
        .get("attempts/get", GetRange::Full)
        .await
        .expect("three retryable faults must not fail the get");

    let snap = metrics.snapshot();
    // The fault store fired: three faults served, four GETs on the wire.
    assert_eq!(
        fake.count(Op::Get),
        4,
        "the endpoint must see one GET per attempt: three faulted, one served"
    );
    assert_eq!(
        fake.requests(Op::Get)
            .iter()
            .filter(|seen| seen.fault.is_some())
            .count(),
        3,
        "all three scripted faults must have fired"
    );
    // The new figure is the billed-request count, exact.
    assert_eq!(
        snap.get.attempts, 4,
        "attempts count every billed HTTP request, retries included"
    );
    assert_eq!(snap.get.calls, 1, "exactly one logical get completed");
    assert_eq!(
        snap.get.attempts - snap.get.calls,
        3,
        "attempts exceed calls by exactly the retry count, not merely by > 0"
    );
    assert_eq!(
        snap.get.attempts,
        fake.count(Op::Get) as u64,
        "attempts equal the server-observed billed requests"
    );
    // Per-operation attribution: a get's retries do not leak onto another op.
    assert_eq!(snap.put.attempts, 0, "no put was issued");
    assert_eq!(snap.head.attempts, 0, "no head was issued");
    assert_eq!(snap.delete.attempts, 0, "no delete was issued");
}

/// `(calls, attempts)` of `op` under each task that counted any.
fn tasks_of(metrics: &StoreMetrics, op: StoreOp) -> Vec<(StoreTask, u64, u64)> {
    StoreTask::ALL
        .into_iter()
        .map(|task| {
            let block = *metrics.task_snapshot(task).op(op);
            (task, block.calls, block.attempts)
        })
        .filter(|(_, calls, attempts)| calls + attempts > 0)
        .collect()
}

/// Through the chain `ravel-server` builds under `--tenant-kms-config`, with
/// the tag on the outside, a call and every attempt it makes count under the
/// handle's task: a routed write that is retried twice, a whole-object read
/// split into six concurrent requests, and one read retried once.
#[tokio::test]
async fn attempts_count_under_the_task_of_the_handle_that_made_the_call() {
    let fake = FakeS3::start().await;
    let http = small_chunk_http();
    let metrics = Arc::new(StoreMetrics::default());
    let kms = KmsRoutingStore::new(
        Arc::new(fake.store_with_http_and_metrics(http.clone(), Arc::clone(&metrics))),
        fake.config(),
        http.clone(),
        Arc::clone(&metrics),
    );
    kms.set_tenant_key("tenant".into(), "arn:aws:kms:test:key/1".into());
    let chain = ClassedStore::scheduled(
        Arc::new(InstrumentedStore::with_metrics(kms, Arc::clone(&metrics))),
        SchedulerConfig::new(8, 2, 1),
    )
    .foreground();
    let ingest = chain.for_task(StoreTask::Ingest);
    let query = chain.for_query();

    fake.script(Op::Put, [Fault::ServiceUnavailable, Fault::SlowDown]);
    ingest
        .put(
            "t/tenant/routed",
            Bytes::from_static(b"routed"),
            PutOptions::default(),
        )
        .await
        .expect("two throttles do not fail the put");
    assert_eq!(fake.count(Op::Put), 3);

    fake.seed(
        "split",
        &patterned(5 * http.effective_max_whole_read_bytes() + 123),
    );
    query
        .get("split", GetRange::Full)
        .in_get_phase(GetPhase::Scan)
        .await
        .expect("split read");
    assert_eq!(gets_of(&fake, "split").len(), 6);

    fake.seed("retried", b"0123456789");
    fake.script(Op::Get, [Fault::ServiceUnavailable]);
    query
        .get("retried", GetRange::Range(0, 4))
        .in_get_phase(GetPhase::Probe)
        .await
        .expect("one throttle does not fail the get");
    assert_eq!(gets_of(&fake, "retried").len(), 2);
    let faulted = |op| {
        let requests = fake.requests(op);
        requests.iter().filter(|seen| seen.fault.is_some()).count()
    };
    assert_eq!((faulted(Op::Put), faulted(Op::Get)), (2, 1));

    assert_eq!(
        tasks_of(&metrics, StoreOp::Put),
        [(StoreTask::Ingest, 1, 3)]
    );
    assert_eq!(
        tasks_of(&metrics, StoreOp::Get),
        [(StoreTask::Probe, 1, 2), (StoreTask::Scan, 1, 6)]
    );
}

/// The KMS routing store over a tagged handle keeps the tag. A routed write
/// goes to a per-tenant store that is not reached through that handle, so the
/// router has to carry the task across.
#[tokio::test]
async fn the_kms_routing_store_over_a_tagged_handle_keeps_its_task() {
    let fake = FakeS3::start().await;
    let metrics = Arc::new(StoreMetrics::default());
    let tagged = Arc::new(fake.store_with_metrics(Arc::clone(&metrics))).for_task(StoreTask::Fold);
    let kms = KmsRoutingStore::new(
        tagged,
        fake.config(),
        S3HttpConfig::default(),
        Arc::clone(&metrics),
    );
    kms.set_tenant_key("tenant".into(), "arn:aws:kms:test:key/1".into());
    let store = InstrumentedStore::with_metrics(kms, Arc::clone(&metrics));

    fake.script(Op::Put, [Fault::ServiceUnavailable]);
    for key in ["t/tenant/routed", "sys/default"] {
        store
            .put(key, Bytes::from_static(b"x"), PutOptions::default())
            .await
            .expect("put");
    }
    store
        .get("t/tenant/routed", GetRange::Full)
        .await
        .expect("get");

    assert_eq!(fake.count(Op::Put), 3);
    let puts = fake.requests(Op::Put);
    assert_eq!(puts.iter().filter(|seen| seen.fault.is_some()).count(), 1);
    assert_eq!(tasks_of(&metrics, StoreOp::Put), [(StoreTask::Fold, 2, 3)]);
    assert_eq!(tasks_of(&metrics, StoreOp::Get), [(StoreTask::Fold, 1, 1)]);
}

/// With no fault injected, one logical call is exactly one billed request:
/// `attempts == calls`, so the figure does not drift on a quiet path.
///
/// To watch this assertion fail: make `S3HttpService::call` record two
/// attempts per request (a stray double `record_request`) and the
/// `attempts == calls` lines below fail with 2 != 1.
#[tokio::test]
async fn attempts_equal_calls_with_no_faults() {
    let fake = FakeS3::start().await;
    let metrics = Arc::new(StoreMetrics::default());
    let store = InstrumentedStore::with_metrics(
        fake.store_with_metrics(Arc::clone(&metrics)),
        Arc::clone(&metrics),
    );
    fake.seed("attempts/quiet", b"served on the first try");

    store
        .get("attempts/quiet", GetRange::Full)
        .await
        .expect("a healthy get must succeed");
    store
        .head("attempts/quiet")
        .await
        .expect("a healthy head must succeed");

    let snap = metrics.snapshot();
    // No fault fired: exactly one request per op on the wire.
    assert_eq!(fake.count(Op::Get), 1, "a quiet get is one GET");
    assert_eq!(fake.count(Op::Head), 1, "a quiet head is one HEAD");
    assert_eq!(
        fake.requests(Op::Get)
            .iter()
            .filter(|seen| seen.fault.is_some())
            .count(),
        0,
        "no fault may have fired on the quiet path"
    );
    assert_eq!(snap.get.attempts, 1);
    assert_eq!(snap.get.calls, 1);
    assert_eq!(
        snap.get.attempts, snap.get.calls,
        "no retry: attempts equal calls on the get"
    );
    assert_eq!(snap.head.attempts, 1);
    assert_eq!(snap.head.calls, 1);
    assert_eq!(
        snap.head.attempts, snap.head.calls,
        "no retry: attempts equal calls on the head"
    );
}

/// Attribution is per operation kind (the axis `FaultStore` injects on): a
/// retried PUT charges its retries to `put`, by the exact fault count, and to no
/// other op.
///
/// To watch this assertion fail: drop the `attempts::scope(StoreOp::Put, ..)`
/// wrapper from `S3Store::put` so the connector sees no scoped op for the
/// request; `snap.put.attempts` then reads 0 and the `== 3` line fails.
#[tokio::test]
async fn attempts_are_attributed_to_the_issuing_operation() {
    let fake = FakeS3::start().await;
    let metrics = Arc::new(StoreMetrics::default());
    let store = InstrumentedStore::with_metrics(
        fake.store_with_metrics(Arc::clone(&metrics)),
        Arc::clone(&metrics),
    );
    fake.script(Op::Put, [Fault::ServiceUnavailable, Fault::SlowDown]);

    store
        .put(
            "attempts/put",
            Bytes::from_static(b"payload that outlives two throttles"),
            PutOptions::default(),
        )
        .await
        .expect("two retryable throttles must not fail the put");

    let snap = metrics.snapshot();
    assert_eq!(
        fake.count(Op::Put),
        3,
        "two faults + one success = three PUTs on the wire"
    );
    assert_eq!(
        fake.requests(Op::Put)
            .iter()
            .filter(|seen| seen.fault.is_some())
            .count(),
        2,
        "both scripted PUT faults must have fired"
    );
    assert_eq!(
        snap.put.attempts, 3,
        "billed PUT requests include the two retries"
    );
    assert_eq!(snap.put.calls, 1, "exactly one logical put completed");
    assert_eq!(
        snap.put.attempts - snap.put.calls,
        2,
        "attempts exceed calls by exactly the retry count"
    );
    assert_eq!(
        snap.get.attempts, 0,
        "a put's retries must not be charged to get"
    );
}

// ---------------------------------------------------------------------------
// Observed store time (ADR-1685 decision 1)
// ---------------------------------------------------------------------------

/// The `Date` the fake stamps on the first GET, and its unix nanoseconds. The
/// nanoseconds are written out rather than computed from the string, so a
/// parser that drifted (a month off by one, seconds dropped) fails here instead
/// of agreeing with itself.
const STORE_DATE_NOON: &str = "Wed, 16 Sep 2026 12:00:00 GMT";
const STORE_DATE_NOON_NS: i64 = 1_789_560_000_000_000_000;

/// One hour earlier, for the response that arrives *after* the noon one.
const STORE_DATE_ELEVEN: &str = "Wed, 16 Sep 2026 11:00:00 GMT";
const STORE_DATE_ELEVEN_NS: i64 = 1_789_556_400_000_000_000;

/// A store that has issued no request has observed no store clock, so a caller
/// gets `None` rather than a fabricated reading (ADR-1685 decision 4: no
/// observation means no check).
#[tokio::test]
async fn a_store_that_has_issued_no_request_has_no_observation() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    assert_eq!(store.observed_store_time_ns(), None);
}

/// One GET against an endpoint whose response carries a known `Date` makes that
/// date, to the nanosecond, what the store reports.
#[tokio::test]
async fn one_response_makes_its_date_the_observed_store_time() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    fake.seed("clock/object", b"payload");
    fake.script(Op::Get, [Fault::FixedDate(STORE_DATE_NOON)]);

    store
        .get("clock/object", GetRange::Full)
        .await
        .expect("a healthy GET must succeed");

    assert_eq!(fake.count(Op::Get), 1, "a small object is exactly one GET");
    assert_eq!(
        store.observed_store_time_ns(),
        Some(STORE_DATE_NOON_NS),
        "the observation is the response's Date, in unix nanoseconds"
    );
}

/// The latest response wins, in both directions. A second response carrying an
/// *older* `Date` replaces the first: the observation is not a running maximum,
/// so one wrong header from a proxy is corrected by the next response rather
/// than latched for the life of the process (ADR-1685 decision 1).
///
/// To watch this fail: make `ObservedStoreTime::observe` keep the larger of the
/// stored value and `ns` (`crates/ravel-object-store/src/s3/connector.rs`,
/// `self.ns.store(ns, Ordering::Relaxed)` becomes
/// `self.ns.fetch_max(ns, Ordering::Relaxed)`). The first two assertions still
/// pass and the third reports the noon observation where the eleven o'clock one
/// belongs.
#[tokio::test]
async fn a_later_response_with_an_older_date_replaces_the_observation() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    fake.seed("clock/object", b"payload");
    fake.script(
        Op::Get,
        [
            Fault::FixedDate(STORE_DATE_NOON),
            Fault::FixedDate(STORE_DATE_ELEVEN),
        ],
    );

    store
        .get("clock/object", GetRange::Full)
        .await
        .expect("the first GET must succeed");
    assert_eq!(
        store.observed_store_time_ns(),
        Some(STORE_DATE_NOON_NS),
        "the first response is observed"
    );

    store
        .get("clock/object", GetRange::Full)
        .await
        .expect("the second GET must succeed");
    assert_eq!(
        store.observed_store_time_ns(),
        Some(STORE_DATE_ELEVEN_NS),
        "the latest response wins: an older Date replaces a newer one"
    );
}

/// A response whose `Date` cannot be read changes nothing: the previous
/// observation stands rather than being cleared, which would turn a momentary
/// bad header into "no observation" and silently skip a caller's check.
///
/// The header is unparseable rather than absent because hyper stamps its own
/// `Date` on any response that carries none, so the fake cannot omit one; the
/// connector treats both the same way, and the missing-header case is pinned by
/// `connector.rs`'s own unit tests.
#[tokio::test]
async fn an_unreadable_date_leaves_the_previous_observation_standing() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    fake.seed("clock/object", b"payload");
    fake.script(
        Op::Get,
        [
            Fault::FixedDate(STORE_DATE_NOON),
            Fault::FixedDate("not-a-valid-date"),
        ],
    );

    store
        .get("clock/object", GetRange::Full)
        .await
        .expect("the first GET must succeed");
    store
        .get("clock/object", GetRange::Full)
        .await
        .expect("the second GET must succeed");

    assert_eq!(fake.count(Op::Get), 2, "both GETs reached the endpoint");
    assert_eq!(
        store.observed_store_time_ns(),
        Some(STORE_DATE_NOON_NS),
        "an unparseable Date leaves the previous observation alone"
    );
}

/// An error response carries the store's clock too, so a request that failed
/// still seeds the observation. This is what keeps a process that is being
/// throttled from falling back to "no observation" exactly when its writes are
/// retrying.
#[tokio::test]
async fn an_error_response_is_observed_like_any_other() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    fake.always(Op::Get, Fault::AccessDenied);

    let error = store
        .get("clock/denied", GetRange::Full)
        .await
        .expect_err("403 AccessDenied is permanent");
    assert!(
        matches!(error, StoreError::AccessDenied(_)),
        "a 403 maps to AccessDenied, got {error:?}"
    );
    // hyper stamped this response's `Date` itself: the assertion is that *some*
    // observation exists after a failed request, not which instant it names.
    assert!(
        store.observed_store_time_ns().is_some(),
        "a 403 response still reports the store's clock"
    );
}

// ---------------------------------------------------------------------------
// Raw-key ListObjectsV2 (ADR-2637 decision 1)
// ---------------------------------------------------------------------------

fn object_keys(page: &ListPage) -> Vec<&str> {
    page.objects.iter().map(|meta| meta.key.as_str()).collect()
}

fn unaddressable_keys(page: &ListPage) -> Vec<&str> {
    page.unaddressable.iter().map(|u| u.key.as_str()).collect()
}

fn page_size_store(fake: &FakeS3, page_size: usize) -> S3Store {
    S3Store::with_page_size(fake.config(), page_size).expect("a fake-endpoint S3Store must build")
}

/// A key with `\x01` in the middle of a page is reported, not listed, and the
/// keys around it still come back, with the metric counting it.
#[tokio::test]
async fn a_control_character_mid_page_is_reported_and_the_page_survives() {
    let fake = FakeS3::start().await;
    fake.seed("mid/a", b"1");
    fake.seed("mid/a\u{1}b", b"2");
    fake.seed("mid/c", b"3");
    let store = InstrumentedStore::new(fake.store());

    let page = store
        .list("mid/", None)
        .await
        .expect("an unaddressable key does not fail the page");

    assert_eq!(object_keys(&page), ["mid/a", "mid/c"]);
    assert_eq!(unaddressable_keys(&page), ["mid/a\u{1}b"]);
    assert_eq!(page.unaddressable[0].addresses, "mid/a%01b");
    assert!(page.next.is_none());
    assert_eq!(store.metrics().list_unaddressable(), 1);
}

/// `*` encodes lower (`%2A`). The next request resumes from the raw key, so the
/// drain sees every key once and no `ListOrderViolation`.
#[tokio::test]
async fn a_page_ending_on_a_key_that_encodes_lower_resumes_from_the_raw_key() {
    let fake = FakeS3::start().await;
    fake.seed("low/a*", b"1");
    fake.seed("low/b", b"2");
    let store = page_size_store(&fake, 1);

    let listing = list_all_reporting(&store, "low/")
        .await
        .expect("the drain completes without an order violation");

    let listed: Vec<&str> = listing.objects.iter().map(|m| m.key.as_str()).collect();
    assert_eq!(listed, ["low/b"]);
    assert_eq!(listing.unaddressable.count, 1);
    assert_eq!(listing.unaddressable.sample[0].key, "low/a*");
    let queries = fake.list_queries();
    assert_eq!(queries.len(), 2, "{queries:?}");
    assert_eq!(queries[0].get("start-after"), None);
    assert_eq!(
        queries[1].get("start-after").map(String::as_str),
        Some("low/a*")
    );
    assert_eq!(queries[1].get("continuation-token"), None);
}

/// `#` encodes higher (`%23`). Resuming from the raw key keeps `a$`, which
/// sorts between `a#` and `a%23`, in the listing.
#[tokio::test]
async fn a_page_ending_on_a_key_that_encodes_higher_skips_nothing() {
    assert!(!is_addressable_key("high/a#"));
    assert!(is_addressable_key("high/a$"));
    assert!("high/a#" < "high/a$" && "high/a$" < "high/a%23");
    let fake = FakeS3::start().await;
    fake.seed("high/a#", b"1");
    fake.seed("high/a$", b"2");
    fake.seed("high/b", b"3");
    let store = page_size_store(&fake, 1);

    let listing = list_all_reporting(&store, "high/")
        .await
        .expect("the drain completes");

    let listed: Vec<&str> = listing.objects.iter().map(|m| m.key.as_str()).collect();
    assert_eq!(
        listed,
        ["high/a$", "high/b"],
        "no key between the raw and the encoded form of the boundary key is skipped"
    );
    assert_eq!(listing.unaddressable.count, 1);
    assert_eq!(listing.unaddressable.sample[0].key, "high/a#");
    let queries = fake.list_queries();
    assert_eq!(
        queries[1].get("start-after").map(String::as_str),
        Some("high/a#")
    );
}

/// `get`, `put` and `delete` of an unaddressable key are refused before any
/// request is sent.
#[tokio::test]
async fn operations_on_an_unaddressable_key_send_no_request() {
    let fake = FakeS3::start().await;
    let store = fake.store();
    for key in ["refuse/a\u{1}b", "refuse/a*b"] {
        let outcomes = [
            store.get(key, GetRange::Full).await.map(|_| ()),
            store
                .put(key, Bytes::from_static(b"x"), PutOptions::default())
                .await
                .map(|_| ()),
            store.delete(key).await,
        ];
        for outcome in outcomes {
            assert!(
                matches!(&outcome, Err(StoreError::UnaddressableKey { key: refused, .. }) if refused == key),
                "{key:?}: expected UnaddressableKey, got {outcome:?}"
            );
        }
    }
    assert_eq!(fake.total_requests(), 0, "the server saw no request");
}

/// A truncated response with no `Contents` is followed by the token request,
/// and the keys after it come back.
#[tokio::test]
async fn an_empty_truncated_response_is_followed_by_its_token() {
    let fake = FakeS3::start().await;
    fake.script_list([
        list_body(Some("url"), &[], &[], true, Some("t1")),
        list_body(Some("url"), &["e/a", "e/b"], &[], false, None),
    ]);
    let store = fake.store();

    let page = store
        .list("e/", None)
        .await
        .expect("an empty truncated response does not fail the listing");

    assert_eq!(object_keys(&page), ["e/a", "e/b"]);
    assert!(page.next.is_none());
    let queries = fake.list_queries();
    assert_eq!(queries.len(), 2);
    assert_eq!(queries[0].get("continuation-token"), None);
    assert_eq!(
        queries[1].get("continuation-token").map(String::as_str),
        Some("t1")
    );
    assert_eq!(queries[1].get("start-after"), None);
}

/// The `discover_tenants` shape: three truncated responses of common prefixes
/// only. The follow-up requests carry `continuation-token` and never
/// `start-after`, and every prefix comes back once.
#[tokio::test]
async fn a_delimited_listing_of_prefix_only_responses_follows_tokens() {
    let fake = FakeS3::start().await;
    fake.script_list([
        list_body(Some("url"), &[], &["p/t1/", "p/t2/"], true, Some("k1")),
        list_body(Some("url"), &[], &["p/t3/"], true, Some("k2")),
        list_body(Some("url"), &[], &["p/t4/"], false, None),
    ]);
    let store = fake.store();

    let listing = store
        .list_delimited("p/")
        .await
        .expect("a delimited listing over truncated responses completes");

    assert_eq!(
        listing.common_prefixes,
        ["p/t1/", "p/t2/", "p/t3/", "p/t4/"]
    );
    let queries = fake.list_queries();
    assert_eq!(queries.len(), 3);
    assert_eq!(
        queries
            .iter()
            .map(|q| q.get("continuation-token").map(String::as_str))
            .collect::<Vec<_>>(),
        [None, Some("k1"), Some("k2")]
    );
    for query in &queries {
        assert_eq!(query.get("start-after"), None, "{query:?}");
        assert_eq!(query.get("delimiter").map(String::as_str), Some("/"));
    }
}

/// A common prefix with `\x01` lands in `unaddressable_prefixes`, not in
/// `common_prefixes`, and counts toward `ravel_store_list_unaddressable_total`.
#[tokio::test]
async fn an_unaddressable_common_prefix_is_reported_and_counted() {
    let fake = FakeS3::start().await;
    fake.seed("t/a\u{1}/x", b"1");
    fake.seed("t/b/x", b"2");
    let store = InstrumentedStore::new(fake.store());

    let listing = store
        .list_delimited("t/")
        .await
        .expect("an unaddressable prefix does not fail the listing");

    assert_eq!(listing.common_prefixes, ["t/b/"]);
    assert_eq!(listing.unaddressable_prefixes, ["t/a\u{1}/"]);
    assert_eq!(store.metrics().list_unaddressable(), 1);
}

#[tokio::test]
async fn a_repeated_continuation_token_is_refused() {
    let fake = FakeS3::start().await;
    fake.script_list([
        list_body(Some("url"), &["r/a"], &[], true, Some("r1")),
        list_body(Some("url"), &["r/b"], &[], true, Some("r1")),
    ]);
    let store = fake.store();

    let error = store
        .list("r/", None)
        .await
        .expect_err("a repeated token must fail the listing");

    assert!(
        matches!(&error, StoreError::ListRepeatedToken { prefix } if prefix == "r/"),
        "got {error:?}"
    );
    assert_eq!(fake.count(Op::List), 2);
}

/// Responses that stay truncated and empty with a fresh token each time stop
/// after the 16 empty responses in a row a page allows.
#[tokio::test]
async fn a_listing_that_never_ends_stops_at_the_response_ceiling() {
    let fake = FakeS3::start().await;
    fake.script_list(
        (0..40).map(|i| list_body(Some("url"), &[], &[], true, Some(&format!("c{i}")))),
    );
    let store = page_size_store(&fake, 1);

    let error = store
        .list("c/", None)
        .await
        .expect_err("a token that never ends must fail the listing");

    assert!(
        matches!(&error, StoreError::ListPageCeiling { prefix, ceiling: 16 } if prefix == "c/"),
        "got {error:?}"
    );
    assert_eq!(fake.count(Op::List), 16);
}

/// A page that fills on a truncated response without a token is complete:
/// the token would only be needed for a request the page never sends.
#[tokio::test]
async fn a_full_page_without_a_token_is_complete() {
    let fake = FakeS3::start().await;
    fake.script_list([list_body(Some("url"), &["f/a"], &[], true, None)]);
    let store = page_size_store(&fake, 1);

    let page = store
        .list("f/", None)
        .await
        .expect("a full page does not need a token");

    assert_eq!(object_keys(&page), ["f/a"]);
    assert_eq!(page.next.map(|token| token.0), Some("f/a".to_string()));
    assert_eq!(fake.count(Op::List), 1);
}

/// One key of a two-key page, truncated without a token: the page needs a
/// next request and has nothing to send it with.
#[tokio::test]
async fn a_truncated_response_without_a_token_is_permanent() {
    let fake = FakeS3::start().await;
    fake.script_list([list_body(Some("url"), &["n/a"], &[], true, None)]);
    let store = page_size_store(&fake, 2);

    let error = store
        .list("n/", None)
        .await
        .expect_err("a truncated response without a token must fail");

    assert!(
        matches!(&error, StoreError::Permanent(message)
            if message.contains("\"n/\"") && message.contains("NextContinuationToken")),
        "got {error:?}"
    );
    assert_eq!(fake.count(Op::List), 1);
}

/// Under `EncodingType=url`, `%2B` is `+`, `+` is a space and `%0A` a newline;
/// without it the text is read literally.
#[tokio::test]
async fn listed_keys_are_url_decoded_only_when_the_response_says_so() {
    let fake = FakeS3::start().await;
    fake.script_list([
        list_body(
            Some("url"),
            &["d/%0A", "d/a+b", "d/a%2Bb"],
            &[],
            false,
            None,
        ),
        list_body(None, &["l/a%2Bb", "l/a+b"], &[], false, None),
    ]);
    let store = fake.store();

    let encoded = store.list("d/", None).await.expect("encoded listing");
    assert_eq!(object_keys(&encoded), ["d/a b", "d/a+b"]);
    assert_eq!(unaddressable_keys(&encoded), ["d/\n"]);

    let literal = store.list("l/", None).await.expect("literal listing");
    assert_eq!(object_keys(&literal), ["l/a+b"]);
    assert_eq!(unaddressable_keys(&literal), ["l/a%2Bb"]);
}

/// A key under `EncodingType=url` holding a `%` not followed by two hex
/// digits does not decode: it is reported under its listed text and counted,
/// and the keys around it still come back.
#[tokio::test]
async fn a_key_that_does_not_url_decode_is_reported_and_counted() {
    let fake = FakeS3::start().await;
    fake.script_list([list_body(
        Some("url"),
        &["u/a", "u/100%", "u/b"],
        &[],
        false,
        None,
    )]);
    let store = InstrumentedStore::new(fake.store());

    let page = store
        .list("u/", None)
        .await
        .expect("an undecodable key does not fail the listing");

    assert_eq!(object_keys(&page), ["u/a", "u/b"]);
    assert_eq!(unaddressable_keys(&page), ["u/100%"]);
    assert_eq!(page.unaddressable[0].addresses, "u/100%25");
    assert!(page.next.is_none());
    assert_eq!(store.metrics().list_unaddressable(), 1);
}

/// The status table of decision 1, with the attempt count the retry rules
/// imply: 403, 301 and 400 are sent once, 429 is retried, and a 503 that never
/// clears is sent `1 + max_retries` times and surfaces as `Throttled`.
#[tokio::test]
async fn list_statuses_map_per_the_decision_one_table() {
    type Expected = fn(&StoreError) -> bool;
    let cases: [(Fault, Expected); 3] = [
        (Fault::AccessDenied, |e| {
            matches!(e, StoreError::AccessDenied(_))
        }),
        (
            Fault::MovedPermanently,
            |e| matches!(e, StoreError::Permanent(m) if m.contains("301") && m.contains("redirect")),
        ),
        (
            Fault::BadRequest,
            |e| matches!(e, StoreError::Permanent(m) if m.contains("400") && m.contains("InvalidArgument")),
        ),
    ];
    for (fault, expected) in cases {
        let fake = FakeS3::start().await;
        fake.script(Op::List, [fault]);
        let error = fake
            .store()
            .list("s/", None)
            .await
            .expect_err("a permanent status fails the listing");
        assert!(expected(&error), "{fault:?}: got {error:?}");
        assert!(!error.is_retryable(), "{fault:?}: {error:?}");
        assert_eq!(fake.count(Op::List), 1, "{fault:?} is never retried");
    }

    let fake = FakeS3::start().await;
    fake.seed("s/a", b"1");
    fake.script(Op::List, [Fault::TooManyRequests]);
    let page = fake
        .store()
        .list("s/", None)
        .await
        .expect("a 429 is retried and the retry succeeds");
    assert_eq!(object_keys(&page), ["s/a"]);
    assert_eq!(fake.count(Op::List), 2);

    let fake = FakeS3::start().await;
    fake.always(Op::List, Fault::ServiceUnavailable);
    let error = fake
        .store()
        .list("s/", None)
        .await
        .expect_err("a 503 that never clears fails the listing");
    assert!(
        matches!(error, StoreError::Throttled { .. }),
        "got {error:?}"
    );
    assert_eq!(fake.count(Op::List), 11, "one attempt plus ten retries");
}

/// A 301 whose `Location` names another endpoint is not followed: the listing
/// fails with the region and endpoint hint, and the other endpoint never sees
/// a request. A followed redirect would carry the signed request elsewhere and
/// surface as that endpoint's answer instead.
#[tokio::test]
async fn a_list_redirect_with_a_location_is_not_followed() {
    let fake = FakeS3::start().await;
    let elsewhere = FakeS3::start().await;
    let location: &'static str = Box::leak(
        format!("http://{}/{BUCKET}?list-type=2&prefix=s%2F", elsewhere.addr).into_boxed_str(),
    );
    fake.script(Op::List, [Fault::MovedPermanentlyTo(location)]);

    let error = fake
        .store()
        .list("s/", None)
        .await
        .expect_err("a redirect fails the listing");

    assert!(
        matches!(&error, StoreError::Permanent(message)
            if message.contains("HTTP 301 redirect, not followed")
                && message.contains("check the configured region and endpoint")),
        "got {error:?}"
    );
    assert_eq!(fake.count(Op::List), 1, "a redirect is never retried");
    assert_eq!(
        elsewhere.total_requests(),
        0,
        "the redirect target must see no request"
    );
}

/// The three ADR-2637 properties pass on `S3Store` against this endpoint, with
/// the fake's storage as the foreign-key seeder.
#[tokio::test]
async fn the_unaddressable_key_properties_pass_on_the_scripted_endpoint() {
    let fake = FakeS3::start().await;
    let store = page_size_store(&fake, 2);
    let seeder = fake.seeder();

    let report =
        run_conformance_suite_with_seeder(&store, "sys/qualify/fake-s3/", 2, Some(&seeder)).await;

    assert!(report.not_run.is_empty(), "{:?}", report.not_run);
    for property in [
        Property::OperationsRefuseUnaddressableKeys,
        Property::UnaddressableKeysAreCounted,
        Property::ListedKeysRoundTripPlusAndSpace,
    ] {
        let result = report
            .results
            .iter()
            .find(|r| r.property == property)
            .expect("every property is probed");
        assert!(result.passed, "{}: {}", property.name(), result.detail);
    }
}

/// The listing's own requests are billed through the counting connector: a
/// `list` retried once records two `list` attempts, and a `list_delimited`
/// records its attempt under `list_delimited`, not `list`.
#[tokio::test]
async fn listing_attempts_are_billed_per_request_and_per_operation() {
    let fake = FakeS3::start().await;
    let metrics = Arc::new(StoreMetrics::default());
    let store = InstrumentedStore::with_metrics(
        fake.store_with_metrics(Arc::clone(&metrics)),
        Arc::clone(&metrics),
    );
    fake.seed("billed/k", b"v");
    fake.script(Op::List, [Fault::ServiceUnavailable]);

    let page = store
        .list("billed/", None)
        .await
        .expect("one 503 is retried");
    assert_eq!(object_keys(&page), ["billed/k"]);
    let after_list = metrics.snapshot();
    assert_eq!(fake.count(Op::List), 2, "one faulted request, one served");
    assert_eq!(after_list.list.calls, 1);
    assert_eq!(
        after_list.list.attempts, 2,
        "every ListObjectsV2 request is an attempt"
    );

    store
        .list_delimited("billed/")
        .await
        .expect("an unfaulted delimited listing succeeds");
    let after_delimited = metrics.snapshot();
    assert_eq!(after_delimited.list_delimited.attempts, 1);
    assert_eq!(
        after_delimited.list.attempts, 2,
        "a delimited listing is not billed to list"
    );
}

// ---------------------------------------------------------------------------
// Request tally (ADR-5171 decision 1, issue #5171)
// ---------------------------------------------------------------------------
//
// `attempts` above is one counter for the whole process. A `RequestTally` is
// the same count for one call: the caller wraps the call's future and reads
// how many HTTP requests it issued. Every figure below is checked against the
// requests the endpoint logged for that key.

/// GET requests the endpoint logged for `key`.
fn gets_of(fake: &FakeS3, key: &str) -> Vec<Seen> {
    fake.requests(Op::Get)
        .into_iter()
        .filter(|seen| seen.key == key)
        .collect()
}

/// `get` attempts recorded on `metrics` so far.
fn get_attempts(metrics: &StoreMetrics) -> u64 {
    metrics.snapshot().get.attempts
}

/// A store with a 1 MiB read chunk reporting into a fresh metrics handle, and
/// that chunk.
fn tallied_store(fake: &FakeS3) -> (S3Store, Arc<StoreMetrics>, usize) {
    let http = small_chunk_http();
    let bound = http.effective_max_whole_read_bytes();
    assert_eq!(
        bound,
        1024 * 1024,
        "the tally tests' object sizes are written against a 1 MiB chunk"
    );
    let metrics = Arc::new(StoreMetrics::default());
    let store = fake.store_with_http_and_metrics(http, Arc::clone(&metrics));
    (store, metrics, bound)
}

/// A whole-object read tallies `ceil(size / chunk)`: one request per chunk
/// above the chunk, one request at or under it. Each read is also the only
/// call on its metrics handle while it runs, so its tally equals the growth of
/// `get` attempts.
#[tokio::test]
async fn a_whole_object_read_tallies_one_request_per_chunk() {
    let fake = FakeS3::start().await;
    let (store, metrics, bound) = tallied_store(&fake);

    for (key, size, requests) in [
        ("tally/not-a-multiple", 5 * bound + 123, 6u64),
        ("tally/exact-multiple", 3 * bound, 3),
        ("tally/at-the-chunk", bound, 1),
        ("tally/under-the-chunk", 77, 1),
    ] {
        assert_eq!(size.div_ceil(bound) as u64, requests, "{key}");
        let object = patterned(size);
        fake.seed(key, &object);
        let attempts_before = get_attempts(&metrics);

        let tally = RequestTally::new();
        let outcome = tally
            .scope(store.get(key, GetRange::Full))
            .await
            .expect("a whole-object read must succeed");

        assert_eq!(&outcome.data[..], &object[..], "{key}");
        assert_eq!(tally.requests(), requests, "{key}");
        assert_eq!(gets_of(&fake, key).len() as u64, requests, "{key}");
        assert_eq!(
            get_attempts(&metrics) - attempts_before,
            requests,
            "{key}: the tally is the growth of the get attempts counter"
        );
    }
}

/// A caller-supplied range is never split, so a bounded or suffix read larger
/// than the chunk tallies 1.
#[tokio::test]
async fn a_ranged_read_larger_than_the_chunk_tallies_one_request() {
    let fake = FakeS3::start().await;
    let (store, metrics, bound) = tallied_store(&fake);
    fake.seed("tally/ranged", &patterned(5 * bound));
    let chunk = bound as u64;

    for (range, len) in [
        (GetRange::Range(0, 3 * chunk), 3 * bound),
        (GetRange::Suffix(2 * chunk), 2 * bound),
    ] {
        let seen_before = gets_of(&fake, "tally/ranged").len();
        let attempts_before = get_attempts(&metrics);
        let tally = RequestTally::new();
        let outcome = tally
            .scope(store.get("tally/ranged", range))
            .await
            .expect("a ranged read must succeed");
        assert_eq!(outcome.data.len(), len, "{range:?}");
        assert_eq!(tally.requests(), 1, "{range:?}");
        assert_eq!(
            gets_of(&fake, "tally/ranged").len() - seen_before,
            1,
            "{range:?}"
        );
        assert_eq!(get_attempts(&metrics) - attempts_before, 1, "{range:?}");
    }
}

/// A first attempt answered 503 before any response headers the client keeps
/// is retried inside `object_store`: the read tallies one more request than
/// the same read with no fault, for a one-request read and for a split one.
#[tokio::test]
async fn a_retried_first_attempt_tallies_one_more_request() {
    let fake = FakeS3::start().await;
    let (store, metrics, bound) = tallied_store(&fake);

    for (key, size, clean_requests) in [
        ("tally/retry-single", 77, 1u64),
        ("tally/retry-split", 2 * bound + 5, 3),
    ] {
        let object = patterned(size);
        fake.seed(key, &object);

        let clean = RequestTally::new();
        clean
            .scope(store.get(key, GetRange::Full))
            .await
            .expect("an unfaulted read must succeed");
        assert_eq!(clean.requests(), clean_requests, "{key}");

        fake.script(Op::Get, [Fault::ServiceUnavailable]);
        let attempts_before = get_attempts(&metrics);
        let retried = RequestTally::new();
        let outcome = retried
            .scope(store.get(key, GetRange::Full))
            .await
            .expect("one 503 is retried");

        assert_eq!(&outcome.data[..], &object[..], "{key}");
        assert_eq!(retried.requests(), clean_requests + 1, "{key}");
        let seen = gets_of(&fake, key);
        assert_eq!(seen.len() as u64, 2 * clean_requests + 1, "{key}");
        assert_eq!(
            seen.iter().filter(|seen| seen.fault.is_some()).count(),
            1,
            "{key}: the scripted 503 fired"
        );
        assert_eq!(
            get_attempts(&metrics) - attempts_before,
            clean_requests + 1,
            "{key}"
        );
    }
}

/// A body cut mid-stream is not an error to the caller: `object_store`
/// re-requests the bytes it has not received, by range, and that request is
/// tallied with the one it replaces. The endpoint sends the first half of the
/// body before it cuts, so the re-request starts at the middle. It repeats the
/// original request's options, so on these unpinned reads it carries no
/// `If-Match`.
#[tokio::test]
async fn a_body_cut_mid_stream_tallies_the_re_request_for_the_rest() {
    let fake = FakeS3::start().await;
    let (store, metrics, _) = tallied_store(&fake);
    let object = patterned(64);
    fake.seed("tally/cut", &object);

    // (the read, the bytes it returns, the range of the request that is cut,
    // the range of the re-request)
    for (range, expected, cut, rest) in [
        (GetRange::Full, &object[..], None, (32, 63)),
        (
            GetRange::Range(10, 50),
            &object[10..50],
            Some((10, 49)),
            (30, 49),
        ),
    ] {
        let seen_before = gets_of(&fake, "tally/cut").len();
        let attempts_before = get_attempts(&metrics);
        fake.script(Op::Get, [Fault::CutGetBody]);

        let tally = RequestTally::new();
        let outcome = tally
            .scope(store.get("tally/cut", range))
            .await
            .expect("a cut body is re-requested, not surfaced");

        assert_eq!(&outcome.data[..], expected, "{range:?}");
        assert_eq!(tally.requests(), 2, "{range:?}");
        let seen = &gets_of(&fake, "tally/cut")[seen_before..];
        assert_eq!(seen.len(), 2, "{range:?}: saw {seen:?}");
        assert_eq!(seen[0].fault, Some(Fault::CutGetBody), "{range:?}");
        assert_eq!(seen[0].range, cut, "{range:?}");
        assert_eq!(seen[1].fault, None, "{range:?}");
        assert_eq!(seen[1].range, Some(rest), "{range:?}");
        assert_eq!(seen[1].if_match, None, "{range:?}");
        assert_eq!(get_attempts(&metrics) - attempts_before, 2, "{range:?}");
    }
}

/// Two reads overlapping in time, on two spawned tasks, against one store with
/// one metrics handle: each tally reads its own read's requests. The endpoint
/// holds each read's first request until both are in flight, so the second
/// read's first request lands inside the first read whatever the scheduling.
///
/// The shared `attempts` counter grows by both reads' requests while either
/// runs, which is why a tally cannot be taken as its growth around a call.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn overlapping_reads_on_two_tasks_each_tally_their_own_requests() {
    let fake = FakeS3::start().await;
    let (store, metrics, bound) = tallied_store(&fake);
    let store = Arc::new(store);
    let six_chunks = patterned(5 * bound + 123);
    let three_chunks = patterned(2 * bound + 7);
    fake.seed("tally/six", &six_chunks);
    fake.seed("tally/three", &three_chunks);
    fake.hold(&[Op::Get], 2, Duration::from_secs(5));

    let six = RequestTally::new();
    let three = RequestTally::new();
    let first = tokio::spawn(six.scope({
        let store = Arc::clone(&store);
        async move { store.get("tally/six", GetRange::Full).await }
    }));
    tokio::time::timeout(Duration::from_secs(30), fake.wait_in_flight(1))
        .await
        .expect("the first read's first request reaches the endpoint");
    let second = tokio::spawn(three.scope({
        let store = Arc::clone(&store);
        async move { store.get("tally/three", GetRange::Full).await }
    }));

    let first = first
        .await
        .expect("the first read's task finishes")
        .expect("the first read succeeds");
    let second = second
        .await
        .expect("the second read's task finishes")
        .expect("the second read succeeds");
    assert_eq!(&first.data[..], &six_chunks[..]);
    assert_eq!(&second.data[..], &three_chunks[..]);

    // The reads overlapped: the second read's first request arrived while the
    // first read's first request was still held, before any other request.
    let order: Vec<String> = fake
        .requests(Op::Get)
        .into_iter()
        .take(2)
        .map(|seen| seen.key)
        .collect();
    assert_eq!(order, ["tally/six", "tally/three"]);

    assert_eq!(six.requests(), 6);
    assert_eq!(three.requests(), 3);
    assert_eq!(gets_of(&fake, "tally/six").len(), 6);
    assert_eq!(gets_of(&fake, "tally/three").len(), 3);
    assert_eq!(
        get_attempts(&metrics),
        9,
        "the shared counter holds both reads' requests"
    );
}

/// `get`, `get_with_pin` and `get_pinned` share one read path and each fills
/// the tally, for a split read and for a one-request read.
#[tokio::test]
async fn get_get_with_pin_and_get_pinned_each_fill_the_tally() {
    let fake = FakeS3::start().await;
    let (store, _, bound) = tallied_store(&fake);

    for (key, size, requests) in [
        ("tally/paths-split", 5 * bound + 123, 6u64),
        ("tally/paths-single", 77, 1),
    ] {
        let object = patterned(size);
        fake.seed(key, &object);
        let (_, pin) = store.pin_of(key).await.expect("pin_of");

        let plain = RequestTally::new();
        let outcome = plain
            .scope(store.get(key, GetRange::Full))
            .await
            .expect("get");
        assert_eq!(&outcome.data[..], &object[..], "{key}");
        assert_eq!(plain.requests(), requests, "{key}: get");

        let with_pin = RequestTally::new();
        let read = with_pin
            .scope(store.get_with_pin(key, GetRange::Full))
            .await
            .expect("get_with_pin");
        assert_eq!(&read.outcome.data[..], &object[..], "{key}");
        assert_eq!(with_pin.requests(), requests, "{key}: get_with_pin");

        let pinned = RequestTally::new();
        let read = pinned
            .scope(store.get_pinned(key, GetRange::Full, &pin))
            .await
            .expect("get_pinned");
        assert_eq!(&read.outcome.data[..], &object[..], "{key}");
        assert_eq!(pinned.requests(), requests, "{key}: get_pinned");

        assert_eq!(gets_of(&fake, key).len() as u64, 3 * requests, "{key}");
    }
}

/// A tally installed outside a decorator sees the requests of a read issued
/// through it: each decorator awaits the inner call in place, on the caller's
/// task. Checked for each decorator alone and for the chain `ravel-server`
/// builds (the S3 store, KMS routing, instrumentation, a scheduled handle).
#[tokio::test]
async fn a_tally_outside_the_decorators_sees_the_requests_of_a_read_through_them() {
    let fake = FakeS3::start().await;
    let http = small_chunk_http();
    let bound = http.effective_max_whole_read_bytes();
    let metrics = Arc::new(StoreMetrics::default());
    let object = patterned(5 * bound + 123);
    fake.seed("tally/decorated", &object);
    let (_, pin) = fake.store().pin_of("tally/decorated").await.expect("pin");

    let base = || -> Arc<dyn ObjectStoreBackend> {
        Arc::new(fake.store_with_http_and_metrics(http.clone(), Arc::clone(&metrics)))
    };
    let kms = |inner: Arc<dyn ObjectStoreBackend>| -> Arc<dyn ObjectStoreBackend> {
        Arc::new(KmsRoutingStore::new(
            inner,
            fake.config(),
            http.clone(),
            Arc::clone(&metrics),
        ))
    };
    let instrumented = |inner: Arc<dyn ObjectStoreBackend>| -> Arc<dyn ObjectStoreBackend> {
        Arc::new(InstrumentedStore::with_metrics(inner, Arc::clone(&metrics)))
    };
    let scheduler = SchedulerConfig::new(8, 2, 1);
    let decorated: Vec<(&str, Arc<dyn ObjectStoreBackend>)> = vec![
        ("InstrumentedStore", instrumented(base())),
        (
            "scheduled foreground handle",
            ClassedStore::scheduled(base(), scheduler).foreground(),
        ),
        (
            "scheduled background handle",
            ClassedStore::scheduled(base(), scheduler).background(),
        ),
        (
            "passthrough handle",
            ClassedStore::passthrough(base()).foreground(),
        ),
        ("KmsRoutingStore", kms(base())),
        (
            "FaultStore",
            Arc::new(FaultStore::new(base(), FaultPlan::empty())),
        ),
        (
            "the server's chain",
            ClassedStore::scheduled(instrumented(kms(base())), scheduler).foreground(),
        ),
    ];

    for (name, store) in decorated {
        let seen_before = gets_of(&fake, "tally/decorated").len();

        let plain = RequestTally::new();
        let outcome = plain
            .scope(store.get("tally/decorated", GetRange::Full))
            .await
            .expect("get");
        assert_eq!(&outcome.data[..], &object[..], "{name}");
        assert_eq!(plain.requests(), 6, "{name}: get");

        let with_pin = RequestTally::new();
        with_pin
            .scope(store.get_with_pin("tally/decorated", GetRange::Full))
            .await
            .expect("get_with_pin");
        assert_eq!(with_pin.requests(), 6, "{name}: get_with_pin");

        let pinned = RequestTally::new();
        pinned
            .scope(store.get_pinned("tally/decorated", GetRange::Full, &pin))
            .await
            .expect("get_pinned");
        assert_eq!(pinned.requests(), 6, "{name}: get_pinned");

        assert_eq!(
            gets_of(&fake, "tally/decorated").len() - seen_before,
            18,
            "{name}"
        );
    }
}

/// A read with no tally installed issues its requests as before and adds to
/// no tally: not to one that exists and is installed nowhere, and not to one
/// installed around another future polled on the same task at the same time.
#[tokio::test]
async fn a_read_with_no_tally_installed_adds_to_no_tally() {
    let fake = FakeS3::start().await;
    let (store, metrics, bound) = tallied_store(&fake);
    let object = patterned(2 * bound + 5);
    fake.seed("tally/untallied", &object);

    let installed_nowhere = RequestTally::new();
    let around_a_sibling = RequestTally::new();
    let (outcome, ()) = tokio::join!(
        store.get("tally/untallied", GetRange::Full),
        around_a_sibling.scope(async {
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
        }),
    );

    let outcome = outcome.expect("an untallied read must succeed");
    assert_eq!(&outcome.data[..], &object[..]);
    assert_eq!(gets_of(&fake, "tally/untallied").len(), 3);
    assert_eq!(get_attempts(&metrics), 3);
    assert_eq!(installed_nowhere.requests(), 0);
    assert_eq!(around_a_sibling.requests(), 0);
}

/// The tally is read on an error as on a success: a refused read tallies the
/// request that was refused.
#[tokio::test]
async fn a_failed_read_tallies_the_requests_it_issued() {
    let fake = FakeS3::start().await;
    let (store, metrics, _) = tallied_store(&fake);

    let tally = RequestTally::new();
    let missing = tally
        .scope(store.get("tally/missing", GetRange::Full))
        .await;

    assert!(
        matches!(missing, Err(StoreError::NotFound)),
        "got {missing:?}"
    );
    assert_eq!(tally.requests(), 1);
    assert_eq!(gets_of(&fake, "tally/missing").len(), 1);
    assert_eq!(get_attempts(&metrics), 1);
}

/// A read dropped before it completes leaves the requests it had issued
/// readable on the caller's handle. The first request is answered 503 and the
/// retry is never answered, so when the read is dropped it has issued exactly
/// two requests and cannot issue a third.
#[tokio::test]
async fn a_read_dropped_part_way_keeps_the_requests_issued_so_far() {
    let fake = FakeS3::start().await;
    let store = Arc::new(fake.store());
    fake.seed("tally/dropped", b"never fully served");
    fake.script(Op::Get, [Fault::ServiceUnavailable, Fault::Stall]);

    let tally = RequestTally::new();
    let read = tokio::spawn(tally.scope({
        let store = Arc::clone(&store);
        async move { store.get("tally/dropped", GetRange::Full).await }
    }));
    let both_sent = async {
        while fake.count(Op::Get) < 2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(30), both_sent)
        .await
        .expect("the retry reaches the endpoint");
    read.abort();
    let joined = read.await;

    assert!(
        joined.is_err_and(|e| e.is_cancelled()),
        "the read was dropped, not finished"
    );
    assert_eq!(tally.requests(), 2);
    assert_eq!(fake.count(Op::Get), 2);
}

/// The connector adds to the tally for exactly the requests it records as
/// attempts, on every operation: each call here runs under a fresh tally on an
/// otherwise idle metrics handle, and its tally equals the growth of its own
/// operation's `attempts`.
#[tokio::test]
async fn each_operations_tally_equals_the_growth_of_its_attempts() {
    let fake = FakeS3::start().await;
    let (store, metrics, _) = tallied_store(&fake);
    let attempts = |op: StoreOp| metrics.snapshot().op(op).attempts;

    fake.script(Op::Put, [Fault::ServiceUnavailable]);
    let tally = RequestTally::new();
    tally
        .scope(store.put(
            "tally/ops/k",
            Bytes::from_static(b"value"),
            PutOptions::default(),
        ))
        .await
        .expect("one 503 is retried");
    assert_eq!(tally.requests(), 2, "put: the 503 and the retry");
    assert_eq!(attempts(StoreOp::Put), 2);

    let tally = RequestTally::new();
    tally
        .scope(store.get("tally/ops/k", GetRange::Full))
        .await
        .expect("get");
    assert_eq!(tally.requests(), 1, "get");
    assert_eq!(attempts(StoreOp::Get), 1);

    let tally = RequestTally::new();
    tally.scope(store.head("tally/ops/k")).await.expect("head");
    assert_eq!(tally.requests(), 1, "head");
    assert_eq!(attempts(StoreOp::Head), 1);

    let tally = RequestTally::new();
    tally
        .scope(store.list("tally/ops/", None))
        .await
        .expect("list");
    assert_eq!(tally.requests(), 1, "list");
    assert_eq!(attempts(StoreOp::List), 1);

    let tally = RequestTally::new();
    tally
        .scope(store.list_delimited("tally/ops/"))
        .await
        .expect("list_delimited");
    assert_eq!(tally.requests(), 1, "list_delimited");
    assert_eq!(attempts(StoreOp::ListDelimited), 1);

    let tally = RequestTally::new();
    tally
        .scope(store.delete("tally/ops/k"))
        .await
        .expect("delete");
    assert_eq!(tally.requests(), 1, "delete");
    assert_eq!(attempts(StoreOp::Delete), 1);

    assert_eq!(
        fake.total_requests(),
        7,
        "every request tallied, and no other"
    );
}

/// A call that runs a second operation inside it tallies the requests of both:
/// a `CreateIfAbsent` put answered 409 settles it with a HEAD, which runs under
/// its own `Head` scope. The put's tally is 2 while `Put` attempts grow by 1
/// and `Head` attempts by 1, so the tally is the attempts the call added summed
/// over every operation, not the growth of its own operation's attempts.
#[tokio::test]
async fn a_put_settling_a_409_with_a_head_tallies_both_requests() {
    let fake = FakeS3::start().await;
    let (store, metrics, _) = tallied_store(&fake);
    let attempts = |op: StoreOp| metrics.snapshot().op(op).attempts;
    fake.script(Op::Put, [Fault::ConditionalConflict]);

    let tally = RequestTally::new();
    let outcome = tally
        .scope(store.put(
            "tally/conflict",
            Bytes::from_static(b"value"),
            PutOptions::create_if_absent(),
        ))
        .await;

    assert!(
        matches!(outcome, Err(StoreError::Transient(_))),
        "an absent-key 409 settles as Transient, got {outcome:?}"
    );
    assert_eq!(tally.requests(), 2, "the 409 PUT and the HEAD");
    assert_eq!(attempts(StoreOp::Put), 1);
    assert_eq!(attempts(StoreOp::Head), 1);
    assert_eq!(fake.count(Op::Put), 1);
    assert_eq!(fake.count(Op::Head), 1);
    assert_eq!(fake.total_requests(), 2);
}

/// `put_multipart` and its upload's part and complete requests are `put`
/// attempts, so each reaches the tally.
#[tokio::test]
async fn a_multipart_upload_through_put_multipart_tallies_each_request() {
    let fake = FakeS3::start().await;
    let (store, metrics, _) = tallied_store(&fake);
    let first = Bytes::from(patterned(ravel_object_store::MULTIPART_MIN_PART_SIZE));
    let last = Bytes::from_static(b"the last part");

    let tally = RequestTally::new();
    tally
        .scope(async {
            let mut upload = store
                .put_multipart("tally/multipart")
                .await
                .expect("create the upload");
            upload
                .put_part(first.clone(), None)
                .await
                .expect("first part");
            upload
                .put_part(last.clone(), None)
                .await
                .expect("last part");
            upload.complete().await.expect("complete");
        })
        .await;

    assert_eq!(tally.requests(), 4);
    assert_eq!(fake.count(Op::CreateMultipart), 1);
    assert_eq!(fake.count(Op::UploadPart), 2);
    assert_eq!(fake.count(Op::CompleteMultipart), 1);
    assert_eq!(fake.total_requests(), 4);
    for op in StoreOp::ALL {
        let attempts = if op == StoreOp::Put { 4 } else { 0 };
        assert_eq!(metrics.snapshot().op(op).attempts, attempts, "{op:?}");
    }
    let mut expected = first.to_vec();
    expected.extend_from_slice(&last);
    assert_eq!(
        fake.object("tally/multipart").as_deref(),
        Some(&expected[..])
    );
}

// ---------------------------------------------------------------------------
// The billed counts (ADR-5559 decision 2)
// ---------------------------------------------------------------------------

/// The attempts of `task` and `op` by kind, in [`AttemptKind::ALL`] order:
/// whole, range, and multipart create, part, complete and abort.
fn by_kind(metrics: &StoreMetrics, task: StoreTask, op: StoreOp) -> [u64; ATTEMPT_KIND_COUNT] {
    let billed = metrics.task_snapshot(task).billed().op(op);
    AttemptKind::ALL.map(|kind| {
        billed
            .attempts(kind)
            .counted()
            .expect("the S3 adapter records the kind")
    })
}

/// A payload one byte above the threshold `put` switches to multipart at: two
/// full parts and one of one byte.
fn three_part_payload() -> Bytes {
    assert_eq!(
        (MULTIPART_THRESHOLD + 1).div_ceil(MULTIPART_PART_SIZE),
        3,
        "the tests' part counts are written against this"
    );
    Bytes::from(vec![5u8; MULTIPART_THRESHOLD + 1])
}

#[tokio::test]
async fn multipart_create_part_and_complete_are_three_kinds_of_put_attempt() {
    let fake = FakeS3::start().await;
    let metrics = Arc::new(StoreMetrics::default());
    let store = Arc::new(fake.store_with_metrics(Arc::clone(&metrics)));
    let store = store.for_task(StoreTask::Compaction);

    store
        .put("kinds/large", three_part_payload(), PutOptions::default())
        .await
        .expect("multipart put");
    store
        .put(
            "kinds/small",
            Bytes::from_static(b"x"),
            PutOptions::default(),
        )
        .await
        .expect("single put");

    assert_eq!(fake.count(Op::CreateMultipart), 1);
    assert_eq!(fake.count(Op::UploadPart), 3);
    assert_eq!(fake.count(Op::CompleteMultipart), 1);
    assert_eq!(fake.count(Op::Put), 1);
    assert_eq!(
        by_kind(&metrics, StoreTask::Compaction, StoreOp::Put),
        [1, 0, 1, 3, 1, 0]
    );
    assert_eq!(metrics.snapshot().put.attempts, 6);
}

#[tokio::test]
async fn a_multipart_abort_is_its_own_kind() {
    let fake = FakeS3::start().await;
    let metrics = Arc::new(StoreMetrics::default());
    let store = fake.store_with_metrics(Arc::clone(&metrics));
    fake.script(Op::CompleteMultipart, [Fault::AccessDenied]);

    store
        .put("kinds/aborted", three_part_payload(), PutOptions::default())
        .await
        .expect_err("a refused complete fails the put");

    let completes = fake.requests(Op::CompleteMultipart);
    assert_eq!(completes.len(), 1);
    assert_eq!(completes[0].fault, Some(Fault::AccessDenied));
    assert_eq!(fake.count(Op::AbortMultipart), 1);
    assert_eq!(
        by_kind(&metrics, StoreTask::Unattributed, StoreOp::Put),
        [0, 0, 1, 3, 1, 1]
    );
    assert_eq!(metrics.snapshot().put.attempts, 6);
    assert_eq!(metrics.snapshot().delete.attempts, 0, "it keeps op put");
}

/// Every request of an upload the caller drives counts under the task of the
/// handle that opened it, and the decorator above still counts no call.
#[tokio::test]
async fn an_explicit_multipart_upload_is_counted() {
    let fake = FakeS3::start().await;
    let metrics = Arc::new(StoreMetrics::default());
    let store = Arc::new(InstrumentedStore::with_metrics(
        fake.store_with_metrics(Arc::clone(&metrics)),
        Arc::clone(&metrics),
    ));
    let compaction = store.for_task(StoreTask::Compaction);
    let part = Bytes::from(vec![7u8; ravel_object_store::MULTIPART_MIN_PART_SIZE]);

    let mut upload = compaction.put_multipart("explicit/k").await.expect("open");
    for part in [part.clone(), Bytes::from_static(b"tail")] {
        upload.put_part(part, None).await.expect("part");
    }
    upload.complete().await.expect("complete");
    let mut upload = compaction.put_multipart("explicit/x").await.expect("open");
    upload.put_part(part, None).await.expect("part");
    upload.abort().await.expect("abort");

    assert_eq!(fake.total_requests(), 7);
    assert_eq!(
        by_kind(&metrics, StoreTask::Compaction, StoreOp::Put),
        [0, 0, 2, 3, 1, 1]
    );
    assert_eq!(metrics.snapshot().put.attempts, 7);
    assert_eq!(metrics.snapshot().put.calls, 0);
    let unattributed = metrics.task_snapshot(StoreTask::Unattributed);
    assert_eq!(
        unattributed,
        StoreMetrics::default().task_snapshot(StoreTask::Unattributed)
    );
}

/// The kind is the request's: a range the caller asked for is one ranged GET,
/// and a whole-object read split in six is one unranged GET and five ranged
/// ones under the one call.
#[tokio::test]
async fn a_ranged_read_is_a_get_attempt_of_kind_range() {
    let fake = FakeS3::start().await;
    let (store, metrics, bound) = tallied_store(&fake);
    let kinds = || by_kind(&metrics, StoreTask::Unattributed, StoreOp::Get);
    fake.seed("kinds/split", &patterned(5 * bound + 123));

    for range in [GetRange::Range(2, 9), GetRange::Suffix(4)] {
        store.get("kinds/split", range).await.expect("ranged read");
    }
    assert_eq!(kinds(), [0, 2, 0, 0, 0, 0]);

    store
        .get("kinds/split", GetRange::Full)
        .await
        .expect("whole read");
    assert_eq!(kinds(), [1, 7, 0, 0, 0, 0]);

    // The endpoint logs a range as a pair, so the suffix read shows as none.
    let ranged = |seen: &&Seen| seen.range.is_some();
    let seen = gets_of(&fake, "kinds/split");
    assert_eq!((seen.len(), seen.iter().filter(ranged).count()), (8, 6));
    assert_eq!(metrics.snapshot().get.attempts, 8);
}

/// A whole read split in six is six first attempts. The same read with three
/// faults (a refused first GET, a refused ranged one, a body cut in the middle)
/// is six first attempts and three retries. The adapter's own listing loop and
/// a retried part are told apart the same way.
#[tokio::test]
async fn a_retry_is_counted_apart_from_range_fan_out() {
    let fake = FakeS3::start().await;
    let (store, metrics, bound) = tallied_store(&fake);
    let store = InstrumentedStore::with_metrics(store, Arc::clone(&metrics));
    let retries = |op| metrics.snapshot().billed.op(op).retries;
    let object = patterned(5 * bound + 123);
    fake.seed("retries/split", &object);

    let read = async || {
        let outcome = store.get("retries/split", GetRange::Full).await;
        assert_eq!(&outcome.expect("whole read").data[..], &object[..]);
    };
    read().await;
    assert_eq!(get_attempts(&metrics), 6);
    assert_eq!(retries(StoreOp::Get), Count::Counted(0));

    let faults = [
        Fault::ServiceUnavailable,
        Fault::Pass,
        Fault::ServiceUnavailable,
        Fault::CutGetBody,
    ];
    fake.script(Op::Get, faults);
    read().await;
    let gets = gets_of(&fake, "retries/split");
    let fired = |fault| gets.iter().filter(|seen| seen.fault == Some(fault)).count();
    assert_eq!(fired(Fault::ServiceUnavailable), 2);
    assert_eq!(fired(Fault::CutGetBody), 1);
    assert_eq!(get_attempts(&metrics), 6 + 6 + 3);
    assert_eq!(retries(StoreOp::Get), Count::Counted(3));

    fake.script(Op::List, [Fault::ServiceUnavailable]);
    store.list("retries/", None).await.expect("list");
    assert_eq!(fake.count(Op::List), 2);
    assert_eq!(retries(StoreOp::List), Count::Counted(1));

    fake.script(Op::UploadPart, [Fault::ServiceUnavailable]);
    store
        .put("retries/put", three_part_payload(), PutOptions::default())
        .await
        .expect("multipart put");
    assert_eq!(fake.count(Op::UploadPart), 4);
    assert_eq!(metrics.snapshot().put.attempts, 6);
    assert_eq!(retries(StoreOp::Put), Count::Counted(1));

    // The request histogram has the same split.
    for op in StoreOp::ALL {
        let [first, retry, unknown] =
            Sent::ALL.map(|sent| metrics.attempt_latency(op, sent).count());
        assert_eq!(retries(op), Count::Counted(retry), "{op:?}");
        let kinds = metrics.snapshot().billed.op(op).attempts_by_kind;
        let attempts: Option<u64> = kinds.iter().map(|count| count.counted()).sum();
        assert_eq!(attempts, Some(first + retry), "{op:?}");
        assert_eq!(unknown, 0, "{op:?}");
    }
}

/// The adapter's connector records the kind, the retries and the wire bytes.
/// `cancelled` is the decorator's: without one it is not counted, not zero,
/// and with one it is a figure beside the connector's.
#[tokio::test]
async fn the_s3_adapter_records_every_billed_count_but_cancelled() {
    let fake = FakeS3::start().await;
    let metrics = Arc::new(StoreMetrics::default());
    let store = fake.store_with_metrics(Arc::clone(&metrics));
    let counted = Count::Counted(0);
    let bare = OpBilledSnapshot {
        attempts_by_kind: [counted; ATTEMPT_KIND_COUNT],
        retries: counted,
        cancelled: Count::NotCounted,
        wire_bytes_sent: counted,
        wire_bytes_received: counted,
    };
    for op in StoreOp::ALL {
        assert_eq!(metrics.snapshot().billed.op(op), bare, "{op:?}");
    }

    let _decorated = InstrumentedStore::with_metrics(store, Arc::clone(&metrics));
    let decorated = OpBilledSnapshot {
        cancelled: counted,
        ..bare
    };
    for op in StoreOp::ALL {
        assert_eq!(metrics.snapshot().billed.op(op), decorated, "{op:?}");
    }
}

/// Every request body offered and every response byte read, retries, error
/// bodies and listings included, while `bytes` keeps the payload of the call.
#[tokio::test]
async fn wire_bytes_count_every_body_sent_and_read() {
    let fake = FakeS3::start().await;
    let metrics = Arc::new(StoreMetrics::default());
    let store = InstrumentedStore::with_metrics(
        fake.store_with_metrics(Arc::clone(&metrics)),
        Arc::clone(&metrics),
    );
    let wire = |op| {
        let billed = metrics.snapshot().billed.op(op);
        let n = |count: Count| count.counted().expect("the connector counts bytes");
        (n(billed.wire_bytes_sent), n(billed.wire_bytes_received))
    };
    let refused = s3_error_body("AccessDenied", "Access Denied by the fake endpoint.");
    let refused = refused.len() as u64;
    let object = patterned(100_000);

    fake.script(Op::Put, [Fault::ServiceUnavailable]);
    store
        .put("wire/k", Bytes::from(object.clone()), PutOptions::default())
        .await
        .expect("one 503 is retried");
    // `object_store` drops the body of a 503 it retries without reading it,
    // and reads the one of a refusal it reports.
    assert_eq!(wire(StoreOp::Put), (200_000, 0));
    assert_eq!(metrics.snapshot().put.bytes, 100_000);
    fake.script(Op::Put, [Fault::AccessDenied]);
    store
        .put("wire/k2", Bytes::from_static(b"abc"), PutOptions::default())
        .await
        .expect_err("refused");
    assert_eq!(wire(StoreOp::Put), (200_003, refused));

    // The cut body's first half and its continuation are the object once.
    fake.script(Op::Get, [Fault::CutGetBody]);
    store
        .get("wire/k", GetRange::Full)
        .await
        .expect("whole read");
    assert_eq!(gets_of(&fake, "wire/k").len(), 2);
    assert_eq!(wire(StoreOp::Get), (0, 100_000));
    store
        .get("wire/k", GetRange::Range(10, 30))
        .await
        .expect("ranged read");
    assert_eq!(wire(StoreOp::Get), (0, 100_020));
    assert_eq!(metrics.snapshot().get.bytes, 100_020);

    // The adapter's own listing loop reads the error body of every attempt.
    let page = "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>";
    let unavailable = s3_error_body("ServiceUnavailable", "Reduce your request rate.");
    fake.script(Op::List, [Fault::ServiceUnavailable]);
    fake.script_list([page.to_string()]);
    store.list("wire/", None).await.expect("list");
    assert_eq!(fake.count(Op::List), 2);
    let received = (unavailable.len() + page.len()) as u64;
    assert_eq!(wire(StoreOp::List), (0, received));
    assert_eq!(metrics.snapshot().list.bytes, 0);
}

// ---------------------------------------------------------------------------
// Credential requests and a GET's tally (ADR-5171 decision 2, issue #5171)
// ---------------------------------------------------------------------------
//
// On `S3Store` the connector counts every request issued through it while an
// operation's scope is installed, whatever its host. A credential request
// sent through it inside a GET would therefore land in that GET's tally. The
// tests below pin, for each credential source `S3Config` can select, that a
// GET tallies its own requests only.

/// A fake IMDSv2 endpoint serving one role document, counting every request.
struct FakeImds {
    endpoint: String,
    requests: Arc<AtomicUsize>,
    document_requests: Arc<AtomicUsize>,
}

const IMDS_ROLE_PATH: &str = "/latest/meta-data/iam/security-credentials/";

impl FakeImds {
    /// Serve a role document whose `Expiration` is `expiration`.
    async fn start(expiration: String) -> Self {
        let requests = Arc::new(AtomicUsize::new(0));
        let document_requests = Arc::new(AtomicUsize::new(0));
        let document = format!(
            r#"{{"Code":"Success","AccessKeyId":"imds-key","SecretAccessKey":"imds-secret","Token":"imds-token","Expiration":"{expiration}"}}"#
        );
        let app = Router::new().fallback({
            let requests = Arc::clone(&requests);
            let document_requests = Arc::clone(&document_requests);
            move |method: Method, uri: Uri| {
                let requests = Arc::clone(&requests);
                let document_requests = Arc::clone(&document_requests);
                let document = document.clone();
                async move {
                    requests.fetch_add(1, Ordering::SeqCst);
                    let path = uri.path();
                    if method == Method::PUT && path == "/latest/api/token" {
                        (StatusCode::OK, "fake-imds-session-token".to_string())
                    } else if method == Method::GET && path == IMDS_ROLE_PATH {
                        (StatusCode::OK, "fake-role".to_string())
                    } else if method == Method::GET
                        && path.strip_prefix(IMDS_ROLE_PATH) == Some("fake-role")
                    {
                        document_requests.fetch_add(1, Ordering::SeqCst);
                        (StatusCode::OK, document)
                    } else {
                        (StatusCode::NOT_FOUND, String::new())
                    }
                }
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind the fake IMDS endpoint");
        let addr = listener.local_addr().expect("fake IMDS address");
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        FakeImds {
            endpoint: format!("http://{addr}"),
            requests,
            document_requests,
        }
    }

    fn requests(&self) -> usize {
        self.requests.load(Ordering::SeqCst)
    }

    fn document_requests(&self) -> usize {
        self.document_requests.load(Ordering::SeqCst)
    }
}

/// `unix_seconds` in the `YYYY-MM-DDTHH:MM:SSZ` form an IMDS `Expiration`
/// carries (days-to-civil conversion, for instants at or after the epoch).
fn imds_timestamp(unix_seconds: u64) -> String {
    let (days, second_of_day) = (unix_seconds / 86_400, unix_seconds % 86_400);
    let shifted = days + 719_468;
    let (era, day_of_era) = (shifted / 146_097, shifted % 146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted_month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * shifted_month + 2) / 5 + 1;
    let month = if shifted_month < 10 {
        shifted_month + 3
    } else {
        shifted_month - 9
    };
    let year = year_of_era + era * 400 + u64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        second_of_day / 3_600,
        second_of_day % 3_600 / 60,
        second_of_day % 60
    )
}

#[test]
fn imds_timestamp_formats_known_instants() {
    assert_eq!(imds_timestamp(0), "1970-01-01T00:00:00Z");
    assert_eq!(imds_timestamp(951_782_400), "2000-02-29T00:00:00Z");
    assert_eq!(imds_timestamp(2_015_619_200), "2033-11-14T22:13:20Z");
    assert_eq!(imds_timestamp(1_798_761_599), "2026-12-31T23:59:59Z");
}

/// One ranged read and one split whole-object read through `store`, each
/// under its own tally: the ranged read tallies 1 and the whole read its
/// three chunks, the figures the endpoint logged for the key.
async fn assert_reads_tally_their_own_requests(fake: &FakeS3, store: &S3Store, key: &str) {
    let bound = small_chunk_http().effective_max_whole_read_bytes();
    let object = patterned(2 * bound + 77);
    fake.seed(key, &object);

    let ranged = RequestTally::new();
    let outcome = ranged
        .scope(store.get(key, GetRange::Range(5, 25)))
        .await
        .expect("a ranged read must succeed");
    assert_eq!(&outcome.data[..], &object[5..25], "{key}");
    assert_eq!(ranged.requests(), 1, "{key}: ranged read");
    assert_eq!(gets_of(fake, key).len(), 1, "{key}: ranged read");

    let whole = RequestTally::new();
    let outcome = whole
        .scope(store.get(key, GetRange::Full))
        .await
        .expect("a whole-object read must succeed");
    assert_eq!(&outcome.data[..], &object[..], "{key}");
    assert_eq!(whole.requests(), 3, "{key}: whole read");
    assert_eq!(gets_of(fake, key).len(), 4, "{key}: both reads");
}

/// Static keys, static keys with a session token, and a credentials file
/// issue no HTTP request for credentials at all: the endpoint sees the GETs
/// and nothing else, and each read tallies its own requests.
#[tokio::test]
async fn a_get_under_static_or_file_credentials_tallies_only_its_own_requests() {
    let fake = FakeS3::start().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let credentials_file = dir.path().join("credentials.json");
    std::fs::write(
        &credentials_file,
        r#"{"access_key_id":"file-key","secret_access_key":"file-secret","session_token":"file-token"}"#,
    )
    .expect("write the credentials file");

    let sources = [
        ("tally/static-keys", fake.config()),
        (
            "tally/session-token",
            S3Config {
                session_token: Some("fake-session-token".to_string()),
                ..fake.config()
            },
        ),
        (
            "tally/credentials-file",
            S3Config {
                credentials_file: Some(credentials_file),
                ..fake.config()
            },
        ),
    ];
    let mut requests_expected = 0;
    for (key, config) in sources {
        let metrics = Arc::new(StoreMetrics::default());
        let store =
            S3Store::with_http_config_and_metrics(config, small_chunk_http(), Arc::clone(&metrics))
                .expect("the store must build");
        assert_reads_tally_their_own_requests(&fake, &store, key).await;
        assert_eq!(get_attempts(&metrics), 4, "{key}");
        assert_eq!(store.credential_rotation_failures(), 0, "{key}");
        requests_expected += 4;
        assert_eq!(
            fake.total_requests(),
            requests_expected,
            "{key}: the endpoint saw the GETs and no other request"
        );
    }
}

/// `REFRESH_MARGIN_NANOS` in `src/s3/instance_role.rs`, in whole seconds, read
/// from the source so the test follows the constant. The constant is private;
/// a definition this cannot evaluate (anything but a product of integer
/// literals) fails the test rather than falling back to a figure.
fn instance_role_refresh_margin_secs() -> u64 {
    const SOURCE: &str = include_str!("../src/s3/instance_role.rs");
    const PREFIX: &str = "const REFRESH_MARGIN_NANOS: i64 = ";
    let mut definitions = SOURCE
        .lines()
        .filter_map(|line| line.trim().strip_prefix(PREFIX));
    let expression = definitions
        .next()
        .expect("instance_role.rs defines REFRESH_MARGIN_NANOS");
    assert!(
        definitions.next().is_none(),
        "REFRESH_MARGIN_NANOS is defined once"
    );
    let nanos = expression
        .strip_suffix(';')
        .expect("the definition fits on one line")
        .split('*')
        .map(|factor| {
            factor
                .trim()
                .replace('_', "")
                .parse::<u64>()
                .expect("REFRESH_MARGIN_NANOS is a product of integer literals")
        })
        .try_fold(1u64, u64::checked_mul)
        .expect("REFRESH_MARGIN_NANOS fits in a u64");
    assert_eq!(
        nanos % 1_000_000_000,
        0,
        "REFRESH_MARGIN_NANOS is whole seconds"
    );
    nanos / 1_000_000_000
}

#[test]
fn the_refresh_margin_reads_from_the_source() {
    // Pins the parse against the constant's value when this test was written;
    // update it with the constant.
    assert_eq!(instance_role_refresh_margin_secs(), 300);
}

/// The instance-role source refreshes its credential from IMDS on the request
/// path, inside the GET's operation scope, once the wall clock reaches the
/// credential's `Expiration` less the refresh margin. The document served here
/// expires exactly one margin after the test's whole-second reading of the
/// clock, the furthest ahead at which every `get_credential` still refreshes,
/// so each read below refreshes at least once. Those IMDS requests go through
/// the provider's own HTTP client, not the store's counting connector: IMDS
/// sees them, and the GET's tally and the `get` attempts counter do not.
///
/// The tallies are exact. The IMDS request count is a lower bound: each
/// document request follows its own token and role requests, so IMDS sees at
/// least three requests per document request, but a refresh whose request
/// times out on a starved runner adds one or two requests and no document
/// request, and the read still succeeds from the cached credential.
///
/// Remaining wall-clock dependence: the served credential expires one margin
/// (300 s at the time of writing) after the test reads the clock, less the
/// sub-second part of that reading. A refresh after that instant fails as
/// already expired and the read fails, so the test needs its last read to
/// start within that window. It also assumes the wall clock does not step
/// backwards between the test's reading and a read's `get_credential`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_get_that_refreshes_instance_role_credentials_tallies_only_its_own_requests() {
    let fake = FakeS3::start().await;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("a clock after the epoch")
        .as_secs();
    let imds = FakeImds::start(imds_timestamp(now + instance_role_refresh_margin_secs())).await;

    let config = S3Config {
        access_key_id: String::new(),
        secret_access_key: String::new(),
        auth: S3AuthMode::InstanceRole,
        instance_metadata_endpoint: Some(imds.endpoint.clone()),
        ..fake.config()
    };
    let metrics = Arc::new(StoreMetrics::default());
    // The construction fetch blocks on its own thread; keep it off the
    // runtime's workers so the fake IMDS can answer it.
    let store = tokio::task::spawn_blocking({
        let metrics = Arc::clone(&metrics);
        move || S3Store::with_http_config_and_metrics(config, small_chunk_http(), metrics)
    })
    .await
    .expect("the construction task finishes")
    .expect("the instance-role store must build");
    assert_eq!(imds.requests(), 3, "the eager fetch: token, role, document");
    assert_eq!(imds.document_requests(), 1);

    let key = "tally/instance-role";
    let bound = small_chunk_http().effective_max_whole_read_bytes();
    let object = patterned(2 * bound + 77);
    fake.seed(key, &object);

    let ranged = RequestTally::new();
    let outcome = ranged
        .scope(store.get(key, GetRange::Range(5, 25)))
        .await
        .expect("a ranged read must succeed");
    assert_eq!(&outcome.data[..], &object[5..25]);
    let refreshes_in_ranged_read = imds.document_requests() - 1;
    assert!(
        refreshes_in_ranged_read >= 1,
        "the ranged read refreshed the credential from IMDS while it ran"
    );
    assert!(
        imds.requests() >= 3 + 3 * refreshes_in_ranged_read,
        "each refresh that reached the document sent a token, a role and a \
         document request: {} IMDS requests for {refreshes_in_ranged_read}",
        imds.requests()
    );
    assert_eq!(
        ranged.requests(),
        1,
        "the tally holds the GET and no IMDS request"
    );
    assert_eq!(gets_of(&fake, key).len(), 1);
    assert_eq!(get_attempts(&metrics), 1);

    let documents_before_whole = imds.document_requests();
    let whole = RequestTally::new();
    let outcome = whole
        .scope(store.get(key, GetRange::Full))
        .await
        .expect("a whole-object read must succeed");
    assert_eq!(&outcome.data[..], &object[..]);
    let refreshes = imds.document_requests() - 1;
    assert!(
        imds.document_requests() > documents_before_whole,
        "the whole read refreshed the credential from IMDS while it ran"
    );
    assert!(
        imds.requests() >= 3 + 3 * refreshes,
        "each refresh that reached the document sent a token, a role and a \
         document request: {} IMDS requests for {refreshes}",
        imds.requests()
    );
    assert_eq!(whole.requests(), 3, "three chunks and no IMDS request");
    assert_eq!(gets_of(&fake, key).len(), 4);
    assert_eq!(get_attempts(&metrics), 4);

    assert_eq!(store.credential_refresh_failures(), 0);
    assert_eq!(
        fake.total_requests(),
        4,
        "no IMDS request reached the store endpoint"
    );
    for op in StoreOp::ALL {
        let expected = if op == StoreOp::Get { 4 } else { 0 };
        assert_eq!(metrics.snapshot().op(op).attempts, expected, "{op:?}");
    }
}
