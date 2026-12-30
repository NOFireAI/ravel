//! The HTTP connector the S3 adapter installs below `object_store`'s retry
//! loop, and what it observes there: billed requests and their body bytes
//! (issue #928, ADR-0927 decision 8; ADR-5559 decision 2), the stored checksum a GET response carries
//! (ADR-1696 decisions 2 to 4), and the store's own clock from each response's
//! `Date` header (ADR-1685 decision 1). [`crate::gcs`] installs the same
//! connector.
//!
//! `object_store` runs its own retry loop *inside* each logical S3 operation
//! (`RetryConfig`, default `max_retries = 10`), so one `get()` that retried
//! nine times is a single completed call at the [`ObjectStoreBackend`] boundary
//! while the provider bills ten HTTP requests. The
//! [`InstrumentedStore`](crate::InstrumentedStore) decorator sits above that
//! boundary and counts completions (`calls`), so it cannot see the retries: the
//! divergence is one-directional and, under throttling, unbounded.
//!
//! The retries *are* observable, without forking the dependency, from the one
//! layer they all pass through: `object_store`'s retry loop dispatches every
//! attempt through its [`HttpClient`], whose backing [`HttpService`] is
//! swappable via `AmazonS3Builder::with_http_connector`. Each `HttpService`
//! `call()` is exactly one HTTP request on the wire --- one billed request ---
//! so wrapping the connector counts attempts including every retry, with zero
//! change to retry behaviour: [`S3HttpService`] records, then delegates the
//! request unchanged.
//!
//! [`ObjectStoreBackend`]: crate::ObjectStoreBackend
//!
//! # Attributing an attempt to its operation
//!
//! An `HttpService::call` sees an [`HttpRequest`] (method, URI), not the
//! [`StoreOp`] that issued it. Classifying by HTTP verb is lossy (an S3 `LIST`
//! is a `GET`, an `UploadPart` is a `PUT`) and would re-implement request
//! shapes `object_store` owns. Instead the S3 adapter names the operation at
//! its own call site with [`scope`], a `tokio` task-local set around each
//! logical op; the connector reads it. `object_store`'s retry loop and the
//! default [`ReqwestConnector`] both run the request inline on the task that
//! awaited the op (no [`SpawnedReqwestConnector`]), so the task-local is in
//! scope for every attempt, including a whole-object read's concurrent ranged
//! GETs. A request to the store issued with no scope in effect is counted under
//! [`StoreTask::Unattributed`], whatever the task in scope, and under the
//! operation its method names (`op_of`). The kind of an attempt is read off the
//! request itself (`kind_of`), since one call sends requests of several kinds.
//!
//! [`SpawnedReqwestConnector`]: object_store::client::SpawnedReqwestConnector
//!
//! # Telling a retry from a first attempt
//!
//! A retry and one more request of a fan-out look the same from here, so the
//! adapter says which sends are one request: it wraps each request it makes in
//! [`one_request`], a second task-local, and every send after the first inside
//! one is a retry. The adapters' own listing clients wrap their retry loops the
//! same way. A send outside any [`one_request`] cannot be told either way and
//! is recorded as such.
//!
//! # Tallying one call's requests
//!
//! Each request recorded as an attempt is also added to the
//! [`RequestTally`](crate::RequestTally) in scope, if the caller of the store
//! operation installed one (ADR-5171 decision 1): same place, same condition,
//! so a call's tally equals the `attempts` that call added, summed over every
//! operation. That sum can span more than the call's own operation: a
//! `CreateIfAbsent` put that settles a 409 with a HEAD runs the HEAD under a
//! nested `Head` scope, so it tallies 2 while `Put` and `Head` attempts each
//! grow by 1. It reaches the caller for the reason the operation
//! scope reaches the connector: every attempt runs inline on the task that
//! awaited the op.
//!
//! # Timing a request
//!
//! Each request recorded as an attempt is timed by itself, from just before the
//! inner client's `execute` to its return, and observed once in
//! [`StoreMetrics::attempt_latency`] under the operation and the [`Sent`] it was
//! recorded with. `execute` returns when the response head arrives, so a PUT is
//! timed until the store's answer and a GET until its response headers, without
//! its body. A guard (`OpenRequest`) holds the start: it observes the
//! request when `execute` returns, whatever the outcome, or when the future is
//! dropped first, as it is when a caller gives up on a store call.
//!
//! A `put` request that was open [`SLOW_PUT_NANOS`] or more also writes one
//! DEBUG event, `store request slow`, with the path of its URI, never its query
//! or a header, either of which can carry a credential.
//!
//! # Observing a GET's stored checksum
//!
//! `object_store` 0.14 exposes no response headers: `GetResult` carries
//! `payload`, `meta`, `range`, and `attributes`, none of which can hold
//! `x-amz-checksum-crc64nvme`. This connector is the only layer that sees the
//! header and the body's identity together, which is why ADR-1696 puts the
//! read-side check here. [`observe_get`] installs a per-request slot the
//! connector writes the response's checksum header and whole-object status
//! into; the adapter's `get_one` reads the slot back and, for a full-object
//! read, recomputes the digest over the bytes it assembled. The slot is scoped
//! to one `get_one` future, so the concurrently-polled ranged GETs of a split
//! whole-object read each observe their own response rather than sharing one
//! cell.
//!
//! # Observing the store's clock
//!
//! A writer stamps its ingest-hour bucket from its own clock and has no second
//! time source to check it against (ADR-1685 context). Every S3 response
//! carries a `Date` header, and this connector is the layer that sees it:
//! `object_store` 0.14's `GetResult`/`PutResult` expose no response headers.
//! [`S3HttpService`] parses the header of every response it receives and stores
//! it in an [`ObservedStoreTime`] shared with the [`S3Store`] above it, which
//! reports it through `ObjectStoreBackend::observed_store_time_ns`.
//!
//! [`S3Store`]: crate::s3::S3Store

use std::fmt;
use std::future::Future;
use std::net::{SocketAddr, ToSocketAddrs};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::task::{Context, Poll};

use async_trait::async_trait;
use bytes::Bytes;
use hyper::Uri;
use hyper::body::{Body, Frame, SizeHint};
use object_store::ClientOptions;
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse,
    HttpResponseBody, HttpService, ReqwestConnector,
};
use parking_lot::Mutex;
use rand::seq::SliceRandom;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::header::HeaderMap;
use tokio::task::JoinSet;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

use crate::billed::{AttemptKind, Sent};
use crate::instrument::{InstantClock, MonotonicClock, StoreMetrics, StoreOp};
use crate::s3::checksum::{self, ObservedChecksum};
use crate::s3::http_date::parse_imf_fixdate_ns;
use crate::store_task::{StoreTask, current_task};

tokio::task_local! {
    /// The [`StoreOp`] the S3 adapter is currently executing, read by
    /// [`S3HttpService`] to attribute each billed HTTP request. Unset outside a
    /// [`scope`].
    static CURRENT_OP: StoreOp;

    /// Whether the request the adapter is currently making has been sent once
    /// already. Unset outside a [`one_request`].
    static REQUEST_SENT: AtomicBool;

    /// Where [`S3HttpService`] leaves what it saw on the current GET's
    /// response. Unset outside an [`observe_get`], which is every request that
    /// is not a single object read.
    static GET_OBSERVATION: Arc<Mutex<Option<GetObservation>>>;
}

/// What one GET response said about the object's stored checksum.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct GetObservation {
    /// The `x-amz-checksum-*` header the response carried, if any.
    pub(crate) checksum: ObservedChecksum,
    /// Whether this response's body is the *entire* object: a 200, or a 206
    /// whose `Content-Range` spans byte 0 to the last byte. Only then can a
    /// whole-object checksum be recomputed from it (ADR-1696 decision 4).
    pub(crate) whole_object: bool,
}

/// Run `fut` with `op` installed as the current operation, so every HTTP
/// request `object_store` issues while polling it is counted under `op`.
pub(crate) async fn scope<F: Future>(op: StoreOp, fut: F) -> F::Output {
    CURRENT_OP.scope(op, fut).await
}

/// Run `fut`, which stands for one request and sends more only to re-send it,
/// so the connector counts every send inside after the first as a retry.
///
/// For an `object_store` read `fut` has to include reading the body:
/// `object_store` re-requests the rest of a body that was cut from there. A
/// call that fans out wraps each of its requests, not the call.
pub(crate) async fn one_request<F: Future>(fut: F) -> F::Output {
    REQUEST_SENT.scope(AtomicBool::new(false), fut).await
}

/// Note one send in the [`one_request`] in scope.
fn note_send() -> Sent {
    match REQUEST_SENT.try_with(|sent| sent.swap(true, Ordering::Relaxed)) {
        Ok(false) => Sent::First,
        Ok(true) => Sent::Retry,
        Err(_) => Sent::Unknown,
    }
}

/// Run `fut` with a fresh observation slot installed, returning its output
/// alongside whatever the connector saw on the last HTTP response inside it.
///
/// "Last" is deliberate: `object_store`'s retry loop can issue several attempts
/// inside one `fut`, and the bytes the caller ends up reading come from the
/// attempt that succeeded, which is the last one to write the slot.
pub(crate) async fn observe_get<F: Future>(fut: F) -> (F::Output, Option<GetObservation>) {
    let slot: Arc<Mutex<Option<GetObservation>>> = Arc::new(Mutex::new(None));
    let output = GET_OBSERVATION.scope(Arc::clone(&slot), fut).await;
    let observed = slot.lock().take();
    (output, observed)
}

/// The store's own clock as the last response from it reported, in unix
/// nanoseconds (ADR-1685 decision 1).
///
/// Shared between the connector, which writes it below `object_store`'s retry
/// loop, and the [`S3Store`](crate::s3::S3Store) that reports it: one instance
/// per store, so two stores built against different endpoints observe
/// different clocks and a test's fake endpoint cannot be overwritten by an
/// unrelated store in the same process.
///
/// **The latest response wins, never a running maximum.** A maximum would
/// latch one bad header from a proxy for the life of the process; the latest
/// reading is wrong only until the next response arrives.
#[derive(Debug)]
pub(crate) struct ObservedStoreTime {
    /// The most recent parseable `Date`, or [`Self::UNSET`] before the first
    /// one. `Relaxed` throughout: this is a single standalone value that
    /// orders no other memory, and a reader that sees the previous
    /// observation for a moment reads a slightly staler lower bound, which is
    /// what a lower bound already tolerates.
    ns: AtomicI64,
}

impl ObservedStoreTime {
    /// No response has carried a parseable `Date` yet. A sentinel rather than
    /// `0`, which is a representable (if implausible) instant, so "unset" and
    /// "the epoch" stay distinguishable.
    const UNSET: i64 = i64::MIN;

    /// The latest observation, or `None` before the first response.
    pub(crate) fn latest(&self) -> Option<i64> {
        match self.ns.load(Ordering::Relaxed) {
            Self::UNSET => None,
            ns => Some(ns),
        }
    }

    /// Record what this response's `Date` said. Unconditional: the newest
    /// reading replaces whatever was there, older or newer.
    fn observe(&self, ns: i64) {
        self.ns.store(ns, Ordering::Relaxed);
    }
}

impl Default for ObservedStoreTime {
    fn default() -> Self {
        ObservedStoreTime {
            ns: AtomicI64::new(Self::UNSET),
        }
    }
}

/// An [`HttpConnector`] that wraps the default [`ReqwestConnector`], counts
/// and times every HTTP request the client it builds issues into a shared
/// [`StoreMetrics`], records each GET
/// response's stored checksum into the [`observe_get`] slot in scope, and
/// records every response's `Date` into the shared [`ObservedStoreTime`].
pub(crate) struct S3HttpConnector {
    metrics: Arc<StoreMetrics>,
    store_time: Arc<ObservedStoreTime>,
    clock: Arc<dyn MonotonicClock>,
    inner: ReqwestConnector,
    store_authority: Option<String>,
}

// Manual, not derived: `Arc<dyn MonotonicClock>` has no `Debug` impl.
impl fmt::Debug for S3HttpConnector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3HttpConnector")
            .field("inner", &self.inner)
            .field("store_authority", &self.store_authority)
            .finish_non_exhaustive()
    }
}

impl S3HttpConnector {
    pub(crate) fn new(metrics: Arc<StoreMetrics>, store_time: Arc<ObservedStoreTime>) -> Self {
        metrics.recorded_by_connector();
        S3HttpConnector {
            metrics,
            store_time,
            clock: Arc::new(InstantClock::new()),
            inner: ReqwestConnector::default(),
            store_authority: None,
        }
    }

    /// An [`HttpClient`] that sends through `client` rather than through one
    /// built from `ClientOptions`, with the same per-attempt recording as the
    /// one [`HttpConnector::connect`] builds.
    pub(crate) fn wrap(&self, client: reqwest::Client) -> HttpClient {
        self.service(HttpClient::new(client))
    }

    fn service(&self, inner: HttpClient) -> HttpClient {
        HttpClient::new(S3HttpService {
            metrics: Arc::clone(&self.metrics),
            store_time: Arc::clone(&self.store_time),
            clock: Arc::clone(&self.clock),
            inner,
            store_authority: self.store_authority.clone(),
        })
    }

    /// Observe only requests to `authority` (`host` or `host:port`, matched
    /// without regard to case); any other request is passed through with no
    /// attempt counted and no `Date` read. The GCS client sends
    /// its credential requests (the metadata server, Google's token endpoint)
    /// through this same connector, and those are neither store attempts nor
    /// readings of the store's clock.
    pub(crate) fn only_for_authority(mut self, authority: impl Into<String>) -> Self {
        self.store_authority = Some(authority.into());
        self
    }
}

/// Resolves a host to all of its addresses in random order, as the client
/// `object_store` builds does by default (`randomize_addresses`), so requests
/// spread over the addresses an S3 endpoint publishes instead of all trying
/// the first.
#[derive(Debug)]
pub(crate) struct ShuffleResolver;

impl Resolve for ShuffleResolver {
    fn resolve(&self, name: Name) -> Resolving {
        Box::pin(async move {
            // A `JoinSet` drops the lookup if this future is dropped before it
            // starts.
            let mut tasks = JoinSet::new();
            tasks.spawn_blocking(move || -> Result<Addrs, BoxError> {
                let mut addrs: Vec<SocketAddr> = (name.as_str(), 0).to_socket_addrs()?.collect();
                addrs.shuffle(&mut rand::rng());
                Ok(Box::new(addrs.into_iter()))
            });
            match tasks.join_next().await {
                Some(joined) => joined.map_err(|e| Box::new(e) as BoxError)?,
                None => Err("the address lookup task was not spawned".into()),
            }
        })
    }
}

impl HttpConnector for S3HttpConnector {
    /// Builds the reqwest client with no default headers. `object_store` puts
    /// `ClientOptions`' default headers on a request itself, before SigV4 signs
    /// it, on every path except LIST; a reqwest client built from the same
    /// options would add them again after signing, which leaves
    /// `x-amz-checksum-mode` unsigned on every LIST, and an S3 endpoint refuses
    /// a request carrying an unsigned `x-amz-*` header. Dropping them here
    /// leaves only the signed copies.
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        let unsigned_defaults_removed = options.clone().with_default_headers(HeaderMap::new());
        let inner = self.inner.connect(&unsigned_defaults_removed)?;
        Ok(self.service(inner))
    }
}

/// The [`HttpService`] [`S3HttpConnector`] builds: record one attempt and add
/// it to the caller's [`RequestTally`](crate::RequestTally), delegate the
/// request unchanged and observe how long it was open, then record what the
/// response said about the object's stored checksum and about the store's
/// clock. Delegation is byte-for-byte the default reqwest path, so no
/// observation adds behaviour to the request itself.
struct S3HttpService {
    metrics: Arc<StoreMetrics>,
    store_time: Arc<ObservedStoreTime>,
    clock: Arc<dyn MonotonicClock>,
    inner: HttpClient,
    store_authority: Option<String>,
}

impl fmt::Debug for S3HttpService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3HttpService")
            .field("inner", &self.inner)
            .field("store_authority", &self.store_authority)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl HttpService for S3HttpService {
    async fn call(&self, req: HttpRequest) -> Result<HttpResponse, HttpError> {
        if let Some(authority) = &self.store_authority
            && !req
                .uri()
                .authority()
                .is_some_and(|a| a.as_str().eq_ignore_ascii_case(authority))
        {
            return self.inner.execute(req).await;
        }
        // Count before dispatch: the request is about to go on the wire and be
        // billed whether or not the response ever arrives.
        let (task, op) = match CURRENT_OP.try_with(|op| *op) {
            Ok(op) => (current_task(), op),
            // Whatever the task in scope: `unattributed` at zero has to mean
            // that no request escaped a scope.
            Err(_) => (StoreTask::Unattributed, op_of(&req)),
        };
        let body_bytes = req.body().content_length() as u64;
        let sent = note_send();
        self.metrics
            .record_request(task, op, kind_of(&req), sent, body_bytes);
        crate::request_tally::tally_request();
        let open = OpenRequest::start(&self.metrics, &*self.clock, op, sent, &req);
        let result = self.inner.execute(req).await;
        open.finish(&result);
        let response = result.map(|response| {
            response.map(|inner| {
                HttpResponseBody::new(CountedBody {
                    inner,
                    metrics: Arc::clone(&self.metrics),
                    task,
                    op,
                })
            })
        });
        if let Ok(response) = &response {
            if let Ok(slot) = GET_OBSERVATION.try_with(Arc::clone)
                && let Some(observation) = observation_of(response)
            {
                *slot.lock() = Some(observation);
            }
            // Every response, whatever its status: a 503 comes from the store
            // and its `Date` is as good a reading of the store's clock as a
            // 200's. A missing or unparseable header changes nothing.
            if let Some(ns) = response_date_ns(response.headers()) {
                self.store_time.observe(ns);
            }
        }
        response
    }
}

/// How long a `put` request may be open before its end is logged: 1 s.
const SLOW_PUT_NANOS: u64 = 1_000_000_000;

/// Whether the end of a request of `op` that was open `open_nanos` is logged.
fn is_logged_as_slow(op: StoreOp, open_nanos: u64) -> bool {
    op == StoreOp::Put && open_nanos >= SLOW_PUT_NANOS
}

/// One request handed to the HTTP client. Dropped before it is finished, it is
/// observed as dropped: exactly one of the two happens to every open request.
struct OpenRequest<'a> {
    metrics: &'a StoreMetrics,
    clock: &'a dyn MonotonicClock,
    op: StoreOp,
    sent: Sent,
    /// Kept for a `put` only, the one operation whose slow requests are logged.
    /// `object_store` keeps the request it sends a clone of, so this clone adds
    /// a reference to bytes already shared and allocates nothing.
    uri: Option<Uri>,
    start_nanos: u64,
    finished: bool,
}

/// How an [`OpenRequest`] ended.
enum Outcome<'a> {
    Answered(&'a HttpResponse),
    Failed(HttpErrorKind),
    Dropped,
}

impl<'a> OpenRequest<'a> {
    /// The clock is read last, so that nothing but the request is timed.
    fn start(
        metrics: &'a StoreMetrics,
        clock: &'a dyn MonotonicClock,
        op: StoreOp,
        sent: Sent,
        req: &HttpRequest,
    ) -> Self {
        OpenRequest {
            metrics,
            clock,
            op,
            sent,
            uri: (op == StoreOp::Put).then(|| req.uri().clone()),
            finished: false,
            start_nanos: clock.now_nanos(),
        }
    }

    fn finish(mut self, result: &Result<HttpResponse, HttpError>) {
        self.finished = true;
        self.observe(match result {
            Ok(response) => Outcome::Answered(response),
            Err(error) => Outcome::Failed(error.kind()),
        });
    }

    fn observe(&self, outcome: Outcome<'_>) {
        let open_nanos = self.clock.now_nanos().saturating_sub(self.start_nanos);
        self.metrics
            .record_attempt_latency(self.op, self.sent, open_nanos);
        if is_logged_as_slow(self.op, open_nanos) {
            tracing::debug!(
                key = self.uri.as_ref().map(Uri::path),
                sent = self.sent.name(),
                outcome = %outcome,
                open_ms = open_nanos / 1_000_000,
                remote_addr = outcome.remote_addr().map(tracing::field::display),
                "store request slow"
            );
        }
    }
}

impl Drop for OpenRequest<'_> {
    fn drop(&mut self) {
        if !self.finished {
            self.observe(Outcome::Dropped);
        }
    }
}

impl Outcome<'_> {
    /// The peer that answered, where the transport put it on the response.
    /// `reqwest` reads it from an extension whose type it does not export, so
    /// the extensions go through a `reqwest::Response` to be read.
    fn remote_addr(&self) -> Option<SocketAddr> {
        let Outcome::Answered(response) = self else {
            return None;
        };
        let mut carrier = hyper::Response::new("");
        *carrier.extensions_mut() = response.extensions().clone();
        reqwest::Response::from(carrier).remote_addr()
    }
}

impl fmt::Display for Outcome<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Outcome::Answered(response) => write!(f, "{}", response.status().as_u16()),
            Outcome::Failed(kind) => write!(f, "{kind:?}"),
            Outcome::Dropped => f.write_str("dropped"),
        }
    }
}

/// A response body that records its bytes as they are read, under the task and
/// operation of its request: whoever reads it may be outside their scopes.
struct CountedBody {
    inner: HttpResponseBody,
    metrics: Arc<StoreMetrics>,
    task: StoreTask,
    op: StoreOp,
}

impl Body for CountedBody {
    type Data = Bytes;
    type Error = HttpError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, HttpError>>> {
        let polled = Pin::new(&mut self.inner).poll_frame(cx);
        if let Poll::Ready(Some(Ok(frame))) = &polled
            && let Some(data) = frame.data_ref()
        {
            self.metrics
                .record_wire_received(self.task, self.op, data.len() as u64);
        }
        polled
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

/// The value of `name` in the request's query, still percent-encoded; empty
/// for a parameter without a value.
fn query_param<'a>(req: &'a HttpRequest, name: &str) -> Option<&'a str> {
    req.uri().query()?.split('&').find_map(|pair| {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        (key == name).then_some(value)
    })
}

/// What `req` asks for, read off the request and not off the call it belongs
/// to: one whole-object `get` sends requests of two kinds. Multipart requests
/// are told by their query, the S3 form (`uploads`, `uploadId`), which GCS's
/// XML API shares, or Azure's (`comp=block`, `comp=blocklist`).
fn kind_of(req: &HttpRequest) -> AttemptKind {
    let has = |name| query_param(req, name).is_some();
    match req.method().as_str() {
        "GET" if req.headers().contains_key("range") => AttemptKind::Range,
        "POST" if has("uploads") => AttemptKind::MultipartCreate,
        "POST" if has("uploadId") => AttemptKind::MultipartComplete,
        "PUT" if has("uploadId") => AttemptKind::MultipartPart,
        "DELETE" if has("uploadId") => AttemptKind::MultipartAbort,
        "PUT" => match query_param(req, "comp") {
            Some("block") => AttemptKind::MultipartPart,
            Some("blocklist") => AttemptKind::MultipartComplete,
            _ => AttemptKind::Whole,
        },
        _ => AttemptKind::Whole,
    }
}

/// The operation a request with no [`scope`] counts under, by its method: the
/// tier a provider bills it in. A listing sent without a scope reads as `get`.
fn op_of(req: &HttpRequest) -> StoreOp {
    match (req.method().as_str(), kind_of(req)) {
        (_, AttemptKind::MultipartAbort) | ("PUT" | "POST", _) => StoreOp::Put,
        ("HEAD", _) => StoreOp::Head,
        ("DELETE", _) => StoreOp::Delete,
        _ => StoreOp::Get,
    }
}

/// Unix nanoseconds from a response's `Date` header, or `None` when there is
/// no such header or it is not an IMF-fixdate this can read.
fn response_date_ns(headers: &HeaderMap) -> Option<i64> {
    parse_imf_fixdate_ns(headers.get("date")?.to_str().ok()?)
}

/// What a response says about the object's stored checksum, or `None` for a
/// response that carries no body worth checking (an error status, or a
/// redirect). A non-2xx response is left alone so a scripted 503 does not
/// overwrite the observation of the retry that succeeded.
fn observation_of(response: &HttpResponse) -> Option<GetObservation> {
    if !response.status().is_success() {
        return None;
    }
    let headers = response.headers();
    let whole_object = match headers.get("content-range") {
        // No `Content-Range`: a 200, whose body is the whole object.
        None => true,
        Some(value) => value
            .to_str()
            .ok()
            .and_then(content_range_covers_object)
            .unwrap_or(false),
    };
    let pairs: Vec<(&str, &str)> = headers
        .iter()
        .filter_map(|(name, value)| Some((name.as_str(), value.to_str().ok()?)))
        .collect();
    Some(GetObservation {
        checksum: checksum::observe(pairs),
        whole_object,
    })
}

/// Whether `bytes {first}-{last}/{total}` spans the whole object. An
/// unparseable or `*`-sized `Content-Range` answers `false`: unknown coverage
/// is not whole-object coverage.
fn content_range_covers_object(value: &str) -> Option<bool> {
    let spec = value.trim().strip_prefix("bytes ")?;
    let (range, total) = spec.split_once('/')?;
    let (first, last) = range.split_once('-')?;
    let first: u64 = first.trim().parse().ok()?;
    let last: u64 = last.trim().parse().ok()?;
    let total: u64 = total.trim().parse().ok()?;
    Some(first == 0 && last.checked_add(1) == Some(total))
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn a_content_range_spanning_the_object_is_whole_object() {
        assert_eq!(content_range_covers_object("bytes 0-99/100"), Some(true));
    }

    #[test]
    fn a_partial_content_range_is_not_whole_object() {
        assert_eq!(content_range_covers_object("bytes 0-49/100"), Some(false));
        assert_eq!(content_range_covers_object("bytes 50-99/100"), Some(false));
    }

    /// An unknown total (`*`) cannot be shown to cover the object, so it does
    /// not: the whole point of the flag is that a verified read really did
    /// receive every byte the checksum was computed over.
    #[test]
    fn an_unknown_total_is_not_whole_object() {
        assert_eq!(content_range_covers_object("bytes 0-99/*"), None);
        assert_eq!(content_range_covers_object("not a range"), None);
    }

    /// The `Date` of one response, as the connector reads it off the header
    /// map. `headers` are `(name, value)` pairs.
    fn date_of(headers: &[(&str, &str)]) -> Option<i64> {
        let mut map = HeaderMap::new();
        for (name, value) in headers {
            let name = reqwest::header::HeaderName::from_bytes(name.as_bytes())
                .expect("test header names are valid");
            let value = reqwest::header::HeaderValue::from_str(value)
                .expect("test header values are valid");
            map.insert(name, value);
        }
        response_date_ns(&map)
    }

    #[test]
    fn a_responses_date_header_is_read_as_unix_nanoseconds() {
        assert_eq!(
            date_of(&[("date", "Sun, 06 Nov 1994 08:49:37 GMT")]),
            Some(784_111_777_000_000_000)
        );
    }

    /// Header names are case-insensitive on the wire; S3 sends `Date`.
    #[test]
    fn the_date_header_is_matched_case_insensitively() {
        assert_eq!(
            date_of(&[("Date", "Sun, 06 Nov 1994 08:49:37 GMT")]),
            Some(784_111_777_000_000_000)
        );
    }

    #[test]
    fn a_missing_or_unparseable_date_yields_no_observation() {
        assert_eq!(date_of(&[("etag", "\"abc\"")]), None);
        assert_eq!(date_of(&[("date", "not-a-valid-date")]), None);
    }

    #[test]
    fn an_unset_observation_reads_none() {
        assert_eq!(ObservedStoreTime::default().latest(), None);
    }

    /// The latest response wins. An older `Date` after a newer one replaces
    /// it, because a maximum would latch one bad header from a proxy for the
    /// life of the process (ADR-1685 decision 1).
    #[test]
    fn a_later_observation_replaces_an_earlier_one_in_both_directions() {
        let observed = ObservedStoreTime::default();
        observed.observe(2_000);
        assert_eq!(observed.latest(), Some(2_000));
        observed.observe(1_000);
        assert_eq!(observed.latest(), Some(1_000));
        observed.observe(3_000);
        assert_eq!(observed.latest(), Some(3_000));
    }

    #[test]
    fn only_a_put_open_one_second_is_logged_as_slow() {
        assert!(!is_logged_as_slow(StoreOp::Put, 999_000_000));
        assert!(!is_logged_as_slow(StoreOp::Put, 999_999_999));
        assert!(is_logged_as_slow(StoreOp::Put, 1_000_000_000));
        for op in StoreOp::ALL {
            assert_eq!(is_logged_as_slow(op, u64::MAX), op == StoreOp::Put);
        }
    }

    #[derive(Default)]
    struct SetClock(std::sync::atomic::AtomicU64);

    impl MonotonicClock for SetClock {
        fn now_nanos(&self) -> u64 {
            self.0.load(Ordering::Relaxed)
        }
    }

    /// A slow PUT writes one line however it ends, with the path of its URI
    /// and neither its query nor a header, and is observed once.
    #[test]
    fn a_slow_put_is_logged_once_with_its_outcome_and_no_query() {
        let (capture, _default) = crate::event_capture::EventCapture::install();
        let metrics = StoreMetrics::default();
        let clock = SetClock::default();
        let open = |sent| {
            let request = hyper::Request::builder()
                .method("PUT")
                .uri("https://account.example/c/a%20key?comp=block&sig=secret")
                .header("authorization", "secret")
                .body(object_store::client::HttpRequestBody::from(Bytes::new()))
                .expect("request");
            let open = OpenRequest::start(&metrics, &clock, StoreOp::Put, sent, &request);
            clock.0.fetch_add(1_500_000_000, Ordering::Relaxed);
            open
        };
        let answered = hyper::Response::builder()
            .status(412)
            .body(HttpResponseBody::from(Bytes::new()))
            .expect("response");
        open(Sent::First).finish(&Ok(answered));
        open(Sent::Retry).finish(&Err(HttpError::new(
            HttpErrorKind::Timeout,
            std::io::Error::other("timed out"),
        )));
        drop(open(Sent::Unknown));

        let events = capture.events(tracing::Level::DEBUG, "store request slow");
        let expected = [
            ("first", "412"),
            ("retry", "Timeout"),
            ("unknown", "dropped"),
        ]
        .map(|(sent, outcome)| {
            [
                ("key", "/c/a%20key"),
                ("message", "store request slow"),
                ("open_ms", "1500"),
                ("outcome", outcome),
                ("sent", sent),
            ]
            .map(|(name, value)| (name.to_string(), value.to_string()))
            .into()
        });
        assert_eq!(events, expected);
        for sent in Sent::ALL {
            let observed = metrics.attempt_latency(StoreOp::Put, sent);
            assert_eq!((observed.count(), observed.nanos_total), (1, 1_500_000_000));
        }
    }

    /// An HTTP client whose clock moves 2 s until its response head arrives
    /// and 5 s while the body is read.
    #[derive(Clone)]
    struct TimedAnswer(Arc<SetClock>);

    impl fmt::Debug for TimedAnswer {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("TimedAnswer")
        }
    }

    #[async_trait]
    impl HttpService for TimedAnswer {
        async fn call(&self, _req: HttpRequest) -> Result<HttpResponse, HttpError> {
            self.0.0.fetch_add(2_000_000_000, Ordering::Relaxed);
            Ok(HttpResponse::new(HttpResponseBody::new(TimedBody(Some(
                Arc::clone(&self.0),
            )))))
        }
    }

    struct TimedBody(Option<Arc<SetClock>>);

    impl Body for TimedBody {
        type Data = Bytes;
        type Error = HttpError;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Bytes>, HttpError>>> {
            Poll::Ready(self.0.take().map(|clock| {
                clock.0.fetch_add(5_000_000_000, Ordering::Relaxed);
                Ok(Frame::data(Bytes::from_static(b"body")))
            }))
        }
    }

    /// The time observed ends with the response head: reading a GET's body
    /// moves the clock and not the observation.
    #[tokio::test]
    async fn a_get_is_timed_to_its_response_head_and_not_through_its_body() {
        let metrics = Arc::new(StoreMetrics::default());
        let clock = Arc::new(SetClock::default());
        let service = S3HttpService {
            metrics: Arc::clone(&metrics),
            store_time: Arc::default(),
            clock: Arc::clone(&clock) as Arc<dyn MonotonicClock>,
            inner: HttpClient::new(TimedAnswer(Arc::clone(&clock))),
            store_authority: None,
        };
        let request = hyper::Request::builder()
            .uri("https://store.example/b/k")
            .body(object_store::client::HttpRequestBody::from(Bytes::new()))
            .expect("request");

        let answer = scope(StoreOp::Get, one_request(service.call(request))).await;
        let body = answer.expect("answer").into_body().bytes().await;
        assert_eq!(body.expect("body"), Bytes::from_static(b"body"));

        assert_eq!(clock.now_nanos(), 7_000_000_000, "the body was read");
        let observed = metrics.attempt_latency(StoreOp::Get, Sent::First);
        assert_eq!((observed.count(), observed.nanos_total), (1, 2_000_000_000));
    }

    #[tokio::test]
    async fn the_shuffle_resolver_returns_every_address_of_a_host() {
        let Ok(name) = "localhost".parse::<Name>() else {
            panic!("localhost is a valid host name");
        };
        let addrs: Vec<SocketAddr> = ShuffleResolver
            .resolve(name)
            .await
            .expect("localhost resolves")
            .collect();
        let mut expected: Vec<SocketAddr> = ("localhost", 0)
            .to_socket_addrs()
            .expect("localhost resolves")
            .collect();
        let mut sorted = addrs.clone();
        sorted.sort();
        expected.sort();
        assert!(!sorted.is_empty());
        assert_eq!(sorted, expected);
    }

    /// The epoch is a real reading, not the "no observation yet" sentinel.
    #[test]
    fn an_observation_of_zero_is_an_observation() {
        let observed = ObservedStoreTime::default();
        observed.observe(0);
        assert_eq!(observed.latest(), Some(0));
    }
}
