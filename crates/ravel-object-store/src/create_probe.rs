//! A client that sends one create-if-absent and reports what the wire said
//! (ADR-5567, "The prober, for the second request").
//!
//! An adapter cannot answer how a second create of a name fares while the
//! first is open: [`StoreError`] folds a 409 and a 412 into `AlreadyExists`,
//! `object_store` retries below it, and the S3 adapter follows a conflict with
//! a HEAD. [`CreateProbe`] is built from the adapter's own configuration and
//! uses the same `object_store` client, credentials, endpoint and timeouts,
//! with no retry and no follow-up request: one call is one HTTP request.
//!
//! - `object_store`'s retries are set to none, which also ends its
//!   continuation of a GET body that was cut.
//! - Requests to the store go through a reqwest client that follows no
//!   redirect (`list_http_client`); the adapters' client follows up to ten.
//! - The answer is read where the request is sent, below `object_store`, so
//!   its error mapping decides nothing.
//!
//! hyper sends a request again when a reused connection turns out to be closed
//! before any of the request was written. The store has seen no first request
//! then, so this is still one request on the wire.
//!
//! Requests for credentials (the GCS metadata server and token endpoint) are
//! not store requests: they go through the client `object_store` would build
//! for them and are not reported.
//!
//! # The hand-over
//!
//! A create is called before its request is sent: `object_store` can wait for
//! an access token first, and every create that needs the same token waits with
//! it. A caller that times a request passes a oneshot sender. It gets
//! [`CreateAnswer::sent_nanos`] as the request is handed to the HTTP client,
//! and is dropped unused when the create ends without sending one.
//!
//! # A create with a held tail
//!
//! [`CreateProbe::create_with_held_tail`] sends the headers and all of the
//! body but its last [`HELD_TAIL_BYTES`], and the rest when the caller
//! releases it. `object_store` builds and signs the whole request as it does
//! any other. The hold is in the body handed to reqwest (`HeldBody`), whose
//! frames up to the tail are ready at once and whose tail is pending. The
//! `Content-Length` `object_store` set is the full length, so the transfer is
//! not chunked.

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use hyper::body::{Body, Frame, SizeHint};
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpRequestBody,
    HttpResponse, HttpResponseBody, HttpService, ReqwestConnector,
};
use object_store::{
    ClientOptions, GetOptions, ObjectStore, PutMode, PutOptions, PutPayload, RetryConfig,
};
use parking_lot::Mutex;
use tokio::sync::oneshot;

use crate::StoreError;
use crate::gcs::{self, GcsConfig};
use crate::instrument::MonotonicClock;
use crate::s3::{S3Config, S3HttpConfig, S3Store, list_http_client, map_error_common, path_of};

/// How much of the body [`CreateProbe::create_with_held_tail`] holds back. A
/// body no longer than this is held whole.
pub const HELD_TAIL_BYTES: usize = 64 * 1024;

/// Why a create got no answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum FailureKind {
    /// The request timeout ran out.
    Timeout,
    /// No connection was made, a connect timeout included. The store has not
    /// seen the request.
    Connect,
    /// The connection ended before the answer.
    Dropped,
    /// The create ended before its request was handed to the HTTP client.
    NotSent,
    /// Anything else.
    Other,
}

impl FailureKind {
    pub fn name(self) -> &'static str {
        match self {
            FailureKind::Timeout => "timeout",
            FailureKind::Connect => "connect",
            FailureKind::Dropped => "dropped",
            FailureKind::NotSent => "not_sent",
            FailureKind::Other => "other",
        }
    }
}

/// What one create got.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CreateResult {
    /// The status the store answered with.
    Status(u16),
    /// No answer. The detail is the client's error text, without the URL.
    Failed { kind: FailureKind, detail: String },
}

impl CreateResult {
    /// A 2xx: the store says it stored the object.
    pub fn is_created(&self) -> bool {
        matches!(self, CreateResult::Status(200..=299))
    }
}

/// What one create got, and when, on the probe's clock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateAnswer {
    /// Just before the request was handed to the HTTP client. With
    /// [`FailureKind::NotSent`], the time of the call.
    pub sent_nanos: u64,
    /// When the response headers arrived, or the failure.
    pub ended_nanos: u64,
    pub result: CreateResult,
}

/// What a name holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadAnswer {
    Absent,
    /// An object with the expected bytes.
    Same,
    /// An object with other bytes.
    Other,
    /// The read decided nothing.
    Failed(String),
}

/// See the [module docs](self).
pub struct CreateProbe {
    store: Arc<dyn ObjectStore>,
    clock: Arc<dyn MonotonicClock>,
    request_timeout: Duration,
}

impl fmt::Debug for CreateProbe {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CreateProbe")
            .field("store", &self.store)
            .finish_non_exhaustive()
    }
}

impl CreateProbe {
    /// A probe over the client [`GcsStore`](crate::gcs::GcsStore) uses for
    /// `config`.
    pub fn gcs(config: GcsConfig, clock: Arc<dyn MonotonicClock>) -> Result<Self, StoreError> {
        config.validate()?;
        let config = GcsConfig {
            retry: Some(no_retry()),
            ..config
        };
        let http = S3HttpConfig {
            request_timeout: config.request_timeout,
            connect_timeout: config.connect_timeout,
            ..S3HttpConfig::default()
        };
        let connector = ProbeConnector {
            store: store_client(&http, config.allow_http)?,
            store_authority: Some(gcs::store_authority(config.base_url.as_deref())?),
            clock: Arc::clone(&clock),
        };
        Ok(CreateProbe {
            store: Arc::new(gcs::data_client(&config, connector)?),
            clock,
            request_timeout: config.request_timeout,
        })
    }

    /// A probe over the client [`S3Store`] uses for `config` and `http`.
    pub fn s3(
        config: S3Config,
        http: S3HttpConfig,
        clock: Arc<dyn MonotonicClock>,
    ) -> Result<Self, StoreError> {
        let connector = ProbeConnector {
            store: store_client(&http, config.allow_http)?,
            store_authority: None,
            clock: Arc::clone(&clock),
        };
        let (builder, _, _) = S3Store::builder(&config, &http)?;
        let store = builder
            .with_retry(no_retry())
            .with_http_connector(connector)
            .build()
            .map_err(|e| StoreError::Permanent(format!("failed to build S3 client: {e}")))?;
        Ok(CreateProbe {
            store: Arc::new(store),
            clock,
            request_timeout: http.request_timeout,
        })
    }

    /// How long a request may be open before the client gives it up.
    pub fn request_timeout(&self) -> Duration {
        self.request_timeout
    }

    /// One create-if-absent of `data` at `key`. `handed_over` is told when its
    /// request is handed over (see the [module docs](self)).
    pub async fn create(
        &self,
        key: &str,
        data: Bytes,
        handed_over: Option<oneshot::Sender<u64>>,
    ) -> CreateAnswer {
        self.send_create(key, data, None, handed_over).await
    }

    /// As [`Self::create`], with the last [`HELD_TAIL_BYTES`] of the body sent
    /// when `release` resolves. Dropping the sender releases too. The request
    /// timeout runs during the hold.
    pub async fn create_with_held_tail(
        &self,
        key: &str,
        data: Bytes,
        release: oneshot::Receiver<()>,
        handed_over: Option<oneshot::Sender<u64>>,
    ) -> CreateAnswer {
        self.send_create(key, data, Some(release), handed_over)
            .await
    }

    async fn send_create(
        &self,
        key: &str,
        data: Bytes,
        release: Option<oneshot::Receiver<()>>,
        handed_over: Option<oneshot::Sender<u64>>,
    ) -> CreateAnswer {
        let called_nanos = self.clock.now_nanos();
        let slot = Arc::new(CreateSlot {
            release: Mutex::new(release),
            handed_over: Mutex::new(handed_over),
            answer: Mutex::new(None),
        });
        let outcome = CREATE.scope(Arc::clone(&slot), async {
            let options = PutOptions {
                mode: PutMode::Create,
                ..Default::default()
            };
            self.store
                .put_opts(&path_of(key)?, PutPayload::from(data), options)
                .await
                .map_err(map_error_common)
        });
        let outcome = outcome.await;
        if let Some(answer) = slot.answer.lock().take() {
            return answer;
        }
        CreateAnswer {
            sent_nanos: called_nanos,
            ended_nanos: self.clock.now_nanos(),
            result: CreateResult::Failed {
                kind: FailureKind::NotSent,
                detail: match outcome {
                    Ok(_) => "the client sent no request".to_string(),
                    Err(e) => format!("not sent: {e}"),
                },
            },
        }
    }

    /// One GET of `key`, compared with `expected`.
    pub async fn read(&self, key: &str, expected: &Bytes) -> ReadAnswer {
        let read = async {
            let options = GetOptions::default();
            let got = self
                .store
                .get_opts(&path_of(key)?, options)
                .await
                .map_err(map_error_common)?;
            got.bytes().await.map_err(map_error_common)
        };
        match read.await {
            Ok(data) if data == *expected => ReadAnswer::Same,
            Ok(_) => ReadAnswer::Other,
            Err(StoreError::NotFound) => ReadAnswer::Absent,
            Err(e) => ReadAnswer::Failed(e.to_string()),
        }
    }
}

fn no_retry() -> RetryConfig {
    RetryConfig {
        max_retries: 0,
        ..RetryConfig::default()
    }
}

fn store_client(http: &S3HttpConfig, allow_http: bool) -> Result<reqwest::Client, StoreError> {
    list_http_client(http, allow_http)
        .map_err(|e| StoreError::Permanent(format!("failed to build the probe's client: {e}")))
}

tokio::task_local! {
    /// The create in progress. `object_store` runs the request on the task
    /// that awaits the operation, so [`ProbeService`] sees it.
    static CREATE: Arc<CreateSlot>;
}

/// Between one create call and the request it sends.
struct CreateSlot {
    /// Taken by the request: what its tail waits for.
    release: Mutex<Option<oneshot::Receiver<()>>>,
    /// Taken by the request, and told when it is handed over.
    handed_over: Mutex<Option<oneshot::Sender<u64>>>,
    answer: Mutex<Option<CreateAnswer>>,
}

struct ProbeConnector {
    store: reqwest::Client,
    /// As in `S3HttpConnector::only_for_authority`: `None` when every request
    /// is for the store.
    store_authority: Option<String>,
    clock: Arc<dyn MonotonicClock>,
}

impl fmt::Debug for ProbeConnector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProbeConnector")
            .field("store_authority", &self.store_authority)
            .finish_non_exhaustive()
    }
}

impl HttpConnector for ProbeConnector {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(ProbeService {
            store: self.store.clone(),
            other: ReqwestConnector::default().connect(options)?,
            store_authority: self.store_authority.clone(),
            clock: Arc::clone(&self.clock),
        }))
    }
}

struct ProbeService {
    store: reqwest::Client,
    /// For requests that are not for the store.
    other: HttpClient,
    store_authority: Option<String>,
    clock: Arc<dyn MonotonicClock>,
}

impl fmt::Debug for ProbeService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProbeService")
            .field("store_authority", &self.store_authority)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl HttpService for ProbeService {
    async fn call(&self, req: HttpRequest) -> Result<HttpResponse, HttpError> {
        let is_store = self.store_authority.as_ref().is_none_or(|store| {
            req.uri()
                .authority()
                .is_some_and(|a| a.as_str().eq_ignore_ascii_case(store))
        });
        if !is_store {
            return self.other.execute(req).await;
        }
        let Ok(slot) = CREATE.try_with(Arc::clone) else {
            return HttpClient::new(self.store.clone()).execute(req).await;
        };
        let request = create_request(req, slot.release.lock().take())?;
        let sent_nanos = self.clock.now_nanos();
        if let Some(handed_over) = slot.handed_over.lock().take() {
            // An error is a caller that no longer listens.
            let _ = handed_over.send(sent_nanos);
        }
        let sent = self.store.execute(request).await;
        let ended_nanos = self.clock.now_nanos();
        let (result, response) = match sent {
            Ok(response) => {
                let (parts, _) = hyper::Response::<reqwest::Body>::from(response).into_parts();
                // The answer is the status. The body is left unread.
                let body = HttpResponseBody::from(Bytes::new());
                (
                    CreateResult::Status(parts.status.as_u16()),
                    Ok(HttpResponse::from_parts(parts, body)),
                )
            }
            Err(e) => {
                let kind = failure_kind(&e);
                let e = e.without_url();
                let detail = error_chain(&e);
                (
                    CreateResult::Failed { kind, detail },
                    Err(HttpError::new(http_kind(kind), e)),
                )
            }
        };
        *slot.answer.lock() = Some(CreateAnswer {
            sent_nanos,
            ended_nanos,
            result,
        });
        response
    }
}

/// `req` as reqwest sends it, with its tail held until `release` resolves.
fn create_request(
    req: HttpRequest,
    release: Option<oneshot::Receiver<()>>,
) -> Result<reqwest::Request, HttpError> {
    let (parts, body) = req.into_parts();
    let url = reqwest::Url::parse(&parts.uri.to_string())
        .map_err(|e| HttpError::new(HttpErrorKind::Unknown, e))?;
    let mut request = reqwest::Request::new(parts.method, url);
    *request.headers_mut() = parts.headers;
    *request.body_mut() = Some(match release {
        Some(release) => reqwest::Body::wrap(HeldBody::new(body, release)),
        None => reqwest::Body::wrap(body),
    });
    Ok(request)
}

fn failure_kind(e: &reqwest::Error) -> FailureKind {
    // First: a connect timeout is both.
    if e.is_connect() {
        return FailureKind::Connect;
    }
    if e.is_timeout() {
        return FailureKind::Timeout;
    }
    let mut source = std::error::Error::source(e);
    while let Some(cause) = source {
        if let Some(e) = cause.downcast_ref::<hyper::Error>()
            && (e.is_closed() || e.is_incomplete_message() || e.is_body_write_aborted())
        {
            return FailureKind::Dropped;
        }
        if let Some(e) = cause.downcast_ref::<std::io::Error>() {
            use std::io::ErrorKind as K;
            match e.kind() {
                K::TimedOut => return FailureKind::Timeout,
                K::ConnectionAborted | K::ConnectionReset | K::BrokenPipe | K::UnexpectedEof => {
                    return FailureKind::Dropped;
                }
                _ => {}
            }
        }
        source = cause.source();
    }
    FailureKind::Other
}

fn http_kind(kind: FailureKind) -> HttpErrorKind {
    match kind {
        FailureKind::Timeout => HttpErrorKind::Timeout,
        FailureKind::Connect => HttpErrorKind::Connect,
        FailureKind::Dropped => HttpErrorKind::Interrupted,
        FailureKind::NotSent | FailureKind::Other => HttpErrorKind::Unknown,
    }
}

fn error_chain(e: &dyn std::error::Error) -> String {
    let mut text = e.to_string();
    let mut source = e.source();
    while let Some(cause) = source {
        text.push_str(&format!(": {cause}"));
        source = cause.source();
    }
    text
}

/// A request body whose last [`HELD_TAIL_BYTES`] wait for a release.
struct HeldBody {
    body: HttpRequestBody,
    /// Bytes still to send before the hold.
    free: u64,
    /// The start of the tail, cut from the frame that crossed into it.
    cut: Option<Bytes>,
    /// `None` once released.
    release: Option<oneshot::Receiver<()>>,
}

impl HeldBody {
    fn new(body: HttpRequestBody, release: oneshot::Receiver<()>) -> Self {
        let free = (body.content_length() as u64).saturating_sub(HELD_TAIL_BYTES as u64);
        HeldBody {
            body,
            free,
            cut: None,
            release: Some(release),
        }
    }
}

impl Body for HeldBody {
    type Data = Bytes;
    type Error = HttpError;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, HttpError>>> {
        let this = self.get_mut();
        if this.free == 0
            && let Some(release) = &mut this.release
        {
            // An error is the sender dropped, which releases too.
            let _ = ready!(Pin::new(release).poll(cx));
            this.release = None;
        }
        if let Some(tail) = this.cut.take() {
            return Poll::Ready(Some(Ok(Frame::data(tail))));
        }
        let Some(frame) = ready!(Pin::new(&mut this.body).poll_frame(cx)) else {
            return Poll::Ready(None);
        };
        let Ok(mut data) = frame?.into_data() else {
            return Poll::Ready(None);
        };
        if this.release.is_some() {
            if data.len() as u64 > this.free {
                let tail = data.split_off(this.free as usize);
                this.cut = Some(tail);
            }
            this.free -= data.len() as u64;
        }
        Poll::Ready(Some(Ok(Frame::data(data))))
    }

    fn is_end_stream(&self) -> bool {
        self.cut.is_none() && self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        let cut = self.cut.as_ref().map_or(0, |cut| cut.len() as u64);
        SizeHint::with_exact(self.body.size_hint().lower() + cut)
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests;
