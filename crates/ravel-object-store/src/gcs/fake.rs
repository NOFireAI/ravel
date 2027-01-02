//! An in-process fake of the GCS XML API's object requests and the JSON API's
//! `objects.list`, enough of both for [`GcsStore`]
//! (ADR-3456): one bucket, objects held in memory, served over loopback HTTP
//! by axum. Built for this crate's tests and, behind the `test-support`
//! feature, for other crates' tests.
//!
//! [`GcsStore`]: super::GcsStore
//!
//! # Requests served
//!
//! Every response, errors included, carries a `Date` header from the fake's
//! settable clock ([`FakeGcs::set_date_unix_secs`]). A request for any bucket
//! other than the fake's own is a 404: code `NoSuchBucket` (no body on a HEAD)
//! on an object request, a JSON error on a listing. On an object request the
//! bucket and the key are the first path segment and the rest, each
//! percent-decoded, so a key's `/` may arrive as `%2F`.
//!
//! - `PUT /{bucket}/{key}`: stores the body under a new generation, one greater
//!   than the last one this fake assigned to any write, so a rewrite with
//!   identical bytes gets a new generation and the same ETag (the quoted MD5
//!   of the content). `x-goog-if-generation-match: 0` requires the object to
//!   be absent and `x-goog-if-generation-match: N` requires its current
//!   generation to be `N`; otherwise 412 `PreconditionFailed`. A value that is
//!   not a decimal integer is 400 `InvalidArgument`. `If-Match` and
//!   `If-None-Match` are ignored on a PUT, as GCS ignores them. Answers 200
//!   with `ETag`, `x-goog-generation` and `x-goog-metageneration`.
//! - `GET /{bucket}/{key}`: the object, 200, or 206 for a `Range` of
//!   `bytes=a-b`, `bytes=a-` or `bytes=-n`, clamped to the object, with
//!   `Content-Range`. A range starting at or past the end, or any range on an
//!   empty object, is 416 `InvalidRange`; a `Range` header it cannot parse is
//!   ignored. `?generation=N` other than the current generation is 404
//!   `NoSuchKey`; the fake keeps no noncurrent generations. An `If-Match`
//!   other than the current ETag is 412 `PreconditionFailed`. Headers: `ETag`,
//!   `x-goog-generation`, `x-goog-metageneration`, `Last-Modified`,
//!   `Content-Length`.
//! - `HEAD /{bucket}/{key}`: the GET headers for the whole object, no body; a
//!   missing object is a bodiless 404.
//! - `DELETE /{bucket}/{key}`: 204, or 404 `NoSuchKey` for a missing object.
//! - The XML API multipart upload. `POST /{bucket}/{key}?uploads` opens an
//!   upload and answers 200 with an `InitiateMultipartUploadResult` naming its
//!   `UploadId`. `PUT /{bucket}/{key}?partNumber=N&uploadId=X` stores part `N`
//!   (1 to 10000, else 400 `InvalidArgument`), replacing an earlier part `N`,
//!   and answers 200 with the part's `ETag`, the quoted MD5 of its bytes.
//!   `POST /{bucket}/{key}?uploadId=X` with a `CompleteMultipartUpload` body
//!   publishes the listed parts, concatenated, under a new generation assigned
//!   as a PUT's is, and closes the upload. A body it cannot read is 400
//!   `MalformedXML`; no parts, or part numbers not strictly ascending, is 400
//!   `InvalidPartOrder`; a listed part not uploaded, or with another ETag, is
//!   400 `NoSuchPart`; a part other than the last below
//!   [`crate::MULTIPART_MIN_PART_SIZE`] is 400 `EntityTooSmall`. Each of those
//!   publishes nothing and leaves the upload open. Success answers 200 with
//!   `x-goog-generation`, `x-goog-metageneration`,
//!   `x-goog-stored-content-length`, `x-goog-hash: crc32c=...` and no `ETag`
//!   header, and a `CompleteMultipartUploadResult` body whose `ETag` is the
//!   object's: the quoted hex MD5 of the parts' MD5s, a dash and the part
//!   count. The object has no MD5: its JSON resource carries neither `md5Hash`
//!   nor `componentCount`. `DELETE /{bucket}/{key}?uploadId=X` discards the
//!   upload, 204. An upload id the fake did not issue for that key is 404
//!   `NoSuchUpload`; any other method with an `uploadId` is 501.
//! - `GET /storage/v1/b/{bucket}/o`: the JSON API's `objects.list`, in
//!   lexicographic order of the names' bytes, honouring `prefix`,
//!   `delimiter` (rolled up into `prefixes`, each counted as one result),
//!   `startOffset` (inclusive), `maxResults` (default and ceiling 1000; 0 or
//!   a non-number is 400) and `pageToken`. Each item carries `name`,
//!   `generation`, `metageneration` and `size` as decimal strings,
//!   `timeCreated` and `updated` (RFC 3339), a
//!   JSON-API-style `etag` that is not the object's XML ETag, and `md5Hash`
//!   (base64), or for a composite object `componentCount` and no `md5Hash`.
//!   A `fields` mask (`name`, `name(sub,...)`, comma-separated) keeps only
//!   the named fields of the response, recursively, as GCS does; a mask it
//!   cannot parse is 400. A response with more results left carries an
//!   opaque `nextPageToken`; one that does not decode is 400.
//! - `GET /storage/v1/b/{bucket}/o/{name}`: the JSON API's `objects.get` for
//!   metadata, `name` percent-decoded: the item resource a listing carries,
//!   cut to a `fields` mask as a listing's is. `?generation=N` other than
//!   the current generation, or a missing object, is a JSON 404.
//! - `DELETE /storage/v1/b/{bucket}/o/{name}`: the JSON API's
//!   `objects.delete`, `name` percent-decoded; 204, or a JSON 404.
//! - `POST /upload/storage/v1/b/{bucket}/o?uploadType=media&name={name}`: the
//!   JSON API's media upload, storing the body under exactly `name` as a PUT
//!   would and answering 200 with the object's JSON resource. Any other
//!   `uploadType`, or no `name`, is 400.
//!
//! A composite object ([`FakeGcs::insert_composite`]) is planted without a
//! request. Its XML ETag is a dash followed by its JSON `etag`, quoted, and
//! its GET and HEAD carry `x-goog-component-count`, as on GCS.
//!
//! Each generation keeps two times, as GCS does: `timeCreated`, the fake's
//! clock when the generation was written, and `updated`, which starts equal
//! to it and moves to the clock on [`FakeGcs::patch_metadata`]. The XML API's
//! `Last-Modified` is `updated`. [`FakeGcs::copy_object`] writes a new object
//! with its own `timeCreated`, as `objects.copy` and `objects.rewrite` do.
//!
//! Anything else is 501 `NotImplemented`.
//!
//! [`FakeGcs::fail_next`] queues error statuses that the next requests get
//! instead of their normal answer, whatever they are, with an XML error code;
//! [`FakeGcs::fail_next_without_code`] queues them with an empty body.
//!
//! [`FakeGcs::hold_next`] makes the next requests wait, in real time, before
//! the fake answers them. Which requests are held and which fail is decided
//! when each one arrives, in arrival order, so a request held and failed waits
//! and then gets its failure, and one that arrives during the wait cannot take
//! either from it. [`FakeGcs::holds_fired`] counts a hold when its request
//! arrives and not when the wait ends: a client that leaves during the wait
//! cancels the fake's handler.
//!
//! [`FakeGcs::script_next_matching`] aims at the next object requests of one
//! method whose key contains a given text, and passes over every other request.
//! It can refuse the request unserved, serve it and answer with an error
//! status, or hold it ([`ScriptedAnswer`]). [`FakeGcs::conflict_next_creates`]
//! and [`FakeGcs::refuse_next_creates`] name two of its refusals: a 409 and a
//! 412 to a PUT that stores nothing.
//!
//! [`FakeGcs::hold_until_released`] holds one object request until the test
//! releases it, with no wait in real time, and tells the test when that request
//! arrived ([`HeldRequest`]).

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::Duration;

use axum::body::Body;
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use axum::response::Response;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use parking_lot::Mutex;
use tokio::sync::watch;

use super::GcsConfig;
use crate::StoreError;
use crate::conformance::ForeignKeySeeder;

/// The first generation the fake assigns. Real generations are microsecond
/// timestamps; this is one, so a token that would fit in a smaller integer
/// type is not mistaken for a realistic one.
const FIRST_GENERATION: u64 = 1_790_000_000_000_000;

/// The fake's `Date` until [`FakeGcs::set_date_unix_secs`] moves it:
/// 2026-09-21T14:13:20Z.
const DEFAULT_DATE_UNIX_SECS: i64 = 1_790_000_000;

const MAX_RESULTS: usize = 1000;

/// One request the fake received.
#[derive(Debug, Clone)]
pub struct RecordedRequest {
    pub method: String,
    /// The raw path, still percent-encoded.
    pub path: String,
    /// Decoded query pairs, in order.
    pub query: Vec<(String, String)>,
    /// Header names lowercased.
    pub headers: Vec<(String, String)>,
}

impl RecordedRequest {
    /// The first value of header `name`, matched case-insensitively.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    /// The first value of query parameter `name`.
    pub fn query_param(&self, name: &str) -> Option<&str> {
        self.query
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.as_str())
    }

    /// Whether this is a request for the object `key` in `bucket`.
    pub fn is_object(&self, bucket: &str, key: &str) -> bool {
        percent_decode(&self.path, false).as_deref() == Some(format!("/{bucket}/{key}").as_str())
    }
}

#[derive(Debug, Clone)]
struct StoredObject {
    data: Bytes,
    generation: u64,
    etag: String,
    /// The generation's `timeCreated`: fixed when the generation is written.
    created_secs: i64,
    /// The JSON API's `updated` and the XML API's `Last-Modified`: the
    /// creation time, until a metadata patch moves it.
    updated_secs: i64,
    /// 1 at the write; a metadata patch adds one.
    metageneration: u64,
    /// `Some` for a composite object: no MD5, a dash-prefixed ETag.
    component_count: Option<u32>,
    /// Whether the JSON resource carries `md5Hash`: false for a composite
    /// object and for one an XML multipart upload completed.
    md5: bool,
}

/// What a request that [`FakeGcs::script_next_matching`] aims at gets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScriptedAnswer {
    /// This status and an XML error body. The request is not served.
    Fail(u16),
    /// The request is served, a write included, and then answered with this
    /// status and an XML error body, as when a store applies a write and its
    /// answer is lost.
    ServeThenFail(u16),
    /// The request waits this long, in real time, and then gets its normal
    /// answer.
    Hold(Duration),
}

/// One [`FakeGcs::script_next_matching`] and how many requests it has left.
#[derive(Debug)]
struct MatchRule {
    method: String,
    key_contains: String,
    left: usize,
    answer: ScriptedAnswer,
}

/// The test's side of one [`FakeGcs::hold_until_released`]. Dropping it
/// releases the request.
#[derive(Debug)]
pub struct HeldRequest {
    arrived: watch::Receiver<bool>,
    release: watch::Sender<bool>,
}

impl HeldRequest {
    /// Waits until the request has arrived. The fake takes it when its headers
    /// are in, so its body can still be on the way.
    pub async fn arrived(&self) {
        // An error is the fake dropped, and then no request can arrive: wait
        // for the test's own end rather than report an arrival.
        if self.arrived.clone().wait_for(|a| *a).await.is_err() {
            std::future::pending::<()>().await;
        }
    }

    /// Whether the request has arrived.
    pub fn has_arrived(&self) -> bool {
        *self.arrived.borrow()
    }

    /// Let the fake serve the request.
    pub fn release(self) {
        self.release.send_replace(true);
    }
}

/// The fake's side of one [`FakeGcs::hold_until_released`].
#[derive(Debug)]
struct Gate {
    method: String,
    key_contains: String,
    arrived: watch::Sender<bool>,
    released: watch::Receiver<bool>,
}

/// What the scripts say about one request, decided when it arrives.
#[derive(Debug, Default)]
struct Script {
    /// A failure [`FakeGcs::fail_next`] or its variant queued, with whether
    /// its body carries an XML error code.
    failure: Option<(u16, bool)>,
    /// The wait [`FakeGcs::hold_next`] queued.
    hold: Option<Duration>,
    /// The answer of the rule the request matched.
    matched: Option<ScriptedAnswer>,
    /// The [`FakeGcs::hold_until_released`] the request took.
    gate: Option<Gate>,
}

/// One open XML multipart upload, by part number.
#[derive(Debug)]
struct Upload {
    key: String,
    parts: BTreeMap<u32, Part>,
}

#[derive(Debug)]
struct Part {
    etag: String,
    md5: [u8; 16],
    data: Bytes,
}

#[derive(Debug)]
struct Inner {
    bucket: String,
    objects: Mutex<BTreeMap<String, StoredObject>>,
    uploads: Mutex<BTreeMap<String, Upload>>,
    next_upload: AtomicU64,
    next_generation: AtomicU64,
    requests: Mutex<Vec<RecordedRequest>>,
    /// Each with whether its body carries an XML error code.
    failures: Mutex<VecDeque<(u16, bool)>>,
    /// How long each of the next requests waits for its answer.
    holds: Mutex<VecDeque<Duration>>,
    holds_fired: AtomicU64,
    /// In the order they were added.
    rules: Mutex<Vec<MatchRule>>,
    /// In the order they were added. Each holds one request.
    gates: Mutex<Vec<Gate>>,
    date_secs: AtomicI64,
    /// What each of the next JSON `objects.get` requests does to its object
    /// before it answers, in order.
    races_before_get: Mutex<VecDeque<JsonGetRace>>,
}

/// A writer racing a `head` between its XML HEAD and its JSON `objects.get`.
#[derive(Debug, Clone, Copy)]
enum JsonGetRace {
    /// The object is rewritten, same bytes, under a new generation.
    Rewrite,
    /// The object is deleted.
    Delete,
}

/// A running fake GCS endpoint. Dropping it stops the server.
#[derive(Debug)]
pub struct FakeGcs {
    inner: Arc<Inner>,
    endpoint: String,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for FakeGcs {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl FakeGcs {
    /// Bind a loopback port and serve `bucket` from it.
    pub async fn start(bucket: &str) -> std::io::Result<FakeGcs> {
        let inner = Arc::new(Inner {
            bucket: bucket.to_string(),
            objects: Mutex::new(BTreeMap::new()),
            uploads: Mutex::new(BTreeMap::new()),
            next_upload: AtomicU64::new(1),
            next_generation: AtomicU64::new(FIRST_GENERATION),
            requests: Mutex::new(Vec::new()),
            failures: Mutex::new(VecDeque::new()),
            holds: Mutex::new(VecDeque::new()),
            holds_fired: AtomicU64::new(0),
            rules: Mutex::new(Vec::new()),
            gates: Mutex::new(Vec::new()),
            date_secs: AtomicI64::new(DEFAULT_DATE_UNIX_SECS),
            races_before_get: Mutex::new(VecDeque::new()),
        });
        let state = Arc::clone(&inner);
        let app = axum::Router::new().fallback(move |request: axum::extract::Request| {
            let state = Arc::clone(&state);
            async move { state.handle(request).await }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Ok(FakeGcs {
            inner,
            endpoint: format!("http://{addr}"),
            server,
        })
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    pub fn bucket(&self) -> &str {
        &self.inner.bucket
    }

    /// A [`GcsConfig`] for this endpoint: plain HTTP, unsigned, and at most
    /// two retries with a 1 ms backoff so a scripted failure costs no time.
    pub fn config(&self) -> GcsConfig {
        self.config_for_bucket(&self.inner.bucket)
    }

    /// As [`Self::config`], for a bucket this fake does not serve, to reach
    /// its `NoSuchBucket` answers.
    pub fn config_for_bucket(&self, bucket: &str) -> GcsConfig {
        let mut config = GcsConfig::new(bucket);
        config.base_url = Some(self.endpoint.clone());
        config.allow_http = true;
        config.skip_signature = true;
        config.retry = Some(object_store::RetryConfig {
            backoff: object_store::BackoffConfig {
                init_backoff: Duration::from_millis(1),
                max_backoff: Duration::from_millis(1),
                base: 2.0,
            },
            max_retries: 2,
            retry_timeout: Duration::from_secs(30),
        });
        config
    }

    /// As [`Self::config`], with the retries a production store has:
    /// [`GcsConfig::new`] leaves them to `object_store`'s defaults.
    pub fn config_with_production_retries(&self) -> GcsConfig {
        GcsConfig {
            retry: GcsConfig::new(self.bucket()).retry,
            ..self.config()
        }
    }

    /// Every request received so far, in arrival order.
    pub fn requests(&self) -> Vec<RecordedRequest> {
        self.inner.requests.lock().clone()
    }

    pub fn clear_requests(&self) {
        self.inner.requests.lock().clear();
    }

    /// Answer the next `times` requests with `status` and an XML error body
    /// instead of serving them.
    pub fn fail_next(&self, status: u16, times: usize) {
        let mut failures = self.inner.failures.lock();
        failures.extend(std::iter::repeat_n((status, true), times));
    }

    /// As [`Self::fail_next`], with an empty body: the status is all the
    /// client gets.
    pub fn fail_next_without_code(&self, status: u16, times: usize) {
        let mut failures = self.inner.failures.lock();
        failures.extend(std::iter::repeat_n((status, false), times));
    }

    /// Make each of the next `times` requests wait `hold` before it is
    /// answered, with its normal answer or with the failure queued for it.
    pub fn hold_next(&self, hold: Duration, times: usize) {
        let mut holds = self.inner.holds.lock();
        holds.extend(std::iter::repeat_n(hold, times));
    }

    /// Give `answer` to each of the next `times` object requests of `method`
    /// whose decoded key contains `key_contains`. Requests in between that do
    /// not match get their normal answer and use nothing up; a listing and a
    /// JSON API request never match.
    ///
    /// Of several rules a request matches, the one added first and not used up
    /// takes it. A request that takes a [`Self::fail_next`] failure is offered
    /// to no rule.
    pub fn script_next_matching(
        &self,
        method: &str,
        key_contains: &str,
        times: usize,
        answer: ScriptedAnswer,
    ) {
        self.inner.rules.lock().push(MatchRule {
            method: method.to_string(),
            key_contains: key_contains.to_string(),
            left: times,
            answer,
        });
    }

    /// Answer 409 to each of the next `times` object PUTs whose key contains
    /// `key_contains`, and store nothing: [`Self::script_next_matching`] with
    /// [`ScriptedAnswer::Fail`].
    pub fn conflict_next_creates(&self, key_contains: &str, times: usize) {
        self.script_next_matching("PUT", key_contains, times, ScriptedAnswer::Fail(409));
    }

    /// As [`Self::conflict_next_creates`], with 412: the answer of a name that
    /// is taken, for a name that holds no object.
    pub fn refuse_next_creates(&self, key_contains: &str, times: usize) {
        self.script_next_matching("PUT", key_contains, times, ScriptedAnswer::Fail(412));
    }

    /// Hold the next object request of `method` whose decoded key contains
    /// `key_contains` until the test releases it, and then serve it as usual,
    /// a scripted answer included. A PUT held here has stored nothing yet.
    pub fn hold_until_released(&self, method: &str, key_contains: &str) -> HeldRequest {
        let (arrived_tx, arrived) = watch::channel(false);
        let (release, released) = watch::channel(false);
        self.inner.gates.lock().push(Gate {
            method: method.to_string(),
            key_contains: key_contains.to_string(),
            arrived: arrived_tx,
            released,
        });
        HeldRequest { arrived, release }
    }

    /// How many requests have arrived and been held, by [`Self::hold_next`] or
    /// by a [`ScriptedAnswer::Hold`], those whose client left during the wait
    /// included.
    pub fn holds_fired(&self) -> u64 {
        self.inner.holds_fired.load(Ordering::Relaxed)
    }

    /// Set the clock every later response's `Date` reports.
    pub fn set_date_unix_secs(&self, secs: i64) {
        self.inner.date_secs.store(secs, Ordering::Relaxed);
    }

    /// The fake's clock in unix nanoseconds, as a `Date` header carries it
    /// (whole seconds).
    pub fn date_unix_ns(&self) -> i64 {
        self.inner
            .date_secs
            .load(Ordering::Relaxed)
            .saturating_mul(1_000_000_000)
    }

    /// The current generation of `key`, or `None` when it is absent.
    pub fn generation_of(&self, key: &str) -> Option<u64> {
        self.inner.objects.lock().get(key).map(|o| o.generation)
    }

    /// The current ETag of `key`, quotes included.
    pub fn etag_of(&self, key: &str) -> Option<String> {
        self.inner.objects.lock().get(key).map(|o| o.etag.clone())
    }

    /// The stored bytes of `key`.
    pub fn data_of(&self, key: &str) -> Option<Bytes> {
        self.inner.objects.lock().get(key).map(|o| o.data.clone())
    }

    /// Store `data` under `key` without a request, as another writer would.
    /// `key` is taken as is, so a key `GcsStore` refuses to address (a
    /// foreign writer's) can be planted for a listing to report.
    pub fn insert_object(&self, key: &str, data: impl Into<Bytes>) -> u64 {
        let object = self.inner.new_object(data.into());
        let generation = object.generation;
        self.inner.objects.lock().insert(key.to_string(), object);
        generation
    }

    /// Store `data` under `key` as a composite object of `component_count`
    /// components, without a request: no `md5Hash`, and an XML ETag of a
    /// dash followed by the JSON `etag`. The new generation.
    pub fn insert_composite(&self, key: &str, data: impl Into<Bytes>, component_count: u32) -> u64 {
        let mut object = self.inner.new_object(data.into());
        object.etag = format!("\"-{}\"", json_etag(object.generation));
        object.component_count = Some(component_count);
        object.md5 = false;
        let generation = object.generation;
        self.inner.objects.lock().insert(key.to_string(), object);
        generation
    }

    /// Patch `key`'s metadata without a request, as `objects.patch` would:
    /// the generation, the bytes and `timeCreated` stay, `metageneration`
    /// goes up by one and `updated` moves to the fake's clock. Whether `key`
    /// was present.
    pub fn patch_metadata(&self, key: &str) -> bool {
        let now = self.inner.date_secs.load(Ordering::Relaxed);
        let mut objects = self.inner.objects.lock();
        let Some(object) = objects.get_mut(key) else {
            return false;
        };
        object.metageneration += 1;
        object.updated_secs = now;
        true
    }

    /// Copy `source` to `destination` without a request, as `objects.copy`
    /// or `objects.rewrite` would: a new object under a new generation, with
    /// the source's bytes and ETag and its own creation time from the fake's
    /// clock. The new generation, or `None` when `source` is absent.
    pub fn copy_object(&self, source: &str, destination: &str) -> Option<u64> {
        let mut objects = self.inner.objects.lock();
        let from = objects.get(source)?.clone();
        let mut copy = self.inner.new_object(from.data);
        copy.etag = from.etag;
        copy.component_count = from.component_count;
        copy.md5 = from.md5;
        let generation = copy.generation;
        objects.insert(destination.to_string(), copy);
        Some(generation)
    }

    /// Have each of the next `times` JSON `objects.get` requests first
    /// rewrite its object, same bytes, under a new generation, as a writer
    /// racing a `head` would between its two requests.
    pub fn rewrite_before_next_json_gets(&self, times: u64) {
        let mut races = self.inner.races_before_get.lock();
        races.clear();
        races.extend((0..times).map(|_| JsonGetRace::Rewrite));
    }

    /// Have the first JSON `objects.get` after those
    /// [`FakeGcs::rewrite_before_next_json_gets`] queued first delete its
    /// object, as a deleter racing a `head` would between its two requests.
    pub fn delete_before_a_later_json_get(&self) {
        self.inner
            .races_before_get
            .lock()
            .push_back(JsonGetRace::Delete);
    }

    /// `key`'s `timeCreated` and `updated`, in unix seconds.
    pub fn times_of(&self, key: &str) -> Option<(i64, i64)> {
        self.inner
            .objects
            .lock()
            .get(key)
            .map(|o| (o.created_secs, o.updated_secs))
    }

    /// Remove `key` without a request. Whether it was present.
    pub fn remove_object(&self, key: &str) -> bool {
        self.inner.objects.lock().remove(key).is_some()
    }

    /// How many XML multipart uploads are open: initiated, and neither
    /// completed nor aborted.
    pub fn open_uploads(&self) -> usize {
        self.inner.uploads.lock().len()
    }

    /// The `nextPageToken` an objects.list response carries when its page
    /// ends at `last`, an object name or a common prefix.
    pub fn page_token_for(&self, last: &str) -> String {
        encode_token(last)
    }
}

/// Seeds the unaddressable keys the conformance suite plants, as another
/// writer would.
#[async_trait::async_trait]
impl ForeignKeySeeder for FakeGcs {
    async fn seed(&self, key: &str, data: Bytes) -> Result<(), StoreError> {
        self.insert_object(key, data);
        Ok(())
    }

    async fn remove(&self, key: &str) -> Result<(), StoreError> {
        self.remove_object(key);
        Ok(())
    }
}

impl Inner {
    fn new_object(&self, data: Bytes) -> StoredObject {
        let now = self.date_secs.load(Ordering::Relaxed);
        StoredObject {
            etag: format!("\"{}\"", hex(&md5(&data))),
            generation: self.next_generation.fetch_add(1, Ordering::Relaxed),
            created_secs: now,
            updated_secs: now,
            metageneration: 1,
            component_count: None,
            md5: true,
            data,
        }
    }

    async fn handle(&self, request: axum::extract::Request) -> Response {
        let (parts, body) = request.into_parts();
        let query = parts.uri.query().map(parse_query).unwrap_or_default();
        let path = parts.uri.path().to_string();
        let recorded = RecordedRequest {
            method: parts.method.to_string(),
            path: path.clone(),
            query: query.clone(),
            headers: parts
                .headers
                .iter()
                .map(|(n, v)| {
                    (
                        n.as_str().to_ascii_lowercase(),
                        String::from_utf8_lossy(v.as_bytes()).into_owned(),
                    )
                })
                .collect(),
        };
        let script = self.arrive(recorded);
        let body = axum::body::to_bytes(body, usize::MAX).await;
        if let Some(mut gate) = script.gate {
            // An error is the handle dropped, which releases too.
            let _ = gate.released.wait_for(|released| *released).await;
        }
        if let Some(hold) = script.hold {
            tokio::time::sleep(hold).await;
        }
        let failure = match script.matched {
            Some(ScriptedAnswer::Fail(status)) => Some((status, true)),
            Some(ScriptedAnswer::Hold(hold)) => {
                tokio::time::sleep(hold).await;
                None
            }
            Some(ScriptedAnswer::ServeThenFail(_)) | None => script.failure,
        };
        let mut response = match (failure, body) {
            (Some((status, with_code)), _) => scripted_failure(status, with_code),
            (None, Ok(body)) => self.route(&parts.method, &path, &query, &parts.headers, body),
            (None, Err(_)) => error(
                StatusCode::BAD_REQUEST,
                "InvalidArgument",
                "unreadable body",
            ),
        };
        if let Some(ScriptedAnswer::ServeThenFail(status)) = script.matched {
            response = scripted_failure(status, true);
        }
        if parts.method == Method::HEAD {
            *response.body_mut() = Body::empty();
        }
        set_header(
            response.headers_mut(),
            "date",
            imf_fixdate(self.date_secs.load(Ordering::Relaxed)),
        );
        response
    }

    /// Record `request` and take the failure, the hold and the rule scripted
    /// for it. All of it happens under one lock, so the scripts are taken in
    /// the order [`FakeGcs::requests`] reports.
    fn arrive(&self, request: RecordedRequest) -> Script {
        let mut requests = self.requests.lock();
        let failure = self.failures.lock().pop_front();
        let hold = self.holds.lock().pop_front();
        let matched = match failure {
            Some(_) => None,
            None => self.take_rule(&request),
        };
        let gate = self.take_gate(&request);
        requests.push(request);
        if let Some(gate) = &gate {
            gate.arrived.send_replace(true);
        }
        if hold.is_some() || matches!(matched, Some(ScriptedAnswer::Hold(_))) {
            self.holds_fired.fetch_add(1, Ordering::Relaxed);
        }
        Script {
            failure,
            hold,
            matched,
            gate,
        }
    }

    /// The decoded object key `request` is for, when it is an object request
    /// for the fake's bucket.
    fn object_key_of(&self, request: &RecordedRequest) -> Option<String> {
        let path = percent_decode(&request.path, false)?;
        let key = path
            .strip_prefix('/')?
            .strip_prefix(self.bucket.as_str())?
            .strip_prefix('/')?;
        Some(key.to_string())
    }

    fn take_gate(&self, request: &RecordedRequest) -> Option<Gate> {
        let key = self.object_key_of(request)?;
        let mut gates = self.gates.lock();
        let at = gates.iter().position(|gate| {
            gate.method.eq_ignore_ascii_case(&request.method)
                && key.contains(gate.key_contains.as_str())
        })?;
        Some(gates.remove(at))
    }

    fn take_rule(&self, request: &RecordedRequest) -> Option<ScriptedAnswer> {
        let key = self.object_key_of(request)?;
        let mut rules = self.rules.lock();
        let rule = rules.iter_mut().find(|rule| {
            rule.left > 0
                && rule.method.eq_ignore_ascii_case(&request.method)
                && key.contains(rule.key_contains.as_str())
        })?;
        rule.left -= 1;
        Some(rule.answer)
    }

    fn route(
        &self,
        method: &Method,
        path: &str,
        query: &[(String, String)],
        headers: &HeaderMap,
        body: Bytes,
    ) -> Response {
        if let Some(rest) = path.strip_prefix("/storage/v1/b/") {
            let (bucket, tail) = rest.split_once('/').unwrap_or((rest, ""));
            if percent_decode(bucket, false).as_deref() != Some(self.bucket.as_str()) {
                return json_error(
                    StatusCode::NOT_FOUND,
                    "The specified bucket does not exist.",
                );
            }
            return match (method, tail, tail.strip_prefix("o/")) {
                (&Method::GET, "o", _) => self.list(query),
                (&Method::GET, _, Some(raw)) => match percent_decode(raw, false) {
                    Some(name) => self.json_get(&name, query),
                    None => json_error(StatusCode::BAD_REQUEST, "bad object name"),
                },
                (&Method::DELETE, _, Some(raw)) => match percent_decode(raw, false) {
                    Some(name) => self.json_delete(&name),
                    None => json_error(StatusCode::BAD_REQUEST, "bad object name"),
                },
                _ => error(StatusCode::NOT_IMPLEMENTED, "NotImplemented", "method"),
            };
        }
        if let Some(rest) = path.strip_prefix("/upload/storage/v1/b/") {
            let (bucket, tail) = rest.split_once('/').unwrap_or((rest, ""));
            if percent_decode(bucket, false).as_deref() != Some(self.bucket.as_str()) {
                return json_error(
                    StatusCode::NOT_FOUND,
                    "The specified bucket does not exist.",
                );
            }
            if *method != Method::POST || tail != "o" {
                return error(StatusCode::NOT_IMPLEMENTED, "NotImplemented", "method");
            }
            return self.media_upload(query, body);
        }
        let rest = path.strip_prefix('/').unwrap_or(path);
        let (bucket, key) = match rest.split_once('/') {
            Some((bucket, key)) => (bucket, Some(key)),
            None => (rest, None),
        };
        if percent_decode(bucket, false).as_deref() != Some(self.bucket.as_str()) {
            return error(
                StatusCode::NOT_FOUND,
                "NoSuchBucket",
                "The specified bucket does not exist.",
            );
        }
        match key {
            None | Some("") => error(
                StatusCode::NOT_IMPLEMENTED,
                "NotImplemented",
                "bucket request",
            ),
            Some(raw) => {
                let Some(key) = percent_decode(raw, false) else {
                    return error(
                        StatusCode::BAD_REQUEST,
                        "InvalidArgument",
                        "bad object name",
                    );
                };
                let uploads = query_param(query, "uploads").is_some();
                match (method, query_param(query, "uploadId")) {
                    (&Method::POST, None) if uploads => self.initiate(&key),
                    (&Method::POST, Some(id)) => self.complete(&key, id, &body),
                    (&Method::PUT, Some(id)) => self.upload_part(&key, id, query, body),
                    (&Method::DELETE, Some(id)) => self.abort(&key, id),
                    (_, Some(_)) => error(StatusCode::NOT_IMPLEMENTED, "NotImplemented", "method"),
                    (&Method::PUT, None) => self.put(&key, headers, body),
                    (&Method::GET, None) => self.get(&key, query, headers, true),
                    (&Method::HEAD, None) => self.get(&key, query, headers, false),
                    (&Method::DELETE, None) => self.delete(&key),
                    _ => error(StatusCode::NOT_IMPLEMENTED, "NotImplemented", "method"),
                }
            }
        }
    }

    /// `POST /{bucket}/{key}?uploads`: opens an upload with no parts.
    fn initiate(&self, key: &str) -> Response {
        let id = format!(
            "fake-upload-{}",
            self.next_upload.fetch_add(1, Ordering::Relaxed)
        );
        self.uploads.lock().insert(
            id.clone(),
            Upload {
                key: key.to_string(),
                parts: BTreeMap::new(),
            },
        );
        let mut xml =
            String::from("<?xml version='1.0' encoding='UTF-8'?><InitiateMultipartUploadResult>");
        push_element(&mut xml, "Bucket", &self.bucket);
        push_element(&mut xml, "Key", key);
        push_element(&mut xml, "UploadId", &id);
        xml.push_str("</InitiateMultipartUploadResult>");
        xml_response(xml)
    }

    /// `PUT /{bucket}/{key}?partNumber=N&uploadId=X`: stores part `N`,
    /// replacing an earlier part with the same number, and answers its ETag.
    fn upload_part(
        &self,
        key: &str,
        id: &str,
        query: &[(String, String)],
        body: Bytes,
    ) -> Response {
        let number = match query_param(query, "partNumber").map(str::parse::<u32>) {
            Some(Ok(n)) if (1..=crate::MULTIPART_MAX_PARTS as u32).contains(&n) => n,
            _ => {
                return error(
                    StatusCode::BAD_REQUEST,
                    "InvalidArgument",
                    "partNumber must be an integer from 1 to 10000",
                );
            }
        };
        let mut uploads = self.uploads.lock();
        let Some(upload) = uploads.get_mut(id).filter(|u| u.key == key) else {
            return no_such_upload();
        };
        let digest = md5(&body);
        let etag = format!("\"{}\"", hex(&digest));
        upload.parts.insert(
            number,
            Part {
                etag: etag.clone(),
                md5: digest,
                data: body,
            },
        );
        let mut response = Response::new(Body::empty());
        set_header(response.headers_mut(), "etag", etag);
        response
    }

    /// `POST /{bucket}/{key}?uploadId=X` with a `CompleteMultipartUpload`
    /// body: publishes the listed parts as one object under a new generation.
    fn complete(&self, key: &str, id: &str, body: &[u8]) -> Response {
        let Some(listed) = parse_complete_body(body) else {
            return error(
                StatusCode::BAD_REQUEST,
                "MalformedXML",
                "The XML you provided was not well-formed.",
            );
        };
        let mut uploads = self.uploads.lock();
        let Some(upload) = uploads.get(id).filter(|u| u.key == key) else {
            return no_such_upload();
        };
        if listed.is_empty() || listed.windows(2).any(|w| w[0].0 >= w[1].0) {
            return error(
                StatusCode::BAD_REQUEST,
                "InvalidPartOrder",
                "The list of parts was not in ascending order.",
            );
        }
        let mut parts = Vec::with_capacity(listed.len());
        for (number, etag) in &listed {
            match upload.parts.get(number) {
                Some(part) if part.etag == *etag => parts.push(part),
                _ => {
                    return error(
                        StatusCode::BAD_REQUEST,
                        "NoSuchPart",
                        "One or more of the specified parts could not be found.",
                    );
                }
            }
        }
        let last = parts.len() - 1;
        if parts[..last]
            .iter()
            .any(|part| part.data.len() < crate::MULTIPART_MIN_PART_SIZE)
        {
            return error(
                StatusCode::BAD_REQUEST,
                "EntityTooSmall",
                "Your proposed upload is smaller than the minimum allowed object size.",
            );
        }
        let mut data = Vec::with_capacity(parts.iter().map(|p| p.data.len()).sum());
        let mut digests = Vec::with_capacity(parts.len() * 16);
        for part in &parts {
            data.extend_from_slice(&part.data);
            digests.extend_from_slice(&part.md5);
        }
        let count = parts.len();
        uploads.remove(id);
        drop(uploads);
        let mut object = self.new_object(Bytes::from(data));
        object.etag = format!("\"{}-{count}\"", hex(&md5(&digests)));
        object.md5 = false;
        let mut xml =
            String::from("<?xml version='1.0' encoding='UTF-8'?><CompleteMultipartUploadResult>");
        push_element(&mut xml, "Location", &format!("/{}/{key}", self.bucket));
        push_element(&mut xml, "Bucket", &self.bucket);
        push_element(&mut xml, "Key", key);
        push_element(&mut xml, "ETag", &object.etag);
        xml.push_str("</CompleteMultipartUploadResult>");
        let mut response = xml_response(xml);
        let headers = response.headers_mut();
        set_header(headers, "x-goog-generation", object.generation.to_string());
        set_header(headers, "x-goog-metageneration", "1".into());
        set_header(
            headers,
            "x-goog-stored-content-length",
            object.data.len().to_string(),
        );
        set_header(
            headers,
            "x-goog-hash",
            format!(
                "crc32c={}",
                STANDARD.encode(crc32c::crc32c(&object.data).to_be_bytes())
            ),
        );
        self.objects.lock().insert(key.to_string(), object);
        response
    }

    /// `DELETE /{bucket}/{key}?uploadId=X`: discards the upload and its parts.
    fn abort(&self, key: &str, id: &str) -> Response {
        let mut uploads = self.uploads.lock();
        if uploads.get(id).is_none_or(|u| u.key != key) {
            return no_such_upload();
        }
        uploads.remove(id);
        let mut response = Response::new(Body::empty());
        *response.status_mut() = StatusCode::NO_CONTENT;
        response
    }

    fn put(&self, key: &str, headers: &HeaderMap, body: Bytes) -> Response {
        let expected = match headers.get("x-goog-if-generation-match") {
            None => None,
            Some(value) => match value.to_str().ok().and_then(|v| v.parse::<u64>().ok()) {
                Some(generation) => Some(generation),
                None => {
                    return error(
                        StatusCode::BAD_REQUEST,
                        "InvalidArgument",
                        "x-goog-if-generation-match is not a generation",
                    );
                }
            },
        };
        let mut objects = self.objects.lock();
        if let Some(expected) = expected {
            let current = objects.get(key).map_or(0, |o| o.generation);
            if current != expected {
                return error(
                    StatusCode::PRECONDITION_FAILED,
                    "PreconditionFailed",
                    "At least one of the pre-conditions you specified did not hold.",
                );
            }
        }
        let object = self.new_object(body);
        let mut response = Response::new(Body::empty());
        object_headers(response.headers_mut(), &object, false);
        objects.insert(key.to_string(), object);
        response
    }

    fn get(
        &self,
        key: &str,
        query: &[(String, String)],
        headers: &HeaderMap,
        with_body: bool,
    ) -> Response {
        let Some(object) = self.objects.lock().get(key).cloned() else {
            return no_such_key();
        };
        if let Some(generation) = query_param(query, "generation")
            && generation.parse::<u64>().ok() != Some(object.generation)
        {
            return no_such_key();
        }
        if let Some(if_match) = headers.get("if-match")
            && if_match.as_bytes() != object.etag.as_bytes()
        {
            return error(
                StatusCode::PRECONDITION_FAILED,
                "PreconditionFailed",
                "At least one of the pre-conditions you specified did not hold.",
            );
        }
        let size = object.data.len() as u64;
        let range = if with_body {
            headers
                .get("range")
                .and_then(|v| v.to_str().ok())
                .and_then(parse_range)
        } else {
            None
        };
        let Some(range) = range else {
            let mut response = Response::new(Body::from(object.data.clone()));
            object_headers(response.headers_mut(), &object, true);
            return response;
        };
        let (first, last) = match range {
            ByteRange::From(start, end) if start < size && end.is_none_or(|end| end >= start) => {
                (start, end.map_or(size - 1, |end| end.min(size - 1)))
            }
            ByteRange::Suffix(n) if size > 0 && n > 0 => (size.saturating_sub(n), size - 1),
            _ => {
                return error(
                    StatusCode::RANGE_NOT_SATISFIABLE,
                    "InvalidRange",
                    "The requested range cannot be satisfied.",
                );
            }
        };
        // `first <= last < size`, so both fit in usize: the object is in memory.
        let piece = object.data.slice(first as usize..=last as usize);
        let mut response = Response::new(Body::from(piece.clone()));
        *response.status_mut() = StatusCode::PARTIAL_CONTENT;
        object_headers(response.headers_mut(), &object, false);
        let headers = response.headers_mut();
        set_header(headers, "content-length", piece.len().to_string());
        set_header(
            headers,
            "content-range",
            format!("bytes {first}-{last}/{size}"),
        );
        response
    }

    fn delete(&self, key: &str) -> Response {
        if self.objects.lock().remove(key).is_none() {
            return no_such_key();
        }
        let mut response = Response::new(Body::empty());
        *response.status_mut() = StatusCode::NO_CONTENT;
        response
    }

    fn json_delete(&self, name: &str) -> Response {
        if self.objects.lock().remove(name).is_none() {
            return json_error(StatusCode::NOT_FOUND, "No such object.");
        }
        let mut response = Response::new(Body::empty());
        *response.status_mut() = StatusCode::NO_CONTENT;
        response
    }

    /// `objects.get` for metadata: the resource, cut to a `fields` mask.
    fn json_get(&self, name: &str, query: &[(String, String)]) -> Response {
        let mask = match query_param(query, "fields").map(parse_mask) {
            None => None,
            Some(Some(mask)) => Some(mask),
            Some(None) => return json_error(StatusCode::BAD_REQUEST, "bad fields"),
        };
        let race = self.races_before_get.lock().pop_front();
        let object = {
            let mut objects = self.objects.lock();
            match race {
                Some(JsonGetRace::Rewrite) => {
                    if let Some(current) = objects.get(name) {
                        let mut replaced = self.new_object(current.data.clone());
                        replaced.etag = current.etag.clone();
                        replaced.component_count = current.component_count;
                        replaced.md5 = current.md5;
                        objects.insert(name.to_string(), replaced);
                    }
                }
                Some(JsonGetRace::Delete) => {
                    objects.remove(name);
                }
                None => {}
            }
            objects.get(name).cloned()
        };
        let Some(object) = object else {
            return json_error(StatusCode::NOT_FOUND, "No such object.");
        };
        if let Some(generation) = query_param(query, "generation")
            && generation.parse::<u64>().ok() != Some(object.generation)
        {
            return json_error(StatusCode::NOT_FOUND, "No such object.");
        }
        let mut resource = self.resource(name, &object);
        if let Some(mask) = &mask {
            apply_mask(&mut resource, mask);
        }
        json_response(StatusCode::OK, &resource)
    }

    fn media_upload(&self, query: &[(String, String)], body: Bytes) -> Response {
        if query_param(query, "uploadType") != Some("media") {
            return json_error(StatusCode::BAD_REQUEST, "bad uploadType");
        }
        let Some(name) = query_param(query, "name").filter(|name| !name.is_empty()) else {
            return json_error(StatusCode::BAD_REQUEST, "no object name");
        };
        let object = self.new_object(body);
        let resource = self.resource(name, &object);
        self.objects.lock().insert(name.to_string(), object);
        json_response(StatusCode::OK, &resource)
    }

    /// The JSON API's resource for `object` stored under `name`.
    fn resource(&self, name: &str, object: &StoredObject) -> serde_json::Value {
        let mut resource = serde_json::json!({
            "kind": "storage#object",
            "name": name,
            "bucket": self.bucket,
            "generation": object.generation.to_string(),
            "metageneration": object.metageneration.to_string(),
            "size": object.data.len().to_string(),
            "timeCreated": iso8601(object.created_secs),
            "updated": iso8601(object.updated_secs),
            "etag": json_etag(object.generation),
        });
        if let Some(count) = object.component_count {
            resource["componentCount"] = serde_json::json!(count);
        }
        if object.md5 {
            resource["md5Hash"] = serde_json::json!(STANDARD.encode(md5(&object.data)));
        }
        resource
    }

    fn list(&self, query: &[(String, String)]) -> Response {
        let mask = match query_param(query, "fields").map(parse_mask) {
            None => None,
            Some(Some(mask)) => Some(mask),
            Some(None) => return json_error(StatusCode::BAD_REQUEST, "bad fields"),
        };
        let prefix = query_param(query, "prefix").unwrap_or("");
        let delimiter = query_param(query, "delimiter").filter(|d| !d.is_empty());
        let start_offset = query_param(query, "startOffset");
        let max_results = match query_param(query, "maxResults").map(str::parse::<usize>) {
            None => MAX_RESULTS,
            Some(Ok(n)) if n > 0 => n.min(MAX_RESULTS),
            Some(_) => return json_error(StatusCode::BAD_REQUEST, "bad maxResults"),
        };
        let resume = match query_param(query, "pageToken") {
            Some(token) => match decode_token(token) {
                Some(resume) => Some(resume),
                None => return json_error(StatusCode::BAD_REQUEST, "bad pageToken"),
            },
            None => None,
        };

        enum Entry {
            Object(String, StoredObject),
            Prefix(String),
        }
        let mut entries: Vec<Entry> = Vec::new();
        {
            let objects = self.objects.lock();
            for (key, object) in objects.range(prefix.to_string()..) {
                if !key.starts_with(prefix) {
                    break;
                }
                if start_offset.is_some_and(|offset| key.as_str() < offset) {
                    continue;
                }
                if let Some(resume) = &resume {
                    // A token that is a rolled-up prefix skips the names under it.
                    let under_resume = delimiter.is_some_and(|d| resume.ends_with(d))
                        && key.starts_with(resume.as_str());
                    if key.as_str() <= resume.as_str() || under_resume {
                        continue;
                    }
                }
                let rolled_up = delimiter.and_then(|d| {
                    let rest = &key[prefix.len()..];
                    rest.find(d)
                        .map(|at| format!("{prefix}{}", &rest[..at + d.len()]))
                });
                match rolled_up {
                    Some(common) => {
                        if !matches!(entries.last(), Some(Entry::Prefix(last)) if *last == common) {
                            entries.push(Entry::Prefix(common));
                        }
                    }
                    None => entries.push(Entry::Object(key.clone(), object.clone())),
                }
            }
        }
        let more = entries.len() > max_results;
        entries.truncate(max_results);
        let mut items = Vec::new();
        let mut prefixes = Vec::new();
        for entry in &entries {
            match entry {
                Entry::Object(name, object) => items.push(self.resource(name, object)),
                Entry::Prefix(common) => prefixes.push(common.clone()),
            }
        }
        let mut body = serde_json::json!({ "kind": "storage#objects" });
        if !items.is_empty() {
            body["items"] = serde_json::Value::Array(items);
        }
        if !prefixes.is_empty() {
            body["prefixes"] = serde_json::json!(prefixes);
        }
        if more && let Some(last) = entries.last() {
            let resume = match last {
                Entry::Object(name, _) => name,
                Entry::Prefix(common) => common,
            };
            body["nextPageToken"] = serde_json::json!(encode_token(resume));
        }
        if let Some(mask) = &mask {
            apply_mask(&mut body, mask);
        }
        json_response(StatusCode::OK, &body)
    }
}

/// One field of a `fields` mask, with the mask its value is cut to.
#[derive(Debug)]
struct MaskField {
    name: String,
    sub: Option<Vec<MaskField>>,
}

/// `a,b(c,d),e`, or `None` when it does not parse.
fn parse_mask(text: &str) -> Option<Vec<MaskField>> {
    let mut rest = text;
    let mask = parse_mask_list(&mut rest)?;
    rest.is_empty().then_some(mask)
}

fn parse_mask_list(rest: &mut &str) -> Option<Vec<MaskField>> {
    let mut fields = Vec::new();
    loop {
        let end = rest
            .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))
            .unwrap_or(rest.len());
        if end == 0 {
            return None;
        }
        let name = rest[..end].to_string();
        *rest = &rest[end..];
        let sub = match rest.strip_prefix('(') {
            Some(after) => {
                *rest = after;
                let sub = parse_mask_list(rest)?;
                *rest = rest.strip_prefix(')')?;
                Some(sub)
            }
            None => None,
        };
        fields.push(MaskField { name, sub });
        match rest.strip_prefix(',') {
            Some(after) => *rest = after,
            None => return Some(fields),
        }
    }
}

/// Keep only the fields `mask` names, cutting an array's elements and an
/// object's value to the field's own mask.
fn apply_mask(value: &mut serde_json::Value, mask: &[MaskField]) {
    match value {
        serde_json::Value::Array(elements) => {
            for element in elements {
                apply_mask(element, mask);
            }
        }
        serde_json::Value::Object(map) => {
            map.retain(|key, _| mask.iter().any(|field| field.name == *key));
            for field in mask {
                if let (Some(sub), Some(inner)) = (&field.sub, map.get_mut(&field.name)) {
                    apply_mask(inner, sub);
                }
            }
        }
        _ => {}
    }
}

/// An `etag` in the JSON API's style, which is not the object's XML ETag.
fn json_etag(generation: u64) -> String {
    STANDARD.encode(format!("generation {generation}"))
}

fn json_response(status: StatusCode, body: &serde_json::Value) -> Response {
    let mut response = Response::new(Body::from(body.to_string()));
    *response.status_mut() = status;
    set_header(
        response.headers_mut(),
        "content-type",
        "application/json; charset=UTF-8".into(),
    );
    response
}

fn json_error(status: StatusCode, message: &str) -> Response {
    json_response(
        status,
        &serde_json::json!({ "error": { "code": status.as_u16(), "message": message } }),
    )
}

fn object_headers(headers: &mut HeaderMap, object: &StoredObject, with_length: bool) {
    set_header(headers, "etag", object.etag.clone());
    set_header(headers, "x-goog-generation", object.generation.to_string());
    set_header(
        headers,
        "x-goog-metageneration",
        object.metageneration.to_string(),
    );
    if let Some(count) = object.component_count {
        set_header(headers, "x-goog-component-count", count.to_string());
    }
    set_header(headers, "last-modified", imf_fixdate(object.updated_secs));
    set_header(headers, "content-type", "application/octet-stream".into());
    if with_length {
        set_header(headers, "content-length", object.data.len().to_string());
    }
}

fn set_header(headers: &mut HeaderMap, name: &'static str, value: String) {
    if let Ok(value) = HeaderValue::from_str(&value) {
        headers.insert(name, value);
    }
}

fn no_such_upload() -> Response {
    error(
        StatusCode::NOT_FOUND,
        "NoSuchUpload",
        "The requested upload was not found.",
    )
}

fn xml_response(xml: String) -> Response {
    let mut response = Response::new(Body::from(xml));
    set_header(
        response.headers_mut(),
        "content-type",
        "application/xml".into(),
    );
    response
}

/// The `(PartNumber, ETag)` pairs of a `CompleteMultipartUpload` body, in
/// document order, entities in the ETag resolved. `None` when it is not one.
fn parse_complete_body(body: &[u8]) -> Option<Vec<(u32, String)>> {
    let text = std::str::from_utf8(body).ok()?;
    let inner = text
        .split_once("<CompleteMultipartUpload")?
        .1
        .split_once('>')?
        .1
        .split_once("</CompleteMultipartUpload>")?
        .0;
    let mut parts = Vec::new();
    let mut rest = inner;
    while let Some((_, after)) = rest.split_once("<Part>") {
        let (part, tail) = after.split_once("</Part>")?;
        let number = element_text(part, "PartNumber")?.trim().parse().ok()?;
        let etag = quick_xml::escape::unescape(element_text(part, "ETag")?).ok()?;
        parts.push((number, etag.into_owned()));
        rest = tail;
    }
    Some(parts)
}

fn element_text<'a>(xml: &'a str, name: &str) -> Option<&'a str> {
    let open = format!("<{name}>");
    let close = format!("</{name}>");
    Some(xml.split_once(&open)?.1.split_once(&close)?.0)
}

fn no_such_key() -> Response {
    error(
        StatusCode::NOT_FOUND,
        "NoSuchKey",
        "The specified key does not exist.",
    )
}

/// The answer [`FakeGcs::fail_next`] and its variant queue.
fn scripted_failure(status: u16, with_code: bool) -> Response {
    let status = StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    if with_code {
        return error(status, failure_code(status), "scripted failure");
    }
    let mut response = Response::new(Body::empty());
    *response.status_mut() = status;
    response
}

fn failure_code(status: StatusCode) -> &'static str {
    match status.as_u16() {
        401 => "AuthenticationRequired",
        403 => "AccessDenied",
        404 => "NoSuchKey",
        412 => "PreconditionFailed",
        429 => "SlowDown",
        503 => "ServiceUnavailable",
        _ => "InternalError",
    }
}

fn error(status: StatusCode, code: &str, message: &str) -> Response {
    let mut xml = String::from("<?xml version='1.0' encoding='UTF-8'?><Error>");
    push_element(&mut xml, "Code", code);
    push_element(&mut xml, "Message", message);
    xml.push_str("</Error>");
    let mut response = Response::new(Body::from(xml));
    *response.status_mut() = status;
    set_header(
        response.headers_mut(),
        "content-type",
        "application/xml".into(),
    );
    response
}

fn push_element(xml: &mut String, name: &str, text: &str) {
    xml.push('<');
    xml.push_str(name);
    xml.push('>');
    for c in text.chars() {
        match c {
            '&' => xml.push_str("&amp;"),
            '<' => xml.push_str("&lt;"),
            '>' => xml.push_str("&gt;"),
            '"' => xml.push_str("&quot;"),
            '\'' => xml.push_str("&apos;"),
            c => xml.push(c),
        }
    }
    xml.push_str("</");
    xml.push_str(name);
    xml.push('>');
}

fn query_param<'a>(query: &'a [(String, String)], name: &str) -> Option<&'a str> {
    query
        .iter()
        .find(|(n, _)| n == name)
        .map(|(_, v)| v.as_str())
}

fn parse_query(query: &str) -> Vec<(String, String)> {
    query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            (
                percent_decode(name, true).unwrap_or_else(|| name.to_string()),
                percent_decode(value, true).unwrap_or_else(|| value.to_string()),
            )
        })
        .collect()
}

/// `%XX` decoded to its byte, and `+` to a space when `plus_is_space`. `None`
/// for a malformed escape or a result that is not UTF-8.
fn percent_decode(text: &str, plus_is_space: bool) -> Option<String> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' => {
                let high = bytes.get(i + 1).copied().and_then(hex_digit)?;
                let low = bytes.get(i + 2).copied().and_then(hex_digit)?;
                out.push(high << 4 | low);
                i += 3;
            }
            b'+' if plus_is_space => {
                out.push(b' ');
                i += 1;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8(out).ok()
}

fn hex_digit(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

pub(super) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn encode_token(marker: &str) -> String {
    format!("t{}", hex(marker.as_bytes()))
}

fn decode_token(token: &str) -> Option<String> {
    let digits = token.strip_prefix('t')?.as_bytes();
    if digits.len() % 2 != 0 {
        return None;
    }
    let bytes = digits
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| Some(hex_digit(pair[0])? << 4 | hex_digit(pair[1])?))
        .collect::<Option<Vec<u8>>>()?;
    String::from_utf8(bytes).ok()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ByteRange {
    /// `bytes=a-b` (inclusive) or `bytes=a-`.
    From(u64, Option<u64>),
    /// `bytes=-n`.
    Suffix(u64),
}

fn parse_range(value: &str) -> Option<ByteRange> {
    let spec = value.trim().strip_prefix("bytes=")?;
    let (first, last) = spec.split_once('-')?;
    if first.is_empty() {
        return Some(ByteRange::Suffix(last.parse().ok()?));
    }
    let first = first.parse().ok()?;
    if last.is_empty() {
        return Some(ByteRange::From(first, None));
    }
    Some(ByteRange::From(first, Some(last.parse().ok()?)))
}

/// Year, month and day of the civil date `days` after 1970-01-01 (Howard
/// Hinnant's `civil_from_days`).
fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

/// `secs` as an HTTP IMF-fixdate, `Sun, 06 Nov 1994 08:49:37 GMT`.
fn imf_fixdate(secs: i64) -> String {
    const WEEKDAYS: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
    const MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let days = secs.div_euclid(86_400);
    let of_day = secs.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    // 1970-01-01 was a Thursday.
    let weekday = WEEKDAYS[(days + 4).rem_euclid(7) as usize];
    let month = MONTHS[(month - 1) as usize];
    format!(
        "{weekday}, {day:02} {month} {year:04} {:02}:{:02}:{:02} GMT",
        of_day / 3600,
        of_day % 3600 / 60,
        of_day % 60
    )
}

/// `secs` as the JSON API writes `timeCreated` and `updated`,
/// `2026-09-21T14:13:20.000Z`.
fn iso8601(secs: i64) -> String {
    let days = secs.div_euclid(86_400);
    let of_day = secs.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.000Z",
        of_day / 3600,
        of_day % 3600 / 60,
        of_day % 60
    )
}

/// RFC 1321 MD5, for the ETag GCS gives a single-request upload.
pub(super) fn md5(data: &[u8]) -> [u8; 16] {
    const SHIFTS: [u32; 64] = [
        7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5,
        9, 14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10,
        15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
    ];
    const K: [u32; 64] = [
        0xd76a_a478,
        0xe8c7_b756,
        0x2420_70db,
        0xc1bd_ceee,
        0xf57c_0faf,
        0x4787_c62a,
        0xa830_4613,
        0xfd46_9501,
        0x6980_98d8,
        0x8b44_f7af,
        0xffff_5bb1,
        0x895c_d7be,
        0x6b90_1122,
        0xfd98_7193,
        0xa679_438e,
        0x49b4_0821,
        0xf61e_2562,
        0xc040_b340,
        0x265e_5a51,
        0xe9b6_c7aa,
        0xd62f_105d,
        0x0244_1453,
        0xd8a1_e681,
        0xe7d3_fbc8,
        0x21e1_cde6,
        0xc337_07d6,
        0xf4d5_0d87,
        0x455a_14ed,
        0xa9e3_e905,
        0xfcef_a3f8,
        0x676f_02d9,
        0x8d2a_4c8a,
        0xfffa_3942,
        0x8771_f681,
        0x6d9d_6122,
        0xfde5_380c,
        0xa4be_ea44,
        0x4bde_cfa9,
        0xf6bb_4b60,
        0xbebf_bc70,
        0x289b_7ec6,
        0xeaa1_27fa,
        0xd4ef_3085,
        0x0488_1d05,
        0xd9d4_d039,
        0xe6db_99e5,
        0x1fa2_7cf8,
        0xc4ac_5665,
        0xf429_2244,
        0x432a_ff97,
        0xab94_23a7,
        0xfc93_a039,
        0x655b_59c3,
        0x8f0c_cc92,
        0xffef_f47d,
        0x8584_5dd1,
        0x6fa8_7e4f,
        0xfe2c_e6e0,
        0xa301_4314,
        0x4e08_11a1,
        0xf753_7e82,
        0xbd3a_f235,
        0x2ad7_d2bb,
        0xeb86_d391,
    ];
    let mut state: [u32; 4] = [0x6745_2301, 0xefcd_ab89, 0x98ba_dcfe, 0x1032_5476];
    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut message = data.to_vec();
    message.push(0x80);
    while message.len() % 64 != 56 {
        message.push(0);
    }
    message.extend_from_slice(&bit_len.to_le_bytes());
    for block in message.as_chunks::<64>().0 {
        let mut words = [0u32; 16];
        for (word, bytes) in words.iter_mut().zip(block.as_chunks::<4>().0) {
            *word = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
        }
        let [mut a, mut b, mut c, mut d] = state;
        for i in 0..64 {
            let (f, g) = match i / 16 {
                0 => ((b & c) | (!b & d), i),
                1 => ((d & b) | (!d & c), (5 * i + 1) % 16),
                2 => (b ^ c ^ d, (3 * i + 5) % 16),
                _ => (c ^ (b | !d), (7 * i) % 16),
            };
            let f = f.wrapping_add(a).wrapping_add(K[i]).wrapping_add(words[g]);
            a = d;
            d = c;
            c = b;
            b = b.wrapping_add(f.rotate_left(SHIFTS[i]));
        }
        state[0] = state[0].wrapping_add(a);
        state[1] = state[1].wrapping_add(b);
        state[2] = state[2].wrapping_add(c);
        state[3] = state[3].wrapping_add(d);
    }
    let mut digest = [0u8; 16];
    for (out, word) in digest.as_chunks_mut::<4>().0.iter_mut().zip(state) {
        out.copy_from_slice(&word.to_le_bytes());
    }
    digest
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use crate::gcs::GcsStore;
    use crate::{GetRange, ObjectStoreBackend, PutOptions};

    /// The requests `fake` received for `key`, by method, in order.
    fn methods_for(fake: &FakeGcs, key: &str) -> Vec<String> {
        fake.requests()
            .into_iter()
            .filter(|r| r.is_object(fake.bucket(), key))
            .map(|r| r.method)
            .collect()
    }

    #[tokio::test]
    async fn a_matching_rule_passes_over_other_requests_and_is_used_up() {
        let fake = FakeGcs::start("b").await.expect("bind");
        let store = GcsStore::new(fake.config()).expect("store");
        let put = |key: &'static str| {
            store.put(
                key,
                Bytes::from_static(b"x"),
                PutOptions::create_if_absent(),
            )
        };

        fake.script_next_matching("PUT", "/l0/", 2, ScriptedAnswer::Fail(503));
        put("t/c/1").await.expect("another key");
        store
            .get("t/l0/1", GetRange::Full)
            .await
            .expect_err("absent");
        put("t/l0/1").await.expect("the third request is served");
        put("t/l0/2").await.expect("the rule is used up");
        fake.script_next_matching("GET", "/l0/", 1, ScriptedAnswer::Fail(403));
        store.list("t/l0/", None).await.expect("a listing");
        let read = store.get("t/l0/2", GetRange::Full).await;
        assert!(matches!(read, Err(StoreError::AccessDenied(_))), "{read:?}");
        assert_eq!(methods_for(&fake, "t/c/1"), ["PUT"]);
        assert_eq!(methods_for(&fake, "t/l0/1"), ["GET", "PUT", "PUT", "PUT"]);
        assert_eq!(methods_for(&fake, "t/l0/2"), ["PUT", "GET"]);

        // The write lands, its answer does not, and the store client's own
        // retry finds the object there.
        fake.script_next_matching("PUT", "/c/", 1, ScriptedAnswer::ServeThenFail(503));
        let lost = put("t/c/2").await;
        assert!(matches!(lost, Err(StoreError::AlreadyExists)), "{lost:?}");
        assert_eq!(methods_for(&fake, "t/c/2"), ["PUT", "PUT"]);
        assert_eq!(fake.data_of("t/c/2").as_deref(), Some(b"x".as_slice()));

        fake.script_next_matching(
            "PUT",
            "/l0/",
            1,
            ScriptedAnswer::Hold(Duration::from_secs(3600)),
        );
        put("t/c/3").await.expect("not held");
        assert_eq!(fake.holds_fired(), 0);
        tokio::select! {
            answer = put("t/l0/3") => panic!("answered while held: {answer:?}"),
            () = async {
                while fake.holds_fired() == 0 {
                    tokio::task::yield_now().await;
                }
            } => {}
        }
        assert_eq!(methods_for(&fake, "t/l0/3"), ["PUT"]);
        assert_eq!(fake.data_of("t/l0/3"), None);
    }

    /// The rule stays whole for the next match when a request takes a queued
    /// failure, and the rule added first goes first.
    #[tokio::test]
    async fn a_queued_failure_and_an_earlier_rule_go_before_a_rule() {
        let fake = FakeGcs::start("b").await.expect("bind");
        let store = GcsStore::new(fake.config()).expect("store");
        fake.fail_next(503, 1);
        fake.script_next_matching("GET", "k", 1, ScriptedAnswer::Fail(403));
        fake.script_next_matching("GET", "k", 1, ScriptedAnswer::Fail(404));
        let first = store.get("k", GetRange::Full).await;
        assert!(
            matches!(first, Err(StoreError::AccessDenied(_))),
            "{first:?}"
        );
        assert_eq!(methods_for(&fake, "k"), ["GET", "GET"]);
        let second = store.get("k", GetRange::Full).await;
        assert!(matches!(second, Err(StoreError::NotFound)), "{second:?}");
    }

    #[test]
    fn md5_matches_rfc_1321_vectors() {
        assert_eq!(hex(&md5(b"")), "d41d8cd98f00b204e9800998ecf8427e");
        assert_eq!(hex(&md5(b"abc")), "900150983cd24fb0d6963f7d28e17f72");
        assert_eq!(
            hex(&md5(
                b"12345678901234567890123456789012345678901234567890123456789012345678901234567890"
            )),
            "57edf4a22be3c955ac49da2e2107b67a"
        );
    }

    #[test]
    fn dates_format_as_http_and_xml_api_text() {
        assert_eq!(imf_fixdate(784_111_777), "Sun, 06 Nov 1994 08:49:37 GMT");
        assert_eq!(imf_fixdate(0), "Thu, 01 Jan 1970 00:00:00 GMT");
        assert_eq!(iso8601(1_790_000_000), "2026-09-21T14:13:20.000Z");
        assert_eq!(iso8601(951_782_400), "2000-02-29T00:00:00.000Z");
    }

    #[test]
    fn page_tokens_round_trip() {
        for marker in ["", "a/b", "dir/", "ünï"] {
            assert_eq!(decode_token(&encode_token(marker)).as_deref(), Some(marker));
        }
        assert_eq!(decode_token("x00"), None);
        assert_eq!(decode_token("t0"), None);
    }

    #[test]
    fn ranges_parse() {
        assert_eq!(parse_range("bytes=2-5"), Some(ByteRange::From(2, Some(5))));
        assert_eq!(parse_range("bytes=2-"), Some(ByteRange::From(2, None)));
        assert_eq!(parse_range("bytes=-3"), Some(ByteRange::Suffix(3)));
        assert_eq!(parse_range("items=1-2"), None);
    }

    /// The held PUT stores after its release and not before; a second request
    /// for the key is served meanwhile.
    #[tokio::test]
    async fn a_request_is_held_until_the_test_releases_it() {
        let fake = FakeGcs::start("b").await.expect("fake GCS starts");
        let store = Arc::new(GcsStore::new(fake.config()).expect("store builds"));
        let held = fake.hold_until_released("PUT", "held");
        assert!(!held.has_arrived());
        let put = tokio::spawn({
            let store = Arc::clone(&store);
            async move {
                store
                    .put(
                        "a/held",
                        Bytes::from_static(b"x"),
                        PutOptions::create_if_absent(),
                    )
                    .await
            }
        });
        held.arrived().await;
        assert!(held.has_arrived());
        assert_eq!(fake.data_of("a/held"), None, "held, so not stored");
        store
            .put(
                "a/held",
                Bytes::from_static(b"y"),
                PutOptions::create_if_absent(),
            )
            .await
            .expect("the hold is used up by the first");
        held.release();
        let err = put.await.expect("join").expect_err("the name is taken");
        assert!(matches!(err, StoreError::AlreadyExists), "{err:?}");
        assert_eq!(methods_for(&fake, "a/held"), ["PUT", "PUT"]);
    }

    #[tokio::test]
    async fn a_scripted_create_refusal_stores_nothing() {
        let fake = FakeGcs::start("b").await.expect("fake GCS starts");
        let store = GcsStore::new(fake.config()).expect("store builds");
        fake.conflict_next_creates("k1", 1);
        fake.refuse_next_creates("k2", 1);
        for key in ["k1", "k2"] {
            let err = store
                .put(
                    key,
                    Bytes::from_static(b"x"),
                    PutOptions::create_if_absent(),
                )
                .await
                .expect_err("refused");
            assert!(matches!(err, StoreError::AlreadyExists), "{err:?}");
            assert_eq!(fake.data_of(key), None);
            store
                .put(
                    key,
                    Bytes::from_static(b"x"),
                    PutOptions::create_if_absent(),
                )
                .await
                .expect("one refusal each");
        }
    }
}
