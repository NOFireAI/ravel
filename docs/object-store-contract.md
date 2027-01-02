# Object Store Contract

Rust trait: `ravel_object_store::ObjectStoreBackend`. All Ravel durability
arguments are made against THIS contract, never against a specific vendor.
Amended by ADR-0010 §12.

## Operations

```rust
#[async_trait]
pub trait ObjectStoreBackend: Send + Sync + 'static {
    /// Write a complete object.
    async fn put(&self, key: &str, data: Bytes, opts: PutOptions) -> Result<PutOutcome, StoreError>;
    /// Read whole object or a byte range. Suffix(n) = last n bytes, n > 0.
    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError>;
    /// As get, but reading the version the pin selects and only if that
    /// object still has the pinned ETag. The default implementation refuses
    /// with `Unsupported`, never falling back to an unconditional get.
    /// `PinnedRead` is the outcome plus the pin for the bytes served. See
    /// "Conditional reads" below.
    async fn get_pinned(&self, key: &str, range: GetRange, pin: &Pin)
        -> Result<PinnedRead, StoreError>;
    /// An unconditional get that also reports the pin for the bytes it read,
    /// for a first read taken before any pin exists. The default
    /// implementation reads through `get` and reports an ETag-only pin.
    async fn get_with_pin(&self, key: &str, range: GetRange)
        -> Result<PinnedRead, StoreError>;
    /// A HEAD returning the object's metadata and its pin. The default
    /// implementation reports an ETag-only pin; a versioned backend
    /// overrides it to fill in the version.
    async fn pin_of(&self, key: &str) -> Result<(ObjectMeta, Pin), StoreError>;
    /// Begin a multipart upload. Only backends reporting `multipart` provide
    /// it; the default implementation refuses. See "Multipart upload" below.
    async fn put_multipart<'a>(&'a self, key: &str)
        -> Result<Box<dyn MultipartUpload + 'a>, StoreError>;
    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError>;
    /// Paginated recursive prefix listing, lexicographic order.
    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError>;
    /// As list, but begins strictly after start_after in key order.
    async fn list_after(&self, prefix: &str, start_after: Option<&str>, page: Option<PageToken>)
        -> Result<ListPage, StoreError>;
    /// One-level listing: entries directly under prefix plus common sub-prefixes.
    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError>;
    /// The pages of list with the storage class of each object. By default it
    /// answers from list, with no class. See "Inventory listings" below.
    async fn list_objects(&self, prefix: &str, page: Option<PageToken>)
        -> Result<ObjectPage, StoreError>;
    /// Every stored version, the current ones included, one request per page.
    /// This listing and the next two refuse with `Unsupported` by default. See
    /// "Inventory listings" below.
    async fn list_versions(&self, prefix: &str, page: Option<PageToken>)
        -> Result<VersionPage, StoreError>;
    /// Multipart uploads neither completed nor aborted.
    async fn list_uploads(&self, prefix: &str, page: Option<PageToken>)
        -> Result<UploadPage, StoreError>;
    /// The stored parts of one such upload, summed per page.
    async fn list_upload_parts(&self, key: &str, upload_id: &str, page: Option<PageToken>)
        -> Result<UploadPartsPage, StoreError>;
    async fn delete(&self, key: &str) -> Result<(), StoreError>; // idempotent: NotFound => Ok
    fn capabilities(&self) -> Capabilities;
}

pub enum PutMode { Overwrite, CreateIfAbsent, CasVersion(Version) }
pub struct PutOptions { pub mode: PutMode, pub checksum: Option<UploadChecksum> }
pub enum UploadChecksum { Crc32c(u32) /* extend per backend */ }
pub enum GetRange { Full, Range(u64, u64) /* [start, end) */, Suffix(u64) }
pub struct Pin { pub etag: String, pub version: Option<String> }
pub struct PutOutcome { pub etag: Etag, pub version: Version }
pub struct GetOutcome { pub data: Bytes, pub etag: Etag, pub version: Version, pub total_size: u64 }
pub struct ObjectMeta { pub key: String, pub size: u64, pub etag: Etag, pub version: Version, pub last_modified_unix_ms: i64 }
pub struct ListPage { pub objects: Vec<ObjectMeta>, pub next: Option<PageToken>,
    pub unaddressable: Vec<UnaddressableKey> }
pub struct DelimitedList { pub objects: Vec<ObjectMeta>, pub common_prefixes: Vec<String>,
    pub unaddressable: Vec<UnaddressableKey>, pub unaddressable_prefixes: Vec<String> }
pub struct UnaddressableKey { pub key: String, pub addresses: String, pub size: u64, pub last_modified_unix_ms: i64 }
pub struct Unaddressable { pub count: u64, pub sample: Vec<UnaddressableKey> /* first 16 */ }
pub struct Listing { pub objects: Vec<ObjectMeta>, pub unaddressable: Unaddressable }

#[async_trait]
pub trait MultipartUpload: Send {
    /// Append one part. `checksum` is a local pre-flight (see below).
    async fn put_part(&mut self, data: Bytes, checksum: Option<UploadChecksum>) -> Result<(), StoreError>;
    /// Publish every part so far as one object, atomically.
    async fn complete(&mut self) -> Result<PutOutcome, StoreError>;
    /// Discard the upload; the object must not exist afterwards.
    async fn abort(&mut self) -> Result<(), StoreError>;
}
```

`Etag` is content identity (equality checks). `Version` is an opaque
precondition token for CAS: S3 etag, GCS generation, Azure etag. The two
coincide on S3 and Azure and differ on GCS; commit-protocol code uses only
`Version` for CAS and only `Etag` for content-identity assertions.

`StoreError` variants (exhaustive for callers' retry logic):
`NotFound`, `AlreadyExists`, `PreconditionFailed`, `AccessDenied`,
`ClockSkewed(msg)` (the store refused the request's signing time as too far
from its own clock), `Throttled { retry_after_ms }`, `Timeout`,
`Corrupted(msg)` (checksum or range mismatch), `InvalidRange(msg)`, `Transient(msg)`, `Permanent(msg)`,
`Unsupported { operation }` (the backend does not implement the operation at
all, so no argument and no retry can make it succeed, unlike `Permanent`,
which reports a request the backend understood and rejected), `ReadOnly {
operation, store }` (the store was opened read-only and the call would have
mutated it), `UnaddressableKey { key, addresses }` (the key is not
addressable, see "Addressable keys" below: a request for `key` would reach
the different key `addresses`, so the operation is refused before any
request is sent), and the three a paged listing drain raises on a backend that
breaks the listing contract: `ListRepeatedToken { prefix }`,
`ListPageCeiling { prefix, ceiling }` and `ListOrderViolation { prefix,
previous, offending }`.

Retry classification: `Throttled`, `Timeout`, `Transient` are retryable with
jittered exponential backoff. `AlreadyExists` on `CreateIfAbsent` is a
*protocol signal*, not an error to retry. `AccessDenied` is permanent and
alerts differently (misconfigured credentials or prefix policy).
`ClockSkewed` is the S3 adapter's 403 (or, outside its listing, 401) whose
error body names the code `RequestTimeTooSkewed`, read from the body by the
adapter's own S3 error-code parsing; an `AccessDenied` whose message merely
mentions that code stays `AccessDenied`. It is not retryable at runtime
(`is_retryable` is false), every caller whose control flow singles out
`AccessDenied` takes the same path for it (a caller that only words a grant
hint for `AccessDenied` reports it with its generic error text instead), and
`InstrumentedStore` counts it in the `AccessDenied` class. The one exception
is the server's startup store checks (`--startup-store-deadline`): there it
retries under the same deadline, backoff and per-attempt bound as a transient
error, because a host whose clock is still being stepped
by time sync is rejected by the store for the first seconds after boot, and
the refusal after the deadline names clock skew and time sync, not a missing
grant. A HEAD response has no body, so a skewed `head` or `pin_of` cannot be
told apart and stays `AccessDenied`. At startup, the retired-reader gate's
HEADs of `sys/compat` and `sys/tenancy` (the only startup reads that use
HEAD, sent only by a build that retires a reader) classify such an `AccessDenied` by one GET of the same key through the
same store: a `ClockSkewed` GET retries the HEAD as a clock-skew refusal under
the same deadline; any other outcome of the GET, success and `NotFound`
included, leaves the HEAD's `AccessDenied` to refuse at once. The GET only
classifies; the gate decides from the HEAD's result alone.
A 404 is not always `NotFound`. On the S3 adapter a 404 whose error body
names `NoSuchBucket` is `Permanent` on get, list, put, delete and multipart,
because a missing bucket is not a missing object and a delete must never
report it as an idempotent success; any other 404 is
`NotFound`, except a whole-request 404 on `delete`, which is described with
the per-key `DeleteObjects` codes under "Required bucket configuration". On
`ExternalStore`'s Azure arm a 404 whose body names `ContainerNotFound` is
`Permanent` on get and list, and its GCS arm, which `object_store` reaches
through the XML API, reads `NoSuchBucket` the same way; that store is
read-only, so it has no delete to cover. A HEAD response has no body on any
of these backends, so `head` and `pin_of` against a missing bucket or
container still read `NotFound`: telling the two apart would cost a second
request. `AzureStore` is the exception: Azure sends the error code as the
`x-ms-error-code` response header, HEAD included, so a 404
`ContainerNotFound` is `Permanent` on `AzureStore`'s `get`, `head`,
`pin_of`, `put`, `delete`, listings, and a multipart upload's `put_part` and
`complete`.
`PreconditionFailed`, `Unsupported`, `ReadOnly` and `UnaddressableKey` are
never retryable: a retry of a pinned read reads the same changed object, and
neither an unimplemented operation, a read-only store nor a key's encoding
changes between attempts. `InstrumentedStore` counts `UnaddressableKey` in
the `Permanent` class.

### Addressable keys (ADR-2637)

A key is *addressable* when `object_store::path::Path::from(key)` is `key`
itself (`is_addressable_key`). `Path::from` drops empty segments and
percent-encodes control characters, non-ASCII bytes, `.` and `..` segments,
and punctuation including `*`, `#`, `%` and `\`, so a request for any other
key reaches a different key: a write would land beside the intended one and
a delete would report success while the key stays. The empty key (the
bucket root) is addressable. Every key operation of every backend in this
crate (`get`, `get_pinned`, `get_with_pin`, `pin_of`, `head`, `put`,
`put_multipart`, `delete`, and the trait's default `get_pinned`) refuses an
unaddressable key with `UnaddressableKey` before doing anything else;
`S3Store` and `ExternalStore` do it in `path_of`, and `ExternalStore`'s
writes refuse an unaddressable key that way before they report `ReadOnly`.
`MemoryStore` refuses the same keys, and its test-support `insert_foreign`
plants one directly, standing in for a key another S3 client wrote.

### HTTP client timeouts (S3 adapter)

The `S3Store` adapter builds its `object_store` `AmazonS3` client on an
explicit `ClientOptions` (`S3HttpConfig`), so the request, connect, and
pool-idle timeouts are deliberate values this repo chose, not whatever the
dependency happens to default to. The `S3HttpConfig` doc comment carries the
per-value reasoning; the values (defaults, overridable via
`S3Store::with_http_config`) are:

| Value | Configured | Inherited default it replaces |
|---|---|---|
| Request timeout (connect → body complete) | 20 s | 30 s |
| Connect timeout (TCP + TLS) | 3 s | 5 s |
| Pool idle timeout | 30 s | ~90 s (reqwest, uncapped) |
| HTTP/2 keep-alive interval / ack timeout | 10 s / 10 s, while-idle on | disabled |

The request timeout bounds every request, whatever its size, and is set
conservatively at 20 s pending a tail-latency measurement to tighten it; a
timeout below the real tail turns a slow-but-succeeding request into a retry
storm. The HTTP/2 keep-alive knobs are set for
correctness but are inert under the client's HTTP/1.1 default (which we keep:
HTTP/2 is slower for bulk S3 transfers), so under HTTP/1.1 connection liveness
comes from the connect, request, and pool-idle timeouts.

**A whole-object read is split at a cap (ADR-5259 decision 2).**
`GetRange::Full` starts with one unranged GET (the only form an
endpoint answers with the stored checksum; see "Read-side checksum
verification"), reads its body up to the cap, and drops the rest of that
response unread; whatever remains is fetched as ranged requests of at most the
cap each. The cap is the setting `S3HttpConfig::max_whole_read_bytes`, 64 MiB
(67 108 864 bytes) by default (ADR-5259, Outcome); it is not derived from the
request timeout. `ravel-server` sets it with `--s3-max-whole-read-bytes`
(`RAVEL_S3_MAX_WHOLE_READ_BYTES`) and refuses at startup a value below 1 MiB,
zero included, or above the upper limit. The
upper limit is what the configured `request_timeout` less a 6 s
connect/TLS/first-byte allowance carries at 4.8 MB/s (38.4 Mbps): 67 200 000
bytes at the default 20 s<!-- pin: const:store.request_timeout -->, which admits 64 MiB. No `ravel-server` flag sets the
request timeout, so that is the limit there. The adapter clamps the setting to
the same two bounds (`S3HttpConfig::effective_max_whole_read_bytes`), the 1 MiB
floor winning where they cross. Two compile-time assertions in `s3.rs` check
the defaults against the default request timeout less the allowance: one 8 MiB
multipart part at 625 000 B/s (5 Mbps), and the default cap at 4.8 MB<!-- pin: const:store.whole_read_bytes_per_second -->/s.
A caller-supplied
`GetRange::Range` or `GetRange::Suffix` is passed through unsplit: the caller
sized that request itself.

Cost of the split, in requests and wire bytes as transferred, excluding
`object_store`'s internal per-request retries, which include the continuation
of a failed body described below:

| Object size | Requests | Wire bytes |
|---|---|---|
| 0 .. cap | 1, unranged | the object |
| above the cap | `ceil(size / cap)`: the unranged first, cut at the cap, then ranged ones up to 4 in flight (no more than the read's permits under a scheduled handle, below) | the object, plus one response header set per additional request, plus whatever the endpoint had already sent of the abandoned first body when its connection was dropped |

The ranges start where the cut first body stopped and partition the rest of the
object, so no byte is read twice. Dropping the unread remainder of the first
response closes its connection instead of returning it to the pool, which only
an object above the cap pays. No request is issued before the first GET to
learn the size, so a read of an object at or under the cap is exactly one
request. Every
request after the first carries the first's ETag as an `If-Match`, so an object
overwritten mid-read fails the read (retryable) rather than splicing two
versions together.

**A body that fails mid-read is continued by `object_store` (ADR-5259
decision 1).** The adapter sets no stall timeout (reqwest's `read_timeout` is
not set on its data-plane, listing or bucket control-plane client) and has no
resume of its own. It reads every GET body, of a whole-object read and of a
caller-sized range or suffix alike, through `object_store`'s body stream, and
the mechanism is that stream's `retry_stream` (`object_store` 0.14.1,
`src/client/get.rs`). When a body fails after its response headers, because
the connection was cut or because the body was still unfinished when the 20 s
request timeout ended, `object_store` re-requests the bytes not received with
one ranged GET from the first byte it does not have, and splices the response
on. The tests named below are in
`crates/ravel-object-store/tests/s3_http_faults.rs`.

- With the cap at 64 MiB, a whole read of a 40 MiB object whose body is cut
  after 20 971 520 bytes completes in exactly 2 requests, the second a ranged
  GET from byte 20 971 520, returns the object's bytes and is verified
  (`a_whole_read_whose_body_is_cut_is_continued_by_object_store_and_verified`).
  A body unfinished when the request timeout ends is continued the same way
  (`a_whole_read_unfinished_at_the_request_timeout_is_continued_and_verified`,
  at a 1 s request timeout, where the adapter's clamp puts the cap at its
  1 MiB floor).
- The continuation repeats the original request's options: the caller's pin,
  ETag and version id, on a pinned read
  (`a_caller_pinned_whole_read_is_continued_under_the_callers_pin`), the
  first response's ETag as `If-Match` on a ranged request of a split read
  (`a_split_read_continues_the_request_whose_body_was_cut`), and no
  `If-Match` on the first request of an unpinned read.
- `object_store` compares the continuation's ETag with the first response's.
  When they differ, because the object was overwritten mid-read, it drops the
  continuation and the read fails with the first body's error, `Transient`
  for a cut connection; no bytes of either version are returned. A pinned
  read's continuation is refused by the endpoint with a 412 instead, which
  `object_store` returns from inside the body stream as a generic error, so
  that read fails `Transient` as well and not `PreconditionFailed`; the same
  pinned read issued again fails `PreconditionFailed` on its first request
  (`a_continuation_answered_with_a_different_etag_fails_the_read`).
- Each continuation is one more HTTP request, counted by `attempts` and the
  request tally. It draws on `object_store`'s retry budget for the operation
  (`RetryConfig`, below), which it shares with that operation's request
  retries; the adapter adds no smaller limit, and a body cut three times
  running completes in four requests
  (`a_body_cut_three_times_is_continued_each_time`).
- A continued read of an object at or under the cap is verified like an
  uninterrupted one: the checksum the unranged first response carried is
  recomputed over the reassembled body, and a mismatch is `Corrupted`
  (`a_continued_whole_read_with_a_corrupt_tail_is_refused`). A split read is
  counted unverified, continued or not.

Through a scheduled `ClassedStore` handle (`--store-scheduling`), where one
permit stands for one request in flight, the handle's `get`, `get_pinned` and
`get_with_pin` take one permit. The size, and so the fan-out, is unknown until
the first response arrives, and most whole-object reads are that one request,
so no extra permit is taken up front. Once the first response shows ranged
requests remain, the read takes free permits of its class that admission
grants right now, without waiting and never ahead of a waiting foreground
acquire, until it holds one per remaining range or 4, whichever is fewer. It
keeps those permits until it returns and no more ranged requests in flight
than it holds
(`s3_http_faults::scheduled_large_get_keeps_requests_within_its_permits`). A
class with no spare permit fetches the ranges one at a time. A read that fits
in one response, and a caller-supplied range or suffix of any size, holds one
permit (`s3_http_faults::scheduled_small_and_ranged_gets_take_one_permit`).
The cost is that a split read's extra permits are only those free at that
moment: a read whose class has no free permit when its first response arrives
fetches every range one at a time, even if permits free up during it.

**Worst-case wall time for one logical operation.** `object_store` runs its
own internal retry loop (`RetryConfig`, unchanged: `max_retries = 10`,
`retry_timeout = 180 s`, jittered exponential backoff), stopping before it
*starts* a retry once 180 s have elapsed since the first attempt. What it
retries depends on the failure and the operation. A retryable status (5xx,
including `503 SlowDown`, and 429) is retried for every operation. A request
timeout is retried only for a request `object_store` treats as idempotent:
GET, HEAD, an `Overwrite` PUT and each multipart part PUT are; a conditional
PUT (`CreateIfAbsent` or `CasVersion`) is not, so a hung conditional PUT
surfaces `Timeout` after one 20 s request, and the caller's own retry loop
decides what happens next. A connection reset or broken pipe mid-request
(`object_store`'s `Interrupted` transport kind) follows the same rule as a
timeout: it is retried only for an idempotent request, so a create
(`CreateIfAbsent`) PUT whose reused keep-alive connection the server resets
surfaces `Transient` after one request, while an `Overwrite` PUT is retried
on a fresh connection. That `Transient` message now names the transport kind
and the OS-level cause (for example `Connection reset by peer (os error 104)`)
rather than the bare "error sending request" `object_store` and `reqwest`
print. The tests `create_put_reset_on_reused_connection_is_not_retried` and
`overwrite_put_reset_is_retried_on_a_new_connection` in
`crates/ravel-object-store/tests/s3_put_connection_reset.rs` pin this. Where
the loop does retry, the final in-flight
attempt still runs its full 20 s, so one logical operation can spend about
`retry_timeout + request_timeout` = 180 s + 20 s ≈ 200 s inside the adapter
before surfacing an error. The tests
`timed_out_conditional_put_is_not_retried_by_object_store` and
`timed_out_overwrite_put_and_get_are_retried_by_object_store` in
`crates/ravel-object-store/src/s3.rs` pin the per-operation split. Callers
bound this from above: every caller passes a deadline and the trait honors
cancellation by drop, so the query deadline (usually well under 180 s) is what
ends one operation in practice.

### Semantics adapters MUST honor

- Conditional-put failure maps by mode: under `CreateIfAbsent` a
  precondition failure surfaces as `AlreadyExists`; under `CasVersion` as
  `PreconditionFailed`. A conformance test asserts both against real S3
  and RustFS (the memory oracle alone cannot catch a uniform mapping).
- Concurrent conditional writes racing the same key may surface as a
  transient conflict; after retry the loser must land on
  `AlreadyExists`/`PreconditionFailed` per mode. A raced `CreateIfAbsent`
  is the load-bearing case: AWS PutObject documents a 409
  `ConditionalRequestConflict` that the client MUST retry, distinct from a
  genuine already-exists. The S3 adapter cannot see the HTTP status
  (`object_store` 0.14 maps every raw 409 to `AlreadyExists`, keeps the
  status in a crate-private type, and enables its own conflict retry only
  for the update / etag-match modes, never for create), so on
  `AlreadyExists` under `CreateIfAbsent` it issues one `HEAD` to
  disambiguate, and the HEAD's own outcome decides which of four ways the
  conflict resolves: key **present** stays `AlreadyExists` (a real
  collision, so the commit-path split-brain guard and the compaction
  vanished-part guard still fire); key **absent** becomes a retryable
  `Transient` naming a conditional-request conflict, which
  `StoreError::is_retryable` routes back into the caller's existing retry
  loop; the HEAD itself failing retryably (`Throttled`, `Timeout`,
  `Transient`) surfaces that error verbatim, because an inconclusive probe
  determined nothing about the key, and a caller that read it as
  `AlreadyExists` would stop retrying while nothing had been written; and
  the HEAD failing terminally (`AccessDenied`, `PreconditionFailed`,
  `Corrupted`, `InvalidRange`, `Permanent`) still resolves to
  `AlreadyExists`, since retrying the probe cannot change a terminal
  outcome. This cannot lose a genuine already-exists, only delay one: on
  the retry the idempotent create conflicts again, and once a HEAD finally
  succeeds a present key still yields `AlreadyExists`. The cost of an
  inconclusive probe is one extra round trip, never a wrong answer.
- Listing is paginated (S3 pages at 1000 keys). Cross-page guarantee: any
  key created before the first page request is returned; keys created
  during the scan may or may not appear; a key MAY appear more than once
  and callers MUST dedup by key. The RAW delivery sequence, across every
  page of one drain and counting repeats, is non-decreasing, and a repeat
  re-delivers the last key delivered, never an earlier one. That is what
  `MemoryStore::list`, `S3Store::list`, and S3 itself do, and the
  conformance suite's `LexicographicListingOrder` probe judges the raw
  sequence on exactly this rule: equal adjacent keys pass, a decrease
  fails qualification. So a caller draining every page dedups at constant
  memory by holding only the last key: an equal key is dropped, and a key
  strictly below it is an order violation, not a repeat, which the client
  rejects rather than reordering. The client also bounds the drain: a
  continuation token equal to the previous one is a spinning backend and
  the client fails rather than looping forever, and a token that keeps
  changing without ending is bounded by a page ceiling (`MAX_LIST_PAGES`,
  100 000 pages, 100 million keys at the 1000-key page size). One
  `S3Store` page can take several ListObjectsV2 responses (below). Only
  truncated responses carrying no key are charged to that page's ceiling
  of 16, counted in a row: a response carrying a key starts the count
  again. Each response carrying a key adds at least one, and ListObjectsV2
  may return fewer than `max-keys`, so a page takes at most `page_size` of
  those, each after at most 15 keyless ones, and a page left short of full
  takes up to 16 keyless ones after its last: at most `16 × page_size`
  responses. The request bound of one `S3Store` drain is the composed
  `MAX_LIST_PAGES` times that figure: 1.6 billion responses at the default
  page size of 1000<!-- pin: const:store.list_page_size -->, a bound a backend reaches only by returning one key
  per response after 15 keyless ones. `list_delimited` is one call that
  follows tokens to the end, bounded at `MAX_LIST_PAGES` responses.
- `list_after(prefix, start_after, page)` returns exactly the keys `list`
  would, minus every key `<= start_after`: each returned key compares
  strictly greater than `start_after`, in the same lexicographic order and
  under the same pagination and cross-page guarantee as `list`.
  `start_after == None` is identical to `list`. `start_after` need not name
  an existing key and is typically a prefix string that sorts before the
  first key the caller wants, letting the caller skip a whole key sub-range
  server-side rather than paging through and discarding it (S3
  `ListObjectsV2` `start-after`, exclusive; the memory oracle resumes its
  ordered map strictly after the marker). A `start_after` at or below the
  listed prefix excludes no key under it. Overriding the default (which
  lists from the prefix and drops `<= start_after` in the client) is a
  performance property only; the visible result set is identical.
- A listing classifies every key it finds and does not fail because of one
  (ADR-2637 decision 2), except on `ExternalStore`'s GCS and Azure arms
  (below). An addressable key is an
  `ObjectMeta` in `objects`; an unaddressable one goes to `unaddressable`
  as an `UnaddressableKey` carrying the raw key, the key a request for it
  would reach (`addresses`), its size and its `last_modified_unix_ms`, in
  listing order. Both count toward the page size, so a page of
  unaddressable keys still advances the listing. `MemoryStore` and
  `S3Store` resume after a page's raw last key, so neither lists a key
  twice and neither has an exception.
  `S3Store` lists with its own signed ListObjectsV2 GET, not through
  `object_store` (ADR-2637 decision 1). It sends the caller's prefix and
  `start-after` raw, asks for `encoding-type=url`, and decodes a response
  that echoes `EncodingType=url` (`+` is a space, `%XX` a byte); a
  response without `EncodingType` is read literally. A key that is not
  UTF-8 once decoded, or holds a `%` not followed by two hex digits, is
  reported in `unaddressable` under its still-encoded text, so the rest
  of the listing is returned. One `list` or `list_after` call is one page:
  it asks for at most 1000 keys per response and follows
  `NextContinuationToken` within the call until the page holds `page_size`
  keys or the listing ends, so a truncated response with no keys continues
  the page instead of ending it.
  A truncated response with no `NextContinuationToken` that leaves the page
  short is `Permanent` naming the prefix, a token equal to the one just
  sent is `ListRepeatedToken` (a response that fills the page is complete,
  and its token is never checked or sent), and a page's 16th keyless
  truncated response in a row ends it with `ListPageCeiling` instead of
  another request. Its `list_delimited` follows tokens only and
  never resumes from a key, since a common prefix can sort after a
  response's last key. An S3 grant read through `ExternalStore` lists
  through `S3Store`.
  `ExternalStore`'s GCS and Azure arms still list through `object_store`
  and resume through its `Path::from`, which re-encodes an unaddressable
  key, so their page token is the page's last addressable key: an
  unaddressable tail after it is listed and reported again on the next
  page. `drain_pages` drops only a repeat of the key it recorded last, so a
  tail of two or more such keys is counted twice there. On those arms a
  full page holding only unaddressable keys has no safe offset: its token
  is its raw last key, which still re-encodes, so the next page can skip
  keys (`p/a#b` resumes after `p/a%23b`, past `p/a$`), re-deliver them and
  fail `ListOrderViolation` (`p/é` resumes after `p/%C3%A9`, before
  `p/b`), or re-deliver the same page and fail `ListRepeatedToken` (`p/é1`
  and `p/é2` at a page size of 2). `object_store`'s listing also rejects a
  key holding a control character, so on those arms such a key fails the
  whole listing.
  `list_delimited` judges a common prefix by
  its stem, the prefix without its trailing `/`: `t/abc\u{1}/` is reported
  in `unaddressable_prefixes`, never in `common_prefixes`, and so is `/`
  alone, whose stem is empty. `drain_pages` returns the drain's
  `Unaddressable` (the count of every skipped key and a sample of the first
  16, deduplicated against the last skipped key the way objects are), also
  when the caller stops early, and `list_all_reporting` returns a `Listing`
  holding both; `list_all` keeps returning the objects alone. The adapter
  logs one warning per distinct skipped key per process, for up to 4096
  keys, and past that one listing in 1024 that skips a key not warned about
  still warns. `InstrumentedStore` counts every skipped key and common
  prefix (see "Instrumentation decorator").
- `list` and `head` report one object's `etag` identically, byte for byte,
  and report the same `size`. Quoting, casing and any weak-validator prefix
  are passed through verbatim from the backend rather than normalized, so an
  ETag read off a listing is spendable as a read precondition without a
  second `head`. A caller that records an identity from a listing and pins a
  later read to it depends on this; a test in `ravel-object-store`'s
  conformance module asserts the agreement on every subject it runs and then
  spends the listed ETag as a pin through `get_pinned`.
- `Suffix(0)` and zero-length `Range` are `InvalidRange`.
- `Range(start, end)` is half-open; the HTTP Range header is inclusive, so
  adapters emit `bytes=start-(end-1)`. Boundary conformance tests required
  (exact object/section/page ends).
- `last_modified` may have 1-second granularity. Never order commits by it;
  it exists for advisory age decisions (GC age checks, claim expiry) only.
  It is server-assigned, which is the whole point of the widening: it is the
  one time base every contender shares, so an advisory expiry judged against
  it needs no agreement between node clocks (ADR-1029 §1). "Advisory" is
  load-bearing here -- an age decision read from this field may be wrong
  under skew or granularity, so it may only cost duplicated work, never
  correctness.
- Maintenance planning reads `last_modified` too (ADR-4561). With the
  late-commit fence on, a compaction, a format migration or a raw-L0 erasure
  rewrite of a sealed bucket plans only from the commit records stamped
  before the bucket's cutoff `end(H) + max_flush_lifetime +
  clock_skew_allowance`, and waits until the store's clock (the
  `observed_store_time_ns` of a response read after the planning LIST) is 60
  s past that cutoff. A record stamped at or after the cutoff stays in place,
  served and kept; it is only left out of the plan. This use is advisory in
  the same sense: a wrong stamp defers a compaction, or reopens the race the
  fence closes, and never changes a query answer or deletes a write. A copy,
  replication or restore that re-stamps a sealed hour's commit records makes
  every one late, so maintenance plans nothing there until it runs with
  `--late-commit-fence off`.
- Which decisions read the stamp. From a listing: maintenance planning and
  the late-commit fence (`ravel-maintain`'s `read.rs` and `sweep.rs`), the
  late-write pass (`late_writes.rs`), the sweeps' age checks (`sweep.rs`,
  `ravel-pqtable`'s `sweep.rs`), the memo-snapshot staleness skip
  (`memo_snapshot.rs`), and the worker-set, query-worker and gateway-record reaps
  (`ravel-fleet`, `ravel-ingest`'s `reconcile.rs`), `ravel-cli maintain
  backlog`'s late-stamp classifier (`backlog.rs`), `ravel-cli commit
  reconstruct`, which writes a data object's stamp into the rebuilt commit
  record's `created_unix_ns` (`reconstruct.rs`), and the forged-manifest
  and stray-key listings an operator reads before a delete
  (`ravel-pqtable`'s `repair.rs`). From a `head`: fleet claim expiry
  (`ravel-fleet`'s `claim.rs`) and the instrumented build's
  abandoned-commit check (`ravel-ingest`'s `shard.rs`). Each assumes an
  object's stamp does not change after its write (ADR-4561, "Why this
  removes the partial cover": "a record's `LastModified` does not change
  after it is written"), so a backend reports the time the object's current
  version was written, not the time its metadata last changed. Azure is the
  exception: `AzureStore` reports the blob's `Last-Modified`, which Set Blob
  Metadata and Set Blob Properties also move, so a metadata-only change
  re-stamps the blob and every decision above then reads the later time.
  On a GCS
  bucket Ravel owns, `GcsStore` reports `timeCreated` (see the `GcsStore`
  paragraphs below), for listings and `head` alike. The read-only external
  store (`external.rs`, for a granted bucket Ravel does not own) reports
  `object_store`'s `last_modified`, which on GCS is the update time; none
  of the decisions above reads a stamp through it. A copy is still a new
  object with a new stamp on every backend: GCS's creation time is the copy's own and cannot
  recover the source's stamp (ADR-5060 decision 5.2), so the copy and
  restore rule above is unchanged.

### Conditional reads (ADR-2040 decision 1)

Every object Ravel writes is immutable, so an unconditional `get` of one is
already pinned by construction. A Parquet file Ravel did not write is not:
the operator granted a bucket and a key, and whoever owns that bucket may
overwrite the key at any time. `get_pinned(key, range, pin)` is the read for
that case. `Pin` carries the identity the catalog recorded when the object
was granted, and its two halves do different jobs:

- `etag` is a **precondition**. The store compares it against the object it
  is about to read and refuses the read when it does not match. On the wire
  it is `If-Match`.
- `version` is a **selector**. It names which version of the object to read,
  and the store reads that one. On the wire it is S3's `versionId`, GCS's
  `generation`, or Azure's `versionid`. It is `Some` only when the store
  issues a version id distinct from the ETag; a store without versioning
  reports none and the pin is then an ETag alone.

A pin carrying both selects the named version and applies `If-Match` to it.
Selecting is not a second precondition, and the difference shows in the
outcome: an ETag that does not match is a failed condition on an object that
is there, while a version the store does not have is an object that is not
there.

The precondition travels on the wire, not in the client, so a replaced
object costs one refused request rather than a transferred body that the
caller then has to reject.

A pinned read is pinned on *every* request it issues. `GetRange::Full`
against `S3Store` is one unranged request plus ranged ones for anything past
`max_whole_read_bytes` (see "Read-side checksum verification"), and the
caller's pin rides on all of them, the unranged first included: a read whose
first request dropped the pin would pay for a body from whatever version the
key holds now and only then compare. The continuation requests of an
*unpinned* whole-object read carry the first response's ETag as `If-Match`
and nothing else, never a version id. Two reasons. Ravel's own bucket is
versioned, and a GET carrying `versionId` needs `s3:GetObjectVersion`, which
the shipped IAM templates do not grant. And a version id would select the
first response's version, so an object overwritten mid-read would be
finished silently from the old version instead of failing the `If-Match`
and surfacing as the retryable `Transient` the unpinned read reports.

Outcomes, in the order they are decided:

| Object state | Result |
|---|---|
| No object at `key` | `NotFound`, never `PreconditionFailed` |
| `pin.version` is `Some` and that version is unknown or deleted | `NotFound` |
| The selected object's ETag differs from `pin.etag` | `PreconditionFailed` |
| The selected object matches | `PinnedRead`: the `GetOutcome` `get` would return, whose `etag` is the pinned one, plus the `Pin` identifying the bytes served |

Per backend, the same three rules:

| Backend | Version selector | Unknown or deleted version | ETag mismatch |
|---|---|---|---|
| `S3Store` | `versionId` query parameter | `NotFound` | `PreconditionFailed` |
| `GcsStore` | `generation` query parameter, ETag as `If-Match` | `NotFound` | `PreconditionFailed` |
| `AzureStore` | `versionid` query parameter, ETag as `If-Match`, on the HEAD and the GET of a suffix read alike | `NotFound` | `PreconditionFailed` |
| `ExternalStore` GCS | `generation` | `NotFound` | `PreconditionFailed` |
| `ExternalStore` Azure | `versionid` | `NotFound` | `PreconditionFailed` |
| `MemoryStore` | keeps only the current object, so any pinned version that is not the current one is gone | `NotFound` | `PreconditionFailed` |

A full read (`GetRange::Full`) is bounded differently per backend. `S3Store`,
and so the S3 kind of `ExternalStore`, splits it into requests of at most the
whole-read cap (`S3HttpConfig::max_whole_read_bytes`, 64 MiB by default, and
always the default for the S3 kind of `ExternalStore`, which is built with
`S3Store::new`). A request of it whose body is unfinished when the 20 s
request timeout ends is continued by `object_store` from the first byte not
received ("HTTP client timeouts (S3 adapter)").
`GcsStore`, `AzureStore` and the GCS and Azure kinds of `ExternalStore` issue
one unranged request and read its whole body, so on `GcsStore` a full read
has to finish inside `GcsConfig::request_timeout` (20 s by default), and on
`AzureStore` inside `AzureConfig::request_timeout` (also 20 s). A caller reading a
large GCS or Azure object in full must bound it with ranged reads itself. ADR-2040's Parquet reader is
specified to read by range (the footer, then column chunks), so it is not
meant to take the unsplit path.

The rows above assume the three real backends answer a well-formed but
absent version with a 404 and a failed `If-Match` with a 412; nothing in
this crate verifies that against a live endpoint. A malformed or foreign
version id can instead draw a 400, which `classify_generic` maps to a
retryable `Transient`, not `NotFound`. A pin built from store metadata
through `Pin::from_store` does not carry such an id. Both codes reach the rows above
through `map_get_error` (on `ExternalStore`'s GCS and Azure arms, through a
wrapper that first reads a `ContainerNotFound` body as `Permanent`), which
defers to `map_error_common` for everything but a 416: that maps
`object_store`'s `NotFound` to `StoreError::NotFound` (unless the 404 body
names `NoSuchBucket`, which is `Permanent`) and its `Precondition` to
`StoreError::PreconditionFailed`.

`MemoryStore` is the oracle for this, and it models the rule rather than the
storage: it does not retain superseded versions, so a pin naming one is
answered `NotFound`, which is what a real backend answers once that version
is deleted or expired. The conformance case
`an_old_version_is_not_found_while_an_old_etag_is_a_precondition_failure`
overwrites one object and spends two stale pins on it, the version pin and
the ETag-only pin, and asserts the two different answers.

The first row is a distinct answer, not a detail: a caller acts differently
on a grant target that vanished and one that changed. `PreconditionFailed`
here is not retryable, because a retry reads the same changed object; the
caller's recourse is to re-resolve the object's identity, not to try again.

A backend that cannot evaluate preconditions MUST refuse with `Unsupported`,
which is what the default trait implementation does. It does not fall back
to an unconditional `get`: silently dropping the precondition serves bytes
from a replaced file, which is the exact failure the method exists to
prevent. `MemoryStore`, `S3Store`, `GcsStore`, `AzureStore` and
`ExternalStore` implement it.

#### Learning the version of the bytes you read

`get_pinned` returns `PinnedRead`, which is the read outcome plus the `Pin`
identifying the bytes served, so a caller that has just read a Parquet
footer can record the identity of what it read without a second request.
`get_with_pin(key, range)` is the same thing for an unconditional first
read, which is what `CREATE EXTERNAL TABLE` does before any pin exists.
`pin_of(key)` is a HEAD that returns the object's metadata and its pin.

`ObjectMeta.version` is NOT that pin's version. It is the compare-and-swap
token a conditional write compares, which on S3 is the ETag. The two are
different values with different jobs, which is why the version is reported
through `Pin` and no field was added to `ObjectMeta`. On `GcsStore` both
happen to be the object's generation (ADR-3456 decision 1), but a caller
does not rely on that.

Every pin is built from store metadata through one constructor,
`Pin::from_store(etag, version)`, which drops a version equal to the ETag:
that is an unversioned store reporting its ETag twice, not a selector.
`S3Store::pin_of` fills the version from `object_store`'s `ObjectMeta`
(`None` on an unversioned bucket), the external GCS and Azure path does the
same, and the default implementations of `pin_of` and `get_with_pin` report
an ETag-only pin, so a backend on an unversioned store needs no override.

#### Which implementations forward these

`get_pinned`, `get_with_pin` and `pin_of` are forwarded, with the pin
intact, by every implementation in `ravel-object-store`:

| Implementation | How it forwards |
|---|---|
| `impl ObjectStoreBackend for Arc<T>` | straight delegation |
| `InstrumentedStore` | delegates, billing `get_pinned` and `get_with_pin` as one `StoreOp::Get` with their bytes and refused preconditions, and `pin_of` as one `StoreOp::Head` |
| `ClassedStore`'s per-class handle | delegates, taking a scheduler permit of the same class and billing the same ops |
| `FaultStore` | delegates, resolving `get_pinned` and `get_with_pin` against the same `Op::Get` rules and counters as `get`, and `pin_of` against `Op::Head` |
| `KmsRoutingStore` | delegates all three to the default store, like every other read: reads never select a KMS key |
| `ExternalStore` | delegates to `S3Store` on the S3 arm and to the `object_store` generic path on the GCS and Azure arms |

`InstrumentedStore` and the scheduled handle bill a pinned read as a GET
because it is one GET on the wire, and a caller's GET count must not depend
on which read path it took.

Wrappers OUTSIDE this crate do not forward them: `ravel-server`'s
`SharedKmsStore`, `ravel-sim`'s store, and the `ravel-bench` wrappers
implement the trait without overriding any of the three, so each falls
through to the default implementation. `get_pinned` there is `Unsupported`,
and `pin_of` and `get_with_pin` report an ETag-only pin from the wrapper's
own `head`/`get`. That is a deliberate consequence of failing closed rather
than an oversight: a pinned read through a wrapper that has not been
qualified refuses instead of silently dropping the pin. An external table
read must not be routed through one.

`ScriptedFault::FailedPrecondition` is the one fault kind that applies to
`get_pinned` and not to `get`, and it is scriptable only, never generated in
random mode.

`external::probe::probe_preconditions` is how a candidate store is qualified
for this before any grant relies on it (see "Read-only external stores"
below).

### Inventory listings (ADR-5559 decision 6)

`list_versions`, `list_uploads` and `list_upload_parts` answer how many bytes a
bucket holds beyond its current objects, and `list_objects` in what storage class
the current objects are. `ravel-cli store inventory` is their only caller. No
commit, read or delete path uses them.

`list_objects` sends the requests of `list` and pages as it does. It differs from
the other three, which the list below is about:

- Each object has the storage class that the response gives it, or none.
- The objects that no operation can address are among the others, in key order.
- The default implementation answers from `list`, with no storage class.
  `S3Store` overrides it, and the wrappers that forward the other three forward
  it. Under a wrapper that does not, the classes are missing and nothing else.

For `list_versions`, `list_uploads` and `list_upload_parts`:

- The default implementation refuses with `Unsupported`. A caller reports the
  figure as unknown, which differs from zero: the bucket may hold versions that
  the backend does not list.
- One call is one page. The caller follows `next` until it is `None`. An entry,
  a delete marker included, can repeat at a page boundary, and the caller drops
  the repeat.
- Entries come in the order of the store's response, and the adapter neither
  sorts nor checks it. S3 documents key order for both listings, with the newest
  version of a key first and the uploads of a key by start time.
  `list_upload_parts` returns sums, which have no order.
- The three are reads. A call that is cancelled leaves nothing behind in the
  store, and the caller can send it again with the same page token.
- `list_versions` returns delete markers apart from the versions.
  `list_upload_parts` returns `NotFound` when the upload was completed or
  aborted since it was listed.
- `S3Store` implements them with signed `ListObjectVersions`,
  `ListMultipartUploads` and `ListParts` requests. A 501 response, or the error
  code `NotImplemented` or `MethodNotAllowed`, is `Unsupported` and is not
  retried. A truncated response without its next markers is an error, never the
  end of the listing.
- `MemoryStore`, `GcsStore`, `AzureStore` and `ExternalStore` keep the default.
- `TaggedStore`, `InstrumentedStore`, the scheduler's handles,
  `KmsRoutingStore`, `FaultStore` and `Arc` forward them.
- A wrapper that does not forward them answers `Unsupported`, whatever it wraps.
  Outside tests, those are `SharedKmsStore` and `LastErrorStore` in
  `ravel-server`, `CostedStore` and `ResolveStore` in `ravel-sql`,
  `ScratchMeter` and `StoreProxy` in `ravel-maintain`, `ShiftedObservationStore`
  in `ravel-cli load`, and the measuring and simulation wrappers of
  `ravel-bench`, `ravel-sim` and `ravel-agents-sim`. `SharedKmsStore` is part of
  the server's store when per-tenant KMS keys are configured, so the server's
  handle then refuses on S3 too. `store inventory` builds its own store and
  passes through none of them.
- The metrics count each call as one `list` under the task of the handle. AWS
  bills the three requests in the tier of LIST, with PUT, COPY and POST, so they
  are priced with the listings.

## Mandatory capabilities (production)

Every mode requires these; production startup fails if any is false.

| Capability | Flag | Used by |
|---|---|---|
| Create + read-after-write consistency | consistent_read | commit visibility |
| List-after-write consistency | consistent_list | commit discovery |
| `CreateIfAbsent` conditional put | create_if_absent | commit records, data objects |
| Version CAS put | cas_version | catalog HEAD pointers |
| Byte-range + suffix reads | suffix_range | footer-first segment reads |
| Paginated prefix listing | prefix_list | discovery, GC |

Each row is a `Capabilities` flag, and the set is exactly
`Capabilities::mandatory()`; `ravel_server::store::check_capabilities`
enforces it before the backend is used. Optional: batch delete, lifecycle
expiration, SSE/KMS headers.

### Mode-conditional capabilities

| Capability | Flag | Required by |
|---|---|---|
| Multipart upload | multipart | A process that runs the maintenance loop: `--mode maintain`, and `--mode all` without `--disable-maintenance` (forward-looking, see below) |

`multipart` is not in `Capabilities::mandatory()`;
`required_capabilities_for(runs_maintenance)` adds it when the process runs
the maintenance loop (`Cli::runs_maintenance`), and no other process
requires it.
Today `ravel-maintain` writes its compaction outputs as single-PUT
content-addressed objects (`crates/ravel-maintain/src/build.rs`, a module of
the crate and not a cargo build script, is where that `put` is issued). The
explicit `put_multipart` path itself is exercised end-to-end regardless of
who calls it: `ClassedStore` schedules each part by its handle's class
permit like any other op
(`scheduling::tests::a_multipart_part_waits_for_a_permit_of_its_class`), and
`s3::tests::multipart_parts_carry_checksums_under_integrity` proves every
part carries a server-verified checksum, not only the first, under
`upload_integrity`. The requirement stands so that compaction
can stream large L1/L2 segments as multipart uploads once it is written to
use them; `MemoryStore`, `S3Store` and `GcsStore` all report `multipart: true`
and implement the sequence, so a maintaining process starts against the memory
oracle, against any S3-compatible endpoint and against a GCS bucket
regardless of whether a caller exercises the path. `AzureStore` reports
`multipart: true` and implements the sequence too (ADR-4158 D1); no shipped
binary builds one yet. (`S3Store::put` does take an internal multipart
path above its threshold, but that is a size-driven implementation detail of
`put`, not a caller reaching for `put_multipart`; see "When `put()` uses it"
below.)

### Multipart upload

`ObjectStoreBackend::put_multipart(key)` returns a `MultipartUpload` handle: a
sequence of `put_part` calls followed by exactly one `complete` or `abort`. The
flag and the method must agree: a backend reporting `multipart: false` MUST
refuse `put_multipart` with `Permanent`, which is what the default trait
implementation does, and the contract suite asserts both directions.

**Part bounds.** Enforced locally by every backend, at the call that violates
them, rather than deferred to the server's `CompleteMultipartUpload`:

| Rule | Value | Constant |
|---|---|---|
| Minimum size, any part but the last | 5 MiB | `MULTIPART_MIN_PART_SIZE` |
| Minimum size, last part | 1 byte (no part may be empty) | n/a |
| Maximum parts per upload | 10 000 | `MULTIPART_MAX_PARTS` |

These are S3's own limits. A short part is legal while it is the last one, so
it is the *next* `put_part` that fails, naming the part that became non-final.
A `complete` with zero parts fails. Every one of these failures is
`StoreError::Permanent` (caller misuse, never retryable) and leaves no object.

**Ordering.** Parts are ordered by the sequence of `put_part` calls, not by the
order they finish; an implementation may upload them concurrently.

**Visibility and abort.** Nothing is readable at `key` until `complete`
returns `Ok`; an incomplete, aborted, dropped, or crashed upload never becomes
a visible object, not even a truncated one (S3's own multipart guarantee, and
the reason compaction's crash story degrades to wasted work rather than corrupt
state). `abort` releases the uploaded parts. It is best effort against the
server but final for the handle: an upload S3 never heard the abort for leaves
orphaned parts, which are billed until a bucket lifecycle rule reaps them, and
never a readable object. **A bucket that Ravel writes multipart uploads to MUST
configure `AbortIncompleteMultipartUpload`**, with a cleanup period of 7 days or
less. This is not a recommendation: a failed abort or a future dropped
mid-upload can leave billable parts indefinitely, and nothing in Ravel reaps
them, so the lifecycle rule is the only mechanism that bounds the cost. Because `put()`'s
above-threshold multipart path aborts best effort and discards the result
(it never retries or blocks on the abort), that failure is otherwise silent:
`S3Store::multipart_abort_failures` counts aborts whose request returned an
error, and `S3Store::multipart_uploads_unreaped` counts multipart uploads that
ended without a successful abort for any reason (a failed abort, or a future
dropped mid-upload with its abort unresolved). Note the two do not partition
cleanly: if the future is cancelled while `upload.abort().await` is still
pending, the guard increments `multipart_uploads_unreaped` while
`multipart_abort_failures` does not, even though an abort request WAS attempted
and may well have been applied server-side. So the difference between them
counts "no confirmed abort outcome", which includes both "no abort was issued"
and "an abort was issued and its result is unknown".

Both counters cover only uploads that reached the point where the guard is
armed. `put_via_multipart` arms `UnreapedGuard` *after*
`put_multipart(&path).await` returns, so if `CreateMultipartUpload` is accepted
server-side and the future is cancelled before its response arrives, an open
upload exists that neither counter ever sees. That window is bounded by the
lifecycle rule and by nothing else, which is a further reason the rule is
required rather than advisory.

Read both as **outcomes that were not confirmed**, not as a count of billable
orphans. An abort can return an error after S3 has already applied the
operation, and in particular an abort issued after an ambiguous `complete()`
error can fail precisely *because the upload already completed*, leaving a
visible object and nothing to reap, while both counters rise. So a non-zero
value means "reconcile against S3's own list of open uploads", not "this many
orphans exist". Both read a
process-local `AtomicU64` on the `S3Store`; a hard process crash increments
neither, so that case stays inferable only from S3's own list of open uploads.

**Retry and failure.** Nothing retries internally beyond what `object_store`'s
client already does per request. `S3Store`'s listing sends its own
ListObjectsV2 requests (ADR-2637 decision 1) and retries each one with the
figures of `object_store`'s default `RetryConfig`: at most 10 <!-- pin-allow: not a default of this system: the object_store crate --> retries within
180 seconds, with decorrelated-jitter backoff starting at 100 ms and capped at
15 s. It retries a 5xx, 429 or 408 status and a connect, request, timeout or
interrupted transport failure, and never a 403 (a 403 `RequestTimeTooSkewed`
included: it is `ClockSkewed`, and only a startup check retries that, as a whole
call), a 3xx or another 4xx. A
`put_part` that still fails *poisons the
handle*: the first failure surfaces the classified `StoreError` a `put` would
(so the original cause stays visible), but the handle is now dead, and every
later `put_part` and `complete` fails with a non-retryable `Permanent` error.
The documented recovery is to `abort` and restart the whole upload, never to
retry the part. This is not a Ravel policy choice but what `object_store`'s S3
upload permits: `S3MultiPartUpload::put_part` fixes the part's index
synchronously at call time and `complete` errors unless it holds exactly that
many parts, so a retried part lands at a *new* index and the hole the failed
part left can never be filled (retrying it would live-lock). A
part-sequence violation (an empty part, or a non-final part below the minimum)
poisons the handle the same way: a later `complete` errors rather
than publishing a truncated object. A checksum mismatch is the one *recoverable*
rejection: it does not poison, so the caller may re-send the same bytes with the
correct checksum. `complete` and `abort` consume the handle logically; a second
call on the same handle fails with `Permanent` rather than re-issuing a request
against a spent upload id. `abort` stays callable on a poisoned handle, so the
caller can still release the uploaded parts.

**Write mode.** `complete` publishes unconditionally, exactly like
`PutMode::Overwrite`. There is no multipart `CreateIfAbsent` or `CasVersion`:
`object_store` 0.14's `PutMultipartOptions` carries tags, attributes, and
extensions, with no `PutMode`, so no precondition can ride on
`CompleteMultipartUpload`. Callers needing create-once semantics must write
keys that are unique by construction; Ravel's data objects and compaction
parts are content-addressed, so they are.

**When `put()` uses it.** `S3Store::put` switches from one PUT to a multipart
upload above `s3::MULTIPART_THRESHOLD` (16 MiB), cutting the payload into
`s3::MULTIPART_PART_SIZE` (8 MiB) parts with at most 4 in flight. The
threshold is two whole parts, so the multipart path never produces a
degenerate single-part upload, and every part but the last is exactly 8 MiB:
uniform non-final part sizes, which the strictest S3-compatible backends (R2)
require. 8 MiB parts keep the 10 000-part ceiling at 80 GiB, far above any
object Ravel writes. The switch is invisible to callers: same `PutOutcome`,
same bytes back. It applies to `Overwrite` only; a `CreateIfAbsent` or
`CasVersion` put stays on the single-PUT path at every size (bounded by S3's
5 GiB single-request limit) rather than silently dropping its precondition.
`MemoryStore::put` has no threshold: there is no transport to chunk.
Through a scheduled `ClassedStore` handle (`--store-scheduling`), one permit
stands for one request in flight, so the handle's `put` takes one permit plus
whatever free permits of its class it can take without waiting, up to the
store's fan-out for the payload (`s3::put_fan_out`: up to 4 for an `Overwrite`
above the threshold, otherwise 1), and the multipart path keeps no more parts
in flight than the permits held. A class with no spare permit uploads the
parts one at a time
(`s3_http_faults::scheduled_large_put_keeps_requests_within_its_permits`).
The fan-out is read from the inner store's `upload_checksum` capability: a
store declaring it (`S3Store` with upload integrity on, which sends every put
as one PUT, and `MemoryStore`) gets one permit per put at every size
(`s3_http_faults::scheduled_large_put_with_integrity_takes_one_permit`).

**Checksum coverage.** `put_part`'s optional `UploadChecksum` is verified
per part, before the part is sent, with exactly the reach `PutOptions::checksum`
has on the same backend: a real check on `MemoryStore`, a local pre-flight
against the caller's buffer on `S3Store` (see "Upload checksums": the
caller's CRC32C value itself cannot be put on the wire through `object_store`
0.14). That is separate from the server-verified checksum `upload_integrity`
selects, which this path already sends whenever integrity is on, because the
algorithm is set for the whole client: `object_store` 0.14.1's
`create_multipart` sends `x-amz-checksum-algorithm`, and each `put_part` goes
through `PutRequest::with_payload`, which attaches that part's
`x-amz-checksum-crc64nvme` or `x-amz-checksum-sha256` --- proven on the wire,
part by part (not only the first), by
`s3::tests::multipart_parts_carry_checksums_under_integrity` against a fake
endpoint. Whether `CompleteMultipartUpload`'s body then carries a per-part
checksum is not this client's choice: `object_store` reads each part's
checksum off `UploadPart`'s *response* headers, not off what it sent, so the
Complete body carries one only when the endpoint's `UploadPart` response
echoes the same header back; the same test confirms this against a fake
endpoint that does. It sends no `x-amz-checksum-type`, so what the endpoint
records for the completed object is its default type for the algorithm (on
AWS, a full-object checksum for CRC64-NVME and a composite one for
SHA-256). `put()` does not route large overwrites here under integrity yet
(see "Upload checksums"): sending the part checksums is now proven, but
server-side verification of them still waits on a real-endpoint check.
A mismatch fails that
`put_part` with `Corrupted`, does not count as a part, and leaves the upload
open, so the caller may re-send the same bytes with a correct checksum. There
is **no caller-supplied whole-object checksum** for a multipart upload: `complete` takes no
checksum argument, and the object never exists as one buffer to digest. Ravel's
integrity guarantee for these objects is therefore read-time only, from the
footer/section/page crc32c hierarchy (docs/segment-format.md), same as for any
other object.

**Observability and faults.** `InstrumentedStore` passes `put_multipart`
through with no `calls`: a multipart upload is a handle, not a call, and no
`StoreOp` describes its parts. Its HTTP requests are `put` attempts, which the
adapter's connector records. `put()`'s own above-threshold multipart path is
counted, as one `put`, because that is what the caller invoked. `FaultStore` carries no
scripted (`Rule`/`Sequence`) fault on a multipart part, but part completions
are hold sites for its test-only completion-ordering gate (ADR-0059 decision
5): `complete()` can hold each submitted part until a `GateHandle` releases it,
so a test can drive parts completing out of submission order and confirm the
assembled object stays byte-correct. The scripted-fault gap is an
observability/testing gap, not a correctness one, and no production path
depends on part completion order.

### Upload checksums (on by default in the server, never startup-gating)

`upload_checksum` is a `Capabilities` flag, but it is NOT mandatory and no
mode may require it. When a backend reports `upload_checksum: true`, it
guarantees a write is verified against corruption between the caller and the
server: a body that does not match is rejected with `Corrupted` and no object
becomes visible. When it reports `false`, only the local pre-flight below runs
and transport corruption is caught at read time instead.

**Two-part integrity, and what each part covers.** `put()` runs the caller's
`PutOptions::checksum` (CRC32C) as a local pre-flight against its input buffer
on every backend, rejecting a caller/payload mismatch with `Corrupted` before
any network call. This is the caller -> our-buffer half. The contract suite
asserts it (`assert_upload_checksum_verification`). The our-buffer -> server
half is what `upload_checksum: true` adds.

**`MemoryStore`** verifies `PutOptions::checksum` against the bytes it received
and always reports `upload_checksum: true`; it is the semantics oracle for the
capability. The contract suite pins the promise with
`upload_checksum_store_rejects_corrupt_in_flight`: `FaultStore`'s `CorruptBody`
fault flips the payload between caller and store, and a store claiming the
capability must reject it (asserting the fault counter proves the corruption
fired).

**`S3Store`** selects it through `S3HttpConfig::upload_integrity`
(`UploadIntegrity`):

- `Off` (the library default) attaches no checksum and reports
  `upload_checksum: false`.
- `Crc64Nvme` / `Sha256` configure `object_store`'s whole-client
  `AmazonS3Builder::with_checksum_algorithm`, so it computes that digest over
  the exact payload and sends it as `x-amz-checksum-crc64nvme` /
  `x-amz-checksum-sha256`; S3 verifies-or-rejects on receipt. The capability
  then reports `true`.

`ravel-server` builds its store with `Crc64Nvme` by default, selectable with
`--s3-upload-integrity {off,crc64nvme,sha256}` (`RAVEL_S3_UPLOAD_INTEGRITY`),
and the Kubernetes operator does the same for its own S3 client and exposes the
setting as `spec.storage.s3.uploadIntegrity`. So every PUT the server makes,
commit records included, carries a checksum the endpoint verifies on receipt
and stores for the read-side check below. An endpoint that does not accept the
header fails every PUT; startup writes nothing to an existing bucket, so that
shows at the first flush, possibly after the process reports ready.
`--s3-upload-integrity off` is the remedy, and leaves every object it writes
with no transport checksum. The per-tenant stores `--tenant-kms-config`
routes to are built with the same HTTP config as the default store, so they
apply both flags. The library default stays `Off` for any other caller that
builds an `S3Store` directly. `ravel-cli` takes the same `--s3-upload-integrity` flag, default and
environment variable, so `ravel-cli store qualify` PUTs with the checksum the
servers will use and an endpoint that rejects the header fails qualification.
The operator's store qualification Job always sets `RAVEL_S3_UPLOAD_INTEGRITY`
from `spec.storage.s3.uploadIntegrity`, and a change to that field re-runs
qualification.

Two limits of `object_store` 0.14's `AmazonS3` client shape this. First, it
exposes no per-request checksum hook and no way to attach a caller-supplied
precomputed digest (`PutRequest::with_payload` computes the digest itself), and
its algorithm knob offers only SHA-256 or CRC64-NVME. So the attached checksum
is *not* the caller's CRC32C from `PutOptions::checksum`; it is a separate,
stronger (64-bit) digest `object_store` computes over the same buffer the
pre-flight just checked, so the caller's bytes are still covered end to end.
Second, a backend that *silently ignores* the header cannot be detected in the
adapter: `object_store`'s `PutResult` carries only `e_tag`/`version`, never the
response headers in which S3 echoes a honored checksum. A backend that
*rejects* the header fails the PUT loudly (a surfaced `StoreError`), so the
detectable failure mode fails safe; the undetectable one is why a non-`Off`
mode is a deployment-level assertion that the configured endpoint honors the
chosen algorithm, made visible through the capability flag rather than probed.
The startup warn/downgrade choice this implies lives in the server wiring that
reads `capabilities()`, not in this crate.

`upload_checksum` is not in `Capabilities::mandatory()` and gates no mode, so
`S3Store` starts in every mode under either setting. Read-time integrity is the
backstop regardless: the footer/section/page crc32c hierarchy
(docs/segment-format.md) verifies data on every read of format-bearing bytes,
independent of whether a wire-level upload checksum existed.

### Read-side checksum verification

A full-object `get` verifies the bytes it received against the checksum the
store recorded when the object was written, before they reach the caller
(ADR-1696 decisions 2 to 5). A mismatch is `Corrupted`, the variant this
document already reserves for a checksum mismatch, so no reader gains an error
arm. This is the read-time check the commit family otherwise has nowhere to put:
a commit record is a bare protobuf with no checksum of its own (ADR-1696
decision 6 keeps it that way), so a flipped bit inside a stored record decodes
as a valid record and a flip in `max_event_ts_ns` moves the segment out of a
query's range with no error anywhere.

**`MemoryStore`** records a CRC-32C beside each object on write and recomputes
it on a full-object get. It is the oracle for this rule, and
`MemoryStore::corrupt_stored_byte` (compiled only with the crate's
`test-support` feature, which test builds enable through their
dev-dependencies) is the only thing that can make an object's
stored bytes and stored checksum disagree: it flips one bit of the stored object
and leaves the checksum alone, which is bit rot, not a rewrite. The contract
suite pins the rule with `full_object_get_of_a_corrupted_stored_object_is_refused`
(the `FaultStore` `CorruptRange` counter proves the wrapper was in the path, and
the refusal still comes from the backend underneath it) and its ranged
counterpart below.

**`S3Store`** asks the endpoint for the stored checksum with
`x-amz-checksum-mode: ENABLED` and recomputes `x-amz-checksum-crc64nvme` or
`-crc32c` over the body that arrived. Four properties shape how:

- The endpoint returns the stored checksum only on a response to an *unranged*
  GET. MinIO's GET and HEAD handlers attach `x-amz-checksum-*` only when
  checksum mode is enabled and no `Range` header is present, and RustFS, which
  derives from MinIO, does the same; a ranged GET comes back with no checksum
  whatever bytes it covers. So the first request of a `GetRange::Full` read is
  unranged, and its body is read up to `max_whole_read_bytes` (see "HTTP
  client timeouts"). An object that fits is served by that one response,
  which carries its checksum, and is verified. When that response's body
  fails part-way and `object_store` continues it with a ranged request, the
  checksum is recomputed over the reassembled bytes: the first response
  declared the whole object, so its checksum covers them
  (`s3_http_faults::a_continued_whole_read_with_a_corrupt_tail_is_refused`).
- An object above `max_whole_read_bytes` is cut at the cap and finished
  with ranged requests, and no response then declares the whole object the
  checksum covers. Such a read is counted unverified rather than verified. Every
  commit-family record is orders of magnitude below the default cap, so at the
  default a record read is served by one response, and it is verified wherever
  the endpoint stored a checksum this adapter can recompute.
- The response headers are invisible above the HTTP layer in `object_store`
  0.14 (`GetResult` carries `payload`, `meta`, `range`, `attributes`, and
  nothing else), so the checksum is read in the counting HTTP connector the
  adapter already installs below the retry loop and handed back to the adapter
  per request.
- That connector runs *after* SigV4 signing, and S3 requires every `x-amz-*`
  header to be signed, so the request header cannot be added there. It rides on
  `ClientOptions`' default headers instead, which `object_store` signs onto
  PUT, GET, HEAD, DELETE and the multipart requests, where it is meaningless
  and ignored on all but GET and HEAD. `object_store` does not sign it onto a
  LIST, and a reqwest client built from the same options would add it there
  after signing, which an S3 endpoint refuses with 403 `AccessDenied`; the
  connector therefore builds its reqwest client without default headers, and a
  LIST carries none.

**`S3HttpConfig::request_stored_checksum`** (default `true`) is the switch for
the request header. Set to `false`, no request carries `x-amz-checksum-mode`, the
endpoint returns no stored checksum, and every full-object read is served and
counted unverified. It exists for an endpoint that rejects the header outright.
`ravel-server` sets it with `--s3-request-stored-checksum` (default `true`;
`--s3-request-stored-checksum=false` turns it off, environment variable
`RAVEL_S3_REQUEST_STORED_CHECKSUM`), `ravel-cli` with the same flag, default
and environment variable, and the operator with
`spec.storage.s3.requestStoredChecksum`, which also reaches the store
qualification Job.

**A read with no verifiable checksum is served and counted, never refused**
(decision 3). The count is `StoreMetricsSnapshot::get_unverified` (also
`S3Store::get_unverified`); `ravel-server` exports it at `/metrics` as
`ravel_store_get_unverified_total`, a counter labelled `mode` only. Three
things land there: a response with no
`x-amz-checksum-*` header (an endpoint that stores no checksum, one that ignored
checksum mode, or a store with `request_stored_checksum` off), a response
carrying a digest this adapter cannot recompute (SHA-256, which has no
implementation in this workspace, or a composite multipart digest, which
digests part digests rather than the body), and the cut whole-object read
above. The count moves once per logical full-object `get`, not once per HTTP
request. Failing closed instead would make an upgrade an outage: every object
written before upload integrity was enabled carries no stored checksum, and
read-time integrity for data objects is the format crc hierarchy regardless. A
non-zero and growing count against an endpoint that is supposed to store
checksums is the signal that it is dropping them, which is the one thing the PUT
side cannot detect.

**A pinned full read is verified too.** `get_pinned` and `get_with_pin` with
`GetRange::Full` run the same path as `get`, so the unranged first request
carries the caller's pin *and* asks for the stored checksum, and an object
that fits in one response is both pinned and verified. The two features are
independent conditions on one request, not two paths. `MemoryStore` matches:
every read path there recomputes its stored CRC-32C on a full read, whatever
pin selected the bytes.

**Ranged reads are not verified** (decision 4). An endpoint returns no stored
checksum on a ranged response, and a slice could not be compared against the
whole-object checksum if it did, so a caller-issued `GetRange::Range` or
`GetRange::Suffix` is outside the check by construction: it is neither verified
nor counted. Suffix and range reads of data objects keep the format's own crc32c
hierarchy as their check, which is what they have today. `MemoryStore` matches
this, so the oracle and the adapter agree about which reads are covered.

The RustFS contract lane (`rustfs_contract` in
`crates/ravel-object-store/tests/contract.rs`, run by CI's
`object-store-contract` job) checks the real-endpoint half: a `Crc64Nvme` PUT
read back with `GetRange::Full` moves the unverified count by exactly 0, and a
ranged read of the same object is served.

With `upload_integrity` on, `put()` never takes its above-threshold multipart
path: every object up to S3's 5 GiB single-request limit goes out as one
checksummed PUT, and a larger payload is refused rather than sent as
multipart. The reason is cost and shape, not a missing mechanism: one PUT is
one billed request where multipart costs parts + 2, and the whole object gets
one checksum over its bytes as sent, where multipart sends one with each part
and leaves the completed object's checksum type to the endpoint's default for
the algorithm. The explicit `put_multipart` path already sends those part
checksums under integrity (see "Checksum coverage" under "Multipart upload"),
so a later change can switch large overwrites to multipart under integrity
once a real endpoint is shown to verify them. Only the explicit `put_multipart` API uploads parts, and no production writer
calls it; for what a caller-supplied part checksum covers there, see "Checksum
coverage" under "Multipart upload".

Upload checksums are CRC32C-class integrity checks against transport
corruption; they do not verify blake3. blake3 in commit records is an
idempotency and identity discriminator, not a transport check.

### Backend support notes

AWS S3 since Dec 2020 provides strong read-after-write and list
consistency; S3 conditional writes (If-None-Match/If-Match) provide
CreateIfAbsent and CAS. GCS: generation preconditions. Azure: ETag
preconditions (`If-None-Match: *` and `If-Match`), no leases; see "Azure"
below. RustFS supports the full mandatory set. Server-side upload checksums
are reachable through `object_store`'s whole-client
`with_checksum_algorithm` (SHA-256 / CRC64-NVME), which
`S3HttpConfig::upload_integrity` selects; SHA-256 is the broadly supported
choice (AWS S3 and RustFS), CRC64-NVME needs a recent endpoint. RustFS accepts
a CRC64-NVME PUT and returns the stored checksum on an unranged read (the
contract lane above asserts both). The library default is `Off`, so an
`S3Store` built directly reports `upload_checksum: false` unless a mode is
configured; `ravel-server` and `ravel-cli` configure `Crc64Nvme` unless told
otherwise (see "Upload checksums").

**GCS (`GcsStore`, ADR-3456).** `GcsStore` talks to GCS through
`object_store`'s `GoogleCloudStorage` client, which speaks the XML API, for
object requests and lists through the JSON API with a client of its own. It
reports exactly `Capabilities::mandatory()`. The version token is the
object's generation as a decimal string on every path (`put`, `get`, `head`,
`pin_of` and listing entries), never the ETag: an identical rewrite keeps the
ETag and moves the generation. `CreateIfAbsent` sends
`x-goog-if-generation-match: 0` and maps a 412 to `AlreadyExists`;
`CasVersion(v)` sends `x-goog-if-generation-match: v` and maps a 412 to
`PreconditionFailed`. A `CasVersion` token that is not a positive decimal
with no leading zero and no sign, at most `i64::MAX` (`0`, `012`, `+1`,
`-1`, ` 1`, `9223372036854775808`, an empty or non-numeric token) is refused
with `Permanent` before any request: GCS issues no generation 0, and
`x-goog-if-generation-match: 0` would turn the CAS into a create-if-absent.
`Overwrite` sends no precondition.

A pinned read sends the generation as the `generation` query parameter and
the ETag as `If-Match`. GCS judges the selector first: a key that does not
exist, or a generation it no longer keeps, is `NotFound` whatever the ETag; a
live generation with another ETag is `PreconditionFailed`.

Listing is the JSON API's `objects.list` (`storage/v1/b/<bucket>/o`), with
`maxResults` set to the configured page size (`GcsConfig::list_page_size`,
1000 by default) for `list` and `list_after`, and to the wire maximum (1000,
matching S3's own delimited-listing `max-keys`) for `list_delimited`, which
drains every response regardless of page size rather than paying one round
trip per configured-size page, and a `fields` mask naming only the
response fields the listing reads. The prefix and the resume point go out as
raw names, the resume point as `startOffset`, which is inclusive, so the
start name itself is dropped from the result. Within a call `list` and
`list_after` follow
the service's opaque `nextPageToken` until it holds a page of names, except
that a response from which the start name was dropped and that leaves at
least one name ends the call: its names, one fewer than the page size when
the response was full, are returned with a `PageToken`, and no second request
is sent to fill the page. At a page size P above 1 and against responses that
are each full, every call is one request: the first call of a drain returns P
names and each later call P - 1, so N names (N > P) take
1 + ceil((N - P) / (P - 1)) calls and as many requests (six names at two a
page, five; ten at three a page, five). At page size 1 a resumed response
holds only the start name, so each resumed call is two requests. Up to 16 responses in a row that leave
no name are followed before the call fails with `ListPageCeiling`, and a
repeated `nextPageToken` fails it with `ListRepeatedToken`. The `PageToken`
handed back between calls is the raw last name. Names are handed to `classify_objects` and `classify_prefixes` as
received, so a name `GcsStore` cannot address is reported in
`ListPage::unaddressable` rather than failing the page. A listed item without
a positive decimal `generation` fails the call with `Permanent`. A listed
ETag is the ETag `head` reports for the object: the quoted hex of the item's
`md5Hash` when it has one, and for a composite object (no `md5Hash`, a
`componentCount`) a dash followed by the JSON `etag`, quoted. An item with
neither fails the call with `Permanent`, naming the key. A listed item's
`last_modified_unix_ms` is its `timeCreated`, which GCS fixes when the
generation is written; `updated`, which a metadata patch moves without a
new generation, is not requested. An item without a readable `timeCreated`
fails the call with `Permanent`. `head` and `pin_of` report the same stamp:
the XML API's `Last-Modified` is the update time, so after the XML HEAD
they send one JSON `objects.get` for the HEAD's generation with
`fields=timeCreated`. That is two requests per call when no write races it,
all counted under `Head` in `StoreMetrics`. When the generation was replaced between the two
(the `objects.get` is a 404), both are sent again, up to three rounds. A
404 on the third round is followed by one more HEAD: the call is
`NotFound` when that HEAD finds no object, and `Transient` otherwise. An
object deleted between a HEAD and its `objects.get` is therefore `NotFound`
on every round. Errors are classified by HTTP status: 429 and 503 are
`Throttled`, with or without an error code in the body, 401 and 403 are
`AccessDenied`, and 412 depends on the put mode as above. On object requests
404 is `NotFound`, or `Permanent` when the body names `NoSuchBucket`, so a
`head` on a missing bucket is `NotFound`, as on S3; a listing of a missing
bucket is `Permanent`. Every HTTP attempt
to the store's host, retries included, is counted into the store's
`StoreMetrics`, so `ravel_store_attempts_total` covers GCS, and each
response's `Date` header feeds `observed_store_time_ns`. The listing client
sends through the same connector and takes its bearer token from the
data-plane client's credential provider. Requests the client makes to fetch
credentials are neither counted nor dated.

`GcsStore` reports `multipart: true`, so it satisfies
`required_capabilities(Mode::Maintain)` (see "Mode-conditional
capabilities"; ADR-3456, multipart amendment). `put_multipart` speaks the XML
API's S3-shaped multipart protocol: `POST <key>?uploads` opens the upload,
`PUT <key>?partNumber=N&uploadId=X` sends each part, `POST <key>?uploadId=X`
with a `CompleteMultipartUpload` body publishes it, and `DELETE
<key>?uploadId=X` aborts it. The handle is `S3Store`'s, so the part-sequence
rules, the checksum pre-flight and poisoning under "Multipart upload" hold
unchanged; the one difference is the outcome, whose version is the
generation the complete response's `x-goog-generation` header names. As on
S3, its requests count as `put` attempts by multipart kind and add no `calls`
(see "Instrumentation decorator"). An
object completed this way has no `md5Hash`, so a listing that reaches one
fails, as for any listed item with neither `md5Hash` nor `componentCount`
(above). What real GCS lists for such an object is unmeasured; the
real-bucket lane deletes its multipart objects before it lists, so it does
not measure it (ADR-3456, amendment for multipart). The
"Visibility and abort" rule that the bucket configure
`AbortIncompleteMultipartUpload` applies to a GCS bucket too (GCS lifecycle
rules carry that action), and nothing in Ravel checks it there.

`GcsStore` does not do two things S3 does: **no upload checksums**
(`upload_checksum: false`; a caller's CRC32C is still checked against the
buffer before the request, on a part as on a `put`, and is not sent), and
**no bucket-protection probes** (the "Required bucket configuration" checks
below are S3 control-plane reads with no GCS counterpart here). Every
full-object read is counted by `GcsStore::get_unverified` and on the shared
`StoreMetrics` (`ravel_store_get_unverified_total`), since no stored checksum
is checked on read.

`crates/ravel-object-store/tests/contract.rs` runs the contract suite against
`GcsStore` on the in-process fake GCS endpoint (`gcs::fake`, behind the
`test-support` feature) in every run, and against a real bucket when
`RAVEL_GCS_TEST_BUCKET` names one, with Application Default Credentials; it
prints a skip line when the variable is unset. The fake run includes the
suite's multipart cases and asserts that the fake served the upload's
initiation and holds the completed object. ravel-server builds a `GcsStore`
for `--store gcs` (`services/ravel-server/src/store.rs`), and
`maintain_mode_accepts_the_gcs_backend` there pins that maintain mode's
capability check passes on it.

**Azure (`AzureStore`, ADR-4158).** `AzureStore` sends Put Blob, Get Blob,
Put Block and Put Block List through `object_store`'s `MicrosoftAzure`
client, and List Blobs, Get Blob Properties (the HEAD behind `head`, `pin_of`
and a suffix read), Delete Blob and Get Account Information through a client
of its own, each asking for `x-ms-version: 2023-11-03`. It reports
`Capabilities::mandatory()` plus `multipart`. It writes block blobs only and
takes no leases.

The version token is the blob's ETag, quoted as the `ETag` header carries
it, on every path (`put`, `get`, `head`, `pin_of` and listing entries), so
`Etag` and `Version` hold the same string, as on S3. Azure gives every write
a new ETag, identical bytes included (ADR-4158, Measured P5 and P6), which
is what lets the ETag be the token. `CreateIfAbsent` sends
`If-None-Match: *` and maps a 409 `BlobAlreadyExists` to `AlreadyExists`; a
409 with any other code (an immutability policy, snapshots) is `Permanent`,
and a 409 that reaches the store with no code is settled with one HEAD:
present is `AlreadyExists`, absent is `Transient`. `CasVersion(v)` sends
`If-Match: v` and maps a 412, and a 404, to `PreconditionFailed`.
`Overwrite` sends no precondition. A leased blob answers a write with a 412
(or a 409) whose error code starts with `Lease` (`LeaseIdMissing` and its
family). A lease is held only on a blob that exists, so under
`CreateIfAbsent` that answer is `AlreadyExists`, the create having lost to
an existing object. Under `CasVersion` and `Overwrite`, on `delete`, and on
a multipart upload's `put_part` and `complete` it is `Permanent`, never
`PreconditionFailed`, since `AzureStore` takes no lease that could clear
it.

`Full` is one GET and `Range` one ranged GET. **A suffix read costs two
requests.** Azure answers a suffix range (`bytes=-n`) with 200 and the whole
blob (ADR-4158, Measured P7), so `AzureStore` does not send one:
`GetRange::Suffix(n)` is a HEAD for the length `L` and the ETag `E`, then a
GET of `bytes=max(L-n,0)-(L-1)` with `If-Match: E`. A 412 on the GET means
the blob was replaced in between, and the read starts again from the HEAD,
at most three rounds, then returns `Transient`; the bytes returned are the
suffix of one version of the blob. A zero-length blob is `InvalidRange`. A
pinned suffix read sends the pin's ETag, and its `versionid` when it has one,
on the HEAD and on the GET, with no retry. A 412 on any pinned read (`Full`,
`Range` or `Suffix`) is settled by one more HEAD that keeps the `versionid`
and drops the `If-Match`: a 404 `BlobNotFound` is `NotFound`, a success
`PreconditionFailed`, and any other failure of that HEAD is returned as it
is (`Throttled`, `Timeout` and `Transient` stay retryable, `AccessDenied`
stays `AccessDenied`, a 404 `ContainerNotFound` stays `Permanent`). Azure
answered a GET with `If-Match` on an absent key with 404 `BlobNotFound`
(ADR-4158, measured 2026-11-12, P8), which needs no settling; a HEAD with
`If-Match` on an absent key was not measured on Azure. Azurite 3.35.0
answers 412 (measured 2026-11-13).
The connector counts every request as an attempt; `StoreMetrics` counts one
`get` call.

Listing is List Blobs (`<container>?restype=container&comp=list`), with
`prefix`, `maxresults` (`AzureConfig::list_page_size`, the S3 adapter's page
size by default, for `list` and `list_after`, and a fixed 1000 for
`list_delimited`; a configured size of 0 or above 5000, the service's
maximum, is refused at construction with `Permanent`), `delimiter=/` for `list_delimited`, and the service's
opaque `marker` to continue within one call. `list_after` sends
`startFrom=<start_after>`, which is inclusive, and drops every returned name
that is not greater than `start_after` whether or not the service honoured
`startFrom`: correctness does not depend on it, only the request count does.
As on `GcsStore`, a response from which a name was dropped and that leaves at
least one name ends the call, with a `PageToken` when the service has more,
rather than sending a second request to fill the page.
The `PageToken` handed back is the raw last name, and the next call resumes
from it with the same `startFrom` and filter. A `Name` listed with
`Encoded="true"` is percent-decoded as a whole string, since Azure encodes
`/` in such a name too. Names go to `classify_objects` and
`classify_prefixes` as decoded, so a name `AzureStore` cannot address is
reported in `ListPage::unaddressable` rather than failing the page. The
listed `Etag` is unquoted on the wire (Measured P11); the store adds the
quotes, so a listing and a `head` report the same string. A repeated
`NextMarker` fails the call with `ListRepeatedToken`, 16 responses in a row
that list nothing fail a `list` or `list_after` call with `ListPageCeiling`
(a `list_delimited` drain stops at `MAX_LIST_PAGES` responses), and a
response body larger
than the S3 lister's cap is `Permanent`.

Errors are classified by status and `x-ms-error-code` (ADR-4158 D5): 404
`BlobNotFound` is `NotFound` (success on `delete`, `PreconditionFailed` on a
`CasVersion` put), 404 `ContainerNotFound` is `Permanent` on every operation,
multipart `put_part` and `complete` included, 401 and 403 are
`AccessDenied`, 416 is `InvalidRange`, and 429, 503 and 500 are retried and,
once the retries run out, surface as a retryable error. Get Account
Information's 403 `AuthorizationPermissionMismatch` is `AccessDenied` with a
longer message naming the control-plane action
`Microsoft.Storage/storageAccounts/blobServices/getInfo/action`, which the
built-in Storage Blob Data roles do not include, and pointing at
`docs/guides/kubernetes.md`'s "Azure Blob Storage with workload identity"
(ADR-4158, the 2026-11-13 correction about the account-information
permission); every other 401 and 403 keeps the plain text.

Both clients send through the S3 adapter's connector, scoped to the store's
own host (`<account>.blob.core.windows.net`, or the endpoint's host and
port, with the scheme's default port, 443 <!-- pin-allow: not a default of this system: the ports of https and http --> or 80, left out as a request URI
leaves it out), so `ravel_store_attempts_total` counts every attempt, the
account-information request at construction included (operation `get`, task
`control`), and each response's `Date` feeds `observed_store_time_ns`. A token
request to Microsoft Entra ID or the instance metadata service goes to
another host and is neither counted nor dated. As on S3 and GCS, the
multipart requests count as `put` attempts and add no `calls`.

`put_multipart` sends Put Block per part and one Put Block List at
`complete`, through `object_store`'s client and on `S3Store`'s handle, so the
part-sequence rules, the checksum pre-flight and poisoning under "Multipart
upload" hold unchanged; the completed version is the Put Block List
response's ETag. Nothing is visible before `complete`. `abort` sends
nothing: Azure has no abort call and discards uncommitted blocks itself
after seven days (ADR-4158 D1), so no lifecycle rule is needed for them.
`complete` is unconditional, as on S3. On `put_part` and `complete` a 404
`ContainerNotFound`, any 409, and a 412 whose code starts with `Lease` are
`Permanent`; any other error maps as an `Overwrite` put's does.

`AzureStore` has no upload checksums (`upload_checksum: false`; a caller's
CRC32C is still checked against the buffer before the request, and is not
sent) and no container-protection probes. Every full-object read is counted
by `AzureStore::get_unverified` and on `ravel_store_get_unverified_total`.

**Hierarchical-namespace accounts are refused.** `AzureStore::new` is async:
before it returns it sends Get Account Information through the container URL
(`?restype=account&comp=properties`) and, when that answer carries no
`x-ms-is-hns-enabled` header, sends it again through the account URL
(`<account-url>/?restype=account&comp=properties`), since Azurite sends the
header on the account URL only (ADR-4158, Correction 2026-11-13). It fails
with `Permanent`, naming `x-ms-is-hns-enabled`, unless the header it read is
`false`. A `true` from either request, a header absent from both, an
unreadable value and a failed request are all refusals. On such an account
`/` sorts lowest in a recursive listing and a key cannot be written beneath
an existing key (ADR-4158 D6), and the setting is fixed when the account is
created.

`crates/ravel-object-store/tests/contract.rs` runs the contract suite, the
pinned-read cases and a suffix read raced against overwrites against
`AzureStore` on the in-process fake Azure endpoint (`azure::fake`, behind the
`test-support` feature) in every run; against the Azurite emulator when
`RAVEL_AZURITE_URL` is set (`azurite_contract`, with a shared key from
`RAVEL_AZURITE_ACCOUNT_KEY`); and against a real container when
`RAVEL_AZURE_TEST_ACCOUNT` and `RAVEL_AZURE_TEST_CONTAINER` are set
(`azure_contract`, with ambient credentials). The two gated tests print a
skip line when unset. The fake answers a suffix range as Azure does, so a
regression that sends one reads the wrong bytes in a test. Both binaries
build an `AzureStore` for `--store azure`: ravel-server
(`services/ravel-server/src/store.rs`) and ravel-cli
(`services/ravel-cli/src/store.rs`), and
`maintain_mode_accepts_the_azure_backend` there pins that maintain mode's
capability check passes on it.

### Credentials

`S3Config` selects a credential source explicitly through `auth`
(`S3AuthMode`), never by inferring one from the absence of keys. The default
is `S3AuthMode::Static`.

**Static mode (ADR-0072 decision 1).** Takes long-lived `access_key_id` /
`secret_access_key`, an optional temporary `session_token` for STS-issued or
IRSA-style credentials, and an optional `credentials_file` for credentials
an external process rotates on disk (a Kubernetes secret mount, an STS
sidecar). Ravel never calls STS itself; `credentials_file` only makes an
externally-minted rotating credential expressible. When both are set, the
file wins. The file is read once at `S3Store::new`, eagerly: an unreadable
or malformed file fails construction with a typed `StoreError` (fail fast at
startup). After that it is re-read lazily, only on request-path credential
access, and only when its mtime has changed since the last read; there is no
background thread and no timer. A successful re-read swaps the cached
credential atomically, so a request already in flight finishes on whatever
credential it already obtained. A read or parse failure while rotating
never fails the request: the last-good credential is kept and a
rate-limited warning is logged, never a panic.

**Instance-role mode (ADR-0106).** `auth = S3AuthMode::InstanceRole` fetches
short-lived credentials from the EC2 instance metadata service (IMDSv2) on
the link-local address, so an EC2 deployment stores no static key at all.
`access_key_id`, `secret_access_key`, `session_token`, and `credentials_file`
must all be absent; setting `auth = InstanceRole` together with any of them is
a configuration error, and `S3Store::new` rejects it with a typed `StoreError`
at construction (there is no precedence question, because the mix is refused
outright). `instance_metadata_endpoint` overrides the IMDS base URL (default
`http://169.254.169.254`); it is an operator-facing knob on the same trust
boundary as every other `--s3-*` setting and exists so tests and unusual
deployments can redirect IMDS.

The provider is IMDSv2 only: it `PUT`s for a session token, then `GET`s the
role document (`AccessKeyId`, `SecretAccessKey`, `Token`, `Expiration`). Any
non-success from the metadata endpoint, including a `403` from a disabled or
hop-limited IMDS, is a typed error, never a downgrade to the token-less
IMDSv1 flow. The first fetch runs eagerly at `S3Store::new` under a bounded
timeout, so an instance misconfigured for a role fails at startup rather than
on its first S3 request, and construction never hangs indefinitely. The
credential is cached and refreshed on the request path once the clock comes
within 5 minutes of its `Expiration`. A transient refresh failure keeps
serving the cached credential while it is still unexpired; once the cached
credential has actually expired, the request fails with a typed error, a
failure counter (`S3Store::credential_refresh_failures`, mirroring
`credential_rotation_failures`) increments, and a warning is logged
rate-limited to once per 60s. Credentials live only in memory: never written
to disk, and redacted from the provider's `Debug`.

**SSE-KMS under an instance role.** `kms_key_id` works unchanged in either
mode, because S3 performs the KMS call server-side on every PUT. When
`kms_key_id` is set with `auth = InstanceRole`, the instance role's IAM
policy must grant `kms:GenerateDataKey` and `kms:Decrypt` on that key, since
the role is the identity S3 evaluates for the encryption and decryption
calls.

**GCS.** `GcsStore` takes Application Default Credentials only (ADR-3456
decision 2<!-- pin-allow: not a default of this system: the number is a decision of an ADR -->), and `GcsConfig` carries no credential field. When
`GOOGLE_APPLICATION_CREDENTIALS` is set, `GcsStore::new` passes the key file
it names to the client, because `object_store`'s builder does not read that
variable itself; otherwise `object_store` looks up the gcloud well-known file
and then the metadata server. `GcsConfig::skip_signature` (accepted only
together with a `base_url`, for an emulator or the test fake) looks up no
credential: object requests carry a fixed placeholder bearer token instead,
and listing requests carry no `Authorization` header. The field exists only
in the crate's own tests and in builds with the `test-support` feature.

**Azure.** `AzureConfig` carries no credential field (ADR-4158 D3).
Four `AZURE_*` variables are the only ones `AzureStore` reads and passes to
the client builder (`azure::CREDENTIAL_ENV_KEYS`):
`AZURE_FEDERATED_TOKEN_FILE`, `AZURE_CLIENT_ID` and `AZURE_TENANT_ID` for
AKS workload identity, and `AZURE_STORAGE_ACCOUNT_KEY` for a shared key. An
empty value counts as unset. Each one set is handed to `object_store`'s
builder through its own setter; the builder is never filled from the whole
`AZURE_*` namespace, so a stray variable (an endpoint, an authority host, a
SAS token, a CLI switch) cannot redirect the store, its token requests or
its credential. A workload identity token comes from `object_store`'s
default authority host. `object_store` then picks the shared key when one
is set, else workload identity when the token file, client id and tenant id
are all set, else a managed identity through the instance metadata service.
That last path reads the platform's own `IDENTITY_HEADER` variable and sends
it as `x-identity-header`; since the builder is made with
`MicrosoftAzureBuilder::new` and not `from_env`, `IDENTITY_ENDPOINT` is not
read and the metadata service address is `object_store`'s default. A SAS
token and the Azure CLI
credential are never selected, and the listing client refuses a SAS
credential if one reaches it. An account key that is not base64 fails
construction with `Permanent`, naming the variable and not its value. The
listing client authorizes with the credential the data-plane client
resolved: a bearer token as `Authorization: Bearer`, or a `SharedKey`
signature it computes from the account key. `AzureConfig::endpoint` replaces
`https://<account>.blob.core.windows.net` and refuses userinfo; `allow_http`
and `skip_signature` are refused without it, and `skip_signature` and
`test_account_key` exist only in the crate's own tests and in builds with
the `test-support` feature.

## Runtime qualification (executable contract)

`Capabilities` is self-reported: a backend declares `consistent_list: true`
because its adapter believes the vendor provides it, not because anything
checked. The problem is that nothing did: a backend
that advertises S3 compatibility but actually delivers eventually consistent
listing was trusted silently, and the resulting failures at the commit layer
looked like data loss rather than a misconfigured store.

`crates/ravel-object-store/src/conformance.rs` is this contract turned into
a suite that empirically probes a live backend rather than reading its
declared flags. `run_conformance_suite(store, scratch_prefix, page_size)`
runs, under a throwaway key prefix (`page_size` is the declared list page
size the two listing probes size their key counts against; see
`CrossPageListing` below):

- `ConditionalWriteCreateIfAbsent`: a `CreateIfAbsent` put on a key an
  earlier `CreateIfAbsent` put already created must fail `AlreadyExists` and
  must not apply its bytes (the losing-writer outcome the "Semantics adapters
  MUST honor" section above requires). This is the sequential case: the
  loser starts after the winner finished.
- `ConcurrentCreateIfAbsentSingleWinner`: the same conditional create with
  eight writers racing one absent key, every request in flight at once.
  Exactly one must return `Ok`, exactly seven must observe `AlreadyExists`,
  and the surviving object must hold the winner's bytes. The sequential
  probe above cannot falsify a backend that checks and applies the
  precondition non-atomically, because it never gives it a window to lose
  in; this one does.
- `ConditionalWriteCasVersion`: a `CasVersion` put against a stale version
  must fail `PreconditionFailed`, not silently overwrite.
- `ConsistentReadAfterWrite`: a `get` immediately following a `put` returns
  the just-written bytes, repeated over several keys to catch a
  read-your-writes gap that only shows up intermittently.
- `ConsistentListAfterWrite`: a `list` immediately following a `put`
  includes the new key, repeated the same way, to catch eventual-consistency
  listing rather than trusting the `consistent_list` flag. This probe
  drains `list` itself, which `S3Store` implements separately from
  `list_after` and every catalog scan issues, so the suite covers both
  methods rather than reaching one only through the other's default.
- `LexicographicListingOrder`: `page_size + 2` keys (the suite's declared list
  page size, floored at 5; see `CrossPageListing` below) written in
  non-sorted order must come back in lexicographic key order on both `list`
  and `list_after`, and `list_after` must additionally resume strictly after
  its marker in that same order, delivering exactly the keys above it. At the
  floor of 5 the keys are a fixed five-letter alphabet; above it they are
  zero-padded numeric suffixes written in descending order, so an unpadded
  ordering (where `"k10"` would otherwise sort before `"k9"`) cannot pass by
  accident. A continuation token only names a position when the order is the
  lexicographic one, which is what `S3Store::list` pagination and every
  catalog scan built on it assume. `S3Store` implements `list` and
  `list_after` separately (the default `list_after` is `list` plus a
  client-side filter), so a backend can be ordered on one entry point and
  reversed on the other; the probe drains a full pass through each and names
  the offending entry point in its failure, including when the failure is the
  drain itself (a `list`/`list_after` error, or pagination that never
  terminates), not only an out-of-order delivery. Every pass judges the raw
  delivery sequence, repeats included, on the rule the listing bullet above
  states: a repeat of the last delivered key passes, a repeat of an earlier
  one fails. Judging a deduplicated sequence instead, or only one entry
  point, would qualify a backend whose every drain then fails with
  `ListOrderViolation`. Each full drain must also have crossed a real page
  boundary, on the same at-least-two-key-bearing-pages rule
  `CrossPageListing` states below: order observed inside a single page is
  order the backend already had in hand, and says nothing about whether a
  continuation token names a position in the key space, which is the claim
  this probe exists to check.
- `CrossPageListing`: the suite is given a declared list page size (the real
  page size the backend under test was built with -- `ravel-cli store
  qualify --list-page-size`, defaulting to the production S3 page size of
  1000); the probe writes `page_size + 2` keys, floored at 5, before the
  first page request. `S3Store::with_page_size` sets the wire-level page
  size: each request asks for `max-keys` of at most `page_size` (and at most
  1000), the method follows `NextContinuationToken` within the page, and the
  next page resumes with `start-after` at the page's raw last key. Writing
  more keys than the page size therefore makes the backend honour an
  exclusive `start-after` resume, at a shrunken declared page size as well
  as at the default, where 1002 <!-- pin-allow: derived: the page size + 2 --> keys means S3 serves a full 1000-key
  response and then resumes past it. All
  `page_size + 2` keys written must come back as that many distinct keys,
  none lost between pages, AND delivered across at least two
  pages that actually carry objects: a backend may emit a trailing empty page
  purely to signal the end of a listing once total keys exactly fill a
  multiple of the page size, and counting that page toward "more than one
  page" would let a single real page of results pass as if a boundary had
  been crossed. Repeat deliveries across real pages are allowed (the
  cross-page guarantee above permits them); losses are not.
- `DeleteVisibility`: after a successful delete, a `get` of the key returns
  `NotFound` and a listing of its prefix omits it while still holding the
  sibling key that was not deleted; a second delete of the now-absent key
  succeeds and changes nothing. The listing side is drained through both
  `list` and `list_after`, so a delete visible through one entry point but not
  the other is caught here rather than depending on which path a caller
  happens to use. Retention sweep, GC, and ADR-0064 erasure all read a
  delete's acknowledgement as the object being gone.

Each probe returns a `ProbeResult` naming which `Property` it checked, so a
failure reads "this backend cannot do conditional writes" or "this backend's
listing is eventually consistent" instead of a bare pass/fail, so an operator
does not have to guess which mandatory capability the backend actually
lacks. The last four probes above are the empirical counterparts of the
common TLA model's `CreateIfAbsentWinnerUnique`,
`ListingConsumersConsistent`, `ListReturn`/`ListEventuallyComplete`, and
`DeleteIdempotent` (`formal/tla/common/traceability.md`).

Three more properties cover the addressable-key rules above (ADR-2637). A
key that is not addressable cannot be written through any store in this
crate, so the second one needs a way to plant such keys from outside it: a
`ForeignKeySeeder` (`seed` and `remove`), passed to
`run_conformance_suite_with_seeder(store, scratch_prefix, page_size,
seeder)`. `run_conformance_suite` is that call with no seeder.

- `OperationsRefuseUnaddressableKeys`: `get`, `get_pinned`, `pin_of`,
  `head`, `put` and `delete` of a key holding a control character and of a
  key holding `*` each fail `UnaddressableKey` naming that key and the key a
  request would reach. With a seeder both keys are seeded first, so a store
  that rewrote the key and acted on the rewritten one cannot pass by
  finding nothing there. It runs on every suite run.
- `UnaddressableKeysAreCounted`: with the page size the suite was given,
  foreign keys are seeded at half a page, the last slot of the first page
  and the first slot of the second, among addressable keys, and
  `list_all_reporting` must return exactly the addressable keys as objects
  and exactly the seeded keys in its `Unaddressable`, count and sample.
  Without a seeder it is not run: the report lists it in
  `ConformanceReport::not_run` with the reason, and it is absent from
  `results`, so a run that could not check it never reads as a pass.
  `MemoryStore` is a seeder (test-support), and both properties run against
  it in the crate's tests.
- `ListedKeysRoundTripPlusAndSpace`: keys holding a literal `+`, a space,
  and both (`a b`, `a+b`, `a+b c`), written with an ordinary `put`, come
  back from a listing of their prefix verbatim, and none is reported
  unaddressable; the probe then deletes them. `S3Store` lists with
  `encoding-type=url` and reads `+` as a space and `%2B` as `+`, so this
  checks that the backend encodes the two that way. It runs on every suite
  run. `tests/s3_http_faults.rs` runs all three properties against a
  scripted S3 endpoint through `S3Store`, with a seeder.

Because the delete probe deletes, the credential running `ravel-cli store
qualify` needs delete permission on the scratch prefix
`sys/qualify/<run-id>/**`, and only there. The shipped Admin template
(`deploy/iam/admin.json`, the `AdminQualifyDelete` statement) grants exactly
this: `s3:DeleteObject` on `sys/qualify/*` and nowhere else, added by
ADR-0055's amendment for this probe. A deployment using that template
qualifies a fresh bucket with no manual policy edit, and Admin still holds no
delete on tenant data or any protected key.

ADR-0050 section 6 also names cross-page listing consistency and
multipart-complete visibility as probes for this suite. Cross-page listing
is the `CrossPageListing` probe above; multipart-complete visibility is
still not implemented.

`CONFORMANCE_SUITE_VERSION` is `3`. Version 1 checked four properties (the two
conditional-write modes, read-after-write, and list-after-write); version 2 is
the eight-probe suite in the list above, adding concurrent single-winner create,
lexicographic listing order, cross-page listing, and delete visibility.
Version 3 adds `ListedKeysRoundTripPlusAndSpace`: keys holding `+` and a space
must list back verbatim. A record written under an older version was never
checked against what the newer one adds, so ravel-server refuses startup on it
as stale (a stale record that reads as a current pass is worse than none: a
missing record fails closed, a stale one passes). Upgrading to a build with
version 3 therefore refuses startup on every bucket holding a version 2 record
until it is re-qualified. `ravel-cli store qualify` from the new build does
that in place: a re-run overwrites a below-floor `sys/qualification` record
with the current pass, and leaves an equal-or-newer record untouched.
Re-recording is the only way to clear the refusal, because the record is
written with `CreateIfAbsent` and cannot otherwise be replaced.

The other two ADR-2637 properties did not need a bump.
`OperationsRefuseUnaddressableKeys` gates every run, but it checks the Ravel
binary's own refusal, which holds before any request reaches the bucket, so
a record written without it says nothing false about the bucket.
`UnaddressableKeysAreCounted` needs a seeder, which `ravel-cli store
qualify` does not pass, so a qualification run leaves it in `not_run`.

Conditional reads are deliberately not a gating property, and
`CONFORMANCE_SUITE_VERSION` was not bumped for them. The suite qualifies the
bucket Ravel writes, and nothing on Ravel's own write or read path issues a
pinned read: every object Ravel writes is immutable. The store that needs
qualifying for `get_pinned` is a granted external bucket, which is a
different store, qualified per grant by `external::probe::probe_preconditions`
rather than once per bucket by this suite. Adding the property here would
make every already-qualified bucket re-qualify against a property its own
callers never exercise. The trait-level behavior is covered instead by tests
in `conformance.rs` that run each subject through the pinned-read cases.

This is a runtime, once-per-bucket check, not a replacement for the
compile-time contract suite below: `crates/ravel-object-store/tests/contract.rs`
is a development-time
proof that each adapter *implementation* honors the trait, run in CI against
the memory oracle, `ScratchStore`, `GcsStore` and `AzureStore` (the last two
on their in-process fakes) and a real RustFS endpoint. `conformance.rs` is an
operator-facing probe of one specific *deployment*, the actual configured
endpoint and bucket, because the adapter can be correct while the vendor
serving it is not (a misconfigured storage class, a proxy in front of the
bucket, a non-S3 vendor's compatibility gap).

`ravel-cli store qualify` runs this suite against the backend configured by
the CLI's usual `--store`/`RAVEL_S3_*` flags and, on a full pass, writes a
JSON record to `sys/qualification` via `CreateIfAbsent`:

```json
{
  "suite_version": 3,
  "backend_identity": "s3://<bucket>@<endpoint>",
  "qualified_unix_ns": 1234567890000000000,
  "passed_properties": ["conditional_write_create_if_absent", "..."]
}
```

Against an S3 store it also runs the stored-checksum echo check before the
record is written: under `--s3-upload-integrity crc64nvme` with the stored
checksum requested, it PUTs a probe object under the run's scratch prefix,
reads it back whole, and deletes it. A refused PUT or GET, or a returned
checksum that does not match the body read, fails qualification and writes no
record; an endpoint that returns no stored checksum is reported and does not
fail it.

`CreateIfAbsent` makes qualification once-per-bucket at a given suite version:
a second `store qualify` run against a bucket already qualified under the
current version leaves the existing record untouched and reports it instead of
overwriting it, per ADR-1302 (superseding ADR-0050 section 6). The one exception
is a record written under an older suite version, which a re-run overwrites with
the current pass so the version above does not strand an already-qualified
bucket. That overwrite is guarded by `CasVersion` on the version the run just
read, not an unconditional write, so a concurrent `qualify` from a newer binary
that installed a higher-version record between the read and the write is left in
place rather than downgraded. A failing run writes nothing new to
`sys/qualification`; its process exit names every failing property.

At startup ravel-server compares the record's `backend_identity` against the
identity it is configured for and logs a warning on a mismatch, without
refusing. The identity is endpoint-derived (bucket plus optional endpoint, no
credentials), so an endpoint rename or a path-style/virtual-host switch alters
it with no change of backend, and refusing on that benign case would be an
outage an operator disables. A GCS store's identity is `gs://<bucket>`
on Google's endpoint and `gs://<bucket>@<base_url>` when `GcsConfig::base_url`
replaces it (`conformance::gcs_backend_identity`, ADR-3456 decision 5), so a
qualification earned on an emulator or a test fake does not read as one
earned on GCS. An Azure store's identity is `az://<account>/<container>`,
and `az://<account>/<container>@<endpoint>` when `AzureConfig::endpoint`
replaces Azure's (`conformance::azure_backend_identity`, ADR-4158 D6). A
mismatch is instead the signal that a
replicated, restored, or migrated bucket carries a qualification a different
backend earned: verify the backend and re-run `store qualify` if it is
genuinely a different store. The command only ever writes under
`sys/qualify/<run-id>/` and the single `sys/qualification` key; it never
reads, lists, or writes any tenant-prefixed key, so it is safe to run
against a bucket that already holds production data.

The two listing probes dominate the count of scratch objects the suite
leaves behind, and each writes `max(page_size + 2, 5)`
small objects, so a run leaves `2 x max(page_size + 2, 5)` of them plus the
14 the other probes leave (two conditional-write keys, five read-after-write,
five list-after-write, one concurrent-create, and the delete probe's
surviving key): 2018 objects at the default page size of 1000<!-- pin: cli:store qualify:--list-page-size -->. The delete
probe's second key, the
three `ListedKeysRoundTripPlusAndSpace` keys and the stored-checksum echo
probe's object are the only scratch objects a run deletes; the echo object
stays too when its delete is refused, and the run prints a note naming it.
Nothing else is deleted afterward and each run's
prefix is unique, so this is unbounded untracked
storage a runbook should sweep periodically (delete `sys/qualify/` between
runs), not a correctness issue. A bucket qualified with a small
`--list-page-size` writes proportionally fewer, but proves proportionally
less.

A `sys/qualification` record written by this suite before the page size
became a parameter recorded a pass that never crossed a real pagination
boundary, so it was weaker evidence than its version number suggested.
Such a record carries version 2 or older, so version 3 retires it as well:
the re-qualification that version 3 requires writes a record whose run
crossed the declared page size.

## Required bucket configuration (ADR-0064 §7, ADR-0072 decision 3)

Everything above is a property of the `ObjectStoreBackend` *adapter*.
ADR-0064 §7 additionally names bucket-level *configuration*
Ravel's deletion and retention guarantees depend on, orthogonal to the
adapter contract:

1. **Versioning.** Object versioning must be either OFF, or ON and paired
   with a noncurrent-version expiration rule (plus expired-delete-marker
   cleanup) on every `t/` prefix. Versioning ON without that pairing is an
   unsupported configuration: it silently turns every Ravel delete
   (retention sweep, ADR-0064 selective erasure) into a soft delete,
   inverting the system's deletion guarantees while everything above this
   layer keeps reporting success.
2. **No other lifecycle expiration or archival-transition rule** may target
   any Ravel-owned prefix. A storage-class transition or an expiration rule
   added for cost reasons can silently delete or relocate a commit record,
   a manifest, or provenance data outside any path Ravel's own retention
   logic controls.
3. **Two sanctioned lifecycle rules**, and only these:
   - `AbortIncompleteMultipartUpload` (REQUIRED, 7 days or less) cleans up
     abandoned multipart uploads. **Its absence violates the bucket
     configuration contract**, because nothing in Ravel reaps abandoned
     uploads: a failed abort or a future dropped mid-upload leaves billable
     parts indefinitely, and this rule is the only mechanism that bounds them.
   - The noncurrent-version expiration rule required by point 1 when
     versioning is ON.
4. **Object Lock, compliance mode**, on the protected prefixes: `sys/*`,
   `t/*/*/prov`, commit records `t/*/*/c/*`, and the catalog keyspace
   `t/*/catalog/*/*` (the HEAD pointer and its versions, and the snapshot
   and index objects the same pattern reaches). These are the objects whose
   immutability the commit and catalog layers assume as a given (see "Data
   objects, commit records, manifests, and index objects are immutable";
   this section is that invariant's bucket-level enforcement point). Object
   Lock protects object *versions*: compliance mode refuses any request that
   would destroy or alter a locked version (a delete naming its version id,
   a lifecycle expiration) for the configured retention period, with no
   principal (including the bucket owner) able to shorten or remove it. It
   does not protect the key's current-version pointer. Object Lock requires
   a versioned bucket, and there a delete with no version id succeeds and
   inserts a delete marker, and a PUT adds a new current version; neither
   is refused. Against a compromised or misconfigured credential, then, the
   guarantee is that every locked version stays recoverable, not that the
   key keeps reading it. Every Ravel delete is such a delete:
   `S3Store::delete` calls `object_store` 0.14.1's `ObjectStoreExt::delete`,
   which for S3 goes through `delete_stream` and sends a `DeleteObjects`
   request (`POST /?delete`) whose body names only the key, with no
   `VersionId`. Ravel never sets `disable_bulk_delete`, the one switch that
   would send a path `DELETE` instead. Subject identifiers that must remain erasable under ADR-0064 live in
   *values*, never in *object keys or names*, so naming a prefix in the lock
   never exposes a subject value through the pattern itself. What a locked
   object *contains* is a separate question, and for the catalog family,
   the HEAD pointer included, the answer is not "nothing erasable"; see "A
   lock on the catalog family" below. `sys/*`, `t/*/*/prov`, and `t/*/catalog/*/*` are
   never targets of supersession GC, ADR-0019 retention deletion, or
   ADR-0064 erasure, so a lock on those three costs nothing *against those
   three mechanisms*. That is the whole of the exemption, and it does not
   generalise: the catalog family is a target of a fourth mechanism, the
   unreferenced-catalog sweep, covered in "A lock on the catalog family"
   below. Commit records (`t/*/*/c/*`) are not exempt even that far: once
   superseded, supersession GC and ADR-0019 retention deletion physically
   delete them, and ADR-0064 erasure reaches them transitively (the
   erasure sweep itself deletes only the `.dreq` request objects; the
   rewrite pass supersedes its inputs, and the superseded sweep then
   removes those inputs' commit records like any other superseded chain).
   A per-object compliance-mode retention on a still-locked commit record,
   retained until `R`, does not refuse that delete. The sweep's `DeleteObjects` entry
   carries no version id, so it succeeds and inserts a delete marker: the key reads as
   absent to Ravel from then on, and the sweep moves on exactly as it would
   on an unlocked record. The locked version stays in storage as a
   noncurrent version. The noncurrent-version expiration rule point 1
   requires (`NoncurrentDays = E_v`, counted from the delete) cannot remove
   it while it is locked, so it is physically removed by a lifecycle run
   once both its retain-until has passed and `E_v` has elapsed since the
   delete: the physical-removal bound for the record is the later of
   `bound + E_v` and its retain-until `R` (a time: the moment the mechanism
   locked the version plus the retention period it chose), written
   `max(bound + E_v, R)` below. That bound
   comes from lifecycle expiry and `R`, not from the sweep waiting, and the
   sweep's progress does not depend on `R` at all.

   The superseded sweep does tolerate refused deletes, but what refuses
   them is a deny policy or a credential without `s3:DeleteObject`, not
   Object Lock. It is the only maintenance pass that tolerates one per
   chain: every other pass that deletes, ADR-0019 retention deletion and
   the unreferenced-catalog sweep among them, fails as a whole on the
   first refused delete (see "A lock on the catalog family" below). S3 reports that refusal per key inside the `DeleteObjects`
   200 response, as an `<Error>` whose code is `AccessDenied`, and
   `S3Store::delete` returns it as `AccessDenied`, the class the sweep
   tolerates per chain. Every per-key code maps by the HTTP status S3
   documents for it, the way a single request's status maps: the 403 codes
   (`AccessDenied`, `AllAccessDisabled`, `AccountProblem`,
   `InvalidAccessKeyId`, `InvalidObjectState`, `SignatureDoesNotMatch`) to
   `AccessDenied`, `NoSuchKey` to the idempotent missing-key success,
   `NoSuchBucket` to `Permanent`, `PreconditionFailed` to
   `PreconditionFailed`, and `ServiceUnavailable` to `Throttled`.
   `object_store` retries the whole request on a per-key `SlowDown` or
   `InternalError`, and any other code takes the generic classification
   (`Transient` unless its text reads as a throttle or a timeout), which is
   retryable and fails the pass. A whole-request 403 is `AccessDenied` too,
   or `ClockSkewed` when its code is `RequestTimeTooSkewed`, which the sweep
   tolerates the same way.
   A whole-request 404 is not a missing key: `DeleteObjects` addresses the
   bucket and S3 reports a missing key per key, so S3 answers a request-level
   404 when the bucket itself is gone (`NoSuchBucket`). Only a `NoSuchKey`
   code reads as the missing-key success there; any other code, or none, is
   `Permanent` and fails the pass. It runs three delete loops in order over
   every cleared chain in the pass: every chain's input commit records first, then every
   chain's input data objects (its L0 data and pre-rewrite L1 segments),
   then every chain's own compaction or rewrite records last, so a rewrite
   record outlives every input it superseded. A refused delete stops only
   the chain it belongs to: that chain's later keys are left for a later
   pass, in every loop, and every other chain in the pass is still
   collected. A pass in which every delete it attempted was refused still
   fails with the first refusal, so a credential without delete permission
   stalls the unit rather than passing quietly. A refusal on a chain's
   input commit record therefore leaves that chain's L0 data in place until
   the refusal is lifted; a refusal on a chain's own compaction or rewrite
   record is met only after the pass has deleted that chain's input records
   and their data, so it holds only that record, and any above it. The
   crash ordering the sweep is built around, a record outliving the
   objects it superseded, is preserved either way.

   **A lock on the catalog family.** `t/*/catalog/*/*` reaches more than
   the HEAD pointer and its versions: the same pattern covers the
   snapshot parts under `catalog/<signal>/snap/` and the name-postings
   and column-statistics objects under `catalog/<signal>/idx/`
   (docs/catalog-and-mvcc.md, object layout). Those are swept. Every fold
   writes new content-addressed objects and swaps HEAD, and
   `sweep_unreferenced_catalog_objects`
   (`crates/ravel-maintain/src/sweep.rs`, driven in production by
   `services/ravel-server/src/maintain.rs`'s maintenance tick) deletes
   every object under those two prefixes that the current HEAD no longer
   names, once it is older than `protection_horizon`. A compliance-mode
   retention on the family therefore has a cost, and for some tenants
   part of that cost is a genuine erasure bound.

   Not every catalog object is alike here. The snapshot entries and the
   part header inside a snapshot part, and the name postings, carry
   identities, hashes, counts, timestamps, and metric names only, never a
   string label or attribute value (a snapshot entry's numeric stamp is in
   the next paragraph; the HEAD pointer is not in this list, see "HEAD
   holds key-index slice bounds" below): that is what ADR-0064's Context
   establishes, and it
   enumerates exactly `SnapshotEntry`, `SnapshotPartHeader`, and name
   postings (ADR-0064 Context, plus its §7 requirement that subject
   identifiers never appear inside metric names). The per-part
   column-statistics objects post-date that ADR and were never analysed
   there, and they do hold values. A `ColumnStat` carries a `ColumnValue`
   min (field 5), a `ColumnValue` max (field 6), a repeated `DictEntry`
   dictionary of values each with its count (field 8, with field 7
   saying whether it is present), and for an
   `I64` column an optional exact `sum` (field 9, omitted when the sum
   overflows `i64`); a `ColumnValue` admits `str_utf8` and `bytes_val`,
   and `i64` and `b` as well (proto/ravel/catalog.proto). The fold tallies
   a declared `Str` or `Bytes` column exactly, and a declared `I64` or
   `Bool` column the same way: its distinct-value dictionary with a count
   per value, its exact min and max, and for `I64` its exact sum
   (`crates/ravel-catalog/src/column_stats_build.rs`; the dictionary is
   kept only up to 10,000 distinct values a segment and dropped past that
   cap, and a fold can also drop dictionaries to fit the object's byte
   ceiling (ADR-1413), while the min, max and sum are kept, so a subject
   value can sit in the extrema of a high-cardinality column with no
   dictionary). A tenant
   may declare any attribute key, `user.id` among them, as a `STR` typed
   attribute column whose key is the SQL column name verbatim
   (proto/ravel/sys.proto, `TypedAttrColumn`). Those objects are written as
   `t/<hash>/catalog/<signal>/idx/*.cstat`
   (`crates/ravel-catalog/src/fold.rs`), inside the `idx/` prefix this
   sweep lists.

   Numeric values are covered too. A retained stamp on a commit record, a
   compaction record or a snapshot entry holds the min and max of each
   declared `I64` and `BOOL` column over the rows it covers, and can hold
   its sum and zero count too (the sum for `I64` only; ADR-4628,
   docs/catalog-and-mvcc.md). A sum can recover an erased value: the
   pre-rewrite sum less
   the sum over the rows the rewrite kept is the sum of the erased rows,
   which for one erased row is its exact value. The erasure guarantee
   covers numeric values (ADR-4628, question 6a; ADR-0064, declared-column
   stamp amendment), so the catalog-keyspace `R` modifier applies to a
   tenant with any declared `I64` or `BOOL` column, not only to one with a
   `STR` or `BYTES` typed attribute column. A replaced `.csnap` part is
   swept by the same rule as a `.cstat`: the sweep lists `snap/` beside
   `idx/`, keeps what HEAD names, and deletes the rest past the
   `protection_horizon` age gate (`sweep_unreferenced_catalog_objects` in
   `crates/ravel-maintain/src/sweep.rs`), so the bound below holds for a
   locked `.csnap` part's stamp, with `T_w` that part's `last_modified`. A
   locked commit or compaction record's stamp goes with the record, inside its
   `max(bound + E_v, R)` bound.

   **HEAD holds key-index slice bounds.** Each part ref in HEAD
   (`SnapshotHead.parts`, field 6) carries one `SnapshotKeyIndexLeafRef` per
   (field, key slice) of that part's key-index leaves
   (`SnapshotPartRef.key_index`, field 8), and each ref copies its leaf's
   slice bounds, `key8_lo` and `key8_hi` (fields 6 and 7, an inclusive
   slice; proto/ravel/catalog.proto). A field's slices tile `[0,
   u64::MAX]`, so the outer slice bounds are 0 and `u64::MAX`. The fold cuts
   between two neighbouring `key8` values of the part, `k_lo < k_hi`: within
   a pass when the next `key8`'s entries would take the leaf body over its
   ceiling, and between passes when the field holds more than its share of
   the build's pair budget and gives up its highest `key8` run, which ends
   that pass and starts the next (docs/catalog-and-mvcc.md, "Per-part
   key-index leaves"; `split_sorted` and `choose_slice_cut` in
   `crates/ravel-catalog/src/snapshot_format/kidx.rs`, `FieldBuild::cut`,
   `end_key_index_pass` and `key_index_pass_slices` in
   `crates/ravel-catalog/src/fold.rs`). At a cut `c` the later slice's
   `key8_lo` is `c` and the earlier slice's `key8_hi` is `c - 1`. In a HEAD
   this build writes, where the two keys differ by 3 or more, `c` is the
   value with the most trailing zero bits in `k_lo + 2` through `k_hi - 1`
   (ADR-4747 decision (g)), so the inner bound lies strictly between the
   two keys and neither bound is a key. It still confines each neighbour to
   an interval of `2^t` values, `t` the cut's trailing zero bits: `k_hi`
   lies in `c + 1` through `c + 2^t` and `k_lo` in `c - 2^t - 1` through
   `c - 2`. For hashed keys and trace ids neighbouring keys are far apart
   and so the intervals are wide; for an `I64` field with small gaps they
   are a few values, and one when the cut is odd. Where the two keys differ
   by less than 3 (a dense `I64` column, rarely a hashed field), `c` is
   `k_hi`: the later bound is a key and the earlier that key less one. A
   cut at the leaf body ceiling sees only the covered entries' keys, so a
   bound can also equal the key of an entry uncovered for the field, which
   is no neighbour. Leaves and HEAD versions written before this rule keep
   inner bounds that are a key and that key less one until the part is
   re-encoded or rebuilt or the version replaced, and a locked HEAD version
   keeps them until its retain-until. What a `key8` gives back depends on
   the key type (`crates/ravel-codec/src/key_idx.rs`): an `I64` `key8` is
   the value's sign-flipped big-endian bit pattern, which is reversible, so
   a bound at a key gives back the value and a bound near one an interval
   of values; an `Id16` (`trace_id`) `key8` is the first 8 bytes of the
   trace id verbatim; a `Str` or `Bytes` `key8` is the first 8 bytes
   of an unkeyed blake3 of the value, which confirms a guessed value. A
   leaf's `key8` values are subject values (ADR-0064, kidx subject-values
   amendment), and the erasure guarantee covers numeric values (ADR-4628,
   question 6a), so an `I64` bound is one as well.

   Which tenants this reaches follows from which fields the fold indexes
   (`declared_key_index_fields` in `crates/ravel-catalog/src/fold.rs`), with
   the leaf build on, its default in both binaries that fold. A logs tenant
   indexes the key-index columns it declares (`I64`, `STR` or `BYTES`, never
   `BOOL`) and `trace_id` when `index_trace_id` is set; a logs tenant with
   neither gets no leaves. A logs tenant with either also gets leaves for
   every other field a KEY_IDX section of its log objects names, such as a
   column it indexed earlier, because the fold indexes those fields too
   (docs/catalog-and-mvcc.md, "Pair budget"). A spans tenant always indexes
   `trace_id`. A
   metrics tenant indexes `label_value`, the `key8` of every label name and
   value string of each object, when `metrics_label_index` is on, its
   default (`crates/ravel-catalog/src/config.rs`). With
   `metrics_series_index` also on, off by default, it indexes the three
   ADR-4146 series-index fields too, and a `series_label` `key8` is the
   first 8 bytes of an unkeyed blake3 of one label name and value pair.
   Only a part whose indexed
   field was cut into more than one slice has an inner bound: one whose pairs
   for that field exceed the field's share of the pair budget (the budget
   split evenly over the fields the build indexes; 8,000,000 pairs by
   default, set with `--fold-key-index-build-max-pairs` on `ravel-server`
   and `--key-index-build-max-pairs` on `ravel-cli catalog fold`), or whose
   leaf body
   for that field would exceed the leaf body ceiling (256 MiB,
   `DEFAULT_MAX_KEY_INDEX_LEAF_BODY_BYTES`, a constant with no flag), over
   more than one `key8`, since one `key8` is never split. A field kept in
   one slice has the outer bounds only.

   The current HEAD keeps a part's refs, bounds included, until a fold
   re-encodes that part: a fold carries a part it does not re-encode by
   reference, with exactly the refs the previous HEAD gave it, and an
   erasure rewrite reaches the part through the same reconcile or HEAD
   rebuild the next paragraph names for a `.cstat`. The re-encode cuts the
   slices again over the part's new entries. A new cut between two surviving
   neighbours can still put a bound at the erased value's `key8` or beside
   it: for an `I64` field whose erased value `e` sat between surviving values
   `e - 1` and `e + 1`, the two keys differ by 2, so the cut falls at
   `e + 1` and the slice below ends at `e`, the erased value. Each fold that
   swaps HEAD in the meantime writes a new HEAD version carrying the same
   bounds. On a versioned bucket each replaced HEAD version stays as a
   noncurrent version until the noncurrent-version expiration removes it,
   `E_v` after its replacement, and under a lock until the later of that and its
   retain-until `R`. No erasure step and no maintenance sweep deletes HEAD:
   the unreferenced-catalog sweep lists only `snap/` and `idx/`
   (`sweep_unreferenced_catalog_objects`), and the shipped Maintain template
   denies the delete of `catalog/<signal>/HEAD`.

   So for any tenant with a `STR` or `BYTES` typed attribute column, an
   erased subject's own value can sit verbatim in a `.cstat`, and so can it
   for any tenant with an `I64` or `BOOL` typed attribute column: there it
   sits in the column's min, max or per-value dictionary, and an `I64`
   column's exact sum can recover it as a stamp's sum can. Erasure does
   not rewrite that object in place, and it does not refresh the catalog
   either: the rewrite pass publishes new data objects and a rewrite record
   and drives no tenant-catalog fold of its own
   (`crates/ravel-maintain/src/rewrite.rs`, whose catalog calls are the
   segment-internal catalog a rewrite decodes). The catalog picks the
   rewrite up only when the fold reconciles that hour, through the fixed
   reconcile window or the retention-frontier band, through a targeted
   re-fold request, which a fold that does not advance the watermark runs
   too, or because an operator-asserted seal holds the hour open, which
   every fold then re-lists, or when a HEAD rebuild re-derives every hour
   (`crates/ravel-catalog/src/fold.rs`, docs/catalog-and-mvcc.md "Fold
   reconcile pass", "Targeted re-fold requests" and "Operator-asserted
   seal"). Until one of those runs, the live HEAD still names the pre-rewrite
   part, the sweep keeps that part's `.cstat` precisely because HEAD names it
   (`crates/ravel-maintain/src/sweep.rs`), and the erased value persists
   with no retention involved at all. Only after the reconcile or the
   rebuild is the stale `.cstat` unreferenced, and only then does a
   retention on `t/*/catalog/*/*` start to matter. Even then the sweep does
   not delete it at once: rule 5 deletes an unreferenced catalog object
   only once its `last_modified` age exceeds `protection_horizon` (25 h
   5 min with defaults), so the delete lands at the first sweep after the
   later of the reconcile and that age, which can be about a day after the
   reconcile. That delete succeeds as a delete marker, as for a commit
   record above, so Ravel stops reading it, but the locked version holding
   the value stays in storage until its retain-until `R` has passed and
   the noncurrent-version expiration, `E_v` after the delete, has removed
   it. Counted from the reconcile, the erasure bound for such a tenant is
   `max(max(T_f, T_w + protection_horizon) + S + E_v, R)`, where `T_f` is
   when the fold reconciles that hour (or HEAD is rebuilt), `T_w` is the
   stale object's `last_modified`, `S` is one sweep interval (default
   5 min<!-- pin: server:--maintain-interval-secs -->), and `R` is the locked version's retain-until; it is not
   `max(bound + E_v, R)`. For a `.done` written under the completion
   check's HEAD conditions (docs/deletion-and-gc.md, "The stages in
   detail"), the HEAD that stops naming the objects the request's rewrites
   superseded is written before the `.done`, so the bound counts from the
   `.done`: `max(max(T_done, T_w + protection_horizon) + S + E_v, R)`,
   where `T_done` is the `.done`'s `completed_unix_ns`. No bound counted
   from `.done` is stated for an hour whose bucket holds a retention
   tombstone, which the completion check passes before it reads HEAD
   (ADR-4747, fold race amendment, Residuals item 18), or for a `.done`
   written without the HEAD conditions (docs/consistency-model.md,
   "Selective subject erasure"); for those the bound counted from the
   reconcile stands. While a legal hold covers catalog keys the sweep does
   not delete the objects it covers, and they have no bound (ADR-4747
   decision (c)).

   An older shipped template made this worse than that bound.
   `deploy/iam/maintain.json`'s `DenyDeleteProtected` statement used to deny
   the Maintain role every delete under `t/*/catalog/*/*`, so the
   unreferenced `.cstat` was not deletable at all, whatever the retention
   posture was: the bound was open-ended rather than the one above. The
   current template's `DenyDeleteProtected` denies only `catalog/<signal>/HEAD`, and
   `MaintainDelete` grants delete on `catalog/<signal>/snap/*` and
   `catalog/<signal>/idx/*`, matching what
   `sweep_unreferenced_catalog_objects` actually removes, so the bound
   above is the one that applies under the current templates. An operator
   running a copy of `maintain.json` shipped before this narrowing must
   re-apply it: until then the sweep still refuses its first catalog delete
   every pass, so catalog garbage, including any unreferenced `.cstat`
   holding an erased subject's value, is never reclaimed.

   Scoping the Object Lock mechanism to `catalog/<signal>/HEAD` alone is
   the narrowest catalog lock. It covers the object the immutability
   argument above rests on and keeps the snapshot and index objects under
   `snap/` and `idx/` out of the lock, and it was always independent of the
   IAM deny. It still has a retention half: HEAD holds the key-index slice
   bounds above, and every HEAD version written under the lock keeps them
   until the later of the noncurrent-version expiration and its
   retain-until `R`. For a tenant with erasure obligations, the recommended
   catalog posture is both of these: lock HEAD alone among catalog keys,
   and keep the retain-until on HEAD inside the erasure deadline, as for
   commit records. A HEAD-only lock whose retain-until passes the deadline
   keeps the slice bounds past the deadline. ADR-4747 decision (b) records
   this rule and the comparison below.

   What stays after an erasure under each catalog posture, on the
   versioned bucket Object Lock needs. In every posture the current HEAD
   keeps a part's slice bounds until a fold re-encodes that part, and each
   replaced HEAD version counts from its replacement:

   | Catalog posture | What stays after an erasure | Until |
   |---|---|---|
   | No retention on catalog keys | Replaced HEAD versions with their slice bounds; stale `.csnap`, `.cstat` and `.kidx` objects | For a HEAD version, `E_v` after its replacement; for a stale object, the sweep's delete plus `E_v`: `max(T_done, T_w + protection_horizon) + S + E_v`, or with `T_f` in place of `T_done` where the bound paragraph above says so, and none while a legal hold covers catalog keys |
   | Retention on HEAD only | Each locked HEAD version's inner slice bounds; the stale objects as above | For the bounds, the later of `E_v` after the replacement and `R`; the stale objects as above |
   | Retention on the whole family | Every carrier this section lists | The later of `E_v` after the replacement or delete, and `R` |

   A lock on the whole catalog family rather than HEAD alone does not
   stall this sweep: Object Lock refuses none of its deletes, for the
   delete-marker reason above. What does stall it is a refusal from a deny
   policy or a missing `s3:DeleteObject`, such as the older template's
   deny. The sweep's delete loop propagates the first refusal, so one
   refused object aborts that `(tenant, signal)` pass and the unreferenced
   objects behind it in the same pass are left in place too. The
   production driver logs the failed pass and retries on the next
   maintenance tick, where the same object is refused again, so
   collection of that `(tenant, signal)`'s catalog garbage resumes only
   once the policy is fixed.

   **How the prefix scoping is achieved.** Object Lock has no prefix
   scope of its own. It is enabled once per bucket, at bucket creation,
   together with versioning. Retention then applies per object version,
   in one of two ways: a **bucket default retention**, which reaches
   every object written to the bucket, data objects included, or a
   **per-object retention** set on an individual object version at write
   time or afterwards. So "compliance mode on the protected prefixes"
   means per-object retention on the objects under those prefixes, and
   **no Ravel process ever sets it**. Every Ravel write path writes
   plain objects and stays that way. The scoped posture is an
   operator-run mechanism outside Ravel. Objects under the protected
   prefixes carry per-object retention applied by that mechanism; the
   bucket itself does not lock a prefix. Two shapes satisfy the
   requirement. Both need Object Lock enabled on the bucket with **no
   default retention**, and versioning ON:

   | Mechanism | What it does | Coverage window |
   |---|---|---|
   | Event-driven function | A function subscribed to object-created events, filtered to the protected prefixes, calls the per-object retention API in compliance mode with the chosen retention period. Notifications can be delayed or lost, and objects written before the subscription existed raise none, so the function needs durable retry with a dead-letter queue, a one-time backfill over every existing version under the prefixes, and a periodic reconciliation against an S3 Inventory of all versions that locks anything missed. | Each object is locked within seconds of its creation; a missed event is covered at the next reconciliation. |
   | Scheduled batch job | An S3 Batch Operations job, run on a schedule and driven by an S3 Inventory manifest that lists all object versions (`IncludedObjectVersions=All`) filtered to the same prefixes, sets the same retention on every listed version, current and noncurrent. An entry with no version id is rejected before the job is submitted; a current-version-only manifest leaves noncurrent versions unlocked. | Up to the schedule interval plus the inventory delay plus the job's own execution and retry time. |

   Between an object's creation and the moment the mechanism acts on it,
   the object carries no retention, and any credential that can delete a
   version (`s3:DeleteObjectVersion`) can remove it permanently. That window is the residual exposure of the scoped
   posture. Pick the mechanism whose window your compliance regime
   accepts. The AWS reference for both is
   [S3 Object Lock](https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-lock.html).

   The alternative posture is **whole-bucket**: set a bucket default
   retention and run no mechanism at all. S3 then applies retention at
   write time, so there is no window. The cost is that every data object
   is locked for the retention period. Selective subject erasure and
   retention deletion still succeed as delete markers, so Ravel stops
   reading the object, but they cannot physically remove its locked
   version before that period ends.

Enforcement stays at the bucket/IAM layer (ADR-0042 decision 3): nothing
in this crate can configure Object Lock or lifecycle policy, and
`object_store` 0.14 exposes no API to read either. `S3Store` reads them
itself, with read-only signed GETs of the bucket's `?versioning`,
`?lifecycle` and `?object-lock` configuration (and `?replication` and
per-object `?retention` when asked), using the store's own credentials and
no second SDK. What this crate *can* do is report what a backend
affirmatively discloses, via
[`ObjectLockProbeSource`]/`probe_object_lock` and
[`BucketConfigProbeSource`]/`probe_bucket_config` (see "Runtime
qualification" above) plus `bucket_config_alarms`, which turns an observed
[`BucketConfigProbe`] into `"ALARM:"`-prefixed strings for a genuine
contract violation (point 1's versioning/expiration pairing) and
`"NOTE:"`-prefixed strings where the probe cannot establish compliance. The
multipart-abort rule is REQUIRED (point 3), so its absence is a contract
violation and not an advisory gap; it is reported under `"NOTE:"` because a
backend reached through `ObjectStoreBackend` alone cannot observe the rule, and
the same prefix is kept when `S3Store` does observe it. The prefix reflects
the limits of the probe, never a weaker requirement.

Which answer a caller gets depends on the type it probes. The
`dyn ObjectStoreBackend` impls of these traits report
[`ObjectLockStatus::Unknown`] and every `BucketConfigProbe` field `Unknown`,
since the trait exposes no such query. `S3Store` implements them from the
bucket reads above, so a caller holding the concrete store gets the bucket's
real answers: `ravel-cli store qualify`, `ravel-cli store
verify-protection` and the `ravel-server` startup gate below do. In `store
qualify` the lines stay informational and never change whether qualification
passes, exactly as ADR-0055 §3 designed them. `ravel-server` keeps the base
`S3Store` beside the wrapped handles it builds and reads the bucket's
protection report through it; on every other backend it holds only
`dyn ObjectStoreBackend`, which reports every condition `Unknown`.

`ravel-server --require-bucket-protection` (ADR-0072 decision 3, ADR-1727
decision 5, default OFF, env `RAVEL_REQUIRE_BUCKET_PROTECTION`) turns that
report into a startup gate instead of a print statement, so a deployment
cannot go into production silently unprotected. On S3 it sends three
read-only GETs (`?versioning`, `?lifecycle`, `?object-lock`) and evaluates
seven of the report's conditions: `versioning`, `noncurrent-expiration`,
`expired-delete-marker`, `abort-multipart`, `rule-scope`, `no-foreign-rule`
and `object-lock`. It never asks for `delete-marker-replication` or
`object-retention`.

- Fatal, refusing to start with a typed error that names each condition:
  `object-lock` failed (Object Lock disabled, point 4), `abort-multipart`
  failed (no enabled `AbortIncompleteMultipartUpload` rule of 7 days or less
  covering `t/`, point 3), `no-foreign-rule` failed (point 2), and
  `noncurrent-expiration` failed while `versioning` passed (point 1). The
  server has no expected `E_v`, so it does not compare a covering rule's
  `NoncurrentDays` with one, but the condition still fails on a covering rule
  that also keeps `NewerNoncurrentVersions`, on covering rules that disagree
  on `NoncurrentDays`, and on a rule over part of `t/` that expires
  noncurrent versions sooner than they agree on.
- Every other failed condition (`versioning`, `expired-delete-marker`,
  `rule-scope`, or `noncurrent-expiration` on an unversioned bucket) logs one
  warning and starts.
- Every `Unknown` condition logs one warning and starts. The
  bucket-configuration read is bounded to 10 seconds. With the read-cache
  warm-up's own 10-second bound, which also runs before the main HTTP
  listener binds, that leaves at least 5 seconds before the Kubernetes
  operator's liveness probe can first restart the pod (about 25 seconds after
  it starts); a read that has not finished by
  then leaves every condition `Unknown`. The bound covers that read only: the
  `sys/qualification` read that runs before it is bounded by the store's own
  request timeout and retries, so an endpoint that stalls every request holds
  startup there first.
- Three gauges carry the result: `ravel_bucket_protection_conditions_failed`
  and `ravel_bucket_protection_conditions_unknown` count the seven checked
  conditions observed `Fail` and `Unknown`, and
  `ravel_bucket_protection_unknown` is `1` whenever the unknown count is
  nonzero. All three are set on a refusal too, and read `0` with the flag
  off. A zero failed count is evidence that the bucket passes the seven
  conditions only while the unknown count is also zero.

The three GETs need `s3:GetBucketVersioning`,
`s3:GetLifecycleConfiguration` and `s3:GetBucketObjectLockConfiguration` on
the server's identity. No IAM template under `deploy/iam/` grants them to a
server role, so on AWS a server running under a shipped
template reads every condition `Unknown` and starts with a warning until the
operator attaches those actions.

The Kubernetes operator passes the flag to every `RavelCluster`, so the dev
bucket launchers (the create-bucket Jobs in `deploy/k8s/` and the compose
`createbucket` one-shots) create the bucket with Object Lock, versioning on,
and one enabled whole-bucket rule carrying `ExpiredObjectDeleteMarker`,
`NoncurrentVersionExpiration` and `AbortIncompleteMultipartUpload` of 7 days.

With the flag off (the default), none of this runs. The flag makes an
unprotected production deployment *visible and refusable*; it does not
and cannot make Object Lock or lifecycle policy real in-process: that
capability is still reserved for its own trait-extending ADR per
ADR-0042 decision 3.

## Implementations

1. `MemoryStore`: reference implementation and semantics oracle; strong
   consistency, monotonic etags/versions, injectable clock. Note the fake
   clock defaults to 0<!-- pin-allow: no manifest key: the start of the MemoryStore fake clock -->: GC-grace tests must set it explicitly. Its multipart
   upload buffers parts in the handle (nothing to chunk in process) but
   enforces the same part bounds and produces exactly the object a single
   `put` of the concatenated parts would, from the same etag/version counter.
2. `FaultStore<S>`: wraps any backend; deterministic seeded fault plan
   injecting: timeouts, throttling, partial-write-then-error (object must
   NOT become visible), failed conditional writes, duplicate delivery (op
   applied, error returned, modeling ack loss), corrupt range responses,
   etag change between reads (real bytes under a new etag, so a
   snapshot-pinning caller must abort), `NotFound` blips, transient/permanent
   errors. Every fault site counted; plans scriptable per-operation-index and
   per-key-pattern, and as ordered per-key sequences (a distinct outcome on
   each successive matching call). Completion ordering is controlled by a
   separate, test-only hold-and-release primitive (ADR-0059 decision 5), not by
   the scripted fault plan: `FaultStore::hold` registers a gate that matches a
   call the same way a rule does (`op` + key substring + occurrence) and blocks
   the matching call inside the store until a `GateHandle` releases that
   specific held call. It controls *when* a concurrently in-flight call's result
   becomes visible to its caller, composing with rather than replacing a
   scripted fault. This is a test primitive on the wrapper, not a general store
   capability, and its existence is not a claim that production code depends on
   completion order (it does not, per ADR-0059).
3. `S3Store`: `object_store` crate adapter (AWS S3, plus an S3-compatible
   endpoint such as RustFS via the endpoint override), honoring every MUST
   above. `list`, `list_after` and `list_delimited` do not go through
   `object_store`: they send their own SigV4-signed ListObjectsV2 GET
   (ADR-2637 decision 1) through the same HTTP connector and credentials.
4. `GcsStore` (ADR-3456): read-write adapter over `object_store`'s
   `GoogleCloudStorage` (the GCS XML API), honoring every MUST above with the
   generation as the version token. It sends through the S3 adapter's HTTP
   connector, scoped to the store's own host. `list`, `list_after` and
   `list_delimited` do not go through `object_store`: they send the JSON
   API's `objects.list` through the same connector and credentials
   (`maxResults` is the page size for `list` and `list_after` and 1000 for
   `list_delimited`), returning a page one name short
   rather than sending a second request when the dropped inclusive start
   name is the only shortfall (see "Backend support notes"). Multipart
   through the XML API on `S3Store`'s handle, with the generation as the
   completed version; no upload checksums, no bucket-protection probes (see
   "Backend support notes").
5. `AzureStore` (ADR-4158): read-write adapter over `object_store`'s
   `MicrosoftAzure` (Azure Blob Storage, block blobs), honoring every MUST
   above with the blob's ETag as the version token. It sends through the S3
   adapter's HTTP connector, scoped to the store's own host. `list`,
   `list_after`, `list_delimited`, `head`, `pin_of` and `delete` do not go
   through `object_store`: they send List Blobs, Get Blob Properties and
   Delete Blob through the same connector and credentials. A suffix read is a
   HEAD and an `If-Match` ranged GET, never a suffix range. Multipart is Put
   Block and Put Block List on `S3Store`'s handle; no upload checksums, no
   container-protection probes, and hierarchical-namespace accounts refused
   at construction (see "Backend support notes").
6. `ScratchStore`: process-local, non-durable backend over a local
   directory, the transient run store of ADR-3853 D2. It is a cache and
   nothing else: `open` removes everything the directory held and `wipe`
   empties it, nothing in it is published or read by another process, and
   no durability or recovery path may depend on it. It must never back a
   tenant's data. `open` only clears a directory it owns: one that does not
   exist, is empty, or holds the `.ravel-scratch` marker file a previous
   `open` wrote. Any other non-empty directory is refused as `Permanent`,
   naming the path, before anything is deleted. `open` writes the marker
   after clearing and `wipe` keeps it. Each `/`-separated key segment maps
   to one escaped file name (ASCII lowercase letters, digits, `-` and `_`
   kept, every other byte, ASCII uppercase included, written as `%XX`), so
   no key names a path outside the directory and no two file names differ
   only by case, and a key segment whose escaped name plus its one-byte
   mark exceeds 255 bytes is refused as `Permanent`. A put
   writes a temporary file and renames it into place; conditional puts and
   deletes are decided under one lock, so their outcomes match
   `MemoryStore`'s. It declares the same `Capabilities` as `MemoryStore`
   and gives up none of them, and runs the contract suite at the default
   page size and at 2<!-- pin-allow: example value: the second page size the suite runs at -->.

### Instrumentation decorator

`InstrumentedStore<S>` wraps any backend and counts, per operation, calls, `ok`
count, failures by `StoreError` variant, bytes (returned for `get`, offered for
`put`), and a fixed-bucket latency histogram, read as a snapshot off a shared
`StoreMetrics` handle. Observability only, never correctness-bearing, and a
zero behavior change: every method delegates and forwards its result verbatim,
and `capabilities()` passes straight through, so the startup gate still sees
the wrapped backend's own declaration. `ravel-server`'s `build_store` wraps
whichever backend it built, unconditionally in every mode, and the contract
suite runs its full assertion set through the decorator to prove transparency.

`calls` is completions, not attempts: it counts one per logical operation, so
the `object_store` retry loop that runs *below* this decorator (`RetryConfig`,
default `max_retries = 10`<!-- pin-allow: not a default of this system: the object_store crate -->) is invisible to it: one `get()` that retried nine
times is one `calls`/`get` while the provider bills ten HTTP requests. The
billed count is carried in a separate per-operation `attempts`
counter on the same `StoreMetrics` block. An attempt counts when it is issued,
before any response. The counter is filled in by the S3 adapter's counting
HTTP connector (`S3Store::with_metrics`, installed via
`AmazonS3Builder::with_http_connector`), which records one attempt per HTTP
request `object_store` issues, retries included, and per ListObjectsV2
request the listing's own retry loop issues, which goes through the same
recording on its own redirect-free HTTP client. The two figures
describe the same traffic only when the decorator and the store record into the
same `StoreMetrics` handle: a store built with `S3Store::new` (no
handle) wrapped in `InstrumentedStore::with_metrics` would count `calls` while
recording no `attempts`. `ravel-server` hands one
handle to the base `S3Store` and, under `--tenant-kms-config`, to every
per-tenant KMS-routed store (`KmsRoutingStore::new`); a store built without the
handle would make `ravel_store_attempts_total` under-report for the traffic it
serves.

`attempts` is the billed HTTP request count, not a retry counter. Retries are
one reason it exceeds `calls`, and not the only one: a whole-object read and a
multipart write each issue several HTTP requests per logical call, so `attempts`
exceeds `calls` for `get`/`put` even when nothing retried. Read `attempts` as
what the provider bills, and do not read `attempts - calls` as retry overhead:
retries have their own count, below. The connector wraps the default reqwest
client and delegates unchanged,
so `RetryConfig` and every retry behavior above stay exactly as documented:
this observes the loop, it does not alter it. A backend that issues no HTTP
(`MemoryStore`) leaves `attempts` at zero. `ravel-server` exports it as
`ravel_store_attempts_total` beside `ravel_store_calls_total`.

Beside them, each per operation, are the billed counts (ADR-5559 decision 2),
read through `StoreMetricsSnapshot::billed` and `TaskMetricsSnapshot::billed`.
`ravel-server` renders them on `/metrics`: the kind of an attempt as a `kind`
label on `ravel_store_attempts_total`, and the others as
`ravel_store_retries_total`, `ravel_store_cancelled_total`,
`ravel_store_wire_bytes_sent_total` and `ravel_store_wire_bytes_received_total`.
In those four families a count that reads `NotCounted` has no series; it is
never rendered as zero.

- `attempts` by kind: `whole`, `range`, `multipart_create`, `multipart_part`,
  `multipart_complete` or `multipart_abort`, read off each request. The kinds
  of an operation sum to its `attempts`. An abort counts under `put`. The
  requests of an upload the caller drives through `put_multipart` count under
  `put` and add no `calls`.
- `retries`: attempts that sent a request again because an earlier send of it
  failed, the ranged GET that fetches the rest of a cut body included. The
  adapter marks each request it makes and the connector counts every send after
  the first inside one mark, so the ranged GETs of a split read and the requests
  of a multipart upload are not retries. A call the caller makes again is a new
  call. An operation with an attempt that cannot be told either way (one
  recorded through `StoreMetrics::record_attempt`) reads as not counted.
- `cancelled`: calls whose future was polled and then dropped before the backend
  answered, recorded by `InstrumentedStore` whether or not a request had gone
  out. A dropped call is not in `calls`, and `calls + cancelled` is the calls
  issued and since completed or dropped. Requests the dropped call had issued
  stay in `attempts`.
- `wire_bytes_sent` and `wire_bytes_received`: request-body bytes once per
  attempt that offered them, and response-body bytes as they are read, listing
  pages and error bodies included. Header, TLS and framing bytes are in neither.
  A body nobody reads adds nothing: `object_store` drops the error body of an
  attempt it retries on an error status (it reads, and so counts, the body of
  a 200 answer that carries an error, as CompleteMultipartUpload can),
  `GcsStore`'s listing client reads no error body, and
  `AzureStore`'s reads one only when no `x-ms-error-code` header names the code.
  `bytes` stays the payload of the call.

The connector also times each request it counts, in a histogram read through
`StoreMetrics::attempt_latency` by operation and by `Sent`: `first` for the
first send of a request in a store call, `retry` for a resend inside that call,
`unknown` for one sent outside any mark. `ravel-server` renders it as
`ravel_store_attempt_seconds`, with one observation for each request:

- Every request is timed until its response headers. Reading a GET's body is
  not in it, and neither is the body of a multipart completion, which is
  counted under `put` and can carry its result, or an error, after a 200.
- A response with an error status and a request that failed are observed like
  any other, and a request dropped while open is observed with the time it was
  open.
- The connector passes a credential request to another authority through without
  counting it, and does not time it either.
- With no request in flight, an operation's count summed over `sent` is the
  requests the connector counted in `attempts`, and the count under `retry` is
  `retries`. While `retries` reads as not counted, only the histogram has the
  split.

A flush that `ravel-ingest` retries is a new store call, so its first request is
under `first`. The histogram beside it, `ravel_store_latency_seconds`, times
whole store calls: a call of 5.2 s can be one slow request, or one that hung 5 s
and a fast resend. A `put` request that was open 1 s or more also writes a DEBUG
event, `store request slow`, with the path of its URI (`key`), `sent`, `outcome`
(the status, the error kind or `dropped`), `open_ms` and, when it was answered
and the transport gives it, `remote_addr`.

`cancelled` and `retries` are not derived from `attempts` minus `calls`: that
difference also holds the fan-out of a split read, multipart requests, settling
HEADs and the attempts of cancelled calls. Failures by class count failed calls
and not refused attempts: a create-if-absent put that lost is one
`AlreadyExists`, a compare-and-swap that lost is one `PreconditionFailed`, and a
503 that a retry got past is in no class.

Each billed count reads as a figure or as `Count::NotCounted`, so a store that
does not record one is told apart from a zero:

| Store | kinds, `retries`, wire bytes | `cancelled` |
|---|---|---|
| `S3Store`, `GcsStore`, `AzureStore` | counted | not counted |
| the same under `InstrumentedStore`, on one handle | counted | counted |
| `MemoryStore` under `InstrumentedStore` | not counted | counted |

A request sent outside any operation counts under task `unattributed` and the
operation its HTTP method names: `put` for PUT, POST and a multipart abort,
`head`, `delete`, and `get` for the rest.

Each of these per-operation counts is kept per issuing task as well (ADR-5559
decision 1): `calls`, `ok`, failures by class, `attempts`, the billed counts,
`bytes` and the latency histogram with its total. The task is a `StoreTask`
(`crates/ravel-object-store/src/store_task.rs`): `ingest`, `compaction`,
`maintenance`, `fold`, `resolve`, `plan`, `probe`, `scan`, `harness`, `control`
or `unattributed`. It is a property of the store handle.
`ForTask::for_task(task)` on a shared store returns a handle that forwards to
that store, records into the same `StoreMetrics`, and counts its calls under
`task`. `ForTask::for_query()` returns one whose calls each count under the
`GetPhase` in scope when the call is issued, for every operation and not only
for a GET. A call through a handle nobody tagged, or through a query handle
outside any phase, counts under `unattributed`.

No existing count changes meaning. `StoreMetrics::snapshot` returns the
per-operation totals as before, and each is the sum over task;
`StoreMetrics::task_snapshot(task)` returns one task's share. The store-wide
totals `get_unverified` and `list_unaddressable`, the bucket-protection
control plane's block, the `get_latency` histograms and the request histogram
(`attempt_latency`) have no task. On
`/metrics` the per-operation counters (`ravel_store_calls_total`,
`ravel_store_attempts_total`, `ravel_store_ok_total`, `ravel_store_errors_total`
and `ravel_store_bytes_total`) and the billed counts
(`ravel_store_retries_total`, `ravel_store_cancelled_total`,
`ravel_store_wire_bytes_sent_total` and
`ravel_store_wire_bytes_received_total`) carry a `task` label,
`ravel_store_latency_seconds` is rendered summed over task, and
`ravel_store_attempt_seconds` carries `mode`, `op` and `sent`.

`ravel-server` tags its handles where it starts its subsystems (`TaskStores` in
`services/ravel-server/src/store.rs`), on the outside of the two class handles
of `ClassedStore`, so that one scheduler stays shared. Its read path uses a
`for_query` handle, and `Catalog` runs a resolve, its LISTs included, in the
`resolve` read phase. The calls of a fold go through a second handle, tagged
`fold` (`Catalog::with_fold_store`), and those of a compaction through one
tagged `compaction` (`CompactorConfig::compaction_store`). `unattributed` is
expected to be zero in a server: a count there is a handle or a read that
nobody named.

`ravel-cli` tags the store of each command where it builds it. `TaskStores` in
`services/ravel-cli/src/store.rs` hands out tagged handles and has no accessor
for the untagged store. `store qualify` and `store verify-protection` take a
`BuiltStore` from the same module instead: its data-plane handle is tagged
`control`, and the concrete S3 store beside it is private, used only for the
bucket-configuration probes, which have no task, and for the store's
`get_unverified` count. A command that only reads counts under `harness`,
whatever group it is in, unless what it reads is control state or it is
`sql explain`:

| Task | Commands |
|---|---|
| `fold` | `catalog fold`, with its catalog resolves and with `--rebuild-key-index`; the preflight and the fold of `load --fold-after-load` |
| `maintenance` | the `maintain` commands that write (`compact-bucket`, `compact-tenant`, `sweep` and `migrate`), `commit reconstruct`, `parquet sweep` and `parquet repair` |
| `compaction` | the bucket compactions of `maintain compact-bucket` and `maintain compact-tenant` |
| `ingest` | `load` |
| `harness` | `segment inspect`, `rlog inspect`, `rlog footprint`, `rspan inspect`, the `commit decode` commands, the `inspect` commands, `catalog inspect`, `catalog list`, `catalog verify`, `body-path suggest`, `parquet ls`, `erase verify`, `export`, `store inventory`, `store probe-create`, which lists and deletes through it, and `maintain status`, `backlog`, `copy-census`, `audit-versions` and `verify-custody` |
| `control` | `compat`, `hold`, `erase submit`, `erase status`, `gc-config`, `provision`, `tenancy`, `tenant token`, `tenant parquet-grant`, `ipcrypt`, `idem`, `typed-attr-column`, the other `body-path` commands, `clustering-key`, `bloom-scope`, `store qualify`, `store verify-protection`, and the reads of `agents` |

A command that can write keeps its task when it is run to write nothing, as with
`--dry-run` or as `parquet repair` with no delete flag. `sql explain` takes a
`for_query` handle, so its resolve and its scans count under their read phases. The read of `sys/tenancy` that precedes a command that
hashes a tenant or writes counts under `control`, whichever task the command
has. `catalog fold`, `maintain backlog` and `maintain copy-census` print their
calls by task as `store_calls_by_task`. That count starts after the
`sys/tenancy` read, after the calls on the key-epoch record of
`--tenant-kms-config`, and after the HEAD of `sys/compat` that `catalog fold`
sends before it builds the KMS store when it is given both
`--metrics-series-index` and `--tenant-kms-config`. All of these count under
`control` and none is in the report. The fold then sends a HEAD of `sys/compat`
of its own, under `fold`, which is.

Some calls count under a task whose name does not say so:

- The Ravel Agents store, the query audit pipeline and the alert evaluator's
  records count under `control`, although a tenant's request or rule can cause
  them. No task of ADR-5559 fits them, and they are not on the ingest, query or
  maintenance path that the cost ledger ranks.
- The SQL Parquet path reads its table manifests and grants through one handle
  with the fixed tag `resolve`, because it reads them outside any read phase.
  DDL uses the same handle, so the manifest PUT of a statement, and the PUT and
  the DELETE of the probe that refuses Ravel's own bucket as a table location,
  count under `resolve` too.
- The scrubber's reads count under `maintenance`, those of a snapshot's HEAD,
  parts and postings included: `verify_seal_divergence` and
  `load_covering_postings` read through the store they are passed, and the
  catalog beside it only decodes. One read of the scrub loop is not: each cycle
  it reads the maintain workers' live set under `control`.
- The maintenance loop reads and writes its `sys/maintain/` heartbeats and memo
  snapshots, and reads `sys/compat` at the start of a compatibility tick, under
  `control`. The late-write pass and the certification of the same tick
  (`run_family` in `services/ravel-server/src/compat_maintain.rs`) are an
  exception: `late_write_pass` and `certify` in `ravel-maintain` take one store
  for `sys/compat`, `sys/gc`, the certify cursor under `sys/maintain/certify/`
  and the tenants' objects, so all of their calls count under `maintenance`. So do the
  calls of the loop's two registry reaps, of dead query workers under
  `sys/query/workers/` and of dead gateway processes under
  `sys/gateway/workers/`.
- Two rewrites count under `maintenance` and not under `compaction`, although
  each writes a bucket's data again as a compaction does: the erasure rewrite
  (`erasure_rewrite_bucket`, called with the loop's own store in
  `services/ravel-server/src/maintain.rs`) and the background format migration
  (`background_migrate_unit`, called with that store in
  `services/ravel-server/src/compat_maintain.rs`). `ravel-cli maintain migrate`
  counts under `maintenance` too.
- `ravel-cli commit reconstruct`, which writes lost commit records again, and
  `parquet repair`, which deletes forged manifest versions, count under
  `maintenance`: each repairs stored state. `parquet ls` only reads, so it
  counts under `harness`.
- The key-epoch record that a `ravel-cli` command given `--tenant-kms-config`
  reads, and writes to finish a first key configuration a server began, counts
  under `control`. So does the tenant's config, which `sql explain` reads before
  its statement runs.

The fold handle is chosen by a `tokio` task-local that is set while the fold is
polled, so a spawned task that asked the catalog for a handle would get the
catalog's own. The test
`the_catalog_spawns_no_task` in `services/ravel-server/tests/metrics_endpoint.rs`
fails if a line of `ravel-catalog`'s non-test source names a spawn or a
`JoinSet`, with one exception: the rollup builder takes the fold's handle before
its one spawn and moves it in
(`every_request_of_a_pass_goes_through_the_fold_handle`). The test reads the
source text, so it does not see a spawn made through a helper of another crate.

The tagged handle carries the tag across a `tokio::spawn`, and installs it in a
task-local for the duration of each call, where `InstrumentedStore`, the
scheduled `ClassedStore` handles and the HTTP connector read it. So the tag
belongs on the outside of the decorator chain, and a decorator that awaits the
inner call in place keeps it with no code of its own; one that ran the inner
call on another task would drop it to `unattributed`. When several handles in a
chain are tagged, the outermost tag counts. For a decorator that wraps a tagged
handle, `ObjectStoreBackend::issuing_task` reports the wrapped handle's task:
`InstrumentedStore` and the scheduled handles count under it, and
`KmsRoutingStore` runs a routed write under the task of its default store. The
method defaults to `None`, so a decorator in another crate that does not forward
it hides a tag further in from the layers outside it.

The decorator also counts, store-wide, every unaddressable key and common
prefix a successful listing skipped: `page.unaddressable` for `list` and
`list_after`, and `unaddressable` plus `unaddressable_prefixes` for
`list_delimited` (`StoreMetrics::record_list_unaddressable`, read back as
`StoreMetrics::list_unaddressable` and
`StoreMetricsSnapshot::list_unaddressable`). It is recorded here and nowhere
else, so a listing that passes through several layers counts once.
`ravel-server` exports it as `ravel_store_list_unaddressable_total`, a
counter labelled `mode` only. A key listed on every pass counts on every
pass; the warning log is the per-key signal.

Every `get`, `get_pinned` and `get_with_pin` call through the decorator also
records two durations into `StoreMetrics::get_latency`
(`crates/ravel-object-store/src/get_latency.rs`): time to last
byte, from the clock reading before the inner call to the call's return, and
time to first byte, from the same reading to the instant the backend reports
the response headers through `get_latency::mark_first_byte`. `S3Store` and
`ExternalStore` mark it when `object_store`'s request future resolves, before
the body is read, for whole-object and ranged reads alike; a backend that does
not mark (`MemoryStore`) records first byte equal to total. A successful call
is bucketed by its requested byte count (the range length, the suffix length,
or the bytes returned for a whole-object read): below 4 KiB, power-of-two
spans from 4 KiB to 64 MiB, and above 64 MiB. A failed call is counted, with
its total latency, in its phase's `failed` row and in no size bucket. The read
phase comes from a `tokio` task-local the caller sets with
`InGetPhase::in_get_phase`; `ravel-query`'s RSEG, RLOG and RSPAN fetchers set
it around every GET they issue, `Catalog` sets it around a resolve, and a GET
issued outside any scope is counted as `unattributed`. One call is one request:
a caller's retry is a second call in whatever phase is in scope, and a retry
inside `object_store`'s own loop is part of the one call's latency (and one more
`attempts`). Each histogram holds whole microseconds in
240 log-scale slots, eight per power of two up to about 71 minutes, so a
reported quantile never understates the true one and, below that, overstates
it by at most 12.5%; `max` is exact.

The contract suite in `crates/ravel-object-store/tests/contract.rs` runs
against `MemoryStore`, `FaultStore`, `ScratchStore`, `GcsStore` and
`AzureStore` (the last two on their in-process fakes) in every run, and
against `S3Store` on the gated endpoints, multipart included (`assert_multipart_upload` is part of
`run_contract_suite`, written against the trait so it holds for the oracle, the
wrappers, and a real endpoint alike). Two multipart assertions are S3-shaped and
run only against a live endpoint: the composite `"<digest>-<partcount>"` ETag,
which proves the parts really went out as parts rather than being buffered into
one PUT, and `put()`'s own threshold switch. The `S3Store` case is gated on
`RAVEL_RUSTFS_URL`; the CI
`object-store-contract` job (`.github/workflows/ci.yml`) stands up RustFS,
creates the bucket, sets that variable, and asserts the gated test executed
rather than skipping. This job is required: S3 is a durable backend Ravel
ships, so an adapter regression must fail CI.

`crates/ravel-object-store/tests/s3_http_faults.rs` covers what neither the
contract suite nor `s3.rs`'s classification unit tests can: the retry, backoff,
and multipart behavior `S3Store` exhibits *on the wire*. It stands up a fake S3
endpoint (axum, loopback, ephemeral port), points `S3Store` at it through the
ordinary `S3Config::endpoint` override, and scripts per-request faults --- 503,
429, a `SlowDown` error body as both a 503 and the 200-with-error body S3
documents for `CompleteMultipartUpload`, 403 `AccessDenied`, a connection
dropped mid-response, and a multipart sequence failing after some parts
succeeded. Because the endpoint records every request with a timestamp, the
assertions are on what the server saw: a throttled GET/PUT is really re-sent, a
403 is really sent once, the pause between attempts really grows, and a failed
multipart upload really leaves no object at the key. No live endpoint and no
Docker, so it runs in the default `cargo test`, unlike the endpoint-gated
assertions above.

### Request tally (ADR-5171 decision 1)

`attempts` is one counter per `StoreMetrics` handle, shared by every caller of
the store. `RequestTally`
(`crates/ravel-object-store/src/request_tally.rs`) is the same count for one
call: the caller of a store operation wraps the call's future in
`RequestTally::scope` and reads `RequestTally::requests` when it returns, on
success or on error. The handle stays readable after the wrapped future is
dropped part-way and reads the requests issued up to then. No trait method and
no field of `GetOutcome` carries the count. The callers that install a tally
are the sites in `ravel-catalog` and `ravel-query` that charge a query for a
GET: the catalog's resolve funnel (`Catalog::guarded_get`), the metrics, logs
and spans fetchers, the uncached key-index leaf reader (`StoreLeafReader`) and
the pinned-record resolver (`ReconstructingSegmentResolver`). Each wraps the
one store call in `ravel_catalog::tallied_get`, which adds the tally less one
to the query's extra GET requests (ADR-5171 decision 2). The sites in
`ravel-sql`, `ravel-parquet` and `ravel-server` that charge a query for a GET
install none.

What it counts: the HTTP requests issued under an operation while the call
ran (which requests run under none is listed below).

- Each request of a split whole-object read. On `S3Store` a `GetRange::Full`
  read of an object above `S3HttpConfig::max_whole_read_bytes` tallies
  `ceil(size / cap)`, and 1 at or under it. A caller-supplied range or
  suffix is not split there: one larger than the cap tallies 1.
- Each retry `object_store` makes inside the call: a request answered with a
  retried status, and the ranged re-request for the rest of a response body
  that was cut mid-stream, on a whole-object read and a caller-supplied range
  alike.
- Any other request the adapter issues for the call. An `AzureStore` suffix
  read tallies 2, the HEAD that learns the size and the bounded GET, and 2
  more for a round an overwrite between them forces.

These are the requests the adapter's HTTP connector records as `attempts`: it
adds to the tally where it records the attempt. So for one call on a
`StoreMetrics` handle nothing else is using, the tally equals the growth of
`attempts` summed over every operation. That sum can reach past the call's own
operation: an `S3Store` `CreateIfAbsent` put answered 409 settles it with a
HEAD under its own `Head` operation, so the put tallies 2 while `put` and
`head` attempts each grow by 1. Unlike that growth the tally stays per call
under concurrency: two reads that overlap on one store each tally their own
requests.

Which backends fill it: `S3Store`, `GcsStore` and `AzureStore`, which install
that connector. A request the connector does not record as an attempt adds
nothing: one to a host other than the store's (a GCS credential request). The
requests of an upload opened with `put_multipart` are attempts, so they are
tallied, and so is `AzureStore`'s Get Account Information request at
construction. A backend with no connector leaves the tally at 0:
`MemoryStore`, which issues no HTTP request, and the GCS and Azure profiles of
`ExternalStore`, whose clients are built without it. For those two profiles a
0 means not counted: the read did issue requests.

Rules for the caller:

- Install the tally on the task that awaits the store call. It is a `tokio`
  task-local, as the read phase above is. `InstrumentedStore`, a `ClassedStore`
  handle (scheduled or passthrough), `KmsRoutingStore` and `FaultStore` await
  the inner call in place, so a tally installed outside them sees the requests
  of a read issued through them. A future handed to `tokio::spawn` inside the
  scope runs on another task and adds nothing.
- A request counts toward every tally in scope where it is issued, the
  innermost and each one enclosing it, once each. Two nested callers that each
  charge what their own tally reads charge the inner requests twice, so charge
  at one level.
- A request issued with no tally in scope is counted in no tally.

`tally_request()` adds one to the tallies in scope. The connector calls it,
and it is public so that a test store in another crate can call it once per
request it simulates.

### Per-tenant KMS routing decorator

`KmsRoutingStore` wraps a default backend and routes writes (`put`,
`put_multipart`) for a tenant with a configured KMS key to a lazily-built,
cached per-tenant `S3Store` built from the default `S3Config` with only
`kms_key_id` overridden (ADR-0062 decision 1a). Routing is decided per call
from the object key alone: every tenant-scoped key begins with
`t/<tenant_hash_hex>/`, so no trait change and no per-tenant handle threaded
through call sites. Every read (`get`, `head`, `list`, `list_delimited`, the inventory listings),
`delete`, and any non-`t/`-prefixed or malformed-tenant-segment key delegates
unconditionally to the default store: SSE-KMS decryption on GET is
server-side and transparent given `kms:Decrypt`, so a reader never selects a
key. `capabilities()` passes straight through the default store's
declaration, same as the instrumentation decorator.

Per-tenant stores are cached for the process lifetime (`Box::leak`'d to
`&'static`, bounded by the number of distinct configured tenants) so a
`put_multipart` handle can satisfy the trait's lifetime without a
self-referential owner. The cache is keyed by tenant hash together with the
ARN it was built under: registering a new key for a tenant that already has
a cached store (`set_tenant_key`) does not retroactively re-encrypt anything
already written (objects are immutable), but the next write for that tenant
rebuilds the cache entry under the new key rather than silently continuing
to route through the store built under the superseded one.

The contract suite runs `KmsRoutingStore` (wrapping `MemoryStore`, no tenant
key configured) through the full assertion set the same way it does
`InstrumentedStore`, proving the decorator is transparent when no tenant has
opted into per-tenant routing. It does not exercise the routing branch
itself (a live per-tenant `S3Store` has no endpoint under test); routing is
covered by `kms_routing`'s own unit tests instead, including key rotation
and `put_multipart` routing.

### Observed store time

`ObjectStoreBackend::observed_store_time_ns() -> Option<i64>` reports the
store's own clock, in unix nanoseconds, as the backend last observed it
(ADR-1685 decision 1). It is a defaulted method returning `None`, so a backend
with no remote store behind it implements nothing; adding it is not a contract
change for a third-party implementation.

The S3 adapter returns the `Date` header of the **latest** response it
received, parsed as RFC 7231 IMF-fixdate, and `None` before its first response.
The header is read by the same HTTP connector that counts billed requests and
observes stored checksums, because `object_store` 0.14 exposes no response
headers above it. Three properties follow, and callers depend on each:

- **Every response, not only a successful one.** A 503 or a 403 carries the
  store's clock as honestly as a 200, so a process being throttled keeps a
  fresh observation.
- **The latest response wins; it is never a running maximum.** An endpoint or
  proxy that answers one request with a wrong `Date` moves the value, including
  backwards, until the next response corrects it. A maximum would latch that
  one bad header for the life of the process.
- **A missing or unparseable `Date` changes nothing.** The previous
  observation stands rather than being cleared, so a momentary bad header does
  not read as "no observation".

For a store whose `Date` is correct the value is a **lower bound** on the
store's current time, never an estimate of it: the store stamped it before the
response left, nothing advances it by elapsed time, and a leap second (`:60`)
is clamped to `:59` rather than read as the next minute. A wrong `Date` moves
it in the direction of its error. A caller may use it to bound how far *behind* the store its
own clock is (ADR-1685 decision 2 refuses a flush whose reading lags it by more
than the clock-skew allowance), and must not use it to bound how far ahead. It
is arbitrarily stale in a process that has issued no requests, and it costs no
extra request and no new object.

`MemoryStore` returns `None` unless a test sets a value through
`set_observed_store_time_ns`, which is behind the `test-support` feature: the
oracle serves no responses, so it observes no store clock, and deriving one
from the host clock would hand a caller the very clock it is trying to check.

Every decorator in `ravel-object-store` delegates to the store it wraps ---
`InstrumentedStore`, `FaultStore`, `KmsRoutingStore` (to its default store,
which serves every read), the `ClassedStore` class handles, and the `Arc<T>`
forwarding impl --- and so does ravel-server's `SharedKmsStore`, which sits
between `InstrumentedStore` and `KmsRoutingStore` under `--tenant-kms-config`.
A decorator that answered `None` instead would silently
disable the caller's check, since production wraps its backend in several of
them; each delegation is pinned by a test in its own module.

### Read-only external stores (ADR-2040 decision 3)

A Parquet table queried in place lives in a bucket Ravel does not own,
reached with credentials Ravel was granted. `external::ExternalStore` is the
`ObjectStoreBackend` for that bucket, and three properties hold by
construction.

**Identity is `(profile, bucket, key)`, not a URL.** An
`external::ExternalProfile` is a name plus one `ExternalKind` (`S3` with the
`S3Config` connection settings minus the bucket, `Gcs`, or `Azure`), and
`ExternalStore::open(profile, bucket)` binds a profile to one bucket. A URL
is a rendering of the triple, never the identity: two profiles can reach the
same URL with different rights, and the same bytes under a different
endpoint are not the same object. `load_profiles` therefore rejects an empty
name and a duplicate name rather than resolving a duplicate last-one-wins,
because the pinned cache key (`ravel_cache::CacheKey::pinned`) hashes the
profile name and two profiles sharing one would collide two credential sets
into one key. An S3 profile whose endpoint carries a path, a query or a
fragment (anything after the host and port other than trailing `/`s) is
refused at `ExternalStore::open` with `ProfileError::EndpointPath`, because
the adapter sends every request under the endpoint as written and a path
would move the bucket the profile names under another one.

**A profile holds where a secret is, never the secret.** Every credential
value a profile carries is a `SecretSource`: `Env { name }` or `File { path }`
(trailing whitespace trimmed, so a mounted secret with a newline works
unedited). The one credential Ravel never handles itself is the GCS
service-account key file, whose path goes to `object_store`'s builder; it is
still a path and never a key. `SecretSource`'s `Debug` renders
`SecretSource(env, redacted)` or `SecretSource(file, redacted)`, and every
credential enum around it renders its own redacted form
(`GcsCredentials(service_account, redacted)` and so on), so neither a value
nor its location reaches a log line or a panic message. The location is
withheld deliberately: an environment variable's name and a key file's path
are deployment facts, and printing them beside "redacted" hands a reader with
log access the place to look. The `ProfileError::SecretUnavailable` message
names only the kind of source for the same reason. Every `SecretSource`
resolves once, at `open`, so an unreadable one fails there rather than on the
first read. A builder or credential failure inside `ExternalStore::open`
becomes one fixed message per store kind,
`ProfileError::CredentialsRejected` ("gcs credentials could not be loaded for
profile <name>"), and the underlying `object_store` error is dropped rather
than carried as a source: it quotes what the builder was handed, and for GCS
that is the service-account file path.

**Read-only is enforced locally, in the type.** `put`, `put_multipart` and
`delete` refuse with `StoreError::ReadOnly` without touching the network, so
a misconfigured grant cannot become a request against someone else's bucket.
`capabilities()` reports `create_if_absent: false`, `cas_version: false`,
`upload_checksum: false` and `multipart: false`: a caller that selects a
path by capability must never select a write path here. Those flags describe
this store, not the bucket behind it. An external store is consequently never
a candidate for the mandatory-capability check above, which governs the
bucket Ravel writes. On the read side it reports `consistent_read`,
`consistent_list` and `prefix_list` true for every kind, and `suffix_range`
true for S3 and GCS but false for Azure, whose `object_store` client refuses
a suffix range before sending it. Once a file has a manifest entry, the
`ravel-parquet` reader's footer read asks for an explicit range ending at
the pinned size, so it issues no suffix range on any kind. Before that --
`ravel-parquet::snapshot`, building the manifest entry -- no pinned size
exists yet: the first footer read is a suffix read where `suffix_range` is
true, and otherwise an explicit range over the last `min(FOOTER_PREFETCH,
size)` bytes of the size the listing (or a single-object HEAD) reported,
self-correcting with one retry at the size its own response reports if
that listed size was stale, and refusing `FileChanged` if the two reads
still disagree. A listed size of 0, or one that overshoots the object's
real end past what a valid range can express, issues no explicit range at
all on a store without `suffix_range`: one HEAD recovers the real size
instead, refusing `FileChanged` if its ETag disagrees with the listing's
pin and `EmptyFile` if it reports a real size of 0, otherwise re-reading
once at the size it reports. A request count for such a store can
therefore include one HEAD in addition to its footer GETs.

Two probes qualify a grant before anything reads through it, both in
`external::probe`, both fail-closed, and both run at grant creation rather
than on the request path:

- `probe_preconditions(store, key)` qualifies the store for `get_pinned`. It
  takes the object's pin with `pin_of(key)` (the same HEAD-based constructor
  a caller would record, so the probe asserts the identity a caller would
  use), then issues two 1-byte ranged reads, one pinned to that identity and
  one pinned to a wrong ETag. It qualifies only if the first is served and
  the second is refused with `PreconditionFailed`. The failure it returns
  says which half failed: a store that serves the wrong pin ignores
  preconditions (`WrongPinAccepted`), a store that refuses the matching pin
  implements them incorrectly (`MatchingPinRefused`), a store that refuses
  the wrong pin with some other error cannot be read through either
  (`WrongPinWrongError`), and a HEAD that failed means the question was
  never asked (`Head`). Only the object's own identity is pinned, and only
  1 byte is read, because what is being measured is the header. The wrong
  ETag is 16 random bytes rendered as quoted hex, drawn afresh on every
  call, rather than a fixed literal: a store could refuse one known-bad
  string and serve every other pinned read unconditionally, and the probe
  would record that as precondition support. It is quoted because S3 ETags
  are quoted strings, so an unquoted value could be rejected as malformed
  instead of evaluated as a precondition, which would pass the probe for the
  wrong reason. The probe writes nothing to the store it is qualifying.
- `probe_not_ravel_bucket(ravel_store, cleanup_store, candidate_store)`
  refuses a candidate
  that is a Ravel bucket, which would let an external table read Ravel's
  objects across tenants. It reads two keys from the candidate and both must
  come back a clean `NotFound`.
  - The identity read catches Ravel's own live bucket reached under another
    name. The probe writes a random key under `sys/pq-probe/` with random
    contents to Ravel's own bucket and reads that key from the candidate:
    the probe bytes are `SameBucket`. The key is random so no candidate
    holds it by coincidence and the contents are random so a store
    answering every key with one placeholder cannot be mistaken for
    Ravel's own.
  - The tenancy-marker read catches what the identity read cannot: a copy,
    a restore, or a replication target of a Ravel bucket is a different
    bucket that still holds Ravel's objects, and the probe object written
    after the copy was taken is not in it. The probe reads `sys/tenancy`
    (the marker key of ADR-0050) from the candidate, and a candidate that
    serves it at all is refused with `TenancyMarkerPresent`, whatever the
    bytes are: the marker is not parsed, because holding the key is
    already the answer.

  Anything other than a clean `NotFound` or, for the identity read, the
  exact probe payload (an access denial, a timeout, different bytes) is
  `Inconclusive`, which is a refusal. Passing an inconclusive candidate
  would qualify a grant on the strength of an error message.
  Credentials scoped so tightly that
  they cannot read `sys/` answer the marker read with an access denial
  rather than a `NotFound`, so a grant offered under least-privilege
  credentials of that shape is refused. That is the intended trade, because
  the probe cannot tell "you may not ask" from "there is nothing there".
  The probe deletes its own object inline, through `ravel_store`, before it
  returns: after the candidate has answered, on every verdict, and also when
  the put is reported failed, since a put reported failed may have landed.
  A failed inline delete is logged and does not change the result. A drop
  guard, armed before the put is issued and disarmed only when an inline
  delete succeeds, covers the two paths the inline delete does not: the
  future dropped mid-probe (a statement deadline of `CREATE EXTERNAL
  TABLE`), and an inline delete that returned an error. The guard spawns a
  best-effort delete through `cleanup_store` on the current tokio runtime.
  `cleanup_store` must name the same bucket as `ravel_store`; passing the
  candidate there would send a delete to the customer's bucket. A caller
  that counts the probe's requests passes its counting wrapper as
  `ravel_store` and the unwrapped store as `cleanup_store`, so the
  background delete cannot race the cost read. Either delete may name a key
  that was never written, which is safe because `delete` is idempotent (see
  "Operations"). An object is still left behind when the background delete
  fails or the guard fires with no tokio runtime, both logged at warn, and
  when the process exits or is killed before the background delete runs,
  which logs nothing. Nothing in Ravel reaps
  `sys/pq-probe/`, so what bounds that residual leak is whatever lifecycle
  rule the operator sets on that prefix in the bucket itself. Each leaked
  object is 32 bytes.

Both probes have two callers, the ADR-2040 paths that admit a location:
`ravel-cli tenant parquet-grant add` and `CREATE EXTERNAL TABLE`. Each opens
its `ExternalStore` with `ExternalStore::open`, as the Parquet reader does
for the stores it reads tables' files through.

## Rules for callers

- Never infer visibility from a successful data PUT; only commit records
  confirm publication (ADR-0002).
- All GETs of format-bearing bytes verify embedded checksums; etag
  inequality between ranged reads of the same immutable object aborts with
  `Corrupted` (data objects are created with CreateIfAbsent, so rewrites
  cannot produce differing content for one key).
- Every caller passes a deadline; trait impls honor cancellation by drop.
- `S3Store`'s CAS version is the content ETag, derived from the bytes: on
  RustFS, and on AWS S3 for a single-part PUT, a key deleted and recreated
  with identical bytes gets back the version it had, and a CAS holding the
  pre-delete version succeeds. A CAS target must not be recreated
  byte-identically while another writer may still hold an older version. A
  target whose every write carries a per-write random field avoids this, as
  the migrate cursor's nonce does.
- Every read of an object Ravel did not write goes through `get_pinned`
  carrying the identity the catalog recorded for it. A plain `get` of such an
  object is a bug: the key is mutable from Ravel's point of view, so the
  bytes may no longer match the recorded schema and statistics, and the
  pinned cache key is only sound because the read that fills it asserted that
  identity on the wire.
