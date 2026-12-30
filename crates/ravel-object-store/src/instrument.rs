//! Observability-only instrumentation decorator for [`ObjectStoreBackend`]
//! (docs/object-store-contract.md, "Instrumentation decorator").
//!
//! [`InstrumentedStore`] wraps any backend, counts what happened, and returns
//! the wrapped backend's result unchanged. It is **never
//! correctness-bearing**: no counter is read by any durability, visibility, or
//! query-correctness path, and none may become an input to one. Wrapping a
//! backend is a **zero behavior change**: every method delegates, every
//! `Ok`/`Err` value is forwarded verbatim (same bytes, same etag, same
//! `StoreError` variant and message), and [`Capabilities`] passes through
//! untouched, so the server's startup capability gate sees exactly what the
//! wrapped backend reports. If a counter and a caller ever disagree, the
//! caller is right.
//!
//! # What is recorded
//!
//! One [`OpMetrics`] block per [`StoreTask`] and [`StoreOp`] (`put`, `get`,
//! `head`, `list`, `list_delimited`, `delete`), all flat `AtomicU64`s in a
//! single [`StoreMetrics`] shared through an `Arc`. [`StoreMetrics::snapshot`]
//! reads the per-op totals, [`StoreMetrics::task_snapshot`] one task's share.
//! This mirrors `ravel_ingest::metrics`:
//! process-global monotonic totals, with no per-tenant and no per-key
//! dimension (a key is unbounded cardinality, and tenant identity is not
//! visible at this layer).
//!
//! Counting conventions, because the totals are easy to misread:
//!
//! - The task (ADR-5559 decision 1) says who issued the call. It is the tag of
//!   the store handle the call was made through ([`crate::store_task`]): a
//!   handle taken with [`ForTask::for_task`](crate::ForTask::for_task) counts
//!   under that task, one taken with
//!   [`ForTask::for_query`](crate::ForTask::for_query) under the read phase in
//!   scope when the call is issued, and a handle nobody tagged, or a query
//!   handle outside any phase, under [`StoreTask::Unattributed`]. Every count in
//!   an [`OpMetrics`] block has the task dimension: `calls`, `ok`, `errors`,
//!   `attempts` and its kinds, `retries`, `cancelled`, `bytes`, the wire bytes
//!   and both latency figures. The task changes the meaning
//!   of none of them: each per-op figure of [`StoreMetrics::snapshot`] is the
//!   sum over task and counts what it counted before there was one.
//!   `get_unverified`, `list_unaddressable`, the control-plane block,
//!   [`StoreMetrics::get_latency`] and [`StoreMetrics::attempt_latency`] have no
//!   task.
//! - `calls` counts every completed call; `ok` counts the ones that returned
//!   `Ok`. `calls - ok` equals the sum over `errors`, so an error class is
//!   never double counted and no call is missed.
//! - `cancelled` counts the calls dropped before the backend's answer came
//!   back. A dropped call adds to `cancelled` and to no other count of this
//!   decorator, so `calls + cancelled` is the calls issued and since resolved
//!   one way or the other. A call is issued when its future is first polled; one
//!   that is never polled counts as neither. A guard in this decorator records
//!   it, whether or not a request had gone out.
//! - `attempts` counts billed HTTP requests. An attempt counts when it is
//!   issued, before any response, so the requests of a cancelled or failed call
//!   stay counted. This decorator does **not** record it: the retry loops it
//!   would need to see run *below* the [`ObjectStoreBackend`] boundary (issue
//!   #928, ADR-0927 decision 8). The adapters' HTTP connector records one per
//!   request ([`crate::s3`], [`crate::gcs`], [`crate::azure`]), into the block
//!   of the task and operation that issued it. So `attempts` and `calls` share
//!   a block only when the adapter and this decorator are built on one handle
//!   ([`InstrumentedStore::with_metrics`]); the server does that for the base
//!   store and for every per-tenant KMS-routed store
//!   ([`crate::KmsRoutingStore::new`]). A backend that sends no HTTP request
//!   (for example [`crate::memory::MemoryStore`]) leaves `attempts` at zero.
//! - `attempts` split by [`AttemptKind`] says what each request asked for:
//!   `whole`, `range`, or one of the four multipart requests, read off the
//!   request itself. The kinds of an operation sum to its `attempts`. The abort
//!   of a multipart upload counts under `put`, as its other requests do. The
//!   requests of an upload the caller drives through `put_multipart` count here
//!   and add no `calls`.
//! - `retries` counts the attempts that sent a request again because an earlier
//!   send of it failed, including the ranged GET that fetches the rest of a body
//!   that was cut. A call the caller makes again is a new call, and its requests
//!   are first attempts. An adapter marks each request it makes
//!   (`one_request` in `s3/connector.rs`) and the connector counts every send
//!   after the first inside one mark. Where an attempt was recorded that cannot
//!   be told either way ([`StoreMetrics::record_attempt`]), the operation's
//!   `retries` read as not counted.
//! - `cancelled` and `retries` are counts of their own, and neither can be
//!   derived from `attempts - calls`. That difference also holds the ranged GETs
//!   of a split read, the requests of a multipart upload, an adapter's extra
//!   requests for one call (a settling HEAD, a second read for `head` on GCS),
//!   and the attempts of cancelled calls; and a call refused before anything is
//!   sent (an unaddressable key) takes one away.
//! - `wire_bytes_sent` counts request-body bytes, once per attempt that offered
//!   them, so a retried put counts its payload twice. `wire_bytes_received`
//!   counts response-body bytes as they are read off the response, listing
//!   pages and error bodies included. Neither counts header, TLS or framing
//!   bytes. A body nobody reads adds nothing: `object_store` drops the error
//!   body of an attempt it retries on an error status, and reads the body of a
//!   200 answer that carries an error. Both are apart from `bytes`, the payload
//!   of the call.
//! - The counts by kind, `retries`, `cancelled` and the wire bytes are read
//!   through [`StoreMetricsSnapshot::billed`] and
//!   [`TaskMetricsSnapshot::billed`] as a [`Count`](crate::billed::Count): a
//!   figure, or [`NotCounted`](crate::billed::Count::NotCounted). The S3, GCS and Azure
//!   adapters supply all of them but `cancelled`, which a handle counts once an
//!   [`InstrumentedStore`] records into it. So the memory store under this
//!   decorator has `cancelled` and none of the others.
//! - `get_unverified` (`ravel_store_get_unverified_total`) is a store-wide total,
//!   not a per-op block: it counts full-object reads the S3 adapter served
//!   without checking the body against a stored checksum, because the response
//!   carried no `x-amz-checksum-*` header, carried one this adapter cannot
//!   recompute, or arrived as several responses none of which is the
//!   whole object (ADR-1696 decision 3). Like `attempts`, it is recorded by the
//!   adapter's HTTP connector's owner rather than by this decorator, through
//!   [`StoreMetrics::record_get_unverified`]. Zero for a backend that is
//!   neither the S3 adapter nor the GCS adapter. A non-zero and *growing*
//!   value against an endpoint that is supposed to store checksums is the
//!   signal that it is dropping them.
//! - `list_unaddressable` (`ravel_store_list_unaddressable_total`) is a
//!   store-wide total of listed keys and common prefixes a backend classified
//!   unaddressable and left out of a page (ADR-2637): objects no operation can
//!   reach, which an operator deletes with the Maintain credential through an
//!   S3 tool. This decorator records it once per successful `list`,
//!   `list_after` or `list_delimited` page it passes through, so a drain that
//!   re-lists a page counts that page's keys again.
//! - The bucket-protection control plane (ADR-1727 decision 1) has its own
//!   block, [`ControlPlaneMetricsSnapshot`], read with
//!   [`StoreMetrics::control_plane`] and never through [`StoreOp`] or
//!   [`StoreMetrics::snapshot`]. Its read-only GETs are not data-plane calls,
//!   so counting them under `get` or `list` would add attempts that belong to
//!   no store operation.
//!   `requests` counts every GET it sends, before dispatch; `calls` counts
//!   those that got an HTTP response back, whatever its status, so
//!   `requests - calls` is the GETs that got no response at all.
//!   `response_bytes` counts the wire bytes of each response body as received,
//!   error bodies included, before any size check refuses the body; a response
//!   refused on its `Content-Length` reads no body and adds nothing.
//! - `errors[class]` is indexed by [`StoreErrorClass`], one slot per
//!   [`StoreError`] variant. `AlreadyExists` under `CreateIfAbsent` is a
//!   protocol signal rather than a failure (ADR-0002), so a healthy commit
//!   path grows that slot; do not alert on `errors` in aggregate. `errors`
//!   counts failed calls, not refused attempts: a create-if-absent put that lost
//!   is one `AlreadyExists`, a compare-and-swap that lost is one
//!   `PreconditionFailed`, and a 503 that a retry got past is in no class.
//! - `bytes` for `get` is the length of the data actually returned (a ranged
//!   read counts the range, not the object), so a failed `get` adds zero. For
//!   `put` it is the payload length of every attempt, failures included: the
//!   payload is known before the call and those bytes were offered to the
//!   backend whether or not it accepted them. `head`, `list`,
//!   `list_delimited`, and `delete` never move `bytes`.
//! - `latency_micros_buckets` and `latency_nanos_total` cover successes and
//!   failures alike (a slow timeout is exactly the latency an operator wants
//!   to see), measured around the inner call only, so decorator bookkeeping is
//!   outside the measurement.
//! - [`StoreMetrics::get_latency`] holds every `get`, `get_pinned` and
//!   `get_with_pin` call's time to first byte and time to last byte, by
//!   requested size and read phase ([`crate::get_latency`], issue #2976). Both
//!   are timed from the same reading as the per-op latency above, so a GET's
//!   total there and here is the same duration.
//! - [`StoreMetrics::attempt_latency`] (`ravel_store_attempt_seconds`) times each
//!   HTTP request the adapters' connector sends, by operation and [`Sent`], where
//!   `latency_micros_buckets` times the whole call. One call can hold several
//!   requests, so a call of 5.2 s is told apart here as one slow request, or as
//!   one that hung 5 s and a fast resend.
//!   - One observation for every request the connector counts in `attempts`, under
//!     the operation and the [`Sent`] it was counted with. A credential request
//!     the connector passes through uncounted has none, and neither has an attempt
//!     recorded through [`StoreMetrics::record_attempt`].
//!   - The time runs from just before the request is handed to the HTTP client to
//!     the moment the client returns the response head or an error. So a PUT is
//!     timed until the store's answer, and a GET until its response headers: the
//!     read of a GET's body is not in it.
//!   - A response with an error status, and a request that ended in an error, are
//!     observed like any other.
//!   - A request dropped while it is open is observed with the time it was open.
//!   - No request is observed twice: once every call has returned or been dropped,
//!     the connector's `attempts` of an operation, summed over task and kind, are
//!     the observations summed over [`Sent`].
//!   - The observations under [`Sent::Retry`] are the operation's `retries`,
//!     summed over task: both are recorded from one reading of whether the request
//!     had been sent before. Where one is recorded as [`Sent::Unknown`],
//!     `retries` reads as not counted and only this histogram has the split.
//!
//! # Time
//!
//! Time is injected, per the repo's no-`SystemTime::now()` rule.
//! [`MonotonicClock`] is the seam: [`InstrumentedStore::new`] installs
//! [`InstantClock`], which is `std::time::Instant`-based (monotonic, immune to
//! wall-clock jumps), and [`InstrumentedStore::with_clock`] takes a fake for
//! deterministic histogram tests.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use bytes::Bytes;

use crate::attempt_latency::{AttemptLatency, AttemptLatencySnapshot};
use crate::billed::{AttemptKind, BilledMetrics, BilledSnapshot, BilledTotals, Recorders, Sent};
use crate::get_latency::{self, GetLatencyRecorder};
use crate::store_task::{STORE_TASK_COUNT, StoreTask, current_task, task_through};
use crate::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, MultipartUpload, ObjectMeta,
    ObjectStoreBackend, PageToken, PutOptions, PutOutcome, StoreError,
};

/// The operation kinds counted separately. One [`OpMetrics`] block each.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StoreOp {
    Put,
    Get,
    Head,
    List,
    ListDelimited,
    Delete,
}

/// Number of [`StoreOp`] variants; the width of [`StoreMetrics`]'s array.
pub const STORE_OP_COUNT: usize = 6;

impl StoreOp {
    /// Every variant, in `index()` order.
    pub const ALL: [StoreOp; STORE_OP_COUNT] = [
        StoreOp::Put,
        StoreOp::Get,
        StoreOp::Head,
        StoreOp::List,
        StoreOp::ListDelimited,
        StoreOp::Delete,
    ];

    /// Dense array index, stable and `< STORE_OP_COUNT` by construction.
    pub fn index(self) -> usize {
        match self {
            StoreOp::Put => 0,
            StoreOp::Get => 1,
            StoreOp::Head => 2,
            StoreOp::List => 3,
            StoreOp::ListDelimited => 4,
            StoreOp::Delete => 5,
        }
    }

    /// Trait-method name, for labelling an export built on a snapshot.
    pub fn name(self) -> &'static str {
        match self {
            StoreOp::Put => "put",
            StoreOp::Get => "get",
            StoreOp::Head => "head",
            StoreOp::List => "list",
            StoreOp::ListDelimited => "list_delimited",
            StoreOp::Delete => "delete",
        }
    }
}

/// One slot per [`StoreError`] variant, so an error counter never loses the
/// distinction a caller's retry decision turns on (`StoreError::is_retryable`
/// covers `Throttled`, `Timeout`, `Transient`; everything else is terminal).
/// Payloads (`retry_after_ms`, messages) are deliberately dropped: they are
/// unbounded-cardinality label values, and the tracing output already carries
/// them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StoreErrorClass {
    NotFound,
    AlreadyExists,
    PreconditionFailed,
    AccessDenied,
    Throttled,
    Timeout,
    Corrupted,
    InvalidRange,
    Transient,
    Permanent,
}

/// Number of [`StoreErrorClass`] variants; the width of the `errors` arrays.
pub const STORE_ERROR_CLASS_COUNT: usize = 10;

impl StoreErrorClass {
    /// Every variant, in `index()` order.
    pub const ALL: [StoreErrorClass; STORE_ERROR_CLASS_COUNT] = [
        StoreErrorClass::NotFound,
        StoreErrorClass::AlreadyExists,
        StoreErrorClass::PreconditionFailed,
        StoreErrorClass::AccessDenied,
        StoreErrorClass::Throttled,
        StoreErrorClass::Timeout,
        StoreErrorClass::Corrupted,
        StoreErrorClass::InvalidRange,
        StoreErrorClass::Transient,
        StoreErrorClass::Permanent,
    ];

    /// Classify an error. Total over [`StoreError`]: adding a variant there
    /// fails to compile here rather than silently landing in a catch-all.
    pub fn of(err: &StoreError) -> Self {
        match err {
            StoreError::NotFound => StoreErrorClass::NotFound,
            StoreError::AlreadyExists => StoreErrorClass::AlreadyExists,
            StoreError::PreconditionFailed => StoreErrorClass::PreconditionFailed,
            StoreError::AccessDenied(_) => StoreErrorClass::AccessDenied,
            // A 403 the store sent; it counts where every other 403 does.
            StoreError::ClockSkewed(_) => StoreErrorClass::AccessDenied,
            StoreError::Throttled { .. } => StoreErrorClass::Throttled,
            StoreError::Timeout => StoreErrorClass::Timeout,
            StoreError::Corrupted(_) => StoreErrorClass::Corrupted,
            StoreError::InvalidRange(_) => StoreErrorClass::InvalidRange,
            StoreError::Transient(_) => StoreErrorClass::Transient,
            StoreError::Permanent(_) => StoreErrorClass::Permanent,
            // The drain helpers ([`crate::list_all`]) synthesize these when a
            // backend violates the listing contract; they never flow through
            // this decorator, which records raw `list` results, not drain
            // outcomes. They are permanent, non-retryable client-side failures,
            // so they classify as `Permanent`. Named explicitly, not via a
            // wildcard, so a future variant still fails to compile here.
            StoreError::ListRepeatedToken { .. }
            | StoreError::ListPageCeiling { .. }
            | StoreError::ListOrderViolation { .. } => StoreErrorClass::Permanent,
            // A key the adapter would rewrite before sending (ADR-2637): no
            // retry and no other backend state makes it addressable.
            StoreError::UnaddressableKey { .. } => StoreErrorClass::Permanent,
            // A capability the backend does not have, and a mutation of a
            // store opened read-only: both are client-side configuration
            // failures that no retry and no other argument can fix, so they
            // class as `Permanent` rather than widening the class enum (and
            // with it every exported metrics array). Named explicitly, not via
            // a wildcard, for the same reason as the variants above.
            StoreError::Unsupported { .. } | StoreError::ReadOnly { .. } => {
                StoreErrorClass::Permanent
            }
        }
    }

    /// Dense array index, stable and `< STORE_ERROR_CLASS_COUNT`.
    pub fn index(self) -> usize {
        match self {
            StoreErrorClass::NotFound => 0,
            StoreErrorClass::AlreadyExists => 1,
            StoreErrorClass::PreconditionFailed => 2,
            StoreErrorClass::AccessDenied => 3,
            StoreErrorClass::Throttled => 4,
            StoreErrorClass::Timeout => 5,
            StoreErrorClass::Corrupted => 6,
            StoreErrorClass::InvalidRange => 7,
            StoreErrorClass::Transient => 8,
            StoreErrorClass::Permanent => 9,
        }
    }

    /// Variant name, for labelling an export built on a snapshot.
    pub fn name(self) -> &'static str {
        match self {
            StoreErrorClass::NotFound => "not_found",
            StoreErrorClass::AlreadyExists => "already_exists",
            StoreErrorClass::PreconditionFailed => "precondition_failed",
            StoreErrorClass::AccessDenied => "access_denied",
            StoreErrorClass::Throttled => "throttled",
            StoreErrorClass::Timeout => "timeout",
            StoreErrorClass::Corrupted => "corrupted",
            StoreErrorClass::InvalidRange => "invalid_range",
            StoreErrorClass::Transient => "transient",
            StoreErrorClass::Permanent => "permanent",
        }
    }
}

/// Inclusive upper bounds, in microseconds, of the fixed latency histogram.
/// Bucket `i` counts observations with `bounds[i-1] < d <= bounds[i]`; bucket
/// 0 counts `d <= 100us`. Fixed rather than configurable so a snapshot is
/// comparable across processes without carrying its own schema.
pub const LATENCY_BUCKET_BOUNDS_MICROS: [u64; 12] = [
    100, 500, 1_000, 5_000, 10_000, 25_000, 50_000, 100_000, 250_000, 500_000, 1_000_000, 5_000_000,
];

/// Histogram width: one bucket per bound plus a final overflow bucket for
/// anything slower than the largest bound (over 5s).
pub const LATENCY_BUCKET_COUNT: usize = LATENCY_BUCKET_BOUNDS_MICROS.len() + 1;

/// The bucket a duration falls in. Sub-microsecond durations truncate to 0us
/// and land in bucket 0; anything past the last bound lands in the overflow
/// bucket (`LATENCY_BUCKET_COUNT - 1`). Public so other histograms on the
/// same fixed bounds (the logs ingest phase histograms) select buckets the
/// same way.
pub fn latency_bucket(elapsed_nanos: u64) -> usize {
    let micros = elapsed_nanos / 1_000;
    LATENCY_BUCKET_BOUNDS_MICROS
        .iter()
        .position(|bound| micros <= *bound)
        .unwrap_or(LATENCY_BUCKET_COUNT - 1)
}

/// Monotonic time seam. Implementations must be non-decreasing across calls
/// from any thread; the decorator subtracts two readings with
/// `saturating_sub`, so a violation costs a mis-bucketed observation and
/// nothing more.
pub trait MonotonicClock: Send + Sync + 'static {
    /// Nanoseconds since an arbitrary, implementation-chosen origin. Only
    /// differences are meaningful; this is never a wall-clock timestamp.
    fn now_nanos(&self) -> u64;
}

/// Default clock: `std::time::Instant` elapsed since construction. Monotonic
/// by the standard library's contract and unaffected by wall-clock jumps, and
/// never `SystemTime::now()`.
#[derive(Debug)]
pub struct InstantClock {
    origin: Instant,
}

impl InstantClock {
    pub fn new() -> Self {
        InstantClock {
            origin: Instant::now(),
        }
    }
}

impl Default for InstantClock {
    fn default() -> Self {
        InstantClock::new()
    }
}

impl MonotonicClock for InstantClock {
    fn now_nanos(&self) -> u64 {
        // Saturating: 2^64 ns is ~584 years of uptime, so this cannot be
        // reached in practice, and clamping beats a panic in a counter path.
        u64::try_from(self.origin.elapsed().as_nanos()).unwrap_or(u64::MAX)
    }
}

/// Counters for one operation kind of one [`StoreTask`]. See the [module docs](self) for what each
/// one counts and, more importantly, what it does not.
#[derive(Debug, Default)]
pub struct OpMetrics {
    calls: AtomicU64,
    ok: AtomicU64,
    errors: [AtomicU64; STORE_ERROR_CLASS_COUNT],
    bytes: AtomicU64,
    /// The billed counts. `attempts` is kept here only, by kind, and read as
    /// the sum over kind.
    billed: BilledMetrics,
    latency_micros_buckets: [AtomicU64; LATENCY_BUCKET_COUNT],
    latency_nanos_total: AtomicU64,
}

impl OpMetrics {
    fn record(&self, elapsed_nanos: u64, bytes: u64, err: Option<&StoreError>) {
        self.calls.fetch_add(1, Ordering::Relaxed);
        match err {
            None => {
                self.ok.fetch_add(1, Ordering::Relaxed);
            }
            Some(err) => {
                self.errors[StoreErrorClass::of(err).index()].fetch_add(1, Ordering::Relaxed);
            }
        }
        if bytes > 0 {
            self.bytes.fetch_add(bytes, Ordering::Relaxed);
        }
        self.latency_micros_buckets[latency_bucket(elapsed_nanos)].fetch_add(1, Ordering::Relaxed);
        self.latency_nanos_total
            .fetch_add(elapsed_nanos, Ordering::Relaxed);
    }

    /// Both halves of the block, `attempts` and its split by kind from one
    /// read.
    fn snapshot(&self) -> (OpMetricsSnapshot, BilledTotals) {
        let billed = self.billed.totals();
        let mut errors = [0u64; STORE_ERROR_CLASS_COUNT];
        for (slot, counter) in errors.iter_mut().zip(self.errors.iter()) {
            *slot = counter.load(Ordering::Relaxed);
        }
        let mut latency_micros_buckets = [0u64; LATENCY_BUCKET_COUNT];
        for (slot, counter) in latency_micros_buckets
            .iter_mut()
            .zip(self.latency_micros_buckets.iter())
        {
            *slot = counter.load(Ordering::Relaxed);
        }
        let block = OpMetricsSnapshot {
            calls: self.calls.load(Ordering::Relaxed),
            ok: self.ok.load(Ordering::Relaxed),
            errors,
            bytes: self.bytes.load(Ordering::Relaxed),
            attempts: billed.attempts(),
            latency_micros_buckets,
            latency_nanos_total: self.latency_nanos_total.load(Ordering::Relaxed),
        };
        (block, billed)
    }
}

/// Point-in-time copy of one [`OpMetrics`] block. Plain `u64`s and fixed-size
/// arrays, so a snapshot is `Copy` and needs no allocation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OpMetricsSnapshot {
    /// Completed calls (a call cancelled by drop is not counted).
    pub calls: u64,
    /// Calls that returned `Ok`.
    pub ok: u64,
    /// Failures by [`StoreErrorClass::index`]. Sums to `calls - ok`.
    pub errors: [u64; STORE_ERROR_CLASS_COUNT],
    /// Bytes returned (`get`) or offered (`put`); zero for every other op.
    pub bytes: u64,
    /// Billed HTTP requests, retries included (issue #928), each counted when
    /// it is issued. Zero for a non-HTTP backend. `attempts - calls` is not the
    /// retry count: read `retries` in [`crate::billed`]. See the
    /// [module docs](self) for why this decorator does not record it itself.
    pub attempts: u64,
    /// Fixed histogram over [`LATENCY_BUCKET_BOUNDS_MICROS`] plus overflow.
    pub latency_micros_buckets: [u64; LATENCY_BUCKET_COUNT],
    /// Summed latency of every completed call, for an exact mean the buckets
    /// alone cannot give.
    pub latency_nanos_total: u64,
}

impl OpMetricsSnapshot {
    /// Add every counter of `other`. Destructured without a rest pattern, so a
    /// field added to the block does not compile until it is summed here.
    fn add(&mut self, other: &OpMetricsSnapshot) {
        let OpMetricsSnapshot {
            calls,
            ok,
            errors,
            bytes,
            attempts,
            latency_micros_buckets,
            latency_nanos_total,
        } = other;
        self.calls += calls;
        self.ok += ok;
        for (total, n) in self.errors.iter_mut().zip(errors) {
            *total += n;
        }
        self.bytes += bytes;
        self.attempts += attempts;
        for (total, n) in self
            .latency_micros_buckets
            .iter_mut()
            .zip(latency_micros_buckets)
        {
            *total += n;
        }
        self.latency_nanos_total += latency_nanos_total;
    }

    /// Failures in one class.
    pub fn error_count(&self, class: StoreErrorClass) -> u64 {
        self.errors[class.index()]
    }

    /// Failures across every class. Equals `calls - ok`.
    pub fn errors_total(&self) -> u64 {
        self.errors.iter().sum()
    }
}

/// Shared metrics handle: one instance per [`InstrumentedStore`], held behind
/// an `Arc` and clonable out of the decorator with
/// [`InstrumentedStore::metrics`] so a scrape path can read counters without
/// touching the store.
#[derive(Debug, Default)]
pub struct StoreMetrics {
    /// One block per task and operation, indexed by [`StoreTask::index`] then
    /// [`StoreOp::index`]. The only place a per-op count is kept: the per-op
    /// totals of [`snapshot`](Self::snapshot) are summed from here.
    ops: [[OpMetrics; STORE_OP_COUNT]; STORE_TASK_COUNT],
    /// `ravel_store_get_unverified_total`: full-object reads served without a
    /// checksum check (ADR-1696 decision 3). Store-wide rather than per-op:
    /// only `get` can move it, so a per-op block would be five permanent zeros.
    get_unverified: AtomicU64,
    /// `ravel_store_list_unaddressable_total`: listed keys and common prefixes
    /// classified unaddressable and left out of a page (ADR-2637). Store-wide
    /// for the same reason as `get_unverified`.
    list_unaddressable: AtomicU64,
    /// The bucket-protection control plane's own block; see the
    /// [module docs](self).
    control_plane: ControlPlaneMetrics,
    /// Per-GET first-byte and total latency by size and phase.
    get_latency: GetLatencyRecorder,
    /// How long each HTTP request was open, by operation and [`Sent`]. Kept
    /// apart from `ops` because it has no task.
    attempt_latency: AttemptLatency,
    /// Which layers record into this handle, so that a billed count nobody
    /// records is told apart from a zero.
    recorders: Recorders,
}

/// Counters for the bucket-protection control plane's read-only GETs
/// (ADR-1727 decision 1). See the [module docs](self) for what each counts.
#[derive(Debug, Default)]
struct ControlPlaneMetrics {
    requests: AtomicU64,
    calls: AtomicU64,
    response_bytes: AtomicU64,
}

/// Point-in-time copy of the control plane's block, read with
/// [`StoreMetrics::control_plane`]. Not part of [`StoreMetricsSnapshot`]: the
/// block is no [`StoreOp`], so an exporter iterating [`StoreOp::ALL`] never
/// sees it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ControlPlaneMetricsSnapshot {
    /// GETs sent, counted before dispatch.
    pub requests: u64,
    /// GETs that got an HTTP response back, whatever its status.
    pub calls: u64,
    /// Wire bytes of the response bodies, as received.
    pub response_bytes: u64,
}

impl StoreMetrics {
    fn op(&self, task: StoreTask, op: StoreOp) -> &OpMetrics {
        &self.ops[task.index()][op.index()]
    }

    /// One operation's counters summed over every task.
    fn op_total(&self, op: StoreOp) -> (OpMetricsSnapshot, BilledTotals) {
        let mut total = OpMetricsSnapshot::default();
        let mut billed_total = BilledTotals::default();
        for task in StoreTask::ALL {
            let (block, billed) = self.op(task, op).snapshot();
            total.add(&block);
            billed_total.add(&billed);
        }
        (total, billed_total)
    }

    /// An HTTP connector records the requests of an adapter into this handle.
    pub(crate) fn recorded_by_connector(&self) {
        self.recorders.add_connector();
    }

    /// Record one HTTP request about to be sent.
    pub(crate) fn record_request(
        &self,
        task: StoreTask,
        op: StoreOp,
        kind: AttemptKind,
        sent: Sent,
        body_bytes: u64,
    ) {
        let billed = &self.op(task, op).billed;
        billed.record_attempt(kind, sent);
        billed.record_wire_sent(body_bytes);
    }

    /// Record how long one HTTP request [`record_request`](Self::record_request)
    /// counted was open, once it has ended.
    pub(crate) fn record_attempt_latency(&self, op: StoreOp, sent: Sent, elapsed_nanos: u64) {
        self.attempt_latency.record(op, sent, elapsed_nanos);
    }

    /// Point-in-time copy of the requests of `op` under `sent`, for iterating
    /// [`StoreOp::ALL`] and [`Sent::ALL`] in an exporter. Separate from
    /// [`snapshot`](Self::snapshot), whose latency is that of whole calls.
    pub fn attempt_latency(&self, op: StoreOp, sent: Sent) -> AttemptLatencySnapshot {
        self.attempt_latency.snapshot(op, sent)
    }

    /// Record bytes read off a response body to a request `task` sent.
    pub(crate) fn record_wire_received(&self, task: StoreTask, op: StoreOp, bytes: u64) {
        self.op(task, op).billed.record_wire_received(bytes);
    }

    /// Record one completed call issued by `task`. `bytes` is the payload length for `put`, the
    /// returned data length for a successful `get`, and 0 otherwise.
    pub(crate) fn record(
        &self,
        task: StoreTask,
        op: StoreOp,
        elapsed_nanos: u64,
        bytes: u64,
        err: Option<&StoreError>,
    ) {
        self.op(task, op).record(elapsed_nanos, bytes, err);
    }

    /// Record one billed HTTP request (an attempt) for `op`, of kind
    /// [`AttemptKind::Whole`], into the same per-op block
    /// [`snapshot`](Self::snapshot) reads as `attempts`. For a store outside
    /// this crate that simulates requests; the adapters' HTTP connector
    /// ([`crate::s3`]) records the kind it reads off each request. It does not
    /// say whether the attempt is a retry, so the operation's `retries` read as
    /// not counted afterwards. It adds no observation to
    /// [`attempt_latency`](Self::attempt_latency). The attempt
    /// counts under the task of the tagged handle whose call is being polled on
    /// this `tokio` task, or under [`StoreTask::Unattributed`]. See the
    /// [module docs](self).
    pub fn record_attempt(&self, op: StoreOp) {
        self.record_request(current_task(), op, AttemptKind::Whole, Sent::Unknown, 0);
    }

    /// Record one full-object read served without verifying it against a
    /// stored checksum (`ravel_store_get_unverified_total`, ADR-1696
    /// decision 3). The S3 adapter records this once per logical full-object
    /// `get`, not once per HTTP request, so a large object split into several
    /// bounded requests counts one unverified read rather than one per chunk. It touches no other counter.
    pub fn record_get_unverified(&self) {
        self.get_unverified.fetch_add(1, Ordering::Relaxed);
    }

    /// Current value of `ravel_store_get_unverified_total`, for a caller that
    /// wants the one counter without taking a whole [`snapshot`](Self::snapshot).
    pub fn get_unverified(&self) -> u64 {
        self.get_unverified.load(Ordering::Relaxed)
    }

    /// Record `n` listed keys or common prefixes left out of a page as
    /// unaddressable (`ravel_store_list_unaddressable_total`, ADR-2637).
    /// [`InstrumentedStore`] records this once per page it passes through. It
    /// touches no other counter.
    pub fn record_list_unaddressable(&self, n: u64) {
        self.list_unaddressable.fetch_add(n, Ordering::Relaxed);
    }

    /// Current value of `ravel_store_list_unaddressable_total`.
    pub fn list_unaddressable(&self) -> u64 {
        self.list_unaddressable.load(Ordering::Relaxed)
    }

    /// One control-plane GET about to be sent. Touches no per-op block.
    pub(crate) fn record_control_plane_request(&self) {
        self.control_plane.requests.fetch_add(1, Ordering::Relaxed);
    }

    /// One control-plane GET that got an HTTP response back.
    pub(crate) fn record_control_plane_call(&self) {
        self.control_plane.calls.fetch_add(1, Ordering::Relaxed);
    }

    /// Response-body bytes of a control-plane GET, as received.
    pub(crate) fn record_control_plane_response_bytes(&self, bytes: u64) {
        self.control_plane
            .response_bytes
            .fetch_add(bytes, Ordering::Relaxed);
    }

    /// The GET latency histograms [`InstrumentedStore`] records into
    /// ([`crate::get_latency`]). Separate from [`snapshot`](Self::snapshot):
    /// its snapshot carries quantiles, not counters.
    pub fn get_latency(&self) -> &GetLatencyRecorder {
        &self.get_latency
    }

    /// Point-in-time copy of the control plane's block. Separate from
    /// [`snapshot`](Self::snapshot), which covers the data plane only.
    pub fn control_plane(&self) -> ControlPlaneMetricsSnapshot {
        ControlPlaneMetricsSnapshot {
            requests: self.control_plane.requests.load(Ordering::Relaxed),
            calls: self.control_plane.calls.load(Ordering::Relaxed),
            response_bytes: self.control_plane.response_bytes.load(Ordering::Relaxed),
        }
    }

    /// Record one completed call with the accounting [`InstrumentedStore`]
    /// applies, without a call having been issued.
    ///
    /// The call counts under the task of the tagged handle whose call is being
    /// polled on this `tokio` task, or under [`StoreTask::Unattributed`].
    /// `bytes` follows the module conventions (payload length for `put`,
    /// returned data length for a successful `get`, 0 otherwise);
    /// `elapsed_nanos` is measured around the inner call only.
    #[cfg(test)]
    pub(crate) fn record_op(
        &self,
        op: StoreOp,
        elapsed_nanos: u64,
        bytes: u64,
        err: Option<&StoreError>,
    ) {
        self.record(current_task(), op, elapsed_nanos, bytes, err);
    }

    /// Point-in-time copy of every counter. Not atomic across operation
    /// kinds: concurrent calls may land between two fields, so a snapshot can
    /// show `put` from a hair later than `get`. It is a scrape, not a
    /// consistent cut, and nothing correctness-bearing reads it.
    ///
    /// Each per-op block is the sum over every [`StoreTask`]; read one task's
    /// share with [`task_snapshot`](Self::task_snapshot).
    pub fn snapshot(&self) -> StoreMetricsSnapshot {
        let recorders = self.recorders.present();
        let totals = StoreOp::ALL.map(|op| self.op_total(op));
        let op = |op: StoreOp| totals[op.index()].0;
        StoreMetricsSnapshot {
            put: op(StoreOp::Put),
            get: op(StoreOp::Get),
            head: op(StoreOp::Head),
            list: op(StoreOp::List),
            list_delimited: op(StoreOp::ListDelimited),
            delete: op(StoreOp::Delete),
            get_unverified: self.get_unverified.load(Ordering::Relaxed),
            list_unaddressable: self.list_unaddressable.load(Ordering::Relaxed),
            billed: BilledSnapshot::new(totals.map(|(_, billed)| billed), recorders),
        }
    }

    /// Point-in-time copy of one task's per-op counters, with the same caveat
    /// as [`snapshot`](Self::snapshot): it is a scrape, so totals read beside
    /// it can differ from the sum over task by the calls that landed between
    /// the two reads.
    pub fn task_snapshot(&self, task: StoreTask) -> TaskMetricsSnapshot {
        let recorders = self.recorders.present();
        let blocks = StoreOp::ALL.map(|op| self.op(task, op).snapshot());
        TaskMetricsSnapshot {
            ops: blocks.map(|(block, _)| block),
            billed: BilledSnapshot::new(blocks.map(|(_, billed)| billed), recorders),
        }
    }
}

/// Point-in-time copy of one [`StoreTask`]'s counters, one block per operation
/// kind. The store-wide totals `get_unverified` and `list_unaddressable` have
/// no task and are only in [`StoreMetricsSnapshot`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TaskMetricsSnapshot {
    ops: [OpMetricsSnapshot; STORE_OP_COUNT],
    billed: BilledSnapshot,
}

impl TaskMetricsSnapshot {
    /// One operation's block, for iterating [`StoreOp::ALL`] in an exporter.
    pub fn op(&self, op: StoreOp) -> &OpMetricsSnapshot {
        &self.ops[op.index()]
    }

    /// The task's billed counts ([`crate::billed`]).
    pub fn billed(&self) -> &BilledSnapshot {
        &self.billed
    }
}

/// Point-in-time copy of a whole [`StoreMetrics`], one sub-struct per
/// operation kind (the shape `IngestMetricsSnapshot` uses: plain fields, no
/// interior mutability, no allocation).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StoreMetricsSnapshot {
    pub put: OpMetricsSnapshot,
    pub get: OpMetricsSnapshot,
    pub head: OpMetricsSnapshot,
    pub list: OpMetricsSnapshot,
    pub list_delimited: OpMetricsSnapshot,
    pub delete: OpMetricsSnapshot,
    /// `ravel_store_get_unverified_total`: full-object reads the S3 adapter
    /// served without checking the body against a stored checksum (ADR-1696
    /// decision 3). Store-wide, not per-op; see the [module docs](self).
    pub get_unverified: u64,
    /// `ravel_store_list_unaddressable_total`: listed keys and common prefixes
    /// left out of a page as unaddressable (ADR-2637). Store-wide, not per-op;
    /// see the [module docs](self).
    pub list_unaddressable: u64,
    /// The billed counts of each operation ([`crate::billed`]), summed over
    /// task.
    pub billed: BilledSnapshot,
}

impl StoreMetricsSnapshot {
    /// Total LIST-family calls: paged [`list`](ObjectStoreBackend::list) plus
    /// [`list_delimited`](ObjectStoreBackend::list_delimited).
    ///
    /// Both are one S3 `LIST` request, billed identically, so a request-cost
    /// model wants them summed. The two `OpMetrics` blocks stay separate for
    /// diagnostics; this is the seam a caller that only cares about billable
    /// request count reads instead of forgetting `list_delimited` and
    /// undercounting.
    pub fn list_calls(&self) -> u64 {
        self.list.calls + self.list_delimited.calls
    }

    /// One operation's block, for iterating [`StoreOp::ALL`] in an exporter.
    pub fn op(&self, op: StoreOp) -> &OpMetricsSnapshot {
        match op {
            StoreOp::Put => &self.put,
            StoreOp::Get => &self.get,
            StoreOp::Head => &self.head,
            StoreOp::List => &self.list,
            StoreOp::ListDelimited => &self.list_delimited,
            StoreOp::Delete => &self.delete,
        }
    }
}

/// Counting decorator over any [`ObjectStoreBackend`]. Observability only:
/// every method delegates to the wrapped backend and forwards its result
/// unchanged, `capabilities()` passes through verbatim, and no counter feeds
/// any correctness decision. See the [module docs](self).
pub struct InstrumentedStore<S: ObjectStoreBackend> {
    inner: S,
    metrics: Arc<StoreMetrics>,
    clock: Arc<dyn MonotonicClock>,
}

impl<S: ObjectStoreBackend> InstrumentedStore<S> {
    /// Wrap `inner`, timing with the process's monotonic clock.
    pub fn new(inner: S) -> Self {
        InstrumentedStore::with_clock(inner, Arc::new(InstantClock::new()))
    }

    /// Wrap `inner` with an injected clock, for deterministic latency tests.
    pub fn with_clock(inner: S, clock: Arc<dyn MonotonicClock>) -> Self {
        Self::with_clock_and_metrics(inner, clock, Arc::new(StoreMetrics::default()))
    }

    /// Wrap `inner` recording into a caller-supplied [`StoreMetrics`], so the
    /// `attempts` counter the S3 adapter's counting connector fills in
    /// ([`StoreMetrics::record_attempt`], issue #928) and the `calls` counter
    /// this decorator fills in land in one shared block, read by a single
    /// [`snapshot`](StoreMetrics::snapshot). Build the `Arc` first, hand a clone
    /// to `S3Store` so its connector records attempts into it, and pass the same
    /// `Arc` here; [`metrics`](Self::metrics) then returns it. `new`/`with_clock`
    /// keep their own private block (no attempts source), unchanged.
    pub fn with_metrics(inner: S, metrics: Arc<StoreMetrics>) -> Self {
        Self::with_clock_and_metrics(inner, Arc::new(InstantClock::new()), metrics)
    }

    /// Wrap `inner` with both an injected clock and a shared [`StoreMetrics`].
    pub fn with_clock_and_metrics(
        inner: S,
        clock: Arc<dyn MonotonicClock>,
        metrics: Arc<StoreMetrics>,
    ) -> Self {
        metrics.recorders.add_decorator();
        InstrumentedStore {
            inner,
            metrics,
            clock,
        }
    }

    /// Clone the shared metrics handle out, e.g. to hand to a scrape path.
    pub fn metrics(&self) -> Arc<StoreMetrics> {
        self.metrics.clone()
    }

    /// Borrow the wrapped backend, e.g. to assert on its state in tests.
    pub fn inner(&self) -> &S {
        &self.inner
    }

    /// Open the accounting of one call that is about to go to the backend.
    fn issue(&self, op: StoreOp) -> IssuedCall<'_> {
        IssuedCall {
            metrics: &self.metrics,
            clock: &*self.clock,
            task: task_through(&self.inner),
            op,
            start_nanos: self.clock.now_nanos(),
            completed: false,
        }
    }

    /// Time one GET: the per-op `get` block as every other op, plus its first
    /// byte and total into [`StoreMetrics::get_latency`]. Two clock readings
    /// when the backend marks no first byte, three when it does.
    async fn timed_get<T, F>(
        &self,
        range: GetRange,
        call: F,
        returned: impl Fn(&T) -> u64,
    ) -> Result<T, StoreError>
    where
        F: Future<Output = Result<T, StoreError>>,
    {
        let phase = get_latency::current_phase();
        let issued = self.issue(StoreOp::Get);
        let start = issued.start_nanos;
        let (result, first_byte_at) =
            get_latency::observe_first_byte(Arc::clone(&self.clock), call).await;
        let end = self.clock.now_nanos();
        let total = end.saturating_sub(start);
        // Bytes actually handed back: a ranged read counts the range, not
        // `total_size`, and a failed read counts nothing.
        let bytes = result.as_ref().map_or(0, &returned);
        issued.complete_after(total, bytes, &result);
        let latency = self.metrics.get_latency();
        match &result {
            Ok(_) => {
                let first_byte = first_byte_at.unwrap_or(end).saturating_sub(start);
                latency.record_ok(
                    phase,
                    get_latency::requested_bytes(range, bytes),
                    first_byte,
                    total,
                );
            }
            Err(_) => latency.record_failed(phase, total),
        }
        result
    }
}

/// One call issued to the backend. Dropped before it is completed, it counts
/// as cancelled: exactly one of the two happens to every issued call.
struct IssuedCall<'a> {
    metrics: &'a StoreMetrics,
    clock: &'a dyn MonotonicClock,
    task: StoreTask,
    op: StoreOp,
    start_nanos: u64,
    completed: bool,
}

impl IssuedCall<'_> {
    fn complete<T>(self, bytes: u64, result: &Result<T, StoreError>) {
        let elapsed = self.clock.now_nanos().saturating_sub(self.start_nanos);
        self.complete_after(elapsed, bytes, result);
    }

    fn complete_after<T>(mut self, elapsed: u64, bytes: u64, result: &Result<T, StoreError>) {
        self.completed = true;
        self.metrics
            .record(self.task, self.op, elapsed, bytes, result.as_ref().err());
    }
}

impl Drop for IssuedCall<'_> {
    fn drop(&mut self) {
        if !self.completed {
            self.metrics
                .op(self.task, self.op)
                .billed
                .record_cancelled();
        }
    }
}

#[async_trait::async_trait]
impl<S: ObjectStoreBackend> ObjectStoreBackend for InstrumentedStore<S> {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        // Payload length is read before the move into the inner call, and is
        // counted whether or not the backend accepts the write.
        let bytes = data.len() as u64;
        let issued = self.issue(StoreOp::Put);
        let result = self.inner.put(key, data, opts).await;
        issued.complete(bytes, &result);
        result
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        self.timed_get(range, self.inner.get(key, range), |outcome| {
            outcome.data.len() as u64
        })
        .await
    }

    /// Counted as a [`StoreOp::Get`], identically to [`Self::get`]: a pinned
    /// read is one GET on the wire and costs the same, so splitting it into
    /// its own op would make a caller's GET count depend on which read path it
    /// took. A refused precondition lands in the `PreconditionFailed` error
    /// class and counts zero bytes.
    async fn get_pinned(
        &self,
        key: &str,
        range: GetRange,
        pin: &crate::Pin,
    ) -> Result<crate::PinnedRead, StoreError> {
        self.timed_get(range, self.inner.get_pinned(key, range, pin), |read| {
            read.outcome.data.len() as u64
        })
        .await
    }

    /// Counted as a [`StoreOp::Get`] for the same reason as
    /// [`Self::get_pinned`]: it is the same GET, with the object's version
    /// reported alongside the bytes.
    async fn get_with_pin(
        &self,
        key: &str,
        range: GetRange,
    ) -> Result<crate::PinnedRead, StoreError> {
        self.timed_get(range, self.inner.get_with_pin(key, range), |read| {
            read.outcome.data.len() as u64
        })
        .await
    }

    /// One HEAD on the wire, counted as [`StoreOp::Head`] like [`Self::head`].
    async fn pin_of(&self, key: &str) -> Result<(ObjectMeta, crate::Pin), StoreError> {
        let issued = self.issue(StoreOp::Head);
        let result = self.inner.pin_of(key).await;
        issued.complete(0, &result);
        result
    }

    /// Passthrough, uncounted. A multipart upload is a handle, not a call:
    /// counting it here would mean wrapping the returned [`MultipartUpload`]
    /// and attributing its parts to some [`StoreOp`], and folding part bytes
    /// into `put` would make this decorator's `put.calls` disagree with the
    /// number of `put()` calls a caller made. Explicit multipart traffic
    /// therefore adds to neither `calls` nor `cancelled`; its requests are
    /// `put` attempts, which the adapter's connector records. `put()`'s own
    /// above-threshold
    /// multipart path *is* counted, as one `put`, because that is what the
    /// caller invoked.
    ///
    /// The decision is local to this decorator. The per-class counters of
    /// [`crate::scheduling::ClassedStore`] count each explicit `put_part` as
    /// one `put` (see `ScheduledMultipartUpload`), so for the same explicit
    /// multipart traffic the per-class `put` block reads one call per part
    /// while this block reads none. The two count it differently on purpose.
    async fn put_multipart<'a>(
        &'a self,
        key: &str,
    ) -> Result<Box<dyn MultipartUpload + 'a>, StoreError> {
        self.inner.put_multipart(key).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        let issued = self.issue(StoreOp::Head);
        let result = self.inner.head(key).await;
        issued.complete(0, &result);
        result
    }

    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        let issued = self.issue(StoreOp::List);
        let result = self.inner.list(prefix, page).await;
        // One call is one page, so a full drain of N pages is N calls.
        issued.complete(0, &result);
        if let Ok(page) = &result {
            self.metrics
                .record_list_unaddressable(page.unaddressable.len() as u64);
        }
        result
    }

    async fn list_after(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        page: Option<PageToken>,
    ) -> Result<ListPage, StoreError> {
        let issued = self.issue(StoreOp::List);
        let result = self.inner.list_after(prefix, start_after, page).await;
        // A start-after page is still one LIST, counted the same as `list`.
        issued.complete(0, &result);
        if let Ok(page) = &result {
            self.metrics
                .record_list_unaddressable(page.unaddressable.len() as u64);
        }
        result
    }

    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        let issued = self.issue(StoreOp::ListDelimited);
        let result = self.inner.list_delimited(prefix).await;
        issued.complete(0, &result);
        if let Ok(list) = &result {
            self.metrics.record_list_unaddressable(
                (list.unaddressable.len() + list.unaddressable_prefixes.len()) as u64,
            );
        }
        result
    }

    async fn list_objects(
        &self,
        prefix: &str,
        page: Option<PageToken>,
    ) -> Result<crate::ObjectPage, StoreError> {
        let issued = self.issue(StoreOp::List);
        let result = self.inner.list_objects(prefix, page).await;
        issued.complete(0, &result);
        result
    }

    async fn list_versions(
        &self,
        prefix: &str,
        page: Option<PageToken>,
    ) -> Result<crate::VersionPage, StoreError> {
        let issued = self.issue(StoreOp::List);
        let result = self.inner.list_versions(prefix, page).await;
        issued.complete(0, &result);
        result
    }

    async fn list_uploads(
        &self,
        prefix: &str,
        page: Option<PageToken>,
    ) -> Result<crate::UploadPage, StoreError> {
        let issued = self.issue(StoreOp::List);
        let result = self.inner.list_uploads(prefix, page).await;
        issued.complete(0, &result);
        result
    }

    async fn list_upload_parts(
        &self,
        key: &str,
        upload_id: &str,
        page: Option<PageToken>,
    ) -> Result<crate::UploadPartsPage, StoreError> {
        let issued = self.issue(StoreOp::List);
        let result = self.inner.list_upload_parts(key, upload_id, page).await;
        issued.complete(0, &result);
        result
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        let issued = self.issue(StoreOp::Delete);
        let result = self.inner.delete(key).await;
        issued.complete(0, &result);
        result
    }

    /// Passthrough, unchanged. The server's startup capability gate must see
    /// the wrapped backend's declaration, never a decorator's opinion of it.
    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }

    /// Passthrough (ADR-1685 decision 1). Answering `None` here would leave a
    /// wrapped S3 store's observation invisible to the writer's clock-lag
    /// check, silently disabling it for every production process, since
    /// `ravel-server` wraps its backend in this decorator unconditionally.
    fn observed_store_time_ns(&self) -> Option<i64> {
        self.inner.observed_store_time_ns()
    }

    fn issuing_task(&self) -> Option<StoreTask> {
        self.inner.issuing_task()
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    /// The decorator reports the wrapped backend's store-clock observation
    /// rather than the trait default (ADR-1685 decision 1). `ravel-server`
    /// wraps every backend in this, so a `None` here would disable the
    /// writer's clock-lag check in every production process.
    #[test]
    fn observed_store_time_delegates_to_the_inner_store() {
        let inner = crate::memory::MemoryStore::new();
        inner.set_observed_store_time_ns(Some(1_700_000_000_123_456_789));
        let store = InstrumentedStore::new(inner);
        assert_eq!(
            store.observed_store_time_ns(),
            Some(1_700_000_000_123_456_789)
        );
    }

    #[test]
    fn op_and_error_class_indices_are_dense_and_stable() {
        for (expected, op) in StoreOp::ALL.iter().enumerate() {
            assert_eq!(op.index(), expected, "{} index moved", op.name());
        }
        for (expected, class) in StoreErrorClass::ALL.iter().enumerate() {
            assert_eq!(class.index(), expected, "{} index moved", class.name());
        }
    }

    #[test]
    fn every_error_class_is_reachable_and_the_shared_variants_are_pinned() {
        let errors = [
            (StoreError::NotFound, StoreErrorClass::NotFound),
            (StoreError::AlreadyExists, StoreErrorClass::AlreadyExists),
            (
                StoreError::PreconditionFailed,
                StoreErrorClass::PreconditionFailed,
            ),
            (
                StoreError::AccessDenied("nope".into()),
                StoreErrorClass::AccessDenied,
            ),
            (
                StoreError::Throttled { retry_after_ms: 5 },
                StoreErrorClass::Throttled,
            ),
            (StoreError::Timeout, StoreErrorClass::Timeout),
            (
                StoreError::Corrupted("crc".into()),
                StoreErrorClass::Corrupted,
            ),
            (
                StoreError::InvalidRange("empty".into()),
                StoreErrorClass::InvalidRange,
            ),
            (
                StoreError::Transient("blip".into()),
                StoreErrorClass::Transient,
            ),
            (
                StoreError::Permanent("gone".into()),
                StoreErrorClass::Permanent,
            ),
        ];
        assert_eq!(
            errors.len(),
            STORE_ERROR_CLASS_COUNT,
            "every error class must be covered"
        );
        for (err, expected) in &errors {
            assert_eq!(StoreErrorClass::of(err), *expected, "misclassified {err:?}");
        }

        // The two variants that share a class rather than owning one. They are
        // both caller-side facts about the backend's shape, not about the
        // request, so they read as permanent and widening the class enum would
        // renumber every exported metrics array.
        for err in [
            StoreError::Unsupported {
                operation: "conditional get".into(),
            },
            StoreError::ReadOnly {
                operation: "put".into(),
                store: "external".into(),
            },
            StoreError::UnaddressableKey {
                key: "a/*b".into(),
                addresses: "a/%2Ab".into(),
            },
        ] {
            assert_eq!(
                StoreErrorClass::of(&err),
                StoreErrorClass::Permanent,
                "misclassified {err:?}"
            );
        }
    }

    #[test]
    fn latency_buckets_are_upper_bound_inclusive() {
        // Sub-microsecond and exact-boundary observations both belong to the
        // first bucket; a value one microsecond past a bound moves up one.
        assert_eq!(latency_bucket(0), 0);
        assert_eq!(latency_bucket(999), 0);
        assert_eq!(latency_bucket(100_000), 0, "100us is bucket 0's bound");
        assert_eq!(latency_bucket(101_000), 1);
        assert_eq!(latency_bucket(500_000), 1, "500us is bucket 1's bound");
        assert_eq!(latency_bucket(501_000), 2);
        assert_eq!(latency_bucket(5_000_000_000), LATENCY_BUCKET_COUNT - 2);
        assert_eq!(
            latency_bucket(5_000_001_000),
            LATENCY_BUCKET_COUNT - 1,
            "past the last bound is the overflow bucket"
        );
        assert_eq!(latency_bucket(u64::MAX), LATENCY_BUCKET_COUNT - 1);
    }

    #[test]
    fn recorded_calls_split_into_ok_and_error_classes() {
        let metrics = StoreMetrics::default();
        metrics.record_op(StoreOp::Get, 50_000, 7, None);
        metrics.record_op(StoreOp::Get, 50_000, 0, Some(&StoreError::NotFound));
        metrics.record_op(
            StoreOp::Get,
            50_000,
            0,
            Some(&StoreError::Throttled { retry_after_ms: 1 }),
        );

        let snap = metrics.snapshot();
        assert_eq!(snap.get.calls, 3);
        assert_eq!(snap.get.ok, 1);
        assert_eq!(snap.get.bytes, 7);
        assert_eq!(snap.get.error_count(StoreErrorClass::NotFound), 1);
        assert_eq!(snap.get.error_count(StoreErrorClass::Throttled), 1);
        assert_eq!(snap.get.errors_total(), snap.get.calls - snap.get.ok);
        assert_eq!(snap.get.latency_nanos_total, 150_000);
        assert_eq!(snap.put, OpMetricsSnapshot::default(), "no put recorded");
    }

    #[test]
    fn attempts_are_separate_from_calls_and_do_not_touch_other_counters() {
        // A get() that the backend retried twice below the trait boundary: the
        // connector records three billed attempts, the decorator one completion.
        // `attempts` must read 3 and `calls` 1, and no other counter moves.
        let metrics = StoreMetrics::default();
        metrics.record_attempt(StoreOp::Get);
        metrics.record_attempt(StoreOp::Get);
        metrics.record_attempt(StoreOp::Get);
        metrics.record_op(StoreOp::Get, 10_000, 42, None);

        let snap = metrics.snapshot();
        assert_eq!(snap.get.attempts, 3, "three billed HTTP requests");
        assert_eq!(snap.get.calls, 1, "one completed logical call");
        assert_eq!(snap.get.ok, 1);
        assert_eq!(snap.get.bytes, 42);
        assert_eq!(
            snap.get.errors_total(),
            0,
            "recording attempts must not move any error class"
        );
        // A quiet op with no attempts recorded reads exactly zero, so the figure
        // never drifts on a backend that issues no HTTP (e.g. MemoryStore).
        assert_eq!(snap.put.attempts, 0);
        assert_eq!(snap.head.attempts, 0);
    }

    /// `ravel_store_get_unverified_total` is store-wide and independent of
    /// every per-op counter (ADR-1696 decision 3): a read that was served
    /// without a checksum check is still an ordinary successful `get`, so
    /// recording one must not touch `calls`, `ok`, `errors` or `attempts`, and
    /// the two accessors must agree.
    #[test]
    fn get_unverified_is_store_wide_and_touches_no_op_counter() {
        let metrics = StoreMetrics::default();
        metrics.record_op(StoreOp::Get, 10_000, 42, None);
        metrics.record_get_unverified();
        metrics.record_get_unverified();

        let snap = metrics.snapshot();
        assert_eq!(snap.get_unverified, 2, "two unverified full-object reads");
        assert_eq!(
            metrics.get_unverified(),
            snap.get_unverified,
            "the direct accessor and the snapshot must read one counter"
        );
        assert_eq!(snap.get.calls, 1, "the read itself is one ordinary call");
        assert_eq!(snap.get.ok, 1);
        assert_eq!(snap.get.attempts, 0);
        assert_eq!(snap.get.errors_total(), 0);
        assert_eq!(
            StoreMetrics::default().snapshot().get_unverified,
            0,
            "a store that recorded nothing reads exactly zero"
        );
    }

    /// Every page the decorator passes through adds its unaddressable keys (and,
    /// for a delimited listing, its unaddressable common prefixes) to
    /// `ravel_store_list_unaddressable_total`, and the listing itself is still
    /// one ordinary successful call.
    #[tokio::test]
    async fn listing_unaddressable_keys_moves_the_store_wide_counter() {
        use crate::memory::MemoryStore;
        use crate::{ObjectStoreBackend, PutOptions};
        use bytes::Bytes;

        let inner = MemoryStore::with_page_size(2);
        inner.insert_foreign("p/a*", Bytes::from_static(b"x"));
        inner.insert_foreign("p/b\u{1}", Bytes::from_static(b"x"));
        inner.insert_foreign("p/d\u{1}/x", Bytes::from_static(b"x"));
        let store = InstrumentedStore::new(inner);
        for key in ["p/c", "p/e"] {
            store
                .put(key, Bytes::from_static(b"y"), PutOptions::default())
                .await
                .expect("put");
        }
        assert_eq!(store.metrics().list_unaddressable(), 0);

        let listing = crate::list_all_reporting(&store, "p/")
            .await
            .expect("listing");
        assert_eq!(listing.unaddressable.count, 3);
        assert_eq!(
            store.metrics().list_unaddressable(),
            3,
            "the paged listing skipped three keys"
        );

        let delimited = store.list_delimited("p/").await.expect("delimited");
        assert_eq!(delimited.unaddressable.len(), 2);
        assert_eq!(delimited.unaddressable_prefixes, ["p/d\u{1}/"]);
        let snap = store.metrics().snapshot();
        assert_eq!(
            snap.list_unaddressable, 6,
            "two keys and one common prefix more"
        );
        assert_eq!(snap.list_delimited.ok, 1);
        assert_eq!(snap.list.errors_total(), 0);
    }

    /// A pinned read is a GET on the wire and is billed as one: it lands in the
    /// same `StoreOp::Get` block as an unpinned read, with its bytes, and a
    /// refusal lands in that block's `PreconditionFailed` class. Anything else
    /// would make the cost of a pinned read invisible to the per-phase
    /// accounting every read path reports.
    #[tokio::test]
    async fn get_pinned_is_billed_as_a_get_with_its_bytes_and_its_refusals() {
        use crate::memory::MemoryStore;
        use crate::{GetRange, ObjectStoreBackend, Pin, PutOptions};
        use bytes::Bytes;

        let store = InstrumentedStore::new(MemoryStore::new());
        store
            .put(
                "pinned/k",
                Bytes::from_static(b"0123456789"),
                PutOptions::default(),
            )
            .await
            .expect("put");
        let meta = store.head("pinned/k").await.expect("head");
        let pin = Pin::etag(meta.etag.0.clone());

        let got = store
            .get_pinned("pinned/k", GetRange::Range(0, 4), &pin)
            .await
            .expect("a matching pin is served");
        assert_eq!(&got.outcome.data[..], b"0123");

        let err = store
            .get_pinned("pinned/k", GetRange::Range(0, 4), &Pin::etag("\"0\""))
            .await
            .expect_err("a wrong pin is refused");
        assert!(matches!(err, StoreError::PreconditionFailed), "got {err:?}");

        let snap = store.metrics().snapshot();
        assert_eq!(snap.get.calls, 2, "both pinned reads are GET calls");
        assert_eq!(snap.get.ok, 1);
        assert_eq!(snap.get.bytes, 4, "only the served range is charged");
        assert_eq!(snap.get.error_count(StoreErrorClass::PreconditionFailed), 1);
        assert_eq!(snap.head.calls, 1, "the head is billed separately");
        assert_eq!(snap.put.calls, 1);
    }

    #[test]
    fn snapshot_op_accessor_matches_recorded_op() {
        let metrics = StoreMetrics::default();
        for op in StoreOp::ALL {
            for _ in 0..=op.index() {
                metrics.record_op(op, 1_000, 0, None);
            }
        }
        let snap = metrics.snapshot();
        for op in StoreOp::ALL {
            assert_eq!(
                snap.op(op).calls,
                op.index() as u64 + 1,
                "{} block mismatched",
                op.name()
            );
        }
    }

    use crate::billed::{ATTEMPT_KIND_COUNT, Count, OpBilledSnapshot};
    use crate::fault::{FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault};
    use crate::get_latency::{GetPhase, InGetPhase};
    use crate::memory::MemoryStore;
    use crate::store_task::ForTask;
    use crate::{PutMode, UploadChecksum};
    use futures::FutureExt;

    /// Every task's block for `op` other than those of `expected` is empty, and
    /// those hold exactly `(calls, ok)`.
    fn assert_calls(metrics: &StoreMetrics, op: StoreOp, expected: &[(StoreTask, u64, u64)]) {
        for task in StoreTask::ALL {
            let block = *metrics.task_snapshot(task).op(op);
            match expected.iter().find(|(t, _, _)| *t == task) {
                Some((_, calls, ok)) => assert_eq!(
                    (block.calls, block.ok),
                    (*calls, *ok),
                    "{}.{}",
                    task.name(),
                    op.name()
                ),
                None => assert_eq!(
                    block,
                    OpMetricsSnapshot::default(),
                    "{}.{}",
                    task.name(),
                    op.name()
                ),
            }
        }
    }

    async fn put_bytes(store: &dyn ObjectStoreBackend, key: &str, data: &'static [u8]) {
        store
            .put(key, Bytes::from_static(data), PutOptions::default())
            .await
            .expect("put");
    }

    /// Success, failure and bytes all land in the handle's task, and in no
    /// other, also when the handle is moved into a spawned task.
    #[tokio::test]
    async fn a_call_counts_under_the_task_of_its_handle() {
        let faults = Arc::new(FaultStore::new(
            MemoryStore::new(),
            FaultPlan::empty().with_rule(
                Rule::new(Op::Get, ScriptedFault::Timeout).with_occurrence(Occurrence::Nth(2)),
            ),
        ));
        let store = Arc::new(InstrumentedStore::new(Arc::clone(&faults)));
        let metrics = store.metrics();
        let ingest = store.for_task(StoreTask::Ingest);

        put_bytes(&ingest, "k", b"0123456789").await;
        ingest.get("k", GetRange::Range(0, 4)).await.expect("get");
        let spawned = tokio::spawn(async move { ingest.get("k", GetRange::Full).await })
            .await
            .expect("join");
        assert!(matches!(spawned, Err(StoreError::Timeout)));
        assert_eq!(faults.fault_count(Op::Get, FaultKind::Timeout), 1);

        assert_calls(&metrics, StoreOp::Put, &[(StoreTask::Ingest, 1, 1)]);
        assert_calls(&metrics, StoreOp::Get, &[(StoreTask::Ingest, 2, 1)]);
        let ingest = metrics.task_snapshot(StoreTask::Ingest);
        assert_eq!(ingest.op(StoreOp::Put).bytes, 10);
        assert_eq!(ingest.op(StoreOp::Get).bytes, 4);
        assert_eq!(
            ingest
                .op(StoreOp::Get)
                .error_count(StoreErrorClass::Timeout),
            1
        );
    }

    #[tokio::test]
    async fn an_untagged_handle_counts_under_unattributed() {
        let store = InstrumentedStore::new(MemoryStore::new());
        put_bytes(&store, "k", b"abc").await;
        store.head("absent").await.expect_err("absent");
        // The phase in scope is read only through a query handle.
        store
            .get("k", GetRange::Full)
            .in_get_phase(GetPhase::Scan)
            .await
            .expect("get");
        store.metrics().record_attempt(StoreOp::Get);

        let metrics = store.metrics();
        assert_calls(&metrics, StoreOp::Put, &[(StoreTask::Unattributed, 1, 1)]);
        assert_calls(&metrics, StoreOp::Head, &[(StoreTask::Unattributed, 1, 0)]);
        assert_calls(&metrics, StoreOp::Get, &[(StoreTask::Unattributed, 1, 1)]);
        let untagged = metrics.task_snapshot(StoreTask::Unattributed);
        assert_eq!(untagged.op(StoreOp::Get).attempts, 1);
    }

    /// The handle is built inside one phase and used in every other, so a
    /// handle that kept the phase it was built in would count all of these
    /// under `plan`.
    #[tokio::test]
    async fn a_get_on_a_query_handle_counts_under_its_phase() {
        let store = Arc::new(InstrumentedStore::new(MemoryStore::new()));
        put_bytes(&store, "k", b"abc").await;
        let query = async { store.for_query() }
            .in_get_phase(GetPhase::Plan)
            .await;

        for (phase, gets) in [
            (GetPhase::Resolve, 1),
            (GetPhase::Plan, 2),
            (GetPhase::Probe, 3),
            (GetPhase::Scan, 4),
        ] {
            for _ in 0..gets {
                query
                    .get("k", GetRange::Full)
                    .in_get_phase(phase)
                    .await
                    .expect("get");
            }
        }
        for _ in 0..5 {
            query.get("k", GetRange::Full).await.expect("get");
        }
        query
            .list("", None)
            .in_get_phase(GetPhase::Resolve)
            .await
            .expect("list");

        let metrics = store.metrics();
        assert_calls(
            &metrics,
            StoreOp::Get,
            &[
                (StoreTask::Resolve, 1, 1),
                (StoreTask::Plan, 2, 2),
                (StoreTask::Probe, 3, 3),
                (StoreTask::Scan, 4, 4),
                (StoreTask::Unattributed, 5, 5),
            ],
        );
        assert_calls(&metrics, StoreOp::List, &[(StoreTask::Resolve, 1, 1)]);
    }

    /// Both handles exist before either is used and their calls alternate, so
    /// a tag kept on the shared block would count everything under one task.
    /// Tagging a tagged handle again replaces its task for the new handle only.
    #[tokio::test]
    async fn two_handles_of_one_store_count_under_their_own_tasks() {
        let store = Arc::new(InstrumentedStore::new(MemoryStore::new()));
        let compaction = store.for_task(StoreTask::Compaction);
        let fold = store.for_task(StoreTask::Fold);
        let retagged = fold.for_task(StoreTask::Harness);

        put_bytes(&compaction, "a", b"1").await;
        put_bytes(&fold, "b", b"22").await;
        put_bytes(&compaction, "c", b"333").await;
        put_bytes(&retagged, "d", b"4444").await;
        tokio::join!(
            put_bytes(&compaction, "e", b"55555"),
            put_bytes(&fold, "f", b"666666"),
        );
        put_bytes(&store, "g", b"7777777").await;

        let metrics = store.metrics();
        assert_calls(
            &metrics,
            StoreOp::Put,
            &[
                (StoreTask::Compaction, 3, 3),
                (StoreTask::Fold, 2, 2),
                (StoreTask::Harness, 1, 1),
                (StoreTask::Unattributed, 1, 1),
            ],
        );
        for (task, bytes) in [
            (StoreTask::Compaction, 9),
            (StoreTask::Fold, 8),
            (StoreTask::Harness, 4),
            (StoreTask::Unattributed, 7),
        ] {
            assert_eq!(metrics.task_snapshot(task).op(StoreOp::Put).bytes, bytes);
        }
    }

    /// A backend that records attempts the way the HTTP connector does, from
    /// inside the call: two for a GET, a whole one and a ranged retry, and one
    /// for anything else. A call for a key or prefix containing `hang` never
    /// resolves after that, and one containing `unsent` hangs before it.
    struct AttemptingStore {
        inner: MemoryStore,
        metrics: Arc<StoreMetrics>,
        /// Record the billed counts too. Off, an attempt is all it records.
        billed: bool,
    }

    /// Response bytes of a `get`'s two requests, of a listing, and of any
    /// other request.
    const RECEIVED: (u64, u64, u64, u64) = (100, 7, 50, 2);

    impl AttemptingStore {
        fn new(metrics: &Arc<StoreMetrics>, billed: bool) -> Self {
            if billed {
                metrics.recorded_by_connector();
            }
            AttemptingStore {
                inner: MemoryStore::new(),
                metrics: Arc::clone(metrics),
                billed,
            }
        }

        fn send(&self, op: StoreOp, kind: AttemptKind, sent: Sent, bytes: (u64, u64)) {
            if self.billed {
                let task = current_task();
                self.metrics.record_request(task, op, kind, sent, bytes.0);
                self.metrics.record_wire_received(task, op, bytes.1);
            } else {
                self.metrics.record_attempt(op);
            }
        }

        async fn attempt(&self, op: StoreOp, key: &str, body_bytes: u64) {
            if key.contains("unsent") {
                std::future::pending::<()>().await;
            }
            let (whole, ranged, listing, other) = RECEIVED;
            let received = match op {
                StoreOp::Get => whole,
                StoreOp::List | StoreOp::ListDelimited => listing,
                _ => other,
            };
            let bytes = (body_bytes, received);
            self.send(op, AttemptKind::Whole, Sent::First, bytes);
            if op == StoreOp::Get {
                self.send(op, AttemptKind::Range, Sent::Retry, (0, ranged));
            }
            if key.contains("hang") {
                std::future::pending::<()>().await;
            }
        }
    }

    #[async_trait::async_trait]
    impl ObjectStoreBackend for AttemptingStore {
        async fn put(
            &self,
            key: &str,
            data: Bytes,
            opts: PutOptions,
        ) -> Result<PutOutcome, StoreError> {
            self.attempt(StoreOp::Put, key, data.len() as u64).await;
            self.inner.put(key, data, opts).await
        }

        async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
            self.attempt(StoreOp::Get, key, 0).await;
            self.inner.get(key, range).await
        }

        async fn get_pinned(
            &self,
            key: &str,
            range: GetRange,
            pin: &crate::Pin,
        ) -> Result<crate::PinnedRead, StoreError> {
            self.attempt(StoreOp::Get, key, 0).await;
            self.inner.get_pinned(key, range, pin).await
        }

        async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
            self.attempt(StoreOp::Head, key, 0).await;
            self.inner.head(key).await
        }

        async fn list(
            &self,
            prefix: &str,
            page: Option<PageToken>,
        ) -> Result<ListPage, StoreError> {
            self.attempt(StoreOp::List, prefix, 0).await;
            self.inner.list(prefix, page).await
        }

        async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
            self.attempt(StoreOp::ListDelimited, prefix, 0).await;
            self.inner.list_delimited(prefix).await
        }

        async fn delete(&self, key: &str) -> Result<(), StoreError> {
            self.attempt(StoreOp::Delete, key, 0).await;
            self.inner.delete(key).await
        }

        fn capabilities(&self) -> Capabilities {
            self.inner.capabilities()
        }
    }

    /// Reading `n` is `100us * n(n+1)/2`, so the `k`-th call (from 0), timed by
    /// readings `2k` and `2k+1`, takes `(2k+1) * 100us`: every call has its own
    /// latency.
    #[derive(Default)]
    struct WideningClock(AtomicU64);

    impl MonotonicClock for WideningClock {
        fn now_nanos(&self) -> u64 {
            let n = self.0.fetch_add(1, Ordering::SeqCst);
            n * (n + 1) / 2 * 100_000
        }
    }

    /// 17 calls over every op: 9 succeed and 8 fail, 6 of those by injection.
    /// `tagged` picks between a handle per task and the one untagged store,
    /// `billed` whether the backend records the billed counts.
    async fn mixed_workload(tagged: bool, billed: bool) -> Arc<StoreMetrics> {
        let metrics = Arc::new(StoreMetrics::default());
        let fail = |op, key: &str, fault| Rule::new(op, fault).with_key_contains(key);
        let faults = Arc::new(FaultStore::new(
            AttemptingStore::new(&metrics, billed),
            FaultPlan::empty()
                .with_rule(fail(
                    Op::Put,
                    "bad",
                    ScriptedFault::Transient("injected".into()),
                ))
                .with_rule(fail(Op::Get, "bad", ScriptedFault::Timeout))
                .with_rule(fail(
                    Op::Head,
                    "bad",
                    ScriptedFault::Permanent("injected".into()),
                ))
                .with_rule(
                    fail(
                        Op::List,
                        "bad",
                        ScriptedFault::Throttled { retry_after_ms: 1 },
                    )
                    .with_occurrence(Occurrence::Always),
                )
                .with_rule(fail(Op::Delete, "bad", ScriptedFault::Timeout)),
        ));
        let store = Arc::new(InstrumentedStore::with_clock_and_metrics(
            Arc::clone(&faults),
            Arc::new(WideningClock::default()),
            Arc::clone(&metrics),
        ));
        let untagged: Arc<dyn ObjectStoreBackend> = store.clone();
        let handle = |task| {
            if tagged {
                store.for_task(task)
            } else {
                Arc::clone(&untagged)
            }
        };
        let query = if tagged {
            store.for_query()
        } else {
            Arc::clone(&untagged)
        };

        let ingest = handle(StoreTask::Ingest);
        put_bytes(&ingest, "a", b"0123456789").await;
        put_bytes(&ingest, "b", b"xyz").await;
        ingest
            .put(
                "a",
                Bytes::from_static(b"dup"),
                PutOptions {
                    mode: PutMode::CreateIfAbsent,
                    ..PutOptions::default()
                },
            )
            .await
            .expect_err("exists");
        let harness = handle(StoreTask::Harness);
        harness
            .put("bad", Bytes::from_static(b"lost"), PutOptions::default())
            .await
            .expect_err("injected");

        let compaction = handle(StoreTask::Compaction);
        compaction.get("a", GetRange::Full).await.expect("get");
        compaction
            .get("absent", GetRange::Full)
            .await
            .expect_err("absent");
        query
            .get("a", GetRange::Range(2, 6))
            .in_get_phase(GetPhase::Probe)
            .await
            .expect("get");
        query
            .get("bad", GetRange::Full)
            .in_get_phase(GetPhase::Scan)
            .await
            .expect_err("injected");

        query
            .head("a")
            .in_get_phase(GetPhase::Plan)
            .await
            .expect("head");
        let control = handle(StoreTask::Control);
        control.head("bad").await.expect_err("injected");

        query
            .list("", None)
            .in_get_phase(GetPhase::Resolve)
            .await
            .expect("list");
        let fold = handle(StoreTask::Fold);
        fold.list("bad", None).await.expect_err("injected");
        fold.list_delimited("").await.expect("list_delimited");
        fold.list_delimited("bad").await.expect_err("injected");

        let maintenance = handle(StoreTask::Maintenance);
        maintenance.delete("b").await.expect("delete");
        maintenance.delete("bad").await.expect_err("injected");
        untagged.delete("b").await.expect("delete is idempotent");

        for (op, kind, fired) in [
            (Op::Put, FaultKind::Transient, 1),
            (Op::Get, FaultKind::Timeout, 1),
            (Op::Head, FaultKind::Permanent, 1),
            (Op::List, FaultKind::Throttled, 2),
            (Op::Delete, FaultKind::Timeout, 1),
        ] {
            assert_eq!(faults.fault_count(op, kind), fired, "{op:?} {kind:?}");
        }
        metrics
    }

    /// The per-op snapshot that `/metrics` renders is the same whether or not
    /// the handles are tagged and whether or not the billed counts are
    /// recorded, holds the exact figures of the workload, and equals the sum
    /// over task in every field.
    #[tokio::test]
    async fn totals_over_task_equal_the_per_op_totals() {
        let metrics = mixed_workload(true, true).await;
        let snap = metrics.snapshot();
        assert_eq!(snap, mixed_workload(false, true).await.snapshot());
        let unbilled = mixed_workload(true, false).await.snapshot();
        assert_ne!(snap, unbilled, "the billed counts are part of the snapshot");
        let billed = snap.billed;
        assert_eq!(snap, StoreMetricsSnapshot { billed, ..unbilled });

        // No rest pattern: a per-op field added to the snapshot has to be
        // compared here too. The two store-wide totals have no task.
        let StoreMetricsSnapshot {
            put,
            get,
            head,
            list,
            list_delimited,
            delete,
            get_unverified: _,
            list_unaddressable: _,
            billed: _,
        } = snap;
        for (op, total) in [
            (StoreOp::Put, put),
            (StoreOp::Get, get),
            (StoreOp::Head, head),
            (StoreOp::List, list),
            (StoreOp::ListDelimited, list_delimited),
            (StoreOp::Delete, delete),
        ] {
            let blocks = StoreTask::ALL.map(|task| *metrics.task_snapshot(task).op(op));
            let sum = |field: &dyn Fn(&OpMetricsSnapshot) -> u64| -> u64 {
                blocks.iter().map(field).sum()
            };
            let OpMetricsSnapshot {
                calls,
                ok,
                errors,
                bytes,
                attempts,
                latency_micros_buckets,
                latency_nanos_total,
            } = total;
            let name = op.name();
            assert_eq!(calls, sum(&|b| b.calls), "{name}.calls");
            assert_eq!(ok, sum(&|b| b.ok), "{name}.ok");
            assert_eq!(bytes, sum(&|b| b.bytes), "{name}.bytes");
            assert_eq!(attempts, sum(&|b| b.attempts), "{name}.attempts");
            assert_eq!(
                latency_nanos_total,
                sum(&|b| b.latency_nanos_total),
                "{name}.latency_nanos_total"
            );
            for class in StoreErrorClass::ALL {
                assert_eq!(
                    errors[class.index()],
                    sum(&|b| b.error_count(class)),
                    "{name}.errors[{}]",
                    class.name()
                );
            }
            for (bucket, count) in latency_micros_buckets.iter().enumerate() {
                assert_eq!(
                    *count,
                    sum(&|b| b.latency_micros_buckets[bucket]),
                    "{name}.latency_micros_buckets[{bucket}]"
                );
            }
        }

        // calls, ok, bytes, attempts. An injected failure never reaches the
        // backend, so it has a call and no attempt.
        let figures = |b: &OpMetricsSnapshot| (b.calls, b.ok, b.bytes, b.attempts);
        assert_eq!(figures(&put), (4, 2, 20, 3));
        assert_eq!(figures(&get), (4, 2, 14, 6));
        assert_eq!(figures(&head), (2, 1, 0, 1));
        assert_eq!(figures(&list), (2, 1, 0, 1));
        assert_eq!(figures(&list_delimited), (2, 1, 0, 1));
        assert_eq!(figures(&delete), (3, 2, 0, 2));
        let latency: u64 = StoreOp::ALL
            .map(|op| snap.op(op).latency_nanos_total)
            .iter()
            .sum();
        assert_eq!(latency, 17 * 17 * 100_000);

        // Where each figure went.
        let block = |task, op| *metrics.task_snapshot(task).op(op);
        let error = |task, op, class| block(task, op).error_count(class);
        assert_eq!(
            figures(&block(StoreTask::Ingest, StoreOp::Put)),
            (3, 2, 16, 3)
        );
        assert_eq!(
            figures(&block(StoreTask::Harness, StoreOp::Put)),
            (1, 0, 4, 0)
        );
        assert_eq!(
            figures(&block(StoreTask::Compaction, StoreOp::Get)),
            (2, 1, 10, 4)
        );
        assert_eq!(
            figures(&block(StoreTask::Probe, StoreOp::Get)),
            (1, 1, 4, 2)
        );
        assert_eq!(figures(&block(StoreTask::Scan, StoreOp::Get)), (1, 0, 0, 0));
        assert_eq!(
            figures(&block(StoreTask::Plan, StoreOp::Head)),
            (1, 1, 0, 1)
        );
        assert_eq!(
            figures(&block(StoreTask::Control, StoreOp::Head)),
            (1, 0, 0, 0)
        );
        assert_eq!(
            figures(&block(StoreTask::Resolve, StoreOp::List)),
            (1, 1, 0, 1)
        );
        assert_eq!(
            figures(&block(StoreTask::Fold, StoreOp::List)),
            (1, 0, 0, 0)
        );
        assert_eq!(
            figures(&block(StoreTask::Fold, StoreOp::ListDelimited)),
            (2, 1, 0, 1)
        );
        assert_eq!(
            figures(&block(StoreTask::Maintenance, StoreOp::Delete)),
            (2, 1, 0, 1)
        );
        assert_eq!(
            figures(&block(StoreTask::Unattributed, StoreOp::Delete)),
            (1, 1, 0, 1)
        );
        for (task, op, class) in [
            (
                StoreTask::Ingest,
                StoreOp::Put,
                StoreErrorClass::AlreadyExists,
            ),
            (StoreTask::Harness, StoreOp::Put, StoreErrorClass::Transient),
            (
                StoreTask::Compaction,
                StoreOp::Get,
                StoreErrorClass::NotFound,
            ),
            (StoreTask::Scan, StoreOp::Get, StoreErrorClass::Timeout),
            (
                StoreTask::Control,
                StoreOp::Head,
                StoreErrorClass::Permanent,
            ),
            (StoreTask::Fold, StoreOp::List, StoreErrorClass::Throttled),
            (
                StoreTask::Fold,
                StoreOp::ListDelimited,
                StoreErrorClass::Throttled,
            ),
            (
                StoreTask::Maintenance,
                StoreOp::Delete,
                StoreErrorClass::Timeout,
            ),
        ] {
            assert_eq!(error(task, op, class), 1, "{}.{}", task.name(), op.name());
        }
    }

    /// Every billed figure of the per-op snapshot is the sum over task, the
    /// kinds sum to `attempts`, and each is the workload's exact figure.
    #[tokio::test]
    async fn totals_over_task_and_kind_equal_the_per_op_totals() {
        let metrics = mixed_workload(true, true).await;
        let store = Arc::new(InstrumentedStore::with_metrics(
            AttemptingStore::new(&metrics, true),
            Arc::clone(&metrics),
        ));
        let compaction = store.for_task(StoreTask::Compaction);
        let hanging = compaction.get("hang", GetRange::Full);
        assert!(hanging.now_or_never().is_none());

        let snap = metrics.snapshot();
        let n = |count: Count| count.counted().expect("both recorders are present");
        let figures = |b: &OpBilledSnapshot| {
            // No rest pattern: a figure added to the block has to be compared.
            let OpBilledSnapshot {
                attempts_by_kind,
                retries,
                cancelled,
                wire_bytes_sent,
                wire_bytes_received,
            } = *b;
            let rest = [retries, cancelled, wire_bytes_sent, wire_bytes_received];
            (attempts_by_kind.map(n), rest.map(n))
        };
        for op in StoreOp::ALL {
            let (kinds, rest) = figures(&snap.billed.op(op));
            let tasks = StoreTask::ALL.map(|task| metrics.task_snapshot(task));
            let blocks = tasks.map(|task| (figures(&task.billed().op(op)), *task.op(op)));
            for (i, total) in kinds.iter().enumerate() {
                let sum: u64 = blocks.iter().map(|((kinds, _), _)| kinds[i]).sum();
                assert_eq!(*total, sum, "{} kind {i}", op.name());
            }
            for (i, total) in rest.iter().enumerate() {
                let sum: u64 = blocks.iter().map(|((_, rest), _)| rest[i]).sum();
                assert_eq!(*total, sum, "{} figure {i}", op.name());
            }
            let of_kinds: u64 = kinds.iter().sum();
            assert_eq!(of_kinds, snap.op(op).attempts, "{}", op.name());
            for ((kinds, _), block) in &blocks {
                assert_eq!(kinds.iter().sum::<u64>(), block.attempts, "{}", op.name());
            }
        }

        // whole and ranged attempts; retries, cancelled, bytes sent, received.
        let two = |op| {
            let (kinds, rest) = figures(&snap.billed.op(op));
            assert_eq!(kinds[2..], [0; 4], "no multipart request");
            ([kinds[0], kinds[1]], rest)
        };
        assert_eq!(two(StoreOp::Put), ([3, 0], [0, 0, 16, 6]));
        assert_eq!(two(StoreOp::Get), ([4, 4], [4, 1, 0, 4 * 107]));
        assert_eq!(two(StoreOp::Head), ([1, 0], [0, 0, 0, 2]));
        assert_eq!(two(StoreOp::List), ([1, 0], [0, 0, 0, 50]));
        assert_eq!(two(StoreOp::ListDelimited), ([1, 0], [0, 0, 0, 50]));
        assert_eq!(two(StoreOp::Delete), ([2, 0], [0, 0, 0, 4]));
        let fold = metrics.task_snapshot(StoreTask::Compaction);
        let (kinds, rest) = figures(&fold.billed().op(StoreOp::Get));
        assert_eq!((kinds[0], kinds[1]), (3, 3));
        assert_eq!(rest, [3, 1, 0, 3 * 107]);
    }

    /// Each call the decorator forwards, dropped while it waits, counts once
    /// as cancelled under its handle's task and adds nothing to `calls`,
    /// whether or not a request had gone out. A call that completes, `Ok` or
    /// `Err`, counts only as a call, and a future nobody polled as neither.
    #[tokio::test]
    async fn a_call_dropped_before_completion_counts_as_cancelled_and_not_as_a_call() {
        let metrics = Arc::new(StoreMetrics::default());
        let store = Arc::new(InstrumentedStore::with_metrics(
            AttemptingStore::new(&metrics, true),
            Arc::clone(&metrics),
        ));
        let fold = store.for_task(StoreTask::Fold);
        // calls, cancelled, attempts, for each operation.
        let figures = |task: StoreTask| {
            let snap = metrics.task_snapshot(task);
            StoreOp::ALL.map(|op| {
                let cancelled = snap.billed().op(op).cancelled.counted();
                let block = snap.op(op);
                (block.calls, cancelled.expect("counted"), block.attempts)
            })
        };
        let pin = crate::Pin::etag("e".to_string());

        let dropped = |key: &'static str| {
            let (full, opts) = (GetRange::Full, PutOptions::default());
            let polled = [
                fold.put(key, Bytes::from_static(b"x"), opts)
                    .now_or_never()
                    .is_some(),
                fold.get(key, full).now_or_never().is_some(),
                fold.get_pinned(key, full, &pin).now_or_never().is_some(),
                fold.get_with_pin(key, full).now_or_never().is_some(),
                fold.head(key).now_or_never().is_some(),
                fold.pin_of(key).now_or_never().is_some(),
                fold.list(key, None).now_or_never().is_some(),
                fold.list_after(key, None, None).now_or_never().is_some(),
                fold.list_delimited(key).now_or_never().is_some(),
                fold.delete(key).now_or_never().is_some(),
            ];
            assert_eq!(polled, [false; 10], "every call is pending when dropped");
        };
        dropped("hang");
        let once = [
            (0, 1, 1),
            (0, 3, 6),
            (0, 2, 2),
            (0, 2, 2),
            (0, 1, 1),
            (0, 1, 1),
        ];
        assert_eq!(figures(StoreTask::Fold), once);
        dropped("unsent");
        let twice = once.map(|(calls, cancelled, sent)| (calls, 2 * cancelled, sent));
        assert_eq!(figures(StoreTask::Fold), twice);

        drop(fold.head("never polled"));
        put_bytes(&fold, "k", b"v").await;
        fold.get("k", GetRange::Full).await.expect("get");
        fold.get("absent", GetRange::Full)
            .await
            .expect_err("absent");
        fold.head("k").await.expect("head");
        fold.list("", None).await.expect("list");
        fold.list_delimited("").await.expect("list_delimited");
        fold.delete("k").await.expect("delete");
        assert_eq!(
            figures(StoreTask::Fold),
            [
                (1, 2, 2),
                (2, 6, 10),
                (1, 4, 3),
                (1, 4, 3),
                (1, 2, 2),
                (1, 2, 2),
            ]
        );
        assert_eq!(
            figures(StoreTask::Unattributed),
            [(0, 0, 0); STORE_OP_COUNT]
        );
    }

    /// The memory store sends no request: only `cancelled`, the decorator's
    /// own, is a figure, and without the decorator nothing is.
    #[tokio::test]
    async fn the_memory_store_reads_the_request_counts_as_not_counted() {
        let store = InstrumentedStore::new(MemoryStore::new());
        store.head("absent").await.expect_err("absent");
        let snap = store.metrics().snapshot();
        assert_eq!(snap.head.calls, 1);
        let unrecorded = OpBilledSnapshot {
            attempts_by_kind: [Count::NotCounted; ATTEMPT_KIND_COUNT],
            retries: Count::NotCounted,
            cancelled: Count::Counted(0),
            wire_bytes_sent: Count::NotCounted,
            wire_bytes_received: Count::NotCounted,
        };
        for op in StoreOp::ALL {
            assert_eq!(snap.billed.op(op), unrecorded, "{}", op.name());
            let nothing = StoreMetrics::default().snapshot().billed.op(op);
            let cancelled = Count::NotCounted;
            assert_eq!(
                nothing,
                OpBilledSnapshot {
                    cancelled,
                    ..unrecorded
                }
            );
        }
    }

    /// An attempt recorded from outside the crate does not say whether it is a
    /// retry, so the operation's retries stop being a figure; the others stay.
    #[test]
    fn an_attempt_of_unknown_origin_makes_retries_not_counted() {
        let metrics = StoreMetrics::default();
        metrics.recorded_by_connector();
        let (task, kind) = (StoreTask::Fold, AttemptKind::Whole);
        metrics.record_request(task, StoreOp::Get, kind, Sent::Retry, 0);
        let retries = |op| metrics.snapshot().billed.op(op).retries;
        assert_eq!(retries(StoreOp::Get), Count::Counted(1));

        metrics.record_attempt(StoreOp::Get);
        assert_eq!(retries(StoreOp::Get), Count::NotCounted);
        assert_eq!(retries(StoreOp::Put), Count::Counted(0));
        assert_eq!(metrics.snapshot().get.attempts, 2);
        let fold = metrics.task_snapshot(task);
        assert_eq!(fold.billed().op(StoreOp::Get).retries, Count::Counted(1));
    }

    /// The test-support media upload and delete are the requests the GCS
    /// adapter sends with no operation scope. They count as attempts, under
    /// `unattributed` even while a task is in scope.
    #[tokio::test]
    async fn a_request_with_no_scope_counts_under_unattributed() {
        use crate::gcs::{GcsStore, fake::FakeGcs};
        use crate::store_task::as_task;

        let fake = FakeGcs::start("bucket").await.expect("bind the fake");
        let metrics = Arc::new(StoreMetrics::default());
        let store = GcsStore::with_metrics(fake.config(), Arc::clone(&metrics)).expect("store");
        as_task(StoreTask::Ingest, async {
            let data = Bytes::from_static(b"abc");
            store.upload_foreign("k", data).await.expect("upload");
            store.delete_foreign("k").await.expect("delete");
        })
        .await;

        assert_eq!(fake.requests().len(), 2);
        for task in StoreTask::ALL {
            for op in StoreOp::ALL {
                let expected = match (task, op) {
                    (StoreTask::Unattributed, StoreOp::Put | StoreOp::Delete) => 1,
                    _ => 0,
                };
                let attempts = metrics.task_snapshot(task).op(op).attempts;
                assert_eq!(attempts, expected, "{}.{}", task.name(), op.name());
            }
        }
    }

    /// A decorator over a tagged handle counts the calls it forwards under that
    /// handle's task, for each decorator that counts calls or forwards them.
    /// The parts of a multipart upload are counted by the scheduled handle
    /// alone, and are issued after the call that opened the upload returned.
    #[tokio::test]
    async fn a_decorator_over_a_tagged_handle_keeps_its_task() {
        use crate::scheduling::{ClassedStore, RequestClass, SchedulerConfig};

        let memory = Arc::new(MemoryStore::new());
        let tagged = memory.for_task(StoreTask::Compaction);

        let forwarded: Arc<dyn ObjectStoreBackend> =
            Arc::new(FaultStore::new(Arc::clone(&tagged), FaultPlan::empty()));
        let counted = InstrumentedStore::new(Arc::new(InstrumentedStore::new(forwarded)));
        put_bytes(&counted, "k", b"abc").await;
        counted.get("k", GetRange::Full).await.expect("get");
        for metrics in [counted.metrics(), counted.inner().metrics()] {
            assert_calls(&metrics, StoreOp::Put, &[(StoreTask::Compaction, 1, 1)]);
            assert_calls(&metrics, StoreOp::Get, &[(StoreTask::Compaction, 1, 1)]);
        }

        // Tagged below the scheduler, then above it.
        let below = ClassedStore::scheduled(tagged, SchedulerConfig::new(2, 2, 1));
        let above = ClassedStore::scheduled(memory, SchedulerConfig::new(2, 2, 1));
        for (classed, handle) in [
            (&below, below.background()),
            (&above, above.background().for_task(StoreTask::Compaction)),
        ] {
            put_bytes(&handle, "k", b"abc").await;
            let mut upload = handle.put_multipart("m").await.expect("open");
            for checksum in [None, Some(UploadChecksum::Crc32c(0))] {
                let _ = upload.put_part(Bytes::from_static(b"part"), checksum).await;
            }
            upload.abort().await.expect("abort");
            let metrics = classed
                .metrics(RequestClass::Background)
                .expect("scheduled");
            assert_calls(&metrics, StoreOp::Put, &[(StoreTask::Compaction, 3, 2)]);
        }
    }
}
