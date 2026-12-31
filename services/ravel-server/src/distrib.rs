//! ADR-0071 distributed read fan-out server wiring.
//!
//! This module turns the `ravel-query` distribution primitives
//! into a running cluster surface. It has three parts:
//!
//! * [`FragmentService`] -- the worker side. It implements the generated
//!   `SeriesFetch` gRPC service, guarding every `Pinned` call with a per-tenant,
//!   per-query fragment capability (ADR-0071 amendment, decision 2) and
//!   admitting it against one of two independent
//!   [`AdmissionClasses`] (`Pinned` or `Resolve`, selected by request scope;
//!   never the client-query cap), so a federation-heavy peer cluster queuing
//!   on the `Resolve` class can never delay this cluster's own intra-cluster
//!   `Pinned` slices. An intra-cluster pinned slice rebuilds each segment's
//!   own commit (or compaction) record key from the shipped identity and GETs
//!   and verifies that one record ([`ReconstructingSegmentResolver`]); it
//!   lists nothing and reads no manifest;
//!   only a cross-cluster resolve scope resolves a snapshot here, over which it
//!   builds a [`SnapshotSegmentResolver`]. Either way it delegates to the
//!   in-crate [`SeriesFetchService`] so a fragment fetch is byte-identical to
//!   what the local path would read.
//! * [`RoutingSliceFetcher`] -- the coordinator side. It implements the
//!   [`SliceFetcher`] seam the engine dispatches each slice through. It
//!   rendezvous-maps a slice's `(tenant_hash, signal, shard)` unit onto the live
//!   query-worker set: a slice this process owns runs locally with no network
//!   hop (through the same [`FragmentService`] the gRPC surface exposes), and a
//!   slice another worker owns is dispatched over an authed `tonic` channel.
//!
//!   The ADR-0071 failure matrix is enforced here (deliverable 1, 3, 4). A
//!   version-skewed worker is dropped at routing time, so a protocol mismatch
//!   costs no round trip. A first remote attempt
//!   lost at transport or answered `Unavailable` is re-dispatched exactly once
//!   to the next rendezvous worker, then executed coordinator-local; a typed
//!   failure surfaces only if local execution also fails. A worker-reported
//!   corruption, or any decode/framing fault, is terminal and typed straight
//!   through: it is never retried and never masked by a local fallback.
//! * [`spawn_heartbeat`] -- the membership loop. It writes this process's
//!   `sys/query/workers/<uuid>` heartbeat every interval and refreshes the
//!   shared live-worker set the router reads. On graceful shutdown it deletes
//!   its own record so a draining process drops out of every coordinator's live
//!   set immediately.
//!
//! # Observability
//!
//! ADR-0071 defines two observability surfaces, both delivered here. The
//! `ravel_distrib_*` metric family ([`FragmentMetrics`]) carries the
//! process-global, cardinality-safe counters (rendered under the closed
//! `{mode}` label alone). The per-slice `stats.fragments[]` detail
//! ([`FragmentStatEntry`], collected through a task-local [`FragmentStatsSink`])
//! is attached to a distributed query's stats JSON by the query handler: one
//! entry per dispatched slice, carrying its worker endpoint, segment count,
//! reported bytes, and outcome. It is absent when distribution is off, since no
//! fan-out records anything. The metric family and the stats field are
//! independent: per-slice cardinality lives only in the response body's
//! `fragments[]`, never as a metric label.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures::{Stream, StreamExt};
use parking_lot::{Mutex, RwLock};
use ravel_catalog::Catalog;
use ravel_cpu_gate::MonotonicClock;
use ravel_fleet::cluster_status::Reason;
use ravel_fleet::query_workers::{QueryRegistryRead, QueryWorkerRecord, QueryWorkers};
use ravel_fleet::worker_set;
use ravel_ingest::Clock;
use ravel_object_store::ObjectStoreBackend;
use ravel_object_store::instrument::{LATENCY_BUCKET_BOUNDS_MICROS, LATENCY_BUCKET_COUNT};
use ravel_proto::queryfrag::v1 as pb;
use ravel_query::FetchStats;
use ravel_query::ReadCache;
use ravel_query::SegmentFetcher;
use ravel_query::distrib::SliceStreamDecoder;
use ravel_query::distrib::client::{
    DistribError, SliceFetcher, SliceResponse, decode_slice_frames,
};
use ravel_query::distrib::codec;
use ravel_query::distrib::proto::series_fetch_client::SeriesFetchClient;
use ravel_query::distrib::proto::series_fetch_server::{SeriesFetch, SeriesFetchServer};
use ravel_query::distrib::service::{
    ReconstructingSegmentResolver, SegmentResolver, SeriesFetchService, SnapshotSegmentResolver,
    expired_slice_summary,
};
use ravel_query::http::TenantResolver;
use ravel_types::accounting::{QueryAccounting, QueryAccountingSnapshot};
use ravel_types::{Signal, TenantHash, TimeRange};
use tonic::transport::Channel;
use uuid::Uuid;

use crate::cluster::LastRead;

/// Bound on the TCP connect to a remote worker. An unreachable worker times
/// out here and the slice falls back to local execution (ADR-0071 failure
/// semantics), since the coordinator can always read any slice itself.
/// Without this bound a black-holed endpoint blocks on the kernel's TCP SYN
/// timeout (often over two minutes). It covers the connect only: the TLS
/// handshake is bounded by [`TLS_HANDSHAKE_TIMEOUT`].
pub const REMOTE_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

/// Bound on the TLS handshake of every client TLS configuration this process
/// dials a gRPC peer with: [`fragment_client_tls`] (both distributed lanes) and
/// a federated remote's. `connect_timeout` bounds the TCP connect only, so a
/// peer that accepts the connection and never completes TLS would otherwise
/// hold the dial until the query's deadline. A handshake that times out fails
/// the dial as a transport error, which takes the same path as a refused
/// connection on each lane.
pub const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(3);

/// How long an intra-cluster or federation HTTP/2 connection may go without
/// receiving a frame before the client sends a keepalive PING.
pub const HTTP2_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);

/// How long the client waits for that PING's acknowledgement before it closes
/// the connection. A peer or path that goes silent after connecting is then
/// detected within [`HTTP2_KEEPALIVE_INTERVAL`] plus this, and the in-flight
/// fetch fails as a transport error rather than waiting for the query
/// deadline. A worker whose HTTP/2 layer still answers PINGs while its fetch
/// is stuck is not detected here; the query deadline bounds that case.
pub const HTTP2_KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(10);

/// Whether keepalive PINGs are sent on a connection with no open stream. On,
/// so a cached channel whose peer died between queries is probed while idle
/// rather than only once a query sends on it.
pub const HTTP2_KEEPALIVE_WHILE_IDLE: bool = true;

/// Apply the HTTP/2 keepalive this process uses on every intra-cluster and
/// federation dial.
fn with_http2_keepalive(endpoint: tonic::transport::Endpoint) -> tonic::transport::Endpoint {
    endpoint
        .http2_keep_alive_interval(HTTP2_KEEPALIVE_INTERVAL)
        .keep_alive_timeout(HTTP2_KEEPALIVE_TIMEOUT)
        .keep_alive_while_idle(HTTP2_KEEPALIVE_WHILE_IDLE)
}

/// The per-message ceiling on a fragment response frame this coordinator will
/// decode, set on every outbound `SeriesFetchClient` (issue #1687).
///
/// It is the cap tonic already applies by default today, made explicit for the
/// same reason the OTLP and OTAP services state theirs (`lib.rs`): the
/// coordinator's own per-slice caps bound an aggregate, and the size of ONE
/// frame is bounded only here, so leaving it to a dependency's default means a
/// tonic release could raise it without any change in this repository. A
/// conforming worker emits one frame per returned run, orders of magnitude
/// below this.
const MAX_FRAGMENT_DECODING_MESSAGE_BYTES: usize = 4 * 1024 * 1024;

/// The closed reason label for a rejected fragment capability (ADR-0071
/// amendment, decision 2). Every `Pinned` fetch's capability check that fails
/// increments exactly one of these; the set is fixed and cardinality-safe, so it
/// is a legitimate metric label (ADR-0044 section 4). A signal mismatch counts
/// as [`CapabilityReject::QueryMismatch`]: the signal is part of a query's
/// identity, so a capability whose signal differs from the request's was not
/// minted for this query.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CapabilityReject {
    /// The request carried no fragment capability at all.
    Missing,
    /// The capability was malformed (wrong length) or its MAC did not verify
    /// under any configured key.
    BadMac,
    /// The capability's `expires_unix_ns` is at or before the injected clock.
    Expired,
    /// The request's `tenant_hash` did not equal the capability's claimed tenant.
    TenantMismatch,
    /// The request's `query_id` or `signal` did not equal the capability's
    /// claims.
    QueryMismatch,
}

/// What [`FragmentService::verify_capability`] concluded about a `Pinned`
/// fetch's capability once every check that refuses with a `tonic::Status`
/// passed or was never reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CapabilityCheck {
    /// Verified and live until `expires_unix_ns`.
    Live { expires_unix_ns: i64 },
    /// MAC-valid but at or past its expiry: the query it was minted for is
    /// over.
    Expired,
}

impl CapabilityReject {
    /// Every reason, in the fixed label order the counters are indexed by.
    const ALL: [CapabilityReject; 5] = [
        CapabilityReject::Missing,
        CapabilityReject::BadMac,
        CapabilityReject::Expired,
        CapabilityReject::TenantMismatch,
        CapabilityReject::QueryMismatch,
    ];

    /// The stable `reason` metric label value.
    pub fn reason(self) -> &'static str {
        match self {
            CapabilityReject::Missing => "missing",
            CapabilityReject::BadMac => "bad_mac",
            CapabilityReject::Expired => "expired",
            CapabilityReject::TenantMismatch => "tenant_mismatch",
            CapabilityReject::QueryMismatch => "query_mismatch",
        }
    }

    fn index(self) -> usize {
        match self {
            CapabilityReject::Missing => 0,
            CapabilityReject::BadMac => 1,
            CapabilityReject::Expired => 2,
            CapabilityReject::TenantMismatch => 3,
            CapabilityReject::QueryMismatch => 4,
        }
    }
}

/// The two independent admission classes for inbound fragment fetches
/// (issue #1722). `Pinned` fetches serve
/// this cluster's own intra-cluster fan-out; `Resolve` fetches serve
/// cross-cluster federation reads. Each class queues (never rejects) against
/// its own cap, so a class saturated with one kind of traffic never delays
/// the other: a peer cluster driving the `Resolve` class to its limit cannot
/// starve this cluster's `Pinned` slices, and vice versa.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionClass {
    /// Intra-cluster fan-out: a capability-authorized fetch from this
    /// cluster's own coordinator.
    Pinned,
    /// Cross-cluster federation: a fetch from a peer cluster's coordinator,
    /// authorized by an ordinary tenant credential.
    Resolve,
}

impl AdmissionClass {
    /// Every class, in the fixed label order the per-class arrays are indexed
    /// by.
    const ALL: [AdmissionClass; 2] = [AdmissionClass::Pinned, AdmissionClass::Resolve];

    /// The stable `class` metric label value.
    pub fn label(self) -> &'static str {
        match self {
            AdmissionClass::Pinned => "pinned",
            AdmissionClass::Resolve => "resolve",
        }
    }

    fn index(self) -> usize {
        match self {
            AdmissionClass::Pinned => 0,
            AdmissionClass::Resolve => 1,
        }
    }
}

/// The `ravel_distrib_*` metric family (ADR-0071). Process-global
/// atomics, read at `/metrics` scrape time. Carries only the closed `mode`
/// label (and the closed `class` label on the admission series and `reason` on
/// the capability reject counter) at render time; never a per-shard, per-worker, or per-tenant label (ADR-0044 section
/// 4).
#[derive(Debug)]
pub struct FragmentMetrics {
    /// Inbound fragment requests served after passing capability auth and
    /// admission.
    fragment_requests_total: AtomicU64,
    /// Inbound cross-cluster federation (resolve-scope) requests refused because
    /// the presented credential is not a valid tenant credential.
    fragment_auth_failures_total: AtomicU64,
    /// Inbound `Pinned` fetches refused by capability verification, indexed by
    /// [`CapabilityReject`] (ADR-0071 amendment, decision 2). Rendered under the
    /// closed `reason` label as `ravel_distrib_fragment_capability_rejects_total`.
    fragment_capability_rejects: [AtomicU64; 5],
    /// Fragment requests currently holding an admission permit (gauge),
    /// indexed by [`AdmissionClass`]. Rendered under the closed `class` label.
    fragment_inflight: [AtomicU64; 2],
    /// Admission acquires that found their class's semaphore saturated and had
    /// to queue, indexed by [`AdmissionClass`]. Rendered under the closed
    /// `class` label; a class queuing does not mean it rejected anything (this
    /// admission never rejects), only that a caller waited for a permit.
    fragment_admission_waits_total: [AtomicU64; 2],
    /// Admitted slices this worker stopped mid-run because their query's
    /// deadline passed while they read, indexed by [`AdmissionClass`].
    /// Rendered under the closed `class` label. A slice refused before it ran
    /// is not counted here: a `Pinned` refusal counts under the `expired`
    /// capability reject reason.
    fragment_deadline_stops_total: [AtomicU64; 2],
    /// Record GETs this worker's pinned resolves issued (ADR-0071
    /// pinned-record amendment decision 5, and the record-GET counter
    /// amendment): one per pinned L0 segment, one per pinned L1 part, two for
    /// an L1 part only a rewrite record describes. Deliberately outside the
    /// query's accounting and absent from the slice summary, so this counter
    /// is the only place the resolve phase's request cost is reported.
    fragment_record_get_requests_total: AtomicU64,
    /// Bytes those record GETs transferred. Wire bytes as the store served
    /// them: a GET that missed transferred none, so a rewrite-only L1 part
    /// adds two requests and one record's bytes.
    fragment_record_get_bytes_total: AtomicU64,
    /// Slices this coordinator executed locally (self-mapped, no network hop).
    slices_local_total: AtomicU64,
    /// Slices this coordinator dispatched to a remote worker successfully.
    slices_remote_total: AtomicU64,
    /// Slices whose first remote attempt was lost or `Unavailable` and were
    /// re-dispatched once to the next rendezvous worker (ADR-0071 deliverable
    /// 1). Counted once per slice that entered re-dispatch, whether the next
    /// worker then succeeded or the slice went on to fall back local.
    slices_redispatched_total: AtomicU64,
    /// Slices whose remote dispatch failed at transport and fell back to local.
    slices_fallback_total: AtomicU64,
    /// Per-slice fetch latency, bucketed like the store-latency histogram.
    slice_fetch_micros_buckets: [AtomicU64; LATENCY_BUCKET_COUNT],
    /// Sum of per-slice fetch latencies, in nanoseconds, for the `_sum` series.
    slice_fetch_nanos_total: AtomicU64,
    /// Dead-endpoint quarantine events (ADR-0071 amendment, decision 3): a
    /// fragment endpoint whose dispatch was classified re-dispatchable
    /// (transport loss or an `Unavailable` summary) was recorded in the
    /// coordinator's quarantine map. Counted once per marking dispatch, so a
    /// re-mark after a readmitted-but-still-dead endpoint fails again counts
    /// again.
    quarantine_marks_total: AtomicU64,
    /// Quarantine readmit events (ADR-0071 amendment, decision 3): a
    /// quarantined endpoint published a strictly newer heartbeat stamp than the
    /// one recorded at mark time, so its entry was cleared and it is ranked
    /// again on this dispatch. The worker's own heartbeat is the half-open
    /// probe.
    quarantine_readmits_total: AtomicU64,
    /// Endpoints currently held in the coordinator's quarantine map (gauge).
    /// Kept in step with the map's length after every mark, readmit, and prune.
    quarantine_current: AtomicU64,
    /// Sibling `sys/query/workers/` records this process's live-set reads
    /// rejected, by reason (ADR-1918 decision 4). Shared with the process's
    /// `QueryWorkers`, which counts into it. Rendered under the closed
    /// `reason` label as `ravel_query_worker_record_rejects_total`.
    query_worker_record_rejects: Arc<ravel_fleet::query_workers::RecordRejectMetrics>,
    /// [`spawn_heartbeat`] iterations whose `write_heartbeat` call returned an
    /// error. The drain write at shutdown is not an iteration and is not
    /// counted.
    query_worker_heartbeat_write_failures_total: AtomicU64,
    /// [`spawn_heartbeat`] iterations whose `registry_read` call returned an
    /// error, which leaves the live set as it was.
    query_worker_registry_read_failures_total: AtomicU64,
}

impl Default for FragmentMetrics {
    fn default() -> Self {
        FragmentMetrics {
            fragment_requests_total: AtomicU64::new(0),
            fragment_auth_failures_total: AtomicU64::new(0),
            fragment_capability_rejects: std::array::from_fn(|_| AtomicU64::new(0)),
            fragment_inflight: std::array::from_fn(|_| AtomicU64::new(0)),
            fragment_admission_waits_total: std::array::from_fn(|_| AtomicU64::new(0)),
            fragment_deadline_stops_total: std::array::from_fn(|_| AtomicU64::new(0)),
            fragment_record_get_requests_total: AtomicU64::new(0),
            fragment_record_get_bytes_total: AtomicU64::new(0),
            slices_local_total: AtomicU64::new(0),
            slices_remote_total: AtomicU64::new(0),
            slices_redispatched_total: AtomicU64::new(0),
            slices_fallback_total: AtomicU64::new(0),
            slice_fetch_micros_buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            slice_fetch_nanos_total: AtomicU64::new(0),
            quarantine_marks_total: AtomicU64::new(0),
            quarantine_readmits_total: AtomicU64::new(0),
            quarantine_current: AtomicU64::new(0),
            query_worker_record_rejects: Arc::default(),
            query_worker_heartbeat_write_failures_total: AtomicU64::new(0),
            query_worker_registry_read_failures_total: AtomicU64::new(0),
        }
    }
}

/// One pinned resolve's record GETs, reported by the in-crate worker service
/// (ADR-0071 record-GET counter amendment). The slice summary cannot carry
/// them without a `queryfrag` field, so this process-global pair is where they
/// surface; the totals are per process, not per query, and carry no tenant
/// label, exactly like the fragment counters beside them.
impl ravel_query::distrib::service::RecordGetObserver for FragmentMetrics {
    fn observe_record_gets(&self, requests: u64, bytes: u64) {
        self.fragment_record_get_requests_total
            .fetch_add(requests, Ordering::Relaxed);
        self.fragment_record_get_bytes_total
            .fetch_add(bytes, Ordering::Relaxed);
    }
}

impl FragmentMetrics {
    pub fn new() -> Self {
        Self::default()
    }

    fn record_fragment_request(&self) {
        self.fragment_requests_total.fetch_add(1, Ordering::Relaxed);
    }

    fn record_fragment_auth_failure(&self) {
        self.fragment_auth_failures_total
            .fetch_add(1, Ordering::Relaxed);
    }

    fn record_capability_reject(&self, reason: CapabilityReject) {
        self.fragment_capability_rejects[reason.index()].fetch_add(1, Ordering::Relaxed);
    }

    fn inc_inflight(&self, class: AdmissionClass) {
        self.fragment_inflight[class.index()].fetch_add(1, Ordering::Relaxed);
    }

    fn dec_inflight(&self, class: AdmissionClass) {
        // Saturating: an underflow would only happen on a double-drop, which the
        // permit guard's ownership prevents, but clamp rather than wrap.
        let _ = self.fragment_inflight[class.index()].try_update(
            Ordering::Relaxed,
            Ordering::Relaxed,
            |v| Some(v.saturating_sub(1)),
        );
    }

    /// Record that an admission acquire found `class`'s semaphore saturated
    /// and had to queue.
    fn record_admission_wait(&self, class: AdmissionClass) {
        self.fragment_admission_waits_total[class.index()].fetch_add(1, Ordering::Relaxed);
    }

    /// Record that an admitted `class` slice was stopped mid-run at its
    /// query's deadline.
    fn record_deadline_stop(&self, class: AdmissionClass) {
        self.fragment_deadline_stops_total[class.index()].fetch_add(1, Ordering::Relaxed);
    }

    fn record_slice_local(&self) {
        self.slices_local_total.fetch_add(1, Ordering::Relaxed);
    }

    fn record_slice_remote(&self) {
        self.slices_remote_total.fetch_add(1, Ordering::Relaxed);
    }

    fn record_slice_redispatched(&self) {
        self.slices_redispatched_total
            .fetch_add(1, Ordering::Relaxed);
    }

    fn record_slice_fallback(&self) {
        self.slices_fallback_total.fetch_add(1, Ordering::Relaxed);
    }

    /// Record one dead-endpoint quarantine mark (ADR-0071 amendment, decision
    /// 3): a marking dispatch just recorded an endpoint into the quarantine map.
    fn record_quarantine_mark(&self) {
        self.quarantine_marks_total.fetch_add(1, Ordering::Relaxed);
    }

    /// Record one quarantine readmit (ADR-0071 amendment, decision 3): a
    /// strictly newer heartbeat stamp cleared an endpoint's quarantine entry.
    fn record_quarantine_readmit(&self) {
        self.quarantine_readmits_total
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Publish the current quarantine-map size as the gauge, called by the
    /// coordinator under its map lock after every mark, readmit, and prune.
    fn set_quarantine_current(&self, current: u64) {
        self.quarantine_current.store(current, Ordering::Relaxed);
    }

    fn record_query_worker_heartbeat_write_failure(&self) {
        self.query_worker_heartbeat_write_failures_total
            .fetch_add(1, Ordering::Relaxed);
    }

    fn record_query_worker_registry_read_failure(&self) {
        self.query_worker_registry_read_failures_total
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Record one completed slice fetch's latency into the histogram.
    pub fn observe_slice_fetch(&self, elapsed: Duration) {
        let nanos = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        self.slice_fetch_nanos_total
            .fetch_add(nanos, Ordering::Relaxed);
        let index = latency_bucket(nanos);
        self.slice_fetch_micros_buckets[index].fetch_add(1, Ordering::Relaxed);
    }

    pub fn fragment_requests_total(&self) -> u64 {
        self.fragment_requests_total.load(Ordering::Relaxed)
    }

    pub fn fragment_auth_failures_total(&self) -> u64 {
        self.fragment_auth_failures_total.load(Ordering::Relaxed)
    }

    /// The count of `Pinned` fetches rejected for `reason` (ADR-0071 amendment,
    /// decision 2).
    pub fn capability_rejects(&self, reason: CapabilityReject) -> u64 {
        self.fragment_capability_rejects[reason.index()].load(Ordering::Relaxed)
    }

    /// The per-reason capability-reject counts paired with their
    /// [`CapabilityReject`], for the `/metrics` renderer to emit one series per
    /// reason under the `reason` label.
    pub fn capability_rejects_by_reason(&self) -> [(CapabilityReject, u64); 5] {
        CapabilityReject::ALL.map(|reason| (reason, self.capability_rejects(reason)))
    }

    pub fn fragment_inflight(&self, class: AdmissionClass) -> u64 {
        self.fragment_inflight[class.index()].load(Ordering::Relaxed)
    }

    /// The per-class in-flight gauge values paired with their
    /// [`AdmissionClass`], for the `/metrics` renderer to emit one series
    /// per class under the `class` label.
    pub fn fragment_inflight_by_class(&self) -> [(AdmissionClass, u64); 2] {
        AdmissionClass::ALL.map(|class| (class, self.fragment_inflight(class)))
    }

    pub fn fragment_admission_waits_total(&self, class: AdmissionClass) -> u64 {
        self.fragment_admission_waits_total[class.index()].load(Ordering::Relaxed)
    }

    /// The per-class admission-wait counts paired with their
    /// [`AdmissionClass`], for the `/metrics` renderer to emit one series
    /// per class under the `class` label.
    pub fn fragment_admission_waits_by_class(&self) -> [(AdmissionClass, u64); 2] {
        AdmissionClass::ALL.map(|class| (class, self.fragment_admission_waits_total(class)))
    }

    pub fn fragment_deadline_stops_total(&self, class: AdmissionClass) -> u64 {
        self.fragment_deadline_stops_total[class.index()].load(Ordering::Relaxed)
    }

    /// The per-class mid-run deadline stop counts paired with their
    /// [`AdmissionClass`], for the `/metrics` renderer to emit one series per
    /// class under the `class` label.
    pub fn fragment_deadline_stops_by_class(&self) -> [(AdmissionClass, u64); 2] {
        AdmissionClass::ALL.map(|class| (class, self.fragment_deadline_stops_total(class)))
    }

    /// Record GETs this process's pinned resolves have issued.
    pub fn fragment_record_get_requests_total(&self) -> u64 {
        self.fragment_record_get_requests_total
            .load(Ordering::Relaxed)
    }

    /// Bytes those record GETs transferred.
    pub fn fragment_record_get_bytes_total(&self) -> u64 {
        self.fragment_record_get_bytes_total.load(Ordering::Relaxed)
    }

    pub fn slices_local_total(&self) -> u64 {
        self.slices_local_total.load(Ordering::Relaxed)
    }

    pub fn slices_remote_total(&self) -> u64 {
        self.slices_remote_total.load(Ordering::Relaxed)
    }

    pub fn slices_redispatched_total(&self) -> u64 {
        self.slices_redispatched_total.load(Ordering::Relaxed)
    }

    pub fn slices_fallback_total(&self) -> u64 {
        self.slices_fallback_total.load(Ordering::Relaxed)
    }

    /// The per-bucket (non-cumulative) slice-fetch latency counts, for the
    /// renderer to turn into cumulative Prometheus buckets.
    pub fn slice_fetch_buckets(&self) -> [u64; LATENCY_BUCKET_COUNT] {
        std::array::from_fn(|i| self.slice_fetch_micros_buckets[i].load(Ordering::Relaxed))
    }

    pub fn slice_fetch_nanos_total(&self) -> u64 {
        self.slice_fetch_nanos_total.load(Ordering::Relaxed)
    }

    /// Total dead-endpoint quarantine marks (ADR-0071 amendment, decision 3).
    pub fn quarantine_marks_total(&self) -> u64 {
        self.quarantine_marks_total.load(Ordering::Relaxed)
    }

    /// Total quarantine readmits (ADR-0071 amendment, decision 3).
    pub fn quarantine_readmits_total(&self) -> u64 {
        self.quarantine_readmits_total.load(Ordering::Relaxed)
    }

    /// Endpoints currently quarantined (gauge; ADR-0071 amendment, decision 3).
    pub fn quarantine_current(&self) -> u64 {
        self.quarantine_current.load(Ordering::Relaxed)
    }

    /// Heartbeat loop iterations whose heartbeat write returned an error. The
    /// failed drain write at shutdown is not counted.
    pub fn query_worker_heartbeat_write_failures_total(&self) -> u64 {
        self.query_worker_heartbeat_write_failures_total
            .load(Ordering::Relaxed)
    }

    /// Heartbeat loop iterations whose registry read returned an error.
    pub fn query_worker_registry_read_failures_total(&self) -> u64 {
        self.query_worker_registry_read_failures_total
            .load(Ordering::Relaxed)
    }

    /// The query-worker record reject counters (ADR-1918 decision 4), to hand
    /// to `QueryWorkers::with_record_rejects`.
    pub fn query_worker_record_rejects(
        &self,
    ) -> &Arc<ravel_fleet::query_workers::RecordRejectMetrics> {
        &self.query_worker_record_rejects
    }
}

/// The bucket a duration falls in, replicating
/// `ravel_object_store::instrument`'s private bucketing over the same public
/// bounds so the `ravel_distrib_slice_fetch_seconds` histogram shares the store
/// histogram's bucket layout.
fn latency_bucket(elapsed_nanos: u64) -> usize {
    let micros = elapsed_nanos / 1_000;
    LATENCY_BUCKET_BOUNDS_MICROS
        .iter()
        .position(|bound| micros <= *bound)
        .unwrap_or(LATENCY_BUCKET_COUNT - 1)
}

/// Constant-time byte-slice equality for the bearer-token check, so a rejected
/// request cannot learn how many leading bytes of the token it guessed from the
/// comparison's timing. Lengths are compared first (a token's length is not the
/// secret); equal-length inputs are compared without an early exit.
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// One internal-workload admission class for inbound fragment fetches
/// (ADR-0071 deliverable 2). A plain counting semaphore, separate from the
/// client-query admission controller: a coordinator that holds a client-query
/// permit while it waits on its dispatched fragments can never deadlock
/// behind client queries queued on the client cap, because the workers
/// serving those fragments admit them here, against this independent bound.
///
/// One class alone does not protect a `Pinned` fetch from a `Resolve` fetch,
/// or vice versa: see [`AdmissionClasses`], which pairs two of these under
/// disjoint caps.
#[derive(Clone)]
pub struct FragmentAdmission {
    sem: Arc<tokio::sync::Semaphore>,
    metrics: Arc<FragmentMetrics>,
    class: AdmissionClass,
}

impl FragmentAdmission {
    /// A fragment admission class bounded by `max` concurrent fetches (clamped
    /// to at least 1).
    fn new(max: usize, metrics: Arc<FragmentMetrics>, class: AdmissionClass) -> Self {
        FragmentAdmission {
            sem: Arc::new(tokio::sync::Semaphore::new(max.max(1))),
            metrics,
            class,
        }
    }

    /// Acquire a fragment permit, queueing (never rejecting) when the class is
    /// saturated. `None` only if the semaphore was closed, which this process
    /// never does; the caller then maps it to an `Unavailable` status.
    async fn acquire(&self) -> Option<FragmentPermit> {
        let permit = match self.sem.clone().try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => {
                self.metrics.record_admission_wait(self.class);
                self.sem.clone().acquire_owned().await.ok()?
            }
        };
        self.metrics.inc_inflight(self.class);
        Some(FragmentPermit {
            _permit: permit,
            metrics: Arc::clone(&self.metrics),
            class: self.class,
        })
    }
}

/// Held for the duration of one admitted fragment fetch; releases the permit and
/// decrements the in-flight gauge on drop.
struct FragmentPermit {
    _permit: tokio::sync::OwnedSemaphorePermit,
    metrics: Arc<FragmentMetrics>,
    class: AdmissionClass,
}

impl Drop for FragmentPermit {
    fn drop(&mut self) {
        self.metrics.dec_inflight(self.class);
    }
}

/// The two independent admission classes a [`FragmentService`] admits fetches
/// against (issue #1722). `Pinned` and
/// `Resolve` each carry their own semaphore and their own cap, so a peer
/// cluster's federation reads queuing on `Resolve` never delays this
/// cluster's own `Pinned` slices, and a `Pinned` backlog never delays
/// `Resolve`. Both classes queue (never reject) when saturated, same as the
/// single class this replaces.
#[derive(Clone)]
pub struct AdmissionClasses {
    pinned: FragmentAdmission,
    resolve: FragmentAdmission,
}

impl AdmissionClasses {
    /// `max_pinned` and `max_resolve` are each clamped to at least 1
    /// concurrent fetch.
    pub fn new(max_pinned: usize, max_resolve: usize, metrics: Arc<FragmentMetrics>) -> Self {
        AdmissionClasses {
            pinned: FragmentAdmission::new(max_pinned, metrics.clone(), AdmissionClass::Pinned),
            resolve: FragmentAdmission::new(max_resolve, metrics, AdmissionClass::Resolve),
        }
    }

    fn for_class(&self, class: AdmissionClass) -> &FragmentAdmission {
        match class {
            AdmissionClass::Pinned => &self.pinned,
            AdmissionClass::Resolve => &self.resolve,
        }
    }
}

/// The fixed dNSName SAN every fragment worker certificate carries, and the one
/// server name a coordinator's outbound fragment dial verifies against (ADR-0071
/// amendment decision 1). The CA is dedicated to this surface, so any
/// certificate it signed for this name means "a fragment worker of this
/// cluster"; per-process certificate identity is deliberately not required (the
/// capability, not the certificate, is the authorization).
pub const FRAGMENT_TLS_SERVER_NAME: &str = "ravel-fragment";

/// The channel configuration a coordinator dials a peer's dedicated fragment
/// listener with, on both lanes: `SeriesFetch` (ADR-0071 amendment decision 1)
/// and SQL slice `DoGet` (ADR-1689 decision 1). It pins the operator CA,
/// verifies [`FRAGMENT_TLS_SERVER_NAME`], and presents this process's own
/// fragment certificate, since the listener requires one signed by that CA
/// (issue #1690). One key pair serves both directions: every fragment process
/// is both a worker and a coordinator. The handshake is bounded by
/// [`TLS_HANDSHAKE_TIMEOUT`].
pub fn fragment_client_tls(
    listener: &crate::config::FragmentListenerSettings,
) -> tonic::transport::ClientTlsConfig {
    tonic::transport::ClientTlsConfig::new()
        .timeout(TLS_HANDSHAKE_TIMEOUT)
        .ca_certificate(tonic::transport::Certificate::from_pem(
            &listener.tls_ca_pem,
        ))
        .identity(tonic::transport::Identity::from_pem(
            &listener.tls_cert_pem,
            &listener.tls_key_pem,
        ))
        .domain_name(FRAGMENT_TLS_SERVER_NAME)
}

/// Which listener a [`FragmentService`] instance is mounted on, and therefore
/// which request scopes it serves (ADR-0071 amendment decision 1). One
/// `FragmentServiceInner` is shared by every mounted clone; the role is the only
/// per-listener difference, so it lives outside the `Arc`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FragmentListenerRole {
    /// The public gRPC listener: serves `Resolve`/federation with ordinary
    /// tenant credentials only, and rejects `Pinned` outright. The dedicated
    /// fragment listener carries all `Pinned` traffic instead.
    PublicFederation,
    /// The dedicated TLS fragment listener: serves `Pinned`
    /// capability-authorized fetches only, and rejects `Resolve` outright.
    DedicatedFragment,
}

/// The worker-side fragment surface (ADR-0071 deliverables 1 and 2). Cheap to
/// clone (every field is an `Arc` or a small value): the gRPC server owns one
/// clone and the coordinator's [`RoutingSliceFetcher`] holds another for
/// no-hop local execution.
#[derive(Clone)]
pub struct FragmentService {
    inner: Arc<FragmentServiceInner>,
    /// The listener this clone is mounted on, gating which scopes `fetch`
    /// accepts (ADR-0071 amendment decision 1). Defaults to [`DedicatedFragment`];
    /// the listener assembly in `lib.rs` sets it per listener with
    /// [`FragmentService::with_role`]. Irrelevant for the coordinator's
    /// no-hop local execution, which bypasses `fetch` entirely.
    ///
    /// [`DedicatedFragment`]: FragmentListenerRole::DedicatedFragment
    role: FragmentListenerRole,
    /// This worker's own query limits, wired from the resolved process
    /// configuration by `lib.rs` through
    /// [`with_engine_config`](FragmentService::with_engine_config). Every
    /// slice this service runs clamps the coordinator's wire budget to these
    /// (issue #1687 part A), so a request from another cluster or another
    /// coordinator can never authorize more work here than this process's
    /// operator configured. `EngineConfig` is `Copy` and small, so it lives
    /// beside `role` outside the `Arc` rather than in the shared inner: the
    /// service is built before the process resolves its engine config, and a
    /// builder that rebuilt the inner would silently unshare the admission
    /// counters every mounted clone must agree on.
    ///
    /// Defaults to [`ravel_query::EngineConfig::default`], which is
    /// `Unlimited` bytes: a directly-constructed service (tests, benches)
    /// honours the wire budget verbatim, as before.
    engine: ravel_query::EngineConfig,
    /// The process-wide memory accountant (ADR-1170) every slice's
    /// `SegmentFetcher` reserves against, wired by `lib.rs` through
    /// [`with_memory_budget`](FragmentService::with_memory_budget) to the same
    /// instance the PromQL engine and SQL executor use. Lives beside `engine`
    /// outside the `Arc` for the same reason. Defaults to
    /// `MemoryBudget::unlimited()`.
    memory_budget: Arc<ravel_memory::MemoryBudget>,
    /// The ADR-1702 read CPU gate every slice's `SegmentFetcher` runs its
    /// catalog decodes on, wired by `lib.rs` through
    /// [`with_read_gate`](FragmentService::with_read_gate) to the server's
    /// read gate. Lives beside `engine` outside the `Arc` for the same reason.
    /// `None`, the default, decodes inline.
    read_gate: Option<Arc<ravel_cpu_gate::ReadGate>>,
}

struct FragmentServiceInner {
    /// The cluster fragment keys (ADR-0071 amendment, decision 2). The worker
    /// verifies a `Pinned` fetch's capability MAC against ALL of them, so key
    /// rotation needs no flag day: a capability minted under any current key
    /// verifies. Only the first mints, but the mint side lives on the
    /// coordinator ([`RoutingSliceFetcher`]); a pure worker never reads index 0.
    fragment_keys: Arc<Vec<[u8; 32]>>,
    /// The deployment's ordinary tenant resolver chain. Used only for
    /// cross-cluster federation (resolve-scope) requests, where a federating
    /// coordinator's credential is an ordinary tenant credential and the tenant
    /// is derived from it, never from the wire (ADR-0071 security). The
    /// intra-cluster pinned path never consults it.
    tenant_resolver: Arc<dyn TenantResolver>,
    admission: AdmissionClasses,
    catalog: Arc<Catalog>,
    store: Arc<dyn ObjectStoreBackend>,
    cache: Option<ReadCache>,
    clock: Arc<dyn Clock>,
    metrics: Arc<FragmentMetrics>,
    /// ADR-1195: the process-wide GET concurrency limiter, shared with every
    /// other fetcher this process builds. The distributed fragment path's
    /// `SegmentFetcher` (`resolve_and_run`) is wired to this same `Arc`, not a
    /// private pool sized from `--fetch-concurrency`.
    get_limiter: Arc<ravel_query::GetLimiter>,
}

/// The boxed frame stream the generated `SeriesFetch` server trait requires.
type FragmentStream =
    Pin<Box<dyn Stream<Item = Result<pb::FetchResponse, tonic::Status>> + Send + 'static>>;

impl FragmentService {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        fragment_keys: Arc<Vec<[u8; 32]>>,
        tenant_resolver: Arc<dyn TenantResolver>,
        admission: AdmissionClasses,
        catalog: Arc<Catalog>,
        store: Arc<dyn ObjectStoreBackend>,
        cache: Option<ReadCache>,
        clock: Arc<dyn Clock>,
        metrics: Arc<FragmentMetrics>,
        get_limiter: Arc<ravel_query::GetLimiter>,
    ) -> Self {
        FragmentService {
            inner: Arc::new(FragmentServiceInner {
                fragment_keys,
                tenant_resolver,
                admission,
                catalog,
                store,
                cache,
                clock,
                metrics,
                get_limiter,
            }),
            // A directly-constructed service serves `Pinned` only, as the
            // dedicated listener does. `lib.rs` sets an explicit role per
            // listener via `with_role`.
            role: FragmentListenerRole::DedicatedFragment,
            engine: ravel_query::EngineConfig::default(),
            memory_budget: Arc::new(ravel_memory::MemoryBudget::unlimited()),
            read_gate: None,
        }
    }

    /// Return a clone of this service carrying this worker's own resolved
    /// [`ravel_query::EngineConfig`], sharing the same `FragmentServiceInner`.
    /// Called once by `lib.rs` on the service every listener and the
    /// coordinator's no-hop path clone from, so every slice run in this
    /// process clamps its wire budget to the local configuration (issue
    /// #1687 part A).
    #[must_use]
    pub fn with_engine_config(&self, engine: ravel_query::EngineConfig) -> Self {
        FragmentService {
            inner: self.inner.clone(),
            role: self.role,
            engine,
            memory_budget: self.memory_budget.clone(),
            read_gate: self.read_gate.clone(),
        }
    }

    /// Return a clone of this service whose slices' `SegmentFetcher`s reserve
    /// against `budget`, sharing the same `FragmentServiceInner`. Called once
    /// by `lib.rs` with the process-wide budget, before any listener or the
    /// coordinator's no-hop local path takes a clone, so a worker's fetches
    /// draw down that worker process's own budget (issue #1255).
    #[must_use]
    pub fn with_memory_budget(&self, budget: Arc<ravel_memory::MemoryBudget>) -> Self {
        FragmentService {
            inner: self.inner.clone(),
            role: self.role,
            engine: self.engine,
            memory_budget: budget,
            read_gate: self.read_gate.clone(),
        }
    }

    /// Return a clone of this service whose slices' `SegmentFetcher`s run
    /// their catalog decodes on `gate` (ADR-1702 decision 4), sharing the same
    /// `FragmentServiceInner`. Called once by `lib.rs` with the server's read
    /// gate, before any listener or the coordinator's no-hop local path takes
    /// a clone.
    #[must_use]
    pub fn with_read_gate(&self, gate: Arc<ravel_cpu_gate::ReadGate>) -> Self {
        FragmentService {
            inner: self.inner.clone(),
            role: self.role,
            engine: self.engine,
            memory_budget: self.memory_budget.clone(),
            read_gate: Some(gate),
        }
    }

    /// Return a clone of this service bound to `role`, sharing the same
    /// `FragmentServiceInner` (ADR-0071 amendment decision 1). The listener
    /// assembly builds one service and mounts a role-specialized clone on each
    /// listener: [`PublicFederation`] on the public gRPC listener and
    /// [`DedicatedFragment`] on the dedicated TLS listener.
    ///
    /// [`PublicFederation`]: FragmentListenerRole::PublicFederation
    /// [`DedicatedFragment`]: FragmentListenerRole::DedicatedFragment
    pub fn with_role(&self, role: FragmentListenerRole) -> Self {
        FragmentService {
            inner: self.inner.clone(),
            role,
            engine: self.engine,
            memory_budget: self.memory_budget.clone(),
            read_gate: self.read_gate.clone(),
        }
    }

    /// Wrap this service in the generated gRPC server, ready to add to a
    /// cluster-internal `tonic` router. Mounted on the public gRPC listener
    /// (as [`PublicFederation`]) and the dedicated TLS fragment listener (as
    /// [`DedicatedFragment`]); never the public HTTP or mTLS client listeners.
    ///
    /// [`PublicFederation`]: FragmentListenerRole::PublicFederation
    /// [`DedicatedFragment`]: FragmentListenerRole::DedicatedFragment
    pub fn into_server(&self) -> SeriesFetchServer<FragmentService> {
        SeriesFetchServer::new(self.clone())
    }

    /// Stateless verification of a `Pinned` fetch's fragment capability
    /// (ADR-0071 amendment, decision 2). Replaces the shared bearer-token check.
    ///
    /// The capability travels in `request.fragment_capability`, never in gRPC
    /// metadata. Verification recomputes the keyed-BLAKE3 MAC over the claims and
    /// compares it in constant time against ALL configured fragment keys (so a
    /// capability minted under any current key verifies, and rotation needs no
    /// flag day), checks `expires_unix_ns` against the injected clock, and
    /// requires the request's `tenant_hash`, `signal`, and `query_id` to equal
    /// the claims. No store read, no cache, no coordination, no durable state.
    ///
    /// Every failure is a typed [`CapabilityReject`], counted under its closed
    /// `reason` label. The checks run in a fixed order (present, MAC, expiry,
    /// tenant, query) so a capability that fails multiple ways is attributed to
    /// the first, most-fundamental reason. Every failure but expiry is mapped
    /// to `Unauthenticated`.
    ///
    /// Expiry is the one check that does not refuse with a `tonic::Status`: a
    /// MAC-valid capability past its expiry returns [`CapabilityCheck::Expired`],
    /// which the handler counts and answers in-band with a `TIMEOUT` summary
    /// rather than an error, so the coordinator never quarantines the worker
    /// for it and ends the query only once its own deadline has passed. A live capability returns its `expires_unix_ns`, which the
    /// handler checks again once admitted and bounds the slice's run by.
    fn verify_capability(
        &self,
        request: &pb::FetchRequest,
    ) -> Result<CapabilityCheck, tonic::Status> {
        let reject = |reason: CapabilityReject, message: &'static str| {
            self.inner.metrics.record_capability_reject(reason);
            Err(tonic::Status::unauthenticated(message))
        };

        if request.fragment_capability.is_empty() {
            return reject(
                CapabilityReject::Missing,
                "fragment request rejected: missing capability",
            );
        }
        let (claims, presented_mac) = match codec::decode_capability(&request.fragment_capability) {
            Ok(parts) => parts,
            Err(_) => {
                return reject(
                    CapabilityReject::BadMac,
                    "fragment request rejected: malformed capability",
                );
            }
        };
        // Constant-time MAC compare against every configured key; a match under
        // any current key accepts. `constant_time_eq` already runs without an
        // early exit for equal-length inputs.
        let mac_ok = self
            .inner
            .fragment_keys
            .iter()
            .any(|key| constant_time_eq(&codec::capability_mac(key, &claims), &presented_mac));
        if !mac_ok {
            return reject(
                CapabilityReject::BadMac,
                "fragment request rejected: capability MAC did not verify",
            );
        }
        // The expiry is the query's own deadline. A capability whose expiry is
        // at or before now is dead.
        if claims.expires_unix_ns <= self.inner.clock.now_ns() {
            return Ok(CapabilityCheck::Expired);
        }
        // The wire tenant must equal the authorized tenant: a capability minted
        // for one tenant cannot authorize a fetch that names another. This is
        // the F-1 cross-tenant boundary.
        if request.tenant_hash.as_slice() != claims.tenant_hash.as_slice() {
            return reject(
                CapabilityReject::TenantMismatch,
                "fragment request rejected: capability tenant does not match request",
            );
        }
        // The query id and signal must equal the claims: a capability minted for
        // one query cannot authorize another (the signal is part of a query's
        // identity, so a signal mismatch is a query mismatch).
        if request.query_id.as_slice() != claims.query_id.as_slice()
            || request.signal != claims.signal
        {
            return reject(
                CapabilityReject::QueryMismatch,
                "fragment request rejected: capability query does not match request",
            );
        }
        Ok(CapabilityCheck::Live {
            expires_unix_ns: claims.expires_unix_ns,
        })
    }

    /// The in-band refusal of a slice whose query deadline has already passed:
    /// a zero-spend `TIMEOUT` summary. Shared by the checks on arrival and
    /// after admission, so both read the same on the wire. A `Pinned` refusal
    /// is a dead capability and counts under the `Expired` reject reason; a
    /// Resolve refusal carries no capability and counts nowhere.
    fn refuse_at_deadline(&self, class: AdmissionClass) -> pb::FetchResponse {
        let message = match class {
            AdmissionClass::Pinned => {
                self.inner
                    .metrics
                    .record_capability_reject(CapabilityReject::Expired);
                "fragment request refused: capability expired"
            }
            AdmissionClass::Resolve => "federated fetch refused: the query's deadline has passed",
        };
        expired_slice_summary(&QueryAccountingSnapshot::default(), message.to_string())
    }

    /// Run an admitted slice for at most `remaining` of this worker's clock,
    /// the time left to its query's deadline: a `Pinned` capability's expiry,
    /// or the deadline a federating coordinator put on a Resolve request.
    /// Reaching it drops the run, so the slice issues no store request once
    /// the timer fires (which, like the engine's own deadline, can be up to
    /// the timer's resolution late) and returns no result, and counts the stop
    /// under `class`. The slice then ends in-band with a `TIMEOUT` summary
    /// carrying what it spent before the stop. The coordinator ends the query
    /// on it once its own deadline has passed; before that it treats the stop
    /// as clock skew and re-dispatches or reads locally, without quarantine.
    async fn run_until_deadline(
        &self,
        request: pb::FetchRequest,
        class: AdmissionClass,
        remaining: Duration,
    ) -> Vec<pb::FetchResponse> {
        let spent = QueryAccounting::new();
        tokio::select! {
            // Biased so a run that finishes in the same poll as the deadline
            // still loses: the deadline is exclusive.
            biased;
            () = self.inner.clock.sleep(remaining) => {
                self.inner.metrics.record_deadline_stop(class);
                vec![expired_slice_summary(
                    &spent.snapshot(),
                    "fragment slice stopped: the query's deadline passed while it ran".to_string(),
                )]
            }
            frames = self.resolve_and_run(request, false, spent.clone()) => frames,
        }
    }

    /// Authenticate a cross-cluster federation (resolve-scope) request and
    /// derive its tenant from the presented credential, never from the wire.
    ///
    /// ADR-0071 requires the remote to treat a federating coordinator's
    /// credential as an ORDINARY TENANT CREDENTIAL: it runs the deployment's
    /// normal [`TenantResolver`] chain over the request metadata and takes the
    /// tenant from whatever that credential maps to. The cluster-internal
    /// fragment token is never accepted here (it is not in the tenant
    /// registry), and any `tenant_hash` a coordinator set on the wire is
    /// ignored. A federating cluster therefore reads only the tenant its own
    /// credential authorizes, never an arbitrary tenant it names.
    fn resolve_federation_tenant(
        &self,
        metadata: &tonic::metadata::MetadataMap,
    ) -> Result<TenantHash, tonic::Status> {
        crate::flight_auth::resolve_tenant(self.inner.tenant_resolver.as_ref(), metadata)
            .inspect_err(|_| self.inner.metrics.record_fragment_auth_failure())
    }

    /// Build the resolver for one intra-cluster pinned request.
    ///
    /// ADR-0071 is reconstruct-don't-trust: the coordinator ships each pinned
    /// segment's durable identity, and the worker rebuilds the key of that
    /// segment's own commit record (or, for an L1 part, compaction record) from
    /// the identity with `ravel_commit::keys`, GETs it, verifies it, and builds
    /// the segment ref from the verified record alone. No listing and no
    /// manifest is read on this path, so a compaction committed between the
    /// coordinator's resolve and this fetch cannot change which objects are
    /// read: records and the objects they name are immutable, and the
    /// coordinator's pins name them directly. A record that is missing, fails
    /// verification, or disagrees with the identity fails the slice as
    /// `Unsupported`, and the coordinator runs the query locally; a retryable
    /// store error on the record GET fails an inbound fetch as `Unavailable`,
    /// and the coordinator re-dispatches that slice, or fails the
    /// coordinator's own local attempt as `SnapshotInvalidated`, which is one
    /// re-resolve and retry (see [`FragmentService::run_local`]). Record GETs
    /// draw from this process's GET limiter.
    ///
    /// Returns `None` for a tenant hash we cannot decode or a signal other than
    /// metrics. The delegate service rejects both with the same typed status
    /// (`BadData`/`Unsupported`) before it ever consults a resolver, so the
    /// caller's stand-in is never asked to resolve anything.
    fn build_resolver(
        &self,
        request: &pb::FetchRequest,
    ) -> Option<Arc<ReconstructingSegmentResolver>> {
        let tenant_hash = decode_tenant_hash(&request.tenant_hash)?;
        // Only metrics are distributed; for any other signal the delegate
        // returns Unsupported regardless of the resolver.
        let signal = codec::signal_from_u32(request.signal).ok()?;
        if signal != Signal::Metrics {
            return None;
        }
        Some(Arc::new(ReconstructingSegmentResolver::new(
            self.inner.store.clone(),
            tenant_hash,
            signal,
            self.inner.get_limiter.clone(),
        )))
    }

    /// Rewrite a cross-cluster resolve-scope request into a pinned one over this
    /// cluster's own snapshot (ADR-0071 federation).
    ///
    /// A federated coordinator ships matchers and a time window with an empty
    /// [`pb::fetch_request::Scope::Resolve`] scope; the remote resolves its OWN
    /// snapshot over that window, applies its OWN erasure, and enforces its own
    /// budgets. This is not a trust shortcut: by the time this runs, the gRPC
    /// handler has already overwritten `request.tenant_hash` with the tenant its
    /// own [`TenantResolver`] chain derived from the presented credential (see
    /// [`FragmentService::resolve_federation_tenant`]), never the value the
    /// coordinator put on the wire. Resolution then takes the same catalog path a
    /// local query on this cluster takes, so a federated fetch reads exactly what
    /// a local query for that credential's tenant would. We turn the resolve scope
    /// into the pinned scope the in-crate
    /// [`SeriesFetchService`] already fetches from, pinning every segment of the
    /// resolved snapshot and attaching the snapshot's own erasure predicates
    /// (the coordinator never sends erasure for a resolve scope, and never
    /// re-applies it: the remote is authoritative for its own erasure).
    ///
    /// Returns the rewritten request paired with a resolver over the same
    /// snapshot. On any decode or resolve failure the request is returned
    /// unchanged (still resolve scope) with an empty resolver, so the delegate
    /// yields `Unsupported` and the coordinator fails the query typed, never a
    /// silent empty result. A snapshot with no segments is a valid empty-OK
    /// answer (this cluster holds no data for the tenant in that window).
    async fn resolve_scope(
        &self,
        mut request: pb::FetchRequest,
    ) -> (pb::FetchRequest, Arc<SnapshotSegmentResolver>) {
        let empty = || Arc::new(SnapshotSegmentResolver::new(std::iter::empty()));
        let Some(tenant_hash) = decode_tenant_hash(&request.tenant_hash) else {
            return (request, empty());
        };
        // Only metrics are distributed; any other signal is left as resolve
        // scope, which the delegate maps to Unsupported.
        if codec::signal_from_u32(request.signal) != Ok(Signal::Metrics) {
            return (request, empty());
        }
        let window = TimeRange {
            start_ns: request.window_start_ns,
            end_ns: request.window_end_ns,
        };
        let now_ns = self.inner.clock.now_ns();
        let snapshot = match self
            .inner
            .catalog
            .resolve(&tenant_hash, Signal::Metrics, window, &[], now_ns)
            .await
        {
            Ok(snapshot) => snapshot,
            // Leave the scope as Resolve: the delegate returns Unsupported and
            // the coordinator fails the federated query typed rather than
            // treating this cluster as having contributed an empty result.
            Err(err) => {
                tracing::warn!(error = %err, "federated resolve-scope snapshot resolve failed; leaving resolve scope for typed fallback");
                return (request, empty());
            }
        };
        // The remote is authoritative for its own erasure: derive it from this
        // cluster's snapshot, not from anything the coordinator sent.
        let erasure = ravel_query::snapshot_erasure_predicates(&snapshot);
        let identities = snapshot
            .segments
            .iter()
            .map(codec::encode_segment_identity)
            .collect();
        request.scope = Some(pb::fetch_request::Scope::Pinned(pb::PinnedScope {
            segments: identities,
        }));
        request.erasure = codec::encode_erasure(&erasure);
        let resolver = Arc::new(SnapshotSegmentResolver::new(snapshot.segments));
        (request, resolver)
    }

    /// Resolve the request's snapshot and run the slice through the in-crate
    /// [`SeriesFetchService`], collecting its frames. Shared by the gRPC handler
    /// (after auth and admission) and the coordinator's no-hop local path.
    ///
    /// `local_attempt` says which of those two callers this is. It is set only
    /// by [`run_local`](Self::run_local), and only changes the status a
    /// retryable record GET fails with (see
    /// [`SeriesFetchService::with_local_attempt`]).
    ///
    /// The slice's fetches are charged to `spent`, which a caller that may drop
    /// the run keeps a clone of (see [`run_until_deadline`](Self::run_until_deadline)).
    async fn resolve_and_run(
        &self,
        request: pb::FetchRequest,
        local_attempt: bool,
        spent: QueryAccounting,
    ) -> Vec<pb::FetchResponse> {
        // A cross-cluster resolve scope is rewritten to a pinned scope over this
        // cluster's own snapshot, and keeps the snapshot resolver that rewrite
        // built. An intra-cluster pinned scope reads each pinned segment's own
        // record at the key reconstructed from the shipped identity, and lists
        // nothing.
        match &request.scope {
            Some(pb::fetch_request::Scope::Resolve(_)) => {
                let (request, resolver) = self.resolve_scope(request).await;
                self.run_slice(request, resolver, true, local_attempt, spent)
                    .await
            }
            _ => match self.build_resolver(&request) {
                Some(resolver) => {
                    self.run_slice(request, resolver, false, local_attempt, spent)
                        .await
                }
                // The delegate refuses an undecodable tenant hash or a
                // non-metrics signal with a typed status before any resolver
                // call, so this stand-in is never consulted.
                None => {
                    let resolver = Arc::new(SnapshotSegmentResolver::new(std::iter::empty()));
                    self.run_slice(request, resolver, false, local_attempt, spent)
                        .await
                }
            },
        }
    }

    /// Run one slice through the in-crate [`SeriesFetchService`] with the
    /// resolver its scope selected, collecting the response frames.
    async fn run_slice<R: SegmentResolver + 'static>(
        &self,
        request: pb::FetchRequest,
        resolver: Arc<R>,
        federated: bool,
        local_attempt: bool,
        spent: QueryAccounting,
    ) -> Vec<pb::FetchResponse> {
        let mut fetcher = SegmentFetcher::new(self.inner.store.clone())
            .with_get_limiter(self.inner.get_limiter.clone())
            .with_memory_budget(self.memory_budget.clone());
        if let Some(cache) = &self.inner.cache {
            fetcher = fetcher.with_cache(cache.clone());
        }
        if let Some(gate) = &self.read_gate {
            fetcher = fetcher.with_read_gate(gate.clone());
        }
        // The worker's own limits clamp the coordinator's wire budget on every
        // slice (issue #1687 part A). A federated slice additionally enforces
        // this cluster's `max_series`/`max_samples`: the rewrite above turned
        // its scope into a pinned one over the LOCAL snapshot, so the service
        // can no longer tell where the request came from, and the requesting
        // coordinator folds this cluster's whole answer as one lump.
        // The resolve phase's record GETs are off the query's budget and off
        // the wire, so this process's own counters are where they are
        // reported (ADR-0071 record-GET counter amendment).
        let mut service = SeriesFetchService::new(fetcher, resolver)
            .with_engine_config(self.engine)
            .with_record_get_observer(self.inner.metrics.clone())
            .with_slice_accounting(spent);
        if federated {
            service = service.with_resolve_scope();
        }
        if local_attempt {
            service = service.with_local_attempt();
        }
        match service.fetch(tonic::Request::new(request)).await {
            Ok(response) => {
                let mut frames = Vec::new();
                let mut stream = response.into_inner();
                while let Some(frame) = stream.next().await {
                    // The in-crate service builds every frame eagerly and never
                    // yields a stream error; a defensive match keeps a future
                    // change from silently dropping data.
                    match frame {
                        Ok(frame) => frames.push(frame),
                        Err(status) => {
                            tracing::warn!(status = %status, "local fragment stream yielded an error frame");
                        }
                    }
                }
                frames
            }
            // The in-crate service's `fetch` is infallible (it maps every typed
            // failure into a summary frame), so this arm is unreachable in
            // practice; surface it as an empty result rather than panicking.
            Err(status) => {
                tracing::warn!(status = %status, "local fragment fetch returned a status");
                Vec::new()
            }
        }
    }

    /// Execute one slice in-process with no network hop, returning the same
    /// [`SliceResponse`] a remote fetch would. Skips capability auth and fragment
    /// admission: this is the coordinator's own work under its client-query
    /// permit, not an inbound request from another coordinator.
    ///
    /// This is the only caller that runs the slice as a local attempt, so a
    /// retryable record GET here fails `SnapshotInvalidated` (one re-resolve
    /// and retry) rather than `Unavailable` (terminal, since there is no
    /// worker left to re-dispatch to). Both of `dispatch`'s local arms reach
    /// it: the self-mapped or unroutable slice, and the fallback after the
    /// remote ladder is exhausted.
    async fn run_local(&self, request: pb::FetchRequest) -> Result<SliceResponse, DistribError> {
        let frames = self
            .resolve_and_run(request, true, QueryAccounting::new())
            .await;
        decode_slice_frames(frames)
    }
}

#[tonic::async_trait]
impl SeriesFetch for FragmentService {
    type FetchStream = FragmentStream;

    async fn fetch(
        &self,
        request: tonic::Request<pb::FetchRequest>,
    ) -> Result<tonic::Response<Self::FetchStream>, tonic::Status> {
        let (metadata, _extensions, mut inner) = request.into_parts();
        // The instant the slice's query stops: a verified `Pinned`
        // capability's expiry, or the deadline a federating coordinator put on
        // a Resolve request. `None` only for a Resolve request from a
        // coordinator that sends none (`0`), which runs unbounded here.
        let deadline_unix_ns;
        // Two distinct trust models share this surface (ADR-0071 security):
        //  - Pinned scope (intra-cluster fan-out): a per-tenant, per-query
        //    fragment capability carried in the request, with the tenant taken
        //    from the wire. Coordinator and worker are one trust domain, and the
        //    capability conveys no privilege over the bucket's S3 credentials
        //    (ADR-0071 amendment, decision 2).
        //  - Resolve scope (cross-cluster federation): the presented credential
        //    is an ordinary tenant credential. The tenant is resolved from it
        //    through the normal resolver chain and OVERRIDES any wire
        //    tenant_hash, so a federating cluster reads only the tenant its
        //    credential authorizes. A fragment capability is never accepted here.
        // The listener this clone is mounted on decides which scopes it serves
        // (ADR-0071 amendment decision 1). The scope check runs BEFORE any
        // credential is inspected: a Pinned request on the public listener is
        // refused whether or not it carries a valid capability, and a Resolve
        // request on the dedicated fragment listener is refused before the
        // resolver chain runs. The rejection is a typed `tonic::Status`; because
        // the SeriesFetch service is still registered on both listeners, the
        // caller sees this handler-level status, not a gRPC "unimplemented".
        match &inner.scope {
            Some(pb::fetch_request::Scope::Resolve(_)) => {
                if self.role == FragmentListenerRole::DedicatedFragment {
                    return Err(tonic::Status::permission_denied(
                        "resolve/federation scope is not served on the dedicated fragment \
                         listener; it carries Pinned intra-cluster fetches only. Federate to the \
                         cluster's public gRPC listener instead (ADR-0071 amendment decision 1).",
                    ));
                }
                let tenant = self.resolve_federation_tenant(&metadata)?;
                inner.tenant_hash = tenant.0.to_vec();
                // The deadline is the coordinator's wall clock read against
                // this cluster's: the same skew shape a Flight ticket's expiry
                // has (ADR-0071).
                deadline_unix_ns = (inner.deadline_unix_ns > 0).then_some(inner.deadline_unix_ns);
                if deadline_unix_ns.is_some_and(|d| d <= self.inner.clock.now_ns()) {
                    return Ok(frames_response(vec![
                        self.refuse_at_deadline(AdmissionClass::Resolve),
                    ]));
                }
            }
            _ => {
                if self.role == FragmentListenerRole::PublicFederation {
                    return Err(tonic::Status::permission_denied(
                        "pinned fragment scope is not served on the public gRPC listener; it \
                         serves Resolve/federation only. Dispatch Pinned fetches to the dedicated \
                         --fragment-listener over TLS (ADR-0071 amendment decision 1).",
                    ));
                }
                match self.verify_capability(&inner)? {
                    CapabilityCheck::Live { expires_unix_ns } => {
                        deadline_unix_ns = Some(expires_unix_ns);
                    }
                    CapabilityCheck::Expired => {
                        return Ok(frames_response(vec![
                            self.refuse_at_deadline(AdmissionClass::Pinned),
                        ]));
                    }
                }
            }
        }
        // Pinned and Resolve admit against disjoint classes (issue #1722), so a peer cluster's
        // federation reads queuing on Resolve can never delay this cluster's
        // own Pinned slices.
        let class = match &inner.scope {
            Some(pb::fetch_request::Scope::Resolve(_)) => AdmissionClass::Resolve,
            _ => AdmissionClass::Pinned,
        };
        let Some(_permit) = self.inner.admission.for_class(class).acquire().await else {
            return Err(tonic::Status::unavailable("fragment admission unavailable"));
        };
        // An inbound request, not a local attempt: this coordinator can still
        // re-dispatch the slice elsewhere, so a retryable record GET stays
        // `Unavailable`.
        let frames = match deadline_unix_ns {
            Some(deadline_unix_ns) => {
                // A deadline can pass while its request queues for admission.
                // Refused before any store request, and before the request is
                // counted, as the check on arrival refuses.
                let now_ns = self.inner.clock.now_ns();
                if deadline_unix_ns <= now_ns {
                    vec![self.refuse_at_deadline(class)]
                } else {
                    self.inner.metrics.record_fragment_request();
                    let remaining = Duration::from_nanos(
                        u64::try_from(deadline_unix_ns.saturating_sub(now_ns)).unwrap_or(0),
                    );
                    self.run_until_deadline(inner, class, remaining).await
                }
            }
            None => {
                self.inner.metrics.record_fragment_request();
                self.resolve_and_run(inner, false, QueryAccounting::new())
                    .await
            }
        };
        // The permit (and its in-flight gauge decrement) is held across the
        // eager fetch above, the whole admission window, then released here
        // before the already-built frames replay as a stream.
        drop(_permit);
        Ok(frames_response(frames))
    }
}

/// Replay a slice's already-built frames as the handler's response stream.
fn frames_response(frames: Vec<pb::FetchResponse>) -> tonic::Response<FragmentStream> {
    tonic::Response::new(Box::pin(futures::stream::iter(frames.into_iter().map(Ok))))
}

/// One per-slice entry in a distributed query's `stats.fragments[]` (ADR-0071
/// observability deliverable). [`RoutingSliceFetcher`] records one
/// for every slice a distributed query dispatches; the query handler renders
/// the collected entries into the stats JSON via [`crate::query::fragments_json`].
/// The family carries per-slice cardinality here, in the response body, never as
/// a metric label (ADR-0044 section 4).
#[derive(Debug, Clone)]
pub struct FragmentStatEntry {
    /// The worker the slice ran on: a remote worker's `host:port` fragment
    /// endpoint, or `"local"` for a self-mapped slice or one that fell back to
    /// local execution after a transport failure.
    pub worker_endpoint: String,
    /// Pinned segments the slice covered.
    pub segment_count: u64,
    /// Store bytes the slice's worker reported reading (its per-slice accounting
    /// `total_s3_bytes`); `0` when the slice ended in an error.
    pub bytes_reported: u64,
    /// Response frame bytes this coordinator accepted off the wire for the
    /// slice, summed over its remote attempts (issue #1687 part B). A BYTE-cap
    /// refusal includes the frame that tripped it, because
    /// `SliceStreamDecoder::push` adds the frame's length before it compares
    /// against the cap; a FRAME-cap refusal does not, because that check
    /// returns before the length is measured. `0` for a slice that ran
    /// coordinator-local, which moves no frames. Distinct from
    /// `bytes_reported`, which is store bytes the worker says it read.
    pub wire_bytes_consumed: u64,
    /// The slice's outcome: `"ok"` (ran to completion, local or remote),
    /// `"fallback"` (remote dispatch failed and the coordinator re-ran it
    /// locally), `"timeout"` (the slice ended `TIMEOUT` at the query's
    /// deadline), or `"error"` (the fetch returned a hard error or a `Corrupt`
    /// summary).
    pub status: &'static str,
}

tokio::task_local! {
    /// Per-query fragment-stats sink, installed by a query handler around its
    /// engine call (see [`with_fragment_stats`]). Every [`RoutingSliceFetcher`]
    /// slice driven on the same task records into it; unset on any task no
    /// handler scoped (an inbound gRPC fetch, or a distribution-off path), where
    /// recording is a silent no-op.
    static FRAGMENT_STATS: FragmentStatsSink;
}

/// A per-query collector the coordinator installs in task-local storage so each
/// dispatched slice records a [`FragmentStatEntry`]. Cheap to clone (an `Arc`):
/// the handler keeps one clone to [`take`](Self::take) the entries after the
/// query resolves while the engine's fan-out records into another.
#[derive(Clone, Default)]
pub struct FragmentStatsSink {
    entries: Arc<Mutex<Vec<FragmentStatEntry>>>,
}

impl FragmentStatsSink {
    pub fn new() -> Self {
        Self::default()
    }

    fn record(&self, entry: FragmentStatEntry) {
        self.entries.lock().push(entry);
    }

    /// Drain the collected per-slice entries.
    pub fn take(&self) -> Vec<FragmentStatEntry> {
        std::mem::take(&mut self.entries.lock())
    }
}

/// Run `future` with `sink` installed as the task-local fragment-stats sink, so
/// every [`RoutingSliceFetcher`] slice the future drives on this task records
/// into `sink`. The caller keeps its own clone of `sink` to read the entries
/// once the future resolves. The engine's fan-out polls its slice futures inline
/// (`buffer_unordered`, never a detached `spawn`), so they share this task's
/// local and every slice is captured.
pub async fn with_fragment_stats<F>(sink: FragmentStatsSink, future: F) -> F::Output
where
    F: std::future::Future,
{
    FRAGMENT_STATS.scope(sink, future).await
}

/// Record one completed slice into the task-local [`FragmentStatsSink`], if a
/// query handler scoped one on this task; a no-op otherwise.
///
/// `bytes_reported` is the slice's whole cost either way (issue #1723): the
/// summed accounting of every attempt on success, and the spend carried on the
/// error when the slice ended failed. It reads zero for a failure only when no
/// attempt got far enough to report a summary.
fn record_fragment_stat(
    result: &Result<SliceResponse, DistribError>,
    worker_endpoint: String,
    segment_count: u64,
    fell_back: bool,
    wire_bytes_consumed: u64,
) {
    let (bytes_reported, status) = match result {
        Ok(response) => (
            response.accounting.total_s3_bytes(),
            match response.status {
                pb::status::Code::Timeout => "timeout",
                pb::status::Code::Corrupt => "error",
                _ if fell_back => "fallback",
                _ => "ok",
            },
        ),
        Err(err) => (
            err.spend().map_or(0, |spend| spend.total_s3_bytes()),
            "error",
        ),
    };
    let entry = FragmentStatEntry {
        worker_endpoint,
        segment_count,
        bytes_reported,
        wire_bytes_consumed,
        status,
    };
    let _ = FRAGMENT_STATS.try_with(|sink| sink.record(entry));
}

/// The count of pinned segments a slice request carries, `0` for a request with
/// no pinned scope.
fn pinned_segment_count(request: &pb::FetchRequest) -> u64 {
    match &request.scope {
        Some(pb::fetch_request::Scope::Pinned(pinned)) => pinned.segments.len() as u64,
        _ => 0,
    }
}

/// One rendezvous-ranked owner of a slice's unit: either this coordinator
/// (execute locally, no hop) or a remote worker at a `host:port` fragment
/// endpoint. Produced in descending rendezvous rank by
/// [`RoutingSliceFetcher::ranked_owners`], version-skewed workers already
/// removed (ADR-0071: a protocol-version mismatch costs no round trip).
#[derive(Debug, Clone, PartialEq, Eq)]
enum Owner {
    /// This process owns (or is the failover for) the slice: run it locally.
    SelfLocal,
    /// A remote worker owns the slice; dispatch to this fragment endpoint.
    Remote(String),
}

/// What one attempt of a slice cost before it was abandoned (issue #1723).
///
/// A re-dispatched attempt is not a free attempt: the worker that reported
/// `Unavailable` had already GET the segments it managed to read, and the store
/// served them. `dispatch` carries this onto whichever attempt finally answers,
/// so the coordinator folds the sum of every attempt into the query's live
/// accounting handle rather than the survivor's share of it.
#[derive(Debug, Default, Clone)]
struct AttemptSpend {
    accounting: QueryAccountingSnapshot,
    stats: FetchStats,
}

impl AttemptSpend {
    /// Field-wise saturating sum, so a worker reporting near `u64::MAX` clamps
    /// instead of wrapping under the byte budget the coordinator re-enforces.
    fn merge(&mut self, other: &AttemptSpend) {
        self.accounting = self.accounting.saturating_merge(&other.accounting);
        self.stats.raw_f64_pages = self
            .stats
            .raw_f64_pages
            .saturating_add(other.stats.raw_f64_pages);
        self.stats.raw_f64_bytes = self
            .stats
            .raw_f64_bytes
            .saturating_add(other.stats.raw_f64_bytes);
        self.stats.histogram_series_skipped = self
            .stats
            .histogram_series_skipped
            .saturating_add(other.stats.histogram_series_skipped);
    }

    /// Whether this attempt spent anything at all: a pure-transport loss with
    /// no summary reports nothing, and merging it must stay a no-op.
    fn is_zero(&self) -> bool {
        self.accounting == QueryAccountingSnapshot::default() && self.stats == FetchStats::default()
    }

    /// Fold this carried spend into a slice result, so the coordinator sees one
    /// outcome whose accounting is the sum over every attempt.
    ///
    /// Both arms carry. On `Ok` the spend merges into the response's
    /// accounting and `FetchStats`. On `Err` there is no response to merge
    /// into, so the accounting rides on the error itself as
    /// [`DistribError::Spent`] and the coordinator folds it before it maps the
    /// error (issue #1723); that is the path a byte-cap refusal, a decode fault
    /// and a failed local fallback all take. What travels on that arm is
    /// `self`, the spend of the attempts already abandoned; the failing attempt
    /// adds its own only if its terminal summary was decoded first, which a
    /// decode-cap refusal never manages. The `FetchStats` page counters do not
    /// survive the `Err` arm: the coordinator returns no stats for a query that
    /// fails, so they would have no reader.
    ///
    /// An `Ok`-arm fold also sets the response's `carried_abandoned_spend`, so
    /// the coordinator knows this slice's accounting is more than one fetch of
    /// its segments and the query's estimate does not bound it (issue #3789).
    fn fold_into(
        &self,
        result: Result<SliceResponse, DistribError>,
    ) -> Result<SliceResponse, DistribError> {
        if self.is_zero() {
            return result;
        }
        let carried = self.accounting;
        result
            .map_err(|err| err.with_spend(&carried))
            .map(|mut response| {
                response.accounting = response.accounting.saturating_merge(&self.accounting);
                response.stats.raw_f64_pages = response
                    .stats
                    .raw_f64_pages
                    .saturating_add(self.stats.raw_f64_pages);
                response.stats.raw_f64_bytes = response
                    .stats
                    .raw_f64_bytes
                    .saturating_add(self.stats.raw_f64_bytes);
                response.stats.histogram_series_skipped = response
                    .stats
                    .histogram_series_skipped
                    .saturating_add(self.stats.histogram_series_skipped);
                response.carried_abandoned_spend = true;
                response
            })
    }
}

/// The in-band `TIMEOUT` a current worker answers an expired capability with,
/// standing in for an older worker's `Unauthenticated` refusal of one once the
/// query's deadline has passed on this coordinator, so the query fails with
/// `DeadlineExceeded` rather than as a transport error. `spend` is what the
/// refused attempt reported.
fn expired_capability_timeout(spend: AttemptSpend) -> SliceResponse {
    SliceResponse {
        scalar: Vec::new(),
        histogram: Vec::new(),
        partials: Vec::new(),
        accounting: spend.accounting,
        stats: spend.stats,
        series_returned: 0,
        samples_returned: 0,
        status: pb::status::Code::Timeout,
        status_message: "fragment slice refused: its capability expired".to_string(),
        carried_abandoned_spend: false,
        timing: ravel_query::distrib::client::SliceTiming::default(),
    }
}

/// The classification of one remote dispatch attempt (ADR-0071 deliverable 1).
enum Attempt {
    /// A terminal outcome: a decoded response with a non-`Unavailable` status,
    /// or a non-transport error (a decode/framing/corruption fault). Return it
    /// as the slice's result; do not re-dispatch or fall back around it. Boxed
    /// because a `SliceResponse` is large relative to the `Retry` variant.
    Keep(Box<Result<SliceResponse, DistribError>>),
    /// Transport loss or an `Unavailable` summary. Re-dispatch may skip past
    /// this attempt to the next rendezvous worker, then coordinator-local. The
    /// payload is what this abandoned attempt already spent (issue #1723): the
    /// response's own accounting for an `Unavailable` summary, whatever a
    /// terminal summary reported before a stream broke, and zero for a
    /// transport loss with no summary, where the worker's spend cannot be
    /// observed from here at all. Boxed to keep the variant small beside
    /// `Keep`.
    Retry(Box<AttemptSpend>),
    /// Re-dispatchable like [`Retry`](Self::Retry), from a worker that is
    /// alive: it refused the slice for its query's deadline while this
    /// coordinator's monotonic deadline had not passed. That is clock skew
    /// between the two processes, or an older worker answering an expired
    /// capability `Unauthenticated`, so the worker is not quarantined.
    Reroute(Box<AttemptSpend>),
}

/// The coordinator's [`SliceFetcher`] (ADR-0071 deliverable 3). Rendezvous-maps
/// each slice onto the live query-worker set and either runs it locally (no
/// hop) or dispatches it to the owning worker over an authed channel, with a
/// local fallback on transport failure.
pub struct RoutingSliceFetcher {
    /// This process's own worker id, set once the heartbeat handle is built.
    /// Until set, every slice routes local (safe: the coordinator can read any
    /// slice), so a query dispatched before the first heartbeat still succeeds.
    self_id: Arc<OnceLock<Uuid>>,
    /// The live worker set, refreshed by [`spawn_heartbeat`]. Starts empty.
    live_workers: Arc<RwLock<Arc<Vec<QueryWorkerRecord>>>>,
    /// The cluster fragment keys (ADR-0071 amendment, decision 2). The first key
    /// mints; every slice of a query gets a capability under it, including
    /// re-dispatches. Held as an `Arc` shared with the local [`FragmentService`],
    /// which verifies against the whole list.
    fragment_keys: Arc<Vec<[u8; 32]>>,
    /// The local fragment surface, used for self-mapped and fallback slices.
    local: FragmentService,
    /// Cached `tonic` channels, keyed by endpoint (a channel is cheap to clone
    /// but expensive to reconnect).
    channels: Mutex<HashMap<String, Channel>>,
    /// Dead-endpoint quarantine (ADR-0071 amendment, decision 3): a map from a
    /// fragment endpoint to the worker's `started_unix_ns` heartbeat stamp as
    /// seen in the live view at the moment its dispatch was classified
    /// re-dispatchable. Coordinator-local soft state, in memory only, no durable
    /// backing. `ranked_owners` drops a candidate that is present here and whose
    /// current live-view stamp is no newer than the recorded one, so the
    /// coordinator stops re-paying `REMOTE_CONNECT_TIMEOUT` to a dead worker for
    /// the up-to-4-heartbeat-interval window it stays ranked after death. A
    /// strictly newer stamp (the worker's own next heartbeat, the half-open
    /// probe) readmits it; an endpoint absent from the live view is pruned.
    quarantine: Mutex<HashMap<String, i64>>,
    /// The client TLS configuration for dialing a remote worker's dedicated
    /// fragment listener (ADR-0071 amendment decision 1), which every worker
    /// advertises as its `fragment_endpoint`: it pins the operator CA, verifies
    /// the fixed [`FRAGMENT_TLS_SERVER_NAME`] server name, and presents this
    /// process's fragment certificate ([`fragment_client_tls`]).
    client_tls: tonic::transport::ClientTlsConfig,
    /// The per-slice response frame cap this coordinator decodes under (issue
    /// #1687 part B). Always [`codec::MAX_SLICE_RESPONSE_FRAMES`] in a real
    /// process; only the tests lower it, so a test can drive a real stream
    /// across the cap without producing a million frames.
    max_slice_frames: usize,
    /// The per-slice response BYTE cap this coordinator decodes under (issue
    /// #1687 part B). Always [`codec::MAX_SLICE_RESPONSE_BYTES`] in a real
    /// process; only the tests lower it, so a test can drive a real stream
    /// across the cap without moving hundreds of megabytes over the wire.
    max_slice_bytes: u64,
    metrics: Arc<FragmentMetrics>,
    /// The clock each remote slice's decoder stamps its first accepted frame
    /// on (ADR-4802, `SliceTiming::first_frame_ns`). The coordinator subtracts
    /// the slice's start, read on the query's timings clock, from that stamp,
    /// so `lib.rs` fills this with the coordinator engine's own monotonic
    /// clock once the engine is built: every `QueryEngine` counts from its own
    /// construction, so another engine's clock would shift every stamp. Empty,
    /// the default, no slice is stamped.
    first_frame_clock: Arc<OnceLock<Arc<dyn MonotonicClock>>>,
}

/// Fill a [`RoutingSliceFetcher::with_first_frame_clock_cell`] cell with
/// `engine`'s monotonic clock: the cell must hold the clock the engine's query
/// timings read. A cell already filled keeps its first clock.
pub(crate) fn fill_first_frame_clock(
    cell: &OnceLock<Arc<dyn MonotonicClock>>,
    engine: &ravel_query::QueryEngine,
) {
    let _ = cell.set(engine.monotonic_clock());
}

impl RoutingSliceFetcher {
    /// `client_tls` is the configuration every remote dial uses; there is no
    /// plaintext dial (ADR-1689 decision 4).
    pub fn new(
        self_id: Arc<OnceLock<Uuid>>,
        live_workers: Arc<RwLock<Arc<Vec<QueryWorkerRecord>>>>,
        fragment_keys: Arc<Vec<[u8; 32]>>,
        local: FragmentService,
        metrics: Arc<FragmentMetrics>,
        client_tls: tonic::transport::ClientTlsConfig,
    ) -> Self {
        RoutingSliceFetcher {
            self_id,
            live_workers,
            fragment_keys,
            local,
            channels: Mutex::new(HashMap::new()),
            quarantine: Mutex::new(HashMap::new()),
            client_tls,
            max_slice_frames: codec::MAX_SLICE_RESPONSE_FRAMES,
            max_slice_bytes: codec::MAX_SLICE_RESPONSE_BYTES,
            metrics,
            first_frame_clock: Arc::new(OnceLock::new()),
        }
    }

    /// Stamp each remote slice's first frame on the clock `cell` holds, read
    /// at dispatch time, so the cell may be filled after this fetcher is
    /// built. It must hold the clock the query's timings read: the
    /// coordinator engine's [`ravel_query::QueryEngine::monotonic_clock`].
    #[must_use]
    pub fn with_first_frame_clock_cell(
        mut self,
        cell: Arc<OnceLock<Arc<dyn MonotonicClock>>>,
    ) -> Self {
        self.first_frame_clock = cell;
        self
    }

    /// Lower this coordinator's per-slice frame cap. Test-only: a real process
    /// decodes under [`codec::MAX_SLICE_RESPONSE_FRAMES`], and there is no
    /// operator flag for this.
    #[cfg(test)]
    fn with_max_slice_frames(mut self, max_slice_frames: usize) -> Self {
        self.max_slice_frames = max_slice_frames;
        self
    }

    /// Lower this coordinator's per-slice byte cap. Test-only, for the same
    /// reason as [`with_max_slice_frames`](Self::with_max_slice_frames): a real
    /// process decodes under [`codec::MAX_SLICE_RESPONSE_BYTES`], and there is
    /// no operator flag for this.
    #[cfg(test)]
    fn with_max_slice_bytes(mut self, max_slice_bytes: u64) -> Self {
        self.max_slice_bytes = max_slice_bytes;
        self
    }

    /// Mint the `Pinned` fragment capability for a slice under the first
    /// (minting) fragment key (ADR-0071 amendment, decision 2). The claims come
    /// from the request the coordinator already threaded: its `tenant_hash`,
    /// `signal`, `query_id`, and absolute `deadline_unix_ns` as the expiry. A
    /// query has exactly one tenant/signal/query, so every slice of a query mints
    /// a byte-identical capability, including re-dispatches. Returns `None` when
    /// no key is configured or the wire tenant/query id is not 16 bytes; the
    /// worker then rejects the missing/short capability and the coordinator falls
    /// back to local execution, never a wrong answer.
    fn mint_capability(&self, request: &pb::FetchRequest) -> Option<Vec<u8>> {
        let key = self.fragment_keys.first()?;
        let tenant_hash: [u8; 16] = request.tenant_hash.as_slice().try_into().ok()?;
        let query_id: [u8; 16] = request.query_id.as_slice().try_into().ok()?;
        let claims = codec::FragmentClaims {
            capability_version: codec::CAPABILITY_VERSION,
            tenant_hash,
            signal: request.signal,
            query_id,
            expires_unix_ns: request.deadline_unix_ns,
        };
        Some(codec::mint_capability(key, &claims))
    }

    /// The `started_unix_ns` heartbeat stamp `endpoint` currently carries in the
    /// live view, or `None` if it is absent (aged out or never seen). Used at
    /// mark time to record the stamp a later heartbeat must strictly exceed to
    /// readmit the endpoint (ADR-0071 amendment, decision 3).
    fn live_stamp(&self, endpoint: &str) -> Option<i64> {
        let live = Arc::clone(&self.live_workers.read());
        live.iter()
            .find(|record| record.fragment_endpoint == endpoint)
            .map(|record| record.started_unix_ns)
    }

    /// Record `endpoint` into the quarantine map at its current live-view stamp
    /// (ADR-0071 amendment, decision 3, Mark). Called at the point `dispatch`
    /// classifies a remote attempt as [`Attempt::Retry`]; it invents no new
    /// failure detection, it reuses that classification. An endpoint already
    /// absent from the live view is never ranked again, so there is nothing to
    /// quarantine and the mark is skipped.
    fn mark_quarantine(&self, endpoint: &str) {
        let Some(stamp) = self.live_stamp(endpoint) else {
            return;
        };
        let mut quarantine = self.quarantine.lock();
        quarantine.insert(endpoint.to_string(), stamp);
        self.metrics.set_quarantine_current(quarantine.len() as u64);
        self.metrics.record_quarantine_mark();
    }

    /// Whether a quarantined `endpoint` at its current live-view `stamp` must be
    /// skipped by `ranked_owners` (ADR-0071 amendment, decision 3, Skip and
    /// Readmit). It is skipped while its stamp is no newer than the one recorded
    /// at mark time. A strictly newer stamp is first-hand evidence of life (only
    /// the worker writes its own record), so it clears the entry, counts a
    /// readmit, and the endpoint is ranked again. An endpoint not in the map is
    /// never skipped.
    fn quarantine_skips(&self, endpoint: &str, stamp: i64) -> bool {
        let mut quarantine = self.quarantine.lock();
        match quarantine.get(endpoint).copied() {
            Some(marked) if stamp > marked => {
                quarantine.remove(endpoint);
                self.metrics.set_quarantine_current(quarantine.len() as u64);
                self.metrics.record_quarantine_readmit();
                false
            }
            Some(_) => true,
            None => false,
        }
    }

    /// Drop quarantine entries whose endpoint is absent from `live` (ADR-0071
    /// amendment, decision 3, Prune). Such endpoints are never ranked anyway, so
    /// this only bounds the map by the historical worker-set size; it is not a
    /// readmit and is not counted as one.
    fn prune_quarantine(&self, live: &[QueryWorkerRecord]) {
        let mut quarantine = self.quarantine.lock();
        if quarantine.is_empty() {
            return;
        }
        let before = quarantine.len();
        quarantine.retain(|endpoint, _| {
            live.iter()
                .any(|record| &record.fragment_endpoint == endpoint)
        });
        if quarantine.len() != before {
            self.metrics.set_quarantine_current(quarantine.len() as u64);
        }
    }

    /// Rendezvous-rank the live worker set for a slice, top owner first.
    ///
    /// Only workers whose `protocol_version` equals the coordinator's are
    /// considered: a version-skewed worker is dropped here, at routing time, so
    /// the mismatch never costs a dispatch round trip (ADR-0071 failure
    /// semantics). The ranking is produced by
    /// repeatedly asking [`worker_set::owner`] for the top owner of the
    /// remaining candidate set, so it matches the single-owner mapping the rest
    /// of the cluster computes, extended to a deterministic failover order.
    ///
    /// An empty result (no pinned scope, an undecodable unit, or no
    /// version-matched worker) means "run local": the caller executes the slice
    /// on the coordinator with no hop.
    fn ranked_owners(&self, request: &pb::FetchRequest) -> Vec<Owner> {
        let Some((tenant_hash, signal, shard)) = rendezvous_unit(request) else {
            return Vec::new();
        };
        let live = Arc::clone(&self.live_workers.read());
        // Opportunistic prune: drop quarantine entries for endpoints no longer
        // in the live view, bounding the map by the historical worker set
        // (ADR-0071 amendment, decision 3, Prune).
        self.prune_quarantine(&live);
        // Version-matched records with a parseable process id, paired with the
        // id so ranking and endpoint lookup share one filtered view.
        let candidates: Vec<(Uuid, &QueryWorkerRecord)> = live
            .iter()
            .filter(|record| record.protocol_version == codec::PROTOCOL_VERSION)
            .filter_map(|record| {
                Uuid::parse_str(&record.process_id)
                    .ok()
                    .map(|id| (id, record))
            })
            .collect();
        let unit_key = worker_set::unit_key(&tenant_hash, signal, shard);
        let self_id = self.self_id.get().copied();
        let mut ids: Vec<Uuid> = candidates.iter().map(|(id, _)| *id).collect();
        let mut ranked = Vec::new();
        // Peel the top owner off the remaining candidate set until it empties,
        // giving every version-matched worker in descending rendezvous rank.
        while let Some(owner) = worker_set::owner(&unit_key, &ids) {
            if Some(owner) == self_id {
                ranked.push(Owner::SelfLocal);
            } else if let Some((_, record)) = candidates.iter().find(|(id, _)| *id == owner) {
                // Skip a quarantined dead endpoint whose heartbeat stamp has not
                // advanced past the one recorded at its failure, so routing falls
                // through to the next rendezvous owner or SelfLocal without
                // re-paying its connect timeout (ADR-0071 amendment, decision 3,
                // Skip). A strictly newer stamp readmits it inside
                // `quarantine_skips`.
                if !self.quarantine_skips(&record.fragment_endpoint, record.started_unix_ns) {
                    ranked.push(Owner::Remote(record.fragment_endpoint.clone()));
                }
            }
            ids.retain(|id| *id != owner);
        }
        ranked
    }

    /// Attempt one remote dispatch and classify the outcome for re-dispatch
    /// (ADR-0071 deliverable 1). Transport loss and an `Unavailable` summary are
    /// [`Attempt::Retry`] (re-dispatchable); every other outcome, success, a
    /// `TIMEOUT` summary, or a hard decode/framing error, is [`Attempt::Keep`]
    /// and terminal.
    ///
    /// Only `deadline`, the query's own deadline on this coordinator's
    /// monotonic clock, decides that the query is over (`None`: every
    /// `TIMEOUT` is taken as its end). Before it, a `TIMEOUT` summary, or an
    /// `Unauthenticated` refusal of a slice whose wall-clock deadline has
    /// passed on this coordinator's clock (an older worker's answer to an
    /// expired capability), is [`Attempt::Reroute`]: re-dispatched without
    /// quarantining a worker that is alive. After it, that refusal ends the
    /// slice as `TIMEOUT`.
    ///
    /// Retrying drops the attempt's RESULT, never its COST (issue #1723): an
    /// `Unavailable` summary carries what that worker spent before it gave up,
    /// and [`Attempt::Retry`] carries it forward so `dispatch` can fold it into
    /// whichever attempt finally answers.
    async fn try_remote(
        &self,
        endpoint: &str,
        request: &pb::FetchRequest,
        wire_bytes: &AtomicU64,
        deadline: Option<tokio::time::Instant>,
    ) -> Attempt {
        let mut salvaged = None;
        let mut unauthenticated = false;
        let query_over = || deadline.is_none_or(|d| tokio::time::Instant::now() >= d);
        match self
            .remote_fetch(
                endpoint,
                request.clone(),
                wire_bytes,
                &mut salvaged,
                &mut unauthenticated,
            )
            .await
        {
            Ok(response) if response.status == pb::status::Code::Unavailable => {
                tracing::warn!(
                    %endpoint,
                    "remote slice reported Unavailable; re-dispatching to next worker"
                );
                Attempt::Retry(Box::new(AttemptSpend {
                    accounting: response.accounting,
                    stats: response.stats,
                }))
            }
            // The worker compared the query's wall-clock deadline on its own
            // clock and stopped or refused the slice while this coordinator's
            // own deadline is still ahead: its clock runs ahead of this one.
            // The worker is alive, so it is not quarantined; the slice goes to
            // the next worker or runs here, bounded by this coordinator's own
            // deadline. What the worker spent rides forward.
            Ok(response) if response.status == pb::status::Code::Timeout && !query_over() => {
                tracing::warn!(
                    %endpoint,
                    "remote slice answered TIMEOUT before this query's deadline; \
                     its clock runs ahead of this coordinator's, re-dispatching without quarantine"
                );
                Attempt::Reroute(Box::new(AttemptSpend {
                    accounting: response.accounting,
                    stats: response.stats,
                }))
            }
            // Every other summary is terminal, `TIMEOUT` included once the
            // query's deadline has passed here: any other attempt, this
            // coordinator's own included, would run past it, so no
            // quarantine, no re-dispatch, no local read. The spend the worker
            // made before the stop rides on the response.
            Ok(response) => Attempt::Keep(Box::new(Ok(response))),
            // A worker that predates the in-band `TIMEOUT` refuses an expired
            // capability `Unauthenticated`. Once the capability's expiry has
            // passed on this coordinator's clock that refusal says nothing
            // about the worker's health, so it is not quarantined for it. A
            // refusal that arrives before then, from an older worker whose
            // clock runs ahead, cannot be told from a bad key and still takes
            // the quarantine path below (ADR-0071, mixed versions).
            Err(DistribError::Transport(message))
                if unauthenticated && self.wall_deadline_passed(request) =>
            {
                let spend = salvaged.unwrap_or_default();
                if query_over() {
                    return Attempt::Keep(Box::new(Ok(expired_capability_timeout(spend))));
                }
                tracing::warn!(
                    %endpoint,
                    error = %message,
                    "remote slice refused an expired capability before this query's deadline; \
                     re-dispatching without quarantine"
                );
                Attempt::Reroute(Box::new(spend))
            }
            Err(DistribError::Transport(message)) => {
                tracing::warn!(
                    %endpoint,
                    error = %message,
                    "remote slice fetch failed at transport; re-dispatching to next worker"
                );
                // A stream that broke after its terminal summary still told us
                // what the worker spent; one that broke before it did not, and
                // reports zero rather than a guess.
                Attempt::Retry(Box::new(salvaged.unwrap_or_default()))
            }
            // A decode, framing, or worker-reported corruption error is a real
            // defect, not a routing miss: propagate it typed rather than mask it
            // with a retry or a local fallback (ADR-0071 deliverable 3).
            //
            // Terminal does not mean free (issue #1723). This arm ends the
            // slice, so a terminal summary decoded before the fault has no
            // later attempt to ride on and must ride on the error. `salvaged`
            // is that summary's spend. It is `None` for every attempt that
            // ended before its summary was decoded, where the wrap is a no-op,
            // and that includes both decode-cap refusals: a worker streams its
            // summary last and `push` checks the caps before it stores a
            // frame, so a refusal here reports none of what it made the worker
            // pay.
            Err(other) => Attempt::Keep(Box::new(Err(match salvaged {
                Some(spend) => other.with_spend(&spend.accounting),
                None => other,
            }))),
        }
    }

    /// Get (or open and cache) a channel to a remote worker's fragment endpoint.
    ///
    /// The dial is `https://` and terminates mutual TLS against the pinned
    /// operator CA with the fixed [`FRAGMENT_TLS_SERVER_NAME`] server name
    /// (ADR-0071 amendment decision 1): the coordinator authenticates that it
    /// reached a real cluster worker before any capability crosses the wire.
    /// The TCP connect, the TLS handshake and a silent connection are each
    /// bounded ([`REMOTE_CONNECT_TIMEOUT`], [`TLS_HANDSHAKE_TIMEOUT`],
    /// [`HTTP2_KEEPALIVE_INTERVAL`] plus [`HTTP2_KEEPALIVE_TIMEOUT`]), and each
    /// fails as a [`DistribError::Transport`].
    async fn channel(&self, endpoint: &str) -> Result<Channel, DistribError> {
        if let Some(channel) = self.channels.lock().get(endpoint).cloned() {
            return Ok(channel);
        }
        let endpoint_config = Channel::from_shared(format!("https://{endpoint}"))
            .map_err(|e| {
                DistribError::Transport(format!("invalid worker endpoint {endpoint}: {e}"))
            })?
            .connect_timeout(REMOTE_CONNECT_TIMEOUT);
        let channel = with_http2_keepalive(endpoint_config)
            .tls_config(self.client_tls.clone())
            .map_err(|e| {
                DistribError::Transport(format!(
                    "failed to configure fragment TLS for {endpoint}: {e}"
                ))
            })?
            .connect()
            .await
            .map_err(|e| DistribError::Transport(format!("connect to {endpoint} failed: {e}")))?;
        self.channels
            .lock()
            .insert(endpoint.to_string(), channel.clone());
        Ok(channel)
    }

    /// Dispatch one slice to a remote worker over an authed channel and decode
    /// its frames as they arrive.
    ///
    /// The decode is incremental and bounded (issue #1687 part B): each frame is
    /// counted and measured before it is decoded, and the first breach of either
    /// the frame cap or the fixed per-slice wire-byte ceiling returns without
    /// pulling another message. Dropping the stream at that point cancels the
    /// RPC, so the remote stops producing too.
    ///
    /// `wire_bytes` accumulates the frame bytes this attempt accepted, including
    /// the frame that tripped a cap, so a refused slice still reports what it
    /// made the coordinator hold.
    ///
    /// `salvaged` receives the spend of a terminal summary that arrived before
    /// the attempt failed, and is left `None` otherwise (issue #1723). It is an
    /// out-parameter because it is meaningful only on the `Err` return, where
    /// there is no `SliceResponse` to put it on.
    ///
    /// `unauthenticated` is set when the worker refused the request with gRPC
    /// `Unauthenticated` before streaming anything.
    async fn remote_fetch(
        &self,
        endpoint: &str,
        mut request: pb::FetchRequest,
        wire_bytes: &AtomicU64,
        salvaged: &mut Option<AttemptSpend>,
        unauthenticated: &mut bool,
    ) -> Result<SliceResponse, DistribError> {
        let channel = self.channel(endpoint).await?;
        // Mint and attach the per-query capability (ADR-0071 amendment, decision
        // 2): it travels in the request body, not in gRPC metadata. Every slice
        // of a query, including this re-dispatch, mints a byte-identical
        // capability under the first fragment key.
        if let Some(capability) = self.mint_capability(&request) {
            request.fragment_capability = capability;
        }
        let tonic_request = tonic::Request::new(request);
        let mut client = SeriesFetchClient::new(channel)
            .max_decoding_message_size(MAX_FRAGMENT_DECODING_MESSAGE_BYTES);
        let response = client.fetch(tonic_request).await.map_err(|s| {
            *unauthenticated = s.code() == tonic::Code::Unauthenticated;
            DistribError::Transport(s.to_string())
        })?;
        let mut decoder = SliceStreamDecoder::new(&self.local.engine)
            .with_max_frames(self.max_slice_frames)
            .with_max_bytes(self.max_slice_bytes);
        if let Some(clock) = self.first_frame_clock.get() {
            decoder = decoder.with_first_frame_clock(Arc::clone(clock));
        }
        let mut stream = response.into_inner();
        let outcome = loop {
            let next = stream
                .message()
                .await
                .map_err(|s| DistribError::Transport(s.to_string()));
            match next {
                Ok(Some(frame)) => {
                    if let Err(err) = decoder.push(frame) {
                        break Err(err);
                    }
                }
                Ok(None) => break Ok(()),
                Err(err) => break Err(err),
            }
        };
        wire_bytes.fetch_add(decoder.bytes_consumed(), Ordering::Relaxed);
        match outcome {
            // A stream can close cleanly and still fail to finish: a summary
            // carrying no status, or a status code only a newer worker emits.
            // That summary already said what the attempt spent and this arm
            // ends the slice, so its spend is salvaged here too (issue #1723).
            // Reading it before `finish` consumes the decoder costs one
            // snapshot decode on the success path.
            Ok(()) => {
                let reported = decoder.summary_spend();
                decoder.finish().inspect_err(|_| {
                    *salvaged =
                        reported.map(|(accounting, stats)| AttemptSpend { accounting, stats });
                })
            }
            Err(err) => {
                *salvaged = decoder
                    .summary_spend()
                    .map(|(accounting, stats)| AttemptSpend { accounting, stats });
                if matches!(
                    err,
                    DistribError::Codec(codec::CodecError::SliceFrameCapExceeded { .. })
                        | DistribError::Codec(codec::CodecError::SliceByteCapExceeded { .. })
                ) {
                    tracing::warn!(
                        %endpoint,
                        frames = decoder.frames_consumed(),
                        wire_bytes = decoder.bytes_consumed(),
                        error = %err,
                        "refused a slice that exceeded a coordinator decode cap",
                    );
                }
                Err(err)
            }
        }
    }
}

#[async_trait]
impl SliceFetcher for RoutingSliceFetcher {
    async fn fetch(&self, request: pb::FetchRequest) -> Result<SliceResponse, DistribError> {
        self.fetch_routed(request, None).await
    }

    async fn fetch_within(
        &self,
        request: pb::FetchRequest,
        deadline: tokio::time::Instant,
    ) -> Result<SliceResponse, DistribError> {
        self.fetch_routed(request, Some(deadline)).await
    }
}

impl RoutingSliceFetcher {
    async fn fetch_routed(
        &self,
        request: pb::FetchRequest,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<SliceResponse, DistribError> {
        let start = Instant::now();
        let segment_count = pinned_segment_count(&request);
        let ranked = self.ranked_owners(&request);
        // Wire frame bytes this slice made the coordinator hold, summed over
        // every remote attempt it made (issue #1687 part B). A refused attempt
        // contributes what it accepted before the cap tripped, so the accounting
        // does not read as zero for the case the caps exist for.
        let wire_bytes = AtomicU64::new(0);
        let (result, worker_endpoint, fell_back) =
            self.dispatch(ranked, request, &wire_bytes, deadline).await;
        self.metrics.observe_slice_fetch(start.elapsed());
        record_fragment_stat(
            &result,
            worker_endpoint,
            segment_count,
            fell_back,
            wire_bytes.load(Ordering::Relaxed),
        );
        result
    }

    /// Whether the slice's wall-clock deadline, its capability's expiry, has
    /// passed on this coordinator's clock.
    fn wall_deadline_passed(&self, request: &pb::FetchRequest) -> bool {
        request.deadline_unix_ns > 0 && request.deadline_unix_ns <= self.local.inner.clock.now_ns()
    }

    /// Execute one slice against its rendezvous-ranked owners, applying the
    /// ADR-0071 failure sequence exactly (deliverable 1):
    ///
    /// * The top owner is this coordinator (or the unit is unroutable / has no
    ///   version-matched worker): run local, no hop, no fallback needed.
    /// * The top owner is remote: dispatch to it. On a terminal outcome
    ///   (success, a hard decode/corruption error, or a `TIMEOUT` summary once
    ///   `deadline` has passed) return it. On transport loss, an `Unavailable`
    ///   summary, or a refusal for the query's deadline that arrived before
    ///   `deadline` ([`Attempt::Reroute`], which quarantines no worker),
    ///   re-dispatch EXACTLY once to the next
    ///   rendezvous worker (skipping the failed one). If that next worker is
    ///   this coordinator, or is absent, or also fails re-dispatchably, execute
    ///   the slice coordinator-local. A typed failure surfaces only if local
    ///   execution fails too.
    ///
    /// Slice atomicity holds by construction: each attempt is decoded whole
    /// before it is returned, so partial frames from a failed attempt are
    /// discarded and never merged. A failed attempt's DATA is discarded; its
    /// COST is not (issue #1723). Each abandoned attempt's spend accumulates in
    /// `carried` and is folded into whichever attempt answers, so the one
    /// `SliceResponse` the coordinator folds carries the sum of what the store
    /// actually served for this slice, not the survivor's share of it. Without
    /// that, a store answering 503 lets one slice be fetched three times and be
    /// charged once, and the byte budget is enforced against the third of it
    /// that got reported.
    ///
    /// Returns the slice result, the endpoint label for its `fragments[]` stats
    /// entry, and whether it fell back to local after a failed remote attempt.
    /// An `Ok` result names in `timing.worker` who answered it: the remote
    /// endpoint whose attempt was kept, or `local` when this coordinator ran
    /// the slice, the fallback included, whose `fragments[]` label still names
    /// the primary.
    async fn dispatch(
        &self,
        ranked: Vec<Owner>,
        request: pb::FetchRequest,
        wire_bytes: &AtomicU64,
        deadline: Option<tokio::time::Instant>,
    ) -> (Result<SliceResponse, DistribError>, String, bool) {
        let primary = match ranked.first() {
            // Self-mapped or unroutable: local, the normal no-hop path.
            None | Some(Owner::SelfLocal) => {
                self.metrics.record_slice_local();
                return (
                    answered_by(self.local.run_local(request).await, LOCAL_WORKER),
                    LOCAL_WORKER.to_string(),
                    false,
                );
            }
            Some(Owner::Remote(endpoint)) => endpoint.clone(),
        };

        // What the attempts that were abandoned already spent (issue #1723),
        // folded into the attempt that answers.
        let mut carried = AttemptSpend::default();

        // First remote attempt against the top owner.
        match self
            .try_remote(&primary, &request, wire_bytes, deadline)
            .await
        {
            Attempt::Keep(result) => {
                self.metrics.record_slice_remote();
                return (answered_by(*result, &primary), primary, false);
            }
            // The primary failed re-dispatchably: quarantine it at its current
            // live-view stamp so later queries route past it without re-paying
            // the connect timeout (ADR-0071 amendment, decision 3, Mark). This
            // reuses the existing classification, adding no new failure signal.
            Attempt::Retry(spend) => {
                carried.merge(&spend);
                self.mark_quarantine(&primary);
            }
            Attempt::Reroute(spend) => carried.merge(&spend),
        }

        // The primary was lost or Unavailable. Re-dispatch EXACTLY once to the
        // next rendezvous worker, skipping the failed primary. If the next
        // owner is this coordinator (ranked second), fall straight to local:
        // that is the coordinator-local step, not an extra remote hop.
        // The counter increments only when a second remote dispatch is
        // actually sent, so a 2-node cluster whose failover is the coordinator
        // itself records a fallback, not a phantom re-dispatch.
        if let Some(Owner::Remote(next)) = ranked.get(1)
            && *next != primary
        {
            self.metrics.record_slice_redispatched();
            match self.try_remote(next, &request, wire_bytes, deadline).await {
                Attempt::Keep(result) => {
                    self.metrics.record_slice_remote();
                    return (
                        answered_by(carried.fold_into(*result), next),
                        next.clone(),
                        false,
                    );
                }
                // The re-dispatch target also failed re-dispatchably: quarantine
                // it too, so a subsequent query skips both corpses.
                Attempt::Retry(spend) => {
                    carried.merge(&spend);
                    self.mark_quarantine(next);
                }
                Attempt::Reroute(spend) => carried.merge(&spend),
            }
        }

        // Primary and its one re-dispatch both failed (or there was no next
        // remote worker): the coordinator reads the slice itself. Its store
        // access is the same, so a successful local read is byte-identical to
        // the remote result; only if local also fails does the slice fail typed.
        self.metrics.record_slice_fallback();
        (
            answered_by(
                carried.fold_into(self.local.run_local(request).await),
                LOCAL_WORKER,
            ),
            primary,
            true,
        )
    }
}

/// The worker name of a slice this coordinator ran itself, in both its
/// `fragments[]` label and its `timing.worker`.
const LOCAL_WORKER: &str = "local";

/// `result` with `worker` named as the slice's answering worker when it is
/// `Ok`. An `Err` carries no response to name it on.
fn answered_by(
    result: Result<SliceResponse, DistribError>,
    worker: &str,
) -> Result<SliceResponse, DistribError> {
    result.map(|mut response| {
        response.timing.worker = Some(worker.to_string());
        response
    })
}

/// The rendezvous unit `(tenant_hash, signal, shard)` for a slice: the tenant
/// and signal from the request, and the minimum shard across the slice's pinned
/// segments (deterministic when a slice spans several shards). `None` when the
/// request carries no pinned scope or an undecodable tenant/signal, in which
/// case the caller routes local.
fn rendezvous_unit(request: &pb::FetchRequest) -> Option<(TenantHash, Signal, u32)> {
    let tenant_hash = decode_tenant_hash(&request.tenant_hash)?;
    let signal = codec::signal_from_u32(request.signal).ok()?;
    let segments = match &request.scope {
        Some(pb::fetch_request::Scope::Pinned(pinned)) => &pinned.segments,
        _ => return None,
    };
    let shard = segments.iter().map(|s| s.shard).min()?;
    Some((tenant_hash, signal, shard))
}

/// Decode a 16-byte tenant hash, or `None` if the wire bytes are the wrong
/// length.
fn decode_tenant_hash(bytes: &[u8]) -> Option<TenantHash> {
    let arr: [u8; 16] = bytes.try_into().ok()?;
    Some(TenantHash(arr))
}

/// Spawn the query-worker heartbeat loop (ADR-0071 deliverable 3). Writes this
/// process's `sys/query/workers/<uuid>` record immediately and then every
/// interval, and refreshes `live_workers` from the store on the same cadence so
/// the [`RoutingSliceFetcher`] always reads a recent membership view. Each read,
/// or its error, is also published on `registry` for the cluster status route
/// (ADR-5647). The first write/read happens before the first sleep, so
/// membership converges promptly after startup.
///
/// The loop stops when `shutdown` fires (graceful shutdown holds the sender on
/// `Running`). On stop it overwrites its own `sys/query/workers/<uuid>` record
/// with a drained stamp ([`QueryWorkers::mark_drained`]) before returning, so a
/// draining process drops out of every sibling coordinator's live set on that
/// sibling's next read rather than lingering until its stamp ages past the
/// `3 * H` staleness window.
///
/// The loop deletes nothing: the query role holds no delete grant (ADR-0055
/// section 1). Dead records, drained or left behind by a panic, a kill or a
/// node loss, are reaped by the maintain role.
///
/// An iteration whose write or read returned an error adds one to the matching
/// failure counter on `metrics`. A failed drain write is logged and not counted.
///
/// A zero `workers.heartbeat_interval()` is refused with
/// [`HeartbeatSpawnError::ZeroHeartbeatInterval`] and nothing is spawned.
pub fn spawn_heartbeat(
    workers: Arc<QueryWorkers>,
    store: Arc<dyn ObjectStoreBackend>,
    clock: Arc<dyn Clock>,
    live_workers: Arc<RwLock<Arc<Vec<QueryWorkerRecord>>>>,
    registry: tokio::sync::watch::Sender<LastRead<QueryRegistryRead>>,
    metrics: Arc<FragmentMetrics>,
    mut shutdown: tokio::sync::oneshot::Receiver<()>,
) -> Result<tokio::task::JoinHandle<()>, HeartbeatSpawnError> {
    let interval = workers.heartbeat_interval();
    if interval.is_zero() {
        return Err(HeartbeatSpawnError::ZeroHeartbeatInterval);
    }
    Ok(tokio::spawn(async move {
        loop {
            let now_ns = clock.now_ns();
            if let Err(err) = workers.write_heartbeat(store.as_ref(), now_ns).await {
                metrics.record_query_worker_heartbeat_write_failure();
                tracing::warn!(error = %err, "query worker heartbeat write failed");
            }
            match workers.registry_read(store.as_ref(), now_ns).await {
                Ok(read) => {
                    let live = read.live.iter().map(|entry| entry.record.clone()).collect();
                    *live_workers.write() = Arc::new(live);
                    registry.send_modify(|last| last.succeeded(now_ns, read));
                }
                Err(err) => {
                    metrics.record_query_worker_registry_read_failure();
                    tracing::warn!(error = %err, "query worker live_set read failed; keeping prior membership");
                    registry.send_modify(|last| last.failed(Reason::StoreError, err.to_string()));
                }
            }
            tokio::select! {
                _ = tokio::time::sleep(interval) => {}
                _ = &mut shutdown => {
                    // Draining: stamp our own record drained so coordinators
                    // stop dialing us. A failed write self-corrects as the
                    // last stamp ages out, so it is a warning, not fatal.
                    if let Err(err) = workers.mark_drained(store.as_ref()).await {
                        tracing::warn!(error = %err, "query worker drain write on shutdown failed");
                    }
                    return;
                }
            }
        }
    }))
}

/// Why [`spawn_heartbeat`] refused to start the query-worker heartbeat loop.
/// Nothing is spawned: the refusal is a startup error, never a loop that
/// writes heartbeats back to back.
#[derive(Debug, thiserror::Error)]
pub enum HeartbeatSpawnError {
    /// A zero period on the worker set. The loop sleeps that period between
    /// writes, so zero would write and list `sys/query/workers/` without pause.
    #[error("query-worker heartbeat_interval must be non-zero")]
    ZeroHeartbeatInterval,
}

/// A [`SliceFetcher`] over one remote cluster's fragment `SeriesFetch` surface
/// (ADR-0071 cross-cluster federation).
///
/// Unlike [`RoutingSliceFetcher`], which rendezvous-maps intra-cluster slices
/// across the local worker set, this always dials one fixed remote endpoint and
/// presents the OPERATOR credential configured for that remote. The calling
/// client's credential is never forwarded: it never crosses a cluster boundary,
/// so the remote only ever authenticates the operator principal. The remote
/// resolves its own snapshot over the request's window, and enforces its own
/// admission, limits, and erasure through its ordinary tenant-auth path; this
/// coordinator only decodes and folds the frames it returns, counting them
/// against its own budgets. The request carries a resolve scope (the coordinator
/// never pins another cluster's segments), which the remote rewrites to a pinned
/// fetch over its own snapshot (see [`FragmentService::resolve_scope`]).
pub struct FederationSliceFetcher {
    /// The remote's stable name, for error and warning context.
    cluster: String,
    /// A lazily-connecting channel to the remote's fragment endpoint. Lazy so a
    /// remote that is down at startup does not fail process start; it surfaces
    /// as an unavailable remote at query time (handled per its skip_unavailable).
    channel: Channel,
    /// The operator bearer token presented to the remote. This is the only
    /// principal the remote sees for a federated fetch.
    credential: String,
    /// This coordinator's own query limits, the config its slice decoder is
    /// built from. The decoder's caps are fixed constants and do not vary with
    /// it (issue #1687 part B); the process still wires its resolved config in
    /// through [`with_engine_config`](FederationSliceFetcher::with_engine_config)
    /// so a federated slice decodes under the same configuration object an
    /// intra-cluster one does.
    engine: ravel_query::EngineConfig,
    /// The per-slice response byte cap this coordinator decodes a federated
    /// slice under. Always [`codec::MAX_SLICE_RESPONSE_BYTES`] in a real
    /// process; only the tests lower it, so a test can drive a real stream
    /// across the cap without moving hundreds of megabytes over the wire.
    max_slice_bytes: u64,
}

impl FederationSliceFetcher {
    /// Build a federation client for one resolved `--remote-cluster`. The
    /// channel connects lazily (see [`FederationSliceFetcher::channel`]).
    pub fn connect(config: &crate::config::RemoteClusterConfig) -> anyhow::Result<Self> {
        let scheme = if config.tls { "https" } else { "http" };
        let uri = format!("{scheme}://{}", config.endpoint);
        let mut endpoint = Channel::from_shared(uri)
            .map_err(|e| {
                anyhow::anyhow!(
                    "invalid --remote-cluster {} endpoint {}: {e}",
                    config.name,
                    config.endpoint
                )
            })?
            .connect_timeout(REMOTE_CONNECT_TIMEOUT);
        endpoint = with_http2_keepalive(endpoint);
        if config.tls {
            let mut tls = tonic::transport::ClientTlsConfig::new()
                .with_native_roots()
                .timeout(TLS_HANDSHAKE_TIMEOUT);
            if let Some(ca_file) = &config.tls_ca_file {
                let pem = std::fs::read(ca_file).map_err(|e| {
                    anyhow::anyhow!(
                        "failed to read --remote-cluster {} tls-ca-file {}: {e}",
                        config.name,
                        ca_file.display()
                    )
                })?;
                tls = tls.ca_certificate(tonic::transport::Certificate::from_pem(pem));
            }
            endpoint = endpoint.tls_config(tls).map_err(|e| {
                anyhow::anyhow!(
                    "failed to configure TLS for --remote-cluster {}: {e}",
                    config.name
                )
            })?;
        }
        Ok(FederationSliceFetcher {
            cluster: config.name.clone(),
            channel: endpoint.connect_lazy(),
            credential: config.credential.clone(),
            engine: ravel_query::EngineConfig::default(),
            max_slice_bytes: codec::MAX_SLICE_RESPONSE_BYTES,
        })
    }

    /// Wire this process's resolved query limits into the fetcher, so a
    /// federated slice decodes under the same configuration an intra-cluster
    /// slice does. A post-construction builder, so an existing call site that
    /// does not set one keeps the `EngineConfig::default` it had. Both decode
    /// caps are fixed constants (issue #1687 part B) and apply either way.
    pub fn with_engine_config(mut self, engine: ravel_query::EngineConfig) -> Self {
        self.engine = engine;
        self
    }

    /// Lower the per-slice byte cap for a federated slice. Test-only: a real
    /// process decodes under [`codec::MAX_SLICE_RESPONSE_BYTES`], and there is
    /// no operator flag for this.
    #[cfg(test)]
    fn with_max_slice_bytes(mut self, max_slice_bytes: u64) -> Self {
        self.max_slice_bytes = max_slice_bytes;
        self
    }
}

#[async_trait]
impl SliceFetcher for FederationSliceFetcher {
    async fn fetch(&self, request: pb::FetchRequest) -> Result<SliceResponse, DistribError> {
        let mut tonic_request = tonic::Request::new(request);
        // Present the operator credential, never the calling client's: the
        // client credential never crosses a cluster boundary (ADR-0071 trust
        // boundary).
        let value = format!("Bearer {}", self.credential).parse().map_err(|_| {
            DistribError::Transport("invalid federation bearer token metadata".to_string())
        })?;
        tonic_request.metadata_mut().insert("authorization", value);
        let mut client = SeriesFetchClient::new(self.channel.clone())
            .max_decoding_message_size(MAX_FRAGMENT_DECODING_MESSAGE_BYTES);
        let response = client.fetch(tonic_request).await.map_err(|s| {
            DistribError::Transport(format!("federated fetch to cluster {}: {s}", self.cluster))
        })?;
        // A remote's frames get the same decode validation as an intra-cluster
        // slice's (ADR-0071 trust boundary): a malformed frame is a typed
        // DistribError, never a panic and never silently dropped data. They get
        // the same two decode caps too (issue #1687 part B), checked before each
        // frame is decoded, and the first breach returns without pulling
        // another message.
        let mut decoder =
            SliceStreamDecoder::new(&self.engine).with_max_bytes(self.max_slice_bytes);
        let mut stream = response.into_inner();
        let outcome = loop {
            let next = stream.message().await.map_err(|s| {
                DistribError::Transport(format!("federated fetch to cluster {}: {s}", self.cluster))
            });
            match next {
                Ok(Some(frame)) => {
                    if let Err(err) = decoder.push(frame) {
                        break Err(err);
                    }
                }
                Ok(None) => break Ok(()),
                Err(err) => break Err(err),
            }
        };
        match outcome {
            Ok(()) => decoder.finish(),
            Err(err) => {
                // A federated slice has no `fragments[]` entry to record into
                // (that array is the intra-cluster fan-out's), so the bytes this
                // coordinator was made to hold are reported here and in the
                // typed error's own counts.
                if matches!(
                    err,
                    DistribError::Codec(codec::CodecError::SliceFrameCapExceeded { .. })
                        | DistribError::Codec(codec::CodecError::SliceByteCapExceeded { .. })
                ) {
                    tracing::warn!(
                        cluster = %self.cluster,
                        frames = decoder.frames_consumed(),
                        wire_bytes = decoder.bytes_consumed(),
                        error = %err,
                        "refused a federated slice that exceeded a coordinator decode cap",
                    );
                }
                Err(err)
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use super::*;
    use ravel_catalog::CatalogConfig;
    use ravel_ingest::SystemClock;
    use ravel_object_store::memory::MemoryStore;

    fn metrics_signal() -> u32 {
        codec::signal_to_u32(Signal::Metrics)
    }

    /// The minting/verify key every test that does not exercise rotation uses.
    const TEST_KEY: [u8; 32] = [0x11; 32];

    /// The single-key configuration for a test service or coordinator.
    fn test_keys() -> Arc<Vec<[u8; 32]>> {
        Arc::new(vec![TEST_KEY])
    }

    /// The query-worker record keys derived from [`TEST_KEY`].
    fn test_record_keys() -> ravel_fleet::query_workers::RecordKeys {
        ravel_fleet::query_workers::RecordKeys::from_file_keys(&[TEST_KEY]).expect("one key")
    }

    /// Mint a capability for the request's own `(tenant, signal, query_id)` with
    /// `expires` under `key`, exactly as a coordinator does. Used to hand a
    /// worker-side `fetch` a valid or a deliberately-mismatched capability.
    fn mint(
        key: &[u8; 32],
        tenant_hash: [u8; 16],
        signal: u32,
        query_id: [u8; 16],
        expires_unix_ns: i64,
    ) -> Vec<u8> {
        codec::mint_capability(
            key,
            &codec::FragmentClaims {
                capability_version: codec::CAPABILITY_VERSION,
                tenant_hash,
                signal,
                query_id,
                expires_unix_ns,
            },
        )
    }

    /// A minimal pinned `FetchRequest` for `tenant_hash`, with one segment per
    /// shard in `shards` (each with a distinct content hash), enough to drive
    /// routing and the local no-hop fetch.
    fn pinned_request(tenant_hash: [u8; 16], shards: &[u32]) -> pb::FetchRequest {
        let segments = shards
            .iter()
            .enumerate()
            .map(|(i, &shard)| pb::SegmentIdentity {
                shard,
                content_hash: vec![i as u8; 32],
                ..Default::default()
            })
            .collect();
        pb::FetchRequest {
            protocol_version: codec::PROTOCOL_VERSION,
            tenant_hash: tenant_hash.to_vec(),
            signal: metrics_signal(),
            scope: Some(pb::fetch_request::Scope::Pinned(pb::PinnedScope {
                segments,
            })),
            ..Default::default()
        }
    }

    /// A resolver that never authenticates any credential: the intra-cluster
    /// pinned-scope tests only exercise capability verification, never the
    /// tenant resolver, so an empty one keeps them focused.
    fn empty_resolver() -> Arc<dyn TenantResolver> {
        Arc::new(ravel_query::http::StaticBearerTokenResolver::new(
            std::collections::HashMap::new(),
        ))
    }

    fn test_service(metrics: Arc<FragmentMetrics>) -> FragmentService {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let catalog =
            Arc::new(Catalog::new(store.clone(), CatalogConfig::default()).expect("catalog"));
        let admission = AdmissionClasses::new(8, 8, metrics.clone());
        let clock: Arc<dyn Clock> = Arc::new(SystemClock);
        FragmentService::new(
            test_keys(),
            empty_resolver(),
            admission,
            catalog,
            store,
            None,
            clock,
            metrics,
            Arc::new(ravel_query::GetLimiter::new(8).expect("nonzero permits")),
        )
    }

    #[test]
    fn constant_time_eq_matches_only_equal_slices() {
        assert!(constant_time_eq(b"abc123", b"abc123"));
        assert!(!constant_time_eq(b"abc123", b"abc124"));
        assert!(!constant_time_eq(b"abc123", b"abc12"));
        assert!(!constant_time_eq(b"", b"x"));
        assert!(constant_time_eq(b"", b""));
    }

    #[test]
    fn rendezvous_unit_uses_min_shard() {
        let tenant = [7u8; 16];
        let request = pinned_request(tenant, &[3, 1, 2]);
        let (got_tenant, signal, shard) =
            rendezvous_unit(&request).expect("pinned request yields a unit");
        assert_eq!(got_tenant, TenantHash(tenant));
        assert_eq!(signal, Signal::Metrics);
        assert_eq!(shard, 1, "the minimum shard across the slice's segments");
    }

    #[test]
    fn rendezvous_unit_none_without_pinned_scope() {
        let request = pb::FetchRequest {
            tenant_hash: [1u8; 16].to_vec(),
            signal: metrics_signal(),
            scope: None,
            ..Default::default()
        };
        assert!(rendezvous_unit(&request).is_none());
    }

    #[test]
    fn rendezvous_unit_none_on_bad_tenant_hash() {
        let request = pinned_request([0u8; 16], &[0]);
        let bad = pb::FetchRequest {
            tenant_hash: vec![1, 2, 3],
            ..request
        };
        assert!(rendezvous_unit(&bad).is_none());
    }

    /// The fragment admission class bounds concurrency and, crucially, keeps
    /// making progress: a queued acquire completes as soon as an outstanding
    /// permit drops. This is the no-deadlock property (ADR-0071 deliverable 2)
    /// at the class level; the client-query admission cap is a separate
    /// semaphore, so a saturated client cap can never starve fragment fetches.
    #[tokio::test]
    async fn fragment_admission_bounds_and_releases() {
        let metrics = Arc::new(FragmentMetrics::new());
        let classes = AdmissionClasses::new(1, 8, metrics.clone());
        let admission = classes.for_class(AdmissionClass::Pinned).clone();

        let first = admission.acquire().await.expect("first permit");
        assert_eq!(metrics.fragment_inflight(AdmissionClass::Pinned), 1);

        let waiter = {
            let admission = admission.clone();
            tokio::spawn(async move { admission.acquire().await.map(|_permit| ()) })
        };
        // The class is full, so the waiter cannot have acquired yet.
        tokio::task::yield_now().await;
        assert!(
            !waiter.is_finished(),
            "second acquire must queue while full"
        );

        // Releasing the outstanding permit lets the waiter through: progress,
        // no deadlock.
        drop(first);
        waiter
            .await
            .expect("waiter task joins")
            .expect("second permit granted after release");
        assert_eq!(metrics.fragment_inflight(AdmissionClass::Pinned), 0);
        assert_eq!(
            metrics.fragment_admission_waits_total(AdmissionClass::Pinned),
            1,
            "the queued waiter recorded exactly one admission wait"
        );
    }

    /// A worker-side `FragmentService` with a fixed clock and the given keys, for
    /// deterministic capability-verification tests (ADR-0071 amendment,
    /// decision 2).
    fn capability_service(
        now_ns: i64,
        keys: Arc<Vec<[u8; 32]>>,
        metrics: Arc<FragmentMetrics>,
    ) -> FragmentService {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let catalog =
            Arc::new(Catalog::new(store.clone(), CatalogConfig::default()).expect("catalog"));
        FragmentService::new(
            keys,
            empty_resolver(),
            AdmissionClasses::new(8, 8, metrics.clone()),
            catalog,
            store,
            None,
            Arc::new(FixedClock(now_ns)),
            metrics,
            Arc::new(ravel_query::GetLimiter::new(8).expect("nonzero permits")),
        )
    }

    /// A pinned single-shard request carrying `query_id` and `capability`.
    fn pinned_with_cap(
        tenant_hash: [u8; 16],
        query_id: [u8; 16],
        capability: Vec<u8>,
    ) -> pb::FetchRequest {
        let mut req = pinned_request(tenant_hash, &[0]);
        req.query_id = query_id.to_vec();
        req.fragment_capability = capability;
        req
    }

    /// Drive the worker's `fetch` on a `Pinned` request and decode its frames.
    /// Returns the transport-level `Status` on a rejected capability.
    async fn pinned_fetch(
        service: &FragmentService,
        request: pb::FetchRequest,
    ) -> Result<SliceResponse, tonic::Status> {
        let response = service.fetch(tonic::Request::new(request)).await?;
        let mut frames = Vec::new();
        let mut stream = response.into_inner();
        while let Some(frame) = stream.next().await {
            frames.push(frame.expect("in-crate stream never errors"));
        }
        Ok(decode_slice_frames(frames).expect("frames decode"))
    }

    /// A worker-side `FragmentService` sharing the caller's `metrics` and
    /// `admission` classes, so a test can hold a permit on one class directly
    /// while driving `fetch` through the service.
    fn service_with_admission(
        metrics: Arc<FragmentMetrics>,
        admission: AdmissionClasses,
        resolver: Arc<dyn TenantResolver>,
        now_ns: i64,
    ) -> FragmentService {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let catalog =
            Arc::new(Catalog::new(store.clone(), CatalogConfig::default()).expect("catalog"));
        FragmentService::new(
            test_keys(),
            resolver,
            admission,
            catalog,
            store,
            None,
            Arc::new(FixedClock(now_ns)),
            metrics,
            Arc::new(ravel_query::GetLimiter::new(8).expect("nonzero permits")),
        )
    }

    /// issue #1722. A cross-cluster
    /// federation coordinator saturating the `Resolve` class (here bounded to
    /// 1) must never delay this cluster's own `Pinned` fetches: the two
    /// classes are independent semaphores, so a `Pinned` fetch is admitted
    /// and completes well inside the bounded timeout even while a `Resolve`
    /// permit is held forever.
    #[tokio::test]
    async fn pinned_fetch_admitted_while_resolve_class_is_saturated() {
        let now = 1_000;
        let metrics = Arc::new(FragmentMetrics::new());
        let admission = AdmissionClasses::new(8, 1, metrics.clone());
        let service =
            service_with_admission(metrics.clone(), admission.clone(), empty_resolver(), now);

        // Saturate and permanently hold the Resolve class: a peer cluster
        // driving federation reads at the cap, forever.
        let _resolve_permit = admission
            .for_class(AdmissionClass::Resolve)
            .acquire()
            .await
            .expect("resolve permit acquired");

        let tenant = [3u8; 16];
        let query = [4u8; 16];
        let cap = mint(&TEST_KEY, tenant, metrics_signal(), query, now + HOUR_NS);

        let outcome = tokio::time::timeout(
            Duration::from_secs(5),
            pinned_fetch(&service, pinned_with_cap(tenant, query, cap)),
        )
        .await
        .expect("a saturated Resolve class must not starve a Pinned fetch");
        outcome.expect("the Pinned fetch is admitted and served");
    }

    /// The inverse of the disjointness property above: a `Pinned` backlog
    /// saturating its own class must never delay a `Resolve` (federation)
    /// fetch.
    #[tokio::test]
    async fn resolve_fetch_admitted_while_pinned_class_is_saturated() {
        let now = 1_000;
        let metrics = Arc::new(FragmentMetrics::new());
        let admission = AdmissionClasses::new(1, 8, metrics.clone());
        let tokens: std::collections::HashMap<String, ravel_types::TenantId> =
            std::collections::HashMap::from([(
                "federation-token".to_string(),
                ravel_types::TenantId::new("tenant-a".to_string()),
            )]);
        let resolver: Arc<dyn TenantResolver> =
            Arc::new(ravel_query::http::StaticBearerTokenResolver::new(tokens));
        let service = service_with_admission(metrics.clone(), admission.clone(), resolver, now)
            .with_role(FragmentListenerRole::PublicFederation);

        // Saturate and permanently hold the Pinned class: an intra-cluster
        // fan-out backlog at the cap, forever.
        let _pinned_permit = admission
            .for_class(AdmissionClass::Pinned)
            .acquire()
            .await
            .expect("pinned permit acquired");

        let request = resolve_request(TenantHash([9u8; 16]), now);
        let outcome = tokio::time::timeout(
            Duration::from_secs(5),
            fetch_decoded(&service, request, "federation-token"),
        )
        .await
        .expect("a saturated Pinned class must not starve a Resolve fetch");
        outcome.expect("the Resolve fetch is admitted and served");
    }

    /// A valid capability naming the request's own tenant, signal, and query is
    /// accepted: the fetch is admitted (no `Unauthenticated`), the request is
    /// counted, and no reject counter fires. (An empty store yields a non-Ok
    /// slice status, which is orthogonal to authorization.)
    #[tokio::test]
    async fn valid_capability_is_accepted() {
        let now = 1_000;
        let metrics = Arc::new(FragmentMetrics::new());
        let service = capability_service(now, test_keys(), metrics.clone());
        let tenant = [1u8; 16];
        let query = [2u8; 16];
        let cap = mint(&TEST_KEY, tenant, metrics_signal(), query, now + HOUR_NS);

        pinned_fetch(&service, pinned_with_cap(tenant, query, cap))
            .await
            .expect("valid capability is accepted, not an Unauthenticated status");
        assert_eq!(
            metrics.fragment_requests_total(),
            1,
            "the request was served"
        );
        for reason in CapabilityReject::ALL {
            assert_eq!(
                metrics.capability_rejects(reason),
                0,
                "no reject fires on a valid capability"
            );
        }
    }

    /// Each reject reason fires independently, increments only its own labeled
    /// counter, refuses the request, and short-circuits before the request is
    /// served (so `fragment_requests_total` stays 0). Every reason but `Expired`
    /// refuses with `Unauthenticated`; `Expired` refuses in-band with a
    /// zero-spend `TIMEOUT` summary.
    #[tokio::test]
    async fn each_capability_reject_reason_is_labeled_and_counted() {
        let now = 1_000;
        let tenant = [1u8; 16];
        let query = [2u8; 16];
        let signal = metrics_signal();

        // A distinct (service, request) per reason so counters do not interleave.
        struct Case {
            reason: CapabilityReject,
            request: pb::FetchRequest,
        }
        // missing: no capability at all.
        let missing = pinned_with_cap(tenant, query, Vec::new());
        // bad MAC: a valid capability with one flipped byte.
        let mut tampered = mint(&TEST_KEY, tenant, signal, query, now + HOUR_NS);
        let last = tampered.len() - 1;
        tampered[last] ^= 0x01;
        let bad_mac = pinned_with_cap(tenant, query, tampered);
        // expired: expiry at the clock (rejected as `<=`).
        let expired = pinned_with_cap(tenant, query, mint(&TEST_KEY, tenant, signal, query, now));
        // tenant mismatch: capability names a different tenant.
        let tenant_mismatch = pinned_with_cap(
            [9u8; 16],
            query,
            mint(&TEST_KEY, tenant, signal, query, now + HOUR_NS),
        );
        // query mismatch: capability names a different query id.
        let query_mismatch = pinned_with_cap(
            tenant,
            [8u8; 16],
            mint(&TEST_KEY, tenant, signal, query, now + HOUR_NS),
        );

        let cases = [
            Case {
                reason: CapabilityReject::Missing,
                request: missing,
            },
            Case {
                reason: CapabilityReject::BadMac,
                request: bad_mac,
            },
            Case {
                reason: CapabilityReject::Expired,
                request: expired,
            },
            Case {
                reason: CapabilityReject::TenantMismatch,
                request: tenant_mismatch,
            },
            Case {
                reason: CapabilityReject::QueryMismatch,
                request: query_mismatch,
            },
        ];

        for case in cases {
            let metrics = Arc::new(FragmentMetrics::new());
            let service = capability_service(now, test_keys(), metrics.clone());
            let outcome = pinned_fetch(&service, case.request).await;
            if case.reason == CapabilityReject::Expired {
                // The query the capability was minted for is over: refused
                // in-band as the deadline, with nothing spent, so the
                // coordinator does not route around a healthy worker.
                let response = outcome.expect("an expired capability is refused in-band");
                assert_eq!(response.status, pb::status::Code::Timeout);
                assert_eq!(response.accounting, QueryAccountingSnapshot::default());
            } else {
                let err = outcome.expect_err("a mismatched capability is rejected");
                assert_eq!(err.code(), tonic::Code::Unauthenticated);
            }
            assert_eq!(
                metrics.capability_rejects(case.reason),
                1,
                "{} reject fires exactly once",
                case.reason.reason()
            );
            // Only the expected reason fired.
            for other in CapabilityReject::ALL {
                if other != case.reason {
                    assert_eq!(
                        metrics.capability_rejects(other),
                        0,
                        "{} must not fire for a {} case",
                        other.reason(),
                        case.reason.reason()
                    );
                }
            }
            assert_eq!(
                metrics.fragment_requests_total(),
                0,
                "a rejected capability is refused before the request is served"
            );
        }
    }

    /// The epic's F-1 reproduction, now a permanent test: a capability MINTED for
    /// tenant A, presented on a `Pinned` fetch that NAMES tenant B, is rejected
    /// as a tenant mismatch before any snapshot resolve or admission
    /// (`fragment_requests_total` stays 0). This is the concrete cross-tenant
    /// proof: a held capability for one tenant grants no read of another.
    #[tokio::test]
    async fn capability_for_tenant_a_cannot_fetch_tenant_b() {
        let now = 1_000;
        let tenant_a = [0xAAu8; 16];
        let tenant_b = [0xBBu8; 16];
        let query = [7u8; 16];
        let metrics = Arc::new(FragmentMetrics::new());
        let service = capability_service(now, test_keys(), metrics.clone());

        // A genuine, MAC-valid, unexpired capability for tenant A.
        let cap_for_a = mint(&TEST_KEY, tenant_a, metrics_signal(), query, now + HOUR_NS);
        // Present it on a fetch that names tenant B on the wire.
        let request = pinned_with_cap(tenant_b, query, cap_for_a);

        let err = pinned_fetch(&service, request)
            .await
            .expect_err("a tenant-A capability cannot authorize a tenant-B fetch");
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
        assert_eq!(
            metrics.capability_rejects(CapabilityReject::TenantMismatch),
            1,
            "the cross-tenant attempt is a tenant mismatch"
        );
        assert_eq!(
            metrics.fragment_requests_total(),
            0,
            "rejected before any snapshot resolve or admission"
        );
    }

    /// Key rotation: a file with two keys mints under the first but verifies a
    /// capability minted under EITHER, so a rolling rotation needs no flag day.
    #[tokio::test]
    async fn rotation_verifies_capability_under_any_configured_key() {
        let now = 1_000;
        let key_new = [0x22u8; 32];
        let key_old = [0x33u8; 32];
        let keys = Arc::new(vec![key_new, key_old]);
        let tenant = [4u8; 16];
        let query = [5u8; 16];
        let signal = metrics_signal();

        // Minted under the new (first) key: accepted.
        let metrics = Arc::new(FragmentMetrics::new());
        let service = capability_service(now, keys.clone(), metrics.clone());
        pinned_fetch(
            &service,
            pinned_with_cap(
                tenant,
                query,
                mint(&key_new, tenant, signal, query, now + HOUR_NS),
            ),
        )
        .await
        .expect("capability under the minting key verifies");
        assert_eq!(metrics.capability_rejects(CapabilityReject::BadMac), 0);

        // Minted under the old (still-listed) key: also accepted, so an in-flight
        // capability survives the roll that prepends the new key.
        let metrics = Arc::new(FragmentMetrics::new());
        let service = capability_service(now, keys, metrics.clone());
        pinned_fetch(
            &service,
            pinned_with_cap(
                tenant,
                query,
                mint(&key_old, tenant, signal, query, now + HOUR_NS),
            ),
        )
        .await
        .expect("capability under a retained rotation key verifies");
        assert_eq!(metrics.capability_rejects(CapabilityReject::BadMac), 0);
    }

    /// The coordinator mints under the FIRST key: a `RoutingSliceFetcher` holding
    /// `[key_new, key_old]` produces a capability that verifies under `key_new`,
    /// never `key_old`. Pairs with the verify-any-key rotation test above.
    #[test]
    fn coordinator_mints_under_the_first_key() {
        let key_new = [0x22u8; 32];
        let key_old = [0x33u8; 32];
        let metrics = Arc::new(FragmentMetrics::new());
        let fetcher = RoutingSliceFetcher::new(
            Arc::new(OnceLock::new()),
            Arc::new(RwLock::new(Arc::new(Vec::new()))),
            Arc::new(vec![key_new, key_old]),
            test_service(metrics.clone()),
            metrics,
            test_client_tls(),
        );
        let tenant = [4u8; 16];
        let query = [5u8; 16];
        let mut request = pinned_with_cap(tenant, query, Vec::new());
        request.deadline_unix_ns = 9_000;
        let minted = fetcher
            .mint_capability(&request)
            .expect("coordinator mints for a well-formed request");
        let (claims, mac) = codec::decode_capability(&minted).expect("decode");
        assert_eq!(claims.tenant_hash, tenant);
        assert_eq!(claims.query_id, query);
        assert_eq!(
            claims.expires_unix_ns, 9_000,
            "expiry is the query deadline"
        );
        assert_eq!(
            codec::capability_mac(&key_new, &claims),
            mac,
            "minted under the first key"
        );
        assert_ne!(
            codec::capability_mac(&key_old, &claims),
            mac,
            "not under the second key"
        );
    }

    /// A worker reporting the version below the coordinator's is excluded
    /// from `ranked_owners`'s candidate set: the EXISTING version-skew filter
    /// (`record.protocol_version == codec::PROTOCOL_VERSION`) drops it at
    /// routing time, so its slices run coordinator-local with no round trip.
    /// A version-matched worker at the same endpoint is kept, proving the
    /// exclusion is the version filter, not an unrelated routing miss.
    #[test]
    fn version_skewed_worker_is_dropped_from_ranked_owners() {
        let metrics = Arc::new(FragmentMetrics::new());
        let self_id = uuid::Uuid::from_u128(1);
        let other_id = uuid::Uuid::from_u128(2);
        let self_cell = Arc::new(OnceLock::new());
        self_cell.set(self_id).expect("set self id");

        let make = |version: u32| {
            let live = Arc::new(RwLock::new(Arc::new(vec![QueryWorkerRecord {
                process_id: other_id.to_string(),
                fragment_endpoint: "192.0.2.1:9".to_string(),
                protocol_version: version,
                started_unix_ns: 0,
            }])));
            RoutingSliceFetcher::new(
                self_cell.clone(),
                live,
                test_keys(),
                test_service(metrics.clone()),
                metrics.clone(),
                test_client_tls(),
            )
        };

        // Only a skewed (one-below-current) worker in the set: it is filtered
        // out, no owner remains, so the slice routes local (empty ranked list).
        let skewed = make(codec::PROTOCOL_VERSION - 1);
        assert!(
            skewed
                .ranked_owners(&pinned_request([9u8; 16], &[0]))
                .is_empty(),
            "a version-skewed worker is excluded, leaving no remote owner"
        );

        // The same worker at the current version is kept as a remote owner:
        // the exclusion above is the version filter, not the worker being
        // unroutable for another reason.
        let matched = make(codec::PROTOCOL_VERSION);
        assert_eq!(
            matched.ranked_owners(&pinned_request([9u8; 16], &[0])),
            vec![Owner::Remote("192.0.2.1:9".to_string())],
            "a version-matched worker is a remote owner"
        );
    }

    #[tokio::test]
    async fn routing_runs_local_when_live_set_empty() {
        let metrics = Arc::new(FragmentMetrics::new());
        let service = test_service(metrics.clone());
        let fetcher = RoutingSliceFetcher::new(
            Arc::new(OnceLock::new()),
            Arc::new(RwLock::new(Arc::new(Vec::new()))),
            test_keys(),
            service,
            metrics.clone(),
            test_client_tls(),
        );

        // No live workers: the router owns nothing remotely, so the slice runs
        // locally with no network hop and still returns a decoded response.
        let response = fetcher
            .fetch(pinned_request([9u8; 16], &[0]))
            .await
            .expect("local fetch returns a decoded slice response");
        // The tenant has no data, so the pinned segment does not resolve and the
        // worker reports a non-Ok typed status; routing still succeeded.
        let _ = response.status;
        assert_eq!(metrics.slices_local_total(), 1);
        assert_eq!(metrics.slices_remote_total(), 0);
        assert_eq!(metrics.slices_fallback_total(), 0);
    }

    #[tokio::test]
    async fn routing_falls_back_local_when_owner_endpoint_unreachable() {
        let metrics = Arc::new(FragmentMetrics::new());
        let service = test_service(metrics.clone());
        let self_id = uuid::Uuid::from_u128(1);
        let other_id = uuid::Uuid::from_u128(2);
        let self_cell = Arc::new(OnceLock::new());
        self_cell.set(self_id).expect("set self id");
        // A live set with self and one unreachable remote worker.
        let live = Arc::new(RwLock::new(Arc::new(vec![
            QueryWorkerRecord {
                process_id: self_id.to_string(),
                fragment_endpoint: "127.0.0.1:1".to_string(),
                protocol_version: codec::PROTOCOL_VERSION,
                started_unix_ns: 0,
            },
            QueryWorkerRecord {
                process_id: other_id.to_string(),
                // Reserved-for-docs TEST-NET address that never accepts a
                // connection, so any slice mapped here fails at transport.
                fragment_endpoint: "192.0.2.1:9".to_string(),
                protocol_version: codec::PROTOCOL_VERSION,
                started_unix_ns: 0,
            },
        ])));
        let fetcher = RoutingSliceFetcher::new(
            self_cell,
            live,
            test_keys(),
            service,
            metrics.clone(),
            test_client_tls(),
        );

        // Pinned BEFORE the loop runs, on purpose. Once the loop's first
        // dead-mapped tenant quarantines the endpoint, the remote drops out of
        // every ranking and `ranked_owners` answers `SelfLocal` for every
        // tenant, so a self-mapped tenant found afterwards proves nothing. This
        // one ranks self ahead of a live, un-quarantined remote.
        let self_mapped = (0..1024u128)
            .map(|i| uuid::Uuid::from_u128(i).into_bytes())
            .find(|tenant| {
                matches!(
                    fetcher
                        .ranked_owners(&pinned_request(*tenant, &[0]))
                        .first(),
                    Some(Owner::SelfLocal)
                )
            })
            .expect("some tenant in 1024 ranks self first under rendezvous hashing");

        // Drive the self-mapped unit BEFORE the loop, while the remote is still
        // live and un-quarantined. That ordering is the whole point: once the
        // loop quarantines the dead endpoint, a quarantine-skipped unit also
        // runs locally without a fallback, so neither `saw_local` nor these
        // assertions could tell a self-mapped unit from a skipped one. Run
        // first, and "ran locally, never attempted a remote" means self-mapped.
        let local_before = metrics.slices_local_total();
        let fallback_before = metrics.slices_fallback_total();
        fetcher
            .fetch(pinned_request(self_mapped, &[0]))
            .await
            .expect("a self-mapped unit runs locally");
        assert_eq!(
            metrics.slices_local_total(),
            local_before + 1,
            "the pinned self-mapped unit ran locally"
        );
        assert_eq!(
            metrics.slices_fallback_total(),
            fallback_before,
            "a self-mapped unit is not a fallback: it never attempted a remote"
        );

        // Drive distinct rendezvous units until one maps to the unreachable
        // remote worker and one maps to self. A remote-mapped slice attempts
        // the unreachable endpoint, times out at transport (bounded by
        // REMOTE_CONNECT_TIMEOUT, not the kernel SYN timeout), and falls back
        // to local execution rather than failing the query. We break as soon as
        // both paths are observed so the test pays at most a couple of connect
        // timeouts rather than one per iteration.
        let mut saw_fallback = false;
        let mut saw_local = false;
        let mut fetched = 1u64; // the pinned self-mapped fetch above
        for i in 0..256u128 {
            let tenant = uuid::Uuid::from_u128(i).into_bytes();
            let fallback_before = metrics.slices_fallback_total();
            let local_before = metrics.slices_local_total();
            fetcher
                .fetch(pinned_request(tenant, &[0]))
                .await
                .expect("fetch always resolves, remote or via local fallback");
            fetched += 1;
            if metrics.slices_fallback_total() > fallback_before {
                saw_fallback = true;
            }
            if metrics.slices_local_total() > local_before {
                saw_local = true;
            }
            if saw_fallback && saw_local {
                break;
            }
        }
        assert!(
            saw_fallback,
            "at least one unit mapped to the unreachable remote and fell back"
        );
        assert!(
            saw_local,
            "at least one unit ran locally (self-mapped or quarantine-skipped)"
        );

        // A fallback is executed locally, not counted as a successful remote.
        assert_eq!(metrics.slices_remote_total(), 0);
        // Every fetch resolved either locally or via local fallback; none failed.
        assert_eq!(
            metrics.slices_local_total() + metrics.slices_fallback_total(),
            fetched
        );
    }

    /// A worker that drops out of the live set stops receiving slices: the same
    /// rendezvous unit that mapped to the now-absent worker maps to a live one
    /// (here, self, run locally). This is the "skip a worker missing from the
    /// live set" property (ADR-0071 deliverable 3).
    #[tokio::test]
    async fn routing_skips_worker_absent_from_live_set() {
        let metrics = Arc::new(FragmentMetrics::new());
        let service = test_service(metrics.clone());
        let self_id = uuid::Uuid::from_u128(1);
        let other_id = uuid::Uuid::from_u128(2);
        let self_cell = Arc::new(OnceLock::new());
        self_cell.set(self_id).expect("set self id");
        let live: Arc<RwLock<Arc<Vec<QueryWorkerRecord>>>> = Arc::new(RwLock::new(Arc::new(vec![
            QueryWorkerRecord {
                process_id: self_id.to_string(),
                fragment_endpoint: "127.0.0.1:1".to_string(),
                protocol_version: codec::PROTOCOL_VERSION,
                started_unix_ns: 0,
            },
            QueryWorkerRecord {
                process_id: other_id.to_string(),
                fragment_endpoint: "192.0.2.1:9".to_string(),
                protocol_version: codec::PROTOCOL_VERSION,
                started_unix_ns: 0,
            },
        ])));
        let fetcher = RoutingSliceFetcher::new(
            self_cell,
            live.clone(),
            test_keys(),
            service,
            metrics.clone(),
            test_client_tls(),
        );

        // Find a tenant whose unit maps to the remote worker (proven by a
        // transport fallback), then drop that worker from the live set.
        let mut mapped_to_other: Option<[u8; 16]> = None;
        for i in 0..256u128 {
            let tenant = uuid::Uuid::from_u128(i).into_bytes();
            let before = metrics.slices_fallback_total();
            fetcher
                .fetch(pinned_request(tenant, &[0]))
                .await
                .expect("fetch");
            if metrics.slices_fallback_total() > before {
                mapped_to_other = Some(tenant);
                break;
            }
        }
        let tenant = mapped_to_other.expect("some unit maps to the remote worker");

        // Remove the remote worker: it is now absent from the live set.
        *live.write() = Arc::new(vec![QueryWorkerRecord {
            process_id: self_id.to_string(),
            fragment_endpoint: "127.0.0.1:1".to_string(),
            protocol_version: codec::PROTOCOL_VERSION,
            started_unix_ns: 0,
        }]);

        let fallback_before = metrics.slices_fallback_total();
        let local_before = metrics.slices_local_total();
        fetcher
            .fetch(pinned_request(tenant, &[0]))
            .await
            .expect("fetch after the remote worker left");
        assert_eq!(
            metrics.slices_fallback_total(),
            fallback_before,
            "no remote attempt is made once the owner is gone"
        );
        assert_eq!(
            metrics.slices_local_total(),
            local_before + 1,
            "the slice now runs locally"
        );
    }

    /// Dead-endpoint quarantine (ADR-0071 amendment, decision 3), driven end to
    /// end through the production routing path (`fetch` -> `ranked_owners` ->
    /// `dispatch`), not through a unit call on the map:
    ///
    /// 1. The first query to a slice that rendezvous-maps to an unreachable
    ///    endpoint dispatches, fails at transport, falls back local, and marks
    ///    the endpoint quarantined at its live-view stamp.
    /// 2. The second query to the same slice routes local with ZERO dial to that
    ///    endpoint (asserted as the absence of a remote attempt / fallback, the
    ///    whole point of the feature), because `ranked_owners` skips the
    ///    quarantined endpoint.
    /// 3. A strictly newer heartbeat stamp readmits the endpoint: the next query
    ///    ranks it again and dials it (falling back once more, since it is still
    ///    unreachable in this test).
    /// 4. The mark/readmit metrics move exactly as those steps imply.
    ///
    /// To watch step 2 fail against the pre-change behavior, flip
    /// `quarantine_skips`'s `Some(_) => true` arm to `Some(_) => false`: the
    /// endpoint is then never skipped, so the second query re-dials and pays the
    /// connect timeout again (`slices_fallback_total` increments, no local run),
    /// and the step-2 assertions below fail.
    #[tokio::test]
    async fn quarantine_skips_dead_endpoint_then_readmits_on_fresh_stamp() {
        let metrics = Arc::new(FragmentMetrics::new());
        let service = test_service(metrics.clone());
        let self_id = uuid::Uuid::from_u128(1);
        let other_id = uuid::Uuid::from_u128(2);
        let dead_endpoint = "192.0.2.1:9";
        let self_cell = Arc::new(OnceLock::new());
        self_cell.set(self_id).expect("set self id");
        // Self plus one unreachable remote worker, both version-matched. The
        // remote's fragment endpoint is a reserved-for-docs TEST-NET address that
        // never accepts a connection, so any slice mapped to it fails at
        // transport (bounded by REMOTE_CONNECT_TIMEOUT).
        let self_record = QueryWorkerRecord {
            process_id: self_id.to_string(),
            fragment_endpoint: "127.0.0.1:1".to_string(),
            protocol_version: codec::PROTOCOL_VERSION,
            started_unix_ns: 0,
        };
        let live: Arc<RwLock<Arc<Vec<QueryWorkerRecord>>>> = Arc::new(RwLock::new(Arc::new(vec![
            self_record.clone(),
            QueryWorkerRecord {
                process_id: other_id.to_string(),
                fragment_endpoint: dead_endpoint.to_string(),
                protocol_version: codec::PROTOCOL_VERSION,
                started_unix_ns: 0,
            },
        ])));
        let fetcher = RoutingSliceFetcher::new(
            self_cell,
            live.clone(),
            test_keys(),
            service,
            metrics.clone(),
            test_client_tls(),
        );

        // Step 1: find a tenant whose unit maps to the dead remote (proven by a
        // transport fallback) and, in the same query, quarantine it. We break on
        // the first fallback, so exactly one endpoint is marked.
        let mut mapped_to_dead: Option<[u8; 16]> = None;
        for i in 0..256u128 {
            let tenant = uuid::Uuid::from_u128(i).into_bytes();
            let before = metrics.slices_fallback_total();
            fetcher
                .fetch(pinned_request(tenant, &[0]))
                .await
                .expect("fetch resolves via local fallback");
            if metrics.slices_fallback_total() > before {
                mapped_to_dead = Some(tenant);
                break;
            }
        }
        let tenant = mapped_to_dead.expect("some unit maps to the dead remote worker");
        assert_eq!(
            metrics.quarantine_marks_total(),
            1,
            "the failed dispatch marked exactly one endpoint"
        );
        assert_eq!(
            metrics.quarantine_current(),
            1,
            "one endpoint is currently quarantined"
        );
        assert_eq!(metrics.quarantine_readmits_total(), 0);

        // Step 2: a second query to the SAME slice must route local with no dial
        // to the dead endpoint. Absence of a dial is the property under test, so
        // assert no remote attempt and no fallback occurred, only a local run.
        let fallback_before = metrics.slices_fallback_total();
        let remote_before = metrics.slices_remote_total();
        let local_before = metrics.slices_local_total();
        fetcher
            .fetch(pinned_request(tenant, &[0]))
            .await
            .expect("second query resolves");
        assert_eq!(
            metrics.slices_fallback_total(),
            fallback_before,
            "the quarantined endpoint is not dialed, so no fallback is paid"
        );
        assert_eq!(
            metrics.slices_remote_total(),
            remote_before,
            "no remote attempt is made to the quarantined endpoint"
        );
        assert_eq!(
            metrics.slices_local_total(),
            local_before + 1,
            "the slice routes local instead"
        );
        assert_eq!(
            metrics.quarantine_marks_total(),
            1,
            "no re-mark: the skip happens before any dispatch"
        );
        assert_eq!(metrics.quarantine_readmits_total(), 0);
        // The skip must not mutate the quarantine map: a mere skip is neither a
        // readmit nor a prune, so the exported `ravel_distrib_quarantine_current`
        // gauge stays at 1. Without this the gauge could silently drift from the
        // map (e.g. a skip that erroneously cleared the entry) and every later
        // step would still pass, since routing-local is the same either way.
        assert_eq!(
            metrics.quarantine_current(),
            1,
            "a skip leaves the endpoint quarantined; the gauge is unchanged"
        );

        // Step 3: advance the live view with a strictly newer started_unix_ns for
        // the dead endpoint. The next query readmits and ranks it again, so it is
        // dialed once more (and falls back, since it is still unreachable here).
        *live.write() = Arc::new(vec![
            self_record,
            QueryWorkerRecord {
                process_id: other_id.to_string(),
                fragment_endpoint: dead_endpoint.to_string(),
                protocol_version: codec::PROTOCOL_VERSION,
                started_unix_ns: 1_000,
            },
        ]);
        let fallback_before = metrics.slices_fallback_total();
        fetcher
            .fetch(pinned_request(tenant, &[0]))
            .await
            .expect("query after readmission resolves");
        assert_eq!(
            metrics.quarantine_readmits_total(),
            1,
            "the strictly newer heartbeat stamp readmitted the endpoint"
        );
        assert_eq!(
            metrics.slices_fallback_total(),
            fallback_before + 1,
            "the readmitted endpoint is ranked again and dialed (then falls back)"
        );
        assert_eq!(
            metrics.quarantine_marks_total(),
            2,
            "still unreachable, so the readmitted endpoint is re-quarantined"
        );
        assert_eq!(
            metrics.quarantine_current(),
            1,
            "re-quarantined at the newer stamp"
        );
    }

    /// The quarantine counters reach the `/metrics` exposition from their real
    /// source (#269, ADR-0071 amendment decision 3). A genuine transport-failure
    /// mark on a real [`RoutingSliceFetcher`] drives [`FragmentMetrics`], and the
    /// same [`crate::metrics::DistribSnapshot::from_metrics`] mapping the scrape
    /// handler uses then feeds [`crate::metrics::render`], whose output must carry
    /// the three quarantine series. A hand-built snapshot could pass even if the
    /// exporter never read `FragmentMetrics`; this drives that read end to end.
    #[tokio::test]
    async fn quarantine_counters_reach_the_metrics_renderer() {
        let metrics = Arc::new(FragmentMetrics::new());
        let service = test_service(metrics.clone());
        let self_id = uuid::Uuid::from_u128(1);
        let other_id = uuid::Uuid::from_u128(2);
        let dead_endpoint = "192.0.2.1:9";
        let self_cell = Arc::new(OnceLock::new());
        self_cell.set(self_id).expect("set self id");
        let live: Arc<RwLock<Arc<Vec<QueryWorkerRecord>>>> = Arc::new(RwLock::new(Arc::new(vec![
            QueryWorkerRecord {
                process_id: self_id.to_string(),
                fragment_endpoint: "127.0.0.1:1".to_string(),
                protocol_version: codec::PROTOCOL_VERSION,
                started_unix_ns: 0,
            },
            QueryWorkerRecord {
                process_id: other_id.to_string(),
                fragment_endpoint: dead_endpoint.to_string(),
                protocol_version: codec::PROTOCOL_VERSION,
                started_unix_ns: 0,
            },
        ])));
        let fetcher = RoutingSliceFetcher::new(
            self_cell,
            live.clone(),
            test_keys(),
            service,
            metrics.clone(),
            test_client_tls(),
        );

        // Drive a real transport-failure quarantine mark: find a tenant whose
        // unit maps to the unreachable remote and stop on the first fallback.
        for i in 0..256u128 {
            let tenant = uuid::Uuid::from_u128(i).into_bytes();
            let before = metrics.slices_fallback_total();
            fetcher
                .fetch(pinned_request(tenant, &[0]))
                .await
                .expect("fetch resolves via local fallback");
            if metrics.slices_fallback_total() > before {
                break;
            }
        }
        assert_eq!(
            metrics.quarantine_marks_total(),
            1,
            "the transport failure marked exactly one endpoint"
        );
        assert_eq!(metrics.quarantine_current(), 1);

        // The handler's real source-to-snapshot mapping picks up the quarantine
        // counters.
        let snapshot = crate::metrics::DistribSnapshot::from_metrics(&metrics);
        assert_eq!(snapshot.quarantine_marks_total, 1);
        assert_eq!(snapshot.quarantine_current, 1);

        // And the full render entry point emits them.
        let body = crate::metrics::render(
            crate::config::Mode::Query,
            &Default::default(),
            &[],
            &crate::metrics::CatalogCountersSnapshot::default(),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &crate::metrics::AdmissionCountersSnapshot::default(),
            &[],
            0,
            crate::metrics::IngestBufferBudgetSnapshot::default(),
            crate::metrics::PendingStrictAckSnapshot::default(),
            Some(&snapshot),
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            crate::metrics::MemoryBudgetSnapshot::default(),
            true,
        );
        assert!(
            body.contains("ravel_distrib_quarantine_marks_total{mode=\"query\"} 1"),
            "the real quarantine mark must reach the exposition:\n{body}"
        );
        assert!(
            body.contains("ravel_distrib_quarantine_current{mode=\"query\"} 1"),
            "the real currently-quarantined gauge must reach the exposition:\n{body}"
        );
    }

    /// Prune (ADR-0071 amendment, decision 3): a quarantined endpoint that
    /// leaves the live view entirely is dropped from the map opportunistically
    /// on the next ranking pass, bounding the map by the historical worker set.
    /// Such an endpoint is never ranked anyway, so this is not counted as a
    /// readmit.
    #[tokio::test]
    async fn quarantine_prunes_endpoint_absent_from_live_view() {
        let metrics = Arc::new(FragmentMetrics::new());
        let service = test_service(metrics.clone());
        let self_id = uuid::Uuid::from_u128(1);
        let other_id = uuid::Uuid::from_u128(2);
        let dead_endpoint = "192.0.2.1:9";
        let self_cell = Arc::new(OnceLock::new());
        self_cell.set(self_id).expect("set self id");
        let self_record = QueryWorkerRecord {
            process_id: self_id.to_string(),
            fragment_endpoint: "127.0.0.1:1".to_string(),
            protocol_version: codec::PROTOCOL_VERSION,
            started_unix_ns: 0,
        };
        let live: Arc<RwLock<Arc<Vec<QueryWorkerRecord>>>> = Arc::new(RwLock::new(Arc::new(vec![
            self_record.clone(),
            QueryWorkerRecord {
                process_id: other_id.to_string(),
                fragment_endpoint: dead_endpoint.to_string(),
                protocol_version: codec::PROTOCOL_VERSION,
                started_unix_ns: 0,
            },
        ])));
        let fetcher = RoutingSliceFetcher::new(
            self_cell,
            live.clone(),
            test_keys(),
            service,
            metrics.clone(),
            test_client_tls(),
        );

        // Quarantine the dead endpoint (a query whose unit maps to it falls back).
        for i in 0..256u128 {
            let tenant = uuid::Uuid::from_u128(i).into_bytes();
            let before = metrics.slices_fallback_total();
            fetcher
                .fetch(pinned_request(tenant, &[0]))
                .await
                .expect("fetch");
            if metrics.slices_fallback_total() > before {
                break;
            }
        }
        assert_eq!(metrics.quarantine_current(), 1, "endpoint quarantined");

        // The worker leaves the live set entirely (aged out). The next ranking
        // pass prunes its stale quarantine entry, and no readmit is counted.
        *live.write() = Arc::new(vec![self_record]);
        let _ = fetcher.ranked_owners(&pinned_request([0u8; 16], &[0]));
        assert_eq!(
            metrics.quarantine_current(),
            0,
            "the absent endpoint's quarantine entry is pruned"
        );
        assert_eq!(
            metrics.quarantine_readmits_total(),
            0,
            "a prune is not a readmit"
        );
    }

    /// The heartbeat registration writes a live `sys/query/workers/<uuid>`
    /// record that a fresh reader sees, and that ages out of the live set once
    /// it is older than the staleness window. Exercises the same
    /// [`QueryWorkers`] the server's heartbeat loop drives, with an injected
    /// clock instead of wall time.
    #[tokio::test]
    async fn worker_registration_appears_then_ages_out() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let workers = QueryWorkers::with_defaults(
            "127.0.0.1:7000",
            codec::PROTOCOL_VERSION,
            test_record_keys(),
        );
        let interval_ns =
            i64::try_from(workers.heartbeat_interval().as_nanos()).expect("interval fits i64");

        workers
            .write_heartbeat(store.as_ref(), 1_000)
            .await
            .expect("heartbeat write");
        let live = workers
            .live_set(store.as_ref(), 1_000)
            .await
            .expect("live set read");
        assert!(
            live.iter()
                .any(|r| r.process_id == workers.process_id().to_string()),
            "the just-written worker is in the live set"
        );

        // Far past the staleness window (3x the interval by default): the record
        // is no longer live. `self` is always included by `live_set`, so read
        // from a different identity to observe the aged-out record's absence.
        let observer = QueryWorkers::with_defaults(
            "127.0.0.1:7001",
            codec::PROTOCOL_VERSION,
            test_record_keys(),
        );
        let stale_now = 1_000 + interval_ns * 10;
        let live = observer
            .live_set(store.as_ref(), stale_now)
            .await
            .expect("live set read");
        assert!(
            !live
                .iter()
                .any(|r| r.process_id == workers.process_id().to_string()),
            "the stale worker has aged out of the live set"
        );
    }

    /// The query coordinator's heartbeat loop issues no delete under
    /// `sys/query/workers/`, neither on its ticks with dead records present nor
    /// on its drain: the query role holds no delete grant, and a process that
    /// runs the maintenance loop reaps. The drain still takes the coordinator
    /// out of another
    /// reader's live set at once, at the same reader clock.
    ///
    /// Every delete under the prefix is scripted to fail, so any delete the
    /// loop issued shows up as a fired fault.
    #[tokio::test(start_paused = true)]
    async fn heartbeat_loop_deletes_nothing_and_drains_by_stamp() {
        use ravel_fleet::query_workers::QUERY_WORKERS_PREFIX;
        use ravel_object_store::fault::{
            FaultKind, FaultPlan, FaultStore, Op, Rule, ScriptedFault,
        };

        const H_NS: i64 = 60 * 1_000_000_000;
        const H_MS: u64 = 60 * 1_000;
        let now_ns = 1_000 * H_NS;
        let now_ms = 1_000 * H_MS;

        let memory = MemoryStore::new();
        // Three dead coordinators, well past the reap horizon by both their
        // stamp and their modification time.
        memory.set_clock_ms(now_ms - 10 * H_MS);
        for port in 0..3u16 {
            let dead = QueryWorkers::with_defaults(
                format!("127.0.0.1:{}", 7200 + port),
                codec::PROTOCOL_VERSION,
                test_record_keys(),
            );
            dead.write_heartbeat(&memory, now_ns - 10 * H_NS)
                .await
                .expect("seed a dead record");
        }
        memory.set_clock_ms(now_ms);
        let faults = Arc::new(FaultStore::new(
            memory,
            FaultPlan::empty().with_rule(
                Rule::new(
                    Op::Delete,
                    ScriptedFault::Transient("a query-side delete".into()),
                )
                .with_key_contains(QUERY_WORKERS_PREFIX),
            ),
        ));
        let store: Arc<dyn ObjectStoreBackend> = faults.clone();

        let workers = Arc::new(QueryWorkers::with_defaults(
            "127.0.0.1:7000",
            codec::PROTOCOL_VERSION,
            test_record_keys(),
        ));
        let interval = workers.heartbeat_interval();
        let live_workers = Arc::new(RwLock::new(Arc::new(Vec::new())));
        let (stop, stop_rx) = tokio::sync::oneshot::channel();
        let handle = spawn_heartbeat(
            workers.clone(),
            store.clone(),
            Arc::new(FixedClock(now_ns)),
            live_workers,
            tokio::sync::watch::Sender::new(LastRead::default()),
            Arc::new(FragmentMetrics::new()),
            stop_rx,
        )
        .expect("the default heartbeat period is non-zero");
        for _ in 0..5 {
            tokio::time::sleep(interval).await;
        }

        let observer = QueryWorkers::with_defaults(
            "127.0.0.1:7001",
            codec::PROTOCOL_VERSION,
            test_record_keys(),
        );
        let self_id = workers.process_id().to_string();
        let live = observer
            .live_set(store.as_ref(), now_ns)
            .await
            .expect("live set before the drain");
        assert!(
            live.iter().any(|r| r.process_id == self_id),
            "the beating coordinator is live before the drain"
        );

        stop.send(()).expect("the loop is still running");
        handle.await.expect("the loop exits cleanly");

        assert_eq!(
            faults.fault_count(Op::Delete, FaultKind::Transient),
            0,
            "the heartbeat loop must issue no delete under sys/query/workers/"
        );
        let live = observer
            .live_set(store.as_ref(), now_ns)
            .await
            .expect("live set after the drain");
        assert!(
            !live.iter().any(|r| r.process_id == self_id),
            "a drained coordinator is out of another reader's live set at once"
        );
        let keys = ravel_object_store::list_all(store.as_ref(), QUERY_WORKERS_PREFIX)
            .await
            .expect("list the prefix");
        assert_eq!(
            keys.len(),
            4,
            "the three dead records and the drained one all remain for the maintain role"
        );
    }

    // The no-deadlock property itself (ADR-0071 deliverable 2) is proven
    // end to end in tests/distributed_query_e2e.rs
    // (`fragment_admits_while_client_cap_saturated_no_deadlock`), against the
    // server's real `QueryAdmissionController` and `FragmentAdmission` wiring.
    // A unit test here could only re-assert that two semaphores this module
    // constructed itself are independent, which is true by construction of
    // the test and can never fail for a production-code reason.

    /// A distributed query's per-slice fragment stats (ADR-0071
    /// `stats.fragments[]`, finding 4) are collected through the task-local
    /// sink: a self-mapped local slice records a `local`/`ok` entry, and a slice
    /// whose remote owner is unreachable records a `fallback` entry naming the
    /// endpoint it tried. Outside a scope, recording is a silent no-op.
    #[tokio::test]
    async fn fragment_stats_sink_collects_per_slice_entries() {
        let metrics = Arc::new(FragmentMetrics::new());
        let service = test_service(metrics.clone());
        let self_id = uuid::Uuid::from_u128(1);
        let other_id = uuid::Uuid::from_u128(2);
        let self_cell = Arc::new(OnceLock::new());
        self_cell.set(self_id).expect("set self id");
        let live = Arc::new(RwLock::new(Arc::new(vec![
            QueryWorkerRecord {
                process_id: self_id.to_string(),
                fragment_endpoint: "127.0.0.1:1".to_string(),
                protocol_version: codec::PROTOCOL_VERSION,
                started_unix_ns: 0,
            },
            QueryWorkerRecord {
                process_id: other_id.to_string(),
                fragment_endpoint: "192.0.2.1:9".to_string(),
                protocol_version: codec::PROTOCOL_VERSION,
                started_unix_ns: 0,
            },
        ])));
        let fetcher = RoutingSliceFetcher::new(
            self_cell,
            live,
            test_keys(),
            service,
            metrics.clone(),
            test_client_tls(),
        );

        // Outside a scope: recording is a no-op (must not panic, records
        // nothing).
        fetcher
            .fetch(pinned_request([5u8; 16], &[0]))
            .await
            .expect("fetch outside a scope");

        // Inside a scope: drive distinct units until both a local and a fallback
        // slice are observed.
        let sink = FragmentStatsSink::new();
        with_fragment_stats(sink.clone(), async {
            let mut saw_local = false;
            let mut saw_fallback = false;
            for i in 0..256u128 {
                let tenant = uuid::Uuid::from_u128(i).into_bytes();
                let local_before = metrics.slices_local_total();
                let fallback_before = metrics.slices_fallback_total();
                fetcher
                    .fetch(pinned_request(tenant, &[0]))
                    .await
                    .expect("fetch inside the scope");
                if metrics.slices_local_total() > local_before {
                    saw_local = true;
                }
                if metrics.slices_fallback_total() > fallback_before {
                    saw_fallback = true;
                }
                if saw_local && saw_fallback {
                    break;
                }
            }
            assert!(
                saw_local && saw_fallback,
                "need both a local and a fallback slice to inspect"
            );
        })
        .await;

        let recorded = sink.take();
        assert!(
            !recorded.is_empty(),
            "the scope collected per-slice entries"
        );
        let local = recorded
            .iter()
            .find(|e| e.status == "ok" && e.worker_endpoint == "local")
            .expect("a self-mapped local slice records a local/ok entry");
        assert_eq!(
            local.segment_count, 1,
            "the slice covered one pinned segment"
        );
        let fallback = recorded
            .iter()
            .find(|e| e.status == "fallback")
            .expect("a slice whose remote owner is unreachable records a fallback entry");
        assert_eq!(
            fallback.worker_endpoint, "192.0.2.1:9",
            "the fallback entry names the unreachable remote endpoint it tried"
        );
        assert_eq!(fallback.segment_count, 1);
    }

    /// A zero query-worker heartbeat period is refused with a typed error and
    /// spawns nothing. The `expect_err` is the proof; the empty listing after
    /// one yield is a guard, since a spawned loop could need more than one
    /// scheduling point before its first write lands.
    #[tokio::test]
    async fn zero_heartbeat_interval_is_refused_without_spawning() {
        use ravel_fleet::query_workers::QUERY_WORKERS_PREFIX;

        let memory = Arc::new(MemoryStore::new());
        let store: Arc<dyn ObjectStoreBackend> = memory.clone();
        let workers = Arc::new(QueryWorkers::new(
            "127.0.0.1:7000",
            codec::PROTOCOL_VERSION,
            test_record_keys(),
            Duration::ZERO,
            3,
        ));
        let (_stop, stop_rx) = tokio::sync::oneshot::channel();
        let refused = spawn_heartbeat(
            workers,
            store,
            Arc::new(FixedClock(1_000)),
            Arc::new(RwLock::new(Arc::new(Vec::new()))),
            tokio::sync::watch::Sender::new(LastRead::default()),
            Arc::new(FragmentMetrics::new()),
            stop_rx,
        )
        .expect_err("a zero heartbeat period must be refused");
        assert!(matches!(
            refused,
            HeartbeatSpawnError::ZeroHeartbeatInterval
        ));

        tokio::task::yield_now().await;
        let page = memory
            .list(QUERY_WORKERS_PREFIX, None)
            .await
            .expect("list sys/query/workers/");
        assert!(page.objects.is_empty(), "no heartbeat was written");
    }

    // --- Cross-cluster federation auth (ADR-0071 security) ------------

    /// A fixed clock so `Catalog::resolve` over a bounded window is
    /// deterministic (the same reasoning as `tests::FixedClock`).
    struct FixedClock(i64);
    impl Clock for FixedClock {
        fn now_ns(&self) -> i64 {
            self.0
        }
    }

    /// Publish one real RSEG segment plus its commit record for `tenant`, so a
    /// resolve-scope fetch for that tenant reads real data. Mirrors
    /// `crate::tests::publish_segment`.
    async fn publish_metric(
        store: &dyn ObjectStoreBackend,
        tenant: &ravel_types::TenantId,
        ts_ns: i64,
    ) {
        use ravel_commit::{keys, publish, record};
        use ravel_segment::{IngestBounds, SegmentIdentity, SegmentWriter, SeriesInput};
        use ravel_types::{Label, LabelSet, Sample, SeriesId};

        let tenant_hash = tenant.hash();
        let metric = "m";
        let label_set = LabelSet::new(vec![Label {
            name: "__name__".to_string(),
            value: metric.to_string(),
        }])
        .expect("valid labels");
        let series = vec![SeriesInput {
            series_id: SeriesId::compute(tenant, metric, &label_set).expect("series id"),
            labels: label_set,
            samples: vec![Sample { ts_ns, value: 1.0 }],
        }];
        let writer_id = uuid::Uuid::from_u128(2_000);
        let identity = SegmentIdentity {
            tenant_hash: tenant_hash.0,
            shard: 0,
            writer_id: writer_id.to_string(),
            writer_epoch: 1,
            writer_seq: 1,
        };
        let written = SegmentWriter::write(
            series,
            identity,
            IngestBounds {
                min_ingest_ts_ns: 0,
                max_ingest_ts_ns: 0,
            },
        )
        .expect("write segment");
        let rec = record::build(record::NewCommitRecord {
            tenant_hash,
            signal: Signal::Metrics,
            shard: 0,
            writer_id,
            writer_epoch: 1,
            writer_seq: 1,
            object_size: written.bytes.len() as u64,
            content_hash: written.summary.blake3,
            sample_count: written.summary.sample_count,
            series_count: written.summary.series_count,
            min_event_ts_ns: written.summary.min_event_ts_ns,
            max_event_ts_ns: written.summary.max_event_ts_ns,
            min_ingest_ts_ns: written.summary.min_event_ts_ns,
            max_ingest_ts_ns: written.summary.max_event_ts_ns,
            segment_format_version: 1,
            created_unix_ns: 10,
            ingest_hour_bucket: 0,
        })
        .expect("valid commit record");
        let data_key = keys::reconstruct_data_key(&rec).expect("data key");
        store
            .put(
                &data_key,
                written.bytes,
                ravel_object_store::PutOptions::default(),
            )
            .await
            .expect("put data object");
        publish::publish(store, &rec, &ravel_commit::publish::RetryPolicy::default())
            .await
            .expect("publish");
    }

    /// A `FragmentService` over `store` whose tenant resolver maps each
    /// `(bearer, TenantId)` in `creds`. The fragment token is `cluster-token`
    /// (never a valid tenant credential unless also listed in `creds`).
    fn federation_service(
        store: Arc<dyn ObjectStoreBackend>,
        creds: &[(&str, &str)],
        now_ns: i64,
    ) -> FragmentService {
        let metrics = Arc::new(FragmentMetrics::new());
        let catalog =
            Arc::new(Catalog::new(store.clone(), CatalogConfig::default()).expect("catalog"));
        let tokens: std::collections::HashMap<String, ravel_types::TenantId> = creds
            .iter()
            .map(|(tok, tenant)| {
                (
                    (*tok).to_string(),
                    ravel_types::TenantId::new((*tenant).to_string()),
                )
            })
            .collect();
        let resolver: Arc<dyn TenantResolver> =
            Arc::new(ravel_query::http::StaticBearerTokenResolver::new(tokens));
        FragmentService::new(
            test_keys(),
            resolver,
            AdmissionClasses::new(8, 8, metrics.clone()),
            catalog,
            store,
            None,
            Arc::new(FixedClock(now_ns)),
            metrics,
            Arc::new(ravel_query::GetLimiter::new(8).expect("nonzero permits")),
        )
        .with_role(FragmentListenerRole::PublicFederation)
    }

    /// A resolve-scope request naming `wire_tenant` on the wire, over a window
    /// that covers `ts_ns`, for the metrics signal.
    fn resolve_request(wire_tenant: TenantHash, window_end_ns: i64) -> pb::FetchRequest {
        pb::FetchRequest {
            protocol_version: codec::PROTOCOL_VERSION,
            tenant_hash: wire_tenant.0.to_vec(),
            signal: metrics_signal(),
            window_start_ns: 0,
            window_end_ns,
            scope: Some(pb::fetch_request::Scope::Resolve(pb::ResolveScope {
                min_commit_token: Vec::new(),
            })),
            ..Default::default()
        }
    }

    /// Drive `service.fetch` with `bearer` and decode the returned frames.
    async fn fetch_decoded(
        service: &FragmentService,
        request: pb::FetchRequest,
        bearer: &str,
    ) -> Result<SliceResponse, tonic::Status> {
        let mut req = tonic::Request::new(request);
        req.metadata_mut()
            .insert("authorization", format!("Bearer {bearer}").parse().unwrap());
        let response = service.fetch(req).await?;
        let mut frames = Vec::new();
        let mut stream = response.into_inner();
        while let Some(frame) = stream.next().await {
            frames.push(frame.expect("in-crate stream never errors"));
        }
        Ok(decode_slice_frames(frames).expect("frames decode to a slice response"))
    }

    const HOUR_NS: i64 = 3_600_000_000_000;

    /// A federated resolve-scope request reads the tenant its CREDENTIAL maps to,
    /// never the tenant it names on the wire. The credential maps to the
    /// data-bearing tenant while the wire names a different, empty tenant: the
    /// remote must serve the credential's data.
    ///
    /// Flip-line proof: delete the `inner.tenant_hash = tenant.0.to_vec()`
    /// override in `FragmentService::fetch` and this returns zero series
    /// (the wire tenant has no data), so the assertion fails.
    #[tokio::test]
    async fn federation_resolves_tenant_from_credential_not_wire() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let has_data = ravel_types::TenantId::new("remote-tenant".to_string());
        publish_metric(store.as_ref(), &has_data, HOUR_NS).await;

        // Credential -> the data-bearing tenant; wire names a DIFFERENT tenant
        // that holds no data.
        let service = federation_service(store, &[("operator-cred", "remote-tenant")], 4 * HOUR_NS);
        let other = ravel_types::TenantId::new("wire-named-other".to_string()).hash();
        let response = fetch_decoded(
            &service,
            resolve_request(other, 4 * HOUR_NS),
            "operator-cred",
        )
        .await
        .expect("valid tenant credential is accepted");

        assert!(
            response.series_returned > 0 && response.samples_returned > 0,
            "the remote served the credential's tenant data, not the wire tenant's \
             (got {} series)",
            response.series_returned
        );
    }

    /// Naming a data-bearing tenant on the wire does NOT read it when the
    /// credential maps to a different, empty tenant: the coordinator cannot
    /// reach across tenants by setting `tenant_hash`.
    #[tokio::test]
    async fn federation_wire_tenant_cannot_cross_to_another_tenant() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let victim = ravel_types::TenantId::new("victim-tenant".to_string());
        publish_metric(store.as_ref(), &victim, HOUR_NS).await;

        // Credential -> an empty tenant; wire names the victim tenant that DOES
        // hold data. The remote must serve the credential's (empty) tenant.
        let service = federation_service(store, &[("cred-empty", "empty-tenant")], 4 * HOUR_NS);
        let response = fetch_decoded(
            &service,
            resolve_request(victim.hash(), 4 * HOUR_NS),
            "cred-empty",
        )
        .await
        .expect("valid tenant credential is accepted");

        assert_eq!(
            response.series_returned, 0,
            "the wire tenant_hash must not let a credential read another tenant's data"
        );
    }

    /// The cluster-internal fragment token is NOT a tenant credential: a
    /// resolve-scope (federation) request presenting it is rejected, because the
    /// tenant resolver does not map it. This is the trust-boundary property that
    /// federation authenticates through ordinary tenant auth, never the shared
    /// fragment token.
    #[tokio::test]
    async fn federation_rejects_the_fragment_token() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let service = federation_service(store, &[("operator-cred", "remote-tenant")], 4 * HOUR_NS);
        let tenant = ravel_types::TenantId::new("remote-tenant".to_string()).hash();

        // `cluster-token` is the fragment token; it is not in the tenant map.
        let mut req = tonic::Request::new(resolve_request(tenant, 4 * HOUR_NS));
        req.metadata_mut().insert(
            "authorization",
            "Bearer cluster-token".parse().expect("valid header value"),
        );
        let err = service
            .fetch(req)
            .await
            .err()
            .expect("the fragment token is not a tenant credential");
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
    }

    /// A worker clamps the wire budget to its own `EngineConfig` on the resolve
    /// path: the wire sends `max_bytes_scanned: 0`, the "no cap" sentinel, and
    /// the worker still refuses at its own 1-byte limit. The refusal is the
    /// same typed `TooManyBytesScanned` string the local path renders, and the
    /// summary carries the bytes actually spent so the coordinator folds the
    /// real cost.
    ///
    /// Flip-line proof: in `slice_byte_limit` return `ByteLimit::Unlimited`
    /// instead of `worker` for the `Some(0) | None` arm and the status is `Ok`,
    /// not `BudgetExceeded`.
    #[tokio::test]
    async fn resolve_scope_clamps_wire_budget_to_local_engine_config() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = ravel_types::TenantId::new("budget-tenant".to_string());
        publish_metric(store.as_ref(), &tenant, HOUR_NS).await;

        let service = federation_service(store, &[("operator-cred", "budget-tenant")], 4 * HOUR_NS)
            .with_engine_config(ravel_query::EngineConfig {
                max_bytes_scanned: ravel_query::ByteLimit::Bounded(1),
                ..ravel_query::EngineConfig::default()
            });

        // The wire carries the unbounded sentinel on every cap.
        let mut request = resolve_request(tenant.hash(), 4 * HOUR_NS);
        request.budgets = Some(pb::Budgets {
            max_series: 0,
            max_samples: 0,
            max_bytes_scanned: 0,
            max_segments: 0,
        });

        let response = fetch_decoded(&service, request, "operator-cred")
            .await
            .expect("valid tenant credential is accepted");

        assert_eq!(
            response.status,
            pb::status::Code::BudgetExceeded,
            "the worker's own 1-byte limit refuses the slice even though the wire \
             budget is the unbounded sentinel (got {:?}: {})",
            response.status,
            response.status_message
        );
        let spent = response.accounting.total_s3_bytes();
        assert!(
            spent > 1,
            "the refusal must report the bytes actually scanned, got {spent}"
        );
        assert_eq!(
            response.status_message,
            format!("query scanned {spent} bytes, exceeding the budget of 1"),
            "the worker renders the same typed TooManyBytesScanned string the \
             local path does, against its OWN limit"
        );
        assert_eq!(response.series_returned, 0);
    }

    /// The same clamp covers the count caps on the resolve path: the worker
    /// enforces its own `EngineConfig::max_series` over what the slice is about
    /// to return, with the wire budget unset entirely. One published series
    /// against a zero-series worker limit refuses with the local path's typed
    /// `TooManySeries` string.
    ///
    /// Flip-line proof: delete the `resolve_scope_count_refusal` call in
    /// `run_slice_metrics` and the status is `Ok` with one series returned.
    #[tokio::test]
    async fn resolve_scope_enforces_local_series_cap() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = ravel_types::TenantId::new("series-cap-tenant".to_string());
        publish_metric(store.as_ref(), &tenant, HOUR_NS).await;

        let service = federation_service(
            store,
            &[("operator-cred", "series-cap-tenant")],
            4 * HOUR_NS,
        )
        .with_engine_config(ravel_query::EngineConfig {
            max_series: 0,
            ..ravel_query::EngineConfig::default()
        });

        // `budgets` is None here: the worker's own config is the only cap.
        let response = fetch_decoded(
            &service,
            resolve_request(tenant.hash(), 4 * HOUR_NS),
            "operator-cred",
        )
        .await
        .expect("valid tenant credential is accepted");

        assert_eq!(
            response.status,
            pb::status::Code::BudgetExceeded,
            "the worker's own max_series refuses the slice (got {:?}: {})",
            response.status,
            response.status_message
        );
        assert_eq!(
            response.status_message, "query matched 1 series, exceeding the limit of 0",
            "the exact series count and the worker's own limit are both reported"
        );
        assert_eq!(response.series_returned, 0);
    }

    /// The count enforcement is scoped to the resolve path only. An
    /// intra-cluster pinned slice is one shard-major piece of a query whose
    /// counts the coordinator folds and re-checks, so the same zero-series
    /// worker limit must NOT refuse it: enforcing per-slice there would fail a
    /// query that is under its own total.
    ///
    /// Flip-line proof: drop the `if !self.resolve_scope { return None; }` guard
    /// at the top of `resolve_scope_count_refusal` and this pinned slice returns
    /// `BudgetExceeded` instead of its one series.
    #[tokio::test]
    async fn pinned_scope_does_not_enforce_the_local_series_cap() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = ravel_types::TenantId::new("pinned-cap-tenant".to_string());
        publish_metric(store.as_ref(), &tenant, HOUR_NS).await;
        let now = 4 * HOUR_NS;
        let seg = only_segment(&store, tenant.hash(), now).await;

        let service = pinned_service(store, now).with_engine_config(ravel_query::EngineConfig {
            max_series: 0,
            ..ravel_query::EngineConfig::default()
        });
        let envelope = TimeRange {
            start_ns: seg.min_event_ts_ns,
            end_ns: seg.max_event_ts_ns,
        };
        let response = service
            .run_local(pinned_over_window(tenant.hash(), &seg, envelope))
            .await
            .expect("local run");

        assert_eq!(
            response.status,
            pb::status::Code::Ok,
            "a pinned slice is not a whole query: its counts fold at the \
             coordinator (got {:?}: {})",
            response.status,
            response.status_message
        );
        assert_eq!(response.series_returned, 1);
    }

    // --- Windowed fragment resolve ------------------------------------------

    /// A `FragmentService` over `store` on the intra-cluster pinned path: a
    /// fixed clock and no tenant credentials (the pinned path only verifies the
    /// fragment capability).
    fn pinned_service(store: Arc<dyn ObjectStoreBackend>, now_ns: i64) -> FragmentService {
        let metrics = Arc::new(FragmentMetrics::new());
        let catalog =
            Arc::new(Catalog::new(store.clone(), CatalogConfig::default()).expect("catalog"));
        FragmentService::new(
            test_keys(),
            empty_resolver(),
            AdmissionClasses::new(8, 8, metrics.clone()),
            catalog,
            store,
            None,
            Arc::new(FixedClock(now_ns)),
            metrics,
            Arc::new(ravel_query::GetLimiter::new(8).expect("nonzero permits")),
        )
    }

    /// Resolve the tenant's single published segment (over the full window) so a
    /// test can pin it by its real content-hash identity, exactly as the
    /// coordinator would.
    async fn only_segment(
        store: &Arc<dyn ObjectStoreBackend>,
        tenant_hash: TenantHash,
        now_ns: i64,
    ) -> ravel_catalog::SegmentRef {
        let catalog = Catalog::new(store.clone(), CatalogConfig::default()).expect("catalog");
        let snapshot = catalog
            .resolve(&tenant_hash, Signal::Metrics, FULL, &[], now_ns)
            .await
            .expect("resolve");
        snapshot
            .segments
            .into_iter()
            .next()
            .expect("one published segment")
    }

    /// The whole timestamp domain, used by the test oracle's own catalog
    /// resolve so it sees every published segment.
    const FULL: TimeRange = TimeRange {
        start_ns: i64::MIN,
        end_ns: i64::MAX,
    };

    /// A pinned single-segment request carrying `window`, mirroring what
    /// [`ravel_query::distrib`]'s coordinator dispatches.
    fn pinned_over_window(
        tenant_hash: TenantHash,
        seg: &ravel_catalog::SegmentRef,
        window: TimeRange,
    ) -> pb::FetchRequest {
        pb::FetchRequest {
            protocol_version: codec::PROTOCOL_VERSION,
            tenant_hash: tenant_hash.0.to_vec(),
            signal: metrics_signal(),
            scope: Some(pb::fetch_request::Scope::Pinned(pb::PinnedScope {
                segments: vec![codec::encode_segment_identity(seg)],
            })),
            window_start_ns: window.start_ns,
            window_end_ns: window.end_ns,
            ..Default::default()
        }
    }

    /// A pinned slice reads what the identity names, whatever the request window
    /// says. The worker builds each ref from the pinned segment's own verified
    /// record and resolves no snapshot, so a window entirely disjoint from the pinned
    /// segment's event range returns the same rows as the segment's own
    /// envelope. Under the resolve this replaced, the disjoint window bounded
    /// the catalog resolve away from the pin and the slice reported
    /// `SnapshotInvalidated` with zero series.
    ///
    /// Flip-line proof: make [`FragmentService::build_resolver`] return a
    /// [`SnapshotSegmentResolver`] over a `catalog.resolve` bounded to
    /// `request.window_start_ns..request.window_end_ns` again. The disjoint run
    /// then reports `SnapshotInvalidated` and its `series_returned` is 0, so
    /// both assertions below fail.
    #[tokio::test]
    async fn pinned_slice_is_independent_of_the_request_window() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = ravel_types::TenantId::new("windowed-tenant".to_string());
        publish_metric(store.as_ref(), &tenant, HOUR_NS).await;
        let now = 4 * HOUR_NS;
        let seg = only_segment(&store, tenant.hash(), now).await;
        let service = pinned_service(store, now);

        // The segment's own event envelope, which is what the coordinator ships.
        let envelope = TimeRange {
            start_ns: seg.min_event_ts_ns,
            end_ns: seg.max_event_ts_ns,
        };
        let covering = service
            .run_local(pinned_over_window(tenant.hash(), &seg, envelope))
            .await
            .expect("local run");
        assert_eq!(covering.status, pb::status::Code::Ok);
        assert_eq!(covering.series_returned, 1);

        // A window entirely after the segment's event range.
        let disjoint = TimeRange {
            start_ns: 3 * HOUR_NS,
            end_ns: 4 * HOUR_NS,
        };
        let outside = service
            .run_local(pinned_over_window(tenant.hash(), &seg, disjoint))
            .await
            .expect("local run");
        assert_eq!(
            outside.status,
            pb::status::Code::Ok,
            "a window disjoint from the pin no longer bounds anything away from it"
        );
        assert_eq!(
            outside.series_returned, covering.series_returned,
            "the pin names the object, so the window cannot change what is read"
        );
    }

    /// A slice's `SegmentFetcher` decodes its catalog on the read gate
    /// [`FragmentService::with_read_gate`] attached, and every later builder
    /// keeps that gate: the one pinned segment counts one `segment_section`
    /// run, inline under the byte floor. Drop the gate from `run_slice`, or
    /// from any builder below, and the site reads `Some((0, 0))`.
    #[tokio::test]
    async fn slice_fetcher_decodes_on_the_attached_read_gate() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = ravel_types::TenantId::new("gated-tenant".to_string());
        publish_metric(store.as_ref(), &tenant, HOUR_NS).await;
        let now = 4 * HOUR_NS;
        let seg = only_segment(&store, tenant.hash(), now).await;
        let gate = crate::cpu_gates::CpuGates::new(Default::default()).read;
        let service = pinned_service(store, now)
            .with_read_gate(gate.clone())
            .with_engine_config(ravel_query::EngineConfig::default())
            .with_memory_budget(Arc::new(ravel_memory::MemoryBudget::unlimited()))
            .with_role(FragmentListenerRole::DedicatedFragment);
        let envelope = TimeRange {
            start_ns: seg.min_event_ts_ns,
            end_ns: seg.max_event_ts_ns,
        };
        let run = service
            .run_local(pinned_over_window(tenant.hash(), &seg, envelope))
            .await
            .expect("local run");
        assert_eq!(run.status, pb::status::Code::Ok);
        assert_eq!(run.series_returned, 1);
        let section = gate
            .snapshot()
            .sites
            .iter()
            .find(|counts| counts.site == ravel_cpu_gate::ReadSite::SegmentSection)
            .map(|counts| (counts.jobs, counts.inline));
        assert_eq!(section, Some((0, 1)));
    }

    /// The window-independence of [`pinned_slice_is_independent_of_the_request_window`]
    /// down to the rows: the same pin fetched under a window disjoint from the
    /// segment's events returns byte-identical samples to the same pin fetched
    /// under the segment's own envelope.
    ///
    /// Flip-line proof: make [`FragmentService::build_resolver`] return a
    /// [`SnapshotSegmentResolver`] over a `catalog.resolve` bounded to
    /// `request.window_start_ns..request.window_end_ns` again. The disjoint run
    /// then resolves nothing, reports `SnapshotInvalidated` with an empty
    /// `scalar`, and every assertion below fails.
    #[tokio::test]
    async fn pinned_fragment_returns_same_rows_under_a_disjoint_window() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = ravel_types::TenantId::new("same-rows-tenant".to_string());
        publish_metric(store.as_ref(), &tenant, HOUR_NS).await;
        let now = 4 * HOUR_NS;
        let seg = only_segment(&store, tenant.hash(), now).await;
        let service = pinned_service(store, now);

        let envelope = TimeRange {
            start_ns: seg.min_event_ts_ns,
            end_ns: seg.max_event_ts_ns,
        };
        let windowed = service
            .run_local(pinned_over_window(tenant.hash(), &seg, envelope))
            .await
            .expect("envelope local run");
        let disjoint = TimeRange {
            start_ns: 3 * HOUR_NS,
            end_ns: 4 * HOUR_NS,
        };
        let outside = service
            .run_local(pinned_over_window(tenant.hash(), &seg, disjoint))
            .await
            .expect("disjoint-window local run");

        assert_eq!(windowed.status, pb::status::Code::Ok);
        assert_eq!(outside.status, pb::status::Code::Ok);
        assert_eq!(windowed.series_returned, outside.series_returned);
        assert_eq!(windowed.samples_returned, outside.samples_returned);
        assert_eq!(windowed.scalar.len(), outside.scalar.len());
        assert!(
            !windowed.scalar.is_empty(),
            "both runs must return rows for the comparison to mean anything"
        );
        for (w, f) in windowed.scalar.iter().zip(outside.scalar.iter()) {
            assert_eq!(w.series_id, f.series_id, "series id differs");
            assert_eq!(w.timestamps, f.timestamps, "timestamps differ");
            let wb: Vec<u64> = w.values.iter().map(|v| v.to_bits()).collect();
            let fb: Vec<u64> = f.values.iter().map(|v| v.to_bits()).collect();
            assert_eq!(wb, fb, "value bit patterns differ");
        }
    }

    // --- Pinned identity verified against the durable record (ADR-0071) -----

    /// The commit-record key of the one segment [`publish_metric`] writes.
    fn published_commit_key(tenant_hash: TenantHash) -> String {
        ravel_commit::keys::commit_key(
            &tenant_hash,
            Signal::Metrics,
            0,
            0,
            uuid::Uuid::from_u128(2_000),
            1,
            1,
        )
        .expect("commit key")
    }

    async fn read_object(store: &Arc<dyn ObjectStoreBackend>, key: &str) -> bytes::Bytes {
        store
            .get(key, ravel_object_store::GetRange::Full)
            .await
            .expect("object present")
            .data
    }

    async fn overwrite(store: &Arc<dyn ObjectStoreBackend>, key: &str, data: Vec<u8>) {
        store
            .put(
                key,
                bytes::Bytes::from(data),
                ravel_object_store::PutOptions::default(),
            )
            .await
            .expect("overwrite object");
    }

    /// Publish one L0 segment and return the service plus the pinned request for
    /// it, as the coordinator would ship it.
    async fn pinned_l0(
        name: &str,
    ) -> (
        Arc<dyn ObjectStoreBackend>,
        TenantHash,
        ravel_catalog::SegmentRef,
        FragmentService,
    ) {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = ravel_types::TenantId::new(name.to_string());
        publish_metric(store.as_ref(), &tenant, HOUR_NS).await;
        let now = 4 * HOUR_NS;
        let seg = only_segment(&store, tenant.hash(), now).await;
        let service = pinned_service(store.clone(), now);
        (store, tenant.hash(), seg, service)
    }

    /// The worker's resolver, fed the identity the coordinator would ship for
    /// `seg`, returns the catalog's own ref field for field, after exactly one
    /// record GET.
    async fn assert_worker_ref_is_the_catalogs(
        store: &Arc<dyn ObjectStoreBackend>,
        tenant_hash: TenantHash,
        seg: &ravel_catalog::SegmentRef,
    ) {
        let accounting = ravel_types::accounting::QueryAccounting::new();
        let resolved = ReconstructingSegmentResolver::new(
            store.clone(),
            tenant_hash,
            Signal::Metrics,
            Arc::new(ravel_query::GetLimiter::new(8).expect("nonzero permits")),
        )
        .resolve(&codec::encode_segment_identity(seg), &accounting)
        .await
        .expect("the pin resolves");
        assert_eq!(&resolved, seg);
        assert_eq!(
            accounting
                .snapshot()
                .s3_requests(ravel_types::accounting::AccountedOp::Get),
            1
        );
    }

    fn envelope(seg: &ravel_catalog::SegmentRef) -> TimeRange {
        TimeRange {
            start_ns: seg.min_event_ts_ns,
            end_ns: seg.max_event_ts_ns,
        }
    }

    /// Assert a slice failed closed onto the coordinator's local fallback: the
    /// `Unsupported` status the coordinator answers by running the whole query
    /// locally, with no rows.
    fn assert_local_fallback(response: &SliceResponse, why: &str) {
        assert_eq!(
            response.status,
            pb::status::Code::Unsupported,
            "{why}: {}",
            response.status_message
        );
        assert_eq!(response.series_returned, 0, "{why}: no rows");
        assert!(response.scalar.is_empty(), "{why}: no frames");
    }

    /// A [`FragmentService`] over `store` on the pinned path, built with the
    /// caller's own `metrics` and GET limiter so a test can read either back.
    fn pinned_service_with(
        store: Arc<dyn ObjectStoreBackend>,
        now_ns: i64,
        metrics: Arc<FragmentMetrics>,
        get_limiter: Arc<ravel_query::GetLimiter>,
    ) -> FragmentService {
        let catalog =
            Arc::new(Catalog::new(store.clone(), CatalogConfig::default()).expect("catalog"));
        FragmentService::new(
            test_keys(),
            empty_resolver(),
            AdmissionClasses::new(8, 8, metrics.clone()),
            catalog,
            store,
            None,
            Arc::new(FixedClock(now_ns)),
            metrics,
            get_limiter,
        )
    }

    /// A pinned L0 slice's one record GET reaches this process's fragment
    /// counters, with exact values: one request, and the commit record's own
    /// encoded length in bytes (ADR-0071 record-GET counter amendment). The
    /// GET is charged to no query, so these counters are the only report of
    /// it; a resolve that reported nothing leaves both at zero.
    #[tokio::test]
    async fn a_pinned_l0_slice_reports_its_record_get_to_the_fragment_counters() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = ravel_types::TenantId::new("record-get-counters".to_string());
        publish_metric(store.as_ref(), &tenant, HOUR_NS).await;
        let now = 4 * HOUR_NS;
        let seg = only_segment(&store, tenant.hash(), now).await;
        let record_bytes = read_object(&store, &published_commit_key(tenant.hash()))
            .await
            .len() as u64;
        let metrics = Arc::new(FragmentMetrics::new());
        let service = pinned_service_with(
            store,
            now,
            metrics.clone(),
            Arc::new(ravel_query::GetLimiter::new(8).expect("nonzero permits")),
        );

        let response = service
            .run_local(pinned_over_window(tenant.hash(), &seg, envelope(&seg)))
            .await
            .expect("local run");

        assert_eq!(
            response.status,
            pb::status::Code::Ok,
            "{}",
            response.status_message
        );
        assert_eq!(
            metrics.fragment_record_get_requests_total(),
            1,
            "one pinned L0 segment costs exactly one record GET"
        );
        assert_eq!(
            metrics.fragment_record_get_bytes_total(),
            record_bytes,
            "the bytes counter is the commit record's own encoded length"
        );
        assert!(
            record_bytes > 0,
            "a zero-length record would make the byte assertion vacuous"
        );
    }

    /// Records the shared limiter's available permits at the instant a record
    /// GET is in flight, so a test can prove the resolver drew from it.
    struct LimiterProbeStore {
        inner: Arc<dyn ObjectStoreBackend>,
        limiter: Arc<ravel_query::GetLimiter>,
        available_during_record_get: AtomicU64,
        record_gets: AtomicU64,
    }

    #[async_trait]
    impl ObjectStoreBackend for LimiterProbeStore {
        async fn put(
            &self,
            key: &str,
            data: bytes::Bytes,
            opts: ravel_object_store::PutOptions,
        ) -> Result<ravel_object_store::PutOutcome, ravel_object_store::StoreError> {
            self.inner.put(key, data, opts).await
        }

        async fn get(
            &self,
            key: &str,
            range: ravel_object_store::GetRange,
        ) -> Result<ravel_object_store::GetOutcome, ravel_object_store::StoreError> {
            if key.ends_with(".cmt") {
                self.record_gets.fetch_add(1, Ordering::SeqCst);
                self.available_during_record_get
                    .store(self.limiter.available_permits() as u64, Ordering::SeqCst);
            }
            self.inner.get(key, range).await
        }

        async fn put_multipart<'a>(
            &'a self,
            key: &str,
        ) -> Result<Box<dyn ravel_object_store::MultipartUpload + 'a>, ravel_object_store::StoreError>
        {
            self.inner.put_multipart(key).await
        }

        async fn head(
            &self,
            key: &str,
        ) -> Result<ravel_object_store::ObjectMeta, ravel_object_store::StoreError> {
            self.inner.head(key).await
        }

        async fn list(
            &self,
            prefix: &str,
            page: Option<ravel_object_store::PageToken>,
        ) -> Result<ravel_object_store::ListPage, ravel_object_store::StoreError> {
            self.inner.list(prefix, page).await
        }

        async fn list_delimited(
            &self,
            prefix: &str,
        ) -> Result<ravel_object_store::DelimitedList, ravel_object_store::StoreError> {
            self.inner.list_delimited(prefix).await
        }

        async fn delete(&self, key: &str) -> Result<(), ravel_object_store::StoreError> {
            self.inner.delete(key).await
        }

        fn capabilities(&self) -> ravel_object_store::Capabilities {
            self.inner.capabilities()
        }
    }

    /// `build_resolver` hands the resolver this process's GET limiter, not a
    /// private one (ADR-1195). The service is built with a single-permit
    /// limiter, and the probe reads that limiter's available permits from
    /// inside the record GET: zero, because the in-flight GET is holding the
    /// only one. A resolver given a limiter of its own leaves the service's
    /// untouched and the probe reads one.
    #[tokio::test]
    async fn record_gets_hold_a_permit_of_the_services_own_get_limiter() {
        let backing: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = ravel_types::TenantId::new("shared-limiter".to_string());
        publish_metric(backing.as_ref(), &tenant, HOUR_NS).await;
        let now = 4 * HOUR_NS;
        let seg = only_segment(&backing, tenant.hash(), now).await;
        let limiter = Arc::new(ravel_query::GetLimiter::new(1).expect("nonzero permits"));
        let probe = Arc::new(LimiterProbeStore {
            inner: Arc::clone(&backing),
            limiter: Arc::clone(&limiter),
            available_during_record_get: AtomicU64::new(u64::MAX),
            record_gets: AtomicU64::new(0),
        });
        let service = pinned_service_with(
            Arc::clone(&probe) as Arc<dyn ObjectStoreBackend>,
            now,
            Arc::new(FragmentMetrics::new()),
            Arc::clone(&limiter),
        );

        let response = service
            .run_local(pinned_over_window(tenant.hash(), &seg, envelope(&seg)))
            .await
            .expect("local run");

        assert_eq!(
            response.status,
            pb::status::Code::Ok,
            "{}",
            response.status_message
        );
        assert_eq!(
            probe.record_gets.load(Ordering::SeqCst),
            1,
            "the pinned L0 segment's commit record is read exactly once"
        );
        assert_eq!(
            probe.available_during_record_get.load(Ordering::SeqCst),
            0,
            "the in-flight record GET must hold the service's only permit; a \
             private limiter would leave it at 1"
        );
        assert_eq!(
            limiter.available_permits(),
            1,
            "the permit is released when the record GET completes"
        );
    }

    /// The happy path the rejection tests below perturb: an untouched L0 pin
    /// resolves through its commit record, after exactly one record GET, and
    /// returns the segment's one series.
    #[tokio::test]
    async fn pinned_l0_resolves_through_its_commit_record() {
        let (store, tenant_hash, seg, service) = pinned_l0("l0-happy").await;
        assert_worker_ref_is_the_catalogs(&store, tenant_hash, &seg).await;
        let response = service
            .run_local(pinned_over_window(tenant_hash, &seg, envelope(&seg)))
            .await
            .expect("local run");
        assert_eq!(
            response.status,
            pb::status::Code::Ok,
            "{}",
            response.status_message
        );
        assert_eq!(response.series_returned, 1);
    }

    /// A pin whose commit record is absent from the store fails the fragment to
    /// the coordinator's local fallback rather than reading the object the
    /// identity names.
    #[tokio::test]
    async fn pinned_l0_with_missing_commit_record_falls_back_locally() {
        let (store, tenant_hash, seg, service) = pinned_l0("l0-missing").await;
        store
            .delete(&published_commit_key(tenant_hash))
            .await
            .expect("delete commit record");
        let response = service
            .run_local(pinned_over_window(tenant_hash, &seg, envelope(&seg)))
            .await
            .expect("local run");
        assert_local_fallback(&response, "missing commit record");
        assert!(
            response.status_message.contains("not found"),
            "{}",
            response.status_message
        );
    }

    /// A transient store error on the commit-record GET is retryable, and
    /// which retry the slice gets depends on who is running it. An INBOUND
    /// fragment answers `Unavailable`, the status the coordinator answers by
    /// re-dispatching this one slice to another worker, not `Unsupported` and
    /// a whole-query local run. The coordinator's OWN attempt has no other
    /// worker to be re-dispatched to and `Unavailable` is terminal there, so
    /// it answers `SnapshotInvalidated`: one re-resolve and retry.
    #[tokio::test]
    async fn a_transient_record_get_error_is_unavailable_inbound_and_retryable_locally() {
        use ravel_object_store::fault::{
            FaultKind, FaultPlan, FaultStore, Op, Rule, ScriptedFault,
        };
        let (store, tenant_hash, seg, _) = pinned_l0("l0-transient").await;
        let commit_key = published_commit_key(tenant_hash);
        let fault = Arc::new(FaultStore::new(
            store,
            FaultPlan::empty().with_rule(
                Rule::new(Op::Get, ScriptedFault::Transient("blip".into()))
                    .with_key_contains(commit_key.clone()),
            ),
        ));
        let service = pinned_service(fault.clone(), 4 * HOUR_NS);
        let request = pinned_over_window(tenant_hash, &seg, envelope(&seg));

        let inbound = decode_slice_frames(
            service
                .resolve_and_run(request.clone(), false, QueryAccounting::new())
                .await,
        )
        .expect("inbound run");
        assert_eq!(fault.fault_count(Op::Get, FaultKind::Transient), 1);
        assert_eq!(
            inbound.status,
            pb::status::Code::Unavailable,
            "{}",
            inbound.status_message
        );
        assert!(
            inbound.status_message.contains(&commit_key),
            "{}",
            inbound.status_message
        );
        assert_eq!(inbound.series_returned, 0, "no rows");
        assert!(inbound.scalar.is_empty(), "no frames");

        let local = service.run_local(request).await.expect("local run");
        assert_eq!(fault.fault_count(Op::Get, FaultKind::Transient), 2);
        assert_eq!(
            local.status,
            pb::status::Code::SnapshotInvalidated,
            "{}",
            local.status_message
        );
        assert_eq!(
            local.status_message, inbound.status_message,
            "only the status moves; the reason is reported unchanged"
        );
        assert_eq!(local.series_returned, 0, "no rows");
        assert!(local.scalar.is_empty(), "no frames");
    }

    /// A commit record whose bytes do not decode fails the fragment locally.
    #[tokio::test]
    async fn pinned_l0_with_undecodable_commit_record_falls_back_locally() {
        let (store, tenant_hash, seg, service) = pinned_l0("l0-garbage").await;
        overwrite(
            &store,
            &published_commit_key(tenant_hash),
            vec![0xff, 0xff, 0xff],
        )
        .await;
        let response = service
            .run_local(pinned_over_window(tenant_hash, &seg, envelope(&seg)))
            .await
            .expect("local run");
        assert_local_fallback(&response, "undecodable commit record");
    }

    /// A commit record whose stored `object_key` disagrees with the key its own
    /// identity fields reconstruct fails `verify_object_key`, and the fragment
    /// falls back locally.
    #[tokio::test]
    async fn pinned_l0_with_tampered_object_key_falls_back_locally() {
        use prost::Message as _;
        let (store, tenant_hash, seg, service) = pinned_l0("l0-object-key").await;
        let key = published_commit_key(tenant_hash);
        let mut record =
            ravel_commit::record::decode(&read_object(&store, &key).await).expect("record");
        record.object_key = format!("{}.moved", record.object_key);
        overwrite(&store, &key, record.encode_to_vec()).await;
        let response = service
            .run_local(pinned_over_window(tenant_hash, &seg, envelope(&seg)))
            .await
            .expect("local run");
        assert_local_fallback(&response, "tampered object_key");
        assert!(
            response.status_message.contains("object_key mismatch"),
            "{}",
            response.status_message
        );
    }

    /// A record stored at this pin's key whose body names a different commit
    /// (here `writer_seq` 2, with a self-consistent `object_key` and a real data
    /// object at that key) is refused: the record must be the one its key
    /// addresses. Without that check the worker would read seq 2's object.
    #[tokio::test]
    async fn pinned_l0_with_record_for_another_commit_falls_back_locally() {
        use prost::Message as _;
        let (store, tenant_hash, seg, service) = pinned_l0("l0-other-commit").await;
        let key = published_commit_key(tenant_hash);
        let mut record =
            ravel_commit::record::decode(&read_object(&store, &key).await).expect("record");
        record.writer_seq = 2;
        record.object_key = ravel_commit::keys::reconstruct_data_key(&record).expect("data key");
        let data = read_object(&store, &seg.data_object_key).await;
        overwrite(&store, &record.object_key, data.to_vec()).await;
        overwrite(&store, &key, record.encode_to_vec()).await;
        let response = service
            .run_local(pinned_over_window(tenant_hash, &seg, envelope(&seg)))
            .await
            .expect("local run");
        assert_local_fallback(&response, "record body names another commit");
        assert!(
            response.status_message.contains("addresses"),
            "{}",
            response.status_message
        );
    }

    /// An identity whose content hash differs from the record's only past the
    /// 8 bytes a key embeds is still refused: the full 32 bytes are compared.
    #[tokio::test]
    async fn pinned_l0_with_content_hash_tail_mismatch_falls_back_locally() {
        let (_store, tenant_hash, seg, service) = pinned_l0("l0-hash-tail").await;
        let mut request = pinned_over_window(tenant_hash, &seg, envelope(&seg));
        let Some(pb::fetch_request::Scope::Pinned(pinned)) = request.scope.as_mut() else {
            panic!("pinned scope");
        };
        pinned.segments[0].content_hash[31] ^= 0x01;
        let response = service.run_local(request).await.expect("local run");
        assert_local_fallback(&response, "content_hash tail differs");
        assert!(
            response.status_message.contains("content_hash"),
            "{}",
            response.status_message
        );
    }

    /// An identity whose object size disagrees with the record is refused.
    #[tokio::test]
    async fn pinned_l0_with_object_size_mismatch_falls_back_locally() {
        let (_store, tenant_hash, seg, service) = pinned_l0("l0-size").await;
        let mut request = pinned_over_window(tenant_hash, &seg, envelope(&seg));
        let Some(pb::fetch_request::Scope::Pinned(pinned)) = request.scope.as_mut() else {
            panic!("pinned scope");
        };
        pinned.segments[0].object_size += 1;
        let response = service.run_local(request).await.expect("local run");
        assert_local_fallback(&response, "object_size differs");
        assert!(
            response.status_message.contains("object_size"),
            "{}",
            response.status_message
        );
    }

    /// Publish one L0 segment, compact its bucket into one L1 part, and return
    /// the service, the L1 ref the catalog resolves, and its compaction record
    /// key.
    async fn pinned_l1(
        name: &str,
    ) -> (
        Arc<dyn ObjectStoreBackend>,
        TenantHash,
        ravel_catalog::SegmentRef,
        String,
        FragmentService,
    ) {
        use ravel_maintain::{Bucket, CompactionOutcome, CompactorConfig, compact_bucket};
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = ravel_types::TenantId::new(name.to_string());
        publish_metric(store.as_ref(), &tenant, HOUR_NS).await;
        let now = 4 * HOUR_NS;
        let config = CompactorConfig {
            min_compaction_inputs: 1,
            compactor_writer_id: uuid::Uuid::from_u128(9_000),
            ..CompactorConfig::default()
        };
        let bucket = Bucket::new(tenant.hash(), Signal::Metrics, 0, 0);
        let outcome = compact_bucket(
            store.as_ref(),
            &ravel_maintain::FixedClock::new(now),
            &config,
            &bucket,
        )
        .await
        .expect("compact");
        assert!(
            matches!(outcome, CompactionOutcome::Compacted { parts: 1, .. }),
            "{outcome:?}"
        );
        let seg = only_segment(&store, tenant.hash(), now).await;
        let ravel_catalog::SegmentLevel::L1 { input_set_hash, .. } = &seg.level else {
            panic!("the compacted bucket resolves to its L1 part, got {seg:?}");
        };
        let record_key = ravel_commit::keys::compaction_record_key(
            &tenant.hash(),
            Signal::Metrics,
            0,
            0,
            &hex::encode(&input_set_hash[..8]),
        )
        .expect("compaction record key");
        let service = pinned_service(store.clone(), now);
        (store, tenant.hash(), seg, record_key, service)
    }

    /// The L1 happy path: a pinned part resolves through its compaction record
    /// and returns the compacted series.
    #[tokio::test]
    async fn pinned_l1_resolves_through_its_compaction_record() {
        let (store, tenant_hash, seg, _key, service) = pinned_l1("l1-happy").await;
        assert_worker_ref_is_the_catalogs(&store, tenant_hash, &seg).await;
        let response = service
            .run_local(pinned_over_window(tenant_hash, &seg, envelope(&seg)))
            .await
            .expect("local run");
        assert_eq!(
            response.status,
            pb::status::Code::Ok,
            "{}",
            response.status_message
        );
        assert_eq!(response.series_returned, 1);
    }

    /// A pinned part whose compaction record (and any rewrite record) is absent
    /// falls back locally.
    #[tokio::test]
    async fn pinned_l1_with_missing_compaction_record_falls_back_locally() {
        let (store, tenant_hash, seg, key, service) = pinned_l1("l1-missing").await;
        store.delete(&key).await.expect("delete compaction record");
        let response = service
            .run_local(pinned_over_window(tenant_hash, &seg, envelope(&seg)))
            .await
            .expect("local run");
        assert_local_fallback(&response, "missing compaction record");
        assert!(
            response.status_message.contains("not found"),
            "{}",
            response.status_message
        );
    }

    /// Rewrite one field of the pinned L1 identity and assert the fragment falls
    /// back locally with a message naming `field`.
    async fn assert_l1_identity_refused(
        name: &str,
        field: &str,
        perturb: impl FnOnce(&mut pb::SegmentIdentity),
    ) {
        let (_store, tenant_hash, seg, _key, service) = pinned_l1(name).await;
        let mut request = pinned_over_window(tenant_hash, &seg, envelope(&seg));
        let Some(pb::fetch_request::Scope::Pinned(pinned)) = request.scope.as_mut() else {
            panic!("pinned scope");
        };
        perturb(&mut pinned.segments[0]);
        let response = service.run_local(request).await.expect("local run");
        assert_local_fallback(&response, field);
        assert!(
            response.status_message.contains(field),
            "{field}: {}",
            response.status_message
        );
    }

    /// An `input_set_hash` differing from the record's past the 8 bytes the key
    /// embeds addresses the same record and is refused on the full comparison.
    #[tokio::test]
    async fn pinned_l1_with_input_set_hash_tail_mismatch_falls_back_locally() {
        assert_l1_identity_refused("l1-input-set", "input_set_hash", |id| {
            id.input_set_hash[31] ^= 0x01;
        })
        .await;
    }

    /// A part `content_hash` differing from the part's own past the key's 8
    /// bytes is refused.
    #[tokio::test]
    async fn pinned_l1_with_content_hash_tail_mismatch_falls_back_locally() {
        assert_l1_identity_refused("l1-hash-tail", "content_hash", |id| {
            id.content_hash[31] ^= 0x01;
        })
        .await;
    }

    /// A part `object_size` disagreeing with the record's part is refused.
    #[tokio::test]
    async fn pinned_l1_with_object_size_mismatch_falls_back_locally() {
        assert_l1_identity_refused("l1-size", "object_size", |id| {
            id.object_size += 1;
        })
        .await;
    }

    /// A `part_index` the compaction record does not carry is refused.
    #[tokio::test]
    async fn pinned_l1_with_unknown_part_index_falls_back_locally() {
        assert_l1_identity_refused("l1-part", "part_index", |id| {
            id.part_index = 7;
        })
        .await;
    }

    // ---- ADR-0071 amendment decision 1: the dedicated TLS fragment listener ----
    //
    // Operator-provisioned test PEM material, generated offline (EC P-256). The
    // fragment certificate carries a `ravel-fragment` dNSName SAN, the one fixed
    // name a coordinator verifies against, and both the serverAuth and clientAuth
    // extended key usages: the listener now requires a client certificate from
    // the same pinned CA (issue #1690), and one process is both the worker that
    // serves fragments and the coordinator that dials them, so a single key pair
    // has to satisfy both roles. `TEST_FRAGMENT_CA_PEM` signed it, and
    // `TEST_FRAGMENT_OTHER_CA_PEM` is an unrelated CA used to prove a cert that
    // does not chain to the pinned CA is refused at the TLS layer. Ravel mints no
    // certificates; these stand in for what an operator provisions.
    const TEST_FRAGMENT_CA_PEM: &str = "-----BEGIN CERTIFICATE-----
MIIBiDCCAS6gAwIBAgIURqm7z2RSSm9YMcJrjixkBTS6iSAwCgYIKoZIzj0EAwIw
ITEfMB0GA1UEAwwWcmF2ZWwtZnJhZ21lbnQtdGVzdC1jYTAgFw0yNjA5MTkyMTIx
MzVaGA8yMTI2MDgyNjIxMjEzNVowITEfMB0GA1UEAwwWcmF2ZWwtZnJhZ21lbnQt
dGVzdC1jYTBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABOynQpfkkGc1dJv+181e
8I9uvBML0AvXJo95Z4dxje72IOA/Hhh4cpQ0EQfogGW4LtnbWS7NgilX1+RpC6gG
CVajQjBAMA8GA1UdEwEB/wQFMAMBAf8wDgYDVR0PAQH/BAQDAgEGMB0GA1UdDgQW
BBT7C6f70yaChMoXGTIBoZSw+8p3TTAKBggqhkjOPQQDAgNIADBFAiBXCp1E6E6i
I3VH8wGfxQxywXkuQ86dVH5Z7FpTA9udVAIhAJT+wKFJo9hWpeKKbEmbtuuwfaok
5axPjJ9kiO1C6ZIu
-----END CERTIFICATE-----
";
    const TEST_FRAGMENT_SERVER_CERT_PEM: &str = "-----BEGIN CERTIFICATE-----
MIIB2jCCAYCgAwIBAgIUX3yTIiYvkWMVICeYkAoWQ/cpCEYwCgYIKoZIzj0EAwIw
ITEfMB0GA1UEAwwWcmF2ZWwtZnJhZ21lbnQtdGVzdC1jYTAgFw0yNjA5MTkyMTIx
MzVaGA8yMTI2MDgyNjIxMjEzNVowGTEXMBUGA1UEAwwOcmF2ZWwtZnJhZ21lbnQw
WTATBgcqhkjOPQIBBggqhkjOPQMBBwNCAAQHF0p+BdFVa6wOH4/e9vBYV2a3We8/
+XoQmKdUGN8vOrlnREuOj4pqI54CjnYZ1OLRQF3JRynJ5y/yWL+i3rFEo4GbMIGY
MAwGA1UdEwEB/wQCMAAwDgYDVR0PAQH/BAQDAgWgMB0GA1UdJQQWMBQGCCsGAQUF
BwMBBggrBgEFBQcDAjAZBgNVHREEEjAQgg5yYXZlbC1mcmFnbWVudDAdBgNVHQ4E
FgQUfJC6GQoihnxgaXOnWiJBAfwInPwwHwYDVR0jBBgwFoAU+wun+9MmgoTKFxky
AaGUsPvKd00wCgYIKoZIzj0EAwIDSAAwRQIgbEMg/jES94eo3dxOwEiM1FiHhY1v
hzdk6C9qmCCckI4CIQC/2tvVzC1VvE9eO0Y9eN2GDp63hSc+5YvKnvFm8P6I6Q==
-----END CERTIFICATE-----
";
    const TEST_FRAGMENT_SERVER_KEY_PEM: &str = "-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgonxTB6rEt10ZCoQ+
L1ACQVzux8AvoQAB2A9c890hWPmhRANCAAQHF0p+BdFVa6wOH4/e9vBYV2a3We8/
+XoQmKdUGN8vOrlnREuOj4pqI54CjnYZ1OLRQF3JRynJ5y/yWL+i3rFE
-----END PRIVATE KEY-----
";
    const TEST_FRAGMENT_OTHER_CA_PEM: &str = "-----BEGIN CERTIFICATE-----
MIIBrDCCAVGgAwIBAgIULqSB2f/Xm0w0CMNBVGjjXWDp0fowCgYIKoZIzj0EAwIw
IjEgMB4GA1UEAwwXcmF2ZWwtZnJhZ21lbnQtb3RoZXItY2EwIBcNMjYwODE1MDQ0
MzA5WhgPMjEyNjA3MjIwNDQzMDlaMCIxIDAeBgNVBAMMF3JhdmVsLWZyYWdtZW50
LW90aGVyLWNhMFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAEEWMJQ2Erg2dYe+8q
3g2VkkzeTjAU5MCI4lIvrxTnk2JJK0EnF7UyrFtaNc8WY60+8QXNZMtOdZGUKtqG
C7xceaNjMGEwHQYDVR0OBBYEFEwWujPqBV9auGmo0WLYbhyZ1qqVMB8GA1UdIwQY
MBaAFEwWujPqBV9auGmo0WLYbhyZ1qqVMA8GA1UdEwEB/wQFMAMBAf8wDgYDVR0P
AQH/BAQDAgEGMAoGCCqGSM49BAMCA0kAMEYCIQDzu2Xnqcrx1lAxDXuPSTlKQVvV
iFSzkVWOOnkdu5oasgIhAJFMWNwX8xQfZBeOpm6+wokjn/GMaPeQCes2yQ3Zcyir
-----END CERTIFICATE-----
";

    /// The coordinator-side TLS configuration over the test material, exactly
    /// what [`fragment_client_tls`] builds from a configured listener.
    fn test_client_tls() -> tonic::transport::ClientTlsConfig {
        let _ = rustls::crypto::ring::default_provider().install_default();
        fragment_client_tls(&crate::config::FragmentListenerSettings {
            addr: "127.0.0.1:0".parse().expect("addr"),
            tls_cert_pem: TEST_FRAGMENT_SERVER_CERT_PEM.as_bytes().to_vec(),
            tls_key_pem: TEST_FRAGMENT_SERVER_KEY_PEM.as_bytes().to_vec(),
            tls_ca_pem: TEST_FRAGMENT_CA_PEM.as_bytes().to_vec(),
        })
    }

    /// A server builder terminating mutual TLS with the test material, as
    /// `lib.rs` configures the dedicated fragment listener (issue #1690).
    fn tls_server_builder() -> tonic::transport::Server {
        // The unit tests do not call `start()`, which installs the provider in a
        // real process; install it here too (idempotent, `Err` when already set).
        let _ = rustls::crypto::ring::default_provider().install_default();
        let identity = tonic::transport::Identity::from_pem(
            TEST_FRAGMENT_SERVER_CERT_PEM,
            TEST_FRAGMENT_SERVER_KEY_PEM,
        );
        let tls = tonic::transport::ServerTlsConfig::new()
            .identity(identity)
            .client_ca_root(tonic::transport::Certificate::from_pem(
                TEST_FRAGMENT_CA_PEM,
            ));
        tonic::transport::Server::builder()
            .tls_config(tls)
            .expect("server TLS config")
    }

    /// Stand up a real TLS-terminating fragment listener over `service` (mounted
    /// with the `DedicatedFragment` role, exactly as `lib.rs` mounts it) on an
    /// ephemeral loopback port. Returns the bound address and a shutdown handle;
    /// dropping the handle without sending stops the task at test end.
    async fn spawn_tls_fragment_listener(
        service: FragmentService,
    ) -> (std::net::SocketAddr, tokio::sync::oneshot::Sender<()>) {
        let server = tls_server_builder().add_service(
            service
                .with_role(FragmentListenerRole::DedicatedFragment)
                .into_server(),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback");
        let addr = listener.local_addr().expect("local addr");
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        tokio::spawn(async move {
            server
                .serve_with_incoming_shutdown(
                    tonic::transport::server::TcpIncoming::from(listener),
                    async {
                        let _ = rx.await;
                    },
                )
                .await
                .expect("fragment listener serves");
        });
        (addr, tx)
    }

    /// Dial `addr` over TLS with `ca_pem` pinned and `server_name` expected,
    /// presenting the process's own fragment certificate as client identity,
    /// mirroring the coordinator's outbound fragment dial. Eagerly connects, so
    /// a CA or server-name mismatch surfaces here as the TLS handshake failure.
    async fn dial_fragment_tls(
        addr: std::net::SocketAddr,
        ca_pem: &str,
        server_name: &str,
    ) -> Result<Channel, tonic::transport::Error> {
        let tls = tonic::transport::ClientTlsConfig::new()
            .ca_certificate(tonic::transport::Certificate::from_pem(ca_pem))
            .identity(tonic::transport::Identity::from_pem(
                TEST_FRAGMENT_SERVER_CERT_PEM,
                TEST_FRAGMENT_SERVER_KEY_PEM,
            ))
            .domain_name(server_name);
        dial_fragment_tls_with(addr, tls).await
    }

    /// The same dial with no client identity: the pinned CA is trusted for the
    /// server direction, and nothing is offered in the client direction. This
    /// is what a peer that verified the worker but holds no certificate of its
    /// own looks like on the wire.
    async fn dial_fragment_tls_without_client_cert(
        addr: std::net::SocketAddr,
        ca_pem: &str,
        server_name: &str,
    ) -> Result<Channel, tonic::transport::Error> {
        let tls = tonic::transport::ClientTlsConfig::new()
            .ca_certificate(tonic::transport::Certificate::from_pem(ca_pem))
            .domain_name(server_name);
        dial_fragment_tls_with(addr, tls).await
    }

    async fn dial_fragment_tls_with(
        addr: std::net::SocketAddr,
        tls: tonic::transport::ClientTlsConfig,
    ) -> Result<Channel, tonic::transport::Error> {
        Channel::from_shared(format!("https://{addr}"))
            .expect("valid uri")
            .connect_timeout(REMOTE_CONNECT_TIMEOUT)
            .tls_config(tls)
            .expect("client TLS config")
            .connect()
            .await
    }

    /// Collect and decode a `SeriesFetch` response stream into a `SliceResponse`.
    async fn collect_fetch(
        response: tonic::Response<tonic::Streaming<pb::FetchResponse>>,
    ) -> SliceResponse {
        let mut frames = Vec::new();
        let mut stream = response.into_inner();
        while let Some(frame) = stream.message().await.expect("stream frame") {
            frames.push(frame);
        }
        decode_slice_frames(frames).expect("frames decode")
    }

    /// End to end over a REAL TLS channel: a dedicated fragment listener with
    /// operator test certificates, dialed with the correct CA and the fixed
    /// `ravel-fragment` server name, serves a `Pinned` fetch carrying a REAL
    /// minted capability and returns the pinned segment's data. This is the
    /// happy path of ADR-0071 amendment decision 1 tests deliverable 2.
    #[tokio::test]
    async fn dedicated_tls_listener_serves_pinned_with_real_capability() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = ravel_types::TenantId::new("tls-tenant".to_string());
        publish_metric(store.as_ref(), &tenant, HOUR_NS).await;
        let now = 4 * HOUR_NS;
        let seg = only_segment(&store, tenant.hash(), now).await;
        let service = pinned_service(store, now);
        let (addr, _shutdown) = spawn_tls_fragment_listener(service).await;

        let channel = dial_fragment_tls(addr, TEST_FRAGMENT_CA_PEM, FRAGMENT_TLS_SERVER_NAME)
            .await
            .expect("TLS dial with the correct CA and server name connects");

        let envelope = TimeRange {
            start_ns: seg.min_event_ts_ns,
            end_ns: seg.max_event_ts_ns,
        };
        let mut request = pinned_over_window(tenant.hash(), &seg, envelope);
        let query_id = [0x5A; 16];
        request.query_id = query_id.to_vec();
        // A real capability, minted exactly as `RoutingSliceFetcher` would.
        request.fragment_capability = mint(
            &TEST_KEY,
            tenant.hash().0,
            metrics_signal(),
            query_id,
            now + HOUR_NS,
        );

        let mut client = SeriesFetchClient::new(channel);
        let response = client
            .fetch(request)
            .await
            .expect("a valid Pinned fetch over the TLS channel succeeds");
        let decoded = collect_fetch(response).await;
        assert_eq!(decoded.status, pb::status::Code::Ok);
        assert_eq!(
            decoded.series_returned, 1,
            "the pinned segment was served through the real TLS channel"
        );
    }

    /// The TLS layer refuses a coordinator that pins the WRONG CA (the worker's
    /// certificate does not chain to it) and one that expects the WRONG server
    /// name (the certificate's SAN is `ravel-fragment`). Both fail at the
    /// handshake, before any capability is inspected (ADR-0071 amendment decision
    /// 1 tests deliverable 3).
    #[tokio::test]
    async fn dedicated_tls_listener_rejects_wrong_ca_and_wrong_server_name() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let service = pinned_service(store, 4 * HOUR_NS);
        let (addr, _shutdown) = spawn_tls_fragment_listener(service).await;

        let wrong_ca =
            dial_fragment_tls(addr, TEST_FRAGMENT_OTHER_CA_PEM, FRAGMENT_TLS_SERVER_NAME)
                .await
                .map(|_| ());
        assert!(
            wrong_ca.is_err(),
            "a worker certificate that does not chain to the pinned CA must be refused at TLS"
        );

        let wrong_name = dial_fragment_tls(addr, TEST_FRAGMENT_CA_PEM, "not-ravel-fragment")
            .await
            .map(|_| ());
        assert!(
            wrong_name.is_err(),
            "a server-name mismatch must be refused at the TLS layer"
        );
    }

    /// Issue #1690: the dedicated fragment listener requires a client
    /// certificate from the pinned `--fragment-tls-ca`. A peer that presents
    /// none is refused by the transport even when it carries a REAL, currently
    /// valid capability for the segment it asks for, and the SAME request
    /// succeeds over a channel presenting the coordinator identity. The
    /// capability is held constant across the two halves, so what differs is
    /// the client certificate and nothing else.
    ///
    /// The refusal may land on `connect()` or on the first RPC: under TLS 1.3
    /// the client finishes its side of the handshake before the server has
    /// verified the certificate it did not receive, so the alert arrives on the
    /// next flight. Either point is the transport refusing; what the assertion
    /// pins is that the request never reaches the capability check, which the
    /// succeeding half proves would otherwise have admitted it.
    #[tokio::test]
    async fn dedicated_tls_listener_refuses_a_client_with_no_certificate() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = ravel_types::TenantId::new("mtls-tenant".to_string());
        publish_metric(store.as_ref(), &tenant, HOUR_NS).await;
        let now = 4 * HOUR_NS;
        let seg = only_segment(&store, tenant.hash(), now).await;
        let service = pinned_service(store, now);
        let (addr, _shutdown) = spawn_tls_fragment_listener(service).await;

        let envelope = TimeRange {
            start_ns: seg.min_event_ts_ns,
            end_ns: seg.max_event_ts_ns,
        };
        let query_id = [0x7C; 16];
        let capability = mint(
            &TEST_KEY,
            tenant.hash().0,
            metrics_signal(),
            query_id,
            now + HOUR_NS,
        );
        let request = || {
            let mut request = pinned_over_window(tenant.hash(), &seg, envelope);
            request.query_id = query_id.to_vec();
            request.fragment_capability = capability.clone();
            request
        };

        let anonymous = dial_fragment_tls_without_client_cert(
            addr,
            TEST_FRAGMENT_CA_PEM,
            FRAGMENT_TLS_SERVER_NAME,
        )
        .await;
        match anonymous {
            Err(_) => {}
            Ok(channel) => {
                let status = SeriesFetchClient::new(channel)
                    .fetch(request())
                    .await
                    .expect_err(
                        "a client presenting no certificate must not be served, even with a \
                         valid capability",
                    );
                let detail = format!("{status:?}");
                assert!(
                    detail.contains("CertificateRequired"),
                    "the refusal is the TLS layer's own alert for a missing client \
                     certificate, not a capability rejection (which would be a typed \
                     PermissionDenied status): {detail}"
                );
                assert_ne!(
                    status.code(),
                    tonic::Code::PermissionDenied,
                    "the request must not reach the capability check at all: {detail}"
                );
            }
        }

        // The control: the same capability, over a channel that presents the
        // coordinator's certificate, is served.
        let authenticated = dial_fragment_tls(addr, TEST_FRAGMENT_CA_PEM, FRAGMENT_TLS_SERVER_NAME)
            .await
            .expect("a client presenting the coordinator identity completes the handshake");
        let response = SeriesFetchClient::new(authenticated)
            .fetch(request())
            .await
            .expect("the same request with a client certificate succeeds");
        let decoded = collect_fetch(response).await;
        assert_eq!(decoded.status, pb::status::Code::Ok);
        assert_eq!(
            decoded.series_returned, 1,
            "the capability was accepted once the client certificate was present"
        );
    }

    /// A `Resolve` (federation) request reaching the dedicated fragment listener
    /// is rejected with a typed `PermissionDenied`, before the resolver runs: the
    /// dedicated listener carries `Pinned` traffic only (ADR-0071 amendment
    /// decision 1 tests deliverable 4). Exercised in-process against the same
    /// role the TLS listener mounts, so the assertion is deterministic.
    #[tokio::test]
    async fn dedicated_listener_rejects_resolve_with_typed_error() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let service = federation_service(store, &[("operator-cred", "some-tenant")], 4 * HOUR_NS)
            .with_role(FragmentListenerRole::DedicatedFragment);
        let mut req = tonic::Request::new(resolve_request(TenantHash([9u8; 16]), 4 * HOUR_NS));
        req.metadata_mut()
            .insert("authorization", "Bearer operator-cred".parse().unwrap());
        let err = service
            .fetch(req)
            .await
            .err()
            .expect("Resolve is rejected on the dedicated fragment listener");
        assert_eq!(err.code(), tonic::Code::PermissionDenied);
        assert!(
            err.message().contains("dedicated fragment listener"),
            "the rejection names the surface: {}",
            err.message()
        );
    }

    /// The public gRPC listener (mounted `PublicFederation`) refuses a `Pinned` fetch with a typed
    /// `PermissionDenied`, whether or not it carries a valid capability: the scope
    /// is rejected before the capability is inspected (ADR-0071 amendment decision
    /// 1 tests deliverable 5).
    ///
    /// The `SeriesFetch` service is still registered on the public listener (it
    /// serves `Resolve`), so a `Pinned` request reaches this handler and receives
    /// a handler-level status; it is NOT a gRPC "unimplemented service".
    #[tokio::test]
    async fn public_listener_rejects_pinned_even_with_valid_capability() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = ravel_types::TenantId::new("pub-tenant".to_string());
        let now = 4 * HOUR_NS;
        let service = pinned_service(store, now).with_role(FragmentListenerRole::PublicFederation);
        let query_id = [0x33; 16];
        let mut request = pinned_request(tenant.hash().0, &[0]);
        request.query_id = query_id.to_vec();
        // A VALID capability: the point is it is refused on scope grounds anyway.
        request.fragment_capability = mint(
            &TEST_KEY,
            tenant.hash().0,
            metrics_signal(),
            query_id,
            now + HOUR_NS,
        );
        let err = service
            .fetch(tonic::Request::new(request))
            .await
            .err()
            .expect("Pinned is rejected on the public listener");
        assert_eq!(err.code(), tonic::Code::PermissionDenied);
        assert!(
            err.message().contains("public gRPC listener"),
            "the rejection names the surface: {}",
            err.message()
        );
    }

    // ---- issue #1687 part B: bounded slice decoding ------------------------

    /// Roughly nine wire KiB per flooded frame: enough that a handful of them
    /// fill the HTTP/2 stream window, so a coordinator that stops reading
    /// stops the producer within a small, assertable overrun rather than
    /// letting it run to completion inside the window.
    const FLOOD_SAMPLES_PER_FRAME: usize = 1024;

    /// A `SeriesFetch` server that streams `total` large series frames and then
    /// a terminal OK summary, counting every message it actually produces.
    ///
    /// The count is the whole point: a coordinator that stops pulling at its cap
    /// leaves this well below `total + 1`, and one that drains the stream before
    /// checking anything drives it to exactly `total + 1`. The stream is built
    /// with `unfold`, so a message is constructed only when the transport asks
    /// for one.
    struct FrameFlood {
        total: usize,
        produced: Arc<std::sync::atomic::AtomicUsize>,
    }

    fn flood_series_frame(index: usize) -> pb::FetchResponse {
        let mut series_id = [0u8; 16];
        series_id[..8].copy_from_slice(&(index as u64).to_be_bytes());
        pb::FetchResponse {
            frame: Some(pb::fetch_response::Frame::Series(pb::SeriesFrame {
                temporality: pb::Temporality::Cumulative as i32,
                series_id: series_id.to_vec(),
                labels: vec![pb::Label {
                    name: "__name__".to_string(),
                    value: "flood".to_string(),
                }],
                runs: vec![pb::Run {
                    ts_delta: vec![1i64; FLOOD_SAMPLES_PER_FRAME],
                    value_bits: vec![1u64; FLOOD_SAMPLES_PER_FRAME],
                    ..Default::default()
                }],
            })),
        }
    }

    fn flood_summary() -> pb::FetchResponse {
        pb::FetchResponse {
            frame: Some(pb::fetch_response::Frame::Summary(pb::Summary {
                status: Some(pb::Status {
                    code: pb::status::Code::Ok as i32,
                    message: String::new(),
                }),
                ..Default::default()
            })),
        }
    }

    #[tonic::async_trait]
    impl SeriesFetch for FrameFlood {
        type FetchStream = FragmentStream;

        async fn fetch(
            &self,
            _request: tonic::Request<pb::FetchRequest>,
        ) -> Result<tonic::Response<Self::FetchStream>, tonic::Status> {
            let total = self.total;
            let produced = Arc::clone(&self.produced);
            let stream = futures::stream::unfold(0usize, move |i| {
                let produced = Arc::clone(&produced);
                async move {
                    if i > total {
                        return None;
                    }
                    produced.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let frame = if i == total {
                        flood_summary()
                    } else {
                        flood_series_frame(i)
                    };
                    Some((Ok(frame), i + 1))
                }
            });
            Ok(tonic::Response::new(Box::pin(stream)))
        }
    }

    /// Stand up a [`FrameFlood`] on an ephemeral TLS loopback port.
    /// Returns its `host:port`, the produced-message counter, and a shutdown
    /// handle whose drop stops the task at test end.
    async fn spawn_frame_flood(
        total: usize,
    ) -> (
        String,
        Arc<std::sync::atomic::AtomicUsize>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        spawn_frame_flood_on(tls_server_builder(), total).await
    }

    /// [`spawn_frame_flood`] in plaintext, as a federation peer's public gRPC
    /// listener is dialed when its `--remote-cluster` spec opts out of TLS.
    async fn spawn_plaintext_frame_flood(
        total: usize,
    ) -> (
        String,
        Arc<std::sync::atomic::AtomicUsize>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        spawn_frame_flood_on(tonic::transport::Server::builder(), total).await
    }

    async fn spawn_frame_flood_on(
        mut builder: tonic::transport::Server,
        total: usize,
    ) -> (
        String,
        Arc<std::sync::atomic::AtomicUsize>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let produced = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let server = builder.add_service(SeriesFetchServer::new(FrameFlood {
            total,
            produced: Arc::clone(&produced),
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback");
        let addr = listener.local_addr().expect("local addr");
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        tokio::spawn(async move {
            let _ = server
                .serve_with_incoming_shutdown(
                    tonic::transport::server::TcpIncoming::from(listener),
                    async {
                        let _ = rx.await;
                    },
                )
                .await;
        });
        (addr.to_string(), produced, tx)
    }

    /// A coordinator whose only live worker is `endpoint`, so every slice ranks
    /// that endpoint first and has no second remote owner to re-dispatch to: a
    /// terminal error from the first attempt is the fetch's result.
    fn fetcher_against(
        endpoint: &str,
        engine: ravel_query::EngineConfig,
        metrics: Arc<FragmentMetrics>,
    ) -> RoutingSliceFetcher {
        let self_cell = Arc::new(OnceLock::new());
        self_cell
            .set(uuid::Uuid::from_u128(1))
            .expect("set self id");
        let live = Arc::new(RwLock::new(Arc::new(vec![QueryWorkerRecord {
            process_id: uuid::Uuid::from_u128(2).to_string(),
            fragment_endpoint: endpoint.to_string(),
            protocol_version: codec::PROTOCOL_VERSION,
            started_unix_ns: 0,
        }])));
        RoutingSliceFetcher::new(
            self_cell,
            live,
            test_keys(),
            test_service(metrics.clone()).with_engine_config(engine),
            metrics,
            test_client_tls(),
        )
    }

    /// Issue #1687 part B, the acceptance test: a remote that streams far more
    /// frames than the coordinator's per-slice frame cap is refused AT the cap,
    /// and the coordinator never holds the slice.
    ///
    /// `max_bytes_scanned` is deliberately left at the `EngineConfig` default,
    /// so the byte cap in force is the absolute derived ceiling. The frame cap
    /// is lowered to 64 frames, about 576 wire KiB, so it is the cap this
    /// stream reaches. Two wrong implementations are ruled out, each by a
    /// different assertion:
    ///
    /// * A decoder that enforces the byte cap but NOT the frame cap runs on
    ///   past 64 frames and reaches the terminal summary: the whole flood is
    ///   `TOTAL` frames of 1024 narrowest samples, about 185 MB of wire bytes,
    ///   which is under [`codec::MAX_SLICE_RESPONSE_BYTES`], so the byte
    ///   ceiling never fires on this stream at all. The typed-variant
    ///   assertion and the produced-count assertion fail.
    /// * A decoder that enforces BOTH caps but only after draining the stream
    ///   returns the same error, so the error assertions pass, but it pulls
    ///   every message: `produced` reaches `TOTAL + 1`. The produced-count
    ///   assertion fails.
    ///
    /// The overrun allowance is HTTP/2 flow control, not slack in the claim: a
    /// producer may fill the stream window ahead of the reader, and the window
    /// holds only a few frames of this size. What is asserted is that the
    /// producer stopped near the cap, which is what "without buffering the
    /// slice" means on a real stream.
    #[tokio::test]
    async fn remote_fetch_stops_pulling_at_the_frame_cap_without_buffering_the_slice() {
        const CAP: usize = 64;
        // Far more than the transport can buffer ahead, and 300x the cap: the
        // produced count then distinguishes "stopped near the cap" from
        // "stopped when the stream ended" by two orders of magnitude, not by a
        // margin that could be flow-control luck. Frames are generated lazily,
        // so a large TOTAL costs nothing unless something actually pulls them.
        const TOTAL: usize = 20_000;
        /// The measured overrun past the cap is about 170 frames (the HTTP/2
        /// windows); this is that with room to spare, and it is a constant, not
        /// a fraction of TOTAL.
        const MAX_OVERRUN: usize = 1024;

        assert_eq!(
            RoutingSliceFetcher::new(
                Arc::new(OnceLock::new()),
                Arc::new(RwLock::new(Arc::new(Vec::new()))),
                test_keys(),
                test_service(Arc::new(FragmentMetrics::new())),
                Arc::new(FragmentMetrics::new()),
                test_client_tls(),
            )
            .max_slice_frames,
            codec::MAX_SLICE_RESPONSE_FRAMES,
            "a coordinator built the production way decodes under the constant; \
             the lowered cap below is a test seam, not a different rule"
        );

        let (endpoint, produced, _shutdown) = spawn_frame_flood(TOTAL).await;
        let metrics = Arc::new(FragmentMetrics::new());
        let fetcher = fetcher_against(
            &endpoint,
            ravel_query::EngineConfig::default(),
            metrics.clone(),
        )
        .with_max_slice_frames(CAP);

        let sink = FragmentStatsSink::new();
        let err = with_fragment_stats(sink.clone(), fetcher.fetch(pinned_request([9u8; 16], &[0])))
            .await
            .expect_err("a slice past the frame cap is refused, not decoded");

        // Rules out the byte-cap-only decoder: with an Unlimited byte cap it has
        // nothing to trip on and returns the whole slice.
        match err {
            DistribError::Codec(codec::CodecError::SliceFrameCapExceeded { frames, max }) => {
                assert_eq!(
                    (frames, max),
                    (CAP + 1, CAP),
                    "the refusal names the exact counts and trips on the first \
                     frame past the cap, not later"
                );
            }
            other => panic!("expected a frame-cap refusal, got {other:?}"),
        }

        // Rules out the drain-then-check decoder: that one pulls every message.
        let produced = produced.load(std::sync::atomic::Ordering::Relaxed);
        assert!(
            produced < TOTAL + 1,
            "the coordinator stopped pulling: the remote produced {produced} of \
             {} messages",
            TOTAL + 1
        );
        assert!(
            produced > CAP,
            "the coordinator did read up to its cap before refusing, so the \
             refusal is the cap and not an earlier transport failure \
             (produced {produced})"
        );
        assert!(
            produced <= CAP + 1 + MAX_OVERRUN,
            "the overrun past the cap is the HTTP/2 window, a constant, not a \
             share of the stream: produced {produced} for a cap of {CAP} out of \
             {} available",
            TOTAL + 1
        );

        // The bytes the refused slice made the coordinator hold are reported,
        // not written off as zero because the slice errored.
        let entries = sink.take();
        assert_eq!(entries.len(), 1, "one slice, one fragment entry");
        assert_eq!(entries[0].status, "error");
        assert!(
            entries[0].wire_bytes_consumed > 0,
            "a refused slice reports the wire bytes it consumed"
        );
    }

    /// The byte cap is the other half, and it is the one that binds when a
    /// remote sends few but enormous frames: a slice whose frames outrun the
    /// per-slice wire ceiling is refused naming both byte counts, well before
    /// the frame cap could apply.
    ///
    /// The cap is lowered through the `with_max_slice_bytes` test seam. A real
    /// coordinator enforces [`codec::MAX_SLICE_RESPONSE_BYTES`] whatever it
    /// configured, which the assertion below pins on a production-built
    /// fetcher; driving the whole derived ceiling over a loopback stream would
    /// test the same `push` branch at thousands of times the cost, and
    /// `ravel_query::distrib::codec::slice_cap_tests` drives the real constant
    /// directly.
    #[tokio::test]
    async fn remote_fetch_refuses_a_slice_past_the_byte_cap() {
        const TOTAL: usize = 20_000;
        // Under ~9 KiB per frame, this trips after a handful of frames, so the
        // frame cap (left at the production constant) cannot be what fires.
        const MAX_BYTES: u64 = 32 * 1024;

        let (endpoint, produced, _shutdown) = spawn_frame_flood(TOTAL).await;
        let metrics = Arc::new(FragmentMetrics::new());
        assert_eq!(
            fetcher_against(
                &endpoint,
                ravel_query::EngineConfig {
                    // A store-byte budget far below the wire ceiling does not
                    // become the wire cap: the two count different things.
                    max_bytes_scanned: ravel_query::ByteLimit::Bounded(MAX_BYTES),
                    ..ravel_query::EngineConfig::default()
                },
                metrics.clone(),
            )
            .max_slice_bytes,
            codec::MAX_SLICE_RESPONSE_BYTES,
            "a coordinator built the production way decodes under the constant; \
             the lowered cap below is a test seam, not a different rule"
        );
        let fetcher = fetcher_against(
            &endpoint,
            ravel_query::EngineConfig::default(),
            metrics.clone(),
        )
        .with_max_slice_bytes(MAX_BYTES);

        let err = fetcher
            .fetch(pinned_request([9u8; 16], &[0]))
            .await
            .expect_err("a slice past the byte cap is refused");
        match err {
            DistribError::Codec(codec::CodecError::SliceByteCapExceeded { bytes, max }) => {
                assert_eq!(max, MAX_BYTES, "the cap named is the one in force");
                assert!(
                    bytes > MAX_BYTES,
                    "the refusal names the bytes actually accepted ({bytes})"
                );
            }
            other => panic!("expected a byte-cap refusal, got {other:?}"),
        }
        let produced = produced.load(std::sync::atomic::Ordering::Relaxed);
        assert!(
            produced < TOTAL + 1,
            "the coordinator stopped pulling at the byte cap: the remote \
             produced {produced} of {} messages",
            TOTAL + 1
        );
    }

    /// The cap a STOCK process decodes under: the case nobody configures, which
    /// is where the cap has to hold on its own.
    ///
    /// The config is built the way `lib.rs` builds the process-wide
    /// `EngineConfig`: `max_bytes_scanned` from `LimitsConfig`'s resolved
    /// `query_defaults`, which with no `--limits-file` is
    /// `shipped_query_defaults()`. That resolves to an explicit
    /// `ByteLimit::Unlimited`, so a cap that applied only to an ABSENT setting
    /// would be off here, on every default deployment. It resolves instead to
    /// the fixed ceiling, and `push` refuses on `bytes > byte_cap()` (the
    /// same field, proven firing end to end by the 32 KiB test above).
    #[test]
    fn a_stock_resolved_config_decodes_under_the_absolute_byte_cap() {
        let limits = crate::config::limits::LimitsConfig::default();
        assert_eq!(
            limits.query_defaults.max_bytes_scanned,
            ravel_query::ByteLimit::Unlimited,
            "the shipped query defaults opt out of the store-bytes budget"
        );
        let engine = ravel_query::EngineConfig {
            max_bytes_scanned: limits.query_defaults.max_bytes_scanned,
            ..ravel_query::EngineConfig::default()
        };
        assert_eq!(
            SliceStreamDecoder::new(&engine).byte_cap(),
            codec::MAX_SLICE_RESPONSE_BYTES
        );
        assert!(
            codec::MAX_SLICE_RESPONSE_BYTES
                >= ravel_query::DEFAULT_MAX_SAMPLES as u64 * codec::WIRE_BYTES_PER_SAMPLE_WIDEST,
            "the stock ceiling admits a slice at the stock sample budget"
        );
    }

    /// A slice that stays inside both caps decodes exactly as before: the caps
    /// refuse a flood, they do not change an ordinary slice's result.
    #[tokio::test]
    async fn remote_fetch_below_the_caps_decodes_the_whole_slice() {
        const TOTAL: usize = 32;

        let (endpoint, produced, _shutdown) = spawn_frame_flood(TOTAL).await;
        let metrics = Arc::new(FragmentMetrics::new());
        let fetcher = fetcher_against(
            &endpoint,
            ravel_query::EngineConfig::default(),
            metrics.clone(),
        )
        .with_max_slice_frames(TOTAL + 1);

        let sink = FragmentStatsSink::new();
        let response =
            with_fragment_stats(sink.clone(), fetcher.fetch(pinned_request([9u8; 16], &[0])))
                .await
                .expect("a slice inside both caps decodes");
        assert_eq!(response.status, pb::status::Code::Ok);
        assert_eq!(
            response.scalar.len(),
            TOTAL,
            "every frame below the cap is decoded and kept"
        );
        assert_eq!(
            produced.load(std::sync::atomic::Ordering::Relaxed),
            TOTAL + 1,
            "the whole stream, summary included, was consumed"
        );
        let entries = sink.take();
        assert_eq!(entries[0].status, "ok");
        assert!(
            entries[0].wire_bytes_consumed > 0,
            "wire bytes are reported for a successful slice too"
        );
    }

    /// The federation client is bounded by the same byte cap, taken from the
    /// federating coordinator's own `EngineConfig`. A remote cluster is outside
    /// this operator's control, so this is the only place that bound exists.
    #[tokio::test]
    async fn federation_fetch_refuses_a_slice_past_the_byte_cap() {
        const TOTAL: usize = 20_000;
        const MAX_BYTES: u64 = 32 * 1024;

        let (endpoint, produced, _shutdown) = spawn_plaintext_frame_flood(TOTAL).await;
        let channel = Channel::from_shared(format!("http://{endpoint}"))
            .expect("valid uri")
            .connect_timeout(REMOTE_CONNECT_TIMEOUT)
            .connect()
            .await
            .expect("connect to the flood server");
        let fetcher = FederationSliceFetcher {
            cluster: "remote-a".to_string(),
            channel,
            credential: "token".to_string(),
            engine: ravel_query::EngineConfig::default(),
            max_slice_bytes: codec::MAX_SLICE_RESPONSE_BYTES,
        }
        // A store-byte budget far below the wire ceiling does not become the
        // wire cap; the seam below is what lowers it for this test.
        .with_engine_config(ravel_query::EngineConfig {
            max_bytes_scanned: ravel_query::ByteLimit::Bounded(MAX_BYTES),
            ..ravel_query::EngineConfig::default()
        })
        .with_max_slice_bytes(MAX_BYTES);

        let err = fetcher
            .fetch(pinned_request([9u8; 16], &[0]))
            .await
            .expect_err("a federated slice past the byte cap is refused");
        assert!(
            matches!(
                err,
                DistribError::Codec(codec::CodecError::SliceByteCapExceeded { max, .. })
                    if max == MAX_BYTES
            ),
            "expected a byte-cap refusal naming this coordinator's cap, got {err:?}"
        );
        let produced = produced.load(std::sync::atomic::Ordering::Relaxed);
        assert!(
            produced < TOTAL + 1,
            "the federation client stopped pulling too: the remote produced \
             {produced} of {} messages",
            TOTAL + 1
        );
    }

    // ---- issue #1723: a failed attempt's cost is carried, not discarded ----

    /// What one scripted attempt reports having spent before it gave up. These
    /// are real GET counters on a real accounting snapshot, not a marker value:
    /// the assertions below are exact sums over them.
    #[derive(Clone, Copy)]
    struct Spend {
        get_requests: u64,
        get_bytes: u64,
        raw_f64_pages: u64,
        raw_f64_bytes: u64,
    }

    impl Spend {
        fn snapshot(&self) -> QueryAccountingSnapshot {
            let accounting = ravel_types::accounting::QueryAccounting::new();
            for _ in 0..self.get_requests {
                accounting.record_s3_request(ravel_types::accounting::AccountedOp::Get);
            }
            accounting.add_s3_bytes(ravel_types::accounting::AccountedOp::Get, self.get_bytes);
            accounting.snapshot()
        }

        /// The terminal summary frame a worker emits when it gives up after
        /// spending this much, exactly as `SeriesFetchService` builds one.
        fn summary(&self, code: pb::status::Code) -> pb::FetchResponse {
            pb::FetchResponse {
                frame: Some(pb::fetch_response::Frame::Summary(pb::Summary {
                    accounting: Some(codec::encode_accounting(&self.snapshot())),
                    series_returned: 0,
                    samples_returned: 0,
                    status: Some(pb::Status {
                        code: code as i32,
                        message: if code == pb::status::Code::Ok {
                            String::new()
                        } else {
                            "store returned 503 on the next segment".to_string()
                        },
                    }),
                    raw_f64_pages: self.raw_f64_pages,
                    raw_f64_bytes: self.raw_f64_bytes,
                    slice_report: None,
                })),
            }
        }

        /// The same terminal summary, carrying a status code this build does
        /// not know: what a worker from a newer version sends. The decoder
        /// accepts the frame (and its accounting) and `finish` refuses it
        /// afterwards, which is the shape issue #1723's `finish` salvage
        /// exists for.
        fn summary_with_raw_status(&self, raw_code: i32) -> pb::FetchResponse {
            let mut frame = self.summary(pb::status::Code::Ok);
            if let Some(pb::fetch_response::Frame::Summary(summary)) = frame.frame.as_mut()
                && let Some(status) = summary.status.as_mut()
            {
                status.code = raw_code;
            }
            frame
        }
    }

    /// A `Status.code` past the highest this build's proto defines
    /// (`INTERNAL = 8`), so `codec::decode_status_code` refuses it as
    /// `UnknownStatusCode`.
    const UNKNOWN_STATUS_CODE: i32 = 9;

    /// How a scripted worker ends one attempt: the three ways a re-dispatchable
    /// attempt reaches `try_remote`, and the three that end it terminally.
    #[derive(Clone, Copy, PartialEq)]
    enum Ending {
        /// Terminal summary, clean stream close: the `Unavailable`-summary case.
        Summary,
        /// Terminal summary, then the stream breaks: a transport loss whose
        /// spend is still recoverable from the summary already decoded.
        SummaryThenBreak,
        /// The stream breaks before anything is sent: a transport loss that
        /// reveals nothing about what the worker spent.
        BreakOnly,
        /// Terminal summary, then a frame the decoder refuses: a typed decode
        /// fault that ends the slice after the attempt reported its cost.
        SummaryThenEmptyFrame,
        /// Terminal summary, then enough series frames to pass a lowered byte
        /// cap: a refusal whose attempt already said what it spent.
        SummaryThenFlood,
        /// The wire order a real worker uses, series frames then the terminal
        /// summary, with enough of them to pass a lowered byte cap before the
        /// summary is reached: a refusal that knows nothing about the spend.
        FloodThenSummary,
        /// A terminal summary whose status code this build does not know, then
        /// a clean close. The stream never breaks, so the fault surfaces out of
        /// `SliceStreamDecoder::finish` rather than out of `push`, after the
        /// summary's accounting was already accepted.
        UnknownStatusSummary,
        /// The call is refused `Unauthenticated` before any frame: how a
        /// worker that predates the in-band `TIMEOUT` refuses an expired
        /// capability.
        RefuseUnauthenticated,
    }

    /// The per-slice wire cap the two scripted flood endings are refused under,
    /// lowered through the `with_max_slice_bytes` test seam. A scripted summary
    /// frame is a couple of hundred bytes, so this accepts one comfortably and
    /// refuses on the first series frame after it.
    const CAP_UNDER_TEST: u64 = 4 * 1024;

    /// Enough [`flood_series_frame`]s to pass the cap. One frame is already
    /// several times [`CAP_UNDER_TEST`]; the rest only prove the decoder stops
    /// rather than drains.
    const FLOOD_FRAMES: usize = 4;

    /// A `SeriesFetch` worker that answers every request with one scripted
    /// [`Spend`] and [`Ending`], counting the attempts it served so a test can
    /// prove each worker was dispatched to exactly once.
    struct ScriptedWorker {
        spend: Spend,
        code: pb::status::Code,
        ending: Ending,
        attempts: Arc<AtomicU64>,
    }

    #[tonic::async_trait]
    impl SeriesFetch for ScriptedWorker {
        type FetchStream = FragmentStream;

        async fn fetch(
            &self,
            _request: tonic::Request<pb::FetchRequest>,
        ) -> Result<tonic::Response<Self::FetchStream>, tonic::Status> {
            self.attempts.fetch_add(1, Ordering::Relaxed);
            if self.ending == Ending::RefuseUnauthenticated {
                return Err(tonic::Status::unauthenticated(
                    "fragment capability rejected: expired",
                ));
            }
            let summary = || Ok(self.spend.summary(self.code));
            let broke = || Err(tonic::Status::unavailable("worker went away mid-stream"));
            let flood = || (0..FLOOD_FRAMES).map(|i| Ok(flood_series_frame(i)));
            let items: Vec<Result<pb::FetchResponse, tonic::Status>> = match self.ending {
                Ending::Summary => vec![summary()],
                Ending::SummaryThenBreak => vec![summary(), broke()],
                Ending::BreakOnly => vec![broke()],
                Ending::SummaryThenEmptyFrame => {
                    vec![summary(), Ok(pb::FetchResponse { frame: None })]
                }
                Ending::SummaryThenFlood => std::iter::once(summary()).chain(flood()).collect(),
                Ending::FloodThenSummary => flood().chain(std::iter::once(summary())).collect(),
                Ending::UnknownStatusSummary => {
                    vec![Ok(self.spend.summary_with_raw_status(UNKNOWN_STATUS_CODE))]
                }
                Ending::RefuseUnauthenticated => Vec::new(),
            };
            Ok(tonic::Response::new(Box::pin(futures::stream::iter(items))))
        }
    }

    /// Stand up a [`ScriptedWorker`] on an ephemeral TLS loopback port.
    /// Returns its `host:port`, its attempt counter, and a shutdown handle whose
    /// drop stops the task at test end.
    async fn spawn_scripted(
        spend: Spend,
        code: pb::status::Code,
        ending: Ending,
    ) -> (String, Arc<AtomicU64>, tokio::sync::oneshot::Sender<()>) {
        let attempts = Arc::new(AtomicU64::new(0));
        let server = tls_server_builder().add_service(SeriesFetchServer::new(ScriptedWorker {
            spend,
            code,
            ending,
            attempts: Arc::clone(&attempts),
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback");
        let addr = listener.local_addr().expect("local addr");
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        tokio::spawn(async move {
            let _ = server
                .serve_with_incoming_shutdown(
                    tonic::transport::server::TcpIncoming::from(listener),
                    async {
                        let _ = rx.await;
                    },
                )
                .await;
        });
        (addr.to_string(), attempts, tx)
    }

    /// A coordinator whose local execution reads `store` for real and whose live
    /// worker set is empty: these tests hand `dispatch` the ranked owners
    /// directly, so the slice's route is scripted rather than rendezvous-derived.
    fn coordinator_over(store: Arc<dyn ObjectStoreBackend>, now_ns: i64) -> RoutingSliceFetcher {
        RoutingSliceFetcher::new(
            Arc::new(OnceLock::new()),
            Arc::new(RwLock::new(Arc::new(Vec::new()))),
            test_keys(),
            pinned_service(store, now_ns),
            Arc::new(FragmentMetrics::new()),
            test_client_tls(),
        )
    }

    /// What [`StepClock`] adds at each read.
    const STEP_NS: u64 = 1_000;

    /// A monotonic clock that reads [`STEP_NS`] more at each read, starting
    /// at its origin plus [`STEP_NS`], and counts its reads. The default
    /// origin is 0.
    #[derive(Default)]
    struct StepClock {
        origin: u64,
        reads: AtomicU64,
    }

    impl StepClock {
        fn with_origin(origin: u64) -> StepClock {
            StepClock {
                origin,
                reads: AtomicU64::new(0),
            }
        }

        fn reads(&self) -> u64 {
            self.reads.load(Ordering::Relaxed)
        }
    }

    impl MonotonicClock for StepClock {
        fn now_nanos(&self) -> u64 {
            self.origin + (self.reads.fetch_add(1, Ordering::Relaxed) + 1) * STEP_NS
        }
    }

    /// A [`StepClock`] and a first-frame clock cell already holding it.
    fn step_clock_cell() -> (Arc<StepClock>, Arc<OnceLock<Arc<dyn MonotonicClock>>>) {
        let clock = Arc::new(StepClock::default());
        let cell = Arc::new(OnceLock::new());
        let _ = cell.set(Arc::clone(&clock) as Arc<dyn MonotonicClock>);
        (clock, cell)
    }

    /// Issue #4819: the routing fetcher stamps a remote slice's first frame on
    /// the clock its cell holds and names the worker that answered. A slice
    /// the coordinator answers itself, self-mapped or as the fallback after
    /// its remote owners failed, names `local` and carries no stamp, because
    /// it has no wire; an empty cell leaves the stamp off a remote answer.
    #[tokio::test]
    async fn the_transport_stamps_first_frame_and_worker() {
        const ANSWERED: Spend = Spend {
            get_requests: 2,
            get_bytes: 2_048,
            raw_f64_pages: 1,
            raw_f64_bytes: 8_192,
        };
        let (store, now, request, _local_only) = one_slice_corpus("first-frame-tenant").await;

        // A remote owner answers: one frame, its summary, so the decoder
        // reads the clock once, at that frame, and nothing else on the path
        // reads this clock.
        let (endpoint, tries, _keep) =
            spawn_scripted(ANSWERED, pb::status::Code::Ok, Ending::Summary).await;
        let (clock, cell) = step_clock_cell();
        let fetcher = coordinator_over(Arc::clone(&store), now).with_first_frame_clock_cell(cell);
        let (result, label, fell_back) = fetcher
            .dispatch(
                vec![Owner::Remote(endpoint.clone())],
                request.clone(),
                &AtomicU64::new(0),
                None,
            )
            .await;
        let response = result.expect("the remote owner answers");
        assert_eq!(tries.load(Ordering::Relaxed), 1);
        assert!(!fell_back);
        assert_eq!(label, endpoint);
        assert_eq!(response.status, pb::status::Code::Ok);
        assert_eq!(
            response.timing.worker.as_deref(),
            Some(endpoint.as_str()),
            "a remote answer names the endpoint that answered"
        );
        assert_eq!(clock.reads(), 1, "the path reads the clock once");
        assert_eq!(
            response.timing.first_frame_ns,
            Some(STEP_NS),
            "the stamp is the clock's first reading, taken at the first frame"
        );

        // Self-mapped: no owners, the coordinator runs the slice itself.
        let (clock, cell) = step_clock_cell();
        let fetcher = coordinator_over(Arc::clone(&store), now).with_first_frame_clock_cell(cell);
        let (result, label, fell_back) = fetcher
            .dispatch(Vec::new(), request.clone(), &AtomicU64::new(0), None)
            .await;
        let response = result.expect("the self-mapped slice runs local");
        assert!(!fell_back);
        assert_eq!(label, "local");
        assert_eq!(response.timing.worker.as_deref(), Some("local"));
        assert_eq!(response.timing.first_frame_ns, None);
        assert_eq!(clock.reads(), 0, "a local slice reads no first-frame clock");

        // Both remote owners lose their stream before any frame: the
        // coordinator-local fallback answers.
        let (endpoint_a, tries_a, _keep_a) =
            spawn_scripted(ANSWERED, pb::status::Code::Ok, Ending::BreakOnly).await;
        let (endpoint_b, tries_b, _keep_b) =
            spawn_scripted(ANSWERED, pb::status::Code::Ok, Ending::BreakOnly).await;
        let (clock, cell) = step_clock_cell();
        let fetcher = coordinator_over(Arc::clone(&store), now).with_first_frame_clock_cell(cell);
        let (result, label, fell_back) = fetcher
            .dispatch(
                vec![Owner::Remote(endpoint_a.clone()), Owner::Remote(endpoint_b)],
                request.clone(),
                &AtomicU64::new(0),
                None,
            )
            .await;
        let response = result.expect("the local fallback answers");
        assert_eq!(tries_a.load(Ordering::Relaxed), 1);
        assert_eq!(tries_b.load(Ordering::Relaxed), 1);
        assert!(fell_back);
        assert_eq!(
            label, endpoint_a,
            "the fragments[] label keeps naming the primary on fallback"
        );
        assert_eq!(
            response.timing.worker.as_deref(),
            Some("local"),
            "the fallback was answered by this coordinator, not the primary"
        );
        assert_eq!(response.timing.first_frame_ns, None);
        assert_eq!(clock.reads(), 0, "neither broken stream carried a frame");

        // The cell left empty: the worker is still named, the stamp is not.
        let (endpoint, _tries, _keep) =
            spawn_scripted(ANSWERED, pb::status::Code::Ok, Ending::Summary).await;
        let fetcher = coordinator_over(store, now);
        let (result, _label, fell_back) = fetcher
            .dispatch(
                vec![Owner::Remote(endpoint.clone())],
                request,
                &AtomicU64::new(0),
                None,
            )
            .await;
        let response = result.expect("the remote owner answers");
        assert!(!fell_back);
        assert_eq!(response.timing.worker.as_deref(), Some(endpoint.as_str()));
        assert_eq!(response.timing.first_frame_ns, None);
    }

    /// The origin of the coordinator engine's clock in
    /// [`the_first_frame_clock_is_the_coordinator_engines`], far from any
    /// other clock's.
    const ENGINE_ORIGIN_NS: u64 = 1_000_000_000_000;

    /// Issue #4819: the cell `lib.rs` fills holds the clock the coordinator
    /// engine's query timings read, so a slice's first-frame stamp and its
    /// start share one origin. Another engine's clock, with another origin,
    /// is never read, and a second fill keeps the first clock.
    #[tokio::test]
    async fn the_first_frame_clock_is_the_coordinator_engines() {
        const ANSWERED: Spend = Spend {
            get_requests: 2,
            get_bytes: 2_048,
            raw_f64_pages: 1,
            raw_f64_bytes: 8_192,
        };
        let (store, now, request, _local_only) = one_slice_corpus("engine-clock-tenant").await;
        let engine_over = |clock: &Arc<StepClock>| {
            let catalog = Arc::new(
                Catalog::new(Arc::clone(&store), CatalogConfig::default()).expect("catalog"),
            );
            ravel_query::QueryEngine::new(
                catalog,
                Arc::clone(&store),
                ravel_query::EngineConfig::default(),
            )
            .with_monotonic_clock(Arc::clone(clock) as Arc<dyn MonotonicClock>)
        };
        let engine_clock = Arc::new(StepClock::with_origin(ENGINE_ORIGIN_NS));
        let engine = engine_over(&engine_clock);
        let other_clock = Arc::new(StepClock::default());
        let other_engine = engine_over(&other_clock);

        let cell = Arc::new(OnceLock::new());
        fill_first_frame_clock(&cell, &engine);
        fill_first_frame_clock(&cell, &other_engine);
        let fetcher = coordinator_over(Arc::clone(&store), now).with_first_frame_clock_cell(cell);
        let (endpoint, _tries, _keep) =
            spawn_scripted(ANSWERED, pb::status::Code::Ok, Ending::Summary).await;

        // The slice's start, read as `QueryTrace::start` reads it.
        let start_ns = engine.monotonic_clock().now_nanos();
        let (result, _label, _fell_back) = fetcher
            .dispatch(
                vec![Owner::Remote(endpoint.clone())],
                request,
                &AtomicU64::new(0),
                None,
            )
            .await;
        let response = result.expect("the remote owner answers");
        assert_eq!(start_ns, ENGINE_ORIGIN_NS + STEP_NS);
        assert_eq!(
            response.timing.first_frame_ns,
            Some(ENGINE_ORIGIN_NS + 2 * STEP_NS),
            "the stamp is the coordinator engine's next reading"
        );
        assert_eq!(
            response
                .timing
                .first_frame_ns
                .and_then(|first| first.checked_sub(start_ns)),
            Some(STEP_NS),
            "the stamp and the start share one origin"
        );
        assert_eq!(engine_clock.reads(), 2, "the start and the stamp");
        assert_eq!(
            other_clock.reads(),
            0,
            "another engine's clock is never read"
        );
        assert_eq!(response.timing.worker.as_deref(), Some(endpoint.as_str()));
    }

    /// Issue #4819: a slice whose primary loses its stream and whose next
    /// owner answers the re-dispatch names that next owner as its worker,
    /// and is stamped at the next owner's first frame.
    #[tokio::test]
    async fn a_redispatched_slice_names_the_owner_that_answered() {
        const ANSWERED: Spend = Spend {
            get_requests: 2,
            get_bytes: 2_048,
            raw_f64_pages: 1,
            raw_f64_bytes: 8_192,
        };
        let (store, now, request, _local_only) = one_slice_corpus("redispatch-worker-tenant").await;
        let (endpoint_a, tries_a, _keep_a) =
            spawn_scripted(ANSWERED, pb::status::Code::Ok, Ending::BreakOnly).await;
        let (endpoint_b, tries_b, _keep_b) =
            spawn_scripted(ANSWERED, pb::status::Code::Ok, Ending::Summary).await;
        let (clock, cell) = step_clock_cell();
        let fetcher = coordinator_over(store, now).with_first_frame_clock_cell(cell);
        let (result, label, fell_back) = fetcher
            .dispatch(
                vec![
                    Owner::Remote(endpoint_a.clone()),
                    Owner::Remote(endpoint_b.clone()),
                ],
                request,
                &AtomicU64::new(0),
                None,
            )
            .await;
        let response = result.expect("the re-dispatched owner answers");
        assert!(!fell_back);
        assert_eq!(tries_a.load(Ordering::Relaxed), 1);
        assert_eq!(tries_b.load(Ordering::Relaxed), 1);
        assert_eq!(label, endpoint_b);
        assert_eq!(
            response.timing.worker.as_deref(),
            Some(endpoint_b.as_str()),
            "the re-dispatch target answered, not the primary"
        );
        assert_eq!(
            clock.reads(),
            1,
            "only the answering stream carried a frame"
        );
        assert_eq!(
            response.timing.first_frame_ns,
            Some(STEP_NS),
            "the primary's broken stream carried no frame"
        );
    }

    /// One tenant with one published segment, the pinned request for it, and
    /// what ONE cold coordinator-local attempt at that slice costs.
    ///
    /// The local figure is measured from the same code path the fallback runs,
    /// not hardcoded: the sums asserted below are exact against it, so they
    /// stay exact if the fetch path's request count changes.
    async fn one_slice_corpus(
        tenant_name: &str,
    ) -> (
        Arc<dyn ObjectStoreBackend>,
        i64,
        pb::FetchRequest,
        SliceResponse,
    ) {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = ravel_types::TenantId::new(tenant_name.to_string());
        publish_metric(store.as_ref(), &tenant, HOUR_NS).await;
        let now = 4 * HOUR_NS;
        let seg = only_segment(&store, tenant.hash(), now).await;
        let request = pinned_over_window(
            tenant.hash(),
            &seg,
            TimeRange {
                start_ns: seg.min_event_ts_ns,
                end_ns: seg.max_event_ts_ns,
            },
        );
        let local_only = pinned_service(Arc::clone(&store), now)
            .run_local(request.clone())
            .await
            .expect("the local attempt succeeds");
        assert_eq!(local_only.status, pb::status::Code::Ok);
        assert!(
            local_only.accounting.total_s3_bytes() > 0
                && local_only.accounting.total_s3_requests() > 0,
            "the fixture's local attempt must cost real requests for the sums \
             below to mean anything"
        );
        (store, now, request, local_only)
    }

    /// Issue #1723, the acceptance proof: a slice the store serves THREE times
    /// is charged three times.
    ///
    /// Both remote owners answer `Unavailable` after spending real GETs, so the
    /// slice runs primary -> re-dispatch -> coordinator-local, and the store
    /// served every one of those attempts. The recorded spend is asserted as the
    /// exact sum `local + A + B`, per counter, not as "more than one attempt's
    /// worth".
    ///
    /// Mutation proof: the answering attempt here is the coordinator-local one,
    /// so the line this pins is the `carried.fold_into(..)` around
    /// `self.local.run_local(request)` at the end of `dispatch`. Reverting it to
    /// return `run_local`'s result unfolded reports the local attempt's spend
    /// alone: the request assertion then reads `local` against the expected
    /// `local + A + B`. The re-dispatch fold is a different line and a
    /// different test
    /// (`redispatch_success_folds_the_abandoned_primarys_spend`).
    #[tokio::test]
    async fn three_attempt_slice_records_the_sum_of_every_attempt() {
        const A: Spend = Spend {
            get_requests: 3,
            get_bytes: 4_096,
            raw_f64_pages: 2,
            raw_f64_bytes: 16_384,
        };
        const B: Spend = Spend {
            get_requests: 5,
            get_bytes: 8_192,
            raw_f64_pages: 7,
            raw_f64_bytes: 57_344,
        };
        // Both abandoned attempts must report raw bytes, or the raw-byte sum
        // below holds for a fixture that never exercised that counter.
        const { assert!(A.raw_f64_bytes > 0 && B.raw_f64_bytes > 0) };

        let (store, now, request, local_only) = one_slice_corpus("three-attempt-tenant").await;
        let (endpoint_a, tries_a, _keep_a) =
            spawn_scripted(A, pb::status::Code::Unavailable, Ending::Summary).await;
        let (endpoint_b, tries_b, _keep_b) =
            spawn_scripted(B, pb::status::Code::Unavailable, Ending::Summary).await;

        let fetcher = coordinator_over(store, now);
        let wire_bytes = AtomicU64::new(0);
        let (result, endpoint, fell_back) = fetcher
            .dispatch(
                vec![
                    Owner::Remote(endpoint_a.clone()),
                    Owner::Remote(endpoint_b.clone()),
                ],
                request,
                &wire_bytes,
                None,
            )
            .await;
        let response = result.expect("the coordinator-local third attempt answers");

        // Exactly three attempts were made, one per owner plus local.
        assert_eq!(
            tries_a.load(Ordering::Relaxed),
            1,
            "primary dispatched once"
        );
        assert_eq!(
            tries_b.load(Ordering::Relaxed),
            1,
            "re-dispatched to the next owner once"
        );
        assert!(fell_back, "the third attempt ran coordinator-local");
        assert_eq!(endpoint, endpoint_a, "the stats entry names the primary");
        assert_eq!(response.status, pb::status::Code::Ok);

        assert_eq!(
            response.accounting.total_s3_requests(),
            local_only.accounting.total_s3_requests() + A.get_requests + B.get_requests,
            "recorded requests must be the sum over all three attempts \
             (local {} + A {} + B {})",
            local_only.accounting.total_s3_requests(),
            A.get_requests,
            B.get_requests
        );
        assert_eq!(
            response.accounting.total_s3_bytes(),
            local_only.accounting.total_s3_bytes() + A.get_bytes + B.get_bytes,
            "recorded bytes must be the sum over all three attempts \
             (local {} + A {} + B {})",
            local_only.accounting.total_s3_bytes(),
            A.get_bytes,
            B.get_bytes
        );
        assert_eq!(
            response.stats.raw_f64_pages,
            local_only.stats.raw_f64_pages + A.raw_f64_pages + B.raw_f64_pages,
            "the page counters sum over the attempts too"
        );
        assert_eq!(
            response.stats.raw_f64_bytes,
            local_only.stats.raw_f64_bytes + A.raw_f64_bytes + B.raw_f64_bytes,
            "and so do the raw f64 byte counters (local {} + A {} + B {})",
            local_only.stats.raw_f64_bytes,
            A.raw_f64_bytes,
            B.raw_f64_bytes
        );
    }

    /// The `Unavailable`-summary retry on its own: one remote owner reports
    /// `Unavailable` after spending, the coordinator runs the slice locally, and
    /// the answer carries `local + remote` exactly.
    ///
    /// This is the classification `try_remote` makes from a DECODED response, as
    /// opposed to the transport-loss classification covered separately below.
    ///
    /// Mutation proof: RED when the `carried.fold_into(..)` around the local
    /// fallback in `dispatch` is reverted, and equally when `try_remote`'s
    /// `Unavailable` arm goes back to carrying nothing, which is what
    /// discarding that response whole, result and cost together, amounts to.
    /// Either way the local fallback answers with its own spend and the request
    /// assertion reads `local` against the expected `local + REMOTE`.
    #[tokio::test]
    async fn unavailable_summary_retry_folds_the_abandoned_attempts_spend() {
        const REMOTE: Spend = Spend {
            get_requests: 3,
            get_bytes: 4_096,
            raw_f64_pages: 2,
            raw_f64_bytes: 16_384,
        };

        let (store, now, request, local_only) = one_slice_corpus("unavailable-retry-tenant").await;
        let (endpoint, tries, _keep) =
            spawn_scripted(REMOTE, pb::status::Code::Unavailable, Ending::Summary).await;

        let fetcher = coordinator_over(store, now);
        let wire_bytes = AtomicU64::new(0);
        let (result, _endpoint, fell_back) = fetcher
            .dispatch(vec![Owner::Remote(endpoint)], request, &wire_bytes, None)
            .await;
        let response = result.expect("the local fallback answers");

        assert_eq!(tries.load(Ordering::Relaxed), 1);
        assert!(fell_back);
        assert_eq!(
            response.accounting.total_s3_requests(),
            local_only.accounting.total_s3_requests() + REMOTE.get_requests
        );
        assert_eq!(
            response.accounting.total_s3_bytes(),
            local_only.accounting.total_s3_bytes() + REMOTE.get_bytes,
            "the Unavailable attempt's GETs are charged alongside the local ones"
        );
    }

    /// The transport-loss retry, both of its shapes.
    ///
    /// A stream that breaks AFTER its terminal summary still told the
    /// coordinator what that worker spent, and `SliceStreamDecoder::summary_spend`
    /// salvages it: the answer carries `local + remote` exactly. A stream that
    /// breaks before any summary reveals nothing, and carries zero rather than a
    /// guess: the answer is the local attempt's spend exactly. Both are exact
    /// equalities, so a wrong value in either direction fails.
    ///
    /// Mutation proof: the salvage half is RED when `remote_fetch` stops
    /// writing `decoder.summary_spend()` into its `salvaged` out-parameter, when
    /// `try_remote`'s transport arm stops reading it
    /// (`salvaged.unwrap_or_default()` back to `AttemptSpend::default()`), and
    /// when the local fallback's `carried.fold_into(..)` is reverted: any of the
    /// three turns a transport error into a free attempt, and the byte
    /// assertion reads `local` against the expected `local + REMOTE`, the
    /// figure the second half pins as the no-summary case. The no-summary half
    /// passes before
    /// and after: it pins the deliberate under-report, so a later change that
    /// starts inventing a figure there fails here.
    #[tokio::test]
    async fn transport_loss_folds_a_salvaged_summary_and_nothing_else() {
        const REMOTE: Spend = Spend {
            get_requests: 3,
            get_bytes: 4_096,
            raw_f64_pages: 2,
            raw_f64_bytes: 16_384,
        };

        // Half 1: the summary arrived, then the stream broke.
        let (store, now, request, local_only) = one_slice_corpus("salvage-tenant").await;
        let (endpoint, tries, _keep) = spawn_scripted(
            REMOTE,
            pb::status::Code::Unavailable,
            Ending::SummaryThenBreak,
        )
        .await;
        let fetcher = coordinator_over(store, now);
        let wire_bytes = AtomicU64::new(0);
        let (result, _endpoint, fell_back) = fetcher
            .dispatch(
                vec![Owner::Remote(endpoint)],
                request.clone(),
                &wire_bytes,
                None,
            )
            .await;
        let response = result.expect("the local fallback answers");
        assert_eq!(tries.load(Ordering::Relaxed), 1);
        assert!(fell_back);
        assert_eq!(
            response.accounting.total_s3_bytes(),
            local_only.accounting.total_s3_bytes() + REMOTE.get_bytes,
            "a summary decoded before the break is salvaged, not lost"
        );
        assert_eq!(
            response.accounting.total_s3_requests(),
            local_only.accounting.total_s3_requests() + REMOTE.get_requests
        );
        assert_eq!(
            response.stats.raw_f64_bytes,
            local_only.stats.raw_f64_bytes + REMOTE.raw_f64_bytes,
            "the salvaged summary's raw f64 bytes are folded too, not just its \
             requests"
        );

        // Half 2: nothing arrived before the break.
        let (store, now, request, local_only) = one_slice_corpus("silent-loss-tenant").await;
        let (endpoint, tries, _keep) =
            spawn_scripted(REMOTE, pb::status::Code::Unavailable, Ending::BreakOnly).await;
        let fetcher = coordinator_over(store, now);
        let wire_bytes = AtomicU64::new(0);
        let (result, _endpoint, fell_back) = fetcher
            .dispatch(vec![Owner::Remote(endpoint)], request, &wire_bytes, None)
            .await;
        let response = result.expect("the local fallback answers");
        assert_eq!(tries.load(Ordering::Relaxed), 1);
        assert!(fell_back);
        assert_eq!(
            response.accounting.total_s3_bytes(),
            local_only.accounting.total_s3_bytes(),
            "a transport loss with no summary cannot observe the worker's spend \
             from here, so it carries zero rather than a guess"
        );
        assert_eq!(
            response.accounting.total_s3_requests(),
            local_only.accounting.total_s3_requests()
        );
        assert!(
            !response.carried_abandoned_spend,
            "a retry that carried nothing does not mark the slice's spend"
        );
    }

    /// The other fold in `dispatch`: the re-dispatch target answers, so the
    /// abandoned primary's spend rides on a REMOTE result rather than on the
    /// coordinator-local one.
    ///
    /// No local attempt runs at all here, so both sides of the sum come from
    /// the scripted workers and the expected figures are exact constants: the
    /// slice is charged `LOST + ANSWERED` per counter, and for the page and raw
    /// byte counters too.
    ///
    /// Mutation proof: RED when the successful re-dispatch returns
    /// `(*result, next.clone(), false)` instead of folding `carried` into it.
    /// The slice then reports only what the worker that answered spent
    /// (`ANSWERED` against the expected `LOST + ANSWERED`) and the primary's
    /// attempt is free.
    #[tokio::test]
    async fn redispatch_success_folds_the_abandoned_primarys_spend() {
        const LOST: Spend = Spend {
            get_requests: 3,
            get_bytes: 4_096,
            raw_f64_pages: 2,
            raw_f64_bytes: 16_384,
        };
        const ANSWERED: Spend = Spend {
            get_requests: 5,
            get_bytes: 8_192,
            raw_f64_pages: 7,
            raw_f64_bytes: 57_344,
        };

        let (store, now, request, _local_only) = one_slice_corpus("redispatch-fold-tenant").await;
        let (endpoint_a, tries_a, _keep_a) =
            spawn_scripted(LOST, pb::status::Code::Unavailable, Ending::Summary).await;
        let (endpoint_b, tries_b, _keep_b) =
            spawn_scripted(ANSWERED, pb::status::Code::Ok, Ending::Summary).await;

        let fetcher = coordinator_over(store, now);
        let wire_bytes = AtomicU64::new(0);
        let (result, endpoint, fell_back) = fetcher
            .dispatch(
                vec![Owner::Remote(endpoint_a), Owner::Remote(endpoint_b.clone())],
                request,
                &wire_bytes,
                None,
            )
            .await;
        let response = result.expect("the re-dispatch target answers");

        assert_eq!(
            tries_a.load(Ordering::Relaxed),
            1,
            "primary dispatched once"
        );
        assert_eq!(
            tries_b.load(Ordering::Relaxed),
            1,
            "re-dispatched to the next owner once"
        );
        assert!(
            !fell_back,
            "the second remote answered, so no coordinator-local attempt ran"
        );
        assert_eq!(
            endpoint, endpoint_b,
            "the stats entry names the worker that answered"
        );
        assert_eq!(response.status, pb::status::Code::Ok);

        assert_eq!(
            response.accounting.total_s3_requests(),
            LOST.get_requests + ANSWERED.get_requests,
            "recorded requests must be the sum over both remote attempts \
             (lost {} + answered {})",
            LOST.get_requests,
            ANSWERED.get_requests
        );
        assert_eq!(
            response.accounting.total_s3_bytes(),
            LOST.get_bytes + ANSWERED.get_bytes,
            "recorded bytes must be the sum over both remote attempts \
             (lost {} + answered {})",
            LOST.get_bytes,
            ANSWERED.get_bytes
        );
        assert_eq!(
            response.stats.raw_f64_pages,
            LOST.raw_f64_pages + ANSWERED.raw_f64_pages,
            "the page counters sum over both attempts too"
        );
        assert_eq!(
            response.stats.raw_f64_bytes,
            LOST.raw_f64_bytes + ANSWERED.raw_f64_bytes,
            "and so do the raw f64 byte counters"
        );
    }

    /// A slice whose final attempt ends in a typed decode fault AFTER its
    /// terminal summary: the worker read its segments, said what that cost, and
    /// then sent a frame the coordinator refuses.
    ///
    /// The error is terminal, so nothing re-dispatches and no later attempt
    /// exists for the spend to ride on: it rides on the error itself. The two
    /// assertions are the two halves of that claim, since a wrapper that ate
    /// the typed class would be as wrong as one that lost the figure.
    ///
    /// Mutation proof: RED when `try_remote`'s terminal arm stops reading
    /// `salvaged` (`Err(other) => Attempt::Keep(Box::new(Err(other)))`). The
    /// error then carries no spend at all and `spend()` is `None`.
    #[tokio::test]
    async fn terminal_error_after_a_summary_carries_what_that_attempt_paid() {
        const PAID: Spend = Spend {
            get_requests: 4,
            get_bytes: 12_288,
            raw_f64_pages: 3,
            raw_f64_bytes: 24_576,
        };

        let (store, now, request, _local_only) = one_slice_corpus("salvaged-terminal-tenant").await;
        let (endpoint, tries, _keep) =
            spawn_scripted(PAID, pb::status::Code::Ok, Ending::SummaryThenEmptyFrame).await;

        let fetcher = coordinator_over(store, now);
        let wire_bytes = AtomicU64::new(0);
        let (result, named, fell_back) = fetcher
            .dispatch(
                vec![Owner::Remote(endpoint.clone())],
                request,
                &wire_bytes,
                None,
            )
            .await;
        let err = result.expect_err("an empty frame ends the slice typed");

        assert_eq!(
            tries.load(Ordering::Relaxed),
            1,
            "a decode fault is not re-dispatched"
        );
        assert!(
            !fell_back,
            "and does not fall back to the coordinator either"
        );
        assert_eq!(named, endpoint);
        assert!(
            matches!(err.unspent(), DistribError::EmptyFrame),
            "the spend wrapper keeps the typed class underneath it: {err:?}"
        );
        let spend = err.spend().expect("the failed slice reports what it paid");
        assert_eq!(
            spend.total_s3_requests(),
            PAID.get_requests,
            "exactly the summary's requests, counted once"
        );
        assert_eq!(
            spend.total_s3_bytes(),
            PAID.get_bytes,
            "exactly the summary's bytes, counted once"
        );
    }

    /// The byte-cap refusal as a slice's final attempt, in both wire orders.
    ///
    /// What a refusal reports is decided by whether the attempt's terminal
    /// summary was decoded before the cap tripped, not by what the worker
    /// really read. With the summary first the refusal reports that figure
    /// exactly; with the frames first, which is the order a real worker streams
    /// in, nothing was decoded and the refusal carries no spend rather than a
    /// guess. The second half is therefore the shape every production refusal
    /// takes: the coordinator declines to hold a result the worker did pay for,
    /// and reports none of that attempt's own cost. Both halves keep the typed
    /// 422 class, which is what `cap_refusal_error` matches on.
    ///
    /// Mutation proof: the first half is RED when `try_remote`'s terminal arm
    /// stops reading `salvaged`, the same line as
    /// `terminal_error_after_a_summary_carries_what_that_attempt_paid`. The
    /// second half is RED if that arm ever starts inventing a figure where the
    /// decoder reported none.
    #[tokio::test]
    async fn a_byte_cap_refusal_reports_only_the_spend_it_decoded() {
        const PAID: Spend = Spend {
            get_requests: 6,
            get_bytes: 65_536,
            raw_f64_pages: 9,
            raw_f64_bytes: 131_072,
        };

        // Half 1: the summary landed, then the flood tripped the cap.
        let (store, now, request, _local_only) = one_slice_corpus("cap-after-summary-tenant").await;
        let (endpoint, tries, _keep) =
            spawn_scripted(PAID, pb::status::Code::Ok, Ending::SummaryThenFlood).await;
        let fetcher = coordinator_over(store, now).with_max_slice_bytes(CAP_UNDER_TEST);
        let wire_bytes = AtomicU64::new(0);
        let (result, _named, fell_back) = fetcher
            .dispatch(vec![Owner::Remote(endpoint)], request, &wire_bytes, None)
            .await;
        let err = result.expect_err("a slice past the byte cap is refused");
        assert_eq!(tries.load(Ordering::Relaxed), 1);
        assert!(!fell_back, "a refusal is terminal, not a routing miss");
        assert!(
            matches!(
                err.unspent(),
                DistribError::Codec(codec::CodecError::SliceByteCapExceeded { .. })
            ),
            "the refusal keeps its typed class under the spend wrapper: {err:?}"
        );
        let spend = err.spend().expect("the refused slice reports what it paid");
        assert_eq!(spend.total_s3_requests(), PAID.get_requests);
        assert_eq!(
            spend.total_s3_bytes(),
            PAID.get_bytes,
            "the worker read these before the coordinator declined to hold the \
             result"
        );
        assert!(
            wire_bytes.load(Ordering::Relaxed) > 0,
            "the wire bytes the refusal made the coordinator hold are reported \
             alongside the store spend"
        );

        // Half 2: the flood came first, so no summary was ever decoded.
        let (store, now, request, _local_only) =
            one_slice_corpus("cap-before-summary-tenant").await;
        let (endpoint, tries, _keep) =
            spawn_scripted(PAID, pb::status::Code::Ok, Ending::FloodThenSummary).await;
        let fetcher = coordinator_over(store, now).with_max_slice_bytes(CAP_UNDER_TEST);
        let wire_bytes = AtomicU64::new(0);
        let (result, _named, fell_back) = fetcher
            .dispatch(vec![Owner::Remote(endpoint)], request, &wire_bytes, None)
            .await;
        let err = result.expect_err("a slice past the byte cap is refused");
        assert_eq!(tries.load(Ordering::Relaxed), 1);
        assert!(!fell_back);
        assert!(
            matches!(
                err,
                DistribError::Codec(codec::CodecError::SliceByteCapExceeded { .. })
            ),
            "with nothing decoded there is no spend to carry, so the error is \
             the bare refusal with no wrapper: {err:?}"
        );
        assert!(
            err.spend().is_none(),
            "a refusal before any summary cannot observe the worker's spend"
        );
    }

    /// The two attempts of a slice that ends refused, each with its own spend:
    /// the primary reports `Unavailable` after spending, and the re-dispatch
    /// target is refused by the coordinator's byte cap after its summary
    /// landed. The error the slice ends with must carry BOTH figures, summed.
    ///
    /// No local attempt runs (the refusal is terminal), so both sides of the
    /// sum are exact constants and each counter is asserted against
    /// `PRIMARY + REFUSED`.
    ///
    /// Mutation proof, two lines, one revert each:
    ///
    /// * `AttemptSpend::fold_into`'s `.map_err(|err| err.with_spend(&carried))`
    ///   reverted to returning `result` unchanged on the `Err` arm. The carried
    ///   primary is then dropped and the error reports `REFUSED` alone.
    /// * `DistribError::with_spend`'s `DistribError::Spent { .. }` arm removed,
    ///   so an already-carrying error is wrapped a second time instead of
    ///   merged. `spend()` then reads the outer wrapper only and reports
    ///   `PRIMARY` alone, with `REFUSED` buried under it.
    #[tokio::test]
    async fn a_refused_redispatch_carries_the_primarys_spend_and_its_own() {
        const PRIMARY: Spend = Spend {
            get_requests: 3,
            get_bytes: 4_096,
            raw_f64_pages: 2,
            raw_f64_bytes: 16_384,
        };
        const REFUSED: Spend = Spend {
            get_requests: 5,
            get_bytes: 8_192,
            raw_f64_pages: 7,
            raw_f64_bytes: 57_344,
        };
        // The two attempts must differ per counter, or a sum cannot be told
        // from one attempt's share reported twice.
        const {
            assert!(PRIMARY.get_requests != REFUSED.get_requests);
            assert!(PRIMARY.get_bytes != REFUSED.get_bytes);
        };

        let (store, now, request, _local_only) =
            one_slice_corpus("refused-redispatch-tenant").await;
        let (endpoint_a, tries_a, _keep_a) =
            spawn_scripted(PRIMARY, pb::status::Code::Unavailable, Ending::Summary).await;
        let (endpoint_b, tries_b, _keep_b) =
            spawn_scripted(REFUSED, pb::status::Code::Ok, Ending::SummaryThenFlood).await;

        let fetcher = coordinator_over(store, now).with_max_slice_bytes(CAP_UNDER_TEST);
        let wire_bytes = AtomicU64::new(0);
        let (result, named, fell_back) = fetcher
            .dispatch(
                vec![Owner::Remote(endpoint_a), Owner::Remote(endpoint_b.clone())],
                request,
                &wire_bytes,
                None,
            )
            .await;
        let err = result.expect_err("the re-dispatched slice is refused by the byte cap");

        assert_eq!(
            tries_a.load(Ordering::Relaxed),
            1,
            "primary dispatched once"
        );
        assert_eq!(
            tries_b.load(Ordering::Relaxed),
            1,
            "re-dispatched to the next owner once"
        );
        assert!(
            !fell_back,
            "a refusal is terminal, so no coordinator-local attempt ran"
        );
        assert_eq!(
            named, endpoint_b,
            "the stats entry names the worker that was refused"
        );
        assert!(
            matches!(
                err.unspent(),
                DistribError::Codec(codec::CodecError::SliceByteCapExceeded { .. })
            ),
            "one merged wrapper, with the typed refusal still underneath it: \
             {err:?}"
        );

        let spend = err.spend().expect("the failed slice reports what it paid");
        assert_eq!(
            spend.total_s3_requests(),
            PRIMARY.get_requests + REFUSED.get_requests,
            "both attempts' requests, summed (primary {} + refused {})",
            PRIMARY.get_requests,
            REFUSED.get_requests
        );
        assert_eq!(
            spend.total_s3_bytes(),
            PRIMARY.get_bytes + REFUSED.get_bytes,
            "both attempts' bytes, summed (primary {} + refused {})",
            PRIMARY.get_bytes,
            REFUSED.get_bytes
        );
    }

    /// A stream that closes cleanly and still fails to finish: the summary
    /// decodes, carrying its accounting, and its status code is one this build
    /// does not know (what a newer worker sends).
    ///
    /// The fault surfaces out of `SliceStreamDecoder::finish`, not out of
    /// `push`, so it takes the one path in `remote_fetch` where the decoder is
    /// not consulted for a salvage. The attempt is terminal, so that summary's
    /// spend has no later attempt to ride on and must reach accounting on the
    /// error.
    ///
    /// Mutation proof: RED when `remote_fetch`'s `Ok(())` arm goes back to a
    /// bare `decoder.finish()`. `salvaged` is then never set on this path, the
    /// error carries no spend at all, and `spend()` is `None`.
    #[tokio::test]
    async fn an_unknown_status_summary_carries_what_that_attempt_paid() {
        const PAID: Spend = Spend {
            get_requests: 4,
            get_bytes: 12_288,
            raw_f64_pages: 3,
            raw_f64_bytes: 24_576,
        };

        let (store, now, request, _local_only) = one_slice_corpus("unknown-status-tenant").await;
        let (endpoint, tries, _keep) =
            spawn_scripted(PAID, pb::status::Code::Ok, Ending::UnknownStatusSummary).await;

        let fetcher = coordinator_over(store, now);
        let wire_bytes = AtomicU64::new(0);
        let (result, named, fell_back) = fetcher
            .dispatch(
                vec![Owner::Remote(endpoint.clone())],
                request,
                &wire_bytes,
                None,
            )
            .await;
        let err = result.expect_err("an unknown status code ends the slice typed");

        assert_eq!(
            tries.load(Ordering::Relaxed),
            1,
            "a decode fault is not re-dispatched"
        );
        assert!(
            !fell_back,
            "and does not fall back to the coordinator either"
        );
        assert_eq!(named, endpoint);
        assert!(
            matches!(
                err.unspent(),
                DistribError::Codec(codec::CodecError::UnknownStatusCode(UNKNOWN_STATUS_CODE))
            ),
            "the spend wrapper keeps the typed class underneath it: {err:?}"
        );

        let spend = err
            .spend()
            .expect("the summary said what the attempt paid before finish refused it");
        assert_eq!(spend.total_s3_requests(), PAID.get_requests);
        assert_eq!(spend.total_s3_bytes(), PAID.get_bytes);
    }

    /// A failed slice's `fragments[]` entry reports the spend its error
    /// carried, not a flat zero (issue #1723).
    ///
    /// This drives `RoutingSliceFetcher::fetch` rather than `dispatch`, because
    /// `record_fragment_stat` sits in `fetch`: the live worker set holds one
    /// scripted worker, and with no self id set the slice routes to it. That
    /// worker sends its summary and then a frame the decoder refuses, so the
    /// slice ends in a terminal error carrying `PAID`.
    ///
    /// Mutation proof: RED when `record_fragment_stat`'s `Err` arm goes back to
    /// reporting `0` instead of `err.spend().map_or(0, ..)`.
    #[tokio::test]
    async fn a_failed_slices_fragment_entry_reports_the_spend_it_carried() {
        const PAID: Spend = Spend {
            get_requests: 4,
            get_bytes: 12_288,
            raw_f64_pages: 3,
            raw_f64_bytes: 24_576,
        };

        let (store, now, request, _local_only) =
            one_slice_corpus("fragment-stat-error-tenant").await;
        let (endpoint, _tries, _keep) =
            spawn_scripted(PAID, pb::status::Code::Ok, Ending::SummaryThenEmptyFrame).await;

        // One live worker and no self id: every slice ranks that worker top, so
        // `fetch` dispatches to it rather than running local.
        let live = Arc::new(RwLock::new(Arc::new(vec![QueryWorkerRecord {
            process_id: uuid::Uuid::from_u128(7).to_string(),
            fragment_endpoint: endpoint.clone(),
            protocol_version: codec::PROTOCOL_VERSION,
            started_unix_ns: 0,
        }])));
        let fetcher = RoutingSliceFetcher::new(
            Arc::new(OnceLock::new()),
            live,
            test_keys(),
            pinned_service(store, now),
            Arc::new(FragmentMetrics::new()),
            test_client_tls(),
        );

        let sink = FragmentStatsSink::new();
        with_fragment_stats(sink.clone(), async {
            let err = fetcher
                .fetch(request)
                .await
                .expect_err("an empty frame ends the slice typed");
            assert!(matches!(err.unspent(), DistribError::EmptyFrame), "{err:?}");
        })
        .await;

        let recorded = sink.take();
        assert_eq!(recorded.len(), 1, "one slice, one entry: {recorded:?}");
        let entry = &recorded[0];
        assert_eq!(entry.status, "error");
        assert_eq!(entry.worker_endpoint, endpoint);
        assert_eq!(
            entry.bytes_reported, PAID.get_bytes,
            "a failed fragment reports the bytes its error carried"
        );
    }

    // --- Fragment reads end at the query's own deadline (issue #2385) -------

    /// Mints each slice's capability exactly as the coordinator's
    /// [`RoutingSliceFetcher`] does, records the minted expiry, then runs the
    /// slice through that same fetcher.
    struct MintRecorder {
        routing: RoutingSliceFetcher,
        expiries: Mutex<Vec<i64>>,
    }

    #[async_trait]
    impl SliceFetcher for MintRecorder {
        async fn fetch(&self, request: pb::FetchRequest) -> Result<SliceResponse, DistribError> {
            let minted = self
                .routing
                .mint_capability(&request)
                .expect("the coordinator mints for an engine-built request");
            let (claims, _mac) = codec::decode_capability(&minted).expect("decode");
            self.expiries.lock().push(claims.expires_unix_ns);
            self.routing.fetch(request).await
        }
    }

    /// A PromQL query whose request deadline (5 s) is below the engine's
    /// configured deadline (60 s) mints its fragment capability to expire at
    /// request entry plus the request deadline, the instant the query itself
    /// stops, not at entry plus the engine's ceiling.
    #[tokio::test]
    async fn a_request_deadline_below_the_engine_deadline_is_the_capability_expiry() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = ravel_types::TenantId::new("short-request-deadline".to_string());
        publish_metric(store.as_ref(), &tenant, HOUR_NS).await;
        let now = 4 * HOUR_NS;
        let engine_deadline = Duration::from_secs(60);
        let request_deadline = Duration::from_secs(5);
        let recorder = Arc::new(MintRecorder {
            routing: RoutingSliceFetcher::new(
                Arc::new(OnceLock::new()),
                Arc::new(RwLock::new(Arc::new(Vec::new()))),
                test_keys(),
                pinned_service(store.clone(), now),
                Arc::new(FragmentMetrics::new()),
                test_client_tls(),
            ),
            expiries: Mutex::new(Vec::new()),
        });
        let distributed = Arc::new(ravel_query::distrib::Distributed::new(
            recorder.clone(),
            // Zero thresholds put even this one-segment snapshot on the
            // distributed path.
            ravel_query::distrib::partition::DistribThresholds {
                min_store_bytes: 0,
                min_segments: 0,
                max_parallel_slices: 1,
            },
        ));
        let catalog =
            Arc::new(Catalog::new(store.clone(), CatalogConfig::default()).expect("catalog"));
        let engine = ravel_query::QueryEngine::new(
            catalog,
            store,
            ravel_query::EngineConfig {
                deadline: engine_deadline,
                ..ravel_query::EngineConfig::default()
            },
        )
        .with_distributed(distributed);

        let t_ms = (HOUR_NS + 30_000_000_000) / 1_000_000;
        let (value, _stats) = engine
            .instant_with_stats(tenant.hash(), "m", t_ms, &[], now, request_deadline)
            .await
            .expect("the distributed query answers");

        assert_eq!(
            *recorder.expiries.lock(),
            vec![now + 5_000_000_000],
            "one slice, its capability expiring at entry plus the request deadline"
        );
        match value {
            ravel_promql::Value::Vector(samples) => {
                assert_eq!(samples.len(), 1, "the slice ran and read the series")
            }
            other => panic!("expected an instant vector, got {other:?}"),
        }
    }

    /// A worker clock a test moves by hand. `sleep` completes once the clock
    /// reaches the end of the requested span, so a slice bounded by it ends
    /// when the test moves the clock, never because real time passed.
    struct SteppedClock {
        now_ns: std::sync::atomic::AtomicI64,
        moved: tokio::sync::watch::Sender<()>,
    }

    impl SteppedClock {
        fn new(now_ns: i64) -> Arc<Self> {
            let (moved, _) = tokio::sync::watch::channel(());
            Arc::new(SteppedClock {
                now_ns: std::sync::atomic::AtomicI64::new(now_ns),
                moved,
            })
        }

        fn set(&self, now_ns: i64) {
            self.now_ns.store(now_ns, Ordering::SeqCst);
            self.moved.send_replace(());
        }
    }

    impl Clock for SteppedClock {
        fn now_ns(&self) -> i64 {
            self.now_ns.load(Ordering::SeqCst)
        }

        fn sleep(
            &self,
            dur: Duration,
        ) -> Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
            let until = self
                .now_ns()
                .saturating_add(i64::try_from(dur.as_nanos()).unwrap_or(i64::MAX));
            let mut moved = self.moved.subscribe();
            Box::pin(async move {
                while self.now_ns() < until {
                    if moved.changed().await.is_err() {
                        return;
                    }
                }
            })
        }
    }

    /// Counts every store call as it is issued, before it reaches the wrapped
    /// backend, so a call held or cancelled inside that backend still counts.
    struct IssuedCalls {
        inner: Arc<dyn ObjectStoreBackend>,
        calls: AtomicU64,
    }

    impl IssuedCalls {
        fn issued(&self) -> u64 {
            self.calls.load(Ordering::SeqCst)
        }

        fn count(&self) {
            self.calls.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[async_trait]
    impl ObjectStoreBackend for IssuedCalls {
        async fn put(
            &self,
            key: &str,
            data: bytes::Bytes,
            opts: ravel_object_store::PutOptions,
        ) -> Result<ravel_object_store::PutOutcome, ravel_object_store::StoreError> {
            self.count();
            self.inner.put(key, data, opts).await
        }

        async fn get(
            &self,
            key: &str,
            range: ravel_object_store::GetRange,
        ) -> Result<ravel_object_store::GetOutcome, ravel_object_store::StoreError> {
            self.count();
            self.inner.get(key, range).await
        }

        async fn put_multipart<'a>(
            &'a self,
            key: &str,
        ) -> Result<Box<dyn ravel_object_store::MultipartUpload + 'a>, ravel_object_store::StoreError>
        {
            self.count();
            self.inner.put_multipart(key).await
        }

        async fn head(
            &self,
            key: &str,
        ) -> Result<ravel_object_store::ObjectMeta, ravel_object_store::StoreError> {
            self.count();
            self.inner.head(key).await
        }

        async fn list(
            &self,
            prefix: &str,
            page: Option<ravel_object_store::PageToken>,
        ) -> Result<ravel_object_store::ListPage, ravel_object_store::StoreError> {
            self.count();
            self.inner.list(prefix, page).await
        }

        async fn list_delimited(
            &self,
            prefix: &str,
        ) -> Result<ravel_object_store::DelimitedList, ravel_object_store::StoreError> {
            self.count();
            self.inner.list_delimited(prefix).await
        }

        async fn delete(&self, key: &str) -> Result<(), ravel_object_store::StoreError> {
            self.count();
            self.inner.delete(key).await
        }

        fn capabilities(&self) -> ravel_object_store::Capabilities {
            self.inner.capabilities()
        }
    }

    const EXPIRY_NOW_NS: i64 = 4 * HOUR_NS;
    /// The capability's expiry, a microsecond after the worker's starting clock.
    const EXPIRES_NS: i64 = EXPIRY_NOW_NS + 1_000;

    /// A worker over one published segment, reading through a hold-capable
    /// `FaultStore` behind an issued-call counter, with a `Pinned` admission
    /// class of one and a clock the test moves, plus the `Pinned` request for
    /// that segment carrying a capability that expires at [`EXPIRES_NS`], and
    /// a federated Resolve request for the same tenant, authorized by
    /// [`PEER_TOKEN`] and carrying [`EXPIRES_NS`] as its query deadline.
    struct ExpiryFixture {
        service: FragmentService,
        admission: AdmissionClasses,
        metrics: Arc<FragmentMetrics>,
        clock: Arc<SteppedClock>,
        fault: Arc<ravel_object_store::fault::FaultStore<Arc<MemoryStore>>>,
        issued: Arc<IssuedCalls>,
        request: pb::FetchRequest,
        resolve_request: pb::FetchRequest,
        data_key: String,
    }

    /// The tenant credential a federating peer presents to the fixture.
    const PEER_TOKEN: &str = "peer-token";

    async fn expiry_fixture(name: &str) -> ExpiryFixture {
        let memory = Arc::new(MemoryStore::new());
        let tenant = ravel_types::TenantId::new(name.to_string());
        publish_metric(memory.as_ref(), &tenant, HOUR_NS).await;
        let backing: Arc<dyn ObjectStoreBackend> = memory.clone();
        let seg = only_segment(&backing, tenant.hash(), EXPIRY_NOW_NS).await;
        let fault = Arc::new(ravel_object_store::fault::FaultStore::new(
            Arc::clone(&memory),
            ravel_object_store::fault::FaultPlan::empty(),
        ));
        let issued = Arc::new(IssuedCalls {
            inner: fault.clone(),
            calls: AtomicU64::new(0),
        });
        let store: Arc<dyn ObjectStoreBackend> = issued.clone();
        let metrics = Arc::new(FragmentMetrics::new());
        let admission = AdmissionClasses::new(1, 1, metrics.clone());
        let clock = SteppedClock::new(EXPIRY_NOW_NS);
        let catalog =
            Arc::new(Catalog::new(store.clone(), CatalogConfig::default()).expect("catalog"));
        let peer: Arc<dyn TenantResolver> =
            Arc::new(ravel_query::http::StaticBearerTokenResolver::new(
                std::collections::HashMap::from([(PEER_TOKEN.to_string(), tenant.clone())]),
            ));
        let service = FragmentService::new(
            test_keys(),
            peer,
            admission.clone(),
            catalog,
            store,
            None,
            clock.clone(),
            metrics.clone(),
            Arc::new(ravel_query::GetLimiter::new(8).expect("nonzero permits")),
        );
        let query = [7u8; 16];
        let mut request = pinned_over_window(tenant.hash(), &seg, envelope(&seg));
        request.query_id = query.to_vec();
        request.fragment_capability = mint(
            &TEST_KEY,
            tenant.hash().0,
            metrics_signal(),
            query,
            EXPIRES_NS,
        );
        let mut resolve_request = resolve_request(tenant.hash(), 2 * HOUR_NS);
        resolve_request.deadline_unix_ns = EXPIRES_NS;
        ExpiryFixture {
            service,
            admission,
            metrics,
            clock,
            fault,
            issued,
            request,
            resolve_request,
            data_key: seg.data_object_key,
        }
    }

    /// Control for the two expiry tests below: on the same fixture, a
    /// capability that stays live serves the slice, and the slice issues
    /// exactly two store requests (the commit record and the data object), so
    /// the zero and the one those tests assert are not what any slice issues.
    #[tokio::test]
    async fn a_live_capability_serves_the_slice_through_the_expiry_fixture() {
        let fx = expiry_fixture("expiry-control").await;
        let response = pinned_fetch(&fx.service, fx.request.clone())
            .await
            .expect("a live capability is served");
        assert_eq!(
            response.status,
            pb::status::Code::Ok,
            "{}",
            response.status_message
        );
        assert_eq!(response.series_returned, 1);
        assert_eq!(fx.issued.issued(), 2, "one record GET and one data GET");
        assert_eq!(fx.metrics.fragment_requests_total(), 1);
    }

    /// A capability valid on arrival that expires while its request waits for
    /// admission is refused once admitted, in-band with a zero-spend `TIMEOUT`
    /// summary, counted under verification's own `Expired` reason, and the
    /// slice issues zero store requests.
    #[tokio::test]
    async fn a_capability_that_expires_in_admission_is_refused_before_any_store_request() {
        let fx = expiry_fixture("expires-in-admission").await;
        let held = fx
            .admission
            .for_class(AdmissionClass::Pinned)
            .acquire()
            .await
            .expect("the only Pinned permit");
        let service = fx.service.clone();
        let request = fx.request.clone();
        let fetch = tokio::spawn(async move { pinned_fetch(&service, request).await });
        // Verified on arrival, then queued behind the held permit.
        while fx
            .metrics
            .fragment_admission_waits_total(AdmissionClass::Pinned)
            == 0
        {
            tokio::task::yield_now().await;
        }
        assert_eq!(fx.metrics.capability_rejects(CapabilityReject::Expired), 0);

        fx.clock.set(EXPIRES_NS);
        drop(held);
        let outcome = fetch.await.expect("fetch task");

        assert_eq!(
            fx.issued.issued(),
            0,
            "no store request for a dead capability"
        );
        let response = outcome.expect("an expired capability is refused in-band");
        assert_eq!(response.status, pb::status::Code::Timeout);
        assert_eq!(
            response.status_message,
            "fragment request refused: capability expired"
        );
        assert_eq!(response.accounting, QueryAccountingSnapshot::default());
        assert_eq!(
            fx.metrics.capability_rejects(CapabilityReject::Expired),
            1,
            "counted under the same reason verification uses"
        );
        assert_eq!(
            fx.metrics.fragment_requests_total(),
            0,
            "a refused request is not served, as at verification"
        );
    }

    /// A slice whose capability expires while its first store request is in
    /// flight issues no further store request, and ends in-band with a
    /// `TIMEOUT` summary.
    ///
    /// Mutation proof: answering a slice `run_until_deadline` stopped with a
    /// gRPC `deadline_exceeded` status again, as before #2385, fails the
    /// `expect` on the in-band response; deleting the `record_deadline_stop`
    /// call in `run_until_deadline` leaves the `pinned` stop counter at 0.
    #[tokio::test]
    async fn a_capability_that_expires_mid_run_stops_the_slice_before_its_next_store_request() {
        use ravel_object_store::fault::{Occurrence, Op};

        let fx = expiry_fixture("expires-mid-run").await;
        let gate = fx
            .fault
            .hold(Op::Get, Some(".cmt".to_string()), Occurrence::Nth(1));
        let service = fx.service.clone();
        let request = fx.request.clone();
        let fetch = tokio::spawn(async move { pinned_fetch(&service, request).await });
        gate.wait_until_held(1).await;
        assert_eq!(
            fx.issued.issued(),
            1,
            "the held record GET is the slice's first store request"
        );

        fx.clock.set(EXPIRES_NS);
        for id in gate.held() {
            gate.release(id);
        }
        let outcome = fetch.await.expect("fetch task");

        assert_eq!(
            fx.issued.issued(),
            1,
            "no store request is issued after the expiry"
        );
        let response = outcome.expect("a slice past its expiry ends in-band");
        assert_eq!(response.status, pb::status::Code::Timeout);
        assert_eq!(
            response.series_returned, 0,
            "no result read before the stop"
        );
        assert_eq!(
            fx.metrics.capability_rejects(CapabilityReject::Expired),
            0,
            "admitted live, so this is the run's bound, not a capability reject"
        );
        assert_eq!(
            fx.metrics
                .fragment_deadline_stops_total(AdmissionClass::Pinned),
            1,
            "the stop counts under its own class"
        );
        assert_eq!(
            fx.metrics
                .fragment_deadline_stops_total(AdmissionClass::Resolve),
            0
        );
    }

    /// A slice stopped at its expiry reports what it spent before the stop
    /// (issue #1723): its data GET was issued, and is counted at issue, before
    /// the expiry, so the `TIMEOUT` summary carries exactly that one request.
    ///
    /// Mutation proof: building the summary from a zero snapshot instead of
    /// the run's `spent` handle in `run_until_deadline` reads 0 requests.
    #[tokio::test]
    async fn a_slice_stopped_at_its_expiry_reports_the_request_it_had_issued() {
        use ravel_object_store::fault::{Occurrence, Op};

        let fx = expiry_fixture("expires-with-spend").await;
        let gate = fx
            .fault
            .hold(Op::Get, Some(fx.data_key.clone()), Occurrence::Nth(1));
        let service = fx.service.clone();
        let request = fx.request.clone();
        let fetch = tokio::spawn(async move { pinned_fetch(&service, request).await });
        gate.wait_until_held(1).await;
        assert_eq!(
            fx.issued.issued(),
            2,
            "the record GET, then the held data GET"
        );

        fx.clock.set(EXPIRES_NS);
        for id in gate.held() {
            gate.release(id);
        }
        let response = fetch
            .await
            .expect("fetch task")
            .expect("a slice past its expiry ends in-band");

        assert_eq!(response.status, pb::status::Code::Timeout);
        assert_eq!(
            response
                .accounting
                .s3_requests(ravel_types::accounting::AccountedOp::Get),
            1,
            "the data GET issued before the stop; the record GET is off the slice's budget"
        );
        assert_eq!(response.accounting.total_s3_requests(), 1);
    }

    /// Issue #2385 on the federation path: a Resolve request whose query
    /// deadline has already passed is refused in-band before any store
    /// request, and is not a capability reject (it carries no capability).
    ///
    /// Mutation proof: ignoring the request's `deadline_unix_ns` on the
    /// Resolve arm of `FragmentService::fetch` (the pre-#2385 unbounded run)
    /// serves the slice `Ok`.
    #[tokio::test]
    async fn a_federated_fetch_past_its_deadline_is_refused_before_any_store_request() {
        let fx = expiry_fixture("federated-past-deadline").await;
        let mut request = fx.resolve_request.clone();
        request.deadline_unix_ns = EXPIRY_NOW_NS;

        let response = fetch_decoded(
            &fx.service.with_role(FragmentListenerRole::PublicFederation),
            request,
            PEER_TOKEN,
        )
        .await
        .expect("refused in-band");

        assert_eq!(response.status, pb::status::Code::Timeout);
        assert_eq!(
            response.status_message,
            "federated fetch refused: the query's deadline has passed"
        );
        assert_eq!(fx.issued.issued(), 0, "no store request past the deadline");
        assert_eq!(fx.metrics.fragment_requests_total(), 0);
        for reason in CapabilityReject::ALL {
            assert_eq!(fx.metrics.capability_rejects(reason), 0);
        }
    }

    /// Issue #2385 on the federation path: an admitted Resolve slice stops at
    /// the query deadline the federating coordinator sent, issues no store
    /// request after it, and ends in-band with `TIMEOUT` carrying the data GET
    /// it had issued. The control run on a fresh fixture shows the same
    /// request, with its deadline still ahead, is served `Ok`.
    ///
    /// Mutation proof: as for the refusal test above, an unbounded Resolve run
    /// ends `Ok` with the series instead of `TIMEOUT`; deleting the
    /// `record_deadline_stop` call in `run_until_deadline`, or recording every
    /// stop as `Pinned`, leaves the `resolve` stop counter at 0.
    #[tokio::test]
    async fn a_federated_fetch_stops_at_its_deadline_and_reports_its_spend() {
        use ravel_object_store::fault::{Occurrence, Op};

        let control = expiry_fixture("federated-control").await;
        let served = fetch_decoded(
            &control
                .service
                .with_role(FragmentListenerRole::PublicFederation),
            control.resolve_request.clone(),
            PEER_TOKEN,
        )
        .await
        .expect("served");
        assert_eq!(
            served.status,
            pb::status::Code::Ok,
            "{}",
            served.status_message
        );
        assert_eq!(served.series_returned, 1);

        let fx = expiry_fixture("federated-mid-run").await;
        let gate = fx
            .fault
            .hold(Op::Get, Some(fx.data_key.clone()), Occurrence::Nth(1));
        let service = fx.service.with_role(FragmentListenerRole::PublicFederation);
        let request = fx.resolve_request.clone();
        let fetch = tokio::spawn(async move { fetch_decoded(&service, request, PEER_TOKEN).await });
        gate.wait_until_held(1).await;
        let issued_before_stop = fx.issued.issued();

        fx.clock.set(EXPIRES_NS);
        for id in gate.held() {
            gate.release(id);
        }
        let response = fetch
            .await
            .expect("fetch task")
            .expect("a federated slice past its deadline ends in-band");

        assert_eq!(response.status, pb::status::Code::Timeout);
        assert_eq!(response.series_returned, 0);
        assert_eq!(
            fx.issued.issued(),
            issued_before_stop,
            "no store request is issued after the deadline"
        );
        assert_eq!(
            response.accounting.total_s3_requests(),
            1,
            "the held data GET, counted at issue"
        );
        assert_eq!(
            fx.metrics
                .fragment_deadline_stops_total(AdmissionClass::Resolve),
            1,
            "the stop counts under its own class"
        );
        assert_eq!(
            fx.metrics
                .fragment_deadline_stops_total(AdmissionClass::Pinned),
            0
        );
        assert_eq!(
            control
                .metrics
                .fragment_deadline_stops_by_class()
                .map(|(_, stops)| stops),
            [0, 0],
            "a slice served before its deadline is no stop"
        );
    }

    /// A federating coordinator's link to the expiry fixture's peer: every
    /// Resolve request is answered by the fixture's own `FragmentService` under
    /// [`PEER_TOKEN`], after its deadline is recorded. The first request costs
    /// `first_spend`: the coordinator's paused tokio clock and the peer's
    /// clock both move by it before the peer answers.
    struct SpendingPeer {
        service: FragmentService,
        clock: Arc<SteppedClock>,
        first_spend: Duration,
        deadlines: Mutex<Vec<i64>>,
    }

    #[async_trait]
    impl SliceFetcher for SpendingPeer {
        async fn fetch(&self, request: pb::FetchRequest) -> Result<SliceResponse, DistribError> {
            let first = {
                let mut deadlines = self.deadlines.lock();
                deadlines.push(request.deadline_unix_ns);
                deadlines.len() == 1
            };
            if first {
                tokio::time::sleep(self.first_spend).await;
                let spent = i64::try_from(self.first_spend.as_nanos()).expect("small");
                self.clock.set(self.clock.now_ns() + spent);
            }
            fetch_decoded(&self.service, request, PEER_TOKEN)
                .await
                .map_err(|status| DistribError::Transport(status.to_string()))
        }
    }

    /// Issue #2385: every `match[]` selector of one metadata request sends a
    /// federated peer the request's own wall clock deadline, entry plus the
    /// request deadline, however much of it earlier selectors spent. The first
    /// selector spends 3 s of a 5 s deadline, more than half, so a deadline
    /// counted from the second selector's start with only the 2 s left (entry
    /// plus 2 s) is already behind the peer's clock (entry plus 3 s): the peer
    /// refuses it and the request fails `DeadlineExceeded`.
    ///
    /// Mutation proof: calling `resolve_series_with_budgets` with the remaining
    /// time in `resolve_matched_series` again, as before, records entry plus
    /// 2 s for the second selector and fails the request.
    #[tokio::test(start_paused = true)]
    async fn every_metadata_selector_sends_a_federated_peer_the_request_deadline() {
        let fx = expiry_fixture("metadata-selectors").await;
        let entry_ns = fx.clock.now_ns();
        let request_deadline = Duration::from_secs(5);
        let peer = Arc::new(SpendingPeer {
            service: fx.service.with_role(FragmentListenerRole::PublicFederation),
            clock: fx.clock.clone(),
            first_spend: Duration::from_secs(3),
            deadlines: Mutex::new(Vec::new()),
        });
        let federation =
            ravel_query::distrib::Federation::new(vec![ravel_query::distrib::RemoteCluster {
                name: "peer".to_string(),
                fetcher: peer.clone(),
                tenant: None,
                skip_unavailable: false,
                soft_timeout: Duration::from_secs(60),
            }]);
        let local: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let catalog =
            Arc::new(Catalog::new(local.clone(), CatalogConfig::default()).expect("catalog"));
        let engine = ravel_query::QueryEngine::new(
            catalog,
            local,
            ravel_query::EngineConfig {
                deadline: Duration::from_secs(60),
                ..ravel_query::EngineConfig::default()
            },
        )
        .with_federation(Arc::new(federation));
        let engine = Arc::new(engine);
        let controls = ravel_query::http::AppState::new(
            Arc::clone(&engine),
            Arc::new(ravel_query::http::StaticBearerTokenResolver::new(
                std::collections::HashMap::new(),
            )),
        )
        .controls();
        let request = ravel_query::http::MetadataRequest {
            selectors: vec!["m".to_string(), "{__name__=\"m\"}".to_string()],
            window: ravel_types::TimeRange {
                start_ns: 0,
                end_ns: 2 * HOUR_NS,
            },
            min_tokens: Vec::new(),
            deadline: request_deadline,
            allow_partial: false,
            now_ns: entry_ns,
            budgets: None,
        };

        let outcome = ravel_query::http::service::series(
            &controls,
            &engine,
            ravel_types::TenantId::new("coordinator".to_string()).hash(),
            None,
            &request,
        )
        .await;

        assert_eq!(
            *peer.deadlines.lock(),
            vec![entry_ns + 5_000_000_000; 2],
            "both selectors carry entry plus the 5 s request deadline"
        );
        let outcome = outcome.unwrap_or_else(|err| panic!("the request answers: {err:?}"));
        assert_eq!(outcome.series.len(), 1, "the peer's one series");
    }

    /// Issue #2385, the coordinator half: a remote worker that answers a slice
    /// `TIMEOUT` while the coordinator's own deadline is still ahead compared
    /// the query's wall-clock deadline on a clock running ahead. That does not
    /// end the query: the worker is not quarantined, and the slice is
    /// re-dispatched and then read locally, bounded by the coordinator's own
    /// deadline.
    ///
    /// Both live workers answer the same way, so the total attempt count is
    /// the re-dispatch check whichever of them ranks first. The coordinator's
    /// local fragment service reads through its own call counter, so a
    /// nonzero count there is the local read of the slice. The fragment stats
    /// entry carries both stopped attempts' spend plus the local read's.
    ///
    /// Mutation proof: keeping every `TIMEOUT` summary `Attempt::Keep` in
    /// `try_remote`, whatever the coordinator's deadline, ends the query with
    /// `DeadlineExceeded` and the `unwrap_or_else` below panics.
    #[tokio::test]
    async fn a_worker_timeout_before_the_coordinators_deadline_is_rerouted_without_quarantine() {
        const PAID: Spend = Spend {
            get_requests: 2,
            get_bytes: 6_144,
            raw_f64_pages: 0,
            raw_f64_bytes: 0,
        };
        let memory = Arc::new(MemoryStore::new());
        let tenant = ravel_types::TenantId::new("stopped-at-deadline".to_string());
        publish_metric(memory.as_ref(), &tenant, HOUR_NS).await;
        let now = 4 * HOUR_NS;
        let backing: Arc<dyn ObjectStoreBackend> = memory.clone();
        let local_store = Arc::new(IssuedCalls {
            inner: backing.clone(),
            calls: AtomicU64::new(0),
        });

        let (endpoint_a, tries_a, _keep_a) =
            spawn_scripted(PAID, pb::status::Code::Timeout, Ending::Summary).await;
        let (endpoint_b, tries_b, _keep_b) =
            spawn_scripted(PAID, pb::status::Code::Timeout, Ending::Summary).await;
        let worker = |id: u128, endpoint: &str| QueryWorkerRecord {
            process_id: uuid::Uuid::from_u128(id).to_string(),
            fragment_endpoint: endpoint.to_string(),
            protocol_version: codec::PROTOCOL_VERSION,
            started_unix_ns: 0,
        };
        let metrics = Arc::new(FragmentMetrics::new());
        let routing = Arc::new(RoutingSliceFetcher::new(
            Arc::new(OnceLock::new()),
            Arc::new(RwLock::new(Arc::new(vec![
                worker(7, &endpoint_a),
                worker(8, &endpoint_b),
            ]))),
            test_keys(),
            pinned_service(local_store.clone(), now),
            metrics.clone(),
            test_client_tls(),
        ));
        let distributed = Arc::new(ravel_query::distrib::Distributed::new(
            routing.clone(),
            ravel_query::distrib::partition::DistribThresholds {
                min_store_bytes: 0,
                min_segments: 0,
                max_parallel_slices: 1,
            },
        ));
        let catalog =
            Arc::new(Catalog::new(backing.clone(), CatalogConfig::default()).expect("catalog"));
        let engine =
            ravel_query::QueryEngine::new(catalog, backing, ravel_query::EngineConfig::default())
                .with_distributed(distributed);

        let request_deadline = Duration::from_secs(5);
        let t_ms = (HOUR_NS + 30_000_000_000) / 1_000_000;
        let sink = FragmentStatsSink::new();
        let outcome = with_fragment_stats(
            sink.clone(),
            engine.instant_with_stats(tenant.hash(), "m", t_ms, &[], now, request_deadline),
        )
        .await;

        let outcome = outcome.unwrap_or_else(|err| panic!("the slice is read elsewhere: {err:?}"));
        assert!(
            matches!(&outcome.0, ravel_promql::Value::Vector(samples) if samples.len() == 1),
            "the local read answers the one series: {:?}",
            outcome.0
        );
        assert_eq!(
            tries_a.load(Ordering::Relaxed) + tries_b.load(Ordering::Relaxed),
            2,
            "dispatched, then re-dispatched once"
        );
        assert!(
            local_store.issued() > 0,
            "the coordinator read the slice itself"
        );
        assert!(
            routing.quarantine.lock().is_empty(),
            "a worker whose clock runs ahead is alive, not quarantined"
        );
        assert_eq!(metrics.quarantine_marks_total(), 0);
        assert_eq!(metrics.slices_redispatched_total(), 1);
        assert_eq!(metrics.slices_fallback_total(), 1);
        let recorded = sink.take();
        assert_eq!(recorded.len(), 1, "one slice, one entry: {recorded:?}");
        assert_eq!(recorded[0].status, "fallback");
        assert!(
            recorded[0].bytes_reported > 2 * PAID.get_bytes,
            "both stopped attempts' spend rides on the local answer, plus its own: {}",
            recorded[0].bytes_reported
        );
    }

    /// A routing coordinator over `store` whose live worker set holds
    /// `endpoints` (and not itself), so every slice routes to them and a
    /// quarantine mark has a heartbeat stamp to record.
    fn coordinator_with_live(
        store: Arc<dyn ObjectStoreBackend>,
        now_ns: i64,
        endpoints: &[&str],
    ) -> RoutingSliceFetcher {
        let live = endpoints
            .iter()
            .enumerate()
            .map(|(i, endpoint)| QueryWorkerRecord {
                process_id: uuid::Uuid::from_u128(100 + i as u128).to_string(),
                fragment_endpoint: endpoint.to_string(),
                protocol_version: codec::PROTOCOL_VERSION,
                started_unix_ns: 0,
            })
            .collect();
        RoutingSliceFetcher::new(
            Arc::new(OnceLock::new()),
            Arc::new(RwLock::new(Arc::new(live))),
            test_keys(),
            pinned_service(store, now_ns),
            Arc::new(FragmentMetrics::new()),
            test_client_tls(),
        )
    }

    /// A deadline on the coordinator's monotonic clock a year away.
    fn far_deadline() -> tokio::time::Instant {
        tokio::time::Instant::now() + Duration::from_secs(365 * 24 * 3600)
    }

    /// A [`SliceFetcher`] that forwards to a routing coordinator and records
    /// each answering response's `carried_abandoned_spend`, so a query-level
    /// test can also see what the slice it folded said.
    struct CarriedRecorder {
        inner: RoutingSliceFetcher,
        carried: Mutex<Vec<bool>>,
    }

    impl CarriedRecorder {
        fn record(
            &self,
            result: Result<SliceResponse, DistribError>,
        ) -> Result<SliceResponse, DistribError> {
            if let Ok(response) = &result {
                self.carried.lock().push(response.carried_abandoned_spend);
            }
            result
        }
    }

    #[async_trait]
    impl SliceFetcher for CarriedRecorder {
        async fn fetch(&self, request: pb::FetchRequest) -> Result<SliceResponse, DistribError> {
            let result = self.inner.fetch(request).await;
            self.record(result)
        }

        async fn fetch_within(
            &self,
            request: pb::FetchRequest,
            deadline: tokio::time::Instant,
        ) -> Result<SliceResponse, DistribError> {
            let result = self.inner.fetch_within(request, deadline).await;
            self.record(result)
        }
    }

    /// Runs one instant query for metric `m` of `tenant` through a routing
    /// coordinator over `endpoints`, and returns the query's stats with every
    /// answering slice's `carried_abandoned_spend`.
    async fn routed_instant(
        store: Arc<dyn ObjectStoreBackend>,
        tenant: &ravel_types::TenantId,
        now: i64,
        endpoints: &[&str],
    ) -> (ravel_query::QueryStats, Vec<bool>) {
        let recorder = Arc::new(CarriedRecorder {
            inner: coordinator_with_live(store.clone(), now, endpoints),
            carried: Mutex::new(Vec::new()),
        });
        let distributed = Arc::new(ravel_query::distrib::Distributed::new(
            recorder.clone(),
            ravel_query::distrib::partition::DistribThresholds {
                min_store_bytes: 0,
                min_segments: 0,
                max_parallel_slices: 1,
            },
        ));
        let catalog =
            Arc::new(Catalog::new(store.clone(), CatalogConfig::default()).expect("catalog"));
        let engine =
            ravel_query::QueryEngine::new(catalog, store, ravel_query::EngineConfig::default())
                .with_distributed(distributed);
        let t_ms = (HOUR_NS + 30_000_000_000) / 1_000_000;
        let (value, stats) = engine
            .instant_with_stats(tenant.hash(), "m", t_ms, &[], now, Duration::from_secs(5))
            .await
            .unwrap_or_else(|err| panic!("the query answers: {err:?}"));
        assert!(
            matches!(&value, ravel_promql::Value::Vector(_)),
            "an instant vector: {value:?}"
        );
        let carried = recorder.carried.lock().clone();
        (stats, carried)
    }

    /// Issue #3789: a distributed slice that answers after one abandoned
    /// attempt carries that attempt's spend (issue #1723), says so on its
    /// response, and the query reports its estimate as excluding spend. A
    /// slice that answers on its first attempt does neither.
    ///
    /// The retried query's live set holds one worker, which answers
    /// `Unavailable` after spending `LOST`, so the slice is dispatched once and
    /// then read coordinator-local. The baseline routes the same slice local
    /// with no hop, so the retried query's accounting is the baseline's plus
    /// `LOST`, exactly.
    ///
    /// Mutation proof: not setting `carried_abandoned_spend` in
    /// `AttemptSpend::fold_into` fails the flag assertion; ignoring it in the
    /// engine's distributed fetch fails the `estimate_excludes_spend` one.
    #[tokio::test]
    async fn a_retried_slice_marks_its_spend_as_outside_the_estimate() {
        const LOST: Spend = Spend {
            get_requests: 3,
            get_bytes: 4_096,
            raw_f64_pages: 2,
            raw_f64_bytes: 16_384,
        };
        const ANSWERED: Spend = Spend {
            get_requests: 5,
            get_bytes: 8_192,
            raw_f64_pages: 7,
            raw_f64_bytes: 57_344,
        };
        let memory = Arc::new(MemoryStore::new());
        let tenant = ravel_types::TenantId::new("retried-slice-estimate".to_string());
        publish_metric(memory.as_ref(), &tenant, HOUR_NS).await;
        let now = 4 * HOUR_NS;
        let store: Arc<dyn ObjectStoreBackend> = memory;

        let (baseline, baseline_carried) = routed_instant(store.clone(), &tenant, now, &[]).await;
        assert_eq!(baseline_carried, vec![false], "one local slice, no retry");
        assert!(!baseline.estimate_excludes_spend);

        let (lost, lost_tries, _keep_lost) =
            spawn_scripted(LOST, pb::status::Code::Unavailable, Ending::Summary).await;
        let (retried, retried_carried) =
            routed_instant(store.clone(), &tenant, now, &[&lost]).await;
        assert_eq!(lost_tries.load(Ordering::Relaxed), 1, "dispatched once");
        assert_eq!(
            retried_carried,
            vec![true],
            "the answering response carries the abandoned attempt's spend"
        );
        assert_eq!(
            retried.accounting.total_s3_requests(),
            baseline.accounting.total_s3_requests() + LOST.get_requests,
            "requests: baseline {} + abandoned {}",
            baseline.accounting.total_s3_requests(),
            LOST.get_requests
        );
        assert_eq!(
            retried.accounting.total_s3_bytes(),
            baseline.accounting.total_s3_bytes() + LOST.get_bytes,
            "bytes: baseline {} + abandoned {}",
            baseline.accounting.total_s3_bytes(),
            LOST.get_bytes
        );
        assert_eq!(
            retried.page_stats.raw_f64_bytes,
            baseline.page_stats.raw_f64_bytes + LOST.raw_f64_bytes
        );
        assert!(
            retried.estimate_excludes_spend,
            "a slice carrying an abandoned attempt's spend is outside the estimate"
        );

        let (answered, answered_tries, _keep_answered) =
            spawn_scripted(ANSWERED, pb::status::Code::Ok, Ending::Summary).await;
        let (first, first_carried) =
            routed_instant(store.clone(), &tenant, now, &[&answered]).await;
        assert_eq!(answered_tries.load(Ordering::Relaxed), 1);
        assert_eq!(
            first_carried,
            vec![false],
            "a slice answered on its first attempt carries nothing else"
        );
        assert!(!first.estimate_excludes_spend);
    }

    /// Issue #2385: once the coordinator's own deadline has passed, a
    /// worker's `TIMEOUT` ends the slice. It is not re-dispatched, not read
    /// locally, and the worker is not quarantined; the slice's `fragments[]`
    /// entry says `timeout` and carries what the worker spent.
    ///
    /// Mutation proof: treating the deadline as never passed in `try_remote`
    /// sends the slice to a local read that answers `Ok`, so the response
    /// status assertion fails; recording `"ok"` for a `TIMEOUT` response in
    /// `record_fragment_stat` fails the entry's status assertion.
    #[tokio::test]
    async fn a_worker_timeout_after_the_coordinators_deadline_ends_the_slice() {
        const PAID: Spend = Spend {
            get_requests: 2,
            get_bytes: 6_144,
            raw_f64_pages: 0,
            raw_f64_bytes: 0,
        };
        let (store, now, request, _local_only) = one_slice_corpus("timeout-after-deadline").await;
        let (endpoint, tries, _keep) =
            spawn_scripted(PAID, pb::status::Code::Timeout, Ending::Summary).await;
        let routing = coordinator_with_live(store, now, &[&endpoint]);

        let sink = FragmentStatsSink::new();
        let result = with_fragment_stats(
            sink.clone(),
            routing.fetch_within(request, tokio::time::Instant::now()),
        )
        .await;

        let response = result.expect("the worker's TIMEOUT summary is the slice's answer");
        assert_eq!(response.status, pb::status::Code::Timeout);
        assert_eq!(tries.load(Ordering::Relaxed), 1);
        assert!(routing.quarantine.lock().is_empty());
        assert_eq!(routing.metrics.slices_redispatched_total(), 0);
        assert_eq!(routing.metrics.slices_fallback_total(), 0);
        let recorded = sink.take();
        assert_eq!(recorded.len(), 1, "{recorded:?}");
        assert_eq!(recorded[0].status, "timeout");
        assert_eq!(recorded[0].bytes_reported, PAID.get_bytes);
    }

    /// Issue #2385, mixed versions: a worker that predates the in-band
    /// `TIMEOUT` refuses a capability that has expired on the coordinator's
    /// clock with `Unauthenticated`. That says nothing about the worker's
    /// health, so it is never quarantined for it. Before the coordinator's
    /// own deadline the slice falls back to a local read; after it, the slice
    /// ends `TIMEOUT`.
    ///
    /// Mutation proof: deleting the expired-capability arm in `try_remote`
    /// classifies the refusal as a transport loss, which quarantines the
    /// worker, and the first half's quarantine assertion fails. Treating the
    /// coordinator's deadline as never passed reads the second half locally,
    /// and its status assertion fails.
    #[tokio::test]
    async fn an_older_workers_expired_capability_refusal_does_not_quarantine_it() {
        const NOTHING: Spend = Spend {
            get_requests: 0,
            get_bytes: 0,
            raw_f64_pages: 0,
            raw_f64_bytes: 0,
        };

        // Before the coordinator's deadline: read locally.
        let (store, now, mut request, _local_only) = one_slice_corpus("expired-cap-early").await;
        request.deadline_unix_ns = now;
        let (endpoint, tries, _keep) =
            spawn_scripted(NOTHING, pb::status::Code::Ok, Ending::RefuseUnauthenticated).await;
        let routing = coordinator_with_live(store, now, &[&endpoint]);
        let wire_bytes = AtomicU64::new(0);
        let (result, _endpoint, fell_back) = routing
            .dispatch(
                vec![Owner::Remote(endpoint)],
                request,
                &wire_bytes,
                Some(far_deadline()),
            )
            .await;
        let response = result.expect("the local read answers");
        assert_eq!(response.status, pb::status::Code::Ok);
        assert!(fell_back);
        assert_eq!(tries.load(Ordering::Relaxed), 1);
        assert!(
            routing.quarantine.lock().is_empty(),
            "an expired capability is not a dead worker"
        );
        assert_eq!(routing.metrics.quarantine_marks_total(), 0);

        // After it: the slice ends TIMEOUT, so the query fails as a deadline.
        let (store, now, mut request, _local_only) = one_slice_corpus("expired-cap-late").await;
        request.deadline_unix_ns = now;
        let (endpoint, tries, _keep) =
            spawn_scripted(NOTHING, pb::status::Code::Ok, Ending::RefuseUnauthenticated).await;
        let routing = coordinator_with_live(store, now, &[&endpoint]);
        let wire_bytes = AtomicU64::new(0);
        let (result, _endpoint, fell_back) = routing
            .dispatch(
                vec![Owner::Remote(endpoint)],
                request,
                &wire_bytes,
                Some(tokio::time::Instant::now()),
            )
            .await;
        let response = result.expect("the refusal ends the slice in-band");
        assert_eq!(response.status, pb::status::Code::Timeout);
        assert!(!fell_back);
        assert_eq!(tries.load(Ordering::Relaxed), 1);
        assert!(routing.quarantine.lock().is_empty());
        assert_eq!(routing.metrics.quarantine_marks_total(), 0);
    }

    /// The control for the test above: a worker that fails a slice whose
    /// deadline has not passed on the coordinator's clock is still
    /// quarantined, whether it refused the call `Unauthenticated` or the
    /// stream broke.
    ///
    /// Mutation proof: dropping the wall-clock check from the expired-
    /// capability arm in `try_remote` stops quarantining the `Unauthenticated`
    /// worker, and the first half fails.
    #[tokio::test]
    async fn a_failing_worker_before_the_wall_deadline_is_still_quarantined() {
        const NOTHING: Spend = Spend {
            get_requests: 0,
            get_bytes: 0,
            raw_f64_pages: 0,
            raw_f64_bytes: 0,
        };
        for (name, ending) in [
            ("refused-live-cap", Ending::RefuseUnauthenticated),
            ("broken-stream", Ending::BreakOnly),
        ] {
            let (store, now, mut request, _local_only) = one_slice_corpus(name).await;
            request.deadline_unix_ns = now + HOUR_NS;
            let (endpoint, tries, _keep) =
                spawn_scripted(NOTHING, pb::status::Code::Ok, ending).await;
            let routing = coordinator_with_live(store, now, &[&endpoint]);
            let wire_bytes = AtomicU64::new(0);
            let (result, _endpoint, fell_back) = routing
                .dispatch(
                    vec![Owner::Remote(endpoint.clone())],
                    request,
                    &wire_bytes,
                    Some(far_deadline()),
                )
                .await;
            result.unwrap_or_else(|err| panic!("{name}: the local read answers: {err:?}"));
            assert!(fell_back, "{name}");
            assert_eq!(tries.load(Ordering::Relaxed), 1, "{name}");
            assert_eq!(
                routing.quarantine.lock().get(&endpoint).copied(),
                Some(0),
                "{name}: the failing worker is quarantined at its stamp"
            );
            assert_eq!(routing.metrics.quarantine_marks_total(), 1, "{name}");
        }
    }

    /// The SQL lane's slice dials carry the same HTTP/2 keepalive as this
    /// lane's; ravel-sql cannot name these constants, so it keeps its own.
    #[cfg(feature = "flight-sql")]
    #[test]
    fn sql_lane_keepalive_matches_this_lane() {
        use ravel_sql::distributed::{
            SLICE_HTTP2_KEEPALIVE_INTERVAL, SLICE_HTTP2_KEEPALIVE_TIMEOUT,
            SLICE_HTTP2_KEEPALIVE_WHILE_IDLE,
        };
        assert_eq!(HTTP2_KEEPALIVE_INTERVAL, SLICE_HTTP2_KEEPALIVE_INTERVAL);
        assert_eq!(HTTP2_KEEPALIVE_TIMEOUT, SLICE_HTTP2_KEEPALIVE_TIMEOUT);
        assert_eq!(HTTP2_KEEPALIVE_WHILE_IDLE, SLICE_HTTP2_KEEPALIVE_WHILE_IDLE);
    }
}
