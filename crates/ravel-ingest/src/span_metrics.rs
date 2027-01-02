//! Self-observability counters for the span pipeline, the span-side
//! counterpart of [`crate::LogIngestMetrics`].
//!
//! # Counting convention
//!
//! Identical to [`crate::log_metrics`]'s, and worth restating because mixing
//! the timing conventions up misreads the numbers. Every counter here is a
//! monotonic process-global total with **no per-shard and no per-tenant
//! dimension**: a single [`SpanIngestMetrics`] is constructed once by the span
//! router and shared by every span shard actor through an `Arc`, so a value is
//! the sum across all shards and all tenants of this process.
//!
//! - **Attempt-time.** [`record_flush`](SpanIngestMetrics::record_flush) fires
//!   when a flush is *opened*, before the RSPAN build, the data-object PUT, or
//!   the commit-record PUT. A flush later abandoned is counted in both
//!   `flushes_by_*` **and** one of the `abandoned_*` counters.
//! - **Success-time.** `acks_ok`/`acks_err` are recorded when a flush's strict
//!   waiters are acked, i.e. at the flush's terminal outcome. They count
//!   strict-mode waiters only.
//! - **Data-PUT time.** `data_puts` counts a flush, under the trigger that
//!   opened it, once the PUT of its data object is accepted. A flush abandoned
//!   before or at that PUT is in `flushes_by_*` and not here; one abandoned at
//!   its commit-record PUT is in both.
//!
//! One field name differs from [`crate::LogIngestMetricsSnapshot`]'s, because
//! the unit differs: `buffered_spans_total`. There is no
//! `stream_id_collisions` counterpart: spans derive no identity that could
//! collide (see [`crate::SpanWriteError`]).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use ravel_types::TenantHash;

use crate::acked_rows::{AckedRowCounters, AckedRowsSnapshot};
use crate::attribution::TenantPutAttribution;
use crate::compat::{CompatRefusalCounters, CompatRefusalReason, CompatRefusalSnapshot};
use crate::data_puts::{DataPutCounters, DataPutsSnapshot};
use crate::flush_log::SlowLineLimiter;
use crate::flush_requests::{FlushPut, FlushStoreRequestCounters, FlushStoreRequestsSnapshot};
use crate::generation::HandBackReason;
use crate::metrics::{FlushTrigger, ShardSkew, ShardSkewStats};
use crate::unwritten_age::UnwrittenArrivals;

#[derive(Debug, Default)]
pub struct SpanIngestMetrics {
    /// Flushes opened because the tenant buffer reached `target_bytes`.
    /// Attempt-time: incremented at flush open, so it includes flushes later
    /// abandoned.
    flushes_by_size: AtomicU64,
    /// Flushes opened because the tenant buffer aged past `max_flush_delay`.
    /// Attempt-time, same as `flushes_by_size`.
    flushes_by_age: AtomicU64,
    /// Flushes opened because a tenant buffer below a non-zero
    /// `idle_flush_byte_floor` aged past the sub-floor hold,
    /// `max_flush_lifetime` less one `effective_flush_tick()` ([`FlushTrigger::AgeFloor`],
    /// ADR-1737 decision 6). Attempt-time.
    flushes_by_age_floor: AtomicU64,
    /// Flushes opened by a strict-arrival write ([`FlushTrigger::Arrival`],
    /// ADR-2793 decision 3). Never folded into `flushes_by_age`. Attempt-time.
    flushes_by_arrival: AtomicU64,
    /// Strict-arrival writes that found their tenant with a flush in flight on
    /// the shard and marked the buffer pending instead of opening a flush.
    arrival_coalesced: AtomicU64,
    /// Flushes opened by any [`FlushTrigger::Manual`] path: an explicit flush
    /// request, the shutdown drain, and the channel-close drop-path drain.
    flushes_manual: AtomicU64,
    /// Retried PUT attempts across both the data-object and commit-record
    /// paths. Excludes each path's first attempt.
    put_retries: AtomicU64,
    /// Flushes abandoned because a PUT exhausted its retry budget or
    /// `max_flush_lifetime` elapsed while the flush's own store calls were in
    /// flight ([`crate::SpanWriteError::Abandoned`]). A durability signal about
    /// the object store: the flush held a permit and its PUTs did not land in
    /// time. Split from `abandoned_queue_deadline`, which never reached a store
    /// call.
    abandoned_retry_exhausted: AtomicU64,
    /// Flushes abandoned because their flush-open deadline elapsed while still
    /// queued for a `max_inflight_flushes` permit, before any store call
    /// ([`crate::SpanWriteError::Abandoned`], issue #1739). A contention signal,
    /// distinct from `abandoned_retry_exhausted` so a deadline reached in the
    /// queue is not read as the store failing to accept a PUT. Also counts a
    /// flush whose lifetime, re-derived at permit grant, elapsed before its
    /// ADR-1702 write gate encode returned.
    abandoned_queue_deadline: AtomicU64,
    /// Flushes abandoned without a PUT because they were granted a
    /// `max_inflight_flushes` permit at or past their pinned ingest hour's end
    /// plus `max_flush_lifetime` ([`crate::SpanWriteError::Abandoned`],
    /// ADR-2708 D3), where publishing could land spans in a sealed hour.
    abandoned_hour_bound: AtomicU64,
    /// Buffers dropped at flush open because their provisioning view stayed
    /// untrusted for `max_flush_lifetime` with no provisioning read
    /// succeeding, and a read issued after the hold was spent failed, or
    /// `max_flush_lifetime` more passed with no read confirming the view, or
    /// a teardown drain did not confirm it (issue #4363): strict waiters get
    /// [`crate::SpanWriteError::Abandoned`], charges are refunded, nothing is
    /// written. Counted once per dropped buffer.
    abandoned_stale_provisioning: AtomicU64,
    /// Writes and flushes the `sys/compat` activation policy refused, by
    /// reason (ADR-4233): at admission, at permit grant, before a PUT
    /// attempt, or at the bucket fence. A refused flush stores no commit
    /// record. Read through the snapshot's `compat_publish_refused` field,
    /// which `ravel-server` does not yet render on `/metrics` (#4287).
    compat_publish_refused: CompatRefusalCounters,
    /// Flushes abandoned because the input could not be turned into a durable
    /// object at all: the RSPAN build, data-key derivation, or commit-record
    /// build failed ([`crate::SpanWriteError::SegmentBuild`]). A client
    /// signal: identical input will fail again.
    abandoned_input_rejected: AtomicU64,
    /// Flushes whose ADR-1702 write gate encode returned no result, because
    /// the job panicked or the runtime cancelled it
    /// ([`crate::SpanWriteError::ShardUnavailable`]). Nothing was stored and
    /// the buffered spans are dropped. A server fault, kept out of the
    /// `abandoned_*` family; the shard keeps running, so `shard_deaths` does
    /// not move either.
    flush_gate_faults: AtomicU64,
    /// Cumulative bytes admitted into shard buffers at enqueue time.
    buffered_bytes_total: AtomicU64,
    /// Cumulative span count admitted into shard buffers at enqueue time.
    buffered_spans_total: AtomicU64,
    /// Strict-mode waiters acked with a commit token (success-time).
    acks_ok: AtomicU64,
    /// Strict-mode waiters acked with a [`crate::SpanWriteError`]
    /// (success-time).
    acks_err: AtomicU64,
    /// Distinct span shard actors observed dead by the router. Counted once
    /// per shard of each live shard-actor set on the first observation, so it
    /// is bounded by the sum of those sets' shard counts (one set per distinct
    /// active `shard_count`).
    shard_deaths: AtomicU64,
    /// Shards condemned and no longer serving (issue #1691): a span shard is
    /// condemned on its first death, so this moves with `shard_deaths`. The
    /// counter to alert on; docs/ingest.md, Log pipeline and Span pipeline,
    /// has the full rule.
    shards_condemned: AtomicU64,
    /// Flush-open stamps raised to this writer's monotonic floor because the
    /// injected clock read below the previous stamp (ADR-1307), the
    /// span-pipeline counterpart of [`crate::IngestMetrics`]'s own counter.
    /// Intended for Prometheus export under the name
    /// `ravel_ingest_clock_regressions_total` (#1473).
    clock_regressions: AtomicU64,
    /// Flushes refused because the backwards step exceeded the monotonic hold
    /// bound `MAX_FLUSH_CLOCK_HOLD_NS` (ADR-1307): counted separately from
    /// `clock_regressions` (absorbed). Intended for Prometheus export under the
    /// name `ravel_ingest_clock_regressions_refused_total` (#1473).
    clock_regressions_refused: AtomicU64,
    /// Flushes refused because the raw flush-open reading lagged the object
    /// store's observed clock by more than the clock-skew allowance (ADR-1685):
    /// the writer's clock is slow enough to publish into a sealed ingest hour.
    /// Intended for Prometheus export under the name
    /// `ravel_ingest_clock_lag_refused_total`.
    clock_lag_refused: AtomicU64,
    /// Flush-open attempts that found no store-clock observation yet, so the
    /// ADR-1685 lag check could not run and the flush proceeded unchecked. The
    /// counter is cumulative and never resets, so the wiring-defect signal is a
    /// value still GROWING past a process's first minute, not a nonzero one:
    /// the attempts made before the first response was observed are expected,
    /// and they stay in the total for the life of the process. Growth is a
    /// wiring defect only against a store that observes a clock at all: a
    /// `MemoryStore` reports none unless a test sets one, so on a deployment
    /// backed by it this counter grows by design. Intended for
    /// Prometheus export under the name
    /// `ravel_ingest_clock_lag_unchecked_total`.
    clock_lag_unchecked: AtomicU64,
    /// Flush-open attempts on a teardown drain that found a lagging reading and
    /// went on with the ADR-1685 check bypassed.
    /// A lag refusal re-anchors nothing (unlike a regression refusal), so every
    /// enforced pass of a drain reads the same lag and refuses again, and on a
    /// `Shutdown` or channel-close drain the bypass passes run the flush anyway
    /// rather than strand acknowledged buffered-mode rows (the ADR-1685
    /// teardown amendment carries the argument). It counts the
    /// bypass, not the publication: the ADR-1307 floor still applies on a
    /// bypass pass. Those rows land in an ingest hour
    /// the fold may already have sealed, invisible to token-less reads until a
    /// HEAD rebuild, which is recoverable where the drop is not. Nonzero means a
    /// writer was shut down with a lagging clock: fix the host clock, and rebuild
    /// the catalog HEAD if a token-less read is missing the rows. Logged at WARN
    /// beside this bump, naming the lag. Intended for Prometheus export under the
    /// name `ravel_ingest_clock_lag_bypassed_at_shutdown_total`.
    clock_lag_bypassed_at_shutdown: AtomicU64,
    /// Tenants still buffered after a TEARDOWN `flush_all` (`Shutdown`, channel
    /// close) exhausted its bounded retry passes (ADR-1307 finding F1): a lost
    /// acknowledged buffered-mode write on a graceful teardown. Nonzero is a
    /// durability defect, logged at ERROR beside this bump. Residue on a
    /// `FlushNow` drain is not counted here: the actor keeps running with those
    /// tenants buffered, so the next trigger retries them and nothing is lost
    /// (logged at WARN instead).
    ///
    /// An ADR-1685 lag refusal on its own never reaches here: a teardown
    /// drain's bypass passes disable that check and publish
    /// (`clock_lag_bypassed_at_shutdown`), so teardown residue takes
    /// [`crate::MAX_FLUSH_ALL_PASSES`] consecutive backwards steps past the
    /// hold bound on the bypass passes' own readings, which that constant and
    /// the ADR-1685 teardown amendment spell out.
    flush_all_residue_tenants: AtomicU64,
    /// Multi-shard Strict writes that returned
    /// [`crate::SpanWriteError::PartialWrite`] (issue #1130): at least one shard
    /// committed durably and at least one sibling then failed in the same
    /// `write()` call. A nonzero value means some clients saw an error,
    /// retryable exactly when the wrapped `SpanWriteError` is, for data
    /// already durable on the committed shards; a client that does retry
    /// re-ingests those shards' spans, and like logs spans have no read-time
    /// dedup, so that retry duplicates them. An idempotency key does not help
    /// here: a partial commit writes no marker (see
    /// docs/consistency-model.md). The metrics and log pipelines keep the
    /// same counter.
    partial_writes: AtomicU64,
    /// Writes refused at the flush deferral cap
    /// ([`crate::SpanWriteError::DeferralCapReached`]), the span-side copy of
    /// [`crate::IngestMetrics`]'s counter of the same name.
    deferral_cap_refused: AtomicU64,
    /// Flushes failed closed on a stale provisioning view (ADR-0052 section 3),
    /// the span-pipeline counterpart of `IngestMetrics::stale_provisioning_flushes`.
    stale_provisioning_flushes: AtomicU64,
    /// Writes routed on a last-known-good provisioning view inside the
    /// bounded grace window (ADR-0052 degraded-safe fallback), the
    /// span-pipeline counterpart of `IngestMetrics::grace_extended_stale_flushes`.
    grace_extended_stale_flushes: AtomicU64,
    /// Failed provisioning-record reads this router issued (issue #3653), by
    /// cause, shared with the router's `GenerationSwitch`, which counts them.
    /// One per failed GET, not per refused write: inside a read backoff
    /// window a refused write issues no read.
    provisioning_read_failures: Arc<crate::read_backoff::ProvisioningReadFailures>,
    /// Flushes handed back instead of written outside the scan set of the hour
    /// they pinned (ADR-1642 scan-set amendment), the span-pipeline
    /// counterpart of `IngestMetrics::rerouted_flushes`.
    rerouted_flushes: AtomicU64,
    /// The counterpart of `IngestMetrics::rerouted_flushes_retired_index`.
    rerouted_flushes_retired_index: AtomicU64,
    /// The counterpart of `IngestMetrics::rerouted_flushes_generation_mismatch`.
    rerouted_flushes_generation_mismatch: AtomicU64,
    /// The counterpart of `IngestMetrics::hand_back_failures`.
    hand_back_failures: AtomicU64,
    /// The counterpart of `IngestMetrics::teardown_unscanned_writes`.
    teardown_unscanned_writes: AtomicU64,
    /// The counterpart of `IngestMetrics::generation_mismatch_written_in_place`.
    generation_mismatch_written_in_place: AtomicU64,
    /// Per-shard count of flushes whose flush task has been spawned but has
    /// not yet acked its waiters (ADR-0067 decisions 1-2, the span-pipeline
    /// counterpart of [`crate::IngestMetrics`]'s own gauge), counted from the
    /// moment the buffer leaves the actor: a task still waiting for its
    /// `max_inflight_flushes` permit is included, because it holds a flush
    /// window of memory and its ADR-0069 byte charge exactly as an executing
    /// one does (ADR-1642). So this can exceed `max_inflight_flushes` per
    /// shard: the bound caps concurrent execution, not how many flushes are
    /// spawned and waiting. Keyed by shard
    /// index; a shard with no flush in flight has no entry, equivalent to 0.
    /// Not part of [`SpanIngestMetricsSnapshot`]'s flat counters because it is
    /// a gauge with a per-shard dimension, unlike everything else here; read it
    /// via [`SpanIngestMetrics::in_flight_flushes_by_shard`].
    in_flight_flushes: Mutex<HashMap<u32, i64>>,
    /// `flushes_by_size` split by shard, incremented at the same site. Keyed
    /// by shard index; a shard that never size-flushed has no entry. Read via
    /// [`SpanIngestMetrics::size_flushes_by_shard`].
    size_flushes_by_shard: Mutex<HashMap<u32, u64>>,
    /// Per-shard ingest-skew accounting (issue #865), the span-pipeline
    /// counterpart of [`crate::IngestMetrics`]'s own and
    /// [`crate::LogIngestMetrics`]'s own. All three spans (on-actor,
    /// flush-permit-wait, off-actor) are recorded on this pipeline (ADR-1692
    /// decision 5), and the queued-flush gauge and deferred-trigger counter
    /// at the queued-flush cap (issue #1740).
    ///
    /// Preallocated by [`SpanIngestMetrics::new`]; `default()` allocates none
    /// and therefore records nothing, exactly as [`crate::IngestMetrics`] does.
    shard_skew: ShardSkew,
    /// Bounded-cardinality per-tenant PUT attribution (ADR-0076 decision 2),
    /// the span-pipeline counterpart of [`crate::IngestMetrics`]'s own. Carries
    /// a per-tenant dimension, so it stays bounded by a top-K cap rather than
    /// an unbounded label, and is read via
    /// [`SpanIngestMetrics::tenant_put_attribution`] rather than folded into the
    /// `Copy` snapshot. See [`crate::attribution`] for the policy.
    put_attribution: TenantPutAttribution,
    /// Rows acknowledged in buffered mode: lost, by cause, and not yet
    /// written (ADR-5479 decision 5). Counts rows, where the `abandoned_*`
    /// counters count flushes of either mode.
    acked_rows: AckedRowCounters,
    /// The arrivals behind the oldest unwritten age, which needs a clock to
    /// read and so is the router's to answer (ADR-5567 task 7a).
    unwritten_arrivals: UnwrittenArrivals,
    /// Data objects put and their body bytes, by flush trigger (ADR-5559
    /// decision 3). Data-PUT time, unlike `flushes_by_*`.
    data_puts: DataPutCounters,
    /// HTTP requests of the flushes' data and commit calls (ADR-5567 task 1b),
    /// added when a call ends.
    flush_store_requests: FlushStoreRequestCounters,
    /// Not a metric: the limit on the `flush upload slow` lines, kept here
    /// because every shard actor of the router shares this value.
    slow_lines: SlowLineLimiter,
}

/// Point-in-time copy of [`SpanIngestMetrics`] for scraping. See the
/// [module docs](self) for each field's timing convention.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SpanIngestMetricsSnapshot {
    pub flushes_by_size: u64,
    pub flushes_by_age: u64,
    pub flushes_by_age_floor: u64,
    pub flushes_by_arrival: u64,
    pub arrival_coalesced: u64,
    pub flushes_manual: u64,
    pub put_retries: u64,
    pub abandoned_retry_exhausted: u64,
    /// Flushes abandoned by their flush-open deadline while queued for a permit,
    /// before any store call (issue #1739). Distinct from
    /// `abandoned_retry_exhausted` (a store failure).
    pub abandoned_queue_deadline: u64,
    /// Flushes abandoned without a PUT because their permit was granted past
    /// their pinned hour's end plus `max_flush_lifetime` (ADR-2708 D3).
    pub abandoned_hour_bound: u64,
    /// Buffers dropped because their provisioning view stayed untrusted for
    /// `max_flush_lifetime` with no provisioning read succeeding, and a read
    /// issued after the hold was spent failed, or `max_flush_lifetime` more
    /// passed with no read confirming the view, or a teardown drain did not
    /// confirm it (issue #4363).
    pub abandoned_stale_provisioning: u64,
    /// Publishes the `sys/compat` activation policy refused, by reason.
    pub compat_publish_refused: CompatRefusalSnapshot,
    pub abandoned_input_rejected: u64,
    /// Flushes whose write gate encode returned no result (the job panicked
    /// or was cancelled). Not an `abandoned_*` cause.
    pub flush_gate_faults: u64,
    pub buffered_bytes_total: u64,
    pub buffered_spans_total: u64,
    pub acks_ok: u64,
    pub acks_err: u64,
    pub shard_deaths: u64,
    /// Shards condemned on their first death (issue #1691; docs/ingest.md, Span
    /// pipeline). Exported as `ravel_ingest_shards_condemned_total`.
    pub shards_condemned: u64,
    /// Flush-open stamps raised to this writer's monotonic floor after a
    /// backwards clock step (ADR-1307). Intended for export as
    /// `ravel_ingest_clock_regressions_total` (#1473).
    pub clock_regressions: u64,
    /// Flushes refused because the backwards step exceeded the monotonic hold
    /// bound (ADR-1307). Intended for export as
    /// `ravel_ingest_clock_regressions_refused_total` (#1473).
    pub clock_regressions_refused: u64,
    /// Flushes refused because the raw flush-open reading lagged the store's
    /// observed clock beyond the clock-skew allowance (ADR-1685). Intended for
    /// export as `ravel_ingest_clock_lag_refused_total`.
    pub clock_lag_refused: u64,
    /// Flush-open attempts made before any store-clock observation, so the
    /// ADR-1685 lag check did not run. Intended for export as
    /// `ravel_ingest_clock_lag_unchecked_total`.
    pub clock_lag_unchecked: u64,
    /// Flush-open attempts a teardown drain made with the ADR-1685 lag check
    /// bypassed, rather than strand acknowledged buffered-mode rows the check
    /// refuses on every enforced pass. Counts the bypass, not the publication:
    /// the ADR-1307 floor still applies to such an attempt and can refuse it,
    /// in which case a later bypass pass publishes. Intended for export as
    /// `ravel_ingest_clock_lag_bypassed_at_shutdown_total`.
    pub clock_lag_bypassed_at_shutdown: u64,
    /// Tenants left buffered after a teardown `flush_all` (`Shutdown`, channel
    /// close) exhausted its retry passes (ADR-1307 finding F1): a lost
    /// acknowledged buffered-mode write on a graceful teardown. Nonzero is a
    /// durability defect. A `FlushNow` drain does not bump it (the actor keeps
    /// running and retries the residue).
    pub flush_all_residue_tenants: u64,
    /// Multi-shard Strict writes returned as
    /// [`crate::SpanWriteError::PartialWrite`] (issue #1130): a partial
    /// multi-shard commit. Exported as `ravel_ingest_partial_writes_total`.
    pub partial_writes: u64,
    /// Writes refused at the flush deferral cap. Exported as
    /// `ravel_ingest_deferral_cap_refused_total`.
    pub deferral_cap_refused: u64,
    pub stale_provisioning_flushes: u64,
    pub grace_extended_stale_flushes: u64,
    /// Failed provisioning-record reads whose GET failed, exported as
    /// `ravel_ingest_provisioning_read_failures_total{cause="store"}`.
    pub provisioning_read_failures_store: u64,
    /// Failed provisioning-record reads whose record did not decode or failed
    /// its checked read, exported with `cause="decode"`.
    pub provisioning_read_failures_decode: u64,
    /// Flushes handed back instead of written outside the scan set, or into
    /// an hour another generation owns (ADR-1642 scan-set amendment), for
    /// every [`HandBackReason`].
    pub rerouted_flushes: u64,
    /// The hand-backs whose reason was [`HandBackReason::RetiredIndex`], read
    /// from their own counter.
    pub rerouted_flushes_retired_index: u64,
    /// The hand-backs whose reason was [`HandBackReason::GenerationMismatch`],
    /// read from their own counter.
    pub rerouted_flushes_generation_mismatch: u64,
    /// Hand-back episodes that kept rows in the source buffer: a
    /// retired-index target not live or closed, or a generation-mismatch
    /// target's mailbox full. Exported as
    /// `ravel_ingest_hand_back_failures_total`.
    pub hand_back_failures: u64,
    /// Teardown flushes written in place outside the scan set. Exported as
    /// `ravel_ingest_teardown_unscanned_writes_total`.
    pub teardown_unscanned_writes: u64,
    /// Buffers written in place into an hour another generation owns, after
    /// a generation-mismatch hand-back could not deliver. Exported as
    /// `ravel_ingest_generation_mismatch_in_place_writes_total`.
    pub generation_mismatch_written_in_place: u64,
    /// Sum across shards of [`SpanIngestMetrics::in_flight_flushes_by_shard`]
    /// at snapshot time. The per-shard breakdown does not fit this struct's
    /// flat Copy shape; call `in_flight_flushes_by_shard` directly for that.
    pub in_flight_flushes_total: u64,
    /// Sum across shards of `flush_permit_wait_ns` from
    /// [`SpanIngestMetrics::shard_skew_by_shard`] at snapshot time: total
    /// injected-`Clock` nanoseconds every flush task has spent waiting on its
    /// shard's `max_inflight_flushes` semaphore. The per-shard breakdown does
    /// not fit this struct's flat Copy shape; call `shard_skew_by_shard`
    /// directly for that.
    pub flush_permit_wait_ns_total: u64,
    /// Sum across shards of `flushes_queued` from
    /// [`SpanIngestMetrics::shard_skew_by_shard`] at snapshot time: flush tasks
    /// spawned and not yet reaped, the quantity
    /// [`crate::IngestConfig::max_queued_flushes`] caps per shard (issue
    /// #1740). A gauge, so this sum is point-in-time and can fall. It can read
    /// above `shard_count * max_queued_flushes`: a buffer over its memory
    /// backstop spawns past the cap. The per-shard breakdown does not fit this
    /// struct's flat Copy shape; call `shard_skew_by_shard` directly for that.
    pub flushes_queued_total: u64,
    /// Sum across shards of `flush_trigger_deferred` from
    /// [`SpanIngestMetrics::shard_skew_by_shard`] at snapshot time: size and
    /// age flush triggers refused because the shard was already at
    /// `max_queued_flushes` (issue #1740) or the tenant at its per-tenant
    /// flush share (ADR-2708 D3). Cumulative. The per-shard breakdown
    /// does not fit this struct's flat Copy shape; call `shard_skew_by_shard`
    /// directly for that.
    pub flush_trigger_deferred_total: u64,
    /// Pending strict-mode acks outstanding against the router's
    /// [`crate::PendingAckBudget`] (ADR-2793 decision 4). A gauge. Always 0 from
    /// a bare [`SpanIngestMetrics::snapshot`], which has no budget to read;
    /// populated by [`crate::SpanIngestRouter::metrics_snapshot`], the
    /// router-level accessor that composes this snapshot with its own budget's
    /// `held()`.
    pub pending_strict_acks: u64,
    /// Strict writes refused a pending-ack permit because
    /// [`Self::pending_strict_acks`] was already at the budget's ceiling (the
    /// limit given to `PendingAckBudget::new`). Cumulative. Same populate-only-
    /// through-the-router caveat as `pending_strict_acks`.
    pub pending_ack_shed: u64,
    /// Spans acknowledged in buffered mode: lost, by cause, and not yet
    /// written (ADR-5479 decision 5). The span pipeline leaves
    /// `shutdown_overrun` and `merge_refused` at 0.
    pub acked_rows: AckedRowsSnapshot,
    /// Data objects put and their body bytes, by the trigger of the flush
    /// that put them (ADR-5559 decision 3). A flush abandoned before its data
    /// PUT, or whose data PUT failed, is not in it.
    pub data_puts: DataPutsSnapshot,
    /// HTTP requests sent by the flushes' data and commit calls, store client
    /// retries included (ADR-5567 task 1b). A call is added when it returns or
    /// is cut off at the flush deadline.
    pub flush_store_requests: FlushStoreRequestsSnapshot,
}

impl SpanIngestMetrics {
    /// Metrics for a span router whose generation-0 set has `shard_count`
    /// shards. Preallocates the lock-free per-shard skew accumulator (issue
    /// #865) so the flush-permit-wait record indexes straight into the slice
    /// with no lock; see [`crate::metrics::SHARD_SKEW_CAPACITY`] for why the
    /// capacity is not `shard_count`.
    ///
    /// `SpanIngestMetrics::default()` allocates none, matching
    /// [`crate::IngestMetrics::default`], which suits the tests and sinks that
    /// never read the per-shard counters.
    pub fn new(shard_count: u32) -> Self {
        SpanIngestMetrics {
            shard_skew: ShardSkew::with_capacity(shard_count),
            ..Default::default()
        }
    }

    /// One `Write` message sent by the router into shard `shard`'s channel
    /// (issue #1692), the span-pipeline counterpart of
    /// [`crate::LogIngestMetrics::record_shard_enqueued`]. Enqueue-time, so
    /// `messages_enqueued - messages_processed` is the depth still in the
    /// channel.
    pub(crate) fn record_shard_enqueued(&self, shard: u32) {
        self.shard_skew.record_enqueued(shard);
    }

    /// One write message pulled and handled by shard `shard`'s actor, plus the
    /// injected-`Clock` nanoseconds the actor spent handling it, excluding both
    /// the flush that runs off the actor and any flush-permit wait nested
    /// inside the call (ADR-1692 decision 5, the span-pipeline counterpart of
    /// [`crate::LogIngestMetrics::record_shard_processed`]).
    pub(crate) fn record_shard_processed(&self, shard: u32, on_actor_ns: u64) {
        self.shard_skew.record_processed(shard, on_actor_ns);
    }

    /// One flush task's injected-`Clock` wait on shard `shard`'s
    /// `max_inflight_flushes` semaphore (issue #865), the span-pipeline
    /// counterpart of [`crate::LogIngestMetrics`]'s own. Recorded inside the
    /// spawned flush task, where the acquire happens: a rising figure means
    /// tasks are queuing for a permit while the actor keeps draining.
    pub(crate) fn record_shard_flush_permit_wait_ns(&self, shard: u32, wait_ns: u64) {
        self.shard_skew.record_flush_permit_wait_ns(shard, wait_ns);
    }

    /// One completed flush task's injected-`Clock` nanoseconds, attributed to
    /// the shard it flushed (ADR-1692 decision 5, the span-pipeline
    /// counterpart of [`crate::LogIngestMetrics::record_shard_off_actor_ns`]).
    /// Bracketed inside the spawned task with the permit already held, so it
    /// re-counts neither `on_actor_ns` nor the permit wait that preceded the
    /// spawn.
    pub(crate) fn record_shard_off_actor_ns(&self, shard: u32, off_actor_ns: u64) {
        self.shard_skew.record_off_actor_ns(shard, off_actor_ns);
    }

    /// Shard `shard`'s current spawned-but-unreaped flush-task count, the
    /// quantity `IngestConfig::max_queued_flushes` caps (issue #1740).
    /// Published by the shard actor wherever its flush set changes length, so
    /// the gauge reflects what the next trigger will be tested against.
    pub(crate) fn record_shard_flushes_queued(&self, shard: u32, queued: u64) {
        self.shard_skew.record_flushes_queued(shard, queued);
    }

    /// One size or age flush trigger refused because shard `shard` was already
    /// at its queued-flush cap (issue #1740). The rows stay buffered for the
    /// next tick.
    pub(crate) fn record_shard_flush_trigger_deferred(&self, shard: u32) {
        self.shard_skew.record_flush_trigger_deferred(shard);
    }

    /// Sum across shards of `flush_trigger_deferred`, one relaxed atomic load
    /// per shard (ADR-3718 D1).
    pub fn flush_trigger_deferred_total(&self) -> u64 {
        self.shard_skew.flush_trigger_deferred_total()
    }

    /// Point-in-time per-shard skew figures, sorted by shard index (issue
    /// #865), the span counterpart of
    /// [`crate::IngestMetrics::shard_skew_by_shard`]. A shard with no recorded
    /// activity is simply absent; see the field doc on `shard_skew`.
    pub fn shard_skew_by_shard(&self) -> Vec<(u32, ShardSkewStats)> {
        self.shard_skew.by_shard()
    }

    pub(crate) fn record_flush(&self, trigger: FlushTrigger) {
        let counter = match trigger {
            FlushTrigger::Size => &self.flushes_by_size,
            // The span shard actor has no adaptive-delay trigger of its own
            // (ADR-0067 decisions 1-3 scope to the metrics pipeline only);
            // this arm exists only so the shared `FlushTrigger` enum stays
            // exhaustive here, and is never reached from this actor.
            FlushTrigger::Age | FlushTrigger::AgeAdaptive => &self.flushes_by_age,
            FlushTrigger::AgeFloor => &self.flushes_by_age_floor,
            FlushTrigger::Arrival => &self.flushes_by_arrival,
            FlushTrigger::Manual => &self.flushes_manual,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    /// Counts one size flush against `shard`, beside the router-wide
    /// `flushes_by_size` that [`SpanIngestMetrics::record_flush`] keeps.
    pub(crate) fn record_shard_size_flush(&self, shard: u32) {
        let mut map = self
            .size_flushes_by_shard
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *map.entry(shard).or_insert(0) += 1;
    }

    /// Per-shard size-flush counts, sorted by shard index. A shard that never
    /// size-flushed is absent, equivalent to 0.
    pub fn size_flushes_by_shard(&self) -> Vec<(u32, u64)> {
        let map = self
            .size_flushes_by_shard
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut counts: Vec<(u32, u64)> = map.iter().map(|(&s, &c)| (s, c)).collect();
        counts.sort_unstable_by_key(|&(shard, _)| shard);
        counts
    }

    pub(crate) fn record_arrival_coalesced(&self) {
        self.arrival_coalesced.fetch_add(1, Ordering::Relaxed);
    }

    /// Attribute one completed flush's PUTs to `tenant` (success-time,
    /// ADR-0076 decision 2). Called from the terminal success path of
    /// `span_shard.rs`'s `run_flush`, after both PUTs have landed.
    pub(crate) fn record_flush_puts(&self, tenant: TenantHash) {
        self.put_attribution.record_flush(tenant);
    }

    /// The bounded-cardinality per-tenant PUT attribution (ADR-0076 decision
    /// 2). Reachable from `SpanIngestRouter` through
    /// [`crate::SpanIngestRouter::metrics`].
    pub fn tenant_put_attribution(&self) -> &TenantPutAttribution {
        &self.put_attribution
    }

    /// The counts of rows acknowledged in buffered mode, for the router's
    /// enqueue, the shard's commit and loss sites, and the server's count of
    /// a shutdown overrun.
    pub fn acked_rows(&self) -> &AckedRowCounters {
        &self.acked_rows
    }

    /// What each shard actor publishes as its oldest unwritten arrival.
    pub(crate) fn unwritten_arrivals(&self) -> &UnwrittenArrivals {
        &self.unwritten_arrivals
    }

    /// One data object of `object_bytes` put by a flush `trigger` opened.
    pub(crate) fn record_data_put(&self, trigger: FlushTrigger, object_bytes: u64) {
        self.data_puts.record(trigger, object_bytes);
    }

    /// One attempt of a flush's `put` call ended after `requests` HTTP
    /// requests.
    pub(crate) fn record_flush_store_requests(&self, put: FlushPut, requests: u64) {
        self.flush_store_requests.record(put, requests);
    }

    /// The limit on this router's `flush upload slow` lines.
    pub(crate) fn slow_lines(&self) -> &SlowLineLimiter {
        &self.slow_lines
    }

    pub(crate) fn record_put_retry(&self) {
        self.put_retries.fetch_add(1, Ordering::Relaxed);
    }

    /// A flush abandoned by retry-budget or lifetime exhaustion while its own
    /// store calls were in flight ([`crate::SpanWriteError::Abandoned`]): a
    /// durability signal, retryable.
    pub(crate) fn record_abandoned_retry_exhausted(&self) {
        self.abandoned_retry_exhausted
            .fetch_add(1, Ordering::Relaxed);
    }

    /// A flush abandoned because its flush-open deadline elapsed while it was
    /// queued for a permit, before any store call
    /// ([`crate::SpanWriteError::Abandoned`], issue #1739): a contention signal,
    /// retryable.
    pub(crate) fn record_abandoned_queue_deadline(&self) {
        self.abandoned_queue_deadline
            .fetch_add(1, Ordering::Relaxed);
    }

    /// A write refused at admission, or a flush refused at permit grant,
    /// before a PUT attempt, or at the bucket fence, by the `sys/compat`
    /// activation policy (ADR-4233).
    pub(crate) fn record_compat_refused(&self, reason: CompatRefusalReason) {
        self.compat_publish_refused.record(reason);
    }

    /// A flush abandoned without a PUT because its permit was granted past its
    /// pinned hour's end plus `max_flush_lifetime`
    /// ([`crate::SpanWriteError::Abandoned`], ADR-2708 D3): retryable.
    pub(crate) fn record_abandoned_hour_bound(&self) {
        self.abandoned_hour_bound.fetch_add(1, Ordering::Relaxed);
    }

    /// One buffer dropped because its provisioning view stayed untrusted for
    /// `max_flush_lifetime` and a read issued after the hold was spent failed,
    /// or `max_flush_lifetime` more passed with no read confirming the view,
    /// or a teardown drain did not confirm it (issue #4363).
    pub(crate) fn record_abandoned_stale_provisioning(&self) {
        self.abandoned_stale_provisioning
            .fetch_add(1, Ordering::Relaxed);
    }

    /// A flush abandoned because the input could not be built into a durable
    /// object ([`crate::SpanWriteError::SegmentBuild`]): a client signal, not
    /// retryable.
    pub(crate) fn record_abandoned_input_rejected(&self) {
        self.abandoned_input_rejected
            .fetch_add(1, Ordering::Relaxed);
    }

    /// A flush whose write gate encode returned no result
    /// ([`crate::SpanWriteError::ShardUnavailable`]): a server fault,
    /// retryable.
    pub(crate) fn record_flush_gate_fault(&self) {
        self.flush_gate_faults.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_buffered(&self, bytes: u64, spans: u64) {
        self.buffered_bytes_total
            .fetch_add(bytes, Ordering::Relaxed);
        self.buffered_spans_total
            .fetch_add(spans, Ordering::Relaxed);
    }

    pub(crate) fn record_acks(&self, count: usize, ok: bool) {
        let counter = if ok { &self.acks_ok } else { &self.acks_err };
        counter.fetch_add(count as u64, Ordering::Relaxed);
    }

    pub(crate) fn record_shard_death(&self) {
        self.shard_deaths.fetch_add(1, Ordering::Relaxed);
    }

    /// One shard condemned (issue #1691; docs/ingest.md, Span pipeline). Called
    /// once per shard beside [`Self::record_shard_death`], with the same dedup.
    pub(crate) fn record_shard_condemned(&self) {
        self.shards_condemned.fetch_add(1, Ordering::Relaxed);
    }

    /// Shards condemned so far in this process (issue #1691). A direct atomic
    /// load, the value [`crate::SpanIngestRouter::ready`] tests against zero.
    pub fn condemned_shards(&self) -> u64 {
        self.shards_condemned.load(Ordering::Relaxed)
    }

    /// One flush whose flush-open stamp was raised to this writer's monotonic
    /// floor because the clock read below the previous stamp (ADR-1307).
    pub(crate) fn record_clock_regression(&self) {
        self.clock_regressions.fetch_add(1, Ordering::Relaxed);
    }

    /// One flush refused because the backwards step exceeded the monotonic hold
    /// bound `MAX_FLUSH_CLOCK_HOLD_NS` (ADR-1307).
    pub(crate) fn record_clock_regression_refused(&self) {
        self.clock_regressions_refused
            .fetch_add(1, Ordering::Relaxed);
    }

    /// One flush refused because its raw reading lagged the store's observed
    /// clock beyond the clock-skew allowance (ADR-1685).
    pub(crate) fn record_clock_lag_refused(&self) {
        self.clock_lag_refused.fetch_add(1, Ordering::Relaxed);
    }

    /// One flush-open attempt that found no store-clock observation, so the
    /// ADR-1685 lag check did not run.
    pub(crate) fn record_clock_lag_unchecked(&self) {
        self.clock_lag_unchecked.fetch_add(1, Ordering::Relaxed);
    }

    /// One flush-open attempt a teardown drain made with the ADR-1685 lag
    /// check bypassed, so acknowledged buffered-mode rows were not stranded.
    /// The ADR-1307 floor still applies to that attempt, so this counts the
    /// bypass rather than a publication; a floor refusal there re-anchors the
    /// floor and the next bypass pass publishes.
    pub(crate) fn record_clock_lag_bypassed_at_shutdown(&self) {
        self.clock_lag_bypassed_at_shutdown
            .fetch_add(1, Ordering::Relaxed);
    }

    /// `count` tenants still buffered after a teardown `flush_all` drained
    /// (ADR-1307 finding F1). Called once per teardown drain that leaves a
    /// residue; never from the `FlushNow` drain, which retries its residue on
    /// the next trigger.
    pub(crate) fn record_flush_all_residue(&self, count: u64) {
        self.flush_all_residue_tenants
            .fetch_add(count, Ordering::Relaxed);
    }

    /// One multi-shard Strict write returned as
    /// [`crate::SpanWriteError::PartialWrite`] (issue #1130): at least one shard
    /// committed durably before a sibling failed. Recorded once per such write,
    /// at the router's error construction site.
    pub(crate) fn record_partial_write(&self) {
        self.partial_writes.fetch_add(1, Ordering::Relaxed);
    }

    /// One write refused at the flush deferral cap.
    pub(crate) fn record_deferral_cap_refused(&self) {
        self.deferral_cap_refused.fetch_add(1, Ordering::Relaxed);
    }

    /// Adjusts shard `shard`'s in-flight-flush gauge by `delta`. Both deltas
    /// belong to `span_shard`'s `InFlightFlushGuard`: +1 in its constructor, -1
    /// in its `Drop`, including on panic. Nothing else may call this, or the
    /// two can disagree. Poison recovery rather than a
    /// panic on a poisoned lock: a gauge is best-effort self-observability, not
    /// a durability path, so a prior panicked holder must not take this one
    /// down with it.
    pub(crate) fn record_inflight_flush_delta(&self, shard: u32, delta: i64) {
        let mut map = self
            .in_flight_flushes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let entry = map.entry(shard).or_insert(0);
        *entry += delta;
    }

    /// Point-in-time per-shard in-flight-flush counts, sorted by shard index.
    /// A shard with none in flight is simply absent, equivalent to 0.
    pub fn in_flight_flushes_by_shard(&self) -> Vec<(u32, u64)> {
        let map = self
            .in_flight_flushes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut counts: Vec<(u32, u64)> = map
            .iter()
            .map(|(&shard, &count)| (shard, count.max(0) as u64))
            .collect();
        counts.sort_unstable_by_key(|&(shard, _)| shard);
        counts
    }

    /// Shard `shard`'s raw signed in-flight-flush count, before the clamp
    /// [`SpanIngestMetrics::in_flight_flushes_by_shard`] applies on read. Tests
    /// only: the clamp is what hides an unbalanced increment/decrement pair
    /// from the public reader, so a test that the pair cannot come apart has
    /// to see the sign.
    #[cfg(test)]
    pub(crate) fn in_flight_flushes_signed(&self, shard: u32) -> i64 {
        let map = self
            .in_flight_flushes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        map.get(&shard).copied().unwrap_or(0)
    }

    /// The failed-provisioning-read counters, for the router's switch.
    pub(crate) fn provisioning_read_failures(
        &self,
    ) -> Arc<crate::read_backoff::ProvisioningReadFailures> {
        Arc::clone(&self.provisioning_read_failures)
    }

    pub(crate) fn record_stale_provisioning_flush(&self) {
        self.stale_provisioning_flushes
            .fetch_add(1, Ordering::Relaxed);
    }

    /// One write routed on a last-known-good provisioning view inside the
    /// bounded grace window (ADR-0052 degraded-safe fallback).
    pub(crate) fn record_grace_extended_stale_flush(&self) {
        self.grace_extended_stale_flushes
            .fetch_add(1, Ordering::Relaxed);
    }

    /// One flush handed back for `reason` (ADR-1642 scan-set amendment):
    /// the total and exactly one per-reason counter.
    pub(crate) fn record_rerouted_flush(&self, reason: HandBackReason) {
        self.rerouted_flushes.fetch_add(1, Ordering::Relaxed);
        let by_reason = match reason {
            HandBackReason::RetiredIndex => &self.rerouted_flushes_retired_index,
            HandBackReason::GenerationMismatch => &self.rerouted_flushes_generation_mismatch,
        };
        by_reason.fetch_add(1, Ordering::Relaxed);
    }

    /// Flushes handed back so far, read by the router's drain.
    pub(crate) fn rerouted_flushes(&self) -> u64 {
        self.rerouted_flushes.load(Ordering::Relaxed)
    }

    /// One hand-back episode that kept rows in the source buffer because a
    /// target shard was not live.
    pub(crate) fn record_hand_back_failure(&self) {
        self.hand_back_failures.fetch_add(1, Ordering::Relaxed);
    }

    /// One teardown flush written in place outside the scan set.
    pub(crate) fn record_teardown_unscanned_write(&self) {
        self.teardown_unscanned_writes
            .fetch_add(1, Ordering::Relaxed);
    }

    /// One buffer written in place into an hour another generation owns.
    pub(crate) fn record_generation_mismatch_written_in_place(&self) {
        self.generation_mismatch_written_in_place
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> SpanIngestMetricsSnapshot {
        let skew = self.shard_skew_by_shard();
        SpanIngestMetricsSnapshot {
            flushes_by_size: self.flushes_by_size.load(Ordering::Relaxed),
            flushes_by_age: self.flushes_by_age.load(Ordering::Relaxed),
            flushes_by_age_floor: self.flushes_by_age_floor.load(Ordering::Relaxed),
            flushes_by_arrival: self.flushes_by_arrival.load(Ordering::Relaxed),
            arrival_coalesced: self.arrival_coalesced.load(Ordering::Relaxed),
            flushes_manual: self.flushes_manual.load(Ordering::Relaxed),
            put_retries: self.put_retries.load(Ordering::Relaxed),
            abandoned_retry_exhausted: self.abandoned_retry_exhausted.load(Ordering::Relaxed),
            abandoned_queue_deadline: self.abandoned_queue_deadline.load(Ordering::Relaxed),
            abandoned_hour_bound: self.abandoned_hour_bound.load(Ordering::Relaxed),
            abandoned_stale_provisioning: self.abandoned_stale_provisioning.load(Ordering::Relaxed),
            compat_publish_refused: self.compat_publish_refused.snapshot(),
            abandoned_input_rejected: self.abandoned_input_rejected.load(Ordering::Relaxed),
            flush_gate_faults: self.flush_gate_faults.load(Ordering::Relaxed),
            buffered_bytes_total: self.buffered_bytes_total.load(Ordering::Relaxed),
            buffered_spans_total: self.buffered_spans_total.load(Ordering::Relaxed),
            acks_ok: self.acks_ok.load(Ordering::Relaxed),
            acks_err: self.acks_err.load(Ordering::Relaxed),
            shard_deaths: self.shard_deaths.load(Ordering::Relaxed),
            shards_condemned: self.shards_condemned.load(Ordering::Relaxed),
            clock_regressions: self.clock_regressions.load(Ordering::Relaxed),
            clock_regressions_refused: self.clock_regressions_refused.load(Ordering::Relaxed),
            clock_lag_refused: self.clock_lag_refused.load(Ordering::Relaxed),
            clock_lag_unchecked: self.clock_lag_unchecked.load(Ordering::Relaxed),
            clock_lag_bypassed_at_shutdown: self
                .clock_lag_bypassed_at_shutdown
                .load(Ordering::Relaxed),
            flush_all_residue_tenants: self.flush_all_residue_tenants.load(Ordering::Relaxed),
            partial_writes: self.partial_writes.load(Ordering::Relaxed),
            deferral_cap_refused: self.deferral_cap_refused.load(Ordering::Relaxed),
            stale_provisioning_flushes: self.stale_provisioning_flushes.load(Ordering::Relaxed),
            grace_extended_stale_flushes: self.grace_extended_stale_flushes.load(Ordering::Relaxed),
            provisioning_read_failures_store: self.provisioning_read_failures.store(),
            provisioning_read_failures_decode: self.provisioning_read_failures.decode(),
            rerouted_flushes: self.rerouted_flushes.load(Ordering::Relaxed),
            rerouted_flushes_retired_index: self
                .rerouted_flushes_retired_index
                .load(Ordering::Relaxed),
            rerouted_flushes_generation_mismatch: self
                .rerouted_flushes_generation_mismatch
                .load(Ordering::Relaxed),
            hand_back_failures: self.hand_back_failures.load(Ordering::Relaxed),
            teardown_unscanned_writes: self.teardown_unscanned_writes.load(Ordering::Relaxed),
            generation_mismatch_written_in_place: self
                .generation_mismatch_written_in_place
                .load(Ordering::Relaxed),
            in_flight_flushes_total: self
                .in_flight_flushes_by_shard()
                .into_iter()
                .map(|(_, count)| count)
                .sum(),
            flush_permit_wait_ns_total: skew
                .iter()
                .map(|(_, stats)| stats.flush_permit_wait_ns)
                .sum(),
            flushes_queued_total: skew.iter().map(|(_, stats)| stats.flushes_queued).sum(),
            flush_trigger_deferred_total: skew
                .iter()
                .map(|(_, stats)| stats.flush_trigger_deferred)
                .sum(),
            // No budget to read here; `SpanIngestRouter::metrics_snapshot`
            // overwrites both with the router's `PendingAckBudget` figures.
            pending_strict_acks: 0,
            pending_ack_shed: 0,
            acked_rows: self.acked_rows.snapshot(),
            data_puts: self.data_puts.snapshot(),
            flush_store_requests: self.flush_store_requests.snapshot(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fresh_snapshot_is_all_zeros() {
        assert_eq!(
            SpanIngestMetrics::default().snapshot(),
            SpanIngestMetricsSnapshot::default()
        );
    }

    /// Each `record_*` call must move exactly one counter. The test records
    /// one call against a fresh instance and compares the whole snapshot with
    /// the expected one, so an increment leaking into a second counter fails
    /// here rather than being read as a plausible number later.
    fn assert_only(record: impl FnOnce(&SpanIngestMetrics), expected: SpanIngestMetricsSnapshot) {
        // shard_skew needs a preallocated cell for shard 0 to record anything
        // (see `ShardSkew::with_capacity`), so this builds through `new` rather
        // than `default`; every other counter here is unaffected by shard count.
        let metrics = SpanIngestMetrics::new(1);
        record(&metrics);
        assert_eq!(metrics.snapshot(), expected);
    }

    #[test]
    fn each_record_method_increments_only_its_own_counter() {
        assert_only(
            |m| m.record_flush(FlushTrigger::Size),
            SpanIngestMetricsSnapshot {
                flushes_by_size: 1,
                ..Default::default()
            },
        );
        assert_only(
            |m| m.record_flush(FlushTrigger::Age),
            SpanIngestMetricsSnapshot {
                flushes_by_age: 1,
                ..Default::default()
            },
        );
        assert_only(
            |m| m.record_flush(FlushTrigger::Arrival),
            SpanIngestMetricsSnapshot {
                flushes_by_arrival: 1,
                ..Default::default()
            },
        );
        assert_only(
            SpanIngestMetrics::record_arrival_coalesced,
            SpanIngestMetricsSnapshot {
                arrival_coalesced: 1,
                ..Default::default()
            },
        );
        assert_only(
            |m| m.record_flush(FlushTrigger::Manual),
            SpanIngestMetricsSnapshot {
                flushes_manual: 1,
                ..Default::default()
            },
        );
        assert_only(
            SpanIngestMetrics::record_put_retry,
            SpanIngestMetricsSnapshot {
                put_retries: 1,
                ..Default::default()
            },
        );
        assert_only(
            SpanIngestMetrics::record_abandoned_retry_exhausted,
            SpanIngestMetricsSnapshot {
                abandoned_retry_exhausted: 1,
                ..Default::default()
            },
        );
        assert_only(
            SpanIngestMetrics::record_abandoned_queue_deadline,
            SpanIngestMetricsSnapshot {
                abandoned_queue_deadline: 1,
                ..Default::default()
            },
        );
        assert_only(
            SpanIngestMetrics::record_abandoned_hour_bound,
            SpanIngestMetricsSnapshot {
                abandoned_hour_bound: 1,
                ..Default::default()
            },
        );
        assert_only(
            SpanIngestMetrics::record_abandoned_stale_provisioning,
            SpanIngestMetricsSnapshot {
                abandoned_stale_provisioning: 1,
                ..Default::default()
            },
        );
        assert_only(
            SpanIngestMetrics::record_abandoned_input_rejected,
            SpanIngestMetricsSnapshot {
                abandoned_input_rejected: 1,
                ..Default::default()
            },
        );
        assert_only(
            SpanIngestMetrics::record_flush_gate_fault,
            SpanIngestMetricsSnapshot {
                flush_gate_faults: 1,
                ..Default::default()
            },
        );
        assert_only(
            SpanIngestMetrics::record_shard_death,
            SpanIngestMetricsSnapshot {
                shard_deaths: 1,
                ..Default::default()
            },
        );
        assert_only(
            SpanIngestMetrics::record_shard_condemned,
            SpanIngestMetricsSnapshot {
                shards_condemned: 1,
                ..Default::default()
            },
        );
        assert_only(
            SpanIngestMetrics::record_clock_regression,
            SpanIngestMetricsSnapshot {
                clock_regressions: 1,
                ..Default::default()
            },
        );
        assert_only(
            SpanIngestMetrics::record_clock_regression_refused,
            SpanIngestMetricsSnapshot {
                clock_regressions_refused: 1,
                ..Default::default()
            },
        );
        assert_only(
            SpanIngestMetrics::record_clock_lag_refused,
            SpanIngestMetricsSnapshot {
                clock_lag_refused: 1,
                ..Default::default()
            },
        );
        assert_only(
            SpanIngestMetrics::record_clock_lag_unchecked,
            SpanIngestMetricsSnapshot {
                clock_lag_unchecked: 1,
                ..Default::default()
            },
        );
        assert_only(
            SpanIngestMetrics::record_clock_lag_bypassed_at_shutdown,
            SpanIngestMetricsSnapshot {
                clock_lag_bypassed_at_shutdown: 1,
                ..Default::default()
            },
        );
        assert_only(
            |m| m.record_flush_all_residue(3),
            SpanIngestMetricsSnapshot {
                flush_all_residue_tenants: 3,
                ..Default::default()
            },
        );
        assert_only(
            SpanIngestMetrics::record_partial_write,
            SpanIngestMetricsSnapshot {
                partial_writes: 1,
                ..Default::default()
            },
        );
        assert_only(
            SpanIngestMetrics::record_deferral_cap_refused,
            SpanIngestMetricsSnapshot {
                deferral_cap_refused: 1,
                ..Default::default()
            },
        );
        assert_only(
            |m| m.record_shard_flush_permit_wait_ns(0, 700),
            SpanIngestMetricsSnapshot {
                flush_permit_wait_ns_total: 700,
                ..Default::default()
            },
        );
    }

    /// ADR-1692 decision 5: the span pipeline now records all three spans, the
    /// same exact-nanosecond assertion `shard_skew_tracks_per_shard_throughput_
    /// and_time_split` in `metrics.rs` pins for the metrics pipeline. The three
    /// spans accumulate independently and neither counter leaks into another.
    #[test]
    fn shard_skew_records_on_actor_and_off_actor_time() {
        let metrics = SpanIngestMetrics::new(1);
        metrics.record_shard_processed(0, 300);
        metrics.record_shard_processed(0, 200);
        metrics.record_shard_off_actor_ns(0, 9_000);
        metrics.record_shard_flush_permit_wait_ns(0, 700);

        let skew = metrics.shard_skew_by_shard();
        assert_eq!(
            skew,
            vec![(
                0,
                ShardSkewStats {
                    messages_enqueued: 0,
                    messages_processed: 2,
                    queue_depth: 0,
                    on_actor_ns: 500,
                    flush_permit_wait_ns: 700,
                    off_actor_ns: 9_000,
                    flushes_queued: 0,
                    flush_trigger_deferred: 0,
                }
            )]
        );
    }

    #[test]
    fn buffered_and_acks_record_their_own_pairs() {
        assert_only(
            |m| m.record_buffered(100, 3),
            SpanIngestMetricsSnapshot {
                buffered_bytes_total: 100,
                buffered_spans_total: 3,
                ..Default::default()
            },
        );
        assert_only(
            |m| m.record_acks(2, true),
            SpanIngestMetricsSnapshot {
                acks_ok: 2,
                ..Default::default()
            },
        );
        assert_only(
            |m| m.record_acks(1, false),
            SpanIngestMetricsSnapshot {
                acks_err: 1,
                ..Default::default()
            },
        );
    }

    #[test]
    fn counters_accumulate_across_calls() {
        let metrics = SpanIngestMetrics::default();
        metrics.record_flush(FlushTrigger::Age);
        metrics.record_flush(FlushTrigger::Age);
        metrics.record_buffered(10, 1);
        metrics.record_buffered(5, 2);

        let snap = metrics.snapshot();
        assert_eq!(snap.flushes_by_age, 2);
        assert_eq!(snap.buffered_bytes_total, 15);
        assert_eq!(snap.buffered_spans_total, 3);
    }

    #[test]
    fn age_floor_trigger_counts_separately_from_age() {
        let metrics = SpanIngestMetrics::default();
        metrics.record_flush(FlushTrigger::Age);
        metrics.record_flush(FlushTrigger::AgeFloor);
        metrics.record_flush(FlushTrigger::AgeFloor);

        let snap = metrics.snapshot();
        assert_eq!(snap.flushes_by_age, 1);
        assert_eq!(snap.flushes_by_age_floor, 2);
    }

    /// Each hand-back counts on the total and on exactly one per-reason
    /// counter, so the snapshot reads (N + M, N, M) for N retired-index and M
    /// generation-mismatch hand-backs. N and M differ, so a swapped field
    /// fails too.
    #[test]
    fn rerouted_flushes_count_the_total_and_exactly_one_reason() {
        let metrics = SpanIngestMetrics::default();
        for _ in 0..6 {
            metrics.record_rerouted_flush(HandBackReason::RetiredIndex);
        }
        for _ in 0..2 {
            metrics.record_rerouted_flush(HandBackReason::GenerationMismatch);
        }

        let snap = metrics.snapshot();
        assert_eq!(
            (
                snap.rerouted_flushes,
                snap.rerouted_flushes_retired_index,
                snap.rerouted_flushes_generation_mismatch,
            ),
            (8, 6, 2)
        );
    }
}
