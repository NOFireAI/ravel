//! Self-observability counters (docs/ingest.md "Metrics"). Plain atomics for
//! now; scraping/otel export is a later task.
//!
//! # Counting convention
//!
//! Every counter in [`IngestMetricsSnapshot`] is a monotonic process-global
//! total with **no per-shard and no per-tenant dimension**: a single
//! [`IngestMetrics`] is constructed once by the router and shared by every
//! shard actor through an `Arc`, so a value is the sum across all shards and
//! all tenants of this process. Two per-shard dimensions sit outside that flat
//! snapshot, each read through its own accessor: the in-flight-flush gauge
//! ([`IngestMetrics::in_flight_flushes_by_shard`]) and the ingest-skew figures
//! ([`IngestMetrics::shard_skew_by_shard`], issue #865: per-shard message
//! throughput, queue depth, and the three-way on-actor / flush-permit-wait /
//! off-actor time split). The per-tenant dimensioned model and per-shard
//! latency histograms docs/ingest.md still lists as future work are not
//! implemented here.
//!
//! Three timing conventions coexist, and mixing them up misreads the numbers:
//!
//! - **Attempt-time.** [`record_flush`](IngestMetrics::record_flush) fires when
//!   a flush is *opened* (`shard.rs` `flush_tenant`), before the segment build,
//!   the data-object PUT, or the commit-record PUT. A flush that is later
//!   abandoned is therefore counted in both `flushes_by_*` **and** one of the
//!   `abandoned_*` counters. Flushes that actually reached a durable commit
//!   are the six trigger counters (`flushes_by_size`, `flushes_by_age`,
//!   `flushes_by_age_adaptive`, `flushes_by_age_floor`, `flushes_by_arrival`,
//!   and `flushes_manual`) summed, minus `abandoned_retry_exhausted`,
//!   `abandoned_input_rejected`, `abandoned_queue_deadline`,
//!   `abandoned_hour_bound`, and `flush_gate_faults`; the bare
//!   trigger sum overcounts.
//! - **Success-time.** `acks_ok`/`acks_err` are recorded when a flush's strict
//!   waiters are acked, i.e. at the flush's terminal outcome. They count
//!   strict-mode waiters only: a buffered-mode flush, or an age/size flush with
//!   no strict waiter attached, records zero on both. They are an ack-outcome
//!   counter, not a flush-outcome counter, despite sitting next to one.
//! - **Data-PUT time.** `data_puts` counts a flush, under the trigger that
//!   opened it, once the PUT of its data object is accepted. A flush abandoned
//!   before or at that PUT is in `flushes_by_*` and not here; one abandoned at
//!   its commit-record PUT is in both.
//!
//! `flushes_manual` covers every `FlushTrigger::Manual` flush: an explicit
//! `FlushNow`, the `Shutdown` drain, and the channel-close drop-path drain
//! (`shard.rs` `run`). It is not exclusively operator-requested flushes.
//!
//! `put_retries` counts every retried PUT attempt on both the data-object and
//! the commit-record path (`put_data_object_with_retry` and
//! `publish_with_retry`); the first attempt of each is not a retry and is not
//! counted.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use ravel_catalog::MAX_SHARD_COUNT;
use ravel_types::TenantHash;

use crate::acked_rows::{AckedRowCounters, AckedRowsSnapshot};
use crate::attribution::TenantPutAttribution;
use crate::compat::{CompatRefusalCounters, CompatRefusalReason, CompatRefusalSnapshot};
use crate::data_puts::{DataPutCounters, DataPutsSnapshot};
use crate::flush_log::SlowLineLimiter;
use crate::flush_requests::{FlushPut, FlushStoreRequestCounters, FlushStoreRequestsSnapshot};
use crate::generation::HandBackReason;
use crate::unwritten_age::UnwrittenArrivals;

/// Shard indices [`IngestMetrics::new`] preallocates per-shard skew
/// accumulators for.
///
/// Set to [`MAX_SHARD_COUNT`], the largest `shard_count` a provisioning record
/// may declare for any generation: `provisioning.rs` rejects anything outside
/// `1..=10000` as `GenerationDefect::CountOutOfRange`, and the live routing
/// count is `ravel_catalog::active_shard_count` over those validated
/// generations. So no generation this process can activate produces a shard
/// index at or above this capacity, which is what makes the "an index outside
/// the slice is dropped" fallback unreachable in practice rather than a hole
/// the way sizing to `config.shard_count` was.
///
/// The cost is one allocation of `MAX_SHARD_COUNT * size_of::<ShardSkewAtomics>()`
/// (10 000 * 56 bytes = 547 KiB) per router, once at construction, against a
/// metric whose entire purpose is to be trusted (issue #865). A growable
/// lock-free structure would save most of that, at the cost of an indexing
/// scheme on the per-message hot path; a flat slice keeps that path a single
/// bounds-checked index.
pub const SHARD_SKEW_CAPACITY: u32 = MAX_SHARD_COUNT;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlushTrigger {
    Size,
    /// Buffer aged past the fixed `max_flush_delay` (or `max_flush_delay_idle`)
    /// threshold: adaptive delay disabled, or no observed-rate/RTT data yet.
    Age,
    /// Buffer aged past a per-(shard, tenant) threshold computed within the
    /// adaptive-delay corridor (ADR-0067 decision 3), rather than the fixed
    /// `max_flush_delay` constant.
    AgeAdaptive,
    /// Buffer below a non-zero `idle_flush_byte_floor` aged past the
    /// sub-floor hold, `max_flush_lifetime` less one `effective_flush_tick()`, the hold
    /// tier of ADR-1737. Raised by all three shard actors.
    AgeFloor,
    /// A strict-arrival write opened the flush inside its own write handler,
    /// or its buffer was left pending behind an in-flight flush of the same
    /// (shard, tenant) and the reap of that flush opened it (ADR-2793
    /// decision 2). Raised by all three shard actors.
    Arrival,
    Manual,
}

impl FlushTrigger {
    /// The trigger's name in a log line, as the `ravel_ingest_data_puts_*`
    /// series spell it.
    pub fn as_str(self) -> &'static str {
        match self {
            FlushTrigger::Size => "size",
            FlushTrigger::Age => "age",
            FlushTrigger::AgeAdaptive => "age_adaptive",
            FlushTrigger::AgeFloor => "age_floor",
            FlushTrigger::Arrival => "arrival",
            FlushTrigger::Manual => "manual",
        }
    }
}

#[derive(Debug, Default)]
pub struct IngestMetrics {
    /// Flushes opened because the tenant buffer reached `target_bytes`.
    /// Attempt-time: incremented at flush open, so it includes flushes later
    /// abandoned.
    flushes_by_size: AtomicU64,
    /// Flushes opened because the tenant buffer aged past the fixed
    /// `max_flush_delay`/`max_flush_delay_idle` threshold. Attempt-time, same
    /// as `flushes_by_size`. When adaptive delay is enabled this still covers
    /// idle-threshold flushes and any flush opened before an adaptive
    /// estimate exists; see `flushes_by_age_adaptive` for the corridor-driven
    /// case (ADR-0067 decision 3).
    flushes_by_age: AtomicU64,
    /// Flushes opened because the tenant buffer aged past a per-(shard,
    /// tenant) threshold computed within the adaptive-delay corridor, rather
    /// than the fixed `max_flush_delay` constant (ADR-0067 decision 3).
    /// Zero unless adaptive delay is enabled. Attempt-time, same as
    /// `flushes_by_size`.
    flushes_by_age_adaptive: AtomicU64,
    /// Flushes opened because a tenant buffer below a non-zero
    /// `idle_flush_byte_floor` aged past the sub-floor hold,
    /// `max_flush_lifetime` less one `effective_flush_tick()` (ADR-1737 decision 6). Zero
    /// while the floor is 0. Attempt-time, same as `flushes_by_size`.
    flushes_by_age_floor: AtomicU64,
    /// Flushes opened by a strict-arrival write ([`FlushTrigger::Arrival`],
    /// ADR-2793 decision 3), in its handler or on the reap its pending buffer
    /// waited for. Never folded into `flushes_by_age`. Attempt-time, same as
    /// `flushes_by_size`.
    flushes_by_arrival: AtomicU64,
    /// Strict-arrival writes that found their tenant with a flush in flight on
    /// the shard, so marked the buffer pending instead of opening a second
    /// flush (ADR-2793 decision 3). One per such write.
    arrival_coalesced: AtomicU64,
    /// Flushes opened by any `FlushTrigger::Manual` path: an explicit
    /// `FlushNow`, the `Shutdown` drain, or the channel-close drop-path drain.
    /// Attempt-time.
    flushes_manual: AtomicU64,
    /// Retried PUT attempts across both the data-object and commit-record
    /// paths. Excludes each path's first attempt.
    put_retries: AtomicU64,
    /// Flushes abandoned because a PUT exhausted its retry budget or
    /// `max_flush_lifetime` elapsed while the flush's own store calls were in
    /// flight (`WriteError::Abandoned`). A durability signal about the object
    /// store: the flush held a permit and its PUTs did not land in time.
    /// Nothing was acknowledged and the whole write stays retryable. Split from
    /// `abandoned_queue_deadline`, which never reached a store call at all.
    abandoned_retry_exhausted: AtomicU64,
    /// Flushes abandoned because their flush-open deadline elapsed while they
    /// were still queued for a `max_inflight_flushes` permit, before taking one
    /// or attempting any store call (`WriteError::Abandoned`, issue #1739). A
    /// contention signal, not an object-store one: distinct from
    /// `abandoned_retry_exhausted` so a deadline reached in the queue is not
    /// read as the store failing to accept a PUT. With the deadline re-derived
    /// from permit grant this fires only when a flush's task is scheduled after
    /// its flush-open deadline already passed. Also counts a flush whose
    /// lifetime, re-derived at permit grant, elapsed before its ADR-1702 write
    /// gate encode returned, which a write gate queue longer than
    /// `max_flush_lifetime` produces.
    abandoned_queue_deadline: AtomicU64,
    /// Flushes abandoned without a PUT because they were granted a
    /// `max_inflight_flushes` permit at or past their pinned ingest hour's end
    /// plus `max_flush_lifetime` (`WriteError::Abandoned`, ADR-2708 D3).
    /// Publishing them would land rows in an hour maintain may already have
    /// sealed. A contention signal like `abandoned_queue_deadline`.
    abandoned_hour_bound: AtomicU64,
    /// Buffers dropped at flush open because their provisioning view stayed
    /// untrusted for `max_flush_lifetime` with no provisioning read
    /// succeeding, and a read issued after the hold was spent failed, or
    /// `max_flush_lifetime` more passed with no read confirming the view, or
    /// a teardown drain did not confirm it (issue #4363): strict waiters get
    /// `WriteError::Abandoned`, charges are refunded, nothing is written.
    /// Counted once per dropped buffer.
    abandoned_stale_provisioning: AtomicU64,
    /// Writes and flushes the `sys/compat` activation policy refused, by
    /// reason (ADR-4233): at admission, at permit grant, before a PUT
    /// attempt, or at the bucket fence. A refused flush stores no commit
    /// record. Read through the snapshot's `compat_publish_refused` field,
    /// which `ravel-server` does not yet render on `/metrics` (#4287).
    compat_publish_refused: CompatRefusalCounters,
    /// Flushes abandoned because the input could not be turned into a durable
    /// object at all: the segment build, data-key derivation, or commit-record
    /// build failed (`WriteError::SegmentBuild`). A client signal: identical
    /// input will fail again, so the write is not retryable. Split out from
    /// `abandoned_retry_exhausted` because `error.rs` already treats the two
    /// causes differently.
    abandoned_input_rejected: AtomicU64,
    /// Flushes whose ADR-1702 write gate encode returned no result, because
    /// the job panicked or the runtime cancelled it
    /// (`WriteError::ShardUnavailable`). Nothing was stored and the buffered
    /// rows are dropped. A server fault, kept out of the `abandoned_*` family;
    /// the shard keeps running, so `shard_deaths` does not move either.
    flush_gate_faults: AtomicU64,
    /// Cumulative bytes admitted into shard buffers at enqueue time.
    buffered_bytes_total: AtomicU64,
    /// Cumulative sample count admitted into shard buffers at enqueue time.
    buffered_points_total: AtomicU64,
    /// Strict-mode waiters acked with a commit token (success-time). Zero for
    /// buffered-mode and for flushes with no strict waiter.
    acks_ok: AtomicU64,
    /// Strict-mode waiters acked with a `WriteError` (success-time). Zero for
    /// buffered-mode and for flushes with no strict waiter.
    acks_err: AtomicU64,
    /// Batches rejected because two points shared a `series_id` under
    /// distinct canonical label sets (ADR-0005 fail-loud collision check) or
    /// with distinct value kinds (ADR-0716 decision 5).
    series_id_collisions: AtomicU64,
    /// Delta points committed at a (series, timestamp) that already held a
    /// different value in the same shard buffer (ADR-5698 decision 5).
    delta_timestamp_collisions: AtomicU64,
    /// Flush-open stamps raised to this writer's monotonic floor because the
    /// injected clock read below the previous stamp (ADR-1307). A backwards
    /// wall-clock step (an NTP correction, a manual set) would otherwise mint a
    /// `created_unix_ns` below one already committed and let a stale duplicate
    /// sample outrank its correction under the query-time dedup order. Nonzero
    /// means the floor absorbed at least one such step; the delta is logged at
    /// warn. Intended for Prometheus export under the name
    /// `ravel_ingest_clock_regressions_total` (#1473).
    clock_regressions: AtomicU64,
    /// Flushes refused because the floor would have had to hold the stamp more
    /// than `MAX_FLUSH_CLOCK_HOLD_NS` above the raw reading (ADR-1307): a
    /// backwards step too large to absorb, or the tail of a spurious forward
    /// glitch that ratcheted the floor ahead of wall time. The flush fails with
    /// a typed error and the floor re-anchors to the raw reading, so exactly the
    /// one flush that crosses the bound is refused. Distinct from
    /// `clock_regressions` (absorbed) so the two outcomes are counted
    /// separately. Intended for Prometheus export under the name
    /// `ravel_ingest_clock_regressions_refused_total` (#1473).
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
    /// Tenants still buffered after a TEARDOWN `flush_all` exhausted its
    /// bounded retry passes (ADR-1307 finding F1). A graceful drain re-buffers
    /// a clock-refused flush and retries it in the same call; this counts the
    /// residue that survived every pass on a drain the actor does not outlive
    /// (`Shutdown`, channel close), which is a lost acknowledged buffered-mode
    /// write (a pathological clock that steps back past the hold bound on every
    /// bypass pass's reading). Nonzero is a durability defect, logged at ERROR
    /// beside this bump so the residue is never silent.
    ///
    /// An ADR-1685 lag refusal on its own never reaches here: a teardown
    /// drain's bypass passes disable that check and publish
    /// (`clock_lag_bypassed_at_shutdown`), so teardown residue takes
    /// [`crate::MAX_FLUSH_ALL_PASSES`] consecutive backwards steps past the
    /// hold bound on the bypass passes' own readings, which that constant and
    /// the ADR-1685 teardown amendment spell out.
    ///
    /// Residue on a `FlushNow` drain is deliberately NOT counted here: that
    /// arm leaves the actor running with the tenants still buffered and their
    /// `oldest_arrival_ns` intact, so the age tick retries them and nothing is
    /// lost. It is logged at WARN instead. `FlushNow` is reachable from the
    /// router's `flush_all`, which the `ravel-cli` load path calls on a
    /// repeating ticker, so counting it here would grow a durability-defect
    /// counter without bound over a run where every row survives. The refusals
    /// behind such a residue are still counted per attempt
    /// (`clock_regressions_refused`).
    flush_all_residue_tenants: AtomicU64,
    /// Multi-shard Strict writes that returned `WriteError::PartialWrite`
    /// (issue #1130): at least one shard committed durably and at least one
    /// sibling then failed in the same `write()` call. A nonzero value means
    /// some clients saw an error, retryable exactly when the wrapped
    /// `WriteError` is, for data that is already durable on the committed
    /// shards; a client that does retry re-ingests those shards' points
    /// (metrics dedup by `(series_id, ts)` at read time, so it is not
    /// user-visible duplication; see docs/consistency-model.md). The logs and
    /// span pipelines keep the same counter.
    partial_writes: AtomicU64,
    /// Writes refused because a shard they route to had reached the flush
    /// deferral cap (`WriteError::DeferralCapReached`, ADR-1642 deferral cap
    /// amendment), by the router before enqueue or by the shard on a strict
    /// append. Once per refused write at the router, once per refused shard
    /// message at the actor. The log and span pipelines keep the same counter.
    deferral_cap_refused: AtomicU64,
    /// Exemplars written into a flushed object's EXEMPLARS section
    /// (ADR-0047). Attempt-time, like `flushes_by_*`: counted when the flush
    /// is built, so a flush later abandoned counts here too.
    exemplars_written_total: AtomicU64,
    /// Exemplars discarded at flush rather than written: either their parent
    /// sample was not in this flush (so the object carries no measurement for
    /// them, and the writer would reject them) or they lost the flush-scoped
    /// per-series window cap. Keeps the drop visible now that some exemplars
    /// are kept (ADR-0047 decision 2), alongside the wire-side drop counters
    /// the normalize paths already report.
    exemplars_dropped_total: AtomicU64,
    /// Shard-actor deaths observed by the router: its send half or a
    /// strict-mode ack found a shard channel closed, meaning that actor task
    /// ended (e.g. panicked mid-flush) without the router shutting it down.
    /// Counted once per death and per respawned incarnation (issue #1299), so a
    /// shard the router respawns and that dies again counts each death: this can
    /// exceed `shard_count`, and a value above it is exactly the repeated-death
    /// signal an operator wants. Deduped only against re-observation of one
    /// already-counted incarnation, so the same death routed through many later
    /// writes still counts once. Makes a degraded process observable
    /// (docs/ingest.md "Metrics (self-observability)").
    shard_deaths: AtomicU64,
    /// Shards condemned after exhausting their respawn budget (issue #1299):
    /// the router stopped respawning the shard and reports itself not-ready
    /// (`IngestRouter::ready`), which sheds traffic from this replica
    /// (Kubernetes drops the pod from its Service endpoints) but does not
    /// restart or reschedule it, so an operator has to roll the pod.
    /// Condemnation is deduped by the per-generation `ShardHandle`'s
    /// `condemned` bool, so it counts each shard at most once per live
    /// shard-actor set and is bounded by the sum of those sets' shard counts
    /// (one set per distinct active `shard_count`), not by `shard_count`:
    /// under resharding each set's handle for a shard index can condemn
    /// independently. Nonzero means at least one
    /// shard is permanently down in this process and its series keep failing
    /// until the process is replaced, which nothing does automatically: this is
    /// the counter to alert on.
    shards_condemned: AtomicU64,
    /// Refusals on a provisioning view the router cannot trust, from two
    /// places. On the write path (ADR-0052 section 3): a write whose cached
    /// view was older than the refresh interval `C`, whose re-read failed, and
    /// that the grace window could not cover, counted once per refused write.
    /// At flush open (ADR-1642 scan-set amendment): a buffer whose view is
    /// missing or past its trust horizon, kept unflushed until a re-read
    /// confirms it, counted once per buffer per stale-view episode however
    /// many triggers retry it. A nonzero, growing value means views are not
    /// being kept current and rows are being refused or held rather than
    /// routed or written on a possibly-missed activation.
    stale_provisioning_flushes: AtomicU64,
    /// Writes routed on a last-known-good provisioning view past the refresh
    /// interval `C`, inside the bounded grace window, because the
    /// provisioning re-read failed, was backed off, or was still running
    /// `STALE_VIEW_READ_WAIT` after it started, and the cached view's validity
    /// horizon had not been crossed (`GenerationSwitch::try_grace_extend`).
    /// Counts writes, once each.
    /// Degraded, not failed: distinct from `stale_provisioning_flushes`, which
    /// counts a flush that failed closed outright. A sustained rise here means
    /// the store is slow/throttled and this router is degraded-but-available
    /// rather than fleet-wide-outed.
    grace_extended_stale_flushes: AtomicU64,
    /// Failed provisioning-record reads this router issued (issue #3653), by
    /// cause, shared with the router's `GenerationSwitch`, which counts them.
    /// One per failed GET, not per refused write: inside a read backoff
    /// window a refused write issues no read.
    provisioning_read_failures: Arc<crate::read_backoff::ProvisioningReadFailures>,
    /// Flushes that would have written under a shard index outside the scan
    /// set of the hour they pinned, or into an hour another generation owns,
    /// and handed their rows to that hour's shard set instead (ADR-1642
    /// scan-set amendment). One per flush attempt that delivered rows to at
    /// least one target.
    rerouted_flushes: AtomicU64,
    /// The hand-backs counted in `rerouted_flushes` whose reason was
    /// [`HandBackReason::RetiredIndex`]. Its own counter, so an exported
    /// per-reason series never decreases.
    rerouted_flushes_retired_index: AtomicU64,
    /// The hand-backs counted in `rerouted_flushes` whose reason was
    /// [`HandBackReason::GenerationMismatch`] (issue #2429).
    rerouted_flushes_generation_mismatch: AtomicU64,
    /// Hand-back episodes that kept rows in the source buffer for a later
    /// flush to retry: a retired-index hand-back whose target was dead,
    /// condemned or its mailbox closed, at the liveness check or at the send,
    /// and a generation-mismatch hand-back whose target's mailbox was full on
    /// a send that may not wait, until its retry is spent
    /// ([`crate::generation::mismatch_retry_spent`]) or a drain writes the
    /// rows. A generation-mismatch hand-back whose target is not live keeps
    /// nothing and is not counted here. Counted once per buffer until a
    /// hand-back from it delivers.
    hand_back_failures: AtomicU64,
    /// Flushes a teardown drain wrote in place under a shard index the read
    /// side does not scan for the hour they pinned, because a hand-back target
    /// was not live. Stored, and invisible to every query.
    teardown_unscanned_writes: AtomicU64,
    /// Buffers written in place although the flush found the hour owned by
    /// a generation that routes at another count (issue #2429): on the flush
    /// whose hand-back found a target not live, at teardown or on a drain's
    /// last pass when a full mailbox still refused it, or once a retried
    /// hand-back reached the deferral cap. One per buffer.
    generation_mismatch_written_in_place: AtomicU64,
    /// Per-shard count of flushes the actor has handed to a spawned flush task
    /// and that have not yet finished, counted from the moment the buffer
    /// leaves the actor: a task still waiting for its `max_inflight_flushes`
    /// permit is included, because it is holding a flush window of memory and
    /// its ADR-0069 byte charge exactly as an executing one is (ADR-1642). This
    /// gauge is how ADR-0067's memory consequence stays observable, so it can
    /// exceed `max_inflight_flushes` per shard: the bound caps concurrent
    /// execution, not how many flushes are spawned and waiting.
    /// Keyed by shard
    /// index; a shard with no flush in flight has no entry, equivalent to 0.
    /// Not part of [`IngestMetricsSnapshot`]'s flat counters because it is a
    /// gauge with a per-shard dimension, unlike everything else in this
    /// struct (see the module docs' "no per-shard dimension" note); read it
    /// via [`IngestMetrics::in_flight_flushes_by_shard`].
    in_flight_flushes: Mutex<HashMap<u32, i64>>,
    /// `flushes_by_size` split by shard, incremented at the same site. Keyed
    /// by shard index; a shard that never size-flushed has no entry. Read via
    /// [`IngestMetrics::size_flushes_by_shard`].
    size_flushes_by_shard: Mutex<HashMap<u32, u64>>,
    /// Per-shard ingest-skew accounting (issue #865): message throughput and
    /// the on-actor / flush-permit-wait / off-actor time split, so an argument
    /// about shard-actor throughput rests on measured per-shard figures rather
    /// than assertion.
    /// Like `in_flight_flushes` above, it carries a per-shard dimension the
    /// flat `Copy` [`IngestMetricsSnapshot`] cannot hold, so it is read via
    /// [`IngestMetrics::shard_skew_by_shard`] rather than folded into the
    /// snapshot.
    ///
    /// Lock-free, one [`ShardSkewAtomics`] per shard, indexed by shard number.
    /// `record_shard_enqueued`/`record_shard_processed` run once per `Write`
    /// message, so this path must not serialise every shard on one lock: a
    /// process-wide mutex here would add a contention point to the very path
    /// #865 measures and could manufacture the throughput limit it exists to
    /// test for.
    ///
    /// Preallocated by [`IngestMetrics::new`] to [`SHARD_SKEW_CAPACITY`], which
    /// covers every shard index `write_points` can route to, not just the
    /// configured `shard_count`. The shard set is *not* fixed for the process:
    /// [`crate::generation::GenerationSwitch`] keeps one shard-actor set per
    /// distinct `shard_count` seen and takes the live count from the tenant's
    /// generation history (`ravel_catalog::active_shard_count`), so a tenant
    /// that activates a larger generation routes to indices above
    /// `config.shard_count` (ADR-0052 section 2). Sizing to `shard_count` would
    /// drop exactly those shards, and dropping them biases the measurement
    /// toward reporting *less* skew than there is, in a metric that exists to
    /// settle a skew argument (issue #865).
    ///
    /// `IngestMetrics::default()` allocates none. An index at or above the
    /// slice is still dropped rather than counted, matching the best-effort
    /// nature of this observability; [`SHARD_SKEW_CAPACITY`] is chosen so no
    /// generation the catalog accepts can reach that case.
    ///
    /// The accumulator itself is [`ShardSkew`], shared with the logs pipeline's
    /// [`crate::log_metrics::LogIngestMetrics`] so both report the same three
    /// spans under the same ordering rules.
    shard_skew: ShardSkew,
    /// Metadata-record GETs issued by the metric metadata sink's flush window
    /// (ADR-0085 decision 1). The ADR budgets one GET per tenant per window
    /// with a non-empty pending set, so this is the counter an operator checks
    /// that budget against. Exported as
    /// `ingest_metadata_flush_gets_total`.
    metadata_flush_gets: AtomicU64,
    /// Metadata-record CAS PUTs *attempted* by the sink's flush window
    /// (ADR-0085 decision 1), including an attempt that lost its CAS and was
    /// retried, so `puts - conflicts` is the number that landed. The ADR
    /// budgets at most one PUT per tenant per window in the conflict-free
    /// case. Exported as `ingest_metadata_flush_puts_total`.
    metadata_flush_puts: AtomicU64,
    /// Flush windows whose metadata update was dropped: a CAS that still
    /// conflicted after `max_cas_retries`, or any other read/write failure
    /// against the record. Never fatal to an ingest request (the flush is off
    /// the acknowledgement path entirely) and never silent, which is what this
    /// counter is for. Exported as `ingest_metadata_flush_dropped_total`.
    metadata_flush_dropped: AtomicU64,
    /// Metric family names not added to a tenant's metadata record because it
    /// was already at the per-tenant entry cap (ADR-0085 decision 1). The
    /// points themselves are still ingested and queryable; only the metadata
    /// entry is dropped. Exported as
    /// `ingest_metadata_entries_dropped_total`.
    metadata_entries_dropped: AtomicU64,
    /// Bounded-cardinality per-tenant PUT attribution (ADR-0076 decision 2).
    /// Unlike every flat counter above it carries a per-tenant dimension, so
    /// it is kept bounded by a top-K cap rather than exposed as an unbounded
    /// label, and is read via [`IngestMetrics::tenant_put_attribution`] rather
    /// than folded into [`IngestMetricsSnapshot`] (which is `Copy`). See
    /// [`crate::attribution`] for the counting convention and eviction policy.
    put_attribution: TenantPutAttribution,
    /// Points acknowledged in buffered mode: lost, by cause, and not yet
    /// written (ADR-5479 decision 5). Counts points, where the `abandoned_*`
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

/// Accumulator behind [`IngestMetrics::shard_skew`], one per shard. Each field
/// is an independent [`AtomicU64`] so the per-message enqueue/process path
/// updates its own shard with no lock and no cross-shard contention; the public
/// [`ShardSkewStats`] is its point-in-time copy with `queue_depth` derived.
///
/// # Ordering of the `on_actor_ns` / `messages_processed` pair
///
/// The two are separate atomics, so a reader cannot get an instantaneous
/// snapshot of both. What it does get is a one-directional guarantee, which is
/// the direction that matters for the derived mean `on_actor_ns /
/// messages_processed`:
///
/// - The writer adds to `on_actor_ns` with `Relaxed`, then bumps
///   `messages_processed` with `Release`.
/// - [`IngestMetrics::shard_skew_by_shard`] loads `messages_processed` with
///   `Acquire` **first**, then `on_actor_ns` with `Relaxed`.
///
/// The `Release`/`Acquire` pair and the release sequence formed by the chain of
/// `fetch_add` read-modify-writes make every `on_actor_ns` addend that preceded
/// a counted message visible to that reader. So a message can never be counted
/// without its time, which would report the actor as *faster* than it is --
/// precisely the direction that would manufacture evidence for the claim this
/// metric exists to test (issue #865, and the earlier defect where permit wait
/// was folded into `on_actor_ns`).
///
/// The opposite tear is still observable and is deliberate: a reader can see an
/// `on_actor_ns` addend whose message has not yet been counted, so the mean can
/// read high by at most one in-flight message's time per concurrent actor. Both
/// counters are cumulative, so that self-heals on the next read. All other
/// fields are plain `Relaxed` monotonic counters with no paired counter to tear
/// against.
#[derive(Debug, Default)]
struct ShardSkewAtomics {
    messages_enqueued: AtomicU64,
    messages_processed: AtomicU64,
    on_actor_ns: AtomicU64,
    flush_permit_wait_ns: AtomicU64,
    off_actor_ns: AtomicU64,
    /// Gauge, not a counter: the actor `store`s its current spawned-but-unreaped
    /// flush-task count here whenever that count changes (issue #1740).
    flushes_queued: AtomicU64,
    flush_trigger_deferred: AtomicU64,
}

/// The per-shard skew accumulator (issue #865), shared by the metrics pipeline's
/// [`IngestMetrics`] and the logs pipeline's
/// [`crate::log_metrics::LogIngestMetrics`]. Both pipelines have the same
/// actor/semaphore/spawned-flush shape (ADR-0067), so both partition a shard's
/// flush pipeline into the same three spans described on [`ShardSkewStats`];
/// keeping one implementation keeps the ordering guarantee documented on
/// [`ShardSkewAtomics`] from having to hold in two places.
///
/// Lock-free: one [`ShardSkewAtomics`] per shard index, addressed by a single
/// bounds-checked index. The per-message path must not serialise every shard on
/// one lock, or it would add a contention point to the very path #865 measures.
#[derive(Debug, Default)]
pub(crate) struct ShardSkew {
    shards: Box<[ShardSkewAtomics]>,
}

impl ShardSkew {
    /// Preallocates `max(shard_count, SHARD_SKEW_CAPACITY)` per-shard cells. See
    /// [`SHARD_SKEW_CAPACITY`] for why the capacity is not `shard_count`.
    /// `ShardSkew::default()` allocates none, so an accumulator built that way
    /// records nothing.
    pub(crate) fn with_capacity(shard_count: u32) -> Self {
        let capacity = shard_count.max(SHARD_SKEW_CAPACITY) as usize;
        ShardSkew {
            shards: (0..capacity).map(|_| ShardSkewAtomics::default()).collect(),
        }
    }

    /// One `Write` message sent into shard `shard`'s channel, counted at the
    /// router's `send`, so `messages_enqueued - messages_processed` is the depth
    /// still in the channel.
    pub(crate) fn record_enqueued(&self, shard: u32) {
        if let Some(s) = self.shards.get(shard as usize) {
            s.messages_enqueued.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// One `Write` message pulled and handled by shard `shard`'s actor, plus the
    /// injected-`Clock` nanoseconds the actor spent handling it. The
    /// `on_actor_ns` addend is stored before the processed count is bumped, and
    /// the count is bumped with `Release` against the `Acquire` load in
    /// [`Self::by_shard`], so a concurrent reader is at worst one message behind
    /// on the count and never credits a processed message with no time. See
    /// [`ShardSkewAtomics`] for why that one direction is the one worth paying
    /// an ordering for.
    pub(crate) fn record_processed(&self, shard: u32, on_actor_ns: u64) {
        if let Some(s) = self.shards.get(shard as usize) {
            s.on_actor_ns.fetch_add(on_actor_ns, Ordering::Relaxed);
            s.messages_processed.fetch_add(1, Ordering::Release);
        }
    }

    /// One flush task's injected-`Clock` wait on shard `shard`'s
    /// `max_inflight_flushes` semaphore. The acquire runs inside the spawned
    /// flush task (issue #1292), so this is off-actor time: nothing subtracts it
    /// from `on_actor_ns`. A rising figure still means "flushes are backed up",
    /// now with the actor still draining rather than parked behind them.
    pub(crate) fn record_flush_permit_wait_ns(&self, shard: u32, wait_ns: u64) {
        if let Some(s) = self.shards.get(shard as usize) {
            s.flush_permit_wait_ns.fetch_add(wait_ns, Ordering::Relaxed);
        }
    }

    /// One completed flush task's injected-`Clock` nanoseconds. Bracketed inside
    /// the spawned task with the permit already held (ADR-0067), so it re-counts
    /// neither `on_actor_ns` nor the `flush_permit_wait_ns` that preceded the
    /// spawn.
    pub(crate) fn record_off_actor_ns(&self, shard: u32, off_actor_ns: u64) {
        if let Some(s) = self.shards.get(shard as usize) {
            s.off_actor_ns.fetch_add(off_actor_ns, Ordering::Relaxed);
        }
    }

    /// Publish shard `shard`'s current spawned-but-unreaped flush-task count
    /// (issue #1740). A `store`, because this is a gauge: the actor writes the
    /// whole value wherever its flush set changes length, and it is the only
    /// writer for its own shard.
    pub(crate) fn record_flushes_queued(&self, shard: u32, queued: u64) {
        if let Some(s) = self.shards.get(shard as usize) {
            s.flushes_queued.store(queued, Ordering::Relaxed);
        }
    }

    /// One size or age flush trigger refused because shard `shard` was already
    /// at `max_queued_flushes` (issue #1740), or because the tenant already
    /// held its per-tenant flush share (ADR-2708 D3), with the buffer under its
    /// memory and object backstops.
    pub(crate) fn record_flush_trigger_deferred(&self, shard: u32) {
        if let Some(s) = self.shards.get(shard as usize) {
            s.flush_trigger_deferred.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Sum of `flush_trigger_deferred` across every shard, as one relaxed
    /// atomic load per shard rather than the full [`Self::by_shard`] snapshot
    /// (ADR-3718 D1): the head-hold backlog detector samples this every
    /// 100 ms and must not build a per-shard map to do it.
    pub(crate) fn flush_trigger_deferred_total(&self) -> u64 {
        self.shards
            .iter()
            .map(|s| s.flush_trigger_deferred.load(Ordering::Relaxed))
            .sum()
    }

    /// Point-in-time per-shard figures, sorted by shard index. A shard with no
    /// recorded activity is simply absent. `queue_depth` is derived here as
    /// `messages_enqueued - messages_processed`, saturating at 0.
    pub(crate) fn by_shard(&self) -> Vec<(u32, ShardSkewStats)> {
        // Preallocated by shard index, so iteration is already shard-ordered. A
        // shard that never enqueued or processed a message reads all-zero and is
        // omitted, matching the prior map's "absent, equivalent to all-zero".
        self.shards
            .iter()
            .enumerate()
            .filter_map(|(shard, s)| {
                let messages_enqueued = s.messages_enqueued.load(Ordering::Relaxed);
                // Acquire, and before `on_actor_ns`: pairs with the `Release`
                // in `record_processed` so every counted message's time addend
                // is already visible below.
                let messages_processed = s.messages_processed.load(Ordering::Acquire);
                let on_actor_ns = s.on_actor_ns.load(Ordering::Relaxed);
                let flush_permit_wait_ns = s.flush_permit_wait_ns.load(Ordering::Relaxed);
                let off_actor_ns = s.off_actor_ns.load(Ordering::Relaxed);
                let flushes_queued = s.flushes_queued.load(Ordering::Relaxed);
                let flush_trigger_deferred = s.flush_trigger_deferred.load(Ordering::Relaxed);
                if messages_enqueued == 0
                    && messages_processed == 0
                    && on_actor_ns == 0
                    && flush_permit_wait_ns == 0
                    && off_actor_ns == 0
                    && flushes_queued == 0
                    && flush_trigger_deferred == 0
                {
                    return None;
                }
                Some((
                    shard as u32,
                    ShardSkewStats {
                        messages_enqueued,
                        messages_processed,
                        queue_depth: messages_enqueued.saturating_sub(messages_processed),
                        on_actor_ns,
                        flush_permit_wait_ns,
                        off_actor_ns,
                        flushes_queued,
                        flush_trigger_deferred,
                    },
                ))
            })
            .collect()
    }
}

/// Point-in-time per-shard ingest-skew figures (issue #865). Read via
/// [`IngestMetrics::shard_skew_by_shard`]; a benchmark reaches it through
/// [`crate::IngestRouter::metrics`], the same handle it already reads
/// [`IngestMetrics::in_flight_flushes_by_shard`] through.
///
/// # The three time spans
///
/// `on_actor_ns`, `flush_permit_wait_ns`, and `off_actor_ns` partition a
/// shard's flush pipeline into three spans that share no nanosecond of any
/// sampled interval. Each is bracketed on the injected [`crate::Clock`] at a
/// distinct code boundary in `shard.rs`, and the three boundaries are
/// consecutive:
///
/// 1. `on_actor_ns` runs from the actor pulling a `Write` message off its
///    channel to `handle_write` returning. Spawning a flush task is part of
///    that window; waiting for the flush permit is not, because the actor no
///    longer does it (ADR-1642).
/// 2. `flush_permit_wait_ns` runs inside the spawned flush task, from its
///    first poll to the `max_inflight_flushes` semaphore acquire granting a
///    permit.
/// 3. `off_actor_ns` runs from that acquire returning to `run_flush`
///    returning, in the same spawned task.
///
/// Span 1 is the only one that accrues on the actor task. Spans 2 and 3 accrue
/// in spawned flush tasks that run *concurrently* with the actor, which is the
/// entire point of ADR-0067's pipelining, so each is a sum over concurrent
/// tasks and each can legitimately exceed wall time: span 3 whenever
/// `max_inflight_flushes > 1`, and span 2 whenever more than one flush task is
/// queued behind the permit, which the bound does not cap (ADR-1642 moved the
/// acquire into the task, so flushes are spawned freely and queue there).
/// Overlapping in wall time is not double-counting: no single sampled interval
/// is added to two counters. Within one flush task spans 2 and 3 are
/// consecutive and disjoint by construction, and neither is ever charged to
/// the actor.
///
/// This is a change of meaning for span 2, not only of code: before ADR-1642
/// it measured a window during which the shard's actor was parked and no other
/// tenant on the shard could make progress. It now measures a window during
/// which the flush's buffer is held but the actor is free, so a rising figure
/// here is a flush-throughput signal rather than a head-of-line-blocking one.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ShardSkewStats {
    /// `Write` messages the router sent into this shard's channel.
    pub messages_enqueued: u64,
    /// `Write` messages this shard's actor pulled and handled. `FlushNow` and
    /// `Shutdown` are excluded from both this and `messages_enqueued`: they are
    /// control messages, not ingest load, and counting them would break the
    /// enqueued-minus-processed depth identity below.
    pub messages_processed: u64,
    /// Messages enqueued into this shard's channel but not yet processed by its
    /// actor, at snapshot time: `messages_enqueued - messages_processed`.
    /// Saturating, so a read that catches the two counters mid-update (enqueue
    /// runs on the router task, process on the actor task) reports 0 rather
    /// than underflowing.
    pub queue_depth: u64,
    /// Injected-`Clock` nanoseconds the actor task spent processing this
    /// shard's `Write` messages: the serial merge-and-pin work the actor
    /// genuinely serialises, and nothing else. It excludes the flush, which
    /// ADR-0067 moved into a spawned task (`off_actor_ns`), and the wait for a
    /// flush permit (`flush_permit_wait_ns`), which ADR-1642 moved into that
    /// same task.
    pub on_actor_ns: u64,
    /// Injected-`Clock` nanoseconds this shard's spawned flush tasks spent
    /// parked on the `max_inflight_flushes` semaphore before they could run
    /// (ADR-0067 decision 2 as superseded by ADR-1642). This runs off the
    /// actor: the task is waiting for an earlier flush of this same shard to
    /// release its permit, while the actor keeps pulling messages for every
    /// tenant on the shard. A rising figure here says flushing is the
    /// bottleneck; a rising `on_actor_ns` says the single-threaded actor is.
    ///
    /// A sum over concurrently waiting tasks, so it can exceed wall time.
    ///
    /// Counted for every flush trigger, not only the size trigger inside
    /// `handle_write`: an age or manual flush waits on the same semaphore.
    pub flush_permit_wait_ns: u64,
    /// Injected-`Clock` nanoseconds spent in this shard's flush tasks, which
    /// run OFF the actor (ADR-0067): exemplar admission, encode, and both PUTs.
    /// Measured from inside the spawned task with the permit already held, so
    /// it never re-counts `flush_permit_wait_ns`. Kept distinct from
    /// `on_actor_ns` so a measurement can tell an actor-thread bottleneck from
    /// a flush bottleneck -- the exact ambiguity a single figure cannot
    /// resolve.
    pub off_actor_ns: u64,
    /// Gauge: flush tasks this shard's actor has spawned and not yet reaped,
    /// at snapshot time (issue #1740). Counts a flush parked on the
    /// `max_inflight_flushes` semaphore the same as one executing against the
    /// object store, because both hold a flush window of memory and an
    /// ADR-0069 charge. `IngestConfig::max_queued_flushes` is its ceiling in
    /// steady state: at the ceiling the actor refuses further size and age
    /// triggers and bumps `flush_trigger_deferred` instead of spawning.
    ///
    /// It can read ABOVE that ceiling, and that is not a bug. A tenant buffer
    /// over its memory backstop spawns whatever the trigger, because the
    /// backstop is the only bound on that buffer's resident memory. No count
    /// bounds that overshoot: an exempt spawn drains the buffer it fires on,
    /// so the same tenant crosses again after buffering another backstop's
    /// worth, and each crossing adds a window rather than replacing one.
    /// Under [`crate::IngestByteBudgetLimit::Bounded`] the byte budget
    /// bounds the accumulation; under
    /// [`crate::IngestByteBudgetLimit::Unlimited`] only the length of the
    /// store stall does. A reading above the cap with no matching rise in
    /// `flush_trigger_deferred` is that exemption at work, which is memory
    /// pressure, not a queue that lost its bound.
    ///
    /// Distinct from the pipeline's in-flight-flush gauge
    /// ([`IngestMetrics::in_flight_flushes_by_shard`]) in when it stops
    /// counting: in-flight stops when the flush task's guard drops, this one
    /// when the actor next reaps the finished task, so this is the figure the
    /// cap is enforced against and it reads at or above the other.
    pub flushes_queued: u64,
    /// Size and age flush triggers this shard refused because `flushes_queued`
    /// was already at `IngestConfig::max_queued_flushes` (issue #1740), or
    /// because the tenant already held its
    /// `IngestConfig::max_inflight_flushes_per_tenant` share (ADR-2708 D3). The
    /// tenant's rows stay buffered with their arrival bookkeeping intact and
    /// the next tick re-fires the trigger, so a nonzero figure is deferred
    /// work, never lost work. Sustained growth means flushes are not draining
    /// and every tenant this shard refuses is missing its visibility deadline.
    ///
    /// Drain triggers ([`FlushTrigger::Manual`]: explicit flush-all, shutdown,
    /// channel close) are never refused and never counted here, and neither
    /// is a trigger on a buffer over its memory or object backstop: that one
    /// spawns past the cap rather than let a buffer grow unbounded, so
    /// `flushes_queued` can rise while this stays flat.
    pub flush_trigger_deferred: u64,
}

/// Point-in-time copy of [`IngestMetrics`] for scraping. See the
/// [module docs](self) for each field's timing convention.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IngestMetricsSnapshot {
    pub flushes_by_size: u64,
    pub flushes_by_age: u64,
    pub flushes_by_age_adaptive: u64,
    pub flushes_by_age_floor: u64,
    pub flushes_by_arrival: u64,
    pub arrival_coalesced: u64,
    pub flushes_manual: u64,
    pub put_retries: u64,
    pub abandoned_retry_exhausted: u64,
    /// Flushes abandoned by their flush-open deadline while queued for a permit
    /// or waiting on the write gate, before any store call (issue #1739).
    /// Distinct from `abandoned_retry_exhausted` (a store failure).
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
    pub buffered_points_total: u64,
    pub acks_ok: u64,
    pub acks_err: u64,
    pub series_id_collisions: u64,
    /// Delta points whose (series, timestamp) already held a different value in
    /// the same shard buffer, counted when that buffer's flush commits; both
    /// values are stored. An identical point does not count, a cumulative point
    /// never does, and a collision across two flushes is not seen (ADR-5698
    /// decision 5). Exported as `ravel_ingest_delta_timestamp_collisions_total`.
    pub delta_timestamp_collisions: u64,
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
    /// Multi-shard Strict writes returned as `WriteError::PartialWrite`
    /// (issue #1130): a partial multi-shard commit. Exported as
    /// `ravel_ingest_partial_writes_total`.
    pub partial_writes: u64,
    /// Writes refused at the flush deferral cap
    /// (`WriteError::DeferralCapReached`). Exported as
    /// `ravel_ingest_deferral_cap_refused_total`.
    pub deferral_cap_refused: u64,
    pub shard_deaths: u64,
    /// Shards condemned after exhausting their respawn budget (issue #1299).
    /// Nonzero drives `IngestRouter::ready` false so `/readyz` turns 503.
    pub shards_condemned: u64,
    pub exemplars_written_total: u64,
    pub exemplars_dropped_total: u64,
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
    /// from their own counter. Exported as
    /// `ravel_ingest_rerouted_flushes_total{reason="retired_index"}`.
    pub rerouted_flushes_retired_index: u64,
    /// The hand-backs whose reason was [`HandBackReason::GenerationMismatch`],
    /// read from their own counter. Exported as
    /// `ravel_ingest_rerouted_flushes_total{reason="generation_mismatch"}`.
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
    /// `ingest_metadata_flush_gets_total` (ADR-0085 decision 1).
    pub metadata_flush_gets_total: u64,
    /// `ingest_metadata_flush_puts_total` (ADR-0085 decision 1). Counts PUT
    /// attempts, so a CAS-conflicted attempt is included.
    pub metadata_flush_puts_total: u64,
    /// `ingest_metadata_flush_dropped_total` (ADR-0085 decision 1).
    pub metadata_flush_dropped_total: u64,
    /// `ingest_metadata_entries_dropped_total` (ADR-0085 decision 1).
    pub metadata_entries_dropped_total: u64,
    /// Sum across shards of [`IngestMetrics::in_flight_flushes_by_shard`] at
    /// snapshot time. The per-shard breakdown does not fit this struct's flat
    /// Copy shape; call `in_flight_flushes_by_shard` directly for that.
    pub in_flight_flushes_total: u64,
    /// Sum across shards of `flush_permit_wait_ns` from
    /// [`IngestMetrics::shard_skew_by_shard`] at snapshot time: total
    /// injected-`Clock` nanoseconds every flush task has spent waiting on its
    /// shard's `max_inflight_flushes` semaphore. The per-shard breakdown does
    /// not fit this struct's flat Copy shape; call `shard_skew_by_shard`
    /// directly for that.
    pub flush_permit_wait_ns_total: u64,
    /// Sum across shards of `flushes_queued` from
    /// [`IngestMetrics::shard_skew_by_shard`] at snapshot time: flush tasks
    /// spawned and not yet reaped, the quantity
    /// [`crate::IngestConfig::max_queued_flushes`] caps per shard (issue
    /// #1740). A gauge, so this sum is point-in-time and can fall. It can read
    /// above `shard_count * max_queued_flushes`: a buffer over its memory
    /// backstop spawns past the cap. The per-shard breakdown does not fit this
    /// struct's flat Copy shape; call `shard_skew_by_shard` directly for that.
    pub flushes_queued_total: u64,
    /// Sum across shards of `flush_trigger_deferred` from
    /// [`IngestMetrics::shard_skew_by_shard`] at snapshot time: size and age
    /// flush triggers refused because the shard was already at
    /// `max_queued_flushes` (issue #1740) or the tenant at its per-tenant
    /// flush share (ADR-2708 D3). Cumulative. The per-shard breakdown
    /// does not fit this struct's flat Copy shape; call `shard_skew_by_shard`
    /// directly for that.
    pub flush_trigger_deferred_total: u64,
    /// Pending strict-mode acks outstanding against the router's
    /// [`crate::PendingAckBudget`] (ADR-2793 decision 4). A gauge. Always 0 from
    /// a bare [`IngestMetrics::snapshot`], which has no budget to read; populated
    /// by [`crate::IngestRouter::metrics_snapshot`], the router-level accessor
    /// that composes this snapshot with its own budget's `held()`.
    pub pending_strict_acks: u64,
    /// Strict writes refused a pending-ack permit because
    /// [`Self::pending_strict_acks`] was already at the budget's ceiling (the
    /// limit given to `PendingAckBudget::new`). Cumulative. Same populate-only-
    /// through-the-router caveat as `pending_strict_acks`.
    pub pending_ack_shed: u64,
    /// Points acknowledged in buffered mode: lost, by cause, and not yet
    /// written (ADR-5479 decision 5). The metrics pipeline leaves
    /// `shutdown_overrun` at 0.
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

impl IngestMetrics {
    /// Metrics for a router whose generation-0 set has `shard_count` shards.
    /// Preallocates the lock-free per-shard skew accumulators (issue #865) so
    /// the per-message path indexes straight into the slice with no lock.
    ///
    /// The preallocation is [`SHARD_SKEW_CAPACITY`], not `shard_count`: a
    /// tenant that activates a larger generation routes to shard indices above
    /// the configured count (ADR-0052 section 2), and those must be counted
    /// too. `shard_count` still participates only as a lower bound, for a
    /// process configured above the catalog's own ceiling.
    ///
    /// `IngestMetrics::default()` allocates none, which suits the many tests
    /// and sinks that never touch the per-shard counters.
    pub fn new(shard_count: u32) -> Self {
        IngestMetrics {
            shard_skew: ShardSkew::with_capacity(shard_count),
            ..Default::default()
        }
    }

    pub(crate) fn record_flush(&self, trigger: FlushTrigger) {
        let counter = match trigger {
            FlushTrigger::Size => &self.flushes_by_size,
            FlushTrigger::Age => &self.flushes_by_age,
            FlushTrigger::AgeAdaptive => &self.flushes_by_age_adaptive,
            FlushTrigger::AgeFloor => &self.flushes_by_age_floor,
            FlushTrigger::Arrival => &self.flushes_by_arrival,
            FlushTrigger::Manual => &self.flushes_manual,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    /// Counts one size flush against `shard`, beside the router-wide
    /// `flushes_by_size` that [`IngestMetrics::record_flush`] keeps.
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

    /// Adjusts shard `shard`'s in-flight-flush gauge by `delta`. Both deltas
    /// belong to `shard.rs`'s `InFlightFlushGuard`: +1 in its constructor, -1
    /// in its `Drop`, including on panic. Nothing else may call this, or the
    /// two can disagree. Poison recovery rather than a
    /// panic on a poisoned lock: a gauge is best-effort self-observability,
    /// not a durability path, so a prior panicked holder must not take this
    /// one down with it.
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
    /// [`IngestMetrics::in_flight_flushes_by_shard`] applies on read. Tests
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

    /// One `Write` message sent by the router into shard `shard`'s channel
    /// (issue #865). Enqueue-time: counted at the router's `send`, so
    /// `messages_enqueued - messages_processed` is the depth still in the
    /// channel.
    pub(crate) fn record_shard_enqueued(&self, shard: u32) {
        self.shard_skew.record_enqueued(shard);
    }

    /// One `Write` message pulled and handled by shard `shard`'s actor, plus
    /// the injected-`Clock` nanoseconds the actor spent handling it -- the
    /// on-actor serial section, excluding both the flush that runs off the
    /// actor and any flush-permit wait the caller already subtracted (issue
    /// #865). The `on_actor_ns` addend is stored before the processed count is
    /// bumped, and the count is bumped with `Release` against the `Acquire`
    /// load in [`IngestMetrics::shard_skew_by_shard`], so a concurrent reader
    /// is at worst one message behind on the count and never credits a
    /// processed message with no time. See [`ShardSkewAtomics`] for why that
    /// one direction is the one worth paying an ordering for.
    pub(crate) fn record_shard_processed(&self, shard: u32, on_actor_ns: u64) {
        self.shard_skew.record_processed(shard, on_actor_ns);
    }

    /// One flush task's injected-`Clock` wait on shard `shard`'s
    /// `max_inflight_flushes` semaphore (issue #865). Recorded inside the spawned
    /// flush task, where the acquire now happens (issue #1292), so it is no longer
    /// on-actor time and nothing subtracts it from `on_actor_ns`. It is still the
    /// backpressure signal "flushes are backed up": a rising figure means tasks
    /// are queuing for a permit while the actor keeps draining.
    pub(crate) fn record_shard_flush_permit_wait_ns(&self, shard: u32, wait_ns: u64) {
        self.shard_skew.record_flush_permit_wait_ns(shard, wait_ns);
    }

    /// One completed flush task's injected-`Clock` nanoseconds, attributed to
    /// the shard it flushed (issue #865). Bracketed inside the spawned task
    /// with the permit already held (ADR-0067), so it re-counts neither the
    /// actor's `on_actor_ns` nor the `flush_permit_wait_ns` that preceded the
    /// spawn. It does run concurrently with the actor in wall time, which is
    /// what pipelining is for; see [`ShardSkewStats`] for why that is not
    /// double-counting.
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
    /// #865). A shard with no recorded activity is simply absent. `queue_depth`
    /// is derived here as `messages_enqueued - messages_processed`, saturating
    /// at 0.
    ///
    /// This is not an instantaneous snapshot of all five counters: they are
    /// independent atomics under concurrent recording. The one guarantee is
    /// that `messages_processed` never runs ahead of the `on_actor_ns` it
    /// belongs to; see [`ShardSkewAtomics`] for the ordering and for the bound
    /// on the tear in the other direction.
    pub fn shard_skew_by_shard(&self) -> Vec<(u32, ShardSkewStats)> {
        self.shard_skew.by_shard()
    }

    /// Attribute one completed flush's PUTs to `tenant` (success-time,
    /// ADR-0076 decision 2). Called from the terminal success path of
    /// `shard.rs`'s `run_flush`, after both the data-object and commit-record
    /// PUTs have landed.
    pub(crate) fn record_flush_puts(&self, tenant: TenantHash) {
        self.put_attribution.record_flush(tenant);
    }

    /// The bounded-cardinality per-tenant PUT attribution (ADR-0076 decision
    /// 2). A caller outside this crate reads the current top-K via
    /// [`TenantPutAttribution::top_n`]; a later operator-facing endpoint (T4)
    /// consumes it. Reachable from `IngestRouter` through
    /// [`crate::IngestRouter::metrics`].
    pub fn tenant_put_attribution(&self) -> &TenantPutAttribution {
        &self.put_attribution
    }

    /// The counts of points acknowledged in buffered mode, for the router's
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
    /// store calls were in flight (`WriteError::Abandoned`): a durability
    /// signal, retryable.
    pub(crate) fn record_abandoned_retry_exhausted(&self) {
        self.abandoned_retry_exhausted
            .fetch_add(1, Ordering::Relaxed);
    }

    /// A flush abandoned because its flush-open deadline elapsed while it was
    /// queued for a permit or waiting on the write gate, before any store call
    /// (`WriteError::Abandoned`, issue #1739): a contention signal, retryable.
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
    /// pinned hour's end plus `max_flush_lifetime` (`WriteError::Abandoned`,
    /// ADR-2708 D3): a contention signal, retryable.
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
    /// object (`WriteError::SegmentBuild`): a client signal, not retryable.
    pub(crate) fn record_abandoned_input_rejected(&self) {
        self.abandoned_input_rejected
            .fetch_add(1, Ordering::Relaxed);
    }

    /// A flush whose write gate encode returned no result
    /// (`WriteError::ShardUnavailable`): a server fault, retryable.
    pub(crate) fn record_flush_gate_fault(&self) {
        self.flush_gate_faults.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_buffered(&self, bytes: u64, points: u64) {
        self.buffered_bytes_total
            .fetch_add(bytes, Ordering::Relaxed);
        self.buffered_points_total
            .fetch_add(points, Ordering::Relaxed);
    }

    pub(crate) fn record_acks(&self, count: usize, ok: bool) {
        let counter = if ok { &self.acks_ok } else { &self.acks_err };
        counter.fetch_add(count as u64, Ordering::Relaxed);
    }

    pub(crate) fn record_series_id_collision(&self) {
        self.series_id_collisions.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_delta_timestamp_collisions(&self, count: u64) {
        self.delta_timestamp_collisions
            .fetch_add(count, Ordering::Relaxed);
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
    /// residue, with the residual tenant count; never from the `FlushNow`
    /// drain, which retries its residue on the next trigger.
    pub(crate) fn record_flush_all_residue(&self, count: u64) {
        self.flush_all_residue_tenants
            .fetch_add(count, Ordering::Relaxed);
    }

    /// One multi-shard Strict write returned as `WriteError::PartialWrite`
    /// (issue #1130): at least one shard committed durably before a sibling
    /// failed. Recorded once per such write, at the router's error
    /// construction site.
    pub(crate) fn record_partial_write(&self) {
        self.partial_writes.fetch_add(1, Ordering::Relaxed);
    }

    /// One write refused at the flush deferral cap.
    pub(crate) fn record_deferral_cap_refused(&self) {
        self.deferral_cap_refused.fetch_add(1, Ordering::Relaxed);
    }

    /// One flush's exemplar outcome: `written` reached the object's EXEMPLARS
    /// section, `dropped` did not (no parent sample in the flush, or lost the
    /// flush-scoped window cap).
    pub(crate) fn record_exemplars(&self, written: u64, dropped: u64) {
        self.exemplars_written_total
            .fetch_add(written, Ordering::Relaxed);
        self.exemplars_dropped_total
            .fetch_add(dropped, Ordering::Relaxed);
    }

    pub(crate) fn record_shard_death(&self) {
        self.shard_deaths.fetch_add(1, Ordering::Relaxed);
    }

    /// One shard condemned after exhausting its respawn budget (issue #1299).
    /// Recorded at most once per shard of each live shard-actor set (deduped
    /// by that set's `ShardHandle`, so a reshard's second live handle for the
    /// same shard index condemns independently), on the death that spends the
    /// last respawn; drives `IngestRouter::ready` false.
    pub(crate) fn record_shard_condemned(&self) {
        self.shards_condemned.fetch_add(1, Ordering::Relaxed);
    }

    /// Shards condemned so far in this process (issue #1299). A direct atomic
    /// read for the readiness probe, cheaper than a full [`Self::snapshot`].
    pub fn condemned_shards(&self) -> u64 {
        self.shards_condemned.load(Ordering::Relaxed)
    }

    /// The failed-provisioning-read counters, for the router's switch.
    pub(crate) fn provisioning_read_failures(
        &self,
    ) -> Arc<crate::read_backoff::ProvisioningReadFailures> {
        Arc::clone(&self.provisioning_read_failures)
    }

    /// One write refused, or one buffer's stale-view episode at flush open,
    /// on a provisioning view the router cannot trust (fail closed).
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

    /// Flushes handed back so far, read by the router's drain to tell whether
    /// a pass moved rows into a set that already drained.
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

    /// One metadata-record GET issued by a flush window (ADR-0085 decision 1).
    pub(crate) fn record_metadata_flush_get(&self) {
        self.metadata_flush_gets.fetch_add(1, Ordering::Relaxed);
    }

    /// One metadata-record CAS PUT attempted by a flush window. Counted per
    /// attempt, so a conflicted-and-retried write counts more than once.
    pub(crate) fn record_metadata_flush_put(&self) {
        self.metadata_flush_puts.fetch_add(1, Ordering::Relaxed);
    }

    /// One flush window's metadata update dropped (CAS retries exhausted, or a
    /// read/write failure against the record). Visible, never fatal.
    pub(crate) fn record_metadata_flush_dropped(&self) {
        self.metadata_flush_dropped.fetch_add(1, Ordering::Relaxed);
    }

    /// `count` new family names not stored because the tenant's record was
    /// already at the per-tenant entry cap. The points stay ingested.
    pub(crate) fn record_metadata_entries_dropped(&self, count: u64) {
        self.metadata_entries_dropped
            .fetch_add(count, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> IngestMetricsSnapshot {
        let skew = self.shard_skew_by_shard();
        IngestMetricsSnapshot {
            flushes_by_size: self.flushes_by_size.load(Ordering::Relaxed),
            flushes_by_age: self.flushes_by_age.load(Ordering::Relaxed),
            flushes_by_age_adaptive: self.flushes_by_age_adaptive.load(Ordering::Relaxed),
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
            buffered_points_total: self.buffered_points_total.load(Ordering::Relaxed),
            acks_ok: self.acks_ok.load(Ordering::Relaxed),
            acks_err: self.acks_err.load(Ordering::Relaxed),
            series_id_collisions: self.series_id_collisions.load(Ordering::Relaxed),
            delta_timestamp_collisions: self.delta_timestamp_collisions.load(Ordering::Relaxed),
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
            shard_deaths: self.shard_deaths.load(Ordering::Relaxed),
            shards_condemned: self.shards_condemned.load(Ordering::Relaxed),
            exemplars_written_total: self.exemplars_written_total.load(Ordering::Relaxed),
            exemplars_dropped_total: self.exemplars_dropped_total.load(Ordering::Relaxed),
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
            metadata_flush_gets_total: self.metadata_flush_gets.load(Ordering::Relaxed),
            metadata_flush_puts_total: self.metadata_flush_puts.load(Ordering::Relaxed),
            metadata_flush_dropped_total: self.metadata_flush_dropped.load(Ordering::Relaxed),
            metadata_entries_dropped_total: self.metadata_entries_dropped.load(Ordering::Relaxed),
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
            // No budget to read here; `IngestRouter::metrics_snapshot` overwrites
            // both with the router's `PendingAckBudget` figures.
            pending_strict_acks: 0,
            pending_ack_shed: 0,
            acked_rows: self.acked_rows.snapshot(),
            data_puts: self.data_puts.snapshot(),
            flush_store_requests: self.flush_store_requests.snapshot(),
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_reflects_recorded_counters() {
        let metrics = IngestMetrics::default();
        metrics.record_flush(FlushTrigger::Size);
        metrics.record_flush(FlushTrigger::Age);
        metrics.record_flush(FlushTrigger::Age);
        metrics.record_flush(FlushTrigger::Manual);
        metrics.record_put_retry();
        metrics.record_abandoned_retry_exhausted();
        metrics.record_buffered(100, 3);
        metrics.record_acks(2, true);
        metrics.record_acks(1, false);
        metrics.record_series_id_collision();
        metrics.record_clock_regression();
        metrics.record_clock_regression_refused();
        metrics.record_clock_lag_refused();
        metrics.record_clock_lag_unchecked();
        metrics.record_clock_lag_unchecked();
        metrics.record_clock_lag_bypassed_at_shutdown();
        metrics.record_flush_all_residue(2);
        metrics.record_partial_write();
        metrics.record_deferral_cap_refused();
        metrics.record_shard_death();
        metrics.record_shard_condemned();
        metrics.record_exemplars(2, 5);

        let snap = metrics.snapshot();
        assert_eq!(snap.exemplars_written_total, 2);
        assert_eq!(snap.exemplars_dropped_total, 5);
        assert_eq!(snap.flushes_by_size, 1);
        assert_eq!(snap.flushes_by_age, 2);
        assert_eq!(snap.flushes_manual, 1);
        assert_eq!(snap.put_retries, 1);
        assert_eq!(snap.abandoned_retry_exhausted, 1);
        assert_eq!(snap.abandoned_input_rejected, 0);
        assert_eq!(snap.buffered_bytes_total, 100);
        assert_eq!(snap.buffered_points_total, 3);
        assert_eq!(snap.acks_ok, 2);
        assert_eq!(snap.acks_err, 1);
        assert_eq!(snap.series_id_collisions, 1);
        assert_eq!(snap.clock_regressions, 1);
        assert_eq!(snap.clock_regressions_refused, 1);
        assert_eq!(snap.clock_lag_refused, 1);
        assert_eq!(snap.clock_lag_unchecked, 2);
        assert_eq!(snap.clock_lag_bypassed_at_shutdown, 1);
        assert_eq!(snap.flush_all_residue_tenants, 2);
        assert_eq!(snap.partial_writes, 1);
        assert_eq!(snap.deferral_cap_refused, 1);
        assert_eq!(snap.shard_deaths, 1);
        assert_eq!(snap.shards_condemned, 1);
        assert_eq!(metrics.condemned_shards(), 1);
    }

    #[test]
    fn age_adaptive_trigger_counts_separately_from_fixed_age() {
        let metrics = IngestMetrics::default();
        metrics.record_flush(FlushTrigger::Age);
        metrics.record_flush(FlushTrigger::AgeAdaptive);
        metrics.record_flush(FlushTrigger::AgeAdaptive);

        let snap = metrics.snapshot();
        assert_eq!(snap.flushes_by_age, 1);
        assert_eq!(snap.flushes_by_age_adaptive, 2);
    }

    #[test]
    fn age_floor_trigger_counts_separately_from_both_age_counters() {
        let metrics = IngestMetrics::default();
        metrics.record_flush(FlushTrigger::Age);
        metrics.record_flush(FlushTrigger::AgeAdaptive);
        metrics.record_flush(FlushTrigger::AgeFloor);
        metrics.record_flush(FlushTrigger::AgeFloor);
        metrics.record_flush(FlushTrigger::AgeFloor);

        let snap = metrics.snapshot();
        assert_eq!(snap.flushes_by_age, 1);
        assert_eq!(snap.flushes_by_age_adaptive, 1);
        assert_eq!(snap.flushes_by_age_floor, 3);
    }

    #[test]
    fn arrival_trigger_counts_apart_from_size_and_age() {
        let metrics = IngestMetrics::default();
        metrics.record_flush(FlushTrigger::Arrival);
        metrics.record_flush(FlushTrigger::Arrival);
        metrics.record_flush(FlushTrigger::Age);
        metrics.record_arrival_coalesced();

        let snap = metrics.snapshot();
        assert_eq!(snap.flushes_by_arrival, 2);
        assert_eq!(snap.flushes_by_age, 1);
        assert_eq!(snap.flushes_by_size, 0);
        assert_eq!(snap.arrival_coalesced, 1);
    }

    #[test]
    fn in_flight_flush_gauge_tracks_per_shard_deltas() {
        let metrics = IngestMetrics::default();
        metrics.record_inflight_flush_delta(0, 1);
        metrics.record_inflight_flush_delta(0, 1);
        metrics.record_inflight_flush_delta(1, 1);
        assert_eq!(metrics.in_flight_flushes_by_shard(), vec![(0, 2), (1, 1)]);
        assert_eq!(metrics.snapshot().in_flight_flushes_total, 3);

        metrics.record_inflight_flush_delta(0, -1);
        assert_eq!(metrics.in_flight_flushes_by_shard(), vec![(0, 1), (1, 1)]);
        assert_eq!(metrics.snapshot().in_flight_flushes_total, 2);
    }

    #[test]
    fn shard_skew_tracks_per_shard_throughput_and_time_split() {
        let metrics = IngestMetrics::new(2);
        // Shard 0 takes three messages, shard 1 takes one: a skewed load.
        metrics.record_shard_enqueued(0);
        metrics.record_shard_enqueued(0);
        metrics.record_shard_enqueued(0);
        metrics.record_shard_enqueued(1);
        // Two of shard 0's three, and shard 1's one, have been processed; the
        // third message for shard 0 is still in the channel.
        metrics.record_shard_processed(0, 100);
        metrics.record_shard_processed(0, 200);
        metrics.record_shard_processed(1, 50);
        // Flush time lands off the actor, and only on shard 0 here.
        metrics.record_shard_off_actor_ns(0, 9_000);
        // Shard 0's second flush trigger found the semaphore at its bound and
        // parked; that wait is its own span, not part of either figure above.
        metrics.record_shard_flush_permit_wait_ns(0, 700);

        let skew = metrics.shard_skew_by_shard();
        assert_eq!(
            skew,
            vec![
                (
                    0,
                    ShardSkewStats {
                        messages_enqueued: 3,
                        messages_processed: 2,
                        queue_depth: 1,
                        on_actor_ns: 300,
                        flush_permit_wait_ns: 700,
                        off_actor_ns: 9_000,
                        flushes_queued: 0,
                        flush_trigger_deferred: 0,
                    }
                ),
                (
                    1,
                    ShardSkewStats {
                        messages_enqueued: 1,
                        messages_processed: 1,
                        queue_depth: 0,
                        on_actor_ns: 50,
                        flush_permit_wait_ns: 0,
                        off_actor_ns: 0,
                        flushes_queued: 0,
                        flush_trigger_deferred: 0,
                    }
                ),
            ]
        );
    }

    /// The three time spans accumulate independently: a permit wait recorded
    /// for a shard must move neither `on_actor_ns` nor `off_actor_ns`, and
    /// repeated waits sum rather than replace. Pins that the third counter was
    /// added as its own accumulator, not carved out of one of the other two.
    #[test]
    fn flush_permit_wait_accumulates_without_touching_the_other_two_spans() {
        let metrics = IngestMetrics::new(1);
        metrics.record_shard_processed(0, 40);
        metrics.record_shard_off_actor_ns(0, 500);
        metrics.record_shard_flush_permit_wait_ns(0, 60);
        metrics.record_shard_flush_permit_wait_ns(0, 90);

        let skew = metrics.shard_skew_by_shard();
        assert_eq!(
            skew,
            vec![(
                0,
                ShardSkewStats {
                    messages_enqueued: 0,
                    messages_processed: 1,
                    queue_depth: 0,
                    on_actor_ns: 40,
                    flush_permit_wait_ns: 150,
                    off_actor_ns: 500,
                    flushes_queued: 0,
                    flush_trigger_deferred: 0,
                }
            )]
        );
    }

    /// The queued-flush cap's two figures have different shapes and the
    /// accumulator must keep them apart: `flushes_queued` is a gauge the actor
    /// republishes at its current depth (a later smaller value wins), while
    /// `flush_trigger_deferred` counts refusals and only ever rises. A shard
    /// that has done nothing but refuse a trigger must still appear in the
    /// report, or the one shard at its cap is the one the reader cannot see.
    #[test]
    fn queued_flush_gauge_replaces_while_the_deferred_counter_accumulates() {
        let metrics = IngestMetrics::new(2);
        metrics.record_shard_flushes_queued(1, 3);
        metrics.record_shard_flushes_queued(1, 1);
        metrics.record_shard_flush_trigger_deferred(1);
        metrics.record_shard_flush_trigger_deferred(1);

        assert_eq!(
            metrics.shard_skew_by_shard(),
            vec![(
                1,
                ShardSkewStats {
                    messages_enqueued: 0,
                    messages_processed: 0,
                    queue_depth: 0,
                    on_actor_ns: 0,
                    flush_permit_wait_ns: 0,
                    off_actor_ns: 0,
                    flushes_queued: 1,
                    flush_trigger_deferred: 2,
                }
            )]
        );
    }

    #[test]
    fn shard_queue_depth_saturates_when_processed_leads_enqueued() {
        // The two counters are updated on different tasks (enqueue on the
        // router, process on the actor), so a snapshot can catch a processed
        // increment before its enqueue is visible. Depth must read 0, never
        // underflow to u64::MAX.
        let metrics = IngestMetrics::new(3);
        metrics.record_shard_processed(2, 0);
        let skew = metrics.shard_skew_by_shard();
        assert_eq!(
            skew,
            vec![(
                2,
                ShardSkewStats {
                    messages_enqueued: 0,
                    messages_processed: 1,
                    queue_depth: 0,
                    on_actor_ns: 0,
                    flush_permit_wait_ns: 0,
                    off_actor_ns: 0,
                    flushes_queued: 0,
                    flush_trigger_deferred: 0,
                }
            )]
        );
    }

    /// Item 3 (issue #865 review): the per-message enqueue/process path is
    /// lock-free per shard. It must still count exactly under concurrent
    /// multi-shard load, and concurrent writers to one shard must not lose an
    /// increment to a racing `fetch_add`. Several threads hammer each shard at
    /// once: every increment must land on its own shard, and every shard's
    /// totals must equal the number of messages driven into it.
    ///
    /// This is the evidence the review asked for that the lock-free rewrite
    /// loses no counts: an atomic `fetch_add` is read-modify-write, so a lost
    /// update would show here as a per-shard total below the exact expected
    /// figure. The process-wide mutex it replaced was the contention point on
    /// the very path #865 measures; per-shard atomics remove it without giving
    /// up exactness.
    #[test]
    fn shard_skew_counts_are_exact_under_concurrent_multi_shard_load() {
        use std::sync::Arc;
        use std::thread;

        const SHARDS: u32 = 8;
        const THREADS_PER_SHARD: u64 = 4;
        const MSGS_PER_THREAD: u64 = 5_000;
        const PER_MSG_NS: u64 = 7;
        let expected_per_shard = THREADS_PER_SHARD * MSGS_PER_THREAD;

        let metrics = Arc::new(IngestMetrics::new(SHARDS));
        let mut handles = Vec::new();
        for shard in 0..SHARDS {
            for _ in 0..THREADS_PER_SHARD {
                let metrics = Arc::clone(&metrics);
                handles.push(thread::spawn(move || {
                    for _ in 0..MSGS_PER_THREAD {
                        metrics.record_shard_enqueued(shard);
                        metrics.record_shard_processed(shard, PER_MSG_NS);
                    }
                }));
            }
        }
        for h in handles {
            h.join().expect("skew writer thread");
        }

        let skew = metrics.shard_skew_by_shard();
        assert_eq!(
            skew.len(),
            SHARDS as usize,
            "every shard recorded activity: {skew:?}"
        );
        for (shard, stats) in skew {
            assert_eq!(
                stats.messages_enqueued, expected_per_shard,
                "shard {shard} enqueued count is exact under concurrent load"
            );
            assert_eq!(
                stats.messages_processed, expected_per_shard,
                "shard {shard} processed count is exact under concurrent load"
            );
            assert_eq!(
                stats.on_actor_ns,
                expected_per_shard * PER_MSG_NS,
                "shard {shard} on-actor time sums every message exactly"
            );
            assert_eq!(
                stats.queue_depth, 0,
                "shard {shard} enqueued and processed counts match, so depth is 0"
            );
        }
    }

    /// The shard set is not fixed for the process: a tenant whose provisioning
    /// record activates a larger generation routes to shard indices above
    /// `config.shard_count` (ADR-0052 section 2, `generation.rs`). Sizing the
    /// skew slice to `config.shard_count` dropped every one of those shards
    /// silently, which biases the #865 measurement toward reporting less skew
    /// than there is.
    ///
    /// The premise is derived here rather than asserted: `active_shard_count`
    /// is the same pure rule `GenerationSwitch` routes on, so the shard index
    /// under test is one the router really can produce.
    #[test]
    fn shard_skew_covers_indices_above_the_configured_shard_count() {
        use ravel_catalog::{ShardGeneration, active_shard_count};

        const CONFIGURED: u32 = 4;
        let generations = vec![
            ShardGeneration {
                generation: 0,
                shard_count: CONFIGURED,
                activation_hour: 0,
                appended_unix_ns: 0,
            },
            ShardGeneration {
                generation: 1,
                shard_count: 16,
                activation_hour: 100,
                appended_unix_ns: 1,
            },
        ];
        let live = active_shard_count(&generations, 100);
        assert_eq!(live, 16, "generation 1 is active at hour 100");
        assert!(
            live > CONFIGURED,
            "the routed count must exceed the configured one for this test to mean anything"
        );

        let metrics = IngestMetrics::new(CONFIGURED);
        // The highest index generation 1 routes to, well above `CONFIGURED`.
        let shard = live - 1;
        metrics.record_shard_enqueued(shard);
        metrics.record_shard_enqueued(shard);
        metrics.record_shard_enqueued(shard);
        metrics.record_shard_processed(shard, 7_000);
        metrics.record_shard_flush_permit_wait_ns(shard, 11);
        metrics.record_shard_off_actor_ns(shard, 13);

        // Exact values, not "an entry exists" or "some count > 0": the defect
        // is a silently missing entry, so the assertion has to fail both when
        // the entry is absent and when any figure in it is wrong.
        assert_eq!(
            metrics.shard_skew_by_shard(),
            vec![(
                shard,
                ShardSkewStats {
                    messages_enqueued: 3,
                    messages_processed: 1,
                    queue_depth: 2,
                    on_actor_ns: 7_000,
                    flush_permit_wait_ns: 11,
                    off_actor_ns: 13,
                    flushes_queued: 0,
                    flush_trigger_deferred: 0,
                }
            )]
        );
    }

    /// The capacity covers the whole domain a validated provisioning record can
    /// declare, so the "index outside the slice is dropped" fallback is
    /// unreachable for any generation the catalog accepts. Pins the top of the
    /// range as well as the bottom: a capacity off by one at the ceiling would
    /// lose exactly the largest reshard.
    #[test]
    fn shard_skew_covers_the_largest_generation_the_catalog_accepts() {
        assert_eq!(
            std::mem::size_of::<ShardSkewAtomics>(),
            56,
            "SHARD_SKEW_CAPACITY's comment states the cost of a cell"
        );
        let metrics = IngestMetrics::new(1);
        let highest = ravel_catalog::MAX_SHARD_COUNT - 1;
        metrics.record_shard_enqueued(highest);
        metrics.record_shard_processed(highest, 42);

        assert_eq!(
            metrics.shard_skew_by_shard(),
            vec![(
                highest,
                ShardSkewStats {
                    messages_enqueued: 1,
                    messages_processed: 1,
                    queue_depth: 0,
                    on_actor_ns: 42,
                    flush_permit_wait_ns: 0,
                    off_actor_ns: 0,
                    flushes_queued: 0,
                    flush_trigger_deferred: 0,
                }
            )]
        );
    }

    #[test]
    fn abandoned_causes_are_counted_separately() {
        let metrics = IngestMetrics::default();
        // Two store-side abandonments (retry/lifetime exhaustion), one input
        // rejection (segment build failed), and one queue-deadline abandonment
        // (issue #1739: the flush-open deadline elapsed while queued, before any
        // store call). The three-way split lets an operator tell a store
        // problem from a bad-input problem from permit contention by counter
        // alone, which a single `abandoned_flushes` counter could not.
        metrics.record_abandoned_retry_exhausted();
        metrics.record_abandoned_retry_exhausted();
        metrics.record_abandoned_input_rejected();
        metrics.record_abandoned_queue_deadline();
        metrics.record_abandoned_hour_bound();
        metrics.record_abandoned_hour_bound();
        metrics.record_abandoned_hour_bound();
        metrics.record_abandoned_stale_provisioning();
        metrics.record_abandoned_stale_provisioning();
        for _ in 0..4 {
            metrics.record_flush_gate_fault();
        }

        let snap = metrics.snapshot();
        assert_eq!(snap.abandoned_retry_exhausted, 2);
        assert_eq!(snap.abandoned_input_rejected, 1);
        assert_eq!(snap.abandoned_queue_deadline, 1);
        assert_eq!(snap.abandoned_hour_bound, 3);
        assert_eq!(snap.abandoned_stale_provisioning, 2);
        assert_eq!(snap.flush_gate_faults, 4);
    }

    /// Each hand-back counts on the total and on exactly one per-reason
    /// counter, so the snapshot reads (N + M, N, M) for N retired-index and M
    /// generation-mismatch hand-backs. N and M differ, so a swapped field
    /// fails too.
    #[test]
    fn rerouted_flushes_count_the_total_and_exactly_one_reason() {
        let metrics = IngestMetrics::default();
        for _ in 0..3 {
            metrics.record_rerouted_flush(HandBackReason::RetiredIndex);
        }
        for _ in 0..5 {
            metrics.record_rerouted_flush(HandBackReason::GenerationMismatch);
        }

        let snap = metrics.snapshot();
        assert_eq!(
            (
                snap.rerouted_flushes,
                snap.rerouted_flushes_retired_index,
                snap.rerouted_flushes_generation_mismatch,
            ),
            (8, 3, 5)
        );
    }
}
