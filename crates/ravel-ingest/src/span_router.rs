//! Owns the span shard actors and fans writes out to them, the span-pipeline
//! counterpart of [`crate::log_router`] (docs/ingest.md "Structure",
//! ADR-0041).
//!
//! Like [`crate::log_router::LogIngestRouter`] and unlike
//! [`crate::router::IngestRouter`], this router bakes in its signal
//! ([`ravel_types::Signal::Spans`]): it has exactly one caller shape, so an
//! unused parameter would only invite a wrong value.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use ravel_commit::rng::{RngSource, SystemRng};
use ravel_object_store::ObjectStoreBackend;
use ravel_otlp::traces_normalize::NormalizedSpan;
use ravel_types::CommitToken;
use tokio::sync::{mpsc, oneshot};

use crate::budget::{BufferBudgetCeiling, IngestByteBudget, IngestByteBudgetLimit, ShardCharges};
use crate::clock::Clock;
use crate::compat::{CompatSlot, IngestCompatPolicy, PublishLifetimeAboveCompat};
use crate::config::IngestConfig;
use crate::deferral::DeferralCapFlag;
use crate::format_floor::{FormatFamily, FormatFloorPolicy};
use crate::generation::{
    BucketCompatCache, DEFAULT_REFRESH_INTERVAL_NS, FlushScope, GenerationSwitch, LiveSender,
    SwitchScope, WriteRoute,
};
use crate::pending_ack::{PendingAckBudget, PendingAckPermit};
use crate::router::WriteMode;
use crate::span_error::SpanWriteError;
use crate::span_metrics::{SpanIngestMetrics, SpanIngestMetricsSnapshot};
use crate::span_shard::{SpanShardActor, SpanShardMsg, est_span_bytes};
use crate::write_gate::WriteGateSlot;
use ravel_cpu_gate::WriteGate;

/// Routing v1 for spans (persistent contract, ADR-0041 decision 2): shard from
/// the trace id's leading bytes, in exactly the style
/// [`ravel_types::shard_for`] and [`ravel_types::shard_for_log`] use, just
/// keyed on `trace_id` instead of a derived identity. Keeping one trace's spans
/// confined to one shard is what makes trace-by-id assembly a bounded scan of
/// one shard rather than a fan-out across every shard.
///
/// Routing is tenant-scoped because each shard buffers per `TenantId` upstream
/// of this function, not because of anything in the id: a `trace_id` is chosen
/// by the sender and carries no tenant, exactly as a `LogStreamId` does not.
///
/// This function belongs beside its two siblings in `ravel-types`, and should
/// move there when a task's scope includes that crate. It lives here because
/// `crates/ravel-types` was outside this change's allowed scope; the placement
/// is the only thing provisional about it. The routing *rule* is frozen: it
/// determines which shard's object keys a trace's spans land under, so changing
/// it later is a format-change ADR event (ADR-0041 "Consequences").
///
/// Unlike [`ravel_types::shard_for`]'s `SeriesId` and [`ravel_types::
/// shard_for_log`]'s `LogStreamId`, `trace_id` is not a derived identity: an
/// OTel SDK assigns it directly (usually random, but not guaranteed to be -
/// some ID generators are low-entropy in their leading bytes, and a hostile
/// client can choose it outright). Routing on `trace_id`'s raw leading bytes
/// the way the two siblings route on their already-hashed leading bytes would
/// let a single low-entropy or adversarially-chosen byte pin all of a
/// tenant's span traffic onto one shard. So this function blake3-hashes
/// `trace_id` first and routes on the hash's leading bytes, giving it the
/// same uniformly-distributed input the two siblings get for free from their
/// id's own construction.
pub fn shard_for_span(trace_id: &[u8; 16], shard_count: u32) -> u32 {
    debug_assert!(shard_count > 0);
    let hash = blake3::hash(trace_id);
    let mut prefix = [0u8; 8];
    prefix.copy_from_slice(&hash.as_bytes()[..8]);
    (u64::from_le_bytes(prefix) % u64::from(shard_count.max(1))) as u32
}

/// The byte budget's charge for `spans` together.
fn est_spans_bytes(spans: &[NormalizedSpan]) -> u64 {
    spans
        .iter()
        .map(|span| est_span_bytes(span) as u64)
        .fold(0u64, u64::saturating_add)
}

/// One token per shard the request's spans flushed through. Empty in buffered
/// mode, or if the request carried no spans.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SpanWriteReceipt {
    pub tokens: Vec<CommitToken>,
}

/// A span write enqueued to every involved shard but not yet acknowledged
/// (ADR-2793 decision 4), returned by [`SpanIngestRouter::submit`].
/// [`Self::acks`] is the other half of what [`SpanIngestRouter::write`] used
/// to do in one step.
///
/// Holds the strict-mode pending-ack permit this submit took, or the one a
/// pre-admitted write brought in through [`SpanIngestRouter::submit_admitted`],
/// released as [`crate::PendingAckPermit`] states.
#[must_use = "a submitted strict write is only acknowledged once acks() resolves"]
pub struct SpanSubmitted<'a> {
    router: &'a SpanIngestRouter,
    state: SpanSubmittedState,
}

enum SpanSubmittedState {
    /// Buffered mode, or a write with no spans: already resolved, nothing to
    /// await.
    Done(SpanWriteReceipt),
    /// Strict mode with at least one shard's ack outstanding.
    Pending {
        set: Arc<Vec<SpanShardHandle>>,
        ack_shards: Vec<u32>,
        ack_rxs: Vec<oneshot::Receiver<Result<CommitToken, SpanWriteError>>>,
        ack_deadline: Duration,
        /// Held until `acks()` resolves, its deadline elapses, or this value
        /// is dropped; never read directly.
        _permit: Option<PendingAckPermit>,
    },
}

impl SpanSubmitted<'_> {
    /// Awaits every involved shard's strict ack within the `ack_deadline`
    /// duration captured at submit; the clock starts at the first poll of
    /// this future, so [`SpanIngestRouter::write`], which polls it at once,
    /// keeps the deadline it always had.
    /// Returns a receipt with one token per shard that acked durable, maps a
    /// deadline elapse to [`SpanWriteError::AckTimeout`], and otherwise
    /// applies the same partial-write classification `write` always has
    /// (issue #1130). A buffered submit's `acks()` returns the empty receipt
    /// immediately: there was never anything to await.
    pub async fn acks(self) -> Result<SpanWriteReceipt, SpanWriteError> {
        let router = self.router;
        let (set, ack_shards, ack_rxs, ack_deadline, _permit) = match self.state {
            SpanSubmittedState::Done(receipt) => return Ok(receipt),
            SpanSubmittedState::Pending {
                set,
                ack_shards,
                ack_rxs,
                ack_deadline,
                _permit,
            } => (set, ack_shards, ack_rxs, ack_deadline, _permit),
        };

        // `join_all` preserves input order, so `joined[i]` is `ack_shards[i]`.
        // On a deadline elapse the whole `join_all` future is dropped, so no
        // per-shard ack is observed: `AckTimeout` carries no recovered tokens
        // (a sibling that committed inside the elapsed window is unknowable
        // here, and reporting an unresolved ack as durable would be wrong).
        let joined = tokio::time::timeout(ack_deadline, futures::future::join_all(ack_rxs))
            .await
            .map_err(|_| SpanWriteError::AckTimeout)?;

        // Every ack resolved. Scan them all: collect every shard that acked a
        // durable commit (issue #1130), and record the first failure in shard
        // order so the returned classification and `mark_shard_dead` side effect
        // are exactly what the pre-fix early-return produced. A shard whose ack
        // failed to resolve (`RecvError`: the actor panicked mid-flush) is NOT a
        // durable write and contributes no token.
        let mut durable = Vec::with_capacity(joined.len());
        let mut first_error: Option<SpanWriteError> = None;
        let mut dead_shard: Option<u32> = None;
        for (shard, result) in ack_shards.into_iter().zip(joined) {
            match result {
                Ok(Ok(token)) => durable.push(token),
                Ok(Err(shard_error)) => {
                    if first_error.is_none() {
                        first_error = Some(shard_error);
                    }
                }
                Err(_) => {
                    if first_error.is_none() {
                        first_error = Some(SpanWriteError::ShardUnavailable);
                        dead_shard = Some(shard);
                    }
                }
            }
        }

        if let Some(inner) = first_error {
            // Preserve the exact failure semantics: the death is counted once,
            // only when the first failure in shard order is a dropped ack, and
            // only then (a resolved shard-level error never marked a death).
            if let Some(shard) = dead_shard {
                router.mark_shard_dead(&set[shard as usize]);
            }
            // Carry the durably-acked sibling tokens only when there are any; a
            // failure with no partial success surfaces as the bare variant,
            // unchanged from before this fix.
            let error = if durable.is_empty() {
                inner
            } else {
                router.metrics.record_partial_write();
                SpanWriteError::PartialWrite {
                    inner: Box::new(inner),
                    durable,
                }
            };
            return Err(error);
        }

        Ok(SpanWriteReceipt { tokens: durable })
    }
}

/// The span pipeline's counterpart of [`crate::log_router`]'s private
/// `LogShardHandle`: the same two-field shape over the span message type,
/// and at two fields a separate struct is cheaper than sharing one across
/// an unrelated boundary.
struct SpanShardHandle {
    tx: mpsc::Sender<SpanShardMsg>,
    /// Set once the router first observes this shard's channel closed. The
    /// actor is never restarted, so this only flips false to true; it dedups
    /// the `shard_deaths` and `shards_condemned` counters to one increment
    /// per shard per generation.
    dead: AtomicBool,
    /// The shard's at-cap flag (ADR-1642 deferral cap amendment), set and
    /// cleared by the actor and read here before enqueue, the only place a
    /// buffered-mode write can be refused.
    cap_flag: DeferralCapFlag,
}

impl LiveSender<SpanShardMsg> for SpanShardHandle {
    /// The actor's mailbox unless the shard is dead or the mailbox closed. A
    /// dead span shard is never respawned, so a hand-back to it waits for
    /// teardown.
    fn live_sender(&self) -> Option<mpsc::Sender<SpanShardMsg>> {
        (!self.dead.load(Ordering::Relaxed) && !self.tx.is_closed()).then(|| self.tx.clone())
    }
}

/// Routes span writes to generation-versioned shard-actor sets (ADR-0052), the
/// span-pipeline counterpart of [`crate::router::IngestRouter`]. The
/// generation-0 set is spawned at construction; a reshard's activation spawns
/// the new set lazily via the [`GenerationSwitch`] factory while the old set
/// drains.
pub struct SpanIngestRouter {
    /// Shared with every shard actor through a weak [`SwitchScope`], which the
    /// scan-set check at flush open reads (ADR-1642 scan-set amendment).
    switch: Arc<GenerationSwitch<SpanShardHandle>>,
    clock: Arc<dyn Clock>,
    metrics: Arc<SpanIngestMetrics>,
    config: IngestConfig,
    /// Process-wide ingest buffer byte budget (ADR-0069 decision 1), shared by
    /// `Arc` with the metrics and log routers. Defaults to `Unlimited`;
    /// `services/ravel-server` installs the configured budget via
    /// [`SpanIngestRouter::with_budget`].
    budget: Arc<IngestByteBudget>,
    /// The ceiling from `budget`, shared with every shard actor this router
    /// spawns so the per-buffer memory backstop is a fraction of the configured
    /// limit. Written by [`SpanIngestRouter::with_budget`], which runs after the
    /// actors exist.
    backstop_ceiling: BufferBudgetCeiling,
    /// Ceiling on outstanding strict acks (ADR-2793 decision 4). Process-wide
    /// when the caller hands the same `Arc` to the metrics and log routers;
    /// otherwise it bounds this router alone. A strict [`Self::submit`] takes
    /// a permit here before the byte budget is charged, released as
    /// [`crate::PendingAckPermit`] states.
    pending_ack_budget: Arc<PendingAckBudget>,
    /// The write gate every shard actor's flush encode runs on, shared the same
    /// way. Written by [`SpanIngestRouter::with_write_gate`].
    pub(crate) write_gate: WriteGateSlot,
}

impl SpanIngestRouter {
    pub fn new(
        config: IngestConfig,
        store: Arc<dyn ObjectStoreBackend>,
        clock: Arc<dyn Clock>,
        pending_ack_budget: Arc<PendingAckBudget>,
    ) -> Self {
        // Production OS-entropy source for writer ids and PUT-retry jitter
        // (ADR-0068 decision 2). Like the log router, the span pipeline has no
        // seeded-injection caller; routing through the seam still keeps
        // `rand::rng()` and `Uuid::new_v4()` off this production path.
        Self::with_rng(
            config,
            store,
            clock,
            Arc::new(SystemRng),
            pending_ack_budget,
        )
    }

    /// Like [`Self::new`] but with an injected [`RngSource`]. A
    /// [`ravel_commit::rng::SeededRng`] here makes writer ids deterministic,
    /// which a byte-identity test over two routers and two stores needs.
    pub(crate) fn with_rng(
        config: IngestConfig,
        store: Arc<dyn ObjectStoreBackend>,
        clock: Arc<dyn Clock>,
        rng: Arc<dyn RngSource>,
        pending_ack_budget: Arc<PendingAckBudget>,
    ) -> Self {
        let metrics = Arc::new(SpanIngestMetrics::new(config.shard_count));
        let read_failures = metrics.provisioning_read_failures();
        let backstop_ceiling = BufferBudgetCeiling::unlimited();
        let write_gate = WriteGateSlot::default();
        let compat = CompatSlot::default();
        let bucket_compat = BucketCompatCache::default();
        let switch = Arc::new_cyclic(|weak: &Weak<GenerationSwitch<SpanShardHandle>>| {
            let weak = weak.clone();
            let scope_compat = compat.clone();
            let scope_bucket = bucket_compat.clone();
            let store = Arc::clone(&store);
            let refresh_store = Arc::clone(&store);
            let clock = Arc::clone(&clock);
            let refresh_clock = Arc::clone(&clock);
            let rng = Arc::clone(&rng);
            let metrics = Arc::clone(&metrics);
            let backstop_ceiling = backstop_ceiling.clone();
            let write_gate = write_gate.clone();
            let factory = move |shard_count: u32| -> Vec<SpanShardHandle> {
                let scope: Arc<dyn FlushScope<SpanShardMsg>> = Arc::new(SwitchScope::new(
                    weak.clone(),
                    shard_count,
                    scope_compat.clone(),
                    scope_bucket.clone(),
                ));
                // Route the identity draw through the shared helper so
                // `commit/mismatched-identity-idempotent` is not inert for
                // spans.
                let (writer_id, epoch) =
                    crate::router::draw_writer_identity(rng.as_ref(), clock.as_ref());
                (0..shard_count)
                    .map(|shard| {
                        let (tx, rx) = mpsc::channel(config.channel_depth);
                        let cap_flag = DeferralCapFlag::new(config.flush_deferral_cap_ns());
                        let actor = SpanShardActor::new(
                            shard,
                            writer_id,
                            epoch,
                            Arc::clone(&store),
                            Arc::clone(&clock),
                            Arc::clone(&rng),
                            config,
                            Arc::clone(&metrics),
                            rx,
                            backstop_ceiling.clone(),
                            cap_flag.clone(),
                            Arc::clone(&scope),
                            write_gate.clone(),
                        );
                        tokio::spawn(actor.run());
                        SpanShardHandle {
                            tx,
                            dead: AtomicBool::new(false),
                            cap_flag,
                        }
                    })
                    .collect()
            };
            GenerationSwitch::new(config.shard_count, DEFAULT_REFRESH_INTERVAL_NS, factory)
                .with_grace_lead(config.flush_trigger_age_bound_ns())
                .with_refresh_source(refresh_store, ravel_types::Signal::Spans, refresh_clock)
                .with_read_failures(read_failures)
                .with_compat_slot(compat.clone())
                .with_bucket_cache(bucket_compat.clone())
        });

        SpanIngestRouter {
            switch,
            clock,
            metrics,
            config,
            budget: IngestByteBudget::shared(IngestByteBudgetLimit::Unlimited),
            backstop_ceiling,
            pending_ack_budget,
            write_gate,
        }
    }

    /// Runs every shard's flush encode on the ADR-1702 write gate under the
    /// `span_flush` site, sized by the flushed buffer's bytes so the gate's
    /// inline floor applies. Without it the encode runs inline on the flush
    /// task. Like [`Self::with_budget`] it reaches actors that already exist
    /// and every actor a later generation spawns.
    #[must_use]
    pub fn with_write_gate(self, gate: Arc<WriteGate>) -> Self {
        self.write_gate.set(gate);
        self
    }

    /// Sets what a flush below a tenant's recorded RSPAN format floor does
    /// (ADR-1746 decisions 4 and 5); the span counterpart of
    /// [`crate::IngestRouter::with_format_floor_policy`].
    #[must_use]
    pub fn with_format_floor_policy(self, policy: FormatFloorPolicy) -> Self {
        self.switch.set_floor_policy(policy);
        self
    }

    /// Installs the `sys/compat` activation policy every flush of this
    /// router applies (ADR-4233), reaching every actor as
    /// [`Self::with_format_floor_policy`] does: the RSPAN version is chosen at
    /// permit grant and every PUT attempt asks the policy again, waiting out
    /// a stale view within the flush's `max_flush_lifetime`, the bucket is
    /// fenced before the first object above the baseline, and admission
    /// refuses what the cached view refuses now, a stale view included.
    /// `None` installs nothing: every flush writes `WriteVersion::CURRENT` with
    /// none of these checks, exactly as a router never given a policy.
    ///
    /// Refuses a `max_flush_lifetime` above the `max_publish_lifetime_ns` of
    /// the record the policy's view holds (ADR-4233 decision 7). Admission
    /// checks it again against the record as it stands then; a flush already
    /// admitted is not refused for it.
    pub fn with_compat_policy(
        self,
        policy: Option<Arc<IngestCompatPolicy>>,
    ) -> Result<Self, PublishLifetimeAboveCompat> {
        if let Some(policy) = &policy {
            policy.check_publish_lifetime(self.config.max_flush_lifetime)?;
        }
        self.switch
            .set_compat_policy(policy, self.config.max_flush_lifetime);
        Ok(self)
    }

    /// The admission-time activation-policy check (ADR-4233 decision 2), on
    /// the view just routed with: counted, and refused before any shard
    /// buffers the write.
    fn admit_compat(&self, tenant: ravel_types::TenantHash) -> Result<(), SpanWriteError> {
        self.switch
            .admit_compat(tenant, FormatFamily::Rspan)
            .map_err(|refused| {
                self.metrics.record_compat_refused(refused.reason());
                SpanWriteError::CompatRefused(refused)
            })
    }

    /// Installs the shared process-wide ingest buffer byte budget (ADR-0069),
    /// and publishes its ceiling to this router's shard actors so the
    /// per-buffer memory backstop is a fraction of the configured limit rather
    /// than of the default one (issue #1305).
    #[must_use]
    pub fn with_budget(mut self, budget: Arc<IngestByteBudget>) -> Self {
        self.backstop_ceiling.set(budget.limit());
        self.budget = budget;
        self
    }

    pub fn metrics(&self) -> &SpanIngestMetrics {
        &self.metrics
    }

    /// The counter registry as a shared handle, for a caller that must read the
    /// same registry after [`Self::shutdown`] consumes the router (the graceful
    /// drain counts into it).
    pub fn metrics_handle(&self) -> Arc<SpanIngestMetrics> {
        self.metrics.clone()
    }

    /// Composes the counter registry's snapshot with this router's
    /// pending-ack budget gauge and shed counter (ADR-2793 decision 4), since
    /// [`SpanIngestMetrics::snapshot`] has no access to the budget this
    /// router holds and so always reports both fields as 0. Prefer this over
    /// `metrics().snapshot()` wherever the pending-ack figures matter.
    pub fn metrics_snapshot(&self) -> SpanIngestMetricsSnapshot {
        SpanIngestMetricsSnapshot {
            pending_strict_acks: self.pending_ack_budget.held(),
            pending_ack_shed: self.pending_ack_budget.shed_total(),
            ..self.metrics.snapshot()
        }
    }

    /// Nanoseconds since the arrival of the oldest row this router's shards
    /// hold in an open buffer or an unreaped flush, by the router's clock at
    /// this call; 0 when there is none, or when the clock went back (ADR-5567
    /// task 7a). It can read too old until the shard's next flush tick. A row
    /// still in a shard's mailbox is not in it.
    pub fn unwritten_oldest_age_ns(&self) -> u64 {
        self.metrics
            .unwritten_arrivals()
            .oldest_age_ns(self.clock.as_ref())
    }

    /// The flush permits each shard of this router has: the size of the
    /// semaphore its flushes wait on.
    pub fn flush_permits(&self) -> u32 {
        self.config.max_inflight_flushes
    }

    /// The pending strict-ack budget this router's strict submits draw on,
    /// for an admission layer that takes the permit before the request body
    /// is read and hands it back through [`Self::submit_admitted`].
    pub fn pending_ack_budget(&self) -> &Arc<PendingAckBudget> {
        &self.pending_ack_budget
    }

    /// Whether every shard actor this router owns is live enough to serve:
    /// false once the router has observed a shard actor dead (a write or ack
    /// found its channel closed), since that first observed death condemns a
    /// span shard (issue #1691; docs/ingest.md, Log pipeline and Span
    /// pipeline, has the full rule). It reads the condemned-shard counter
    /// rather than live handles, which the shard-actor sets never drop for the
    /// process lifetime.
    pub fn ready(&self) -> bool {
        self.metrics.condemned_shards() == 0
    }

    /// Resolve the tenant's active shard-actor set for a write at `now_ns`
    /// through [`GenerationSwitch::route_write`], which says when the write
    /// waits for a re-read of the provisioning record, when it routes on the
    /// cached view, and when it is refused (ADR-0052 section 3). This counts
    /// the write once: as grace-extended, or as refused.
    async fn active_set(
        &self,
        tenant: ravel_types::TenantHash,
        now_ns: i64,
    ) -> Result<Arc<Vec<SpanShardHandle>>, SpanWriteError> {
        match self.switch.route_write(tenant, now_ns).await {
            WriteRoute::View(set) => Ok(set),
            WriteRoute::Grace(set) => {
                self.metrics.record_grace_extended_stale_flush();
                Ok(set)
            }
            WriteRoute::Refused => {
                self.metrics.record_stale_provisioning_flush();
                Err(SpanWriteError::StaleProvisioningView)
            }
        }
    }

    /// Update a tenant's cached shard-generation view (ADR-0052 section 2).
    /// Installs no format floor: see [`GenerationSwitch::refresh`], which
    /// makes this a test seam that must not be used on a production path.
    pub fn refresh_generations(
        &self,
        tenant: ravel_types::TenantHash,
        generations: Vec<ravel_catalog::ShardGeneration>,
        now_ns: i64,
    ) {
        self.switch.refresh(tenant, generations, now_ns);
    }

    pub fn shard_count(&self) -> u32 {
        self.config.shard_count
    }

    /// Evict every cached generation view last touched before `now_ns - ttl_ns`
    /// (ADR-0069 decision 2, idle-tenant state eviction). Returns the number of
    /// views dropped. Mirrors [`crate::IngestRouter::evict_idle_generation_views`];
    /// an evicted view is re-derived from the provisioning record on the
    /// tenant's next span write.
    pub fn evict_idle_generation_views(&self, now_ns: i64, ttl_ns: i64) -> usize {
        self.switch.evict_idle(now_ns, ttl_ns)
    }

    /// `submit(..).await?.acks().await`, kept as one call for every production
    /// caller today (ravel-server's admission path, task #2797, is the only
    /// caller that will split the two).
    pub async fn write(
        &self,
        tenant: ravel_types::TenantId,
        spans: Vec<NormalizedSpan>,
        mode: WriteMode,
        ack_deadline: Duration,
    ) -> Result<SpanWriteReceipt, SpanWriteError> {
        self.submit(tenant, spans, mode, ack_deadline)
            .await?
            .acks()
            .await
    }

    /// Groups `spans` by [`shard_for_span`] and sends one `SpanShardMsg::Write`
    /// per involved shard, returning once every message is enqueued rather
    /// than awaiting any shard's ack (ADR-2793 decision 4). Sending blocks on
    /// a full channel: that backpressure is intentional (docs/ingest.md
    /// "Channel"). A strict submit takes a pending-ack permit before the byte
    /// budget is charged, so a refused submit holds no charge; call
    /// [`SpanSubmitted::acks`] to await the shard acks this returns. A write
    /// whose permit was already taken at its request head carries it in
    /// through [`Self::submit_admitted`] instead.
    pub async fn submit(
        &self,
        tenant: ravel_types::TenantId,
        spans: Vec<NormalizedSpan>,
        mode: WriteMode,
        ack_deadline: Duration,
    ) -> Result<SpanSubmitted<'_>, SpanWriteError> {
        self.submit_admitted(tenant, spans, mode, ack_deadline, None)
            .await
    }

    /// [`Self::submit`] for a write whose pending-ack permit may already be
    /// held: one an admission layer took from the shared budget at the
    /// request head (issue #2805). A strict write given `Some` keeps that
    /// permit through [`SpanSubmitted::acks`] and takes no second one; given
    /// `None` it takes one here, as `submit` does. A buffered write takes none
    /// and drops any permit it is given.
    pub async fn submit_admitted(
        &self,
        tenant: ravel_types::TenantId,
        spans: Vec<NormalizedSpan>,
        mode: WriteMode,
        ack_deadline: Duration,
        pending_ack: Option<PendingAckPermit>,
    ) -> Result<SpanSubmitted<'_>, SpanWriteError> {
        if spans.is_empty() {
            return Ok(SpanSubmitted {
                router: self,
                state: SpanSubmittedState::Done(SpanWriteReceipt::default()),
            });
        }

        // The router's pending-strict-ack budget (ADR-2793 decision 4): taken
        // before the byte budget below, so a refused submit holds no charge.
        // A pre-admitted write brings its permit in and never takes a second.
        let permit = match mode {
            WriteMode::Strict | WriteMode::StrictArrival => Some(match pending_ack {
                Some(permit) => permit,
                None => self
                    .pending_ack_budget
                    .try_acquire()
                    .ok_or(SpanWriteError::PendingAckLimitReached)?,
            }),
            WriteMode::Buffered => None,
        };

        // Global ingest byte budget (ADR-0069 decision 1): charge the estimated
        // buffered bytes and shed at the ceiling before routing, so a shed
        // request touches no shard and mints no commit token. `ShardCharges`
        // gives every shard message below its guard by the router's refund
        // rule; any early return from here on drops what was not handed off,
        // so nothing leaks.
        let charge = self
            .budget
            .try_charge(est_spans_bytes(&spans))
            .map_err(|_| SpanWriteError::BufferBudgetExceeded)?;

        // Route against the tenant's current generation view. On a cached view
        // older than `C` this can wait for a provisioning read
        // (`GenerationSwitch::route_write`), holding the charge taken above.
        let set = self.active_set(tenant.hash(), self.clock.now_ns()).await?;
        // ADR-1746 decision 4, as in `IngestRouter`: refused against the RSPAN
        // floor of the view just routed with, before any shard buffers it.
        self.switch.admit_floor(
            tenant.hash(),
            FormatFamily::Rspan,
            self.switch.writing_version(FormatFamily::Rspan),
        )?;
        self.admit_compat(tenant.hash())?;
        let shard_count = set.len() as u32;
        let mut by_shard: HashMap<u32, Vec<NormalizedSpan>> = HashMap::new();
        for span in spans {
            let shard = shard_for_span(&span.trace_id, shard_count);
            by_shard.entry(shard).or_default().push(span);
        }
        if by_shard.is_empty() {
            return Ok(SpanSubmitted {
                router: self,
                state: SpanSubmittedState::Done(SpanWriteReceipt::default()),
            });
        }

        let mut shard_ids: Vec<u32> = by_shard.keys().copied().collect();
        shard_ids.sort_unstable();

        // The flush deferral cap (ADR-1642 deferral cap amendment): refuse the
        // whole write before any shard is sent anything if one of its shards
        // has a flush deferred for the whole cap. Like every refusal of a
        // buffered-mode write, it comes before enqueue, where that write is
        // acknowledged. A
        // dead shard is checked first, so a deferral its actor published
        // before dying cannot hide the death from `ready`.
        for &shard in &shard_ids {
            let handle = &set[shard as usize];
            if handle.dead.load(Ordering::Relaxed) || handle.tx.is_closed() {
                self.mark_shard_dead(handle);
                return Err(SpanWriteError::ShardUnavailable);
            }
        }
        let now_ns = self.clock.now_ns();
        if let Some(&capped) = shard_ids
            .iter()
            .find(|&&shard| set[shard as usize].cap_flag.reached(now_ns))
        {
            self.metrics.record_deferral_cap_refused();
            set[capped as usize]
                .cap_flag
                .note_refusal(ravel_types::Signal::Spans, capped);
            return Err(SpanWriteError::DeferralCapReached);
        }
        let mut charges = ShardCharges::new(self.config.budget_refund, charge, || {
            shard_ids
                .iter()
                .map(|shard| {
                    by_shard
                        .get(shard)
                        .map_or(0, |spans| est_spans_bytes(spans))
                })
                .collect()
        });

        // Parallel to `ack_rxs`: the shard each receiver belongs to, so a
        // closed ack channel is attributed to the right shard and counted as
        // that shard's death.
        let mut ack_shards = Vec::with_capacity(shard_ids.len());
        let mut ack_rxs = Vec::with_capacity(shard_ids.len());
        for shard in shard_ids {
            let spans = by_shard.remove(&shard).unwrap_or_default();
            let unwritten = (mode == WriteMode::Buffered).then(|| {
                self.metrics
                    .acked_rows()
                    .raise_unwritten(spans.len() as u64)
            });
            let (ack, arrival) = match mode {
                WriteMode::Strict | WriteMode::StrictArrival => {
                    let (tx, rx) = oneshot::channel();
                    ack_shards.push(shard);
                    ack_rxs.push(rx);
                    (Some(tx), mode == WriteMode::StrictArrival)
                }
                WriteMode::Buffered => (None, false),
            };
            let msg = SpanShardMsg::Write {
                tenant: tenant.clone(),
                spans,
                ack,
                charge: charges.take_next(),
                arrival,
            };
            if set[shard as usize].tx.send(msg).await.is_err() {
                // The actor task is gone (it never closes its own receiver
                // while alive), so this shard is dead. Count it once and
                // surface the typed error rather than acking as if the spans
                // landed.
                self.mark_shard_dead(&set[shard as usize]);
                return Err(SpanWriteError::ShardUnavailable);
            }
            if let Some(unwritten) = unwritten {
                unwritten.enqueued();
            }
            // The message is now in the shard's channel: count it as enqueued.
            // The actor counts it processed when it pulls it, so
            // enqueued-minus-processed is the shard's current queue depth.
            self.metrics.record_shard_enqueued(shard);
        }

        if mode == WriteMode::Buffered {
            return Ok(SpanSubmitted {
                router: self,
                state: SpanSubmittedState::Done(SpanWriteReceipt::default()),
            });
        }

        Ok(SpanSubmitted {
            router: self,
            state: SpanSubmittedState::Pending {
                set,
                ack_shards,
                ack_rxs,
                ack_deadline,
                _permit: permit,
            },
        })
    }

    /// As [`crate::IngestRouter`]'s `queue_shutdown`.
    #[cfg(test)]
    pub(crate) fn queue_shutdown(&self, shard: usize) {
        let tx = &self.switch.all_sets()[0][shard].tx;
        let (done, _) = oneshot::channel();
        let mut msg = SpanShardMsg::Shutdown { done };
        while tx.try_send(msg).is_ok() {
            let (done, _) = oneshot::channel();
            msg = SpanShardMsg::FlushNow { done };
        }
    }

    /// Records the first observation of a shard actor's death, deduped so a
    /// permanently dead shard is counted once no matter how many later writes
    /// route to it.
    fn mark_shard_dead(&self, handle: &SpanShardHandle) {
        if !handle.dead.swap(true, Ordering::Relaxed) {
            self.metrics.record_shard_death();
            // The first death condemns a span shard (docs/ingest.md, Span pipeline).
            self.metrics.record_shard_condemned();
        }
    }

    /// Forces every shard to flush all buffered tenants now, for tests and
    /// graceful shutdown paths that need durability without waiting on
    /// `max_flush_delay`. Repeats while a pass handed spans back, as
    /// [`crate::IngestRouter::flush_all`] does.
    pub async fn flush_all(&self) {
        for _ in 0..crate::router::HAND_BACK_DRAIN_PASSES {
            let handed_back = self.metrics.rerouted_flushes();
            self.flush_all_pass().await;
            if self.metrics.rerouted_flushes() == handed_back {
                break;
            }
        }
    }

    async fn flush_all_pass(&self) {
        let sets = self.switch.all_sets();
        let mut dones = Vec::new();
        for set in &sets {
            for shard in set.iter() {
                let (tx, rx) = oneshot::channel();
                if shard
                    .tx
                    .send(SpanShardMsg::FlushNow { done: tx })
                    .await
                    .is_ok()
                {
                    dones.push(rx);
                }
            }
        }
        for rx in dones {
            let _ = rx.await;
        }
    }

    /// Flushes every live generation's span shard actors so a retiring
    /// generation's buffers drain too (ADR-0052 section 2). The detached actor
    /// tasks end on their own after the drain; the `done` acknowledgement fires
    /// after the flush, so durability holds without joining them. Sets drain
    /// largest first, each finished before the next is signalled, so spans a
    /// retiring set hands back to a smaller set land in a set still running;
    /// a hand-back to a larger set is either written by it or refused by its
    /// closed mailbox, as [`crate::IngestRouter::shutdown`] sets out. The
    /// sets are listed again after each one, since a hand-back can construct
    /// the current generation's set during the drain.
    pub async fn shutdown(self) {
        let mut drained = Vec::new();
        while let Some((count, set)) = self.switch.largest_undrained_set(&drained) {
            drained.push(count);
            let mut dones = Vec::new();
            for shard in set.iter() {
                let (tx, rx) = oneshot::channel();
                let _ = shard.tx.send(SpanShardMsg::Shutdown { done: tx }).await;
                dones.push(rx);
            }
            for rx in dones {
                let _ = rx.await;
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use ravel_object_store::memory::MemoryStore;
    use ravel_object_store::{GetRange, list_all};
    use ravel_rspan::{RspanConfig, RspanReader, SpanQuery, StatusCode};
    use ravel_types::TenantId;

    use super::*;
    use crate::clock::SystemClock;

    fn norm_span(trace_id: [u8; 16], span: u8, start_ns: i64) -> NormalizedSpan {
        NormalizedSpan {
            trace_id,
            span_id: [span; 8],
            parent_span_id: None,
            name: "op".to_string(),
            start_ts_ns: start_ns,
            end_ts_ns: start_ns + 10,
            status_code: StatusCode::Unset,
            status_message: None,
            attrs: Vec::new(),
        }
    }

    fn trace_id(lead: u64) -> [u8; 16] {
        let mut id = [0u8; 16];
        id[..8].copy_from_slice(&lead.to_le_bytes());
        id
    }

    #[test]
    fn shard_for_span_matches_leading_bytes_mod_shard_count() {
        let id = trace_id(0x0102_0304_0506_0708);
        let expected = (0x0102_0304_0506_0708u64 % 4) as u32;
        assert_eq!(shard_for_span(&id, 4), expected);
    }

    #[test]
    fn shard_for_span_is_deterministic_and_uses_every_byte() {
        let a = trace_id(42);
        assert_eq!(shard_for_span(&a, 8), shard_for_span(&a, 8));

        // The bug this routing exists to avoid: reinterpreting only the
        // leading 8 raw bytes as the shard key ignores every byte after
        // them, so a low-entropy or adversarially-fixed prefix pins all
        // traffic sharing it onto one shard regardless of the rest of the
        // id. Hashing the full 16 bytes means the trailing bytes are not
        // ignored - changing them can and generally does change the shard.
        let differs = (0u8..32).any(|tail| {
            let mut b = a;
            b[8..].copy_from_slice(&[tail; 8]);
            shard_for_span(&b, 8) != shard_for_span(&a, 8)
        });
        assert!(
            differs,
            "trailing bytes must be able to change the shard (full-width hash), not be ignored"
        );
    }

    #[test]
    fn shard_for_span_never_divides_by_zero() {
        // The debug_assert documents the contract; a release build with a zero
        // shard count must still not panic, exactly like shard_for_log.
        assert_eq!(shard_for_span(&trace_id(7), 1), 0);
    }

    /// Every span of one trace routes to one shard: the property ADR-0041's
    /// routing decision exists to guarantee. Proven on the durable objects,
    /// not just on the routing function: with 4 shards and one trace, exactly
    /// one shard directory holds an object.
    #[tokio::test]
    async fn one_trace_lands_in_exactly_one_shard() {
        let store = Arc::new(MemoryStore::new());
        let router = SpanIngestRouter::new(
            IngestConfig {
                shard_count: 4,
                target_bytes: 1,
                ..IngestConfig::default()
            },
            store.clone(),
            Arc::new(SystemClock),
            Arc::new(crate::pending_ack::PendingAckBudget::new(0)),
        );
        let tenant = TenantId::new("acme");
        let id = trace_id(0xdead_beef);
        let spans = (0..8).map(|i| norm_span(id, i, 1_000 + i as i64)).collect();

        let receipt = router
            .write(
                tenant.clone(),
                spans,
                WriteMode::Strict,
                Duration::from_secs(10),
            )
            .await
            .expect("strict write commits");
        assert_eq!(receipt.tokens.len(), 1, "one trace acks from one shard");
        assert_eq!(receipt.tokens[0].shard, shard_for_span(&id, 4));

        let prefix = format!("t/{}/s/l0/", tenant.hash().to_hex());
        let objects = list_all(store.as_ref(), &prefix).await.expect("list");
        assert_eq!(objects.len(), 1, "all 8 spans are in one object");

        let bytes = store
            .get(&objects[0].key, GetRange::Full)
            .await
            .expect("get")
            .data;
        let reader = RspanReader::new(&bytes, &RspanConfig::default()).expect("open");
        let (spans, _stats) = reader
            .scan(&SpanQuery::trace(id, i64::MIN, i64::MAX))
            .expect("scan");
        assert_eq!(spans.len(), 8);

        router.shutdown().await;
    }

    #[tokio::test]
    async fn spans_of_different_traces_fan_out_to_their_own_shards() {
        let store = Arc::new(MemoryStore::new());
        let shard_count = 4;
        let router = SpanIngestRouter::new(
            IngestConfig {
                shard_count,
                target_bytes: 1,
                ..IngestConfig::default()
            },
            store.clone(),
            Arc::new(SystemClock),
            Arc::new(crate::pending_ack::PendingAckBudget::new(0)),
        );
        // Hashed routing does not guarantee a bijection over a handful of
        // sequential trace ids the way the old raw-leading-bytes math
        // happened to for small inputs, so this uses enough distinct traces
        // that every shard is used with overwhelming probability
        // ((3/4)^64 ~= 1e-8 chance any one shard is empty by pure luck) rather
        // than asserting an exact one-trace-per-shard bijection.
        let trace_count = 64u64;
        let spans: Vec<NormalizedSpan> = (0..trace_count)
            .map(|i| norm_span(trace_id(i), 1, 1_000))
            .collect();
        let receipt = router
            .write(
                TenantId::new("acme"),
                spans,
                WriteMode::Strict,
                Duration::from_secs(10),
            )
            .await
            .expect("strict write commits");

        let mut shards: Vec<u32> = receipt.tokens.iter().map(|t| t.shard).collect();
        shards.sort_unstable();
        shards.dedup();
        assert_eq!(
            shards,
            (0..shard_count).collect::<Vec<_>>(),
            "64 distinct traces should exercise every shard"
        );
        router.shutdown().await;
    }

    #[tokio::test]
    async fn an_empty_write_acks_with_no_tokens() {
        let router = SpanIngestRouter::new(
            IngestConfig {
                shard_count: 2,
                ..IngestConfig::default()
            },
            Arc::new(MemoryStore::new()),
            Arc::new(SystemClock),
            Arc::new(crate::pending_ack::PendingAckBudget::new(0)),
        );
        let receipt = router
            .write(
                TenantId::new("acme"),
                Vec::new(),
                WriteMode::Strict,
                Duration::from_secs(10),
            )
            .await
            .expect("an empty write never fails");
        assert!(receipt.tokens.is_empty());
        router.shutdown().await;
    }

    #[tokio::test]
    async fn buffered_mode_returns_no_tokens_and_shutdown_still_makes_it_durable() {
        let store = Arc::new(MemoryStore::new());
        let tenant = TenantId::new("acme");
        let router = SpanIngestRouter::new(
            IngestConfig {
                shard_count: 2,
                target_bytes: 8 * 1024 * 1024,
                max_flush_delay: Duration::from_secs(3600),
                ..IngestConfig::default()
            },
            store.clone(),
            Arc::new(SystemClock),
            Arc::new(crate::pending_ack::PendingAckBudget::new(0)),
        );
        let receipt = router
            .write(
                tenant.clone(),
                vec![norm_span(trace_id(1), 1, 1_000)],
                WriteMode::Buffered,
                Duration::from_secs(10),
            )
            .await
            .expect("buffered write never blocks past enqueue");
        assert!(receipt.tokens.is_empty());

        router.shutdown().await;

        let prefix = format!("t/{}/s/l0/", tenant.hash().to_hex());
        let objects = list_all(store.as_ref(), &prefix).await.expect("list");
        assert_eq!(objects.len(), 1, "the shutdown drain flushed the buffer");
    }

    // ---- ADR-0052 router live-switch integration tests ----
    //
    // These drive the real router (spawning real actors and writing to a
    // MemoryStore) to prove the generation switch is wired into the write path.
    // The switch mechanism itself is unit-tested generically in
    // `crate::generation`; the three routers embed the same `GenerationSwitch`,
    // so this per-router integration test also stands in for the metrics and
    // log routers (ADR-0052 allows one shared test when the routers share
    // structure, which they do).

    use crate::generation::DEFAULT_REFRESH_INTERVAL_NS;
    use ravel_catalog::ShardGeneration;
    use std::sync::atomic::{AtomicI64, Ordering};

    const NS_PER_HOUR: i64 = 3_600_000_000_000;

    /// Base clock reading these tests anchor their relative hour offsets to,
    /// so a flush-open clock always sits above the plausibility floor
    /// (ADR-0051 amendment): `checked_ingest_hour_bucket` now rejects a
    /// reading below `MIN_PLAUSIBLE_INGEST_CLOCK_NS`. Equal to that floor
    /// (2020-01-01T00:00:00Z), which is an exact hour multiple, so `hour N` in
    /// a test is absolute hour `BASE_HOUR + N`.
    const BASE_NS: i64 = crate::config::MIN_PLAUSIBLE_INGEST_CLOCK_NS;
    const BASE_HOUR: u32 = (BASE_NS / NS_PER_HOUR) as u32;

    /// A clock whose reading a test sets explicitly, so routing hour and
    /// staleness age are deterministic.
    #[derive(Debug)]
    struct ManualClock(AtomicI64);
    impl ManualClock {
        fn new(now_ns: i64) -> Self {
            ManualClock(AtomicI64::new(now_ns))
        }
        fn set(&self, now_ns: i64) {
            self.0.store(now_ns, Ordering::SeqCst);
        }
    }
    impl crate::clock::Clock for ManualClock {
        fn now_ns(&self) -> i64 {
            self.0.load(Ordering::SeqCst)
        }
    }

    fn sg(generation: u32, shard_count: u32, activation_hour: u32) -> ShardGeneration {
        ShardGeneration {
            generation,
            shard_count,
            activation_hour,
            appended_unix_ns: 0,
        }
    }

    /// A reshard activation switches the router's routing to the new
    /// generation's shard-actor set: after activation a write can land on a
    /// shard index only the larger set has, while a write on the old set before
    /// the switch stays valid and durable (the old actors are not force-closed).
    #[tokio::test]
    async fn activation_routes_to_new_generation_set() {
        let store = Arc::new(MemoryStore::new());
        let clock = Arc::new(ManualClock::new(BASE_NS + 50 * NS_PER_HOUR)); // hour 50
        let router = SpanIngestRouter::new(
            IngestConfig {
                shard_count: 4,
                target_bytes: 1, // flush every write immediately
                ..IngestConfig::default()
            },
            store.clone(),
            clock.clone(),
            Arc::new(crate::pending_ack::PendingAckBudget::new(0)),
        );
        let tenant = TenantId::new("acme");
        // reshard 4 -> 8 at hour 100 (relative to the plausibility-floor base).
        let history = vec![sg(0, 4, BASE_HOUR), sg(1, 8, BASE_HOUR + 100)];

        // Before activation (hour 50): routes at count 4, so every shard index
        // is < 4.
        router.refresh_generations(tenant.hash(), history.clone(), clock.now_ns());
        let before = router
            .write(
                tenant.clone(),
                (0..32).map(|i| norm_span(trace_id(i), 1, 1_000)).collect(),
                WriteMode::Strict,
                Duration::from_secs(10),
            )
            .await
            .expect("write before activation");
        assert!(
            before.tokens.iter().all(|t| t.shard < 4),
            "before activation every shard index is < 4"
        );

        // Advance past the activation hour and refresh the view (the background
        // refresher's job): routing now uses count 8.
        clock.set(BASE_NS + 100 * NS_PER_HOUR);
        router.refresh_generations(tenant.hash(), history, clock.now_ns());
        let after = router
            .write(
                tenant.clone(),
                (0..64)
                    .map(|i| norm_span(trace_id(1_000 + i), 1, 1_000))
                    .collect(),
                WriteMode::Strict,
                Duration::from_secs(10),
            )
            .await
            .expect("write after activation");
        assert!(
            after.tokens.iter().any(|t| t.shard >= 4),
            "after activation a write reaches a shard index only the count-8 set has"
        );

        // Both generations' data is durable: the old set was not force-closed.
        router.shutdown().await;
        let prefix = format!("t/{}/s/l0/", tenant.hash().to_hex());
        let objects = list_all(store.as_ref(), &prefix).await.expect("list");
        let shards: std::collections::BTreeSet<String> = objects
            .iter()
            .filter_map(|o| o.key.strip_prefix(&prefix))
            .filter_map(|rest| rest.split('/').next())
            .map(|s| s.to_string())
            .collect();
        assert!(
            shards.iter().any(|s| s.parse::<u32>().unwrap_or(0) >= 4),
            "objects exist under a shard index from the new generation"
        );
    }

    /// Flush-open floor fail-loud (ADR-0051 amendment §7 extension): a
    /// flush whose open clock reads below `MIN_PLAUSIBLE_INGEST_CLOCK_NS` (here
    /// hour 100, in 1970) fails the strict write loudly with
    /// `SegmentBuild`, rather than silently bucketing acked data into a
    /// far-past ingest hour. Proves the floor propagates from
    /// `checked_ingest_hour_bucket` through the shard flush to the waiter.
    #[tokio::test]
    async fn sub_floor_flush_clock_fails_the_write_loudly() {
        let store = Arc::new(MemoryStore::new());
        // A positive but pre-2020 clock: passes the old non-positive guard, the
        // amendment's floor rejects it.
        let clock = Arc::new(ManualClock::new(100 * NS_PER_HOUR));
        let router = SpanIngestRouter::new(
            IngestConfig {
                shard_count: 1,
                target_bytes: 1, // flush every write immediately
                ..IngestConfig::default()
            },
            store.clone(),
            clock.clone(),
            Arc::new(crate::pending_ack::PendingAckBudget::new(0)),
        );
        let tenant = TenantId::new("acme");
        router.refresh_generations(tenant.hash(), vec![sg(0, 1, 0)], clock.now_ns());

        let err = router
            .write(
                tenant.clone(),
                vec![norm_span(trace_id(1), 1, 1_000)],
                WriteMode::Strict,
                Duration::from_secs(10),
            )
            .await
            .expect_err("a sub-floor flush clock must fail the write, never bucket 0");
        assert!(
            matches!(err, SpanWriteError::SegmentBuild(ref msg) if msg.contains("floor")),
            "expected a typed SegmentBuild floor failure, got: {err:?}"
        );
        // Nothing was published: no data object landed under the span keyspace.
        router.shutdown().await;
        let prefix = format!("t/{}/s/l0/", tenant.hash().to_hex());
        let objects = list_all(store.as_ref(), &prefix).await.expect("list");
        assert!(
            objects.is_empty(),
            "a floor-failed flush must publish nothing, found {} object(s)",
            objects.len()
        );
    }

    /// Issue #3653: while a tenant's provisioning record cannot be read, the
    /// router reads it at most once per backoff window, refuses every write in
    /// between without a GET, reads again once the window passes, and routes,
    /// with the backoff entry gone, once a read succeeds. The failure counter
    /// counts GETs, not refused writes.
    #[tokio::test]
    async fn failed_provisioning_read_is_retried_once_per_backoff_window() {
        use ravel_object_store::fault::{FaultKind, Op};

        const NS_PER_SEC: i64 = 1_000_000_000;
        const K: u64 = 5;
        let t = TenantId::new("acme").hash();
        let key = ravel_catalog::provisioning_key(&t, ravel_types::Signal::Spans);
        let store = crate::read_backoff::failing_then_passing_get_store(&key, 2);
        let router = SpanIngestRouter::new(
            IngestConfig {
                shard_count: 4,
                ..IngestConfig::default()
            },
            store.clone(),
            Arc::new(ManualClock::new(BASE_NS)),
            Arc::new(crate::pending_ack::PendingAckBudget::new(0)),
        );
        let t0 = BASE_NS + 10 * NS_PER_HOUR;

        for _ in 0..K {
            assert!(matches!(
                router.active_set(t, t0).await,
                Err(SpanWriteError::StaleProvisioningView)
            ));
            assert_eq!(store.sequence_progress(0), 1, "one GET in the first window");
        }
        assert_eq!(store.sequence_progress(0), 1, "one GET in the first window");
        assert!(matches!(
            router.active_set(t, t0 + NS_PER_SEC - 1).await,
            Err(SpanWriteError::StaleProvisioningView)
        ));
        assert_eq!(
            store.sequence_progress(0),
            1,
            "no GET before the window ends"
        );

        let t1 = t0 + NS_PER_SEC;
        for _ in 0..K {
            assert!(matches!(
                router.active_set(t, t1).await,
                Err(SpanWriteError::StaleProvisioningView)
            ));
        }
        assert_eq!(
            store.sequence_progress(0),
            2,
            "one more GET after the window"
        );
        assert_eq!(store.fault_count(Op::Get, FaultKind::Transient), 2);
        assert_eq!(
            router
                .switch
                .read_backoff_entry(t)
                .expect("still backing off")
                .retry_at_ns(),
            t1 + 2 * NS_PER_SEC,
            "the second consecutive failure doubles the window"
        );

        let t2 = t1 + 2 * NS_PER_SEC;
        assert!(
            router.active_set(t, t2).await.is_ok(),
            "the fault has cleared and the record reads back"
        );
        assert_eq!(store.sequence_progress(0), 3);
        assert_eq!(router.switch.read_backoff_entry(t), None);
        let snapshot = router.metrics().snapshot();
        assert_eq!(
            snapshot.provisioning_read_failures_store, 2,
            "one per failed GET, not per refused write"
        );
        assert_eq!(snapshot.provisioning_read_failures_decode, 0);
        assert_eq!(snapshot.stale_provisioning_flushes, 2 * K + 1);
    }

    /// Staleness fail-closed, with the bounded grace window:
    /// once the router's cached view for a tenant ages past `C`, a write waits
    /// for a re-read of the provisioning record; if that re-read
    /// fails (here a store fault on the record GET), the router
    /// falls back to [`crate::generation::GenerationSwitch::try_grace_extend`]
    /// rather than failing the flush immediately. Inside the grace horizon
    /// (`hour_of(now_ns) < hour_of(refreshed_at_ns) + min_lead_hours(C)`) the
    /// write still routes, on the last-known-good view, and the
    /// grace-extended counter increments; only once the horizon is crossed
    /// does the write fail closed with the typed error and the ordinary
    /// stale-flush counter (ADR-0052 section 3). Before the grace window
    /// existed, this test's first assertion was `expect_err` on the
    /// still-within-horizon write -- that is the exact behavior the
    /// grace window replaces, since it turned any sustained store latency into a
    /// total outage instead of a degraded-but-available router.
    #[tokio::test]
    async fn stale_view_routes_via_grace_window_then_fails_closed_past_horizon() {
        use ravel_object_store::fault::{FaultPlan, FaultStore, Op, Rule, ScriptedFault};

        // The record GET always faults, so a stale view can never be refreshed.
        let plan = FaultPlan::empty().with_rule(
            Rule::new(Op::Get, ScriptedFault::Transient("prov unavailable".into()))
                .with_key_contains("/prov"),
        );
        let store = Arc::new(FaultStore::new(MemoryStore::new(), plan));
        let t0 = BASE_NS + 10 * NS_PER_HOUR;
        let clock = Arc::new(ManualClock::new(t0));
        let router = SpanIngestRouter::new(
            IngestConfig {
                shard_count: 4,
                target_bytes: 1,
                ..IngestConfig::default()
            },
            store.clone(),
            clock.clone(),
            Arc::new(crate::pending_ack::PendingAckBudget::new(0)),
        );
        let tenant = TenantId::new("acme");
        router.refresh_generations(tenant.hash(), vec![sg(0, 4, BASE_HOUR)], t0);

        // Age the cached view past C: the next write must re-read, which
        // faults, but the horizon (hour 12, since min_lead_hours(C) = 2 for
        // the default C) has not been crossed, so it routes on the cached
        // view instead of failing closed.
        clock.set(t0 + DEFAULT_REFRESH_INTERVAL_NS + 1);
        router
            .write(
                tenant.clone(),
                vec![norm_span(trace_id(1), 1, 1_000)],
                WriteMode::Strict,
                Duration::from_secs(10),
            )
            .await
            .expect("within the grace horizon, a stale view still routes");
        assert_eq!(
            router.metrics().snapshot().grace_extended_stale_flushes,
            1,
            "the grace-extended counter must increment"
        );
        assert_eq!(
            router.metrics().snapshot().stale_provisioning_flushes,
            0,
            "no flush has failed closed yet"
        );

        // Cross the horizon (hour 12): the same unreachable store now fails
        // the write closed rather than extending the grace window further.
        clock.set(BASE_NS + 12 * NS_PER_HOUR);
        let err = router
            .write(
                tenant.clone(),
                vec![norm_span(trace_id(1), 1, 1_000)],
                WriteMode::Strict,
                Duration::from_secs(10),
            )
            .await
            .expect_err(
                "past the grace horizon, a stale view whose re-read fails must fail closed",
            );
        assert!(
            matches!(err, SpanWriteError::StaleProvisioningView),
            "got: {err:?}"
        );
        assert_eq!(
            router.metrics().snapshot().stale_provisioning_flushes,
            1,
            "the stale-flush counter must increment"
        );

        // A successful refresh (the background refresher's job) clears
        // staleness; the next write routes again without touching the store.
        router.refresh_generations(tenant.hash(), vec![sg(0, 4, BASE_HOUR)], clock.now_ns());
        router
            .write(
                tenant.clone(),
                vec![norm_span(trace_id(1), 1, 1_000)],
                WriteMode::Strict,
                Duration::from_secs(10),
            )
            .await
            .expect("after a refresh the write routes again");
        router.shutdown().await;
    }

    /// Issue #4363: the grace window refuses a span whose flush can open past
    /// the horizon, from `flush_trigger_age_bound_ns` before it on, and routes
    /// one a nanosecond earlier.
    #[tokio::test]
    async fn grace_routing_refuses_a_write_whose_flush_opens_past_the_horizon() {
        use ravel_object_store::fault::{FaultPlan, FaultStore, Op, Rule, ScriptedFault};

        let plan = FaultPlan::empty().with_rule(
            Rule::new(Op::Get, ScriptedFault::Transient("prov unavailable".into()))
                .with_key_contains("/prov"),
        );
        let store = Arc::new(FaultStore::new(MemoryStore::new(), plan));
        let t0 = BASE_NS + 10 * NS_PER_HOUR;
        let router = SpanIngestRouter::new(
            IngestConfig {
                shard_count: 4,
                ..IngestConfig::default()
            },
            store,
            Arc::new(ManualClock::new(t0)),
            Arc::new(crate::pending_ack::PendingAckBudget::new(0)),
        );
        let tenant = TenantId::new("acme");
        router.refresh_generations(tenant.hash(), vec![sg(0, 4, BASE_HOUR)], t0);
        let lead = router.config.flush_trigger_age_bound_ns();
        let last_window = BASE_NS + 12 * NS_PER_HOUR - lead;

        match router.active_set(tenant.hash(), last_window).await {
            Err(SpanWriteError::StaleProvisioningView) => {}
            other => panic!(
                "a flush that can open past the horizon must be refused: {:?}",
                other.map(|set| set.len())
            ),
        }
        router
            .active_set(tenant.hash(), last_window - 1)
            .await
            .expect("a flush that opens inside the horizon routes on grace");
        let snapshot = router.metrics().snapshot();
        assert_eq!(snapshot.stale_provisioning_flushes, 1);
        assert_eq!(snapshot.grace_extended_stale_flushes, 1);
        router.shutdown().await;
    }

    /// Issue #5817, the span side of
    /// `log_router::tests::a_silent_provisioning_read_does_not_hold_a_write_inside_the_grace_window`.
    #[tokio::test(start_paused = true)]
    async fn a_silent_provisioning_read_does_not_hold_a_write_inside_the_grace_window() {
        use crate::generation::STALE_VIEW_READ_WAIT;

        let tenant = TenantId::new("acme");
        let key = ravel_catalog::provisioning_key(&tenant.hash(), ravel_types::Signal::Spans);
        let (store, gate) = crate::read_backoff::silent_get_store(&key, 0);
        let t0 = BASE_NS + 10 * NS_PER_HOUR;
        let router = SpanIngestRouter::new(
            IngestConfig {
                shard_count: 4,
                ..IngestConfig::default()
            },
            store.clone(),
            Arc::new(ManualClock::new(t0 + DEFAULT_REFRESH_INTERVAL_NS + 1)),
            Arc::new(crate::pending_ack::PendingAckBudget::new(0)),
        );
        router.refresh_generations(tenant.hash(), vec![sg(0, 4, BASE_HOUR)], t0);

        for (writes, waits) in [(1, STALE_VIEW_READ_WAIT), (2, Duration::ZERO)] {
            let start = tokio::time::Instant::now();
            let write = router.write(
                tenant.clone(),
                vec![norm_span(trace_id(1), 1, 1_000)],
                WriteMode::Buffered,
                Duration::from_secs(1),
            );
            tokio::time::timeout(100 * STALE_VIEW_READ_WAIT, write)
                .await
                .expect("the unanswered GET held the write")
                .expect("inside the grace window the write is acknowledged");
            // hygiene-allow: wall-clock -- `start` is tokio's paused clock.
            assert_eq!(start.elapsed(), waits, "write {writes}");
            assert_eq!(gate.held_count(), 1, "one GET, still unanswered");
            let snapshot = router.metrics_snapshot();
            assert_eq!(snapshot.grace_extended_stale_flushes, writes);
            assert_eq!(snapshot.stale_provisioning_flushes, 0);
        }
        assert_eq!(store.sequence_progress(0), 0, "no GET was ever answered");
    }

    fn floor_zero_write_gate(permits: usize) -> Arc<WriteGate> {
        Arc::new(WriteGate::new(
            ravel_cpu_gate::CpuGateConfig {
                inline_floor_bytes: 0,
                ..ravel_cpu_gate::CpuGateConfig::with_permits(permits)
            },
            Arc::new(ravel_cpu_gate::InstantClock::new()),
        ))
    }

    /// ADR-1702 task 9: a gated encode that panics, or that the gate cancels,
    /// fails its flush with the retryable `ShardUnavailable` an encode panic
    /// gave before the gate, not the client-fault `SegmentBuild`. Nothing is
    /// stored, `flush_gate_faults` moves by exactly one and no abandoned_*
    /// counter moves, the shard does not die, and the next write commits.
    #[tokio::test]
    async fn gate_failed_span_encode_fails_the_strict_write_retryably() {
        for injected in [
            ravel_cpu_gate::CpuGateError::Panicked,
            ravel_cpu_gate::CpuGateError::Cancelled,
        ] {
            let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
            let router = SpanIngestRouter::new(
                IngestConfig {
                    shard_count: 1,
                    target_bytes: 1,
                    ..IngestConfig::default()
                },
                Arc::clone(&store),
                Arc::new(SystemClock),
                Arc::new(PendingAckBudget::new(0)),
            )
            .with_write_gate(floor_zero_write_gate(1));
            router.write_gate.fail_next_encode(injected);
            let tenant = TenantId::new("acme");
            let err = router
                .write(
                    tenant.clone(),
                    vec![norm_span(trace_id(1), 1, 1_000)],
                    WriteMode::Strict,
                    Duration::from_secs(30),
                )
                .await
                .expect_err("a failed gate encode fails the write");
            assert!(
                matches!(err, SpanWriteError::ShardUnavailable),
                "{injected:?}: expected ShardUnavailable, got {err:?}"
            );
            assert!(err.is_retryable());
            assert!(
                list_all(store.as_ref(), "t/")
                    .await
                    .expect("list")
                    .is_empty()
            );
            let snapshot = router.metrics().snapshot();
            assert_eq!(
                (
                    snapshot.abandoned_input_rejected,
                    snapshot.abandoned_retry_exhausted,
                    snapshot.abandoned_queue_deadline,
                    snapshot.abandoned_hour_bound,
                ),
                (0, 0, 0, 0),
                "{injected:?}: a gate failure is not an abandoned flush"
            );
            assert_eq!(
                snapshot.flush_gate_faults, 1,
                "{injected:?}: a gate failure counts once on flush_gate_faults"
            );
            assert_eq!(snapshot.shard_deaths, 0);
            router
                .write(
                    tenant,
                    vec![norm_span(trace_id(1), 2, 2_000)],
                    WriteMode::Strict,
                    Duration::from_secs(30),
                )
                .await
                .expect("the shard survives and the next write commits");
            assert_eq!(router.metrics().snapshot().flush_gate_faults, 1);
        }
    }

    /// A one-shard router whose shard's mailbox holds one message and never
    /// flushes on its own.
    fn one_slot_router() -> SpanIngestRouter {
        SpanIngestRouter::new(
            IngestConfig {
                shard_count: 1,
                channel_depth: 1,
                max_flush_delay: Duration::from_secs(3600),
                max_flush_delay_idle: Duration::from_secs(3600),
                flush_tick: Duration::from_secs(3600),
                ..IngestConfig::default()
            },
            Arc::new(MemoryStore::new()),
            Arc::new(SystemClock),
            Arc::new(PendingAckBudget::new(0)),
        )
    }

    fn spans(rows: u8) -> Vec<NormalizedSpan> {
        (0..rows)
            .map(|i| norm_span(trace_id(1), i + 1, 1_000))
            .collect()
    }

    /// The gauge of rows acknowledged and not yet written rises before the
    /// enqueue and falls again when the request future is dropped while it
    /// waits on a full mailbox. The actor shares the test's thread, so it
    /// takes nothing between the first write's enqueue and the drop.
    #[tokio::test]
    async fn a_buffered_write_dropped_on_a_full_mailbox_lowers_the_unwritten_gauge() {
        let router = one_slot_router();
        let write = |rows| {
            router.write(
                TenantId::new("acme"),
                spans(rows),
                WriteMode::Buffered,
                Duration::from_secs(30),
            )
        };
        write(3).await.expect("the mailbox had room");
        assert_eq!(router.metrics().acked_rows().unwritten_signed(), 3);

        let mut waiting = Box::pin(write(4));
        assert!(
            futures::poll!(waiting.as_mut()).is_pending(),
            "the mailbox is full"
        );
        assert_eq!(
            router.metrics().acked_rows().unwritten_signed(),
            7,
            "raised before the enqueue completes"
        );
        drop(waiting);
        assert_eq!(router.metrics().acked_rows().unwritten_signed(), 3);

        router.flush_all().await;
        let snap = router.metrics_snapshot();
        assert_eq!(snap.buffered_spans_total, 3, "the shard never got the rest");
        assert_eq!(snap.acked_rows, Default::default());
        assert_eq!(router.metrics().acked_rows().unwritten_signed(), 0);
        router.shutdown().await;
    }

    /// The gauge falls again when the enqueue returns an error: the shard
    /// closes its mailbox while the buffered write waits for room. The strict
    /// write queued ahead of it takes the slot the actor frees by receiving
    /// `Shutdown`, so the buffered write is still waiting at the close.
    #[tokio::test]
    async fn a_buffered_write_whose_enqueue_fails_lowers_the_unwritten_gauge() {
        let router = one_slot_router();
        let tenant = TenantId::new("acme");
        let set = router
            .active_set(tenant.hash(), SystemClock.now_ns())
            .await
            .expect("active set");
        let (done, answered) = oneshot::channel();
        assert!(
            set[0].tx.try_send(SpanShardMsg::Shutdown { done }).is_ok(),
            "the mailbox had room"
        );
        let write =
            |rows, mode| router.write(tenant.clone(), spans(rows), mode, Duration::from_secs(30));
        let mut strict = Box::pin(write(2, WriteMode::Strict));
        assert!(futures::poll!(strict.as_mut()).is_pending());
        assert_eq!(
            router.metrics().acked_rows().unwritten_signed(),
            0,
            "a strict write is not acknowledged before its commit"
        );
        let mut buffered = Box::pin(write(4, WriteMode::Buffered));
        assert!(futures::poll!(buffered.as_mut()).is_pending());
        assert_eq!(router.metrics().acked_rows().unwritten_signed(), 4);

        let (strict, buffered) = tokio::join!(strict, buffered);
        assert!(matches!(strict, Err(SpanWriteError::ShardUnavailable)));
        assert!(matches!(buffered, Err(SpanWriteError::ShardUnavailable)));
        answered.await.expect("Shutdown answered");
        assert_eq!(router.metrics().acked_rows().unwritten_signed(), 0);
        assert_eq!(router.metrics_snapshot().acked_rows, Default::default());
    }

    async fn stored_objects(store: &dyn ObjectStoreBackend) -> Vec<(String, Vec<u8>)> {
        let mut out = Vec::new();
        for meta in list_all(store, "t/").await.expect("list") {
            let bytes = store
                .get(&meta.key, GetRange::Full)
                .await
                .expect("get object")
                .data;
            out.push((meta.key, bytes.to_vec()));
        }
        out
    }

    /// ADR-1702 task 9: an RSPAN flush encoded on the write gate stores the
    /// same bytes as one encoded inline. Two routers share one pinned clock and
    /// one seed, so writer id, epoch and seq match; only one has the gate. Every
    /// stored object, data and commit record, is compared byte for byte, and
    /// the gate's `span_flush` count equals the number of shards the spans
    /// span, one flush each, so the gated router encoded every object there.
    #[tokio::test]
    async fn gated_span_flush_stores_the_same_objects_as_inline() {
        /// Pins every clock-derived identity field (epoch, flush open) so the
        /// two routers match. Flushes run through `flush_all`, never the age
        /// tick, so the default `sleep` is never depended on.
        struct FixedClock(i64);
        impl Clock for FixedClock {
            fn now_ns(&self) -> i64 {
                self.0
            }
        }
        let clock: Arc<dyn Clock> = Arc::new(FixedClock(1_700_000_000_000_000_000));
        let gate = floor_zero_write_gate(2);
        let config = IngestConfig {
            shard_count: 4,
            target_bytes: 64 * 1024 * 1024,
            max_flush_delay: Duration::from_secs(3600),
            ..IngestConfig::default()
        };
        let spans: Vec<_> = (0..32u8)
            .map(|i| norm_span(trace_id(u64::from(i)), i, 1_000 + i64::from(i)))
            .collect();
        let shards: std::collections::HashSet<u32> = spans
            .iter()
            .map(|s| shard_for_span(&s.trace_id, config.shard_count))
            .collect();
        assert!(shards.len() > 1, "the spans must span several shards");
        let mut stored = Vec::new();
        for gated in [false, true] {
            let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
            let router = SpanIngestRouter::with_rng(
                config,
                Arc::clone(&store),
                Arc::clone(&clock),
                Arc::new(ravel_commit::rng::SeededRng::new(0x5EED)),
                Arc::new(PendingAckBudget::new(0)),
            );
            let router = if gated {
                router.with_write_gate(Arc::clone(&gate))
            } else {
                router
            };
            router
                .write(
                    TenantId::new("acme"),
                    spans.clone(),
                    WriteMode::Buffered,
                    Duration::from_secs(5),
                )
                .await
                .expect("buffered write enqueues");
            router.flush_all().await;
            stored.push(stored_objects(store.as_ref()).await);
            router.shutdown().await;
        }
        assert_eq!(
            stored[0].len(),
            2 * shards.len(),
            "one data object and one commit record per shard"
        );
        assert_eq!(
            stored[0], stored[1],
            "the gated encode must store byte-identical objects"
        );
        let site = gate
            .snapshot()
            .sites
            .into_iter()
            .find(|s| s.site == ravel_cpu_gate::WriteSite::SpanFlush)
            .expect("span_flush site");
        assert_eq!((site.jobs, site.inline), (shards.len() as u64, 0));
    }

    const ONE_IDENTITY_ONE_CONTENT: &str = "commit: one commit identity holds one content hash";

    fn one_shard_spans(store: Arc<dyn ObjectStoreBackend>) -> SpanIngestRouter {
        SpanIngestRouter::new(
            IngestConfig {
                shard_count: 1,
                target_bytes: 1,
                ..IngestConfig::default()
            },
            store,
            Arc::new(SystemClock),
            Arc::new(crate::pending_ack::PendingAckBudget::new(0)),
        )
    }

    /// `commit/mismatched-identity-idempotent` pins the writer identity where
    /// the span router draws it and skips the hash compare. Two routers with
    /// the production identity source then commit different records (different
    /// span ids and timestamps) under one commit key, and the second is told
    /// it published. Fails against drawing the identity inline with
    /// `rng.new_uuid()`: the mutant never reaches that draw, so the two routers
    /// pick distinct identities and never collide, leaving the property inert
    /// for spans.
    #[tokio::test]
    async fn mutant_pinned_writer_identity_breaks_one_identity_for_spans() {
        let Some(_mutant) = crate::router::invariant_capture::scoped_mutant(
            "commit/mismatched-identity-idempotent",
        ) else {
            return;
        };
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let first = one_shard_spans(Arc::clone(&store));
        let second = one_shard_spans(Arc::clone(&store));
        let tenant = TenantId::new("spans-one-identity-mutant");
        let id = trace_id(1);
        let a = first
            .write(
                tenant.clone(),
                vec![norm_span(id, 1, 1_000)],
                WriteMode::Strict,
                Duration::from_secs(2),
            )
            .await
            .expect("the first router commits");
        let b = second
            .write(
                tenant.clone(),
                vec![norm_span(id, 2, 2_000)],
                WriteMode::Strict,
                Duration::from_secs(2),
            )
            .await
            .expect("the mutant reports the second content published");
        assert_eq!(a.tokens, b.tokens, "both routers wrote under one identity");

        let evaluations = crate::router::invariant_capture::evaluations(
            ONE_IDENTITY_ONE_CONTENT,
            &tenant.hash().to_hex(),
        );
        assert!(
            evaluations.iter().any(|(held, _)| !held),
            "OneIdentityOneContent never evaluated false under the mutant: {evaluations:?}"
        );
        first.shutdown().await;
        second.shutdown().await;
    }
}
