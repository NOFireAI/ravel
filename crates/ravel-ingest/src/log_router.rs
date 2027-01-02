//! Owns the log shard actors and fans writes out to them, the log-pipeline
//! counterpart of [`crate::router`] (docs/ingest.md "Structure").
//!
//! Unlike [`crate::router::IngestRouter`], which takes a `Signal` because the
//! metrics/remote-write paths reuse it, this router bakes in [`Signal::Logs`]:
//! it has exactly one caller shape, so an unused parameter would only invite a
//! wrong value.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use ravel_commit::rng::{RngSource, SystemRng};
use ravel_logseg::{Bitmap, ColumnarLogBatch, DynCells, DynColumn, LogSegError, VarBytes};
use ravel_object_store::ObjectStoreBackend;
use ravel_otlp::logs_normalize::NormalizedLogRecord;
use ravel_types::{CommitToken, TenantHash, shard_for_log};
use tokio::sync::{mpsc, oneshot};

use crate::budget::{
    BufferBudgetCeiling, IngestByteBudget, IngestByteBudgetLimit, IngestByteCharge, ShardCharges,
};
use crate::clock::Clock;
use crate::compat::{CompatSlot, IngestCompatPolicy, PublishLifetimeAboveCompat};
use crate::config::IngestConfig;
use crate::deferral::DeferralCapFlag;
use crate::format_floor::{FormatFamily, FormatFloorPolicy};
use crate::generation::{
    BucketCompatCache, DEFAULT_REFRESH_INTERVAL_NS, FlushScope, GenerationSwitch, LiveSender,
    SwitchScope, WriteRoute,
};
use crate::indexed_fields::IndexedFieldsOverlay;
use crate::log_error::LogWriteError;
use crate::log_latency::{StrictAckPhase, elapsed_ns};
use crate::log_metrics::{LogIngestMetrics, LogIngestMetricsSnapshot};
use crate::log_shard::{
    LogShardActor, LogShardMsg, ShardRecords, est_columnar_bytes, est_record_bytes,
};
use crate::pending_ack::{PendingAckBudget, PendingAckPermit};
use crate::router::WriteMode;
#[cfg(feature = "stage-timing")]
use crate::stage_timing::{LogCpuStage, LogStage, LogStageTimings, PollCpu};
use crate::write_gate::WriteGateSlot;
use ravel_cpu_gate::WriteGate;

/// Resolves the POSTINGS indexed-field list for a tenant at flush time
/// (ADR-0049 decision 3). The shard actor calls this once per
/// object, just before building the writer, and hands the result to
/// `RlogWriter::with_indexed_fields`.
///
/// It is a trait here so `ravel-ingest` does not depend on the server's
/// per-tenant configuration types: the server implements it for its
/// `IndexedFieldConfig`, and a deployment that wires no configuration gets
/// [`NoIndexedFields`], for which every object is unindexed (absence of a
/// POSTINGS section is always legal, ADR-0049 decision 5).
pub trait LogIndexedFields: Send + Sync {
    /// The indexed-field names for `tenant`, or an empty list to index nothing.
    fn fields_for(&self, tenant: &TenantHash) -> Vec<String>;
}

/// The default resolver: no tenant indexes any field, so the writer emits no
/// POSTINGS section. This is the behaviour of every call site that has not
/// wired per-tenant configuration, which is exactly what the writer did before
/// per-tenant configuration existed.
pub struct NoIndexedFields;

impl LogIndexedFields for NoIndexedFields {
    fn fields_for(&self, _tenant: &TenantHash) -> Vec<String> {
        Vec::new()
    }
}

/// One token per shard the request's records flushed through. Empty in
/// buffered mode, or if the request carried no records.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LogWriteReceipt {
    pub tokens: Vec<CommitToken>,
}

/// A log write enqueued to every involved shard but not yet acknowledged
/// (ADR-2793 decision 4), returned by [`LogIngestRouter::submit`] and its
/// `submit_columnar*` siblings. [`Self::acks`] is the other half of what
/// [`LogIngestRouter::write`] used to do in one step.
///
/// Holds the strict-mode pending-ack permit this submit took, or the one a
/// pre-admitted write brought in through [`LogIngestRouter::submit_admitted`],
/// released as [`crate::PendingAckPermit`] states.
#[must_use = "a submitted strict write is only acknowledged once acks() resolves"]
pub struct LogSubmitted<'a> {
    router: &'a LogIngestRouter,
    state: LogSubmittedState,
}

enum LogSubmittedState {
    /// Buffered mode, or a write with no records: already resolved, nothing
    /// to await.
    Done(LogWriteReceipt),
    /// Strict mode with at least one shard's ack outstanding.
    Pending {
        set: Arc<Vec<LogShardHandle>>,
        ack_shards: Vec<u32>,
        ack_rxs: Vec<oneshot::Receiver<Result<CommitToken, LogWriteError>>>,
        ack_deadline: Duration,
        /// The router clock's reading when submit began, the start of the
        /// request's `request` span (issue #3533).
        submitted_ns: i64,
        /// The written tenant, which names the commit records the acks'
        /// tokens point at.
        tenant_hash: TenantHash,
        /// Held until `acks()` resolves, its deadline elapses, or this value
        /// is dropped; never read directly.
        _permit: Option<PendingAckPermit>,
    },
}

impl LogSubmitted<'_> {
    /// Awaits every involved shard's strict ack within the `ack_deadline`
    /// duration captured at submit, via the shared `await_strict_acks`
    /// helper; the clock starts at the first poll of this future, so
    /// [`LogIngestRouter::write`], which polls it at once, keeps the deadline
    /// it always had. A buffered submit's
    /// `acks()` returns the empty receipt immediately: there was never
    /// anything to await.
    pub async fn acks(self) -> Result<LogWriteReceipt, LogWriteError> {
        let router = self.router;
        match self.state {
            LogSubmittedState::Done(receipt) => Ok(receipt),
            LogSubmittedState::Pending {
                set,
                ack_shards,
                ack_rxs,
                ack_deadline,
                submitted_ns,
                tenant_hash,
                _permit,
            } => {
                router
                    .await_strict_acks(
                        &set,
                        tenant_hash,
                        ack_shards,
                        ack_rxs,
                        ack_deadline,
                        submitted_ns,
                    )
                    .await
            }
        }
    }
}

/// The log pipeline's counterpart of [`crate::router`]'s private
/// `ShardHandle`. Its fields differ (a channel and a death flag instead of a
/// mutex and a flush floor), and at two fields a separate struct is cheaper
/// than sharing one across an unrelated boundary.
struct LogShardHandle {
    tx: mpsc::Sender<LogShardMsg>,
    /// Set once the router first observes this shard's channel closed. The
    /// actor is never restarted, so this only flips false to true; it dedups
    /// the `shard_deaths` and `shards_condemned` counters to one increment
    /// per shard per generation.
    dead: AtomicBool,
    /// The shard's at-cap flag (ADR-1642 deferral cap amendment), set and
    /// cleared by the actor and read here before enqueue, where every refusal
    /// of a buffered-mode write happens.
    cap_flag: DeferralCapFlag,
}

impl LiveSender<LogShardMsg> for LogShardHandle {
    /// The actor's mailbox unless the shard is dead or the mailbox closed. A
    /// dead log shard is never respawned, so a hand-back to it waits for
    /// teardown.
    fn live_sender(&self) -> Option<mpsc::Sender<LogShardMsg>> {
        (!self.dead.load(Ordering::Relaxed) && !self.tx.is_closed()).then(|| self.tx.clone())
    }
}

/// Routes log writes to generation-versioned shard-actor sets (ADR-0052), the
/// log-pipeline counterpart of [`crate::router::IngestRouter`]. The generation-0
/// set is spawned at construction; a reshard's activation spawns the new set
/// lazily via the [`GenerationSwitch`] factory while the old set drains.
pub struct LogIngestRouter {
    /// Shared with every shard actor through a weak [`SwitchScope`], which the
    /// scan-set check at flush open reads (ADR-1642 scan-set amendment).
    switch: Arc<GenerationSwitch<LogShardHandle>>,
    store: Arc<dyn ObjectStoreBackend>,
    clock: Arc<dyn Clock>,
    metrics: Arc<LogIngestMetrics>,
    /// The durable-override indexed-field overlay (ADR-0079), shared by `Arc`
    /// with every shard's flush context (via the [`GenerationSwitch`] factory).
    /// The router holds its own clone only so the idle-tenant sweep can evict its
    /// per-tenant cache (ADR-0069 decision 2) alongside the generation views.
    indexed_fields: Arc<IndexedFieldsOverlay>,
    config: IngestConfig,
    /// Process-wide ingest buffer byte budget (ADR-0069 decision 1), shared by
    /// `Arc` with the metrics and span routers. Defaults to `Unlimited`;
    /// `services/ravel-server` installs the configured budget via
    /// [`LogIngestRouter::with_budget`].
    budget: Arc<IngestByteBudget>,
    /// The ceiling from `budget`, shared with every shard actor this router
    /// spawns so the per-buffer memory backstop is a fraction of the configured
    /// limit. Written by [`LogIngestRouter::with_budget`], which runs after the
    /// actors exist.
    backstop_ceiling: BufferBudgetCeiling,
    /// Ceiling on outstanding strict acks (ADR-2793 decision 4). Process-wide
    /// when the caller hands the same `Arc` to the metrics and span routers;
    /// otherwise it bounds this router alone. A strict [`Self::submit`] takes
    /// a permit here before the byte budget is charged, released as
    /// [`crate::PendingAckPermit`] states.
    pending_ack_budget: Arc<PendingAckBudget>,
    /// The write gate every shard actor's flush encode runs on, shared the same
    /// way. Written by [`LogIngestRouter::with_write_gate`].
    pub(crate) write_gate: WriteGateSlot,
    /// Per-stage timing accumulator (ADR-0104 decision 1), shared by `Arc` with
    /// every shard actor and flush task so the seam records into one table the
    /// bench reporter reads via [`LogIngestRouter::stage_timings`]. Present only
    /// under the `stage-timing` feature; with it off this field, and every
    /// timing site, is compiled out.
    #[cfg(feature = "stage-timing")]
    stage_timings: Arc<LogStageTimings>,
}

impl LogIngestRouter {
    /// Builds a router whose shards index no POSTINGS field
    /// ([`NoIndexedFields`]). Use [`Self::new_with_indexed_fields`] to wire
    /// per-tenant configuration.
    pub fn new(
        config: IngestConfig,
        store: Arc<dyn ObjectStoreBackend>,
        clock: Arc<dyn Clock>,
        pending_ack_budget: Arc<PendingAckBudget>,
    ) -> Self {
        Self::new_with_indexed_fields(
            config,
            store,
            clock,
            Arc::new(IndexedFieldsOverlay::new(Arc::new(NoIndexedFields))),
            pending_ack_budget,
        )
    }

    /// Like [`Self::new`], but every shard resolves each tenant's POSTINGS
    /// indexed-field list through `indexed_fields` at flush time (ADR-0049
    /// decision 3, ADR-0079). This is the production constructor; the server
    /// wraps its CLI-derived `IndexedFieldConfig` in an [`IndexedFieldsOverlay`]
    /// (so a durable `TenantConfig.indexed_fields` override is read without a
    /// restart) and passes it here.
    pub fn new_with_indexed_fields(
        config: IngestConfig,
        store: Arc<dyn ObjectStoreBackend>,
        clock: Arc<dyn Clock>,
        indexed_fields: Arc<IndexedFieldsOverlay>,
        pending_ack_budget: Arc<PendingAckBudget>,
    ) -> Self {
        // Production OS-entropy source for writer ids and PUT-retry jitter
        // (ADR-0068 decision 2). The log pipeline is not exercised by the
        // seeded simulation driver, so this router has no injected variant on
        // the production path; routing every draw through the seam still keeps
        // `rand::rng()` and `Uuid::new_v4()` off it.
        Self::with_rng(
            config,
            store,
            clock,
            indexed_fields,
            Arc::new(SystemRng),
            pending_ack_budget,
        )
    }

    /// Like [`Self::new_with_indexed_fields`] but with an injected
    /// [`RngSource`]. A [`ravel_commit::rng::SeededRng`] here makes writer ids
    /// deterministic, which the byte-identity differential tests (row vs
    /// columnar here, and `ravel-server`'s direct-decode on vs off) need so
    /// two routers over two stores stamp the same `ObjectIdentity` and object
    /// keys.
    pub fn with_rng(
        config: IngestConfig,
        store: Arc<dyn ObjectStoreBackend>,
        clock: Arc<dyn Clock>,
        indexed_fields: Arc<IndexedFieldsOverlay>,
        rng: Arc<dyn RngSource>,
        pending_ack_budget: Arc<PendingAckBudget>,
    ) -> Self {
        let metrics = Arc::new(LogIngestMetrics::new(config.shard_count));
        let read_failures = metrics.provisioning_read_failures();
        let backstop_ceiling = BufferBudgetCeiling::unlimited();
        let write_gate = WriteGateSlot::default();
        #[cfg(feature = "stage-timing")]
        let stage_timings = Arc::new(LogStageTimings::new());
        let compat = CompatSlot::default();
        let bucket_compat = BucketCompatCache::default();
        let switch = Arc::new_cyclic(|weak: &Weak<GenerationSwitch<LogShardHandle>>| {
            let weak = weak.clone();
            let scope_compat = compat.clone();
            let scope_bucket = bucket_compat.clone();
            let store = Arc::clone(&store);
            let refresh_store = Arc::clone(&store);
            let clock = Arc::clone(&clock);
            let refresh_clock = Arc::clone(&clock);
            let rng = Arc::clone(&rng);
            let metrics = Arc::clone(&metrics);
            let indexed_fields = Arc::clone(&indexed_fields);
            let backstop_ceiling = backstop_ceiling.clone();
            let write_gate = write_gate.clone();
            #[cfg(feature = "stage-timing")]
            let stage_timings = Arc::clone(&stage_timings);
            let factory = move |shard_count: u32| -> Vec<LogShardHandle> {
                let scope: Arc<dyn FlushScope<LogShardMsg>> = Arc::new(SwitchScope::new(
                    weak.clone(),
                    shard_count,
                    scope_compat.clone(),
                    scope_bucket.clone(),
                ));
                let (writer_id, epoch) =
                    crate::router::draw_writer_identity(rng.as_ref(), clock.as_ref());
                (0..shard_count)
                    .map(|shard| {
                        let (tx, rx) = mpsc::channel(config.channel_depth);
                        let cap_flag = DeferralCapFlag::new(config.flush_deferral_cap_ns());
                        #[cfg(feature = "stage-timing")]
                        let actor_timings = Arc::clone(&stage_timings);
                        let actor = LogShardActor::new(
                            shard,
                            writer_id,
                            epoch,
                            Arc::clone(&store),
                            Arc::clone(&clock),
                            Arc::clone(&rng),
                            config,
                            Arc::clone(&metrics),
                            rx,
                            Arc::clone(&indexed_fields),
                            backstop_ceiling.clone(),
                            cap_flag.clone(),
                            Arc::clone(&scope),
                            write_gate.clone(),
                            #[cfg(feature = "stage-timing")]
                            Arc::clone(&stage_timings),
                        );
                        #[cfg(not(feature = "stage-timing"))]
                        tokio::spawn(actor.run());
                        #[cfg(feature = "stage-timing")]
                        tokio::spawn(PollCpu::new(
                            actor_timings,
                            LogCpuStage::ShardActor,
                            actor.run(),
                        ));
                        LogShardHandle {
                            tx,
                            dead: AtomicBool::new(false),
                            cap_flag,
                        }
                    })
                    .collect()
            };
            GenerationSwitch::new(config.shard_count, DEFAULT_REFRESH_INTERVAL_NS, factory)
                .with_grace_lead(config.flush_trigger_age_bound_ns())
                .with_refresh_source(refresh_store, ravel_types::Signal::Logs, refresh_clock)
                .with_read_failures(read_failures)
                .with_compat_slot(compat.clone())
                .with_bucket_cache(bucket_compat.clone())
        });

        LogIngestRouter {
            switch,
            store,
            clock,
            metrics,
            indexed_fields,
            config,
            budget: IngestByteBudget::shared(IngestByteBudgetLimit::Unlimited),
            backstop_ceiling,
            pending_ack_budget,
            write_gate,
            #[cfg(feature = "stage-timing")]
            stage_timings,
        }
    }

    /// The per-stage timing accumulator (ADR-0104 decision 1), for the bench
    /// reporter to read a snapshot after driving a write. Present only under the
    /// `stage-timing` feature.
    #[cfg(feature = "stage-timing")]
    pub fn stage_timings(&self) -> Arc<LogStageTimings> {
        Arc::clone(&self.stage_timings)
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

    /// Runs every shard's flush encode on the ADR-1702 write gate under the
    /// `log_flush` site, sized by the flushed buffer's bytes so the gate's
    /// inline floor applies. Without it the encode runs inline on the flush
    /// task. Like [`Self::with_budget`] it reaches actors that already exist
    /// and every actor a later generation spawns.
    #[must_use]
    pub fn with_write_gate(self, gate: Arc<WriteGate>) -> Self {
        self.write_gate.set(gate);
        self
    }

    /// Sets what a flush below a tenant's recorded RLOG format floor does
    /// (ADR-1746 decisions 4 and 5); the log counterpart of
    /// [`crate::IngestRouter::with_format_floor_policy`].
    #[must_use]
    pub fn with_format_floor_policy(self, policy: FormatFloorPolicy) -> Self {
        self.switch.set_floor_policy(policy);
        self
    }

    /// Installs the `sys/compat` activation policy every flush of this
    /// router applies (ADR-4233), reaching every actor as
    /// [`Self::with_format_floor_policy`] does: the RLOG version is chosen at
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
    fn admit_compat(&self, tenant: ravel_types::TenantHash) -> Result<(), LogWriteError> {
        self.switch
            .admit_compat(tenant, FormatFamily::Rlog)
            .map_err(|refused| {
                self.metrics.record_compat_refused(refused.reason());
                LogWriteError::CompatRefused(refused)
            })
    }

    /// The admission-time format-floor check both submit paths make on the
    /// view they just routed with (ADR-1746 decision 4).
    fn admit_floor(&self, tenant: ravel_types::TenantHash) -> Result<(), LogWriteError> {
        self.switch.admit_floor(
            tenant,
            FormatFamily::Rlog,
            self.switch.writing_version(FormatFamily::Rlog),
        )?;
        Ok(())
    }

    pub fn metrics(&self) -> &LogIngestMetrics {
        &self.metrics
    }

    /// The counter registry as a shared handle, for a caller that must read the
    /// same registry after [`Self::shutdown`] consumes the router (the graceful
    /// drain counts into it).
    pub fn metrics_handle(&self) -> Arc<LogIngestMetrics> {
        self.metrics.clone()
    }

    /// Composes the counter registry's snapshot with this router's
    /// pending-ack budget gauge and shed counter (ADR-2793 decision 4), since
    /// [`LogIngestMetrics::snapshot`] has no access to the budget this router
    /// holds and so always reports both fields as 0. Prefer this over
    /// `metrics().snapshot()` wherever the pending-ack figures matter.
    pub fn metrics_snapshot(&self) -> LogIngestMetricsSnapshot {
        LogIngestMetricsSnapshot {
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
    /// log shard (issue #1691; docs/ingest.md, Log pipeline, has the full
    /// rule). It reads the condemned-shard counter rather than live handles,
    /// which the shard-actor sets never drop for the process lifetime.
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
    ) -> Result<Arc<Vec<LogShardHandle>>, LogWriteError> {
        match self.switch.route_write(tenant, now_ns).await {
            WriteRoute::View(set) => Ok(set),
            WriteRoute::Grace(set) => {
                self.metrics.record_grace_extended_stale_flush();
                Ok(set)
            }
            WriteRoute::Refused => {
                self.metrics.record_stale_provisioning_flush();
                Err(LogWriteError::StaleProvisioningView)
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
    /// tenant's next log write.
    pub fn evict_idle_generation_views(&self, now_ns: i64, ttl_ns: i64) -> usize {
        self.switch.evict_idle(now_ns, ttl_ns)
    }

    /// Evict every idle entry from the durable-override indexed-field cache
    /// (ADR-0079, wired into the same ADR-0069 decision 2 idle-tenant sweep as
    /// [`Self::evict_idle_generation_views`]). Returns the number of entries
    /// dropped; an evicted entry re-derives from `TenantConfig` on the tenant's
    /// next flush.
    pub fn evict_idle_indexed_field_cache(&self, now_ns: i64, ttl_ns: i64) -> usize {
        self.indexed_fields.evict_idle(now_ns, ttl_ns)
    }

    /// `submit(..).await?.acks().await`, kept as one call for every production
    /// caller today (ravel-server's admission path, task #2797, is the only
    /// caller that will split the two).
    pub async fn write(
        &self,
        tenant: ravel_types::TenantId,
        records: Vec<NormalizedLogRecord>,
        mode: WriteMode,
        ack_deadline: Duration,
    ) -> Result<LogWriteReceipt, LogWriteError> {
        self.submit(tenant, records, mode, ack_deadline)
            .await?
            .acks()
            .await
    }

    /// Groups `records` by `shard_for_log` and sends one `LogShardMsg::Write`
    /// per involved shard, returning once every message is enqueued rather
    /// than awaiting any shard's ack (ADR-2793 decision 4). Sending blocks on
    /// a full channel: that backpressure is intentional (docs/ingest.md
    /// "Channel"). A strict submit takes a pending-ack permit before the byte
    /// budget is charged, so a refused submit holds no charge; call
    /// [`LogSubmitted::acks`] to await the shard acks this returns. A write
    /// whose permit was already taken at its request head carries it in
    /// through [`Self::submit_admitted`] instead.
    pub async fn submit(
        &self,
        tenant: ravel_types::TenantId,
        records: Vec<NormalizedLogRecord>,
        mode: WriteMode,
        ack_deadline: Duration,
    ) -> Result<LogSubmitted<'_>, LogWriteError> {
        self.submit_admitted(tenant, records, mode, ack_deadline, None)
            .await
    }

    /// [`Self::submit`] for a write whose pending-ack permit may already be
    /// held: one an admission layer took from the shared budget at the
    /// request head (issue #2805). A strict write given `Some` keeps that
    /// permit through [`LogSubmitted::acks`] and takes no second one; given
    /// `None` it takes one here, as `submit` does. A buffered write takes none
    /// and drops any permit it is given.
    pub async fn submit_admitted(
        &self,
        tenant: ravel_types::TenantId,
        records: Vec<NormalizedLogRecord>,
        mode: WriteMode,
        ack_deadline: Duration,
        pending_ack: Option<PendingAckPermit>,
    ) -> Result<LogSubmitted<'_>, LogWriteError> {
        let submitted_ns = self.clock.now_ns();
        if records.is_empty() {
            return Ok(LogSubmitted {
                router: self,
                state: LogSubmittedState::Done(LogWriteReceipt::default()),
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
                    .ok_or(LogWriteError::PendingAckLimitReached)?,
            }),
            WriteMode::Buffered => None,
        };

        // Global ingest byte budget (ADR-0069 decision 1): charge the estimated
        // buffered bytes and shed at the ceiling before routing, so a shed
        // request touches no shard and mints no commit token. `ShardCharges`
        // gives every shard message below its guard by the router's refund
        // rule; any early return from here on drops what was not handed off,
        // so nothing leaks.
        #[cfg(feature = "stage-timing")]
        let admit_start = std::time::Instant::now();
        // Each record's estimate is computed once here and carried with it to
        // its shard (ADR-3492 decision 5), which buffers it at this figure.
        let record_bytes: Vec<usize> = records.iter().map(est_record_bytes).collect();
        let estimate: u64 = record_bytes
            .iter()
            .map(|&bytes| bytes as u64)
            .fold(0u64, u64::saturating_add);
        let charge = self
            .budget
            .try_charge(estimate)
            .map_err(|_| LogWriteError::BufferBudgetExceeded)?;
        #[cfg(feature = "stage-timing")]
        self.stage_timings
            .record(LogStage::Admit, admit_start.elapsed());

        // Route against the tenant's current generation view. On a cached view
        // older than `C` this can wait for a provisioning read
        // (`GenerationSwitch::route_write`), holding the charge taken above.
        #[cfg(feature = "stage-timing")]
        let route_start = std::time::Instant::now();
        let tenant_hash = tenant.hash();
        let set = self.active_set(tenant_hash, self.clock.now_ns()).await?;
        // ADR-1746 decision 4, as in `IngestRouter`: refused against the RLOG
        // floor of the view just routed with, before any shard buffers it.
        self.admit_floor(tenant.hash())?;
        self.admit_compat(tenant.hash())?;
        let shard_count = set.len() as u32;
        let mut by_shard: HashMap<u32, ShardRecords> = HashMap::new();
        for (record, bytes) in records.into_iter().zip(record_bytes) {
            let shard = shard_for_log(&record.stream_id, shard_count);
            by_shard.entry(shard).or_default().push(record, bytes);
        }
        if by_shard.is_empty() {
            return Ok(LogSubmitted {
                router: self,
                state: LogSubmittedState::Done(LogWriteReceipt::default()),
            });
        }

        let mut shard_ids: Vec<u32> = by_shard.keys().copied().collect();
        shard_ids.sort_unstable();
        self.refuse_dead_or_capped(&set, &shard_ids)?;
        let mut charges = ShardCharges::new(self.config.budget_refund, charge, || {
            shard_ids
                .iter()
                .map(|shard| by_shard.get(shard).map_or(0, |r| r.est_bytes() as u64))
                .collect()
        });

        // Parallel to `ack_rxs`: the shard each receiver belongs to, so a
        // closed ack channel is attributed to the right shard and counted as
        // that shard's death.
        let mut ack_shards = Vec::with_capacity(shard_ids.len());
        let mut ack_rxs = Vec::with_capacity(shard_ids.len());
        for shard in shard_ids {
            let records = by_shard.remove(&shard).unwrap_or_default();
            let unwritten = (mode == WriteMode::Buffered).then(|| {
                self.metrics
                    .acked_rows()
                    .raise_unwritten(records.len() as u64)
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
            let msg = LogShardMsg::Write {
                tenant: tenant.clone(),
                records,
                ack,
                charge: charges.take_next(),
                arrival,
            };
            if set[shard as usize].tx.send(msg).await.is_err() {
                // The actor task is gone (it never closes its own receiver
                // while alive), so this shard is dead. Count it once and
                // surface the typed error rather than acking as if the records
                // landed.
                self.mark_shard_dead(&set[shard as usize]);
                return Err(LogWriteError::ShardUnavailable);
            }
            if let Some(unwritten) = unwritten {
                unwritten.enqueued();
            }
            // The message is now in the shard's channel (issue #865): count it
            // as enqueued. The actor counts it processed when it pulls it, so
            // enqueued-minus-processed is the shard's current queue depth.
            self.metrics.record_shard_enqueued(shard);
        }
        // Routing ends at dispatch: the strict-mode ack wait is downstream
        // durability (merge/encode/PUT happen in the shard), not a router stage.
        #[cfg(feature = "stage-timing")]
        self.stage_timings
            .record(LogStage::Route, route_start.elapsed());

        if mode == WriteMode::Buffered {
            return Ok(LogSubmitted {
                router: self,
                state: LogSubmittedState::Done(LogWriteReceipt::default()),
            });
        }

        Ok(LogSubmitted {
            router: self,
            state: LogSubmittedState::Pending {
                set,
                ack_shards,
                ack_rxs,
                ack_deadline,
                submitted_ns,
                tenant_hash,
                _permit: permit,
            },
        })
    }

    /// Awaits the strict-mode acks of a dispatched write and folds them into a
    /// receipt (or a classified error), shared verbatim by [`Self::write`] and
    /// [`Self::write_columnar`] so the issue #296 partial-failure accounting has
    /// exactly one implementation. `ack_shards[i]` is the shard `ack_rxs[i]`
    /// belongs to; both are in ascending shard order.
    async fn await_strict_acks(
        &self,
        set: &Arc<Vec<LogShardHandle>>,
        tenant_hash: TenantHash,
        ack_shards: Vec<u32>,
        mut ack_rxs: Vec<oneshot::Receiver<Result<CommitToken, LogWriteError>>>,
        ack_deadline: Duration,
        submitted_ns: i64,
    ) -> Result<LogWriteReceipt, LogWriteError> {
        // The idempotency marker is written on this receipt, so a receipt
        // that waits for the first shard only puts the marker ahead of the
        // other shards' commits.
        if ravel_invariant::inv_mutant!("commit/marker-before-all-shards") {
            ack_rxs.truncate(1);
        }
        // `join_all` preserves input order, so `joined[i]` is `ack_shards[i]`.
        // On a deadline elapse the whole `join_all` future is dropped, so no
        // per-shard ack is observed: `AckTimeout` carries no recovered tokens
        // (a sibling that committed inside the elapsed window is unknowable
        // here, and reporting an unresolved ack as durable would be wrong).
        // Each ack is stamped on the router clock as it arrives, for the
        // `request` and `shard_skew` spans (issue #3533).
        let clock = &self.clock;
        let stamped = ack_rxs.into_iter().map(|rx| async move {
            let result = rx.await;
            (result, clock.now_ns())
        });
        let joined =
            match tokio::time::timeout(ack_deadline, futures::future::join_all(stamped)).await {
                Ok(joined) => joined,
                Err(_) => {
                    self.metrics.record_strict_ack_phase(
                        StrictAckPhase::Request,
                        elapsed_ns(submitted_ns, self.clock.now_ns()),
                    );
                    return Err(LogWriteError::AckTimeout);
                }
            };
        let first_ack_ns = joined.iter().map(|(_, at)| *at).min();
        let last_ack_ns = joined.iter().map(|(_, at)| *at).max();
        if let Some(last_ack_ns) = last_ack_ns {
            self.metrics.record_strict_ack_phase(
                StrictAckPhase::Request,
                elapsed_ns(submitted_ns, last_ack_ns),
            );
        }
        if joined.len() > 1
            && let (Some(first), Some(last)) = (first_ack_ns, last_ack_ns)
        {
            self.metrics
                .record_strict_ack_phase(StrictAckPhase::ShardSkew, elapsed_ns(first, last));
        }
        let joined = joined.into_iter().map(|(result, _)| result);

        // Every ack resolved. Scan them all: collect every shard that acked a
        // durable commit (issue #296), and record the first failure in shard
        // order so the returned classification and `mark_shard_dead` side
        // effect are exactly what the pre-fix early-return produced. A shard
        // whose ack failed to resolve (`RecvError`: the actor panicked
        // mid-flush) is NOT a durable write and contributes no token.
        let mut durable = Vec::with_capacity(ack_shards.len());
        let mut first_error: Option<LogWriteError> = None;
        let mut dead_shard: Option<u32> = None;
        for (&shard, result) in ack_shards.iter().zip(joined) {
            match result {
                Ok(Ok(token)) => durable.push(token),
                Ok(Err(shard_error)) => {
                    if first_error.is_none() {
                        first_error = Some(shard_error);
                    }
                }
                Err(_) => {
                    if first_error.is_none() {
                        first_error = Some(LogWriteError::ShardUnavailable);
                        dead_shard = Some(shard);
                    }
                }
            }
        }

        // As in `Submitted::acks`: a HEAD of every token's commit key, not
        // the shards' acks, is the evidence. For a request that acks, the
        // condition also notes the shards it was dispatched to, for the marker
        // property (`idempotency::receipt_commits_are_durable`); a failed
        // request writes no marker. The default build compiles the assertion
        // out, leaving `tenant_hash` and the router's store unread.
        let _ = (tenant_hash, &self.store);
        ravel_invariant::inv_sometimes!(
            {
                if first_error.is_none() {
                    crate::idempotency::note_request_shards(
                        tenant_hash,
                        ravel_types::Signal::Logs,
                        &durable,
                        &ack_shards,
                    );
                }
                // The HEAD is raced against `EVIDENCE_HEAD_TIMEOUT` on the
                // injected clock, so a stalled store cannot hang the ack in an
                // instrumented run; a read that gives up evaluates nothing.
                match crate::router::commit_records_exist(
                    self.store.as_ref(),
                    &tenant_hash,
                    ravel_types::Signal::Logs,
                    &durable,
                    || {
                        self.clock
                            .sleep(ravel_commit::publish::EVIDENCE_HEAD_TIMEOUT)
                    },
                )
                .await
                {
                    Some(durable_records_exist) => {
                        ravel_invariant::inv_always!(
                            durable_records_exist,
                            "commit: a strict logs ack names a durable commit record",
                            std::collections::BTreeMap::from([
                                ("tenant", tenant_hash.to_hex()),
                                ("tokens", crate::router::encode_tokens(&durable)),
                            ])
                        );
                        true
                    }
                    None => false,
                }
            },
            "commit: a strict logs ack's durable-commit evidence read completes before it gives up",
            std::collections::BTreeMap::from([
                ("tenant", tenant_hash.to_hex()),
                ("tokens", crate::router::encode_tokens(&durable)),
            ])
        );

        if let Some(inner) = first_error {
            // Preserve the exact failure semantics: the death is counted once,
            // only when the first failure in shard order is a dropped ack, and
            // only then (a resolved shard-level error never marked a death).
            if let Some(shard) = dead_shard {
                self.mark_shard_dead(&set[shard as usize]);
            }
            // Carry the durably-acked sibling tokens only when there are any;
            // a failure with no partial success surfaces as the bare variant,
            // unchanged from before this fix.
            let error = if durable.is_empty() {
                inner
            } else {
                self.metrics.record_partial_write();
                LogWriteError::PartialWrite {
                    inner: Box::new(inner),
                    durable,
                }
            };
            return Err(error);
        }

        Ok(LogWriteReceipt { tokens: durable })
    }

    /// The columnar counterpart of [`Self::write`] (ADR-0109 decision 4): the
    /// same sequence -- charge the ADR-0069 byte budget, resolve the generation
    /// view, partition by shard, dispatch, await Strict acks -- with the
    /// partition step building a per-shard [`ColumnarLogBatch`] instead of a
    /// `Vec` per shard. Shard placement is `shard_for_log` over each row's
    /// stream id, exactly as [`Self::write`]. The commit protocol, object key
    /// layout, `WriteMode::Strict` ack contract, flush triggers, and RLOG format
    /// are unchanged; only the buffered input shape differs.
    ///
    /// The bulk loader (`services/ravel-cli/src/load/logs.rs`) calls this in
    /// production; the `ravel-bench` columnar load harness and tests call it
    /// too.
    pub async fn write_columnar(
        &self,
        tenant: ravel_types::TenantId,
        batch: ColumnarLogBatch,
        mode: WriteMode,
        ack_deadline: Duration,
    ) -> Result<LogWriteReceipt, LogWriteError> {
        self.submit_columnar(tenant, batch, mode, ack_deadline)
            .await?
            .acks()
            .await
    }

    /// [`Self::submit`] for a [`ColumnarLogBatch`]; the submit half of
    /// [`Self::write_columnar`].
    pub async fn submit_columnar(
        &self,
        tenant: ravel_types::TenantId,
        batch: ColumnarLogBatch,
        mode: WriteMode,
        ack_deadline: Duration,
    ) -> Result<LogSubmitted<'_>, LogWriteError> {
        self.submit_columnar_partitioned(
            tenant,
            batch,
            mode,
            ack_deadline,
            None,
            partition_columnar,
        )
        .await
    }

    /// [`Self::write_columnar`] for a caller that already holds a charge for
    /// this batch (ADR-2614 decision 5): the bulk loader charges its own
    /// memory budget the batch's measured [`ColumnarLogBatch::heap_bytes`]
    /// before it builds the batch, and this carries that charge to the shard
    /// buffers in place of a fresh ADR-0069 charge, so the batch is charged
    /// once and never refused for budget here.
    ///
    /// A charged write never reaches the router's ADR-0069 `try_charge`, so a
    /// load under `--load-memory-bytes` (set, or derived from host memory when
    /// unset) opts out of the server-side ingest ceiling: its bytes do not
    /// move that budget's in-flight gauge and are never shed with
    /// `BufferBudgetExceeded`. That is intended; the loader's own budget
    /// bounds them instead.
    ///
    /// The charge is held exactly as a fresh one would be: cloned into every
    /// shard message, or split between them by `est_columnar_bytes` under
    /// [`crate::IngestBudgetRefund::ShardPiece`], held by each shard buffer,
    /// moved into the flush task (including one queued behind the flush
    /// permit), and dropped when the last flush holding it ends. The charge is
    /// the only thing that differs from [`Self::write_columnar`]: the shard
    /// buffers' flush-trigger and queued-flush-cap accounting count the batch
    /// at `est_columnar_bytes` exactly as that path does, so a charged write
    /// lays out the same objects as an uncharged one.
    ///
    /// When the call returns relative to the release: a Strict ack is sent
    /// from the flush task after the object and commit record are published,
    /// and that flush's guard drops when the task returns, just after. A Buffered
    /// write, or a Strict one that hit `ack_deadline`, returns before its
    /// flush; the charge is still held until that flush finishes.
    pub async fn write_columnar_charged(
        &self,
        tenant: ravel_types::TenantId,
        batch: ColumnarLogBatch,
        mode: WriteMode,
        ack_deadline: Duration,
        charge: IngestByteCharge,
    ) -> Result<LogWriteReceipt, LogWriteError> {
        self.submit_columnar_charged(tenant, batch, mode, ack_deadline, charge)
            .await?
            .acks()
            .await
    }

    /// [`Self::submit`] for [`Self::write_columnar_charged`]'s already-charged
    /// batch.
    pub async fn submit_columnar_charged(
        &self,
        tenant: ravel_types::TenantId,
        batch: ColumnarLogBatch,
        mode: WriteMode,
        ack_deadline: Duration,
        charge: IngestByteCharge,
    ) -> Result<LogSubmitted<'_>, LogWriteError> {
        self.submit_columnar_partitioned(
            tenant,
            batch,
            mode,
            ack_deadline,
            Some(charge),
            partition_columnar,
        )
        .await
    }

    /// [`Self::submit_columnar`] with the partition step supplied, so a test
    /// can run the same write through a reference partition and compare
    /// objects. `held` is a caller's existing charge
    /// ([`Self::submit_columnar_charged`]). `None` charges the router's
    /// budget the sum of `est_columnar_bytes` over the shard parts, after
    /// the route view, format floor and compat checks and after the
    /// partition: a write that is over the budget and also fails one of
    /// those checks gets that check's error, not
    /// [`LogWriteError::BufferBudgetExceeded`], and the partition's second
    /// copy of the batch is briefly held uncharged. The production caller
    /// of the `None` path is ravel-cli's bulk loader on its columnar path
    /// when it holds no load-memory charge for the batch
    /// (`submit_columnar` in services/ravel-cli/src/load/logs.rs).
    async fn submit_columnar_partitioned<P>(
        &self,
        tenant: ravel_types::TenantId,
        batch: ColumnarLogBatch,
        mode: WriteMode,
        ack_deadline: Duration,
        held: Option<IngestByteCharge>,
        partition: P,
    ) -> Result<LogSubmitted<'_>, LogWriteError>
    where
        P: FnOnce(ColumnarLogBatch, u32) -> Result<Vec<(u32, ColumnarLogBatch)>, LogSegError>,
    {
        let submitted_ns = self.clock.now_ns();
        // Caller-side input rejection, before anything else: a malformed batch
        // must not reach `partition_columnar` or the shard actor's
        // `est_columnar_object_bytes` (which indexes `stream_attrs` by
        // `stream_refs` with no bound check of its own),
        // and must not be counted as a `stream_id_collisions` hit the way a
        // batch that reached the writer's directory merge would be. Maps to
        // `SegmentBuild`, the same variant the shard actor's own flush-time
        // `LogSegError::MalformedColumnarBatch` maps to (log_shard.rs), so a
        // caller sees one failure shape whichever point rejects its input.
        batch
            .validate()
            .map_err(|e| LogWriteError::SegmentBuild(e.to_string()))?;

        if batch.is_empty() {
            return Ok(LogSubmitted {
                router: self,
                state: LogSubmittedState::Done(LogWriteReceipt::default()),
            });
        }

        // The router's pending-strict-ack budget (ADR-2793 decision 4): taken
        // before the byte budget below, so a refused submit holds no charge.
        // A caller that already holds its own charge (`held`) still takes a
        // pending-ack permit here: the two budgets are independent.
        let permit = match mode {
            WriteMode::Strict | WriteMode::StrictArrival => Some(
                self.pending_ack_budget
                    .try_acquire()
                    .ok_or(LogWriteError::PendingAckLimitReached)?,
            ),
            WriteMode::Buffered => None,
        };

        // Route against the tenant's current generation view, and check its
        // format floor, exactly as `submit`.
        let tenant_hash = tenant.hash();
        let set = self.active_set(tenant_hash, self.clock.now_ns()).await?;
        self.admit_floor(tenant.hash())?;
        self.admit_compat(tenant.hash())?;
        let shard_count = set.len() as u32;

        // Partition into per-shard column selections. `partition_columnar`
        // returns ascending-shard order and omits a shard with no rows, matching
        // `submit`'s sorted `by_shard` keys. It consumes the batch, so the parent
        // is freed before any shard is sent its part. The batch validated above,
        // so a refusal here is a partition bug.
        let by_shard = partition(batch, shard_count)
            .map_err(|e| LogWriteError::SegmentBuild(e.to_string()))?;
        if by_shard.is_empty() {
            return Ok(LogSubmitted {
                router: self,
                state: LogSubmittedState::Done(LogWriteReceipt::default()),
            });
        }

        // Global ingest byte budget (ADR-0069 decision 1), charged the sum of
        // `est_columnar_bytes` over the shard batches, the figure each shard
        // buffer adds to its `est_bytes` for its batch (ADR-5200 decision 1).
        let charge = match held {
            Some(charge) => charge,
            None => {
                let estimate = piece_bytes(&by_shard).fold(0u64, u64::saturating_add);
                self.budget
                    .try_charge(estimate)
                    .map_err(|_| LogWriteError::BufferBudgetExceeded)?
            }
        };
        let shard_ids: Vec<u32> = by_shard.iter().map(|(shard, _)| *shard).collect();
        self.refuse_dead_or_capped(&set, &shard_ids)?;
        // As in `submit`. The same weights divide a caller's charge, whatever
        // its amount.
        let mut charges = ShardCharges::new(self.config.budget_refund, charge, || {
            piece_bytes(&by_shard).collect()
        });

        let mut ack_shards = Vec::with_capacity(by_shard.len());
        let mut ack_rxs = Vec::with_capacity(by_shard.len());
        for (shard, shard_batch) in by_shard {
            let unwritten = (mode == WriteMode::Buffered).then(|| {
                self.metrics
                    .acked_rows()
                    .raise_unwritten(shard_batch.num_rows as u64)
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
            let msg = LogShardMsg::WriteColumnar {
                tenant: tenant.clone(),
                batch: Box::new(shard_batch),
                ack,
                charge: charges.take_next(),
                arrival,
            };
            if set[shard as usize].tx.send(msg).await.is_err() {
                // The actor task is gone; count the death once and surface the
                // typed error rather than acking as if the batch landed.
                self.mark_shard_dead(&set[shard as usize]);
                return Err(LogWriteError::ShardUnavailable);
            }
            if let Some(unwritten) = unwritten {
                unwritten.enqueued();
            }
            // Enqueue-time, exactly as the row path above (issue #865). The
            // bulk loader drives this path (ADR-0109), so omitting it here would
            // leave the queue-depth figure blank for the one workload the
            // measurement exists for.
            self.metrics.record_shard_enqueued(shard);
        }

        if mode == WriteMode::Buffered {
            return Ok(LogSubmitted {
                router: self,
                state: LogSubmittedState::Done(LogWriteReceipt::default()),
            });
        }

        Ok(LogSubmitted {
            router: self,
            state: LogSubmittedState::Pending {
                set,
                ack_shards,
                ack_rxs,
                ack_deadline,
                submitted_ns,
                tenant_hash,
                _permit: permit,
            },
        })
    }

    /// The shard count a write for `tenant` would route at now, read from the
    /// cached route view without stamping it or building a shard set
    /// ([`GenerationSwitch::peek_count`]); `None` when the view is missing or
    /// older than the refresh interval, where a submit re-reads it. A caller
    /// splits its pieces by this count and passes it to
    /// [`Self::submit_pieces`], which checks it again.
    pub fn peek_shard_count(&self, tenant: TenantHash) -> Option<u32> {
        self.switch.peek_count(tenant, self.clock.now_ns())
    }

    /// Submits one tenant's columnar pieces, already split by shard for
    /// `shard_count` shards (ADR-5213 decision 4): `pieces` holds at most one
    /// piece per shard index, each holding only rows whose stream routes to
    /// that index. Nothing is re-partitioned.
    ///
    /// The sequence is [`Self::submit_columnar`]'s, with three differences. A
    /// strict write keeps the `pending_ack` permit its caller took at the
    /// request head and takes no second one, as [`Self::submit_admitted`]
    /// does; given `None` it takes one. The byte budget is charged before the
    /// route view is read, where [`Self::submit_columnar`] charges after its
    /// route view, floor and compat checks and its partition. And once the
    /// byte budget is charged
    /// and the tenant's route view resolved, `shard_count` is checked against
    /// that view: on a mismatch the charge is refunded and the pieces and the
    /// permit come back unsent in [`SubmitPiecesError::ShardCountMismatch`],
    /// so the caller can take the row path with them.
    ///
    /// Each piece is validated in full at submit with
    /// [`ColumnarLogBatch::validate`], as [`Self::submit_columnar`] validates
    /// its batch, so a piece the writer would refuse at flush never reaches a
    /// shard's buffer beside other writes. A piece that fails, a shard index at
    /// or past `shard_count`, a repeated index, or a stream routed to another
    /// index refuses the whole write with [`LogWriteError::SegmentBuild`]
    /// before anything is charged.
    pub async fn submit_pieces(
        &self,
        tenant: ravel_types::TenantId,
        shard_count: u32,
        pieces: Vec<(u32, ColumnarLogBatch)>,
        mode: WriteMode,
        ack_deadline: Duration,
        pending_ack: Option<PendingAckPermit>,
    ) -> Result<LogSubmitted<'_>, SubmitPiecesError> {
        let submitted_ns = self.clock.now_ns();
        check_pieces(&pieces, shard_count).map_err(SubmitPiecesError::Refused)?;
        let mut pieces: Vec<(u32, ColumnarLogBatch)> =
            pieces.into_iter().filter(|(_, p)| !p.is_empty()).collect();
        if pieces.is_empty() {
            return Ok(LogSubmitted {
                router: self,
                state: LogSubmittedState::Done(LogWriteReceipt::default()),
            });
        }
        pieces.sort_unstable_by_key(|(shard, _)| *shard);

        let permit = match mode {
            WriteMode::Strict | WriteMode::StrictArrival => Some(match pending_ack {
                Some(permit) => permit,
                None => self
                    .pending_ack_budget
                    .try_acquire()
                    .ok_or(SubmitPiecesError::Refused(
                        LogWriteError::PendingAckLimitReached,
                    ))?,
            }),
            WriteMode::Buffered => pending_ack,
        };

        #[cfg(feature = "stage-timing")]
        let admit_start = std::time::Instant::now();
        let estimate = piece_bytes(&pieces).fold(0u64, u64::saturating_add);
        let charge = self
            .budget
            .try_charge(estimate)
            .map_err(|_| SubmitPiecesError::Refused(LogWriteError::BufferBudgetExceeded))?;
        #[cfg(feature = "stage-timing")]
        self.stage_timings
            .record(LogStage::Admit, admit_start.elapsed());

        #[cfg(feature = "stage-timing")]
        let route_start = std::time::Instant::now();
        let tenant_hash = tenant.hash();
        let set = self
            .active_set(tenant_hash, self.clock.now_ns())
            .await
            .map_err(SubmitPiecesError::Refused)?;
        let routed = set.len() as u32;
        if routed != shard_count {
            drop(charge);
            return Err(SubmitPiecesError::ShardCountMismatch(PiecesReturned {
                routed_shard_count: routed,
                pieces,
                pending_ack: permit,
            }));
        }
        // A buffered write holds no permit past this point.
        let permit = if mode == WriteMode::Buffered {
            None
        } else {
            permit
        };
        self.admit_floor(tenant_hash)
            .map_err(SubmitPiecesError::Refused)?;
        self.admit_compat(tenant_hash)
            .map_err(SubmitPiecesError::Refused)?;
        let shard_ids: Vec<u32> = pieces.iter().map(|(shard, _)| *shard).collect();
        self.refuse_dead_or_capped(&set, &shard_ids)
            .map_err(SubmitPiecesError::Refused)?;
        let mut charges = ShardCharges::new(self.config.budget_refund, charge, || {
            piece_bytes(&pieces).collect()
        });

        let mut ack_shards = Vec::with_capacity(pieces.len());
        let mut ack_rxs = Vec::with_capacity(pieces.len());
        for (shard, piece) in pieces {
            let unwritten = (mode == WriteMode::Buffered).then(|| {
                self.metrics
                    .acked_rows()
                    .raise_unwritten(piece.num_rows as u64)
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
            let msg = LogShardMsg::WriteColumnar {
                tenant: tenant.clone(),
                batch: Box::new(piece),
                ack,
                charge: charges.take_next(),
                arrival,
            };
            if set[shard as usize].tx.send(msg).await.is_err() {
                self.mark_shard_dead(&set[shard as usize]);
                return Err(SubmitPiecesError::Refused(LogWriteError::ShardUnavailable));
            }
            if let Some(unwritten) = unwritten {
                unwritten.enqueued();
            }
            self.metrics.record_shard_enqueued(shard);
        }
        #[cfg(feature = "stage-timing")]
        self.stage_timings
            .record(LogStage::Route, route_start.elapsed());

        if mode == WriteMode::Buffered {
            return Ok(LogSubmitted {
                router: self,
                state: LogSubmittedState::Done(LogWriteReceipt::default()),
            });
        }

        Ok(LogSubmitted {
            router: self,
            state: LogSubmittedState::Pending {
                set,
                ack_shards,
                ack_rxs,
                ack_deadline,
                submitted_ns,
                tenant_hash,
                _permit: permit,
            },
        })
    }

    /// Refuses the whole write, before any shard is sent anything, when one of
    /// `shards` is dead or has a flush deferred for the whole flush deferral
    /// cap (ADR-1642 deferral cap amendment). Like every refusal of a
    /// buffered-mode write, the cap check comes before enqueue, where that
    /// write is acknowledged. A
    /// dead shard is checked first, so a deferral its actor published before
    /// dying cannot hide the death from `ready`.
    fn refuse_dead_or_capped(
        &self,
        set: &[LogShardHandle],
        shards: &[u32],
    ) -> Result<(), LogWriteError> {
        for &shard in shards {
            let handle = &set[shard as usize];
            if handle.dead.load(Ordering::Relaxed) || handle.tx.is_closed() {
                self.mark_shard_dead(handle);
                return Err(LogWriteError::ShardUnavailable);
            }
        }
        let now_ns = self.clock.now_ns();
        match shards
            .iter()
            .find(|&&shard| set[shard as usize].cap_flag.reached(now_ns))
        {
            Some(&capped) => {
                self.metrics.record_deferral_cap_refused();
                set[capped as usize]
                    .cap_flag
                    .note_refusal(ravel_types::Signal::Logs, capped);
                Err(LogWriteError::DeferralCapReached)
            }
            None => Ok(()),
        }
    }

    /// As [`crate::IngestRouter`]'s `queue_shutdown`.
    #[cfg(test)]
    pub(crate) fn queue_shutdown(&self, shard: usize) {
        let tx = &self.switch.all_sets()[0][shard].tx;
        let (done, _) = oneshot::channel();
        let mut msg = LogShardMsg::Shutdown { done };
        while tx.try_send(msg).is_ok() {
            let (done, _) = oneshot::channel();
            msg = LogShardMsg::FlushNow { done };
        }
    }

    /// Records the first observation of a shard actor's death, deduped so a
    /// permanently dead shard is counted once no matter how many later writes
    /// route to it.
    fn mark_shard_dead(&self, handle: &LogShardHandle) {
        if !handle.dead.swap(true, Ordering::Relaxed) {
            self.metrics.record_shard_death();
            // The first death condemns a log shard (docs/ingest.md, Log pipeline).
            self.metrics.record_shard_condemned();
        }
    }

    /// Forces every shard to flush all buffered tenants now, for tests and
    /// graceful shutdown paths that need durability without waiting on
    /// `max_flush_delay`. Repeats while a pass handed records back, as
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
                    .send(LogShardMsg::FlushNow { done: tx })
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

    /// Flushes every live generation's log shard actors so a retiring
    /// generation's buffers drain too (ADR-0052 section 2). The detached actor
    /// tasks end on their own after the drain; the `done` acknowledgement fires
    /// after the flush, so durability holds without joining them. Sets drain
    /// largest first, each finished before the next is signalled, so records a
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
                let _ = shard.tx.send(LogShardMsg::Shutdown { done: tx }).await;
                dones.push(rx);
            }
            for rx in dones {
                let _ = rx.await;
            }
        }
    }
}

/// Pieces [`LogIngestRouter::submit_pieces`] handed back unsent because they
/// were split for another shard count than the route view gave at submit.
/// Its byte charge was refunded before it returned.
#[derive(Debug)]
pub struct PiecesReturned {
    /// The shard count the tenant's route view gave at submit.
    pub routed_shard_count: u32,
    /// The pieces as submitted, empty ones left out, in ascending shard order.
    pub pieces: Vec<(u32, ColumnarLogBatch)>,
    /// The permit the caller passed in, or the one a strict submit took when
    /// it was passed none.
    pub pending_ack: Option<PendingAckPermit>,
}

/// Why [`LogIngestRouter::submit_pieces`] sent nothing.
#[derive(Debug)]
pub enum SubmitPiecesError {
    /// The pieces were split for a shard count the route view no longer
    /// gives; the caller may write the same records through the row path.
    ShardCountMismatch(PiecesReturned),
    /// Refused as [`LogIngestRouter::submit_columnar`] refuses a write.
    Refused(LogWriteError),
}

/// Each piece's [`est_columnar_bytes`], the figure the byte budget charges it.
fn piece_bytes(pieces: &[(u32, ColumnarLogBatch)]) -> impl Iterator<Item = u64> {
    pieces
        .iter()
        .map(|(_, piece)| est_columnar_bytes(piece) as u64)
}

/// [`LogIngestRouter::submit_pieces`]'s input checks: each piece's full
/// [`ColumnarLogBatch::validate`], and its shard index below `shard_count`,
/// unique, and the one every stream in the piece routes to. Linear in the
/// pieces' rows, cell bytes and streams.
fn check_pieces(pieces: &[(u32, ColumnarLogBatch)], shard_count: u32) -> Result<(), LogWriteError> {
    let mut seen = std::collections::HashSet::with_capacity(pieces.len());
    for (shard, piece) in pieces {
        if *shard >= shard_count || !seen.insert(*shard) {
            return Err(LogWriteError::SegmentBuild(format!(
                "piece for shard {shard} is out of range for {shard_count} shards or repeats \
                 an earlier piece's shard"
            )));
        }
        piece
            .validate()
            .map_err(|e| LogWriteError::SegmentBuild(e.to_string()))?;
        if let Some(id) = piece
            .stream_ids
            .iter()
            .find(|id| shard_for_log(id, shard_count) != *shard)
        {
            return Err(LogWriteError::SegmentBuild(format!(
                "piece for shard {shard} holds stream {}, which routes to shard {} of {shard_count}",
                id.to_hex(),
                shard_for_log(id, shard_count),
            )));
        }
    }
    Ok(())
}

/// Partitions a [`ColumnarLogBatch`] into per-shard sub-batches by
/// `shard_for_log` over each row's stream id (ADR-0109 decision 4), the
/// columnar analogue of [`LogIngestRouter::write`]'s `by_shard` grouping.
///
/// Each returned sub-batch is exactly what `ColumnarLogBatch::from_records`
/// would build from that shard's rows taken in row order: dynamic columns keep
/// the parent's `(name, type)`-sorted order and any the subset leaves all-absent
/// are dropped (`from_records` over the subset would never have created them),
/// and the stream directory is rebuilt id-ascending with dense refs. That
/// equivalence is what makes each per-shard object byte-identical to the row
/// path's, whose per-shard record vector this reproduces (the writer-level proof
/// is #602). Returns ascending-shard order; a shard with no rows is omitted,
/// exactly as the row path omits it.
///
/// The parent is consumed column by column and freed column by column, each
/// column once its rows are dealt (#2624). Residual attribute lists and stream
/// blobs move into their shard's sub-batch. Dynamic cells are copied by row
/// ([`DynCells::push_from`]: string and byte cells are copied, a nested
/// `List`/`Map` original is cloned), as are the severity text, body, and trace
/// and span id bytes. Each column's per-shard buffers coexist with the
/// parent's while it is dealt.
///
/// The parent's column dictionaries (`dyn_col_dicts`) are dropped: every
/// sub-batch has an empty `dyn_col_dicts` and the writer takes its plain
/// per-cell path. Carrying them would copy each distinct value into every
/// shard that uses it (#2624).
///
/// The batch must be one [`ColumnarLogBatch::validate`] accepts. A per-row
/// column whose length disagrees with the row count returns
/// [`LogSegError::MalformedColumnarBatch`] rather than being truncated, as
/// does a column whose cell count disagrees with its present rows.
pub(crate) fn partition_columnar(
    batch: ColumnarLogBatch,
    shard_count: u32,
) -> Result<Vec<(u32, ColumnarLogBatch)>, LogSegError> {
    let rows = batch.stream_refs.len();
    let streams = batch.stream_ids.len();
    rows_agree("stream_attrs", batch.stream_attrs.len(), streams)?;
    if let Some(&r) = batch.stream_refs.iter().find(|&&r| r as usize >= streams) {
        return Err(LogSegError::MalformedColumnarBatch(format!(
            "partition: stream ref {r} out of range for {streams} streams"
        )));
    }
    rows_agree("severity_text", batch.severity_text.len(), rows)?;
    rows_agree("body", batch.body.len(), rows)?;
    for column in &batch.dyn_columns {
        rows_agree(&column.name, column.validity.len(), rows)?;
        rows_agree(
            &column.name,
            column.cells.len(),
            column.validity.count_present(),
        )?;
    }

    let ColumnarLogBatch {
        num_rows: _,
        ts_ns,
        observed_ts_ns,
        severity_num,
        flags,
        severity_text,
        body,
        trace_id,
        trace_id_validity,
        span_id,
        span_id_validity,
        stream_refs,
        stream_ids,
        mut stream_attrs,
        dyn_columns,
        dyn_col_dicts,
        residual_attrs,
    } = batch;
    drop(dyn_col_dicts);

    // The shards that receive rows, ascending, and each row's index into them.
    // A stream maps to one shard, so the shard is resolved once per stream.
    let mut referenced = vec![false; stream_ids.len()];
    for &r in &stream_refs {
        referenced[r as usize] = true;
    }
    let stream_shard: Vec<u32> = stream_ids
        .iter()
        .map(|id| shard_for_log(id, shard_count))
        .collect();
    let mut shards: Vec<u32> = stream_shard
        .iter()
        .zip(&referenced)
        .filter_map(|(&shard, &used)| used.then_some(shard))
        .collect();
    shards.sort_unstable();
    shards.dedup();
    let stream_part: Vec<usize> = stream_shard
        .iter()
        .map(|&shard| shards.partition_point(|&s| s < shard))
        .collect();
    let row_part: Vec<usize> = stream_refs
        .iter()
        .map(|&r| stream_part[r as usize])
        .collect();

    let mut rows_per_part = vec![0usize; shards.len()];
    for &p in &row_part {
        rows_per_part[p] += 1;
    }
    let mut out: Vec<ColumnarLogBatch> = rows_per_part
        .iter()
        .map(|&num_rows| ColumnarLogBatch {
            num_rows,
            stream_refs: Vec::with_capacity(num_rows),
            ..ColumnarLogBatch::new()
        })
        .collect();

    for (part, v) in out
        .iter_mut()
        .zip(deal_rows("ts_ns", ts_ns, &row_part, &rows_per_part)?)
    {
        part.ts_ns = v;
    }
    for (part, v) in out.iter_mut().zip(deal_rows(
        "observed_ts_ns",
        observed_ts_ns,
        &row_part,
        &rows_per_part,
    )?) {
        part.observed_ts_ns = v;
    }
    for (part, v) in out.iter_mut().zip(deal_rows(
        "severity_num",
        severity_num,
        &row_part,
        &rows_per_part,
    )?) {
        part.severity_num = v;
    }
    for (part, v) in out
        .iter_mut()
        .zip(deal_rows("flags", flags, &row_part, &rows_per_part)?)
    {
        part.flags = v;
    }
    for (part, v) in out.iter_mut().zip(deal_rows(
        "residual_attrs",
        residual_attrs,
        &row_part,
        &rows_per_part,
    )?) {
        part.residual_attrs = v;
    }
    for (part, v) in out
        .iter_mut()
        .zip(deal_var_bytes(&severity_text, &row_part, &rows_per_part)?)
    {
        part.severity_text = v;
    }
    drop(severity_text);
    for (part, v) in out
        .iter_mut()
        .zip(deal_var_bytes(&body, &row_part, &rows_per_part)?)
    {
        part.body = v;
    }
    drop(body);
    for (part, (ids, validity)) in out.iter_mut().zip(deal_fixed_width(
        "trace_id",
        trace_id,
        &trace_id_validity,
        16,
        &row_part,
        &rows_per_part,
    )?) {
        part.trace_id = ids;
        part.trace_id_validity = validity;
    }
    drop(trace_id_validity);
    for (part, (ids, validity)) in out.iter_mut().zip(deal_fixed_width(
        "span_id",
        span_id,
        &span_id_validity,
        8,
        &row_part,
        &rows_per_part,
    )?) {
        part.span_id = ids;
        part.span_id_validity = validity;
    }
    drop(span_id_validity);

    // Stream directory: walking the parent's refs ascending gives each shard its
    // streams id-ascending (the parent's `stream_ids` are id-ascending), as dense
    // child refs. Each stream belongs to exactly one shard, so its blob moves.
    let mut child_ref = vec![0u32; stream_ids.len()];
    for (r, &used) in referenced.iter().enumerate() {
        if !used {
            continue;
        }
        let part = &mut out[stream_part[r]];
        child_ref[r] = part.stream_ids.len() as u32;
        part.stream_ids.push(stream_ids[r]);
        part.stream_attrs.push(std::mem::take(&mut stream_attrs[r]));
    }
    drop(stream_attrs);
    for (&r, &p) in stream_refs.iter().zip(&row_part) {
        out[p].stream_refs.push(child_ref[r as usize]);
    }
    drop(stream_refs);

    // Dynamic columns: keep the parent's `(name, type)` order, dropping any
    // column a shard leaves all-absent.
    for column in dyn_columns {
        let DynColumn {
            name,
            field_type,
            cells,
            validity,
        } = column;
        let mut present = vec![0usize; shards.len()];
        let mut bytes = vec![0usize; shards.len()];
        let mut slot = 0usize;
        for (row, &p) in row_part.iter().enumerate() {
            if validity.get(row) {
                present[p] += 1;
                bytes[p] += cells.bytes_at(slot).map_or(0, <[u8]>::len);
                slot += 1;
            }
        }
        let mut part_cells: Vec<DynCells> = present
            .iter()
            .zip(&bytes)
            .map(|(&n, &b)| DynCells::with_capacity(field_type, n, b))
            .collect();
        let mut part_validity: Vec<Bitmap> = rows_per_part
            .iter()
            .map(|&n| Bitmap::with_capacity(n))
            .collect();
        let mut slot = 0usize;
        for (row, &p) in row_part.iter().enumerate() {
            match (validity.get(row), slot < cells.len()) {
                (true, true) => {
                    part_cells[p].push_from(&cells, slot)?;
                    part_validity[p].push(true);
                    slot += 1;
                }
                (true, false) => {
                    return Err(LogSegError::MalformedColumnarBatch(format!(
                        "partition: {name} row {row} is present past its {slot} cells"
                    )));
                }
                (false, _) => part_validity[p].push(false),
            }
        }
        drop(cells);
        for (p, (cells, validity)) in part_cells.into_iter().zip(part_validity).enumerate() {
            if cells.is_empty() {
                continue;
            }
            out[p].dyn_columns.push(DynColumn {
                name: name.clone(),
                field_type,
                cells,
                validity,
            });
        }
    }

    Ok(shards.into_iter().zip(out).collect())
}

/// Refuses a column whose length is not the `want` its batch implies.
fn rows_agree(column: &str, len: usize, want: usize) -> Result<(), LogSegError> {
    if len == want {
        return Ok(());
    }
    Err(LogSegError::MalformedColumnarBatch(format!(
        "partition: {column} has {len} entries, expected {want}"
    )))
}

/// Moves each row's value into its part's vector, in row order. `values` must
/// hold one entry per row.
fn deal_rows<T>(
    column: &str,
    values: Vec<T>,
    row_part: &[usize],
    rows_per_part: &[usize],
) -> Result<Vec<Vec<T>>, LogSegError> {
    rows_agree(column, values.len(), row_part.len())?;
    let mut parts: Vec<Vec<T>> = rows_per_part
        .iter()
        .map(|&n| Vec::with_capacity(n))
        .collect();
    for (value, &p) in values.into_iter().zip(row_part) {
        parts[p].push(value);
    }
    Ok(parts)
}

/// Copies each row's value into its part's buffer, in row order, each part
/// reserved for its rows' bytes. `values` must hold one value per row. A part
/// holds a subset of a validated parent's bytes, so its checked push cannot
/// refuse; a refusal is returned rather than wrapping the part's offsets.
fn deal_var_bytes(
    values: &VarBytes,
    row_part: &[usize],
    rows_per_part: &[usize],
) -> Result<Vec<VarBytes>, LogSegError> {
    let mut bytes = vec![0usize; rows_per_part.len()];
    for (row, &p) in row_part.iter().enumerate() {
        bytes[p] += values.get(row).len();
    }
    let mut parts: Vec<VarBytes> = rows_per_part
        .iter()
        .zip(&bytes)
        .map(|(&n, &b)| VarBytes::with_capacity(n, b))
        .collect();
    for (row, &p) in row_part.iter().enumerate() {
        parts[p].try_push(values.get(row))?;
    }
    Ok(parts)
}

/// Deals a packed fixed-width optional column (dense over present rows, with a
/// per-row presence bitmap) into one packed column and bitmap per part.
fn deal_fixed_width(
    column: &str,
    packed: Vec<u8>,
    validity: &Bitmap,
    width: usize,
    row_part: &[usize],
    rows_per_part: &[usize],
) -> Result<Vec<(Vec<u8>, Bitmap)>, LogSegError> {
    rows_agree(column, validity.len(), row_part.len())?;
    rows_agree(column, packed.len(), validity.count_present() * width)?;
    let mut present = vec![0usize; rows_per_part.len()];
    for (row, &p) in row_part.iter().enumerate() {
        if validity.get(row) {
            present[p] += 1;
        }
    }
    let mut out: Vec<(Vec<u8>, Bitmap)> = rows_per_part
        .iter()
        .zip(&present)
        .map(|(&rows, &n)| (Vec::with_capacity(n * width), Bitmap::with_capacity(rows)))
        .collect();
    let mut slot = 0usize;
    for (row, &p) in row_part.iter().enumerate() {
        let (ids, present) = &mut out[p];
        if validity.get(row) {
            ids.extend_from_slice(&packed[slot * width..slot * width + width]);
            present.push(true);
            slot += 1;
        } else {
            present.push(false);
        }
    }
    Ok(out)
}

#[cfg(test)]
pub(crate) use tests::{
    FixedClock, appended_pieces, assert_no_child_dictionaries, assert_parent_dictionaries,
    assert_same_objects, buffer_all, cloning_partition_reference_pre_2624, collect_objects,
    dictionary_writes, diverse_records, overlay,
};

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use ravel_logseg::StrColumnDict;
    use ravel_object_store::fault::{FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault};
    use ravel_object_store::memory::MemoryStore;
    use ravel_types::TenantHash;
    use ravel_types::logstream::AttrValue;

    use super::*;
    use crate::generation::STALE_VIEW_READ_WAIT;

    /// Nanoseconds per unix hour, matching `generation.rs`'s private constant
    /// of the same value (`activation_hour`'s unit).
    const NS_PER_HOUR: i64 = 3_600_000_000_000;

    fn tenant(byte: u8) -> TenantHash {
        TenantHash([byte; 16])
    }

    /// A store wrapped in [`FaultStore`] whose every `get` (the provisioning
    /// re-read `active_set` issues on a stale cache) returns a transient error,
    /// modeling sustained store latency/unreachability rather than a one-off
    /// blip: the re-read never completes for as long as the fault is active.
    fn always_failing_get_store() -> Arc<dyn ObjectStoreBackend> {
        let plan = FaultPlan::empty().with_rule(
            Rule::new(
                Op::Get,
                ScriptedFault::Transient("simulated sustained store latency".into()),
            )
            .with_occurrence(Occurrence::Always),
        );
        Arc::new(FaultStore::new(MemoryStore::new(), plan))
    }

    fn test_router(store: Arc<dyn ObjectStoreBackend>) -> LogIngestRouter {
        LogIngestRouter::new(
            IngestConfig {
                shard_count: 4,
                ..IngestConfig::default()
            },
            store,
            Arc::new(crate::clock::SystemClock),
            Arc::new(crate::pending_ack::PendingAckBudget::new(0)),
        )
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
        let t = tenant(7);
        let key = ravel_catalog::provisioning_key(&t, ravel_types::Signal::Logs);
        let store = crate::read_backoff::failing_then_passing_get_store(&key, 2);
        let router = test_router(store.clone());
        let t0 = 10 * NS_PER_HOUR;

        for _ in 0..K {
            assert!(matches!(
                router.active_set(t, t0).await,
                Err(LogWriteError::StaleProvisioningView)
            ));
            assert_eq!(store.sequence_progress(0), 1, "one GET in the first window");
        }
        assert_eq!(store.sequence_progress(0), 1, "one GET in the first window");
        assert!(matches!(
            router.active_set(t, t0 + NS_PER_SEC - 1).await,
            Err(LogWriteError::StaleProvisioningView)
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
                Err(LogWriteError::StaleProvisioningView)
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
        let snapshot = router.metrics.snapshot();
        assert_eq!(
            snapshot.provisioning_read_failures_store, 2,
            "one per failed GET, not per refused write"
        );
        assert_eq!(snapshot.provisioning_read_failures_decode, 0);
        assert_eq!(snapshot.stale_provisioning_flushes, 2 * K + 1);
    }

    /// Under sustained store latency, a router whose cached
    /// view has gone stale by `C` keeps routing every flush inside the bounded
    /// grace window rather than failing all of them closed, and still fails
    /// closed once the horizon is crossed.
    ///
    /// The flipped line: before this fix, `active_set`'s `Err(_)` arm on a
    /// failed re-read went straight to `record_stale_provisioning_flush` +
    /// `Err(LogWriteError::StaleProvisioningView)`, with no `try_grace_extend`
    /// call in between. Under this test's `always_failing_get_store` (every
    /// re-read fails, modeling sustained latency), that pre-fix arm means every
    /// single one of the three `active_set` calls below -- at t0+C, well within
    /// the grace horizon, and past it -- would return `Err`: a total ingest
    /// outage for this tenant for as long as the store stays slow, exactly the
    /// sustained-latency finding. This test proves the fix: the first two calls succeed
    /// (degraded, metered), and only the third -- past the horizon, where an
    /// unseen generation change becomes possible -- fails closed.
    #[tokio::test]
    async fn nf2_grace_window_survives_sustained_store_latency_then_fails_closed() {
        let store = always_failing_get_store();
        let router = test_router(Arc::clone(&store));
        let t = tenant(9);
        let c = router.switch.refresh_interval_ns();

        // Seed a fresh cached view the ordinary way (no fault on this refresh;
        // the refresh call itself never touches the store).
        let t0 = 10 * NS_PER_HOUR;
        router.refresh_generations(t, vec![], t0);

        // Just past C: the cache is stale, the re-read fails (sustained
        // latency), but the grace horizon (t0 + min_lead_hours(C) = hour 12 for
        // the default C) has not been reached. Routes on the last-known-good
        // view instead of failing closed.
        let past_c_ns = t0 + c + 1;
        let set = router
            .active_set(t, past_c_ns)
            .await
            .expect("within the grace horizon, routes on the last-known-good view");
        assert_eq!(set.len(), 4);
        assert_eq!(
            router.metrics.snapshot().grace_extended_stale_flushes,
            1,
            "the degraded-routing counter fires exactly once so far"
        );

        // Still well within the horizon (hour 11 < hour 12): another flush,
        // still degraded rather than failed.
        let still_within_horizon_ns = 11 * NS_PER_HOUR;
        router
            .active_set(t, still_within_horizon_ns)
            .await
            .expect("still within the grace horizon");
        assert_eq!(router.metrics.snapshot().grace_extended_stale_flushes, 2);
        assert_eq!(
            router.metrics.snapshot().stale_provisioning_flushes,
            0,
            "no flush has failed closed yet"
        );

        // Past the horizon (hour 12): an unseen generation change becomes
        // possible, so this must fail closed exactly as the pre-fix behavior
        // did for every call in this test.
        let horizon_crossed_ns = 12 * NS_PER_HOUR;
        match router.active_set(t, horizon_crossed_ns).await {
            Err(LogWriteError::StaleProvisioningView) => {}
            Ok(_) => panic!("past the grace horizon, must fail closed, not route"),
            Err(other) => panic!("past the grace horizon, wrong error: {other:?}"),
        }
        assert_eq!(
            router.metrics.snapshot().stale_provisioning_flushes,
            1,
            "the fail-closed counter fires exactly once, only past the horizon"
        );
        assert_eq!(
            router.metrics.snapshot().grace_extended_stale_flushes,
            2,
            "the degraded counter does not move on the fail-closed call"
        );
    }

    /// Issue #4363: the grace window refuses a log write whose flush can open
    /// past the horizon, from `flush_trigger_age_bound_ns` before it on, and
    /// routes one a nanosecond earlier.
    #[tokio::test]
    async fn grace_routing_refuses_a_write_whose_flush_opens_past_the_horizon() {
        let router = test_router(always_failing_get_store());
        let t = tenant(10);
        let t0 = 10 * NS_PER_HOUR;
        router.refresh_generations(t, vec![], t0);
        let lead = router.config.flush_trigger_age_bound_ns();
        let last_window = 12 * NS_PER_HOUR - lead;

        match router.active_set(t, last_window).await {
            Err(LogWriteError::StaleProvisioningView) => {}
            other => panic!(
                "a flush that can open past the horizon must be refused: {:?}",
                other.map(|set| set.len())
            ),
        }
        router
            .active_set(t, last_window - 1)
            .await
            .expect("a flush that opens inside the horizon routes on grace");
        let snapshot = router.metrics.snapshot();
        assert_eq!(snapshot.stale_provisioning_flushes, 1);
        assert_eq!(snapshot.grace_extended_stale_flushes, 1);
    }

    /// A clock whose reading a test sets.
    struct SetClock(std::sync::atomic::AtomicI64);
    impl Clock for SetClock {
        fn now_ns(&self) -> i64 {
            self.0.load(Ordering::SeqCst)
        }
    }

    /// A log router on a [`SetClock`], its store and gate, and one tenant.
    struct SilentRig {
        router: LogIngestRouter,
        store: Arc<FaultStore<MemoryStore>>,
        gate: ravel_object_store::fault::GateHandle,
        clock: Arc<SetClock>,
        tenant: ravel_types::TenantId,
    }

    /// When every [`SilentRig`] refreshed its cached view, on an hour boundary.
    const REFRESHED_NS: i64 = crate::config::MIN_PLAUSIBLE_INGEST_CLOCK_NS + 10 * NS_PER_HOUR;

    impl SilentRig {
        /// A tenant with no cached view, at [`REFRESHED_NS`], whose provisioning
        /// GETs are held and, once released, fail the first `faults` times.
        fn new(faults: usize) -> Self {
            let tenant = ravel_types::TenantId::new("acme");
            let key = ravel_catalog::provisioning_key(&tenant.hash(), ravel_types::Signal::Logs);
            let (store, gate) = crate::read_backoff::silent_get_store(&key, faults);
            let clock = Arc::new(SetClock(std::sync::atomic::AtomicI64::new(REFRESHED_NS)));
            let router = LogIngestRouter::new(
                IngestConfig {
                    shard_count: 4,
                    ..IngestConfig::default()
                },
                store.clone(),
                clock.clone(),
                Arc::new(PendingAckBudget::new(0)),
            );
            SilentRig {
                router,
                store,
                gate,
                clock,
                tenant,
            }
        }

        /// A view refreshed at [`REFRESHED_NS`] is cached, and `now_ns` is now.
        fn with_view(self, now_ns: i64) -> Self {
            self.router
                .refresh_generations(self.tenant.hash(), vec![], REFRESHED_NS);
            self.set_now(now_ns);
            self
        }

        /// A cached view older than the refresh interval, inside its horizon.
        fn stale(faults: usize) -> Self {
            Self::new(faults).with_view(REFRESHED_NS + DEFAULT_REFRESH_INTERVAL_NS + 1)
        }

        fn set_now(&self, now_ns: i64) {
            self.clock.0.store(now_ns, Ordering::SeqCst);
        }

        async fn write(&self) -> Result<LogWriteReceipt, LogWriteError> {
            self.router
                .write(
                    self.tenant.clone(),
                    vec![silent_store_record()],
                    WriteMode::Buffered,
                    Duration::from_secs(1),
                )
                .await
        }

        /// [`Self::write`], which must end while the GET is unanswered, and
        /// the paused time it took.
        async fn timed_write(&self) -> (Result<LogWriteReceipt, LogWriteError>, Duration) {
            let start = tokio::time::Instant::now();
            let result = tokio::time::timeout(100 * STALE_VIEW_READ_WAIT, self.write())
                .await
                .expect("the unanswered GET held the write");
            (result, start.elapsed())
        }

        /// Provisioning GETs issued: those held and those released.
        fn gets_issued(&self) -> u64 {
            self.gate.held_count() as u64 + self.store.sequence_progress(0)
        }

        fn release_the_get(&self) {
            let held = self.gate.held();
            assert_eq!(held.len(), 1, "one provisioning GET in flight");
            assert!(self.gate.release(held[0]));
        }

        /// Records the shard actors took, once they have emptied their
        /// mailboxes.
        async fn buffered_records(&self) -> u64 {
            tokio::time::sleep(Duration::from_millis(1)).await;
            self.router.metrics_snapshot().buffered_records_total
        }

        /// Writes `(routed on grace, refused)`.
        fn counted(&self) -> (u64, u64) {
            let snapshot = self.router.metrics_snapshot();
            (
                snapshot.grace_extended_stale_flushes,
                snapshot.stale_provisioning_flushes,
            )
        }
    }

    fn silent_store_record() -> NormalizedLogRecord {
        let res = vec![("host".to_string(), AttrValue::Str("h0".to_string()))];
        NormalizedLogRecord {
            stream_id: ravel_types::logstream::log_stream_id(&res, "scope", "", &[]),
            stream_attrs: stream_attrs_bytes(&res, "scope", "", &[]).into(),
            ts_ns: REFRESHED_NS,
            observed_ts_ns: REFRESHED_NS,
            severity_num: 9,
            severity_text: String::new(),
            body: "b".to_string(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: Vec::new(),
        }
    }

    /// Issue #5817: a provisioning GET that gets no answer delays a write on a
    /// stale view inside its grace window by [`STALE_VIEW_READ_WAIT`] and no
    /// more, and the write is counted once as grace-extended. A write that
    /// joins the read part way through waits only for what is left of the
    /// bound, and one that joins it after the bound does not wait. None of them
    /// issues a second GET.
    #[tokio::test(start_paused = true)]
    async fn a_silent_provisioning_read_does_not_hold_a_write_inside_the_grace_window() {
        const PART: Duration = Duration::from_millis(100);
        let rig = SilentRig::stale(0);
        let late = async {
            tokio::time::sleep(PART).await;
            rig.timed_write().await
        };
        let ((first, first_took), (joined, joined_took)) = tokio::join!(rig.timed_write(), late);
        first.expect("inside the grace window the write is acknowledged");
        joined.expect("inside the grace window the write is acknowledged");
        assert_eq!(first_took, STALE_VIEW_READ_WAIT);
        assert_eq!(joined_took, STALE_VIEW_READ_WAIT - PART);
        assert_eq!(rig.gate.held_count(), 1, "the GET is still unanswered");
        assert_eq!(rig.gets_issued(), 1);
        assert_eq!(rig.counted(), (2, 0));

        tokio::time::sleep(PART).await;
        let (after, took) = rig.timed_write().await;
        after.expect("inside the grace window the write is acknowledged");
        assert_eq!(took, Duration::ZERO, "the read is already past the bound");
        assert_eq!(rig.gets_issued(), 1, "it joined the read in flight");
        assert_eq!(rig.counted(), (3, 0));
        assert_eq!(rig.buffered_records().await, 3);
    }

    /// With no view it may route on, a write waits for the silent GET, here for
    /// ten times the bound, and is refused only once that GET has failed.
    async fn waits_for_the_read_and_is_refused(rig: SilentRig) {
        let mut write = Box::pin(rig.write());
        let waited = tokio::time::timeout(10 * STALE_VIEW_READ_WAIT, write.as_mut()).await;
        assert!(waited.is_err(), "routed or refused while the read runs");
        assert_eq!(rig.gets_issued(), 1);
        assert_eq!(rig.counted(), (0, 0));
        rig.release_the_get();
        assert!(matches!(
            write.await,
            Err(LogWriteError::StaleProvisioningView)
        ));
        assert_eq!(rig.gets_issued(), 1);
        assert_eq!(
            rig.store
                .fault_count(Op::Get, ravel_object_store::fault::FaultKind::Transient),
            1
        );
        assert_eq!(rig.counted(), (0, 1));
        assert_eq!(rig.buffered_records().await, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn past_the_horizon_a_write_waits_for_a_silent_provisioning_read() {
        let rig = SilentRig::new(16).with_view(REFRESHED_NS + 2 * NS_PER_HOUR);
        waits_for_the_read_and_is_refused(rig).await;
    }

    #[tokio::test(start_paused = true)]
    async fn with_no_cached_view_a_write_waits_for_a_silent_provisioning_read() {
        waits_for_the_read_and_is_refused(SilentRig::new(16)).await;
    }

    /// A read that ends more than the refresh interval after it was issued
    /// installs a view that is already stale. The write that waited for it
    /// routes on it by the grace rule, or is refused once that view is past its
    /// horizon too, and starts no second read in either case.
    #[tokio::test(start_paused = true)]
    async fn a_read_that_outlives_the_refresh_interval_is_not_repeated() {
        for (read_took_ns, routed) in [
            (DEFAULT_REFRESH_INTERVAL_NS + 1, true),
            (2 * NS_PER_HOUR, false),
        ] {
            let rig = SilentRig::new(0);
            let mut write = Box::pin(rig.write());
            let waited = tokio::time::timeout(2 * STALE_VIEW_READ_WAIT, write.as_mut()).await;
            assert!(waited.is_err(), "there is no view to route on yet");
            rig.set_now(REFRESHED_NS + read_took_ns);
            rig.release_the_get();
            assert_eq!(write.await.is_ok(), routed, "{read_took_ns}");
            assert_eq!(rig.gets_issued(), 1);
            assert_eq!(rig.counted(), if routed { (1, 0) } else { (0, 1) });
        }
    }

    /// With a store that answers, the first write after the refresh interval
    /// waits for the re-read and routes on the generation it finds, not on the
    /// cached one, and is not counted as grace-extended.
    #[tokio::test(start_paused = true)]
    async fn with_a_healthy_store_a_stale_view_routes_on_the_new_generation() {
        const ANSWERED_AFTER: Duration = Duration::from_millis(249);
        let rig = SilentRig::stale(0);
        let hour = u32::try_from(REFRESHED_NS / NS_PER_HOUR).expect("hour");
        ravel_catalog::validate_or_adopt(
            rig.store.inner(),
            &rig.tenant.hash(),
            ravel_types::Signal::Logs,
            4,
            1,
            ravel_catalog::AbsentPolicy::CreateFromConfig,
        )
        .await
        .expect("provision");
        ravel_catalog::append_generation(
            rig.store.inner(),
            &rig.tenant.hash(),
            ravel_types::Signal::Logs,
            8,
            hour,
            REFRESHED_NS - 2 * NS_PER_HOUR,
        )
        .await
        .expect("append generation 1");

        let answer = async {
            tokio::time::sleep(ANSWERED_AFTER).await;
            rig.release_the_get();
        };
        let ((written, took), ()) = tokio::join!(rig.timed_write(), answer);
        written.expect("routed");
        assert_eq!(took, ANSWERED_AFTER);
        assert_eq!(rig.router.peek_shard_count(rig.tenant.hash()), Some(8));
        let shard = shard_for_log(&silent_store_record().stream_id, 8);
        assert_ne!(shard, shard_for_log(&silent_store_record().stream_id, 4));
        let enqueued: Vec<(u32, u64)> = rig
            .router
            .metrics()
            .shard_skew_by_shard()
            .into_iter()
            .map(|(shard, stats)| (shard, stats.messages_enqueued))
            .filter(|(_, messages)| *messages > 0)
            .collect();
        assert_eq!(enqueued, vec![(shard, 1)]);
        assert_eq!(rig.counted(), (0, 0));
        assert_eq!(rig.gets_issued(), 1);
    }

    /// 32 writes that find the view stale at once share one GET, whether it is
    /// answered or not.
    #[tokio::test(start_paused = true)]
    async fn concurrent_writes_on_a_stale_view_issue_one_provisioning_get() {
        const WRITES: usize = 32;
        for answered in [false, true] {
            let rig = SilentRig::stale(0);
            let answer = async {
                tokio::time::sleep(Duration::from_millis(1)).await;
                assert_eq!(rig.gate.held_count(), 1, "GETs in flight");
                if answered {
                    rig.release_the_get();
                }
            };
            let writes = futures::future::join_all((0..WRITES).map(|_| rig.timed_write()));
            let (written, ()) = tokio::join!(writes, answer);
            assert!(
                written.iter().all(|(result, _)| result.is_ok()),
                "{written:?}"
            );
            assert_eq!(rig.gets_issued(), 1);
            let on_grace = if answered { 0 } else { WRITES as u64 };
            assert_eq!(rig.counted(), (on_grace, 0));
        }
    }

    /// The read belongs to the tenant, not to the write that started it: a
    /// client that goes away leaves it running, and the next write routes on
    /// the view it installed without a GET of its own.
    #[tokio::test(start_paused = true)]
    async fn a_dropped_write_does_not_cancel_the_provisioning_read() {
        let rig = SilentRig::stale(0);
        let gone = tokio::time::timeout(Duration::from_millis(1), rig.write()).await;
        assert!(gone.is_err(), "the write was waiting when it was dropped");
        rig.release_the_get();
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(
            rig.router.peek_shard_count(rig.tenant.hash()).is_some(),
            "the read installed its view"
        );

        let (written, took) = rig.timed_write().await;
        written.expect("routed on the installed view");
        assert_eq!(took, Duration::ZERO);
        assert_eq!(rig.gets_issued(), 1);
        assert_eq!(rig.counted(), (0, 0));
    }

    /// Inside the read backoff window a write on a stale view issues no GET and
    /// does not wait: the grace rule decides at once.
    #[tokio::test(start_paused = true)]
    async fn a_write_inside_the_read_backoff_window_does_not_wait() {
        let rig = SilentRig::stale(16);
        let answer = async {
            tokio::time::sleep(Duration::from_millis(1)).await;
            rig.release_the_get();
        };
        let ((first, took), ()) = tokio::join!(rig.timed_write(), answer);
        first.expect("the failed read leaves the grace window");
        assert_eq!(
            took,
            Duration::from_millis(1),
            "it does not wait out the bound"
        );
        let (second, took) = rig.timed_write().await;
        second.expect("inside the grace window");
        assert_eq!(took, Duration::ZERO);
        assert_eq!(rig.gets_issued(), 1);
        assert_eq!(rig.counted(), (2, 0));
    }

    /// Issue #389 regression, driven through the real charge path
    /// (`LogIngestRouter::write` -> `try_charge` -> `IngestByteBudget`): a single
    /// attribute whose value is a `Map` of 8192 `("", Bool)` entries. Under the
    /// pre-fix `attr_value_len` the record charged only the 8192 one-byte Bool
    /// payloads (~8.25 KB), so a 100 KB process budget admitted it; the fix also
    /// charges each entry's `(String, AttrValue)` header, so the same record now
    /// charges ~459 KB and the budget refuses it before any shard is touched.
    ///
    /// A helper-only assertion on `attr_value_len` would prove the estimate grew
    /// but not that the budget's admission decision changed, so this asserts the
    /// `write` call itself is shed.
    #[tokio::test]
    async fn wide_nested_map_attribute_is_shed_by_the_budget_after_the_nesting_fix() {
        use ravel_otlp::logs_normalize::NormalizedLogRecord;
        use ravel_types::TenantId;
        use ravel_types::logstream::{AttrValue, LogStreamId};

        let entries: Vec<(String, AttrValue)> = (0..8192)
            .map(|_| (String::new(), AttrValue::Bool(false)))
            .collect();
        let rec = NormalizedLogRecord {
            stream_id: LogStreamId([0u8; 16]),
            stream_attrs: Vec::new().into(),
            ts_ns: 1_000,
            observed_ts_ns: 1_000,
            severity_num: 9,
            severity_text: String::new(),
            body: String::new(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: vec![("m".to_string(), AttrValue::Map(entries))],
        };

        // Magnitude: the fixed estimate is on the order of 459 KB, far above the
        // ~8.25 KB the old payload-only measure charged.
        let est = est_record_bytes(&rec);
        assert!(
            (400_000..=600_000).contains(&est),
            "nested-map estimate {est} is not on the ~459 KB order the fix charges"
        );

        // A budget bounded strictly between the old and new charge: admits the
        // record under the old measure, sheds it under the fix.
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Bounded(100_000));
        let router = test_router(Arc::new(MemoryStore::new())).with_budget(Arc::clone(&budget));

        let err = router
            .write(
                TenantId::new("acme"),
                vec![rec],
                WriteMode::Buffered,
                Duration::from_secs(1),
            )
            .await
            .expect_err("the fixed nesting estimate pushes the record past the 100 KB ceiling");
        assert!(
            matches!(err, LogWriteError::BufferBudgetExceeded),
            "the record must be shed at the byte budget, got {err:?}"
        );
        assert_eq!(
            budget.shed_total(),
            1,
            "the shed counter fires exactly once"
        );
        assert_eq!(
            budget.in_flight_bytes(),
            0,
            "a shed request charges nothing, so the gauge is untouched"
        );
    }

    /// A tenant whose cached view has genuinely changed `shard_count`
    /// (observed via a successful refresh, not grace-extension) routes at the
    /// new count immediately -- grace-extension is never on this router's path
    /// when the store is healthy, since `route_cached`/a successful re-read
    /// always wins first.
    #[tokio::test]
    async fn nf2_healthy_store_never_takes_the_grace_path() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let router = test_router(Arc::clone(&store));
        let t = tenant(10);
        let c = router.switch.refresh_interval_ns();

        let t0 = 10 * NS_PER_HOUR;
        router.refresh_generations(t, vec![], t0);

        // Past C, but the store is healthy: the re-read succeeds, so this
        // routes via the ordinary refresh path, not grace-extension.
        let set = router
            .active_set(t, t0 + c + 1)
            .await
            .expect("a healthy store's re-read succeeds");
        assert_eq!(set.len(), 4);
        assert_eq!(
            router.metrics.snapshot().grace_extended_stale_flushes,
            0,
            "no degraded routing when the store is healthy"
        );
    }

    // ---- ADR-0109 columnar write path ----

    use ravel_commit::rng::SeededRng;
    use ravel_logseg::{ColumnarLogBatch, LogRecord, stream_attrs_bytes};
    use ravel_object_store::{GetRange, list_all};
    use ravel_types::TenantId;
    use ravel_types::logstream::log_stream_id;

    /// A clock pinned to one instant: makes `epoch`, `flush_open_ns`, and every
    /// clock-derived flush-identity field deterministic and identical across two
    /// routers, which the byte-identity differential test requires. The tests
    /// that use it drive flushes through `flush_all`, never the age tick, so the
    /// real-timer default `sleep` is never depended on.
    pub(crate) struct FixedClock(pub(crate) i64);
    impl Clock for FixedClock {
        fn now_ns(&self) -> i64 {
            self.0
        }
    }

    pub(crate) fn overlay() -> Arc<IndexedFieldsOverlay> {
        Arc::new(IndexedFieldsOverlay::new(Arc::new(NoIndexedFields)))
    }

    /// Buffers every write without a size or age flush, so a single `flush_all`
    /// drives exactly one flush per shard (seq 0 on both routers).
    pub(crate) fn buffer_all() -> IngestConfig {
        IngestConfig {
            shard_count: 4,
            target_bytes: 64 * 1024 * 1024,
            max_flush_delay: Duration::from_secs(3600),
            max_flush_delay_idle: Duration::from_secs(3600),
            flush_tick: Duration::from_secs(3600),
            ..IngestConfig::default()
        }
    }

    fn to_logrecord(r: &NormalizedLogRecord) -> LogRecord {
        LogRecord {
            stream_id: r.stream_id,
            stream_attrs: r.stream_attrs.to_vec(),
            ts_ns: r.ts_ns,
            observed_ts_ns: r.observed_ts_ns,
            severity_num: r.severity_num,
            severity_text: r.severity_text.clone(),
            body: r.body.clone(),
            trace_id: r.trace_id,
            span_id: r.span_id,
            flags: r.flags,
            attrs: r.attrs.clone(),
        }
    }

    /// Records spread across streams (so across shards) and carrying the
    /// features that stress the two paths' agreement: multiple attribute types,
    /// a within-record duplicate `(name, type)` that folds into `residual_attrs`,
    /// a nested `Map` value that resolves to canonical bytes, and present/absent
    /// trace and span ids.
    pub(crate) fn diverse_records() -> Vec<NormalizedLogRecord> {
        let mut out = Vec::new();
        for i in 0..48u32 {
            let host = format!("h{i}");
            let res: Vec<(String, AttrValue)> = vec![
                (
                    "service.name".to_string(),
                    AttrValue::Str("api".to_string()),
                ),
                ("host".to_string(), AttrValue::Str(host)),
            ];
            let stream_id = log_stream_id(&res, "scope", "", &[]);
            let stream_attrs = stream_attrs_bytes(&res, "scope", "", &[]);
            let mut attrs: Vec<(String, AttrValue)> = vec![
                ("k_str".to_string(), AttrValue::Str(format!("v{i}"))),
                ("k_int".to_string(), AttrValue::I64(i as i64)),
                ("k_bool".to_string(), AttrValue::Bool(i % 2 == 0)),
            ];
            if i % 3 == 0 {
                attrs.push(("k_str".to_string(), AttrValue::Str("dup".to_string())));
            }
            if i % 5 == 0 {
                attrs.push((
                    "nested".to_string(),
                    AttrValue::Map(vec![("a".to_string(), AttrValue::Bool(true))]),
                ));
            }
            let trace_id = if i % 2 == 0 {
                Some([i as u8; 16])
            } else {
                None
            };
            let span_id = if i % 4 == 0 {
                Some([(i as u8).wrapping_add(1); 8])
            } else {
                None
            };
            out.push(NormalizedLogRecord {
                stream_id,
                stream_attrs: stream_attrs.into(),
                ts_ns: 1_000 + i as i64,
                observed_ts_ns: 1_000 + i as i64,
                severity_num: (i % 24) as u8,
                severity_text: "INFO".to_string(),
                body: format!("body {i}"),
                trace_id,
                span_id,
                flags: i,
                attrs,
            });
        }
        out
    }

    /// `records` as pieces for `shard_count` shards, in ascending shard order,
    /// each built cell by cell with [`ravel_logseg::ColumnarCellAppender`] as
    /// the direct OTLP walker builds them (ADR-5213 decision 1).
    pub(crate) fn appended_pieces(
        records: &[NormalizedLogRecord],
        shard_count: u32,
    ) -> Vec<(u32, ColumnarLogBatch)> {
        use ravel_logseg::{CellValue, ColumnarCellAppender, RecordFields};
        let mut by_shard: std::collections::BTreeMap<u32, ColumnarCellAppender> =
            std::collections::BTreeMap::new();
        for r in records {
            let app = by_shard
                .entry(shard_for_log(&r.stream_id, shard_count))
                .or_insert_with(|| ColumnarCellAppender::new(usize::MAX));
            app.start_stream(r.stream_id, &r.stream_attrs)
                .expect("start stream");
            app.begin_record().expect("begin record");
            for (name, value) in &r.attrs {
                app.attr(name, CellValue::from(value)).expect("append cell");
            }
            app.end_record(&RecordFields {
                ts_ns: r.ts_ns,
                observed_ts_ns: r.observed_ts_ns,
                severity_num: r.severity_num,
                flags: r.flags,
                severity_text: &r.severity_text,
                body: &r.body,
                trace_id: r.trace_id,
                span_id: r.span_id,
            })
            .expect("end record");
        }
        by_shard
            .into_iter()
            .map(|(shard, app)| (shard, app.finish().expect("finish piece")))
            .collect()
    }

    pub(crate) async fn collect_objects(store: &dyn ObjectStoreBackend) -> Vec<(String, Vec<u8>)> {
        let mut metas = list_all(store, "").await.expect("list all objects");
        metas.sort_by(|a, b| a.key.cmp(&b.key));
        let mut out = Vec::with_capacity(metas.len());
        for meta in metas {
            let bytes = store
                .get(&meta.key, GetRange::Full)
                .await
                .expect("get object")
                .data;
            out.push((meta.key, bytes.to_vec()));
        }
        out
    }

    /// The acceptance anchor (ADR-0109 decision 7, router level): the same
    /// records written through `write` and through `write_columnar` produce
    /// byte-identical stored objects. Two routers over two stores share one
    /// pinned clock and one seed, so `writer_id`, `epoch`, and `seq` match and
    /// only a real drift in admission, coercion, dynamic-column assignment, or
    /// stream-directory building could make a byte differ. Compared byte for
    /// byte over every stored object (data and commit records both), not row
    /// counts and not decoded content.
    #[tokio::test]
    async fn columnar_write_produces_the_same_objects_as_row_write() {
        let seed = 0x00C0_FFEE_u64;
        // A realistic wall-clock reading (2023): flush identity derives its hour
        // bucket from this, and `checked_ingest_hour_bucket` rejects a reading
        // below its plausibility floor.
        let clock: Arc<dyn Clock> = Arc::new(FixedClock(1_700_000_000_000_000_000));

        let store_row: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let router_row = LogIngestRouter::with_rng(
            buffer_all(),
            Arc::clone(&store_row),
            Arc::clone(&clock),
            overlay(),
            Arc::new(SeededRng::new(seed)),
            Arc::new(crate::pending_ack::PendingAckBudget::new(0)),
        );

        let store_col: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let router_col = LogIngestRouter::with_rng(
            buffer_all(),
            Arc::clone(&store_col),
            Arc::clone(&clock),
            overlay(),
            Arc::new(SeededRng::new(seed)),
            Arc::new(crate::pending_ack::PendingAckBudget::new(0)),
        );

        let tenant = TenantId::new("acme");
        let records = diverse_records();
        let shards: std::collections::HashSet<u32> = records
            .iter()
            .map(|r| shard_for_log(&r.stream_id, 4))
            .collect();
        assert!(
            shards.len() > 1,
            "the fixture must span multiple shards to exercise partitioning, spans {}",
            shards.len()
        );

        router_row
            .write(
                tenant.clone(),
                records.clone(),
                WriteMode::Buffered,
                Duration::from_secs(5),
            )
            .await
            .expect("row buffered write enqueues");
        router_row.flush_all().await;

        let batch =
            ColumnarLogBatch::from_records(&records.iter().map(to_logrecord).collect::<Vec<_>>());
        router_col
            .write_columnar(
                tenant.clone(),
                batch,
                WriteMode::Buffered,
                Duration::from_secs(5),
            )
            .await
            .expect("columnar buffered write enqueues");
        router_col.flush_all().await;

        let objs_row = collect_objects(store_row.as_ref()).await;
        let objs_col = collect_objects(store_col.as_ref()).await;
        assert!(
            !objs_row.is_empty(),
            "the row path must have written at least one object"
        );
        assert_eq!(
            objs_row, objs_col,
            "row and columnar paths must produce byte-identical stored objects"
        );
    }

    /// Declares `k_int` an I64 and `k_bool` a BOOL typed column for `tenant`,
    /// so each flush of [`diverse_records`] stamps both on its commit record.
    async fn declare_diverse_columns(store: &dyn ObjectStoreBackend, tenant: &TenantId) {
        use ravel_catalog::{
            DeclaredColumnType, DeclaredTypedColumn, TenantConfig, TenantLifecycleState,
            set_tenant_config,
        };
        set_tenant_config(
            store,
            &tenant.hash(),
            &TenantConfig {
                typed_attr_columns: Some(vec![
                    DeclaredTypedColumn {
                        key: "k_int".to_string(),
                        ty: DeclaredColumnType::I64,
                    },
                    DeclaredTypedColumn {
                        key: "k_bool".to_string(),
                        ty: DeclaredColumnType::Bool,
                    },
                ]),
                ..TenantConfig::new(TenantLifecycleState::Active)
            },
            1_700_000_000_000_000_000,
        )
        .await
        .expect("set tenant config");
    }

    /// A seeded four-shard router on a pinned clock: two of them publish the
    /// same bytes for the same writes.
    fn seeded_router(
        store: &Arc<dyn ObjectStoreBackend>,
        pending_ack: Arc<PendingAckBudget>,
    ) -> LogIngestRouter {
        LogIngestRouter::with_rng(
            buffer_all(),
            Arc::clone(store),
            Arc::new(FixedClock(1_700_000_000_000_000_000)),
            overlay(),
            Arc::new(SeededRng::new(0x5213)),
            pending_ack,
        )
    }

    /// ADR-5213 decision 4: pieces split by shard and appended cell by cell
    /// store the objects and commit records, declared-column stamps included,
    /// that `submit_columnar` stores when it partitions the same records
    /// itself, byte for byte. The peek has no count before the first submit
    /// resolves the view, and the count the view routes at after it.
    #[tokio::test]
    async fn submitted_pieces_store_what_submit_columnar_stores() {
        let tenant = TenantId::new("acme");
        let records = diverse_records();
        let stores: [Arc<dyn ObjectStoreBackend>; 2] =
            [Arc::new(MemoryStore::new()), Arc::new(MemoryStore::new())];
        for store in &stores {
            declare_diverse_columns(store.as_ref(), &tenant).await;
        }
        let reference = seeded_router(&stores[0], Arc::new(PendingAckBudget::new(0)));
        let direct = seeded_router(&stores[1], Arc::new(PendingAckBudget::new(0)));

        let batch =
            ColumnarLogBatch::from_records(&records.iter().map(to_logrecord).collect::<Vec<_>>());
        reference
            .submit_columnar(
                tenant.clone(),
                batch,
                WriteMode::Buffered,
                Duration::from_secs(5),
            )
            .await
            .expect("columnar write enqueues")
            .acks()
            .await
            .expect("a buffered write is answered at enqueue");
        reference.flush_all().await;

        assert_eq!(direct.peek_shard_count(tenant.hash()), None);
        let pieces = appended_pieces(&records, 4);
        assert!(pieces.len() > 1, "the records span several shards");
        direct
            .submit_pieces(
                tenant.clone(),
                4,
                pieces,
                WriteMode::Buffered,
                Duration::from_secs(5),
                None,
            )
            .await
            .expect("pieces enqueue")
            .acks()
            .await
            .expect("a buffered write is answered at enqueue");
        assert_eq!(direct.peek_shard_count(tenant.hash()), Some(4));
        direct.flush_all().await;

        let want = collect_objects(stores[0].as_ref()).await;
        let got = collect_objects(stores[1].as_ref()).await;
        let commits: Vec<&(String, Vec<u8>)> =
            want.iter().filter(|(key, _)| key.contains("/c/")).collect();
        assert!(commits.len() > 1, "one commit record per shard written");
        for (key, bytes) in commits {
            let commit = ravel_commit::record::decode(bytes).expect("decode commit record");
            let stamps = ravel_commit::declared_stats::read_commit_record(&commit);
            assert!(stamps.column("k_int").is_some(), "{key} stamps k_int");
            assert!(stamps.column("k_bool").is_some(), "{key} stamps k_bool");
        }
        assert_same_objects(&want, &got);
    }

    /// Waits until `router`'s shard buffers have registered `records` records
    /// and returns the bytes they registered with them.
    async fn registered_bytes(router: &LogIngestRouter, records: u64) -> u64 {
        for _ in 0..10_000 {
            if router.metrics_snapshot().buffered_records_total == records {
                break;
            }
            tokio::task::yield_now().await;
        }
        let snapshot = router.metrics_snapshot();
        assert_eq!(snapshot.buffered_records_total, records);
        snapshot.buffered_bytes_total
    }

    /// ADR-5200 decision 1, through the router: a buffered write of pieces
    /// ([`LogIngestRouter::submit_pieces`], the OTLP/HTTP logs path with
    /// direct decode) and a columnar write the router partitions itself
    /// ([`LogIngestRouter::submit_columnar`]) each charge the byte budget
    /// exactly the bytes the shard buffers add to their `est_bytes`: the
    /// `est_columnar_bytes` of the shard batches, the bytes those batches
    /// hold, which for these records is less than the row path's charge.
    #[tokio::test]
    async fn a_columnar_write_charges_what_its_shard_buffers_register() {
        let tenant = TenantId::new("acme");
        let records = diverse_records();
        let n = records.len() as u64;
        let row_bytes: u64 = records.iter().map(|r| est_record_bytes(r) as u64).sum();

        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Unlimited);
        let router = seeded_router(&store, Arc::new(PendingAckBudget::new(0)))
            .with_budget(Arc::clone(&budget));
        let pieces = appended_pieces(&records, 4);
        assert!(pieces.len() > 1, "the records span several shards");
        let held: u64 = pieces
            .iter()
            .map(|(_, piece)| est_columnar_bytes(piece) as u64)
            .sum();
        router
            .submit_pieces(
                tenant.clone(),
                4,
                pieces,
                WriteMode::Buffered,
                Duration::from_secs(5),
                None,
            )
            .await
            .expect("pieces enqueue")
            .acks()
            .await
            .expect("a buffered write is answered at enqueue");
        let registered = registered_bytes(&router, n).await;
        assert_eq!(budget.in_flight_bytes(), registered, "pieces: charge");
        assert_eq!(registered, held, "pieces: the shard batches' bytes");
        assert!(held < row_bytes, "pieces: {held} >= {row_bytes}");
        router.flush_all().await;
        assert_eq!(budget.in_flight_bytes(), 0, "pieces: refunded");
        router.shutdown().await;

        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Unlimited);
        let router = seeded_router(&store, Arc::new(PendingAckBudget::new(0)))
            .with_budget(Arc::clone(&budget));
        let batch =
            ColumnarLogBatch::from_records(&records.iter().map(to_logrecord).collect::<Vec<_>>());
        let parts = partition_columnar(batch.clone(), 4).expect("the batch partitions");
        assert!(parts.len() > 1, "the records span several shards");
        let held: u64 = parts
            .iter()
            .map(|(_, part)| est_columnar_bytes(part) as u64)
            .sum();
        router
            .submit_columnar(
                tenant.clone(),
                batch,
                WriteMode::Buffered,
                Duration::from_secs(5),
            )
            .await
            .expect("columnar write enqueues")
            .acks()
            .await
            .expect("a buffered write is answered at enqueue");
        let registered = registered_bytes(&router, n).await;
        assert_eq!(budget.in_flight_bytes(), registered, "columnar: charge");
        assert_eq!(registered, held, "columnar: the shard batches' bytes");
        assert!(held < row_bytes, "columnar: {held} >= {row_bytes}");
        router.flush_all().await;
        assert_eq!(budget.in_flight_bytes(), 0, "columnar: refunded");
        router.shutdown().await;
    }

    /// ADR-5213 decision 4: a strict submit of pieces keeps the pending-ack
    /// permit its caller passes and takes no second one. The budget has one
    /// permit, held by the caller, so a second take would be refused with
    /// `PendingAckLimitReached`; the gauge stays at one until the ack and
    /// falls to zero once the submit is answered. Given no permit, the submit
    /// takes the one.
    #[tokio::test]
    async fn submitted_pieces_take_no_second_pending_ack_permit() {
        let tenant = TenantId::new("acme");
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let budget = Arc::new(PendingAckBudget::new(1));
        let router = seeded_router(&store, Arc::clone(&budget));
        let records = diverse_records();
        let (first, second) = records.split_at(24);

        let permit = budget.try_acquire().expect("the caller's permit");
        assert_eq!(budget.held(), 1);
        let submitted = router
            .submit_pieces(
                tenant.clone(),
                4,
                appended_pieces(first, 4),
                WriteMode::Strict,
                Duration::from_secs(5),
                Some(permit),
            )
            .await
            .expect("the submit uses the caller's permit");
        assert_eq!(budget.held(), 1, "one permit, the caller's");
        router.flush_all().await;
        let receipt = submitted.acks().await.expect("the strict write commits");
        assert!(!receipt.tokens.is_empty());
        assert_eq!(budget.held(), 0, "the permit is released with the ack");

        let submitted = router
            .submit_pieces(
                tenant.clone(),
                4,
                appended_pieces(second, 4),
                WriteMode::Strict,
                Duration::from_secs(5),
                None,
            )
            .await
            .expect("the submit takes the free permit");
        assert_eq!(budget.held(), 1);
        router.flush_all().await;
        submitted.acks().await.expect("the strict write commits");
        assert_eq!(budget.held(), 0);
        router.shutdown().await;
    }

    /// ADR-5213 decision 4: pieces split for a shard count the route view
    /// does not give come back unsent with the caller's permit, and the byte
    /// charge taken for them is refunded: the budget's in-flight gauge is back
    /// to its prior value, and its peak shows the charge was taken. The caller
    /// then writes the same records through the row path with that permit,
    /// and nothing was stored before it did.
    #[tokio::test]
    async fn a_shard_count_mismatch_returns_the_pieces_and_permit_and_refunds_the_charge() {
        let tenant = TenantId::new("acme");
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let pending = Arc::new(PendingAckBudget::new(1));
        let bytes = Arc::new(IngestByteBudget::new(IngestByteBudgetLimit::Bounded(
            64 * 1024 * 1024,
        )));
        let router = seeded_router(&store, Arc::clone(&pending)).with_budget(Arc::clone(&bytes));
        let records = diverse_records();
        let pieces = appended_pieces(&records, 2);
        let estimate: u64 = pieces
            .iter()
            .map(|(_, piece)| est_columnar_bytes(piece) as u64)
            .sum();
        assert!(estimate > 0);
        let prior = bytes.in_flight_bytes();
        let permit = pending.try_acquire().expect("the caller's permit");

        let outcome = router
            .submit_pieces(
                tenant.clone(),
                2,
                pieces.clone(),
                WriteMode::Strict,
                Duration::from_secs(5),
                Some(permit),
            )
            .await;
        let Err(SubmitPiecesError::ShardCountMismatch(returned)) = outcome else {
            panic!("the route view gives four shards, not two: the pieces come back");
        };
        assert_eq!(returned.routed_shard_count, 4);
        assert_eq!(returned.pieces, pieces);
        assert_eq!(bytes.in_flight_bytes(), prior, "the charge is refunded");
        assert_eq!(bytes.peak_bytes(), prior + estimate, "the charge was taken");
        assert_eq!(pending.held(), 1, "the permit came back held");
        assert!(
            collect_objects(store.as_ref())
                .await
                .iter()
                .all(|(key, _)| !key.contains("/c/"))
        );

        let permit = returned.pending_ack.expect("the caller's permit");
        let submitted = router
            .submit_admitted(
                tenant.clone(),
                records,
                WriteMode::Strict,
                Duration::from_secs(5),
                Some(permit),
            )
            .await
            .expect("the row path takes the returned permit");
        assert_eq!(pending.held(), 1);
        router.flush_all().await;
        submitted.acks().await.expect("the row write commits");
        assert_eq!(pending.held(), 0);
        router.shutdown().await;
    }

    /// Input [`LogIngestRouter::submit_pieces`] refuses with `SegmentBuild`
    /// before it takes a permit or a byte charge: a shard index past the
    /// count, a repeated index, a stream routed to another index, and a piece
    /// whose structure does not hold (a row naming a stream the directory
    /// does not have).
    #[tokio::test]
    async fn malformed_pieces_are_refused_before_anything_is_charged() {
        let tenant = TenantId::new("acme");
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let pending = Arc::new(PendingAckBudget::new(1));
        let bytes = Arc::new(IngestByteBudget::new(IngestByteBudgetLimit::Bounded(
            64 * 1024 * 1024,
        )));
        let router = seeded_router(&store, Arc::clone(&pending)).with_budget(Arc::clone(&bytes));
        let pieces = appended_pieces(&diverse_records(), 4);
        let (shard, piece) = pieces[0].clone();
        let other = pieces[1].0;

        let mut broken = piece.clone();
        broken.stream_refs[0] = broken.stream_ids.len() as u32;
        let cases: Vec<(&str, Vec<(u32, ColumnarLogBatch)>)> = vec![
            ("index past the count", vec![(4, piece.clone())]),
            (
                "repeated index",
                vec![(shard, piece.clone()), (shard, piece.clone())],
            ),
            ("stream routed elsewhere", vec![(other, piece.clone())]),
            ("broken structure", vec![(shard, broken)]),
        ];
        for (case, pieces) in cases {
            let outcome = router
                .submit_pieces(
                    tenant.clone(),
                    4,
                    pieces,
                    WriteMode::Strict,
                    Duration::from_secs(5),
                    None,
                )
                .await;
            let Err(err) = outcome else {
                panic!("{case}: refused");
            };
            assert!(
                matches!(
                    err,
                    SubmitPiecesError::Refused(LogWriteError::SegmentBuild(_))
                ),
                "{case}: got {err:?}"
            );
            assert_eq!(pending.held(), 0, "{case}: no permit taken");
            assert_eq!(bytes.peak_bytes(), 0, "{case}: no charge taken");
        }
        router.shutdown().await;
    }

    /// A piece whose structure holds but whose `Str` cell is not UTF-8 is
    /// refused at submit, as `submit_columnar` refuses such a batch, before a
    /// permit or a byte charge is taken and before anything is buffered. A
    /// buffered piece the writer refused at flush would abandon every write
    /// buffered beside it; here the next valid write for the same tenant
    /// flushes and is stored, one commit record per shard it spans.
    #[tokio::test]
    async fn a_piece_with_invalid_utf8_is_refused_at_submit_and_nothing_is_buffered() {
        let tenant = TenantId::new("acme");
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let pending = Arc::new(PendingAckBudget::new(1));
        let bytes = Arc::new(IngestByteBudget::new(IngestByteBudgetLimit::Bounded(
            64 * 1024 * 1024,
        )));
        let router = seeded_router(&store, Arc::clone(&pending)).with_budget(Arc::clone(&bytes));
        let records = diverse_records();
        let (shard, mut piece) = appended_pieces(&records, 4).swap_remove(0);
        let column = piece
            .dyn_columns
            .iter()
            .position(|c| c.name == "k_str" && matches!(c.cells, DynCells::Str(_)))
            .expect("the piece has a k_str column");
        let DynCells::Str(cells) = &piece.dyn_columns[column].cells else {
            panic!("k_str is a Str column");
        };
        let mut corrupted = VarBytes::new();
        corrupted.push(&[0xff, 0xfe]);
        for slot in 1..cells.len() {
            corrupted.push(cells.get(slot));
        }
        piece.dyn_columns[column].cells = DynCells::Str(corrupted);
        if let Some(dict) = piece.dyn_col_dicts.get_mut(column) {
            *dict = None;
        }
        piece
            .validate_structure()
            .expect("only the UTF-8 content check refuses the piece");
        let prior_in_flight = bytes.in_flight_bytes();
        let prior_peak = bytes.peak_bytes();

        let outcome = router
            .submit_pieces(
                tenant.clone(),
                4,
                vec![(shard, piece)],
                WriteMode::Buffered,
                Duration::from_secs(5),
                None,
            )
            .await;
        let Err(SubmitPiecesError::Refused(LogWriteError::SegmentBuild(message))) = outcome else {
            panic!("a piece with a non-UTF-8 Str cell is refused at submit");
        };
        assert!(
            message.contains("dyn column \"k_str\"") && message.contains("is not UTF-8"),
            "{message}"
        );
        assert_eq!(pending.held(), 0, "no permit held");
        assert_eq!(bytes.in_flight_bytes(), prior_in_flight, "no charge held");
        assert_eq!(bytes.peak_bytes(), prior_peak, "no charge taken");

        let valid = appended_pieces(&records, 4);
        let shards = valid.len();
        router
            .submit_pieces(
                tenant.clone(),
                4,
                valid,
                WriteMode::Buffered,
                Duration::from_secs(5),
                None,
            )
            .await
            .expect("the valid pieces enqueue")
            .acks()
            .await
            .expect("a buffered write is answered at enqueue");
        router.flush_all().await;
        let commits = collect_objects(store.as_ref())
            .await
            .into_iter()
            .filter(|(key, _)| key.contains("/c/"))
            .count();
        assert_eq!(commits, shards, "the valid write is stored on every shard");
        assert_eq!(bytes.in_flight_bytes(), prior_in_flight);
        router.shutdown().await;
    }

    fn floor_zero_write_gate() -> Arc<WriteGate> {
        Arc::new(WriteGate::new(
            ravel_cpu_gate::CpuGateConfig {
                inline_floor_bytes: 0,
                ..ravel_cpu_gate::CpuGateConfig::with_permits(2)
            },
            Arc::new(ravel_cpu_gate::InstantClock::new()),
        ))
    }

    /// ADR-1702 task 9: an RLOG flush encoded on the write gate stores the same
    /// bytes as one encoded inline. Two routers share one pinned clock and one
    /// seed, as in the row/columnar anchor above; only one has the gate. The
    /// gate has one permit, so each flush's own job holds it, finds no free
    /// permit for page tasks and seals its pages itself (ADR-3492 decision
    /// 7). The `log_flush` site then counts exactly one job, one wait and one
    /// run per shard the records span, one flush each, and nothing inline, so
    /// every object the gated router stored went through the gate.
    #[tokio::test]
    async fn gated_log_flush_stores_the_same_objects_as_inline() {
        let seed = 0x00C0_FFEE_u64;
        let clock: Arc<dyn Clock> = Arc::new(FixedClock(1_700_000_000_000_000_000));
        let gate = write_gate_with(1, 0);
        let routers = [None, Some(Arc::clone(&gate))].map(|gate| {
            let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
            let router = LogIngestRouter::with_rng(
                buffer_all(),
                Arc::clone(&store),
                Arc::clone(&clock),
                overlay(),
                Arc::new(SeededRng::new(seed)),
                Arc::new(PendingAckBudget::new(0)),
            );
            let router = match gate {
                Some(gate) => router.with_write_gate(gate),
                None => router,
            };
            (store, router)
        });
        let records = diverse_records();
        let shards: std::collections::HashSet<u32> = records
            .iter()
            .map(|r| shard_for_log(&r.stream_id, 4))
            .collect();
        let mut stored = Vec::new();
        for (store, router) in &routers {
            router
                .write(
                    TenantId::new("acme"),
                    records.clone(),
                    WriteMode::Buffered,
                    Duration::from_secs(5),
                )
                .await
                .expect("buffered write enqueues");
            router.flush_all().await;
            stored.push(collect_objects(store.as_ref()).await);
        }
        assert!(!stored[0].is_empty(), "the inline router wrote objects");
        assert_eq!(
            stored[0], stored[1],
            "the gated encode must store byte-identical objects"
        );
        let shards = shards.len() as u64;
        assert_eq!(
            log_flush_counts(&gate),
            (shards, 0),
            "one gated job per shard flush"
        );
        let snapshot = gate.snapshot();
        assert_eq!((snapshot.wait_count, snapshot.run_count), (shards, shards));
        assert_eq!(
            routers[1]
                .1
                .write_gate
                .page_probe()
                .task_claimed
                .load(Ordering::SeqCst),
            0,
            "no page task ran beside a flush holding the only permit"
        );
    }

    /// A gated encode that panics, or that the gate cancels, fails its flush
    /// with the retryable `ShardUnavailable` an encode panic gave before the
    /// gate, not the client-fault `SegmentBuild`. Nothing is stored,
    /// `flush_gate_faults` moves by exactly one and no abandoned_* counter
    /// moves, the shard stays alive, and the next write commits.
    #[tokio::test]
    async fn gate_failed_log_encode_fails_the_strict_write_retryably() {
        for injected in [
            ravel_cpu_gate::CpuGateError::Panicked,
            ravel_cpu_gate::CpuGateError::Cancelled,
        ] {
            let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
            let router = LogIngestRouter::new(
                IngestConfig {
                    shard_count: 1,
                    target_bytes: 1,
                    ..IngestConfig::default()
                },
                Arc::clone(&store),
                Arc::new(FixedClock(1_700_000_000_000_000_000)),
                Arc::new(PendingAckBudget::new(0)),
            )
            .with_write_gate(floor_zero_write_gate());
            router.write_gate.fail_next_encode(injected);
            let record = diverse_records().remove(0);
            let err = router
                .write(
                    TenantId::new("acme"),
                    vec![record.clone()],
                    WriteMode::Strict,
                    Duration::from_secs(30),
                )
                .await
                .expect_err("a failed gate encode fails the write");
            assert!(
                matches!(err, LogWriteError::ShardUnavailable),
                "{injected:?}: expected ShardUnavailable, got {err:?}"
            );
            assert!(err.is_retryable());
            assert!(collect_objects(store.as_ref()).await.is_empty());
            let snapshot = router.metrics.snapshot();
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
                    TenantId::new("acme"),
                    vec![record],
                    WriteMode::Strict,
                    Duration::from_secs(30),
                )
                .await
                .expect("the shard survives and the next write commits");
            assert_eq!(router.metrics.snapshot().flush_gate_faults, 1);
        }
    }

    // ---- ADR-3492 decision 7: parallel column-page encode ----

    use ravel_cpu_gate::{CpuGateConfig, InstantClock, JobSize, WriteSite};
    use ravel_logseg::{
        ObjectIdentity, PAGE_JOB_FLOOR, PageChoice, PageEncodeJob, RlogConfig, RlogWriter,
    };

    use crate::write_gate::PageProbe;

    fn write_gate_with(permits: usize, inline_floor_bytes: u64) -> Arc<WriteGate> {
        Arc::new(WriteGate::new(
            CpuGateConfig {
                inline_floor_bytes,
                ..CpuGateConfig::with_permits(permits)
            },
            Arc::new(InstantClock::new()),
        ))
    }

    /// `(jobs, inline)` at the log flush site.
    fn log_flush_counts(gate: &WriteGate) -> (u64, u64) {
        gate.snapshot()
            .sites
            .iter()
            .find(|s| s.site == WriteSite::LogFlush)
            .map_or((0, 0), |s| (s.jobs, s.inline))
    }

    /// A writer with `config` holding `records`.
    fn writer_for(records: &[NormalizedLogRecord], config: RlogConfig) -> RlogWriter {
        let mut writer = RlogWriter::new(
            config,
            ObjectIdentity {
                tenant_hash: [0; 16],
                shard: 0,
                writer_id: [0; 16],
                writer_epoch: 0,
                writer_seq: 0,
            },
        );
        let rows: Vec<LogRecord> = records.iter().map(to_logrecord).collect();
        writer
            .push_columnar(ColumnarLogBatch::from_records(&rows))
            .expect("push");
        writer
    }

    /// The page jobs a writer with `config` hands its executor for `records`,
    /// one entry per block, counted by a serial executor outside the router.
    fn page_jobs_per_block(records: &[NormalizedLogRecord], config: RlogConfig) -> Vec<u64> {
        let mut per_block = Vec::new();
        let mut count = |batch: Vec<PageEncodeJob>| -> Result<_, LogSegError> {
            per_block.push(batch.len() as u64);
            Ok(batch.into_iter().map(PageEncodeJob::run).collect())
        };
        writer_for(records, config)
            .finish_on(&mut count)
            .expect("finish");
        per_block
    }

    /// [`page_jobs_per_block`] for a router flush's config. Every record fits
    /// one block.
    fn page_job_count(records: &[NormalizedLogRecord], choice: PageChoice) -> u64 {
        let per_block = page_jobs_per_block(
            records,
            RlogConfig {
                page_choice: choice,
                ..RlogConfig::default()
            },
        );
        assert_eq!(per_block.len(), 1, "one block");
        per_block[0]
    }

    /// `(flush_sealed, task_claimed)` from a slot's page probe.
    fn sealed_by(probe: &PageProbe) -> (u64, u64) {
        (
            probe.flush_sealed.load(Ordering::SeqCst),
            probe.task_claimed.load(Ordering::SeqCst),
        )
    }

    /// One shard and `choice`, buffering until `flush_all`.
    fn one_shard(choice: PageChoice) -> IngestConfig {
        IngestConfig {
            shard_count: 1,
            rlog_page_choice: choice,
            ..buffer_all()
        }
    }

    /// Writes `records` to a one-shard router (on `gate` when given), flushes
    /// once and returns every stored object with the router's page probe,
    /// which `steer` sets up before the write. Same seed and pinned clock on
    /// every call, so two calls store the same keys.
    async fn flush_once(
        gate: Option<Arc<WriteGate>>,
        choice: PageChoice,
        records: Vec<NormalizedLogRecord>,
        steer: impl FnOnce(&PageProbe),
    ) -> (Vec<(String, Vec<u8>)>, Arc<PageProbe>) {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let router = LogIngestRouter::with_rng(
            one_shard(choice),
            Arc::clone(&store),
            Arc::new(FixedClock(1_700_000_000_000_000_000)),
            overlay(),
            Arc::new(SeededRng::new(0x00C0_FFEE)),
            Arc::new(PendingAckBudget::new(0)),
        );
        let router = match gate {
            Some(gate) => router.with_write_gate(gate),
            None => router,
        };
        let probe = router.write_gate.page_probe();
        steer(&probe);
        router
            .write(
                TenantId::new("acme"),
                records,
                WriteMode::Buffered,
                Duration::from_secs(30),
            )
            .await
            .expect("buffered write enqueues");
        router.flush_all().await;
        (collect_objects(store.as_ref()).await, probe)
    }

    fn task_first(probe: &PageProbe) {
        probe.task_first.store(true, Ordering::SeqCst);
    }

    /// A flush above the floor whose page jobs ran on the write gate stores
    /// the same data object and commit record, byte for byte, as the serial
    /// encode of a router with no gate, for both page choices. Every page job
    /// was sealed once, by the flush thread or by a page task, at least one
    /// by a page task, so the gated flush really split its pages; the gate's
    /// `log_flush` count is the flush's own job plus one per page task that
    /// took a job.
    #[tokio::test]
    async fn parallel_page_encode_stores_the_same_objects_as_serial() {
        for choice in [PageChoice::Estimated, PageChoice::Exhaustive] {
            let records = diverse_records();
            let page_jobs = page_job_count(&records, choice);
            assert!(
                page_jobs >= PAGE_JOB_FLOOR as u64,
                "{choice:?}: the block must split, got {page_jobs} jobs"
            );
            let (serial, _) = flush_once(None, choice, records.clone(), |_| {}).await;
            let gate = write_gate_with(4, 0);
            let (parallel, probe) =
                flush_once(Some(Arc::clone(&gate)), choice, records, task_first).await;
            assert_eq!(serial.len(), 2, "one data object and one commit record");
            assert_eq!(
                serial, parallel,
                "{choice:?}: the parallel page encode must store byte-identical objects"
            );
            let (flush_sealed, task_claimed) = sealed_by(&probe);
            assert_eq!(flush_sealed + task_claimed, page_jobs, "{choice:?}");
            assert!(task_claimed >= 1, "{choice:?}: a page task sealed a job");
            assert_eq!(log_flush_counts(&gate), (1 + task_claimed, 0), "{choice:?}");
        }
    }

    /// The flush thread seals its block's page jobs itself while its page
    /// tasks wait for a permit, rather than holding its own permit idle until
    /// they get one. Two permits, so one page task is spawned; just before it
    /// is, an unrelated job takes the other permit and keeps it until the
    /// flush has returned or a 10 s bound passes. The flush returns while
    /// that job still holds the permit (the job was released by the test,
    /// not by the bound), the flush thread sealed every page job and no page
    /// task took one, and the gate counts one `log_flush` job. The page task
    /// that got the permit afterwards found the queue empty and counted
    /// nothing: the gate's waits and runs are the flush's and the unrelated
    /// job's.
    #[tokio::test]
    async fn a_flush_seals_its_pages_while_its_page_tasks_wait_for_a_permit() {
        let choice = PageChoice::Estimated;
        let records = diverse_records();
        let page_jobs = page_job_count(&records, choice);
        assert!(page_jobs >= PAGE_JOB_FLOOR as u64);
        let (serial, _) = flush_once(None, choice, records.clone(), |_| {}).await;

        let gate = write_gate_with(2, 0);
        let (release, parked) = std::sync::mpsc::channel::<()>();
        let (started_tx, started_rx) = std::sync::mpsc::channel::<()>();
        let (blocker_tx, blocker_rx) = tokio::sync::oneshot::channel();
        let runtime = tokio::runtime::Handle::current();
        let blocker_gate = Arc::clone(&gate);
        let take_the_free_permit = move || {
            let blocker = runtime.spawn(async move {
                blocker_gate
                    .run_permitted(WriteSite::OtapDecode, move || {
                        let _ = started_tx.send(());
                        parked.recv_timeout(Duration::from_secs(10))
                    })
                    .await
            });
            let _ = blocker_tx.send(blocker);
            started_rx.recv().expect("the unrelated job starts");
        };
        let (stored, probe) = flush_once(Some(Arc::clone(&gate)), choice, records, |probe| {
            *probe
                .before_page_tasks
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) =
                Some(Box::new(take_the_free_permit));
        })
        .await;
        drop(release);
        let parked = blocker_rx
            .await
            .expect("the flush split its block")
            .await
            .expect("blocker task")
            .expect("the unrelated job ran");
        assert_eq!(
            parked,
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected),
            "the flush returned while the unrelated job held the other permit"
        );
        assert_eq!(stored, serial);
        assert_eq!(
            sealed_by(&probe),
            (page_jobs, 0),
            "the flush thread sealed every page job"
        );
        while gate.queued() != 0 || gate.free_permits() != 2 {
            tokio::task::yield_now().await;
        }
        assert_eq!(log_flush_counts(&gate), (1, 0));
        let snapshot = gate.snapshot();
        assert_eq!((snapshot.wait_count, snapshot.run_count), (2, 2));
    }

    /// A flush whose writer seals more than one block runs every block
    /// through the gated executor and stores the serial encode's bytes. With
    /// four permits each block that splits has at least one page job sealed
    /// by a page task, every page job of every block is sealed once, and the
    /// `log_flush` count is the flush's own job plus one per page task that
    /// took a job. With one permit every block falls back to the flush
    /// thread, and the count is the flush's job alone.
    #[tokio::test]
    async fn a_multi_block_flush_through_the_gated_executor_matches_serial() {
        let records = diverse_records();
        let config = RlogConfig {
            block_target_records: 16,
            ..RlogConfig::default()
        };
        let per_block = page_jobs_per_block(&records, config);
        let total: u64 = per_block.iter().sum();
        let split_blocks = per_block.iter().filter(|&&jobs| jobs >= 2).count() as u64;
        assert!(per_block.len() >= 2, "more than one block: {per_block:?}");
        assert!(
            split_blocks >= 2,
            "more than one split block: {per_block:?}"
        );
        let serial = writer_for(&records, config)
            .finish()
            .expect("serial finish");

        for (permits, steer) in [(4, task_first as fn(&PageProbe)), (1, |_: &PageProbe| {})] {
            let gate = write_gate_with(permits, 0);
            let slot = WriteGateSlot::default();
            slot.set(Arc::clone(&gate));
            let probe = slot.page_probe();
            steer(&probe);
            let writer = writer_for(&records, config);
            let gated = slot
                .encode_pages(WriteSite::LogFlush, 1, move |pages| match pages {
                    Some(pages) => writer.finish_on(pages),
                    None => writer.finish(),
                })
                .await
                .expect("gate runs the flush")
                .expect("gated finish");
            assert_eq!(gated, serial, "{permits} permits");
            let (flush_sealed, task_claimed) = sealed_by(&probe);
            assert_eq!(flush_sealed + task_claimed, total, "{permits} permits");
            if permits == 1 {
                assert_eq!(task_claimed, 0);
            } else {
                assert!(
                    task_claimed >= split_blocks,
                    "{task_claimed} page task jobs over {split_blocks} split blocks"
                );
            }
            assert_eq!(
                log_flush_counts(&gate),
                (1 + task_claimed, 0),
                "{permits} permits"
            );
        }
    }

    /// The gate counts what ran, for the three ways a log flush can encode:
    ///
    /// - below the inline floor, one inline job and no permit;
    /// - at or above it with free permits, the flush's own permitted job plus
    ///   one per page task that took a page job under its own permit; the
    ///   flush thread sealed the rest;
    /// - at or above it with no free permit once the flush holds its own (the
    ///   serial fallback), one permitted job that seals every page.
    ///
    /// The wait and run counts move with the permitted jobs and nothing else,
    /// and every arm stores the serial encode's bytes.
    #[tokio::test]
    async fn log_flush_gate_counts_what_ran() {
        let choice = PageChoice::Estimated;
        let records = diverse_records();
        let page_jobs = page_job_count(&records, choice);
        assert!(page_jobs >= PAGE_JOB_FLOOR as u64);
        let (serial, _) = flush_once(None, choice, records.clone(), |_| {}).await;

        let below = write_gate_with(4, u64::MAX);
        let (stored, probe) =
            flush_once(Some(Arc::clone(&below)), choice, records.clone(), |_| {}).await;
        assert_eq!(stored, serial);
        assert_eq!(log_flush_counts(&below), (0, 1), "below the floor");
        assert_eq!(
            sealed_by(&probe),
            (0, 0),
            "no gated executor below the floor"
        );
        let snapshot = below.snapshot();
        assert_eq!((snapshot.wait_count, snapshot.run_count), (0, 0));

        let free = write_gate_with(4, 0);
        let (stored, probe) =
            flush_once(Some(Arc::clone(&free)), choice, records.clone(), task_first).await;
        assert_eq!(stored, serial);
        let (flush_sealed, task_claimed) = sealed_by(&probe);
        assert_eq!(flush_sealed + task_claimed, page_jobs);
        assert!(task_claimed >= 1);
        let jobs = 1 + task_claimed;
        assert_eq!(
            log_flush_counts(&free),
            (jobs, 0),
            "the flush's job and one per page task that took a job"
        );
        let snapshot = free.snapshot();
        assert_eq!((snapshot.wait_count, snapshot.run_count), (jobs, jobs));
        assert_eq!((snapshot.running, snapshot.queued), (0, 0));

        // Two permits, one parked on an unrelated job: the flush takes the
        // other, so its page jobs find no free permit and run serially.
        let busy = write_gate_with(2, 0);
        let (release, parked) = std::sync::mpsc::channel::<()>();
        let blocker_gate = Arc::clone(&busy);
        let blocker = tokio::spawn(async move {
            blocker_gate
                .run(WriteSite::OtapDecode, JobSize::Bytes(0), move || {
                    let _ = parked.recv();
                })
                .await
        });
        while busy.running() != 1 {
            tokio::task::yield_now().await;
        }
        let (stored, probe) = flush_once(Some(Arc::clone(&busy)), choice, records, |_| {}).await;
        assert_eq!(stored, serial);
        assert_eq!(log_flush_counts(&busy), (1, 0), "the serial fallback");
        assert_eq!(sealed_by(&probe), (page_jobs, 0));
        drop(release);
        blocker
            .await
            .expect("blocker task")
            .expect("parked job runs");
        let snapshot = busy.snapshot();
        assert_eq!(
            (snapshot.wait_count, snapshot.run_count),
            (2, 2),
            "the parked job and the flush's own job"
        );
    }

    /// A page job that fails on the gate fails its flush as the flush's own
    /// gated job failing does: the strict write gets the retryable
    /// `ShardUnavailable`, nothing is stored, `flush_gate_faults` moves by one
    /// and no abandoned_* counter moves, and the next write commits. The
    /// panic is in a page job a page task took, which the `log_flush` job
    /// count shows: the flush's job plus one per page task that took a job,
    /// the failed one included.
    #[tokio::test]
    async fn a_failed_page_job_fails_the_flush_retryably() {
        let records = diverse_records();
        let page_jobs = page_job_count(&records, PageChoice::Estimated);
        let gate = write_gate_with(4, 0);
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let router = LogIngestRouter::new(
            IngestConfig {
                shard_count: 1,
                target_bytes: 1,
                ..IngestConfig::default()
            },
            Arc::clone(&store),
            Arc::new(FixedClock(1_700_000_000_000_000_000)),
            Arc::new(PendingAckBudget::new(0)),
        )
        .with_write_gate(Arc::clone(&gate));
        let probe = router.write_gate.page_probe();
        probe.panic_next.store(true, Ordering::SeqCst);
        task_first(&probe);
        let err = router
            .write(
                TenantId::new("acme"),
                records.clone(),
                WriteMode::Strict,
                Duration::from_secs(30),
            )
            .await
            .expect_err("a failed page job fails the write");
        assert!(
            matches!(err, LogWriteError::ShardUnavailable),
            "expected ShardUnavailable, got {err:?}"
        );
        assert!(collect_objects(store.as_ref()).await.is_empty());
        assert!(!probe.panic_next.load(Ordering::SeqCst), "the panic fired");
        let (flush_sealed, task_claimed) = sealed_by(&probe);
        assert_eq!(flush_sealed + task_claimed, page_jobs);
        assert_eq!(log_flush_counts(&gate), (1 + task_claimed, 0));
        let snapshot = router.metrics.snapshot();
        assert_eq!(
            (
                snapshot.abandoned_input_rejected,
                snapshot.abandoned_retry_exhausted,
                snapshot.abandoned_queue_deadline,
                snapshot.abandoned_hour_bound,
            ),
            (0, 0, 0, 0)
        );
        assert_eq!(snapshot.flush_gate_faults, 1);
        router
            .write(
                TenantId::new("acme"),
                records,
                WriteMode::Strict,
                Duration::from_secs(30),
            )
            .await
            .expect("the shard survives and the next write commits");
        assert_eq!(router.metrics.snapshot().flush_gate_faults, 1);
        let (flush_sealed, task_claimed) = sealed_by(&probe);
        assert_eq!(flush_sealed + task_claimed, 2 * page_jobs);
        assert_eq!(log_flush_counts(&gate), (2 + task_claimed, 0));
    }

    /// A strict write whose flush split its pages on the gate still returns
    /// only after the flush's data object and commit record are stored
    /// (docs/consistency-model.md): with the commit record's PUT held, the
    /// data object is in the store and the write has not returned.
    #[tokio::test]
    async fn strict_ack_waits_for_the_commit_of_a_parallel_encoded_flush() {
        let records = diverse_records();
        let page_jobs = page_job_count(&records, PageChoice::Estimated);
        let gate = write_gate_with(4, 0);
        let fault = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
        let store: Arc<dyn ObjectStoreBackend> = fault.clone();
        let held = fault.hold(Op::Put, Some("/c/".to_string()), Occurrence::Nth(1));
        let router = Arc::new(
            LogIngestRouter::new(
                IngestConfig {
                    shard_count: 1,
                    target_bytes: 1,
                    ..IngestConfig::default()
                },
                Arc::clone(&store),
                Arc::new(FixedClock(1_700_000_000_000_000_000)),
                Arc::new(PendingAckBudget::new(0)),
            )
            .with_write_gate(Arc::clone(&gate)),
        );
        let probe = router.write_gate.page_probe();
        task_first(&probe);
        let writer = Arc::clone(&router);
        let write = tokio::spawn(async move {
            writer
                .write(
                    TenantId::new("acme"),
                    records,
                    WriteMode::Strict,
                    Duration::from_secs(30),
                )
                .await
        });
        held.wait_until_held(1).await;
        for _ in 0..200 {
            tokio::task::yield_now().await;
        }
        assert!(
            !write.is_finished(),
            "a strict write must not return before its commit record is stored"
        );
        let keys: Vec<String> = collect_objects(store.as_ref())
            .await
            .into_iter()
            .map(|(key, _)| key)
            .collect();
        assert_eq!(keys.len(), 1, "only the data object is stored: {keys:?}");
        assert!(keys[0].contains("/l0/"), "{keys:?}");
        let (flush_sealed, task_claimed) = sealed_by(&probe);
        assert_eq!(flush_sealed + task_claimed, page_jobs);
        assert!(task_claimed >= 1, "the flush split its pages");
        assert_eq!(log_flush_counts(&gate), (1 + task_claimed, 0));

        let ids = held.held();
        assert_eq!(ids.len(), 1);
        held.release(ids[0]);
        write
            .await
            .expect("write task")
            .expect("the strict write succeeds once the commit record is stored");
        let objects = collect_objects(store.as_ref()).await;
        assert_eq!(objects.len(), 2);
        assert!(objects.iter().any(|(key, _)| key.contains("/c/")));
    }

    /// The row/columnar byte-identity anchor above, for a keyed tenant: a
    /// format-version-3 record with a two-column clustering key and the
    /// `undeclared` bloom scope. Records share streams, so the key reorders
    /// rows inside each stream, and every data object is checked to carry the
    /// descriptor, so identity is not met by both paths dropping the layout.
    #[tokio::test]
    async fn columnar_write_matches_row_write_for_a_keyed_tenant() {
        use prost::Message;
        use ravel_catalog::config_key;
        use ravel_logseg::footer::{
            SortBucketWidth, SortDescriptor, SortKeyColumn, SortKeyType, open,
        };
        use ravel_logseg::{Predicate, RlogConfig, RlogReader};
        use ravel_object_store::PutOptions;
        use ravel_proto::sys::v1 as proto;

        let seed = 0x00C0_FFEE_u64;
        let clock: Arc<dyn Clock> = Arc::new(FixedClock(1_700_000_000_000_000_000));
        let tenant = TenantId::new("acme");
        let typed = |key: &str, ty: proto::TypedAttrColumnType| proto::TypedAttrColumn {
            key: key.to_string(),
            r#type: ty as i32,
            key_index: false,
        };
        let record = proto::TenantConfigRecord {
            format_version: 3,
            tenant_hash: tenant.hash().0.to_vec(),
            lifecycle_state: proto::TenantLifecycleState::Active as i32,
            typed_attr_columns: Some(proto::TypedAttrColumnConfig {
                columns: vec![
                    typed("k_str", proto::TypedAttrColumnType::Str),
                    typed("k_int", proto::TypedAttrColumnType::I64),
                ],
            }),
            clustering_key: Some(proto::ClusteringKeyConfig {
                columns: vec!["k_str".to_string(), "k_int".to_string()],
                bucket_width: proto::ClusteringBucketWidth::OneDay as i32,
                generation: 3,
            }),
            bloom_scope: proto::BloomScope::Undeclared as i32,
            created_unix_ns: 1,
            updated_unix_ns: 1,
            ..Default::default()
        };
        let config = config_key(&tenant.hash());

        // `diverse_records` on six streams instead of 48, eight records each.
        let records: Vec<NormalizedLogRecord> = diverse_records()
            .into_iter()
            .enumerate()
            .map(|(i, mut r)| {
                let res: Vec<(String, AttrValue)> = vec![
                    (
                        "service.name".to_string(),
                        AttrValue::Str("api".to_string()),
                    ),
                    ("host".to_string(), AttrValue::Str(format!("h{}", i % 6))),
                ];
                r.stream_id = log_stream_id(&res, "scope", "", &[]);
                r.stream_attrs = stream_attrs_bytes(&res, "scope", "", &[]).into();
                r
            })
            .collect();

        let store_row: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let store_col: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        for store in [&store_row, &store_col] {
            store
                .put(
                    &config,
                    record.encode_to_vec().into(),
                    PutOptions::default(),
                )
                .await
                .expect("put config record");
        }
        let router = |store: &Arc<dyn ObjectStoreBackend>| {
            LogIngestRouter::with_rng(
                buffer_all(),
                Arc::clone(store),
                Arc::clone(&clock),
                overlay(),
                Arc::new(SeededRng::new(seed)),
                Arc::new(crate::pending_ack::PendingAckBudget::new(0)),
            )
        };

        let router_row = router(&store_row);
        router_row
            .write(
                tenant.clone(),
                records.clone(),
                WriteMode::Buffered,
                Duration::from_secs(5),
            )
            .await
            .expect("row buffered write enqueues");
        router_row.flush_all().await;

        let router_col = router(&store_col);
        let batch =
            ColumnarLogBatch::from_records(&records.iter().map(to_logrecord).collect::<Vec<_>>());
        router_col
            .write_columnar(
                tenant.clone(),
                batch,
                WriteMode::Buffered,
                Duration::from_secs(5),
            )
            .await
            .expect("columnar buffered write enqueues");
        router_col.flush_all().await;

        let objs_row = collect_objects(store_row.as_ref()).await;
        let objs_col = collect_objects(store_col.as_ref()).await;
        assert_eq!(
            objs_row, objs_col,
            "row and columnar paths must produce byte-identical stored objects for a keyed tenant"
        );

        let want = SortDescriptor {
            bucket_width: SortBucketWidth::OneDay,
            key_columns: vec![
                SortKeyColumn {
                    name: "k_str".to_string(),
                    ty: SortKeyType::Str,
                },
                SortKeyColumn {
                    name: "k_int".to_string(),
                    ty: SortKeyType::I64,
                },
            ],
        };
        let shards: std::collections::HashSet<u32> = records
            .iter()
            .map(|r| shard_for_log(&r.stream_id, 4))
            .collect();
        let mut data_objects = 0;
        let mut reordered_streams = 0;
        for (_, bytes) in objs_row.iter().filter(|(key, _)| key != &config) {
            let Ok(ftr) = open(bytes) else { continue };
            data_objects += 1;
            assert_eq!(ftr.sort_descriptor.as_ref(), Some(&want));
            assert_eq!(ftr.clustering_generation, 3);
            let reader = RlogReader::new(bytes, &RlogConfig::default()).expect("reader");
            let (rows, _) = reader.scan(&Predicate::And(vec![])).expect("scan");
            let mut by_stream: HashMap<_, Vec<i64>> = HashMap::new();
            for row in &rows {
                by_stream.entry(row.stream_id).or_default().push(row.ts_ns);
            }
            reordered_streams += by_stream.values().filter(|ts| !ts.is_sorted()).count();
        }
        assert_eq!(data_objects, shards.len(), "one data object per shard");
        // Within each stream `k_str` = "v{i}" sorts "v42" before "v6" and "v43"
        // before "v7", so the key moves all six streams away from ts order.
        assert_eq!(reordered_streams, 6);
    }

    /// ADR-2135: a format-version-3 config record carrying neither the
    /// clustering key (field 13) nor the bloom scope (field 14) writes the
    /// same objects as a tenant with no config record at all. Same seed and
    /// clock as above, so every stored byte other than the config record
    /// itself is compared.
    #[tokio::test]
    async fn a_record_without_layout_fields_writes_the_same_objects_as_no_record() {
        use prost::Message;
        use ravel_catalog::config_key;
        use ravel_object_store::PutOptions;
        use ravel_proto::sys::v1::{TenantConfigRecord, TenantLifecycleState};

        let seed = 0x00C0_FFEE_u64;
        let clock: Arc<dyn Clock> = Arc::new(FixedClock(1_700_000_000_000_000_000));
        let tenant = TenantId::new("acme");

        let store_none: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let store_v3: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let record = TenantConfigRecord {
            format_version: 3,
            tenant_hash: tenant.hash().0.to_vec(),
            lifecycle_state: TenantLifecycleState::Active as i32,
            created_unix_ns: 1,
            updated_unix_ns: 1,
            ..Default::default()
        };
        let config = config_key(&tenant.hash());
        store_v3
            .put(
                &config,
                record.encode_to_vec().into(),
                PutOptions::default(),
            )
            .await
            .expect("put config record");

        for store in [&store_none, &store_v3] {
            let router = LogIngestRouter::with_rng(
                buffer_all(),
                Arc::clone(store),
                Arc::clone(&clock),
                overlay(),
                Arc::new(SeededRng::new(seed)),
                Arc::new(crate::pending_ack::PendingAckBudget::new(0)),
            );
            router
                .write(
                    tenant.clone(),
                    diverse_records(),
                    WriteMode::Buffered,
                    Duration::from_secs(5),
                )
                .await
                .expect("buffered write enqueues");
            router.flush_all().await;
        }

        let objs_none = collect_objects(store_none.as_ref()).await;
        let mut objs_v3 = collect_objects(store_v3.as_ref()).await;
        let before = objs_v3.len();
        objs_v3.retain(|(key, _)| key != &config);
        assert_eq!(objs_v3.len(), before - 1, "the config record is set aside");
        assert!(!objs_none.is_empty());
        assert_eq!(
            objs_none, objs_v3,
            "a record without fields 13 and 14 must not change a stored byte"
        );
    }

    /// Each per-shard sub-batch `partition_columnar` builds is exactly what
    /// `ColumnarLogBatch::from_records` would build from that shard's rows in row
    /// order (dynamic-column order and drop, stream-directory rebuild, dense
    /// slots). This is the structural invariant the byte-identity test relies
    /// on, checked directly so a partition bug is localized here rather than
    /// surfacing only as an opaque byte diff.
    #[test]
    fn partition_columnar_matches_from_records_per_shard() {
        let shard_count = 4u32;
        let records = diverse_records();
        let logrecords: Vec<LogRecord> = records.iter().map(to_logrecord).collect();
        let batch = ColumnarLogBatch::from_records(&logrecords);

        let mut expected: std::collections::HashMap<u32, Vec<LogRecord>> =
            std::collections::HashMap::new();
        for lr in &logrecords {
            let shard = shard_for_log(&lr.stream_id, shard_count);
            expected.entry(shard).or_default().push(lr.clone());
        }

        let parts = partition_columnar(batch, shard_count).expect("a valid batch partitions");
        let seen: std::collections::HashSet<u32> = parts.iter().map(|(s, _)| *s).collect();
        assert_eq!(
            seen.len(),
            parts.len(),
            "each shard appears at most once in the partition"
        );
        assert_eq!(
            seen,
            expected.keys().copied().collect(),
            "the partition covers exactly the shards the row path routes to"
        );

        for (shard, part) in parts {
            part.validate()
                .unwrap_or_else(|e| panic!("shard {shard}'s partition must validate: {e}"));
            let want = ColumnarLogBatch::from_records(&expected[&shard]);
            assert_eq!(
                part, want,
                "shard {shard}'s partition must equal from_records of its rows"
            );
        }
    }

    // ---- #2624: partition by move ----

    use proptest::prelude::*;

    /// The reference `partition_columnar` is checked against: the partition as
    /// it stood before #2624, which borrows the parent, clones every cell,
    /// residual list and stream blob, and builds no dictionaries. Kept as it
    /// was apart from its name and the cell type: it reads each dynamic cell
    /// back as an `AttrValue` through [`DynCells::value`] and rebuilds each
    /// shard's typed cells with [`DynCells::from_values`], where it once
    /// cloned the parent's `AttrValue` cells directly.
    pub(crate) fn cloning_partition_reference_pre_2624(
        batch: &ColumnarLogBatch,
        shard_count: u32,
    ) -> Vec<(u32, ColumnarLogBatch)> {
        // Per-shard accumulator: the sub-batch under construction, the parent stream
        // refs of its rows (remapped to dense child refs once all rows are seen),
        // and one dense (cells, validity) pair per parent dynamic column.
        struct Acc {
            out: ColumnarLogBatch,
            parent_refs: Vec<u32>,
            dyn_cells: Vec<Vec<AttrValue>>,
            dyn_validity: Vec<Bitmap>,
        }
        let ncol = batch.dyn_columns.len();
        let mut accs: HashMap<u32, Acc> = HashMap::new();

        // Dense-slot cursors into the parent's packed buffers, advanced once per row
        // (regardless of shard) so a present cell reads the correct dense slot.
        let mut trace_slot = 0usize;
        let mut span_slot = 0usize;
        let mut col_slot = vec![0usize; ncol];

        for row in 0..batch.num_rows {
            let stream_id = batch.stream_ids[batch.stream_refs[row] as usize];
            let shard = shard_for_log(&stream_id, shard_count);
            let acc = accs.entry(shard).or_insert_with(|| Acc {
                out: ColumnarLogBatch::new(),
                parent_refs: Vec::new(),
                dyn_cells: vec![Vec::new(); ncol],
                dyn_validity: vec![Bitmap::new(); ncol],
            });

            acc.out.num_rows += 1;
            acc.out.ts_ns.push(batch.ts_ns[row]);
            acc.out.observed_ts_ns.push(batch.observed_ts_ns[row]);
            acc.out.severity_num.push(batch.severity_num[row]);
            acc.out.flags.push(batch.flags[row]);
            acc.out.severity_text.push(batch.severity_text.get(row));
            acc.out.body.push(batch.body.get(row));

            if batch.trace_id_validity.get(row) {
                acc.out
                    .trace_id
                    .extend_from_slice(batch.trace_id_at(trace_slot));
                acc.out.trace_id_validity.push(true);
                trace_slot += 1;
            } else {
                acc.out.trace_id_validity.push(false);
            }
            if batch.span_id_validity.get(row) {
                acc.out
                    .span_id
                    .extend_from_slice(batch.span_id_at(span_slot));
                acc.out.span_id_validity.push(true);
                span_slot += 1;
            } else {
                acc.out.span_id_validity.push(false);
            }

            acc.out
                .residual_attrs
                .push(batch.residual_attrs[row].clone());
            acc.parent_refs.push(batch.stream_refs[row]);

            for (c, slot) in col_slot.iter_mut().enumerate() {
                let col = &batch.dyn_columns[c];
                if col.validity.get(row) {
                    acc.dyn_cells[c].push(col.cells.value(*slot).expect("a valid cell"));
                    acc.dyn_validity[c].push(true);
                    *slot += 1;
                } else {
                    acc.dyn_validity[c].push(false);
                }
            }
        }

        let mut result: Vec<(u32, ColumnarLogBatch)> = Vec::with_capacity(accs.len());
        for (shard, acc) in accs {
            let Acc {
                mut out,
                parent_refs,
                dyn_cells,
                dyn_validity,
            } = acc;

            // Stream directory: distinct parent refs ascending. The parent's
            // `stream_ids` are id-ascending, so ascending parent refs are
            // id-ascending too; rebuild them as dense child refs.
            let mut distinct: Vec<u32> = parent_refs.clone();
            distinct.sort_unstable();
            distinct.dedup();
            let mut child_ref_of: HashMap<u32, u32> = HashMap::with_capacity(distinct.len());
            for (child, &parent_ref) in distinct.iter().enumerate() {
                child_ref_of.insert(parent_ref, child as u32);
                out.stream_ids.push(batch.stream_ids[parent_ref as usize]);
                out.stream_attrs
                    .push(batch.stream_attrs[parent_ref as usize].clone());
            }
            out.stream_refs = parent_refs
                .iter()
                .map(|parent_ref| child_ref_of[parent_ref])
                .collect();

            // Dynamic columns: keep the parent's `(name, type)` order, dropping any
            // column the subset left all-absent.
            for (c, (cells, validity)) in dyn_cells.into_iter().zip(dyn_validity).enumerate() {
                if validity.count_present() == 0 {
                    continue;
                }
                out.dyn_columns.push(DynColumn {
                    name: batch.dyn_columns[c].name.clone(),
                    field_type: batch.dyn_columns[c].field_type,
                    cells: DynCells::from_values(batch.dyn_columns[c].field_type, &cells)
                        .expect("cells of the column's type"),
                    validity,
                });
            }

            result.push((shard, out));
        }
        result.sort_by_key(|(shard, _)| *shard);
        result
    }

    /// Partitions `batch` both ways and asserts each sub-batch validates and
    /// equals the cloning reference's whole, `dyn_col_dicts` included: the
    /// reference builds none, so a sub-batch carrying a dictionary fails here.
    fn assert_partition_matches_reference(
        batch: &ColumnarLogBatch,
        shard_count: u32,
    ) -> Vec<(u32, ColumnarLogBatch)> {
        let want = cloning_partition_reference_pre_2624(batch, shard_count);
        let got = partition_columnar(batch.clone(), shard_count).expect("a valid batch partitions");
        let got_shards: Vec<u32> = got.iter().map(|(s, _)| *s).collect();
        let want_shards: Vec<u32> = want.iter().map(|(s, _)| *s).collect();
        assert_eq!(got_shards, want_shards, "the same shards, ascending");
        for ((shard, part), (_, reference)) in got.iter().zip(&want) {
            part.validate().expect("every sub-batch validates");
            assert_eq!(
                part, reference,
                "shard {shard}: the moved sub-batch must equal the cloning reference's"
            );
        }
        got
    }

    fn partition_stream(host: u32) -> (ravel_types::logstream::LogStreamId, Vec<u8>) {
        let res: Vec<(String, AttrValue)> =
            vec![("host".to_string(), AttrValue::Str(format!("p{host}")))];
        (
            log_stream_id(&res, "scope", "", &[]),
            stream_attrs_bytes(&res, "scope", "", &[]),
        )
    }

    /// Three streams on three different shards of eight (so five shards get no
    /// rows) with 1, 4 and 9 rows, interleaved. Every row of a stream shares
    /// one timestamp. `only_first` is present on the first stream's rows only,
    /// so it is all-absent in the other two shards; `blob` holds a `Map` cell
    /// beside `Bytes` cells; trace and span ids alternate present and absent.
    fn uneven_records() -> Vec<LogRecord> {
        let shard_count = 8;
        let mut streams = Vec::new();
        let mut seen_shards = Vec::new();
        for host in 0.. {
            let (id, attrs) = partition_stream(host);
            let shard = shard_for_log(&id, shard_count);
            if !seen_shards.contains(&shard) {
                seen_shards.push(shard);
                streams.push((id, attrs));
            }
            if streams.len() == 3 {
                break;
            }
        }
        let rows_per_stream = [1usize, 4, 9];
        let mut order = Vec::new();
        let mut left = rows_per_stream;
        while left.iter().any(|&n| n > 0) {
            for (s, n) in left.iter_mut().enumerate().rev() {
                if *n > 0 {
                    order.push(s);
                    *n -= 1;
                }
            }
        }
        order
            .into_iter()
            .enumerate()
            .map(|(i, s)| {
                let (stream_id, stream_attrs) = streams[s].clone();
                let mut attrs = vec![
                    ("k_str".to_string(), AttrValue::Str(format!("v{}", i % 5))),
                    ("k_int".to_string(), AttrValue::I64(i as i64)),
                ];
                if s == 0 {
                    attrs.push(("only_first".to_string(), AttrValue::Str("x".to_string())));
                }
                if i % 2 == 0 {
                    attrs.push(("raw".to_string(), AttrValue::Bytes(vec![i as u8 % 3, 7])));
                }
                attrs.push((
                    "blob".to_string(),
                    if i % 4 == 0 {
                        AttrValue::Map(vec![("a".to_string(), AttrValue::I64(1))])
                    } else {
                        AttrValue::Bytes(vec![1, 2])
                    },
                ));
                if i % 3 == 0 {
                    attrs.push(("k_str".to_string(), AttrValue::Str(format!("dup{i}"))));
                }
                LogRecord {
                    stream_id,
                    stream_attrs,
                    ts_ns: 1_000 + s as i64,
                    observed_ts_ns: 2_000 + i as i64,
                    severity_num: (i % 24) as u8,
                    severity_text: format!("S{}", i % 2),
                    body: format!("body {i}"),
                    trace_id: (i % 2 == 0).then_some([i as u8; 16]),
                    span_id: (i % 3 != 0).then_some([i as u8; 8]),
                    flags: i as u32,
                    attrs,
                }
            })
            .collect()
    }

    /// The moving partition yields the cloning reference's sub-batches over
    /// several shards of uneven size, absent cells, a dynamic column present in
    /// only one shard, and shards that receive no rows. The parent carries
    /// dictionaries on Str, Bytes (one holding a `Map` cell) and I64 columns;
    /// no sub-batch carries any. The parent's residual lists and stream blobs
    /// reappear in the sub-batches at their original heap addresses: they were
    /// moved, not copied. Typed cells have no per-cell allocation to move; they
    /// are copied by row into each part's packed buffers.
    #[test]
    fn partition_columnar_moves_cells_and_drops_dictionaries() {
        let shard_count = 8u32;
        let records = uneven_records();
        let mut batch = ColumnarLogBatch::from_records(&records).with_dictionaries();

        // A producer dictionary in its own order, with an entry no id
        // references, for `k_str`; and one on the `I64` column, which the
        // writer never reads.
        let k_str = batch
            .dyn_columns
            .iter()
            .position(|c| c.name == "k_str")
            .expect("k_str column");
        let parent = batch.dyn_col_dicts[k_str]
            .clone()
            .expect("k_str dictionary");
        let mut distinct = parent.distinct.clone();
        distinct.reverse();
        distinct.insert(1, b"unreferenced".to_vec());
        let ids = parent
            .ids
            .iter()
            .map(|&id| {
                let bytes = &parent.distinct[id as usize];
                distinct.iter().position(|d| d == bytes).expect("entry") as u32
            })
            .collect();
        batch.dyn_col_dicts[k_str] = Some(StrColumnDict { distinct, ids });
        let k_int = batch
            .dyn_columns
            .iter()
            .position(|c| c.name == "k_int")
            .expect("k_int column");
        batch.dyn_col_dicts[k_int] = Some(StrColumnDict {
            distinct: vec![Vec::new()],
            ids: vec![0; batch.dyn_columns[k_int].cells.len()],
        });
        batch.validate().expect("the parent validates");
        assert_parent_dictionaries(&batch, &["k_str", "k_int", "raw", "blob"], "blob");

        let parts = assert_partition_matches_reference(&batch, shard_count);
        assert_eq!(parts.len(), 3, "three shards receive rows, five do not");
        let mut rows: Vec<usize> = parts.iter().map(|(_, p)| p.num_rows).collect();
        rows.sort_unstable();
        assert_eq!(rows, [1, 4, 9]);
        let with_only_first = parts
            .iter()
            .filter(|(_, p)| p.dyn_columns.iter().any(|c| c.name == "only_first"))
            .count();
        assert_eq!(with_only_first, 1, "only_first is dropped where all-absent");
        assert_no_child_dictionaries(parts.iter().map(|(s, p)| (*s, p)));

        let str_ptrs = |b: &ColumnarLogBatch| {
            let mut ptrs: Vec<usize> = b
                .stream_attrs
                .iter()
                .map(|a| a.as_ptr() as usize)
                .chain(
                    b.residual_attrs
                        .iter()
                        .filter(|r| !r.is_empty())
                        .map(|r| r.as_ptr() as usize),
                )
                .collect();
            ptrs.sort_unstable();
            ptrs
        };
        let parent_ptrs = str_ptrs(&batch);
        let parts = partition_columnar(batch, shard_count).expect("a valid batch partitions");
        let mut child_ptrs: Vec<usize> = parts.iter().flat_map(|(_, p)| str_ptrs(p)).collect();
        child_ptrs.sort_unstable();
        assert_eq!(
            child_ptrs, parent_ptrs,
            "every stream blob and residual list is moved, not reallocated"
        );
    }

    /// A column shorter than the rows it describes is refused with a typed
    /// error naming it, not dealt short. `write_columnar` validates first, so
    /// only a direct call reaches this.
    #[test]
    fn partition_columnar_refuses_a_short_column_instead_of_truncating() {
        type Shorten = fn(&mut ColumnarLogBatch);
        let short: [(&str, Shorten); 5] = [
            ("flags", |b| {
                b.flags.pop();
            }),
            ("residual_attrs", |b| {
                b.residual_attrs.pop();
            }),
            ("ts_ns", |b| {
                b.ts_ns.pop();
            }),
            ("trace_id", |b| {
                b.trace_id.truncate(b.trace_id.len() - 16);
            }),
            ("k_str", |b| {
                if let Some(c) = b.dyn_columns.iter_mut().find(|c| c.name == "k_str") {
                    let mut shorter = DynCells::new(c.field_type);
                    for slot in 0..c.cells.len() - 1 {
                        shorter.push_from(&c.cells, slot).expect("same type");
                    }
                    c.cells = shorter;
                }
            }),
        ];
        for (column, shorten) in short {
            let mut batch = ColumnarLogBatch::from_records(&uneven_records());
            shorten(&mut batch);
            match partition_columnar(batch, 8) {
                Err(LogSegError::MalformedColumnarBatch(message)) => assert!(
                    message.contains(column),
                    "the error names {column}: {message}"
                ),
                other => panic!("a short {column} must be refused, got {other:?}"),
            }
        }
    }

    /// Records for the property test: few streams and attribute names, so
    /// streams repeat, timestamps tie, and columns are partly present; values
    /// mix Str, Bytes, I64 and a Map that shares the Bytes column.
    fn partition_record_strategy() -> impl Strategy<Value = LogRecord> {
        let value = prop_oneof![
            "[a-c]{1,2}".prop_map(AttrValue::Str),
            proptest::collection::vec(0u8..3, 1..3).prop_map(AttrValue::Bytes),
            (0i64..3).prop_map(AttrValue::I64),
            ("[a-b]", 0i64..2).prop_map(|(k, v)| AttrValue::Map(vec![(k, AttrValue::I64(v))])),
        ];
        (
            0u32..6,
            0i64..3,
            proptest::collection::vec(("[a-d]", value), 0..5),
            proptest::option::of(any::<[u8; 16]>()),
            proptest::option::of(any::<[u8; 8]>()),
            "[a-z]{0,4}",
            any::<u32>(),
        )
            .prop_map(|(host, ts_ns, attrs, trace_id, span_id, body, flags)| {
                let (stream_id, stream_attrs) = partition_stream(host);
                LogRecord {
                    stream_id,
                    stream_attrs,
                    ts_ns,
                    observed_ts_ns: ts_ns,
                    severity_num: (flags % 24) as u8,
                    severity_text: String::new(),
                    body,
                    trace_id,
                    span_id,
                    flags,
                    attrs,
                }
            })
    }

    proptest! {
        /// The moving partition equals the cloning reference over generated
        /// batches and shard counts, with and without dictionaries.
        #[test]
        fn partition_columnar_matches_the_cloning_reference(
            records in proptest::collection::vec(partition_record_strategy(), 0..40),
            shard_count in 1u32..9,
            dictionaries in any::<bool>(),
        ) {
            let mut batch = ColumnarLogBatch::from_records(&records);
            if dictionaries {
                batch = batch.with_dictionaries();
            }
            assert_partition_matches_reference(&batch, shard_count);
        }
    }

    /// The stored objects do not change when the moving partition replaces the
    /// cloning one: the same batch, carrying dictionaries on `k_str` (Str),
    /// `raw` (Bytes) and `nested` (`Map` cells in a Bytes column), written
    /// through each partition by two routers with one seed and one pinned
    /// clock gives byte-identical objects, and no shard's part carries a
    /// dictionary. Rows tie on `(stream, ts)`, so a partition that reordered
    /// rows within a shard would change bytes.
    #[tokio::test]
    async fn moved_partition_writes_the_same_objects_as_the_cloning_reference() {
        let seed = 0x00C0_FFEE_u64;
        let clock: Arc<dyn Clock> = Arc::new(FixedClock(1_700_000_000_000_000_000));
        let tenant = TenantId::new("acme");
        let records: Vec<LogRecord> = diverse_records()
            .into_iter()
            .enumerate()
            .map(|(i, mut r)| {
                let res: Vec<(String, AttrValue)> = vec![
                    (
                        "service.name".to_string(),
                        AttrValue::Str("api".to_string()),
                    ),
                    ("host".to_string(), AttrValue::Str(format!("h{}", i % 6))),
                ];
                r.stream_id = log_stream_id(&res, "scope", "", &[]);
                r.stream_attrs = stream_attrs_bytes(&res, "scope", "", &[]).into();
                r.ts_ns = 1_000 + (i / 12) as i64;
                let mut record = to_logrecord(&r);
                record
                    .attrs
                    .push(("raw".to_string(), AttrValue::Bytes(vec![(i % 3) as u8, 4])));
                record
            })
            .collect();
        let batch = ColumnarLogBatch::from_records(&records).with_dictionaries();
        assert_parent_dictionaries(&batch, &["k_str", "raw", "nested"], "nested");

        let parts = partition_columnar(batch.clone(), 4).expect("a valid batch partitions");
        assert!(parts.len() > 1, "the fixture spans several shards");
        assert_no_child_dictionaries(parts.iter().map(|(s, p)| (*s, p)));

        let router = |store: &Arc<dyn ObjectStoreBackend>| {
            LogIngestRouter::with_rng(
                buffer_all(),
                Arc::clone(store),
                Arc::clone(&clock),
                overlay(),
                Arc::new(SeededRng::new(seed)),
                Arc::new(crate::pending_ack::PendingAckBudget::new(0)),
            )
        };
        let store_ref: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let router_ref = router(&store_ref);
        let _ = router_ref
            .submit_columnar_partitioned(
                tenant.clone(),
                batch.clone(),
                WriteMode::Buffered,
                Duration::from_secs(5),
                None,
                |b, n| Ok(cloning_partition_reference_pre_2624(&b, n)),
            )
            .await
            .expect("reference write enqueues");
        router_ref.flush_all().await;

        let store_new: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let router_new = router(&store_new);
        router_new
            .write_columnar(tenant, batch, WriteMode::Buffered, Duration::from_secs(5))
            .await
            .expect("moving write enqueues");
        router_new.flush_all().await;

        let objs_ref = collect_objects(store_ref.as_ref()).await;
        let objs_new = collect_objects(store_new.as_ref()).await;
        assert!(
            objs_ref.len() > parts.len(),
            "one data object per shard plus commit records, got {}",
            objs_ref.len()
        );
        assert_eq!(
            objs_ref, objs_new,
            "the moving partition must not change a stored byte"
        );
    }

    /// Asserts two stores' objects have the same keys and the same bytes,
    /// naming the first object that differs.
    pub(crate) fn assert_same_objects(want: &[(String, Vec<u8>)], got: &[(String, Vec<u8>)]) {
        let keys = |objs: &[(String, Vec<u8>)]| -> Vec<String> {
            objs.iter().map(|(key, _)| key.clone()).collect()
        };
        assert_eq!(keys(got), keys(want), "the same object keys");
        for ((key, want), (_, got)) in want.iter().zip(got) {
            assert!(
                got == want,
                "object {key} differs from the cloning reference's"
            );
        }
    }

    /// Asserts the parent `batch` carries a dictionary on each of `columns`,
    /// and that `map_column`, one of them, holds a `Map` cell.
    pub(crate) fn assert_parent_dictionaries(
        batch: &ColumnarLogBatch,
        columns: &[&str],
        map_column: &str,
    ) {
        assert!(columns.contains(&map_column), "{map_column} is listed");
        for name in columns {
            let kept = batch
                .dyn_columns
                .iter()
                .position(|c| c.name == *name)
                .map(|i| batch.dyn_col_dicts.get(i).is_some_and(Option::is_some));
            assert_eq!(kept, Some(true), "the parent carries {name}'s dictionary");
        }
        let has_map = batch
            .dyn_columns
            .iter()
            .filter(|c| c.name == map_column)
            .any(|c| match &c.cells {
                DynCells::Bytes(b) => b.nested.iter().any(|(_, v)| matches!(v, AttrValue::Map(_))),
                _ => false,
            });
        assert!(has_map, "the parent's {map_column} holds a Map cell");
    }

    /// Asserts no part carries a dictionary: the split drops them all.
    pub(crate) fn assert_no_child_dictionaries<'a>(
        parts: impl IntoIterator<Item = (u32, &'a ColumnarLogBatch)>,
    ) {
        for (shard, part) in parts {
            assert!(
                part.dyn_col_dicts.is_empty(),
                "shard {shard}: a part carries no dictionaries, got {:?}",
                part.dyn_col_dicts
            );
        }
    }

    /// Two writes over the same 24 streams, every row at one timestamp, so
    /// rows tie on `(stream, ts)` within and across writes and a flush that
    /// merged them in another order would change bytes. Both carry the
    /// dictionaries `with_dictionaries` derives on `k_str` and `svc` (Str) and
    /// on `raw` and `blob` (Bytes), except that the second has none on
    /// `k_str`. `blob` holds a `Map` cell every fifth row.
    pub(crate) fn dictionary_writes() -> Vec<ColumnarLogBatch> {
        (0..2u32)
            .map(|w| {
                let records: Vec<LogRecord> = (0..48u32)
                    .map(|i| {
                        let res: Vec<(String, AttrValue)> = vec![
                            (
                                "service.name".to_string(),
                                AttrValue::Str("api".to_string()),
                            ),
                            ("host".to_string(), AttrValue::Str(format!("m{}", i % 24))),
                        ];
                        let blob = if (i + w) % 5 == 0 {
                            AttrValue::Map(vec![("a".to_string(), AttrValue::I64(i64::from(w)))])
                        } else {
                            AttrValue::Bytes(vec![(i % 2) as u8, 5])
                        };
                        LogRecord {
                            stream_id: log_stream_id(&res, "scope", "", &[]),
                            stream_attrs: stream_attrs_bytes(&res, "scope", "", &[]),
                            ts_ns: 1_000,
                            observed_ts_ns: 2_000 + i64::from(i),
                            severity_num: (i % 24) as u8,
                            severity_text: "INFO".to_string(),
                            body: format!("w{w} row {i}"),
                            trace_id: (i % 2 == 0).then_some([i as u8; 16]),
                            span_id: (i % 3 == 0).then_some([(i + w) as u8; 8]),
                            flags: i,
                            attrs: vec![
                                (
                                    "k_str".to_string(),
                                    AttrValue::Str(format!("v{}", (i + w) % 7)),
                                ),
                                ("svc".to_string(), AttrValue::Str(format!("s{}", i % 3))),
                                (
                                    "raw".to_string(),
                                    AttrValue::Bytes(vec![((i + w) % 4) as u8, 9]),
                                ),
                                ("blob".to_string(), blob),
                                ("k_int".to_string(), AttrValue::I64(i64::from(i))),
                            ],
                        }
                    })
                    .collect();
                let mut batch = ColumnarLogBatch::from_records(&records).with_dictionaries();
                if w == 1 {
                    let k_str = batch
                        .dyn_columns
                        .iter()
                        .position(|c| c.name == "k_str")
                        .expect("k_str column");
                    batch.dyn_col_dicts[k_str] = None;
                }
                batch.validate().expect("the write validates");
                batch
            })
            .collect()
    }

    /// Two columnar writes merged into each shard's buffer and written by one
    /// flush per shard store the same objects whether the router partitions
    /// them by move or with the cloning reference. Both writes carry
    /// dictionaries on Str and Bytes columns, one of them holding a `Map`
    /// cell; no part of either carries one.
    #[tokio::test]
    async fn merged_columnar_writes_store_the_same_objects_as_the_cloning_reference() {
        let seed = 0x00C0_FFEE_u64;
        let clock: Arc<dyn Clock> = Arc::new(FixedClock(1_700_000_000_000_000_000));
        let shard_count = buffer_all().shard_count;
        let writes = dictionary_writes();
        for write in &writes {
            assert_parent_dictionaries(write, &["svc", "raw", "blob"], "blob");
        }

        let parts: Vec<Vec<(u32, ColumnarLogBatch)>> = writes
            .iter()
            .map(|w| partition_columnar(w.clone(), shard_count).expect("a valid batch partitions"))
            .collect();
        let shards_of = |parts: &[(u32, ColumnarLogBatch)]| -> Vec<u32> {
            parts.iter().map(|(s, _)| *s).collect()
        };
        let shards = shards_of(&parts[0]);
        assert!(shards.len() > 1, "the writes span several shards");
        assert_eq!(
            shards_of(&parts[1]),
            shards,
            "both writes reach the same shards"
        );
        for write_parts in &parts {
            assert_no_child_dictionaries(write_parts.iter().map(|(s, p)| (*s, p)));
        }

        let tenant = TenantId::new("acme");
        let router = |store: &Arc<dyn ObjectStoreBackend>| {
            LogIngestRouter::with_rng(
                buffer_all(),
                Arc::clone(store),
                Arc::clone(&clock),
                overlay(),
                Arc::new(SeededRng::new(seed)),
                Arc::new(crate::pending_ack::PendingAckBudget::new(0)),
            )
        };
        let store_ref: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let router_ref = router(&store_ref);
        for batch in &writes {
            let _ = router_ref
                .submit_columnar_partitioned(
                    tenant.clone(),
                    batch.clone(),
                    WriteMode::Buffered,
                    Duration::from_secs(5),
                    None,
                    |b, n| Ok(cloning_partition_reference_pre_2624(&b, n)),
                )
                .await
                .expect("reference write enqueues");
        }
        router_ref.flush_all().await;

        let store_new: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let router_new = router(&store_new);
        for batch in writes {
            router_new
                .write_columnar(
                    tenant.clone(),
                    batch,
                    WriteMode::Buffered,
                    Duration::from_secs(5),
                )
                .await
                .expect("moving write enqueues");
        }
        router_new.flush_all().await;

        let objs_ref = collect_objects(store_ref.as_ref()).await;
        let objs_new = collect_objects(store_new.as_ref()).await;
        let commits = objs_ref
            .iter()
            .filter(|(key, _)| key.contains("/c/"))
            .count();
        assert_eq!(
            commits,
            shards.len(),
            "one flush per shard, so each shard's two writes share one object"
        );
        assert_same_objects(&objs_ref, &objs_new);
    }

    /// Issue #3533: a strict write records one `request` observation, one
    /// `shard_skew` observation only when it reached more than one shard, and
    /// one `queued` observation per strict waiter (one per shard it reached).
    async fn strict_ack_counts(shard_count: u32) -> (usize, crate::LogLatencySnapshot) {
        let router = LogIngestRouter::new(
            IngestConfig {
                shard_count,
                target_bytes: 1,
                max_flush_delay: Duration::from_secs(3600),
                ..IngestConfig::default()
            },
            Arc::new(MemoryStore::new()),
            Arc::new(FixedClock(1_700_000_000_000_000_000)),
            Arc::new(crate::pending_ack::PendingAckBudget::new(0)),
        );
        let receipt = router
            .write(
                TenantId::new("acme"),
                diverse_records(),
                WriteMode::Strict,
                Duration::from_secs(30),
            )
            .await
            .expect("strict write commits");
        let latency = router.metrics.snapshot().latency;
        router.shutdown().await;
        (receipt.tokens.len(), latency)
    }

    #[tokio::test]
    async fn a_multi_shard_strict_write_records_request_and_shard_skew() {
        let (shards, latency) = strict_ack_counts(2).await;
        assert_eq!(shards, 2, "the records reach both shards");
        assert_eq!(latency.strict_ack(StrictAckPhase::Request).count(), 1);
        assert_eq!(latency.strict_ack(StrictAckPhase::ShardSkew).count(), 1);
        assert_eq!(
            latency.strict_ack(StrictAckPhase::Queued).count(),
            2,
            "one strict waiter per shard"
        );
    }

    #[tokio::test]
    async fn a_single_shard_strict_write_records_no_shard_skew() {
        let (shards, latency) = strict_ack_counts(1).await;
        assert_eq!(shards, 1);
        assert_eq!(latency.strict_ack(StrictAckPhase::Request).count(), 1);
        assert_eq!(latency.strict_ack(StrictAckPhase::ShardSkew).count(), 0);
        assert_eq!(latency.strict_ack(StrictAckPhase::Queued).count(), 1);
    }

    /// A one-shard router whose shard's mailbox holds one message and never
    /// flushes on its own.
    fn one_slot_router() -> LogIngestRouter {
        LogIngestRouter::new(
            IngestConfig {
                shard_count: 1,
                channel_depth: 1,
                ..buffer_all()
            },
            Arc::new(MemoryStore::new()),
            Arc::new(crate::clock::SystemClock),
            Arc::new(PendingAckBudget::new(0)),
        )
    }

    /// The three ways a write reaches a shard's mailbox.
    #[derive(Debug, Clone, Copy)]
    enum SendPath {
        Rows,
        Columnar,
        Pieces,
    }

    impl SendPath {
        const ALL: [SendPath; 3] = [SendPath::Rows, SendPath::Columnar, SendPath::Pieces];

        /// Sends `rows` rows of tenant `acme`; `None` for an accepted write.
        async fn send(
            self,
            router: &LogIngestRouter,
            rows: usize,
            mode: WriteMode,
        ) -> Option<LogWriteError> {
            let tenant = ravel_types::TenantId::new("acme");
            let deadline = Duration::from_secs(30);
            let records = diverse_records()[..rows].to_vec();
            let batch = || ColumnarLogBatch::try_from_rows(&records).expect("a batch");
            let submitted = match self {
                SendPath::Rows => router.submit(tenant, records, mode, deadline).await,
                SendPath::Columnar => {
                    router
                        .submit_columnar(tenant, batch(), mode, deadline)
                        .await
                }
                SendPath::Pieces => router
                    .submit_pieces(tenant, 1, vec![(0, batch())], mode, deadline, None)
                    .await
                    .map_err(|err| match err {
                        SubmitPiecesError::Refused(err) => err,
                        SubmitPiecesError::ShardCountMismatch(_) => panic!("one shard routes"),
                    }),
            };
            match submitted {
                Ok(submitted) => submitted.acks().await.err(),
                Err(err) => Some(err),
            }
        }
    }

    /// The gauge of rows acknowledged and not yet written rises before the
    /// enqueue and falls again when the request future is dropped while it
    /// waits on a full mailbox, on each send path. The actor shares the test's
    /// thread, so it takes nothing between the first write's enqueue and the
    /// drop.
    #[tokio::test]
    async fn a_buffered_write_dropped_on_a_full_mailbox_lowers_the_unwritten_gauge() {
        for path in SendPath::ALL {
            let router = one_slot_router();
            let gauge = || router.metrics().acked_rows().unwritten_signed();
            let refused = path.send(&router, 3, WriteMode::Buffered).await;
            assert!(refused.is_none(), "{path:?}: the mailbox had room");
            assert_eq!(gauge(), 3, "{path:?}");

            let mut waiting = Box::pin(path.send(&router, 4, WriteMode::Buffered));
            assert!(
                futures::poll!(waiting.as_mut()).is_pending(),
                "{path:?}: the mailbox is full"
            );
            assert_eq!(gauge(), 7, "{path:?}: raised before the enqueue completes");
            drop(waiting);
            assert_eq!(gauge(), 3, "{path:?}");

            router.flush_all().await;
            let snap = router.metrics_snapshot();
            assert_eq!(
                snap.buffered_records_total, 3,
                "{path:?}: the shard never got the rest"
            );
            assert_eq!(snap.acked_rows, Default::default(), "{path:?}");
            assert_eq!(gauge(), 0, "{path:?}");
            router.shutdown().await;
        }
    }

    /// The gauge falls again when the enqueue returns an error, on each send
    /// path: the shard closes its mailbox while the buffered write waits for
    /// room. The strict write queued ahead of it takes the slot the actor
    /// frees by receiving `Shutdown`, so the buffered write is still waiting
    /// at the close.
    #[tokio::test]
    async fn a_buffered_write_whose_enqueue_fails_lowers_the_unwritten_gauge() {
        for path in SendPath::ALL {
            let router = one_slot_router();
            let gauge = || router.metrics().acked_rows().unwritten_signed();
            let tenant = ravel_types::TenantId::new("acme");
            let set = router
                .active_set(tenant.hash(), crate::clock::SystemClock.now_ns())
                .await
                .expect("active set");
            let (done, answered) = oneshot::channel();
            assert!(
                set[0].tx.try_send(LogShardMsg::Shutdown { done }).is_ok(),
                "the mailbox had room"
            );
            let mut strict = Box::pin(path.send(&router, 2, WriteMode::Strict));
            assert!(futures::poll!(strict.as_mut()).is_pending());
            assert_eq!(
                gauge(),
                0,
                "{path:?}: a strict write is not acknowledged before its commit"
            );
            let mut buffered = Box::pin(path.send(&router, 4, WriteMode::Buffered));
            assert!(futures::poll!(buffered.as_mut()).is_pending());
            assert_eq!(gauge(), 4, "{path:?}");

            let (strict, buffered) = tokio::join!(strict, buffered);
            for refused in [strict, buffered] {
                assert!(
                    matches!(refused, Some(LogWriteError::ShardUnavailable)),
                    "{path:?}: {refused:?}"
                );
            }
            answered.await.expect("Shutdown answered");
            assert_eq!(gauge(), 0, "{path:?}");
            assert_eq!(router.metrics_snapshot().acked_rows, Default::default());
        }
    }
}

/// The commit-area Antithesis properties at the logs router's sites
/// (ADR-4326), against the capture record of the invariants lane.
#[cfg(test)]
#[allow(clippy::expect_used)]
mod invariant_tests {
    use std::sync::Arc;
    use std::time::Duration;

    use ravel_object_store::ObjectStoreBackend;
    use ravel_object_store::memory::MemoryStore;
    use ravel_otlp::logs_normalize::NormalizedLogRecord;
    use ravel_types::{CommitToken, TenantId};
    use tokio::sync::oneshot;

    use super::LogIngestRouter;
    use crate::clock::Clock;
    use crate::compat_signal_tests::ManualClock;
    use crate::router::invariant_capture;
    use crate::{IngestConfig, PendingAckBudget, WriteMode};

    const STRICT_LOGS_ACK: &str = "commit: a strict logs ack names a durable commit record";
    const ONE_IDENTITY_ONE_CONTENT: &str = "commit: one commit identity holds one content hash";
    const ACK_BOUND: Duration = Duration::from_secs(30);

    /// A one-shard strict logs router that flushes on every write, with the
    /// production identity source.
    fn one_shard_logs(
        store: Arc<dyn ObjectStoreBackend>,
        clock: Arc<ManualClock>,
    ) -> LogIngestRouter {
        LogIngestRouter::new(
            IngestConfig {
                shard_count: 1,
                target_bytes: 1,
                max_flush_delay: Duration::from_secs(3600),
                ..IngestConfig::default()
            },
            store,
            clock,
            Arc::new(PendingAckBudget::new(0)),
        )
    }

    /// One log record on one stream, with `body`.
    fn record(body: &str) -> NormalizedLogRecord {
        use ravel_types::logstream::{AttrValue, log_stream_id};
        let res = vec![("host".to_string(), AttrValue::Str("h0".to_string()))];
        NormalizedLogRecord {
            stream_id: log_stream_id(&res, "scope", "", &[]),
            stream_attrs: ravel_logseg::stream_attrs_bytes(&res, "scope", "", &[]).into(),
            ts_ns: 1_000,
            observed_ts_ns: 1_000,
            severity_num: 9,
            severity_text: "INFO".to_string(),
            body: body.to_string(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: Vec::new(),
        }
    }

    /// The router returns whatever token a shard acks; the property reads the
    /// store. A real commit's ack holds it; an ack naming a seq the shard
    /// never committed makes it false although the receipt is Ok.
    #[tokio::test]
    async fn a_strict_logs_ack_naming_no_commit_record_breaks_the_strict_ack_property() {
        if !invariant_capture::capturing() {
            return;
        }
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let clock = ManualClock::new();
        let router = one_shard_logs(Arc::clone(&store), Arc::clone(&clock));
        let tenant = TenantId::new("strict-logs-ack-broken");
        let receipt = router
            .write(
                tenant.clone(),
                vec![record("committed")],
                WriteMode::Strict,
                ACK_BOUND,
            )
            .await
            .expect("strict write");
        let committed = receipt.tokens[0].clone();

        let broken = CommitToken {
            seq: committed.seq + 1,
            ..committed.clone()
        };
        let (ack, ack_rx) = oneshot::channel();
        ack.send(Ok(broken.clone())).expect("ack sent");
        let acked = router
            .await_strict_acks(
                &Arc::new(Vec::new()),
                tenant.hash(),
                vec![0],
                vec![ack_rx],
                ACK_BOUND,
                clock.now_ns(),
            )
            .await
            .expect("the router returns what the shard acked");
        assert_eq!(acked.tokens, vec![broken.clone()]);

        let evaluations = invariant_capture::evaluations(STRICT_LOGS_ACK, &tenant.hash().to_hex());
        assert_eq!(evaluations.len(), 2, "{evaluations:?}");
        assert!(evaluations[0].0, "{evaluations:?}");
        assert!(
            evaluations[0].1.contains(&committed.encode()),
            "{evaluations:?}"
        );
        assert!(!evaluations[1].0, "{evaluations:?}");
        assert!(
            evaluations[1].1.contains(&broken.encode()),
            "{evaluations:?}"
        );
        router.shutdown().await;
    }

    /// Two routers over one store, each with the production identity source,
    /// commit two different records for one tenant and shard: each writer
    /// draws its own identity, so the records land under distinct commit keys
    /// and no commit PUT finds its key present.
    #[tokio::test]
    async fn two_routers_draw_distinct_writer_identities() {
        if !invariant_capture::capturing() {
            return;
        }
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let clock = ManualClock::new();
        let first = one_shard_logs(Arc::clone(&store), Arc::clone(&clock));
        let second = one_shard_logs(Arc::clone(&store), Arc::clone(&clock));
        let tenant = TenantId::new("one-identity-two-routers-holds");
        let a = first
            .write(
                tenant.clone(),
                vec![record("first")],
                WriteMode::Strict,
                ACK_BOUND,
            )
            .await
            .expect("the first router commits");
        let b = second
            .write(
                tenant.clone(),
                vec![record("second")],
                WriteMode::Strict,
                ACK_BOUND,
            )
            .await
            .expect("the second router commits");
        assert_ne!(a.tokens[0].writer_id, b.tokens[0].writer_id);
        let evaluations =
            invariant_capture::evaluations(ONE_IDENTITY_ONE_CONTENT, &tenant.hash().to_hex());
        assert!(evaluations.is_empty(), "{evaluations:?}");
        first.shutdown().await;
        second.shutdown().await;
    }

    /// `commit/mismatched-identity-idempotent` pins the writer identity where
    /// the router draws it and skips the hash compare. Two routers with the
    /// production identity source and no test-side pin then commit different
    /// records under one commit key, and the second is told it published.
    #[tokio::test]
    async fn mutant_pinned_writer_identity_breaks_one_identity_one_content_across_two_routers() {
        let Some(_mutant) =
            invariant_capture::scoped_mutant("commit/mismatched-identity-idempotent")
        else {
            return;
        };
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let clock = ManualClock::new();
        let first = one_shard_logs(Arc::clone(&store), Arc::clone(&clock));
        let second = one_shard_logs(Arc::clone(&store), Arc::clone(&clock));
        let tenant = TenantId::new("one-identity-two-routers-mutant");
        let a = first
            .write(
                tenant.clone(),
                vec![record("first")],
                WriteMode::Strict,
                ACK_BOUND,
            )
            .await
            .expect("the first router commits");
        let b = second
            .write(
                tenant.clone(),
                vec![record("second")],
                WriteMode::Strict,
                ACK_BOUND,
            )
            .await
            .expect("the mutant reports the second content published");
        assert_eq!(a.tokens, b.tokens, "both routers wrote under one identity");

        let evaluations =
            invariant_capture::evaluations(ONE_IDENTITY_ONE_CONTENT, &tenant.hash().to_hex());
        assert!(
            evaluations.iter().any(|(held, _)| !held),
            "OneIdentityOneContent never evaluated false under the mutant: {evaluations:?}"
        );
        first.shutdown().await;
        second.shutdown().await;
    }
}
