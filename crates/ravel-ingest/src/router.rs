//! Owns the shard actors and fans writes out to them
//! (docs/ingest.md "Structure").

use std::collections::HashMap;
use std::sync::atomic::AtomicI64;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use ravel_commit::rng::{RngSource, SystemRng};
use ravel_object_store::{ObjectStoreBackend, StoreError};
use ravel_otlp::NormalizedPoint;
use ravel_types::{CommitToken, Signal, TenantHash, TenantId, shard_for};
use tokio::sync::{mpsc, oneshot};

use crate::budget::{BufferBudgetCeiling, IngestByteBudget, IngestByteBudgetLimit, ShardCharges};
use crate::clock::Clock;
use crate::compat::{CompatSlot, IngestCompatPolicy, PublishLifetimeAboveCompat};
use crate::config::IngestConfig;
use crate::deferral::DeferralCapFlag;
use crate::delta::{DeltaRefusal, rseg_admits_delta};
use crate::error::WriteError;
use crate::format_floor::{FormatFamily, FormatFloorPolicy};
use crate::generation::{
    BucketCompatCache, DEFAULT_REFRESH_INTERVAL_NS, FlushScope, GenerationSwitch, LiveSender,
    SwitchScope, WriteRoute,
};
use crate::metrics::{IngestMetrics, IngestMetricsSnapshot};
use crate::pending_ack::{PendingAckBudget, PendingAckPermit};
use crate::shard::{ShardActor, ShardMsg};
#[cfg(feature = "stage-timing")]
use crate::stage_timing::{MetricStage, MetricStageTimings};
use crate::value::{IngestExemplar, IngestPoint};
#[cfg(feature = "flush-input-bytes")]
use crate::write_gate::FlushInputBytes;
use crate::write_gate::WriteGateSlot;
use ravel_cpu_gate::WriteGate;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteMode {
    /// Ack only after every involved shard's flush has both its data object
    /// and commit record durably stored.
    Strict,
    /// The same acknowledgement contract as [`WriteMode::Strict`], with the
    /// flush opened on arrival instead of on the age tick (ADR-2793 decision
    /// 2): each involved shard flushes the tenant's buffer inside the write
    /// handler when the tenant has no flush in flight there, and otherwise
    /// flushes it when the in-flight one is reaped.
    StrictArrival,
    /// Ack at enqueue; never durable on its own (docs/consistency-model.md).
    Buffered,
}

/// One token per shard the request's points flushed through. Empty in
/// buffered mode, or if the request carried no points.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WriteReceipt {
    pub tokens: Vec<CommitToken>,
}

/// A write enqueued to every involved shard but not yet acknowledged
/// (ADR-2793 decision 4), returned by [`IngestRouter::submit`] and its
/// `submit_*` siblings. [`Self::acks`] is the other half of what
/// [`IngestRouter::write`] used to do in one step.
///
/// Holds the strict-mode pending-ack permit this submit took, or the one a
/// pre-admitted write brought in through [`IngestRouter::submit_admitted`],
/// released as [`crate::PendingAckPermit`] states.
#[must_use = "a submitted strict write is only acknowledged once acks() resolves"]
pub struct Submitted<'a> {
    router: &'a IngestRouter,
    state: SubmittedState,
}

enum SubmittedState {
    /// Buffered mode, or a write with no points and no exemplars: already
    /// resolved, nothing to await.
    Done(WriteReceipt),
    /// Strict mode with at least one shard's ack outstanding.
    Pending {
        /// Parallel to `ack_rxs`: the (shard, incarnation) each receiver
        /// belongs to.
        ack_shards: Vec<(u32, u64)>,
        ack_rxs: Vec<oneshot::Receiver<Result<CommitToken, WriteError>>>,
        ack_deadline: Duration,
        set: Arc<Vec<ShardHandle>>,
        /// The written tenant, which names the commit records the acks' tokens
        /// point at.
        tenant_hash: TenantHash,
        /// Held until `acks()` resolves, its deadline elapses, or this value
        /// is dropped; never read directly.
        _permit: Option<PendingAckPermit>,
    },
}

/// One shard's failed part of a strict write, as [`Submitted::acks`] weighs it.
struct ShardFailure {
    error: WriteError,
    /// The (shard, incarnation) whose ack was dropped unanswered; `None` for
    /// an error the shard itself returned.
    death: Option<(u32, u64)>,
}

impl Submitted<'_> {
    /// Awaits every involved shard's strict ack within the `ack_deadline`
    /// duration captured at submit; the clock starts at the first poll of
    /// this future, so [`IngestRouter::write`], which polls it at once,
    /// keeps the deadline it always had.
    /// Returns a receipt with one token per shard that acked durable, maps a
    /// deadline elapse to [`WriteError::AckTimeout`], and otherwise answers a
    /// write that failed on any shard with its first retryable shard error in
    /// shard order, or with its first shard error when none is retryable,
    /// wrapped in [`WriteError::PartialWrite`] when a sibling shard committed
    /// (issue #1130/#296). A buffered submit's `acks()` returns the empty
    /// receipt immediately: there was never anything to await.
    pub async fn acks(self) -> Result<WriteReceipt, WriteError> {
        let router = self.router;
        let (ack_shards, ack_rxs, ack_deadline, set, tenant_hash, _permit) = match self.state {
            SubmittedState::Done(receipt) => return Ok(receipt),
            SubmittedState::Pending {
                ack_shards,
                ack_rxs,
                ack_deadline,
                set,
                tenant_hash,
                _permit,
            } => (ack_shards, ack_rxs, ack_deadline, set, tenant_hash, _permit),
        };

        // `join_all` preserves input order, so `joined[i]` is `ack_shards[i]`.
        // On a deadline elapse the whole `join_all` future is dropped, so no
        // per-shard ack is observed: `AckTimeout` carries no recovered tokens
        // (a sibling that committed inside the elapsed window is unknowable
        // here, and reporting an unresolved ack as durable would be wrong).
        let joined = tokio::time::timeout(ack_deadline, futures::future::join_all(ack_rxs))
            .await
            .map_err(|_| WriteError::AckTimeout)?;

        // Every ack resolved. Scan them all: collect every shard that acked a
        // durable commit (issue #1130), and choose the error that answers for
        // the request: the first retryable shard error in shard order, or the
        // first shard error when none is retryable. A client drops the whole
        // batch on a non-retryable answer, and with it the rows of the shard
        // whose failure a resend would have repaired. `AckTimeout` above
        // replaces every shard result and is itself retryable, so it agrees
        // with this rule.
        //
        // A shard whose ack failed to resolve (`RecvError`: the actor panicked
        // mid-flush) is NOT a durable write and contributes no token; its
        // (shard, incarnation) travels with the error so the death is observed
        // against the exact incarnation this write sent on.
        let mut durable = Vec::with_capacity(joined.len());
        let mut failure: Option<ShardFailure> = None;
        for ((shard, incarnation), result) in ack_shards.into_iter().zip(joined) {
            let candidate = match result {
                Ok(Ok(token)) => {
                    durable.push(token);
                    continue;
                }
                Ok(Err(error)) => ShardFailure { error, death: None },
                Err(_) => ShardFailure {
                    error: WriteError::ShardUnavailable,
                    death: Some((shard, incarnation)),
                },
            };
            let answers = match &failure {
                None => true,
                Some(held) => !held.error.is_retryable() && candidate.error.is_retryable(),
            };
            if answers {
                failure = Some(candidate);
            }
        }

        // Every token about to reach the caller names a commit record in the
        // store; a HEAD is the evidence, not the shard's ack. The HEAD is
        // raced against `EVIDENCE_HEAD_TIMEOUT` on the injected clock, so a
        // stalled store cannot hang the ack in an instrumented run; a read
        // that gives up evaluates nothing. The outer `inv_sometimes!` keeps
        // the whole evidence read inside an assertion the default build
        // compiles out, leaving `tenant_hash` and `durable` unread.
        let _ = tenant_hash;
        ravel_invariant::inv_sometimes!(
            match commit_records_exist(
                router.store.as_ref(),
                &tenant_hash,
                router.signal,
                &durable,
                || router
                    .clock
                    .sleep(ravel_commit::publish::EVIDENCE_HEAD_TIMEOUT),
            )
            .await
            {
                Some(durable_records_exist) => {
                    ravel_invariant::inv_always!(
                        durable_records_exist,
                        "commit: a strict metrics ack names a durable commit record",
                        std::collections::BTreeMap::from([
                            ("tenant", tenant_hash.to_hex()),
                            ("tokens", encode_tokens(&durable)),
                        ])
                    );
                    true
                }
                None => false,
            },
            "commit: a strict metrics ack's durable-commit evidence read completes before it gives up",
            std::collections::BTreeMap::from([
                ("tenant", tenant_hash.to_hex()),
                ("tokens", encode_tokens(&durable)),
            ])
        );

        if let Some(ShardFailure {
            error: inner,
            death,
        }) = failure
        {
            // Observe the death only when the answering failure is a dropped
            // ack (a resolved shard-level error is not a death). This counts
            // the death once for this incarnation and respawns the shard
            // within its budget, or condemns it past the budget.
            if let Some((shard, incarnation)) = death {
                router.observe_shard_death(shard, &set[shard as usize], incarnation);
            }
            // Carry the durably-acked sibling tokens only when there are any;
            // a failure with no partial success surfaces as the bare
            // variant, unchanged from before the submit/acks split.
            let error = if durable.is_empty() {
                inner
            } else {
                router.metrics.record_partial_write();
                WriteError::PartialWrite {
                    inner: Box::new(inner),
                    durable,
                }
            };
            return Err(error);
        }

        Ok(WriteReceipt { tokens: durable })
    }
}

/// Whether every token's commit record is in `store`: a HEAD of its key that
/// does not answer NotFound. `Some(true)` when every token's record is
/// present, `Some(false)` when one answered NotFound, and `None` when the
/// evidence read evaluated nothing: a key it could not construct is no
/// evidence of absence, and a HEAD still running when `give_up`'s future
/// completes (the caller passes an `EVIDENCE_HEAD_TIMEOUT` sleep on the
/// injected clock) must not hang the strict ack. The whole batch shares the
/// one `give_up` deadline. Only invariant conditions call this, and the
/// default build compiles those out.
#[allow(dead_code)]
pub(crate) async fn commit_records_exist<G, F>(
    store: &dyn ObjectStoreBackend,
    tenant_hash: &TenantHash,
    signal: Signal,
    tokens: &[CommitToken],
    give_up: G,
) -> Option<bool>
where
    G: FnOnce() -> F,
    F: std::future::Future<Output = ()>,
{
    let give_up = give_up();
    tokio::pin!(give_up);
    for token in tokens {
        let Ok(key) = ravel_commit::keys::commit_key_for_token(tenant_hash, signal, token) else {
            return None;
        };
        let head = tokio::select! {
            head = store.head(&key) => head,
            () = &mut give_up => return None,
        };
        if matches!(head, Err(StoreError::NotFound)) {
            return Some(false);
        }
    }
    Some(true)
}

/// The writer identity under the `commit/mismatched-identity-idempotent`
/// mutant: every writer that draws one shares it.
const MUTANT_WRITER_ID: uuid::Uuid =
    uuid::Uuid::from_u128(0x4326_0003_0000_0000_0000_0000_0000_0001);
const MUTANT_WRITER_EPOCH: u64 = 1;

/// The `(writer_id, epoch)` a new shard actor writes under: a fresh id from
/// `rng` and the current second on `clock`. Under the
/// `commit/mismatched-identity-idempotent` mutant every draw returns one fixed
/// identity, so two writers on one shard index reuse a commit key with
/// different content.
pub(crate) fn draw_writer_identity(rng: &dyn RngSource, clock: &dyn Clock) -> (uuid::Uuid, u64) {
    if ravel_invariant::inv_mutant!("commit/mismatched-identity-idempotent") {
        return (MUTANT_WRITER_ID, MUTANT_WRITER_EPOCH);
    }
    let writer_id = rng.new_uuid();
    let epoch = u64::try_from(clock.now_ns().div_euclid(1_000_000_000).max(0)).unwrap_or(0);
    (writer_id, epoch)
}

/// `tokens` encoded and comma-joined, for an invariant's details.
#[allow(dead_code)]
pub(crate) fn encode_tokens(tokens: &[CommitToken]) -> String {
    tokens
        .iter()
        .map(CommitToken::encode)
        .collect::<Vec<_>>()
        .join(",")
}

/// The router's live handle to one shard actor. Interior-mutable because a
/// handle lives inside a [`GenerationSwitch`] set behind `Arc<Vec<ShardHandle>>`
/// (shared, never mutated in place), yet the supervisor must swap in a fresh
/// sender when it respawns the actor after a death (issue #1299).
struct ShardHandle {
    inner: Mutex<ShardInner>,
    /// The ADR-1307 monotonic flush-open floor for this shard index, owned here
    /// and handed to every incarnation of the actor. The guarantee is
    /// per-shard, not per-actor: `writer_id` is not part of the query-time
    /// duplicate-resolution comparator (ADR-1307 "Known limitation",
    /// docs/catalog-and-mvcc.md), so a fresh writer identity does not rescue a
    /// `created_unix_ns` that ran backwards across a respawn. A floor reset per
    /// incarnation would narrow the guarantee to one actor's lifetime, which is
    /// exactly the window a respawn ends.
    flush_floor_ns: Arc<AtomicI64>,
    /// The shard's at-cap flag (ADR-1642 deferral cap amendment), set and
    /// cleared by whichever incarnation of the actor is live. The router reads
    /// it before enqueue, which is the only place a buffered-mode write can be
    /// refused, since that write is acknowledged at enqueue.
    cap_flag: DeferralCapFlag,
    /// The flush scope of this shard's set, handed to every incarnation of the
    /// actor so a respawn keeps the set's shard count.
    scope: Arc<dyn FlushScope<ShardMsg>>,
}

/// Supervisor state guarded together so a death observation, the respawn that
/// replaces `tx`, and the incarnation a concurrent observer compares against
/// are one atomic transition.
struct ShardInner {
    /// Sender for the current live actor incarnation.
    tx: mpsc::Sender<ShardMsg>,
    /// Bumped on every respawn. A write captures it beside the sender it sends
    /// on; a later death report carrying a stale incarnation is a duplicate of a
    /// death already counted and already respawned, and is ignored.
    incarnation: u64,
    /// Respawns spent on this shard since the last decay. Once it reaches
    /// [`IngestRouter::MAX_SHARD_RESPAWNS`] the next death condemns the shard
    /// instead of respawning it. Decays to zero when the shard has run a whole
    /// [`IngestRouter::respawn_decay_window_ns`] without dying, so the budget
    /// bounds a crash loop rather than a process lifetime.
    respawns: u32,
    /// Clock reading at the most recent respawn, for the decay above. Only read
    /// when `respawns > 0`, so the initial zero is never compared.
    last_respawn_ns: i64,
    /// Set once the shard has exhausted its respawn budget: the router stops
    /// respawning it and reports not-ready, which sheds traffic from this
    /// replica but does not replace it. One-way.
    condemned: bool,
}

impl ShardHandle {
    fn new(
        tx: mpsc::Sender<ShardMsg>,
        flush_floor_ns: Arc<AtomicI64>,
        cap_flag: DeferralCapFlag,
        scope: Arc<dyn FlushScope<ShardMsg>>,
    ) -> Self {
        ShardHandle {
            inner: Mutex::new(ShardInner {
                tx,
                incarnation: 0,
                respawns: 0,
                last_respawn_ns: 0,
                condemned: false,
            }),
            flush_floor_ns,
            cap_flag,
            scope,
        }
    }

    /// Poison-recovering lock: a shard's supervisor state is best-effort
    /// self-healing, not a durability path, so a prior panicked holder must not
    /// take this one down (matches `GenerationSwitch::lock`).
    fn lock(&self) -> std::sync::MutexGuard<'_, ShardInner> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The current sender and the incarnation it belongs to: a write sends on
    /// the sender and, if it fails, attributes the death to that incarnation.
    fn send_target(&self) -> (mpsc::Sender<ShardMsg>, u64) {
        let inner = self.lock();
        (inner.tx.clone(), inner.incarnation)
    }
}

impl LiveSender<ShardMsg> for ShardHandle {
    /// The current incarnation's mailbox unless it is closed or the shard is
    /// condemned. A closed mailbox is left for the next write routed to this
    /// shard to observe and respawn. Nothing bounds when that write comes, so
    /// a retired-index hand-back keeps its rows until then and a
    /// generation-mismatch hand-back writes them in place at once.
    fn live_sender(&self) -> Option<mpsc::Sender<ShardMsg>> {
        let inner = self.lock();
        (!inner.condemned && !inner.tx.is_closed()).then(|| inner.tx.clone())
    }
}

/// The byte budget's charge for `points` and `exemplars` together.
fn est_request_bytes(points: &[IngestPoint], exemplars: &[IngestExemplar]) -> u64 {
    let points = points.iter().map(IngestPoint::est_charge_bytes);
    let exemplars = exemplars.iter().map(|e| e.est_bytes() as u64);
    points.chain(exemplars).fold(0u64, u64::saturating_add)
}

/// Routes writes to generation-versioned shard-actor sets (ADR-0052).
///
/// The generation-0 set of `config.shard_count` shard actors is spawned once at
/// construction; a reshard's activation spawns the new generation's set lazily
/// through the [`GenerationSwitch`] factory and routes subsequent writes to it,
/// while the old set keeps draining. Task count is bounded by the sum of live
/// generations' shard counts, not by write volume: no path spawns a task per
/// message or per point.
pub struct IngestRouter {
    /// Shared with every shard actor through a weak [`SwitchScope`], which the
    /// scan-set check at flush open reads (ADR-1642 scan-set amendment).
    switch: Arc<GenerationSwitch<ShardHandle>>,
    store: Arc<dyn ObjectStoreBackend>,
    signal: Signal,
    clock: Arc<dyn Clock>,
    /// Randomness source for minting a fresh writer identity when respawning a
    /// dead shard actor (issue #1299). The same source the initial factory and
    /// the shard actors' PUT-retry jitter draw from (ADR-0068 decision 2).
    rng: Arc<dyn RngSource>,
    metrics: Arc<IngestMetrics>,
    config: IngestConfig,
    /// Process-wide ingest buffer byte budget (ADR-0069 decision 1). Shared by `Arc` with the log and span routers so one ceiling
    /// bounds the sum across all signals. Defaults to `Unlimited` for callers
    /// (chiefly tests) that build a router without one via [`IngestRouter::new`];
    /// `services/ravel-server` installs the configured budget with
    /// [`IngestRouter::with_budget`].
    budget: Arc<IngestByteBudget>,
    /// The ceiling from `budget`, shared with every shard actor this router
    /// spawns so the per-buffer memory backstop is a fraction of the configured
    /// limit. Written by [`IngestRouter::with_budget`], which runs after the
    /// actors exist.
    backstop_ceiling: BufferBudgetCeiling,
    /// Pending-strict-ack budget (ADR-2793 decision 4). Process-wide when the
    /// caller hands the same `Arc` to the log and span routers, so one
    /// ceiling bounds the sum of outstanding strict acks across every signal;
    /// otherwise it bounds this router alone. A strict
    /// [`IngestRouter::submit`] takes a permit from this before the byte
    /// budget is charged, released as [`crate::PendingAckPermit`] states.
    pending_ack_budget: Arc<PendingAckBudget>,
    /// The write gate every shard actor's flush encode runs on, shared the same
    /// way. Written by [`IngestRouter::with_write_gate`].
    pub(crate) write_gate: WriteGateSlot,
    /// Per-stage timing accumulator (ADR-0104 decision 1), shared by `Arc` with
    /// every shard actor and flush task so the seam records into one table the
    /// bench reporter reads via [`IngestRouter::stage_timings`]. Present only
    /// under the `stage-timing` feature; with it off this field, and every
    /// timing site, is compiled out.
    #[cfg(feature = "stage-timing")]
    stage_timings: Arc<MetricStageTimings>,
}

impl IngestRouter {
    /// How many times the router respawns a shard actor before condemning it
    /// (issue #1299). A shard actor dies only by panicking mid-flush, and the
    /// two causes want opposite responses. A transient cause (a split-brain
    /// from a racing writer that has since lost, a spurious store failure
    /// surfaced as a panic) clears under a fresh actor with a new writer
    /// identity, so some respawns are worth trying. A deterministic cause (a
    /// poison-pill buffered point, a corrupt object every flush re-reads)
    /// reproduces on every incarnation, so unbounded respawning is a hot crash
    /// loop that never makes progress. Three bounds the loop: enough to ride
    /// out a couple of independent transients, few enough that a deterministic
    /// killer condemns the shard quickly. The
    /// buffered points the dead actor held are lost on every respawn (a respawn
    /// restores write capacity for the shard, not its buffer); the strict-mode
    /// writer already saw `ShardUnavailable` for them.
    ///
    /// The budget is spent within a window, not over the process lifetime: see
    /// [`IngestRouter::respawn_decay_window_ns`].
    pub const MAX_SHARD_RESPAWNS: u32 = 3;

    /// How long a shard actor must run without dying before its spent respawns
    /// decay to zero (issue #1299): `config.max_flush_lifetime`, one hour by
    /// default.
    ///
    /// Without a decay the budget is a process-lifetime allowance, so three
    /// unrelated transients spread over days condemn a shard that recovered
    /// cleanly from each one, and a long-lived replica is condemned by its own
    /// age rather than by a crash loop. The budget is supposed to separate a
    /// deterministic killer from independent transients, and time is what
    /// distinguishes them.
    ///
    /// The window has to be long enough that a deterministic killer cannot
    /// outlive it between deaths. A poison-pill point kills the actor on the
    /// next flush it is part of, and every flush path is bounded by a flush
    /// cadence far shorter than this: `max_flush_delay` (2s by default) when a
    /// tenant is writing, `max_flush_delay_idle` (40s) when it is quiet, so an
    /// hour is at least 90 times the slowest cadence that can carry the killer
    /// to the next death. `max_flush_lifetime` is the reference rather than a
    /// fresh constant because it is already the configured outer bound on how
    /// long one flush attempt may take: no single flush, and therefore no
    /// death caused by one, can straddle a whole window.
    ///
    /// Decay does not un-condemn a shard. Condemnation stays one-way and
    /// `ready()` stays monotonic; what decays is the budget that has not been
    /// exhausted yet.
    fn respawn_decay_window_ns(&self) -> i64 {
        i64::try_from(self.config.max_flush_lifetime.as_nanos()).unwrap_or(i64::MAX)
    }

    /// Construct with the production OS-entropy randomness source. Writer ids
    /// and PUT-retry backoff jitter draw from OS entropy, unchanged from
    /// before the [`RngSource`] seam (ADR-0068 decision 2).
    pub fn new(
        config: IngestConfig,
        store: Arc<dyn ObjectStoreBackend>,
        signal: Signal,
        clock: Arc<dyn Clock>,
        pending_ack_budget: Arc<PendingAckBudget>,
    ) -> Self {
        Self::with_rng(
            config,
            store,
            signal,
            clock,
            Arc::new(SystemRng),
            pending_ack_budget,
        )
    }

    /// Construct with an injected [`RngSource`]. The simulation harness passes
    /// a seeded source derived from its master seed so writer ids and retry
    /// jitter are reproducible (ADR-0068 decision 2); production wiring uses
    /// [`IngestRouter::new`], whose source is OS entropy.
    pub fn with_rng(
        config: IngestConfig,
        store: Arc<dyn ObjectStoreBackend>,
        signal: Signal,
        clock: Arc<dyn Clock>,
        rng: Arc<dyn RngSource>,
        pending_ack_budget: Arc<PendingAckBudget>,
    ) -> Self {
        // Preallocate the lock-free per-shard skew accumulators for this
        // router's fixed shard set (issue #865), so the per-message enqueue and
        // process paths never contend on a shared lock.
        let metrics = Arc::new(IngestMetrics::new(config.shard_count));
        let read_failures = metrics.provisioning_read_failures();
        let backstop_ceiling = BufferBudgetCeiling::unlimited();
        let write_gate = WriteGateSlot::default();
        #[cfg(feature = "stage-timing")]
        let stage_timings = Arc::new(MetricStageTimings::new());
        // Each generation's shard-actor set gets a fresh writer identity, so
        // two sets never collide on a commit key for the same shard index.
        let compat = CompatSlot::default();
        let bucket_compat = BucketCompatCache::default();
        let switch = Arc::new_cyclic(|weak: &Weak<GenerationSwitch<ShardHandle>>| {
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
            #[cfg(feature = "stage-timing")]
            let stage_timings = Arc::clone(&stage_timings);
            let factory = move |shard_count: u32| -> Vec<ShardHandle> {
                let scope: Arc<dyn FlushScope<ShardMsg>> = Arc::new(SwitchScope::new(
                    weak.clone(),
                    shard_count,
                    scope_compat.clone(),
                    scope_bucket.clone(),
                ));
                // Route the first generation's identity draw through the same
                // helper as a respawn, so `commit/mismatched-identity-idempotent`
                // is not inert for generation 0.
                let (writer_id, epoch) = draw_writer_identity(rng.as_ref(), clock.as_ref());
                (0..shard_count)
                    .map(|shard| {
                        let (tx, rx) = mpsc::channel(config.channel_depth);
                        // One flush-open floor per shard index, shared with
                        // every later incarnation of this actor (ADR-1307).
                        let flush_floor_ns = Arc::new(AtomicI64::new(0));
                        let cap_flag = DeferralCapFlag::new(config.flush_deferral_cap_ns());
                        let actor = ShardActor::new(
                            shard,
                            signal,
                            writer_id,
                            epoch,
                            Arc::clone(&store),
                            Arc::clone(&clock),
                            Arc::clone(&rng),
                            config,
                            Arc::clone(&metrics),
                            rx,
                            Arc::clone(&flush_floor_ns),
                            backstop_ceiling.clone(),
                            cap_flag.clone(),
                            Arc::clone(&scope),
                            write_gate.clone(),
                            #[cfg(feature = "stage-timing")]
                            Arc::clone(&stage_timings),
                        );
                        tokio::spawn(actor.run());
                        ShardHandle::new(tx, flush_floor_ns, cap_flag, Arc::clone(&scope))
                    })
                    .collect()
            };
            GenerationSwitch::new(config.shard_count, DEFAULT_REFRESH_INTERVAL_NS, factory)
                .with_grace_lead(config.flush_trigger_age_bound_ns())
                .with_refresh_source(refresh_store, signal, refresh_clock)
                .with_read_failures(read_failures)
                .with_compat_slot(compat.clone())
                .with_bucket_cache(bucket_compat.clone())
        });

        IngestRouter {
            switch,
            store,
            signal,
            clock,
            rng,
            metrics,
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
    pub fn stage_timings(&self) -> Arc<MetricStageTimings> {
        Arc::clone(&self.stage_timings)
    }

    /// Installs the process-wide ingest buffer byte budget (ADR-0069 decision
    /// 1). `services/ravel-server` builds one [`IngestByteBudget`] at startup
    /// and calls this on each of the metrics, log, and span routers with the
    /// same `Arc`, so a single `--max-ingest-buffer-bytes` ceiling bounds the
    /// buffered-byte sum across every signal.
    ///
    /// Also publishes the ceiling to this router's shard actors, so the
    /// per-buffer memory backstop is a fraction of the configured limit rather
    /// than of the default one (issue #1305).
    #[must_use]
    pub fn with_budget(mut self, budget: Arc<IngestByteBudget>) -> Self {
        self.backstop_ceiling.set(budget.limit());
        self.budget = budget;
        self
    }

    /// Runs every shard's flush encode on the ADR-1702 write gate under the
    /// `metrics_flush` site, sized by the flushed buffer's bytes so the gate's
    /// inline floor applies. Without it the encode runs inline on the flush
    /// task. Like [`Self::with_budget`] it reaches actors that already exist
    /// and every actor spawned later, respawns included.
    #[must_use]
    pub fn with_write_gate(self, gate: Arc<WriteGate>) -> Self {
        self.write_gate.set(gate);
        self
    }

    /// Records the input bytes of every flush encode from here on into
    /// `recorder`, the same figure the write gate's inline floor is compared
    /// with (issue #2818). Measurement instrumentation for benches; a router
    /// without it records nothing. Compiled only with the `flush-input-bytes`
    /// feature.
    #[cfg(feature = "flush-input-bytes")]
    #[must_use]
    pub fn with_flush_input_bytes(self, recorder: FlushInputBytes) -> Self {
        self.write_gate.set_input_recorder(recorder);
        self
    }

    /// Sets what a flush below a tenant's recorded RSEG format floor does
    /// (ADR-1746 decisions 4 and 5). Without it a router refuses such a flush
    /// and counts into [`crate::format_floor_metrics`]. Reaches every actor, as
    /// [`Self::with_write_gate`] does.
    #[must_use]
    pub fn with_format_floor_policy(self, policy: FormatFloorPolicy) -> Self {
        self.switch.set_floor_policy(policy);
        self
    }

    /// Installs the `sys/compat` activation policy every flush of this
    /// router applies (ADR-4233), reaching every actor as
    /// [`Self::with_format_floor_policy`] does: the RSEG version is chosen at
    /// permit grant and every PUT attempt asks the policy again, waiting out
    /// a stale view within the flush's `max_flush_lifetime`, the bucket is
    /// fenced before the first object above the baseline, and admission
    /// refuses what the cached view refuses now, a stale view included.
    /// `None` installs nothing: every flush writes `SegmentVersion::CURRENT` with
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
    fn admit_compat(&self, tenant: ravel_types::TenantHash) -> Result<(), WriteError> {
        self.switch
            .admit_compat(tenant, FormatFamily::Rseg)
            .map_err(|refused| {
                self.metrics.record_compat_refused(refused.reason());
                WriteError::CompatRefused(refused)
            })
    }

    /// The admission check of a write that holds a delta-temporality point
    /// (ADR-5698 decision 3), after [`Self::admit_compat`]: refused unless the
    /// `rseg` version in force stores the delta kinds. A view that never read
    /// `sys/compat` is a [`WriteError::CompatRefused`], not a
    /// [`WriteError::DeltaRefused`]: it does not know the active version.
    fn admit_delta(&self, tenant: ravel_types::TenantHash) -> Result<(), WriteError> {
        let refused = match self.switch.compat_delta_version(tenant) {
            None => DeltaRefusal::NoActivationPolicy {
                writes: ravel_segment::SegmentVersion::CURRENT.number(),
            },
            Some(Ok(active)) if rseg_admits_delta(active) => return Ok(()),
            Some(Ok(active)) => DeltaRefusal::RsegNotActive { active },
            Some(Err(refused)) => {
                self.metrics.record_compat_refused(refused.reason());
                return Err(WriteError::CompatRefused(refused));
            }
        };
        Err(WriteError::DeltaRefused(refused))
    }

    /// What a write of delta-temporality points for `tenant` gets now, for a
    /// caller that has to know before it normalizes a request (ADR-5698
    /// decision 3). It asks the policy view the write itself asks, after the
    /// same re-read of a stale provisioning view.
    ///
    /// `Ok` admits them. [`WriteError::DeltaRefused`] is a definite no: the
    /// caller may drop the delta points and write the rest. Any other error
    /// says the state is not known; it is retryable, it is counted here as the
    /// write would count it, and the caller must not write or drop any of the
    /// points.
    ///
    /// The answer holds for now only, so the write checks again. Of a policy
    /// that has admitted delta once, the later check fails only retryably: a
    /// view never lowers an active version it has seen.
    pub async fn check_delta(&self, tenant: &TenantId) -> Result<(), WriteError> {
        let tenant = tenant.hash();
        if self.switch.has_compat_policy() {
            // Not `active_set`: the write that follows counts a grace routing.
            if let WriteRoute::Refused = self.switch.route_write(tenant, self.clock.now_ns()).await
            {
                self.metrics.record_stale_provisioning_flush();
                return Err(WriteError::StaleProvisioningView);
            }
            self.admit_compat(tenant)?;
        }
        self.admit_delta(tenant)
    }

    pub fn metrics(&self) -> &IngestMetrics {
        &self.metrics
    }

    /// The counter registry as a shared handle, for a process-level component
    /// that outlives a borrow and must count into the same registry the
    /// `/metrics` snapshot reads: the metric metadata sink
    /// ([`crate::MetadataSink`], ADR-0085 decision 1) is spawned as its own task
    /// and holds this rather than a second, invisible `IngestMetrics`.
    pub fn metrics_handle(&self) -> Arc<IngestMetrics> {
        self.metrics.clone()
    }

    /// Composes the counter registry's snapshot with this router's
    /// pending-ack budget gauge and shed counter (ADR-2793 decision 4), since
    /// [`IngestMetrics::snapshot`] has no access to the budget this router
    /// holds and so always reports both fields as 0. Prefer this over
    /// `metrics().snapshot()` wherever the pending-ack figures matter.
    pub fn metrics_snapshot(&self) -> IngestMetricsSnapshot {
        IngestMetricsSnapshot {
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

    /// Resolve the tenant's active shard-actor set for a write at `now_ns`
    /// through [`GenerationSwitch::route_write`], which says when the write
    /// waits for a re-read of the provisioning record, when it routes on the
    /// cached view, and when it is refused (ADR-0052 section 3). This counts
    /// the write once: as grace-extended, or as refused.
    async fn active_set(
        &self,
        tenant: ravel_types::TenantHash,
        now_ns: i64,
    ) -> Result<Arc<Vec<ShardHandle>>, WriteError> {
        match self.switch.route_write(tenant, now_ns).await {
            WriteRoute::View(set) => Ok(set),
            WriteRoute::Grace(set) => {
                self.metrics.record_grace_extended_stale_flush();
                Ok(set)
            }
            WriteRoute::Refused => {
                self.metrics.record_stale_provisioning_flush();
                Err(WriteError::StaleProvisioningView)
            }
        }
    }

    /// Update a tenant's cached shard-generation view (ADR-0052 section 2) with
    /// a decoded provisioning history. It installs no format floor, so a
    /// tenant with no cached view gets one with no floor until the next
    /// re-read (see [`GenerationSwitch::refresh`]): a test seam that must not
    /// be used on a production path, where a write's own re-read installs the
    /// floor with the generations.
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
    /// views dropped. The server's idle-tenant sweep loop drives this; an
    /// evicted view is re-derived from the provisioning record on the tenant's
    /// next write ([`GenerationSwitch::evict_idle`]).
    pub fn evict_idle_generation_views(&self, now_ns: i64, ttl_ns: i64) -> usize {
        self.switch.evict_idle(now_ns, ttl_ns)
    }

    /// Groups `points` by `shard_for`, sends one `ShardMsg::Write` per
    /// involved shard, and (in strict mode) awaits every involved shard's
    /// ack within `ack_deadline`. Sending blocks on a full channel: that
    /// backpressure is intentional (docs/ingest.md "Channel").
    ///
    /// Equivalent to [`Self::submit`] followed immediately by
    /// [`Submitted::acks`] (ADR-2793 decision 4). Under an unlimited
    /// pending-ack budget, which every in-tree constructor passes today, the
    /// receipts and errors are those of the pre-split `write`; with a bounded
    /// budget a strict write can also return `PendingAckLimitReached`, and
    /// every router constructor now takes the shared `Arc<PendingAckBudget>`.
    /// A caller that wants the two phases separately -- enqueue now, await the
    /// ack later -- uses [`Self::submit`] directly.
    pub async fn write(
        &self,
        tenant: TenantId,
        points: Vec<NormalizedPoint>,
        mode: WriteMode,
        ack_deadline: Duration,
    ) -> Result<WriteReceipt, WriteError> {
        self.submit(tenant, points, mode, ack_deadline)
            .await?
            .acks()
            .await
    }

    /// The submit half of [`Self::write`] (ADR-2793 decision 4): enqueues
    /// `points` to every involved shard and returns as soon as they are
    /// enqueued, without awaiting any strict ack. Call [`Submitted::acks`] on
    /// the result to get what `write` used to return in one step.
    ///
    /// A strict submit takes a pending-ack permit before it charges the byte
    /// budget, so a refused submit holds no charge. A write whose permit was
    /// already taken at its request head carries it in through
    /// [`Self::submit_admitted`] instead.
    pub async fn submit(
        &self,
        tenant: TenantId,
        points: Vec<NormalizedPoint>,
        mode: WriteMode,
        ack_deadline: Duration,
    ) -> Result<Submitted<'_>, WriteError> {
        self.submit_points(
            tenant,
            points.into_iter().map(IngestPoint::from).collect(),
            Vec::new(),
            mode,
            ack_deadline,
            None,
        )
        .await
    }

    /// Like [`Self::write`], but for points that already carry their value
    /// shape (scalar or histogram) rather than OTLP's `NormalizedPoint`.
    /// Both entry points reach the same
    /// shard buffer and the same RSEG v5 writer; this one is for callers
    /// that construct [`IngestPoint`]s directly, chiefly the wire surfaces
    /// mixing scalar and native-histogram points from one request.
    pub async fn write_values(
        &self,
        tenant: TenantId,
        points: Vec<IngestPoint>,
        mode: WriteMode,
        ack_deadline: Duration,
    ) -> Result<WriteReceipt, WriteError> {
        self.submit_values(tenant, points, mode, ack_deadline)
            .await?
            .acks()
            .await
    }

    /// The submit half of [`Self::write_values`] (ADR-2793 decision 4); see
    /// [`Self::submit`].
    pub async fn submit_values(
        &self,
        tenant: TenantId,
        points: Vec<IngestPoint>,
        mode: WriteMode,
        ack_deadline: Duration,
    ) -> Result<Submitted<'_>, WriteError> {
        self.submit_points(tenant, points, Vec::new(), mode, ack_deadline, None)
            .await
    }

    /// Like [`Self::write_values`], additionally carrying the exemplars a
    /// normalize path admitted for these points (ADR-0047 decision 1). Each
    /// exemplar routes to `shard_for(series_id)`, the same shard its series'
    /// samples route to, so it lands in the buffer that will flush the object
    /// holding its parent sample. An exemplar whose parent sample is not in
    /// that flush is dropped and counted there, never written.
    pub async fn write_values_with_exemplars(
        &self,
        tenant: TenantId,
        points: Vec<IngestPoint>,
        exemplars: Vec<IngestExemplar>,
        mode: WriteMode,
        ack_deadline: Duration,
    ) -> Result<WriteReceipt, WriteError> {
        self.submit_values_with_exemplars(tenant, points, exemplars, mode, ack_deadline)
            .await?
            .acks()
            .await
    }

    /// The submit half of [`Self::write_values_with_exemplars`] (ADR-2793
    /// decision 4); see [`Self::submit`].
    pub async fn submit_values_with_exemplars(
        &self,
        tenant: TenantId,
        points: Vec<IngestPoint>,
        exemplars: Vec<IngestExemplar>,
        mode: WriteMode,
        ack_deadline: Duration,
    ) -> Result<Submitted<'_>, WriteError> {
        self.submit_points(tenant, points, exemplars, mode, ack_deadline, None)
            .await
    }

    /// [`Self::submit_values_with_exemplars`] for a write whose pending-ack
    /// permit may already be held: one an admission layer took from
    /// [`Self::pending_ack_budget`] at the request head (issue #2805). A
    /// strict write given `Some` keeps that permit through [`Submitted::acks`]
    /// and takes no second one; given `None` it takes one here, as every
    /// other submit does. A buffered write takes none and drops any permit
    /// it is given.
    pub async fn submit_admitted(
        &self,
        tenant: TenantId,
        points: Vec<IngestPoint>,
        exemplars: Vec<IngestExemplar>,
        mode: WriteMode,
        ack_deadline: Duration,
        pending_ack: Option<PendingAckPermit>,
    ) -> Result<Submitted<'_>, WriteError> {
        self.submit_points(tenant, points, exemplars, mode, ack_deadline, pending_ack)
            .await
    }

    /// The pending strict-ack budget this router's strict submits draw on,
    /// for an admission layer that takes the permit before the request body
    /// is read and hands it back through [`Self::submit_admitted`].
    pub fn pending_ack_budget(&self) -> &Arc<PendingAckBudget> {
        &self.pending_ack_budget
    }

    /// Fills `shard`'s mailbox with a shutdown at its head, so a write that is
    /// sending to the shard waits for room and then meets a closed mailbox.
    #[cfg(test)]
    pub(crate) fn queue_shutdown(&self, shard: usize) {
        let (tx, _) = self.switch.all_sets()[0][shard].send_target();
        let (done, _) = oneshot::channel();
        let mut msg = ShardMsg::Shutdown { done };
        while tx.try_send(msg).is_ok() {
            let (done, _) = oneshot::channel();
            msg = ShardMsg::FlushNow { done };
        }
    }

    async fn submit_points(
        &self,
        tenant: TenantId,
        points: Vec<IngestPoint>,
        exemplars: Vec<IngestExemplar>,
        mode: WriteMode,
        ack_deadline: Duration,
        pending_ack: Option<PendingAckPermit>,
    ) -> Result<Submitted<'_>, WriteError> {
        // An empty write never routes and never fails: nothing to flush, so a
        // stale provisioning view is irrelevant to it.
        if points.is_empty() && exemplars.is_empty() {
            return Ok(Submitted {
                router: self,
                state: SubmittedState::Done(WriteReceipt::default()),
            });
        }

        // The router's pending-strict-ack budget (ADR-2793 decision 4): take
        // the permit, strict mode only, before the byte budget below is
        // charged and before any shard is touched, so a submit this refuses
        // holds no charge and sends nothing. A pre-admitted write brings its
        // permit in and never takes a second one.
        let permit = match mode {
            WriteMode::Strict | WriteMode::StrictArrival => Some(match pending_ack {
                Some(permit) => permit,
                None => self
                    .pending_ack_budget
                    .try_acquire()
                    .ok_or(WriteError::PendingAckLimitReached)?,
            }),
            WriteMode::Buffered => None,
        };

        // Global ingest byte budget (ADR-0069 decision 1). Charge the estimated
        // buffered bytes here -- after decode/normalize/admission (the caller
        // hands us the admitted points), before any shard buffer is touched --
        // and shed at the ceiling before routing so a shed request touches no
        // shard and mints no commit token. `ShardCharges` gives every shard
        // message below its guard by the router's refund rule, and each shard
        // buffer holds its guard until its flush ends. On any early return from
        // here on (a stale provisioning view, a dead shard) what was not handed
        // to a live shard drops with this frame, so nothing leaks.
        #[cfg(feature = "stage-timing")]
        let admit_start = std::time::Instant::now();
        let estimate = est_request_bytes(&points, &exemplars);
        let charge = self
            .budget
            .try_charge(estimate)
            .map_err(|_| WriteError::BufferBudgetExceeded)?;
        #[cfg(feature = "stage-timing")]
        self.stage_timings
            .record(MetricStage::Admit, admit_start.elapsed());

        // Route this write against the tenant's current generation view. On a
        // cached view older than `C` this can wait for a provisioning read
        // (`GenerationSwitch::route_write`), holding the charge taken above.
        #[cfg(feature = "stage-timing")]
        let route_start = std::time::Instant::now();
        let tenant_hash = tenant.hash();
        let set = self.active_set(tenant_hash, self.clock.now_ns()).await?;
        // ADR-1746 decision 4: a write whose object would sit below the
        // tenant's recorded RSEG floor is refused here, on the view just
        // routed with, before any shard buffers it. This is the only refusal a
        // buffered write can get for the floor, since it is acknowledged at
        // enqueue; the flush-open check stays as the backstop for rows
        // buffered before a refresh raised the floor.
        self.switch.admit_floor(
            tenant.hash(),
            FormatFamily::Rseg,
            self.switch.writing_version(FormatFamily::Rseg),
        )?;
        self.admit_compat(tenant.hash())?;
        if points.iter().any(|point| point.value.kind().is_delta()) {
            self.admit_delta(tenant.hash())?;
        }
        let shard_count = set.len() as u32;
        let mut by_shard: HashMap<u32, Vec<IngestPoint>> = HashMap::new();
        for point in points {
            let shard = shard_for(&point.series_id, shard_count);
            by_shard.entry(shard).or_default().push(point);
        }
        // Exemplars route by their own series id, which is the same shard
        // their samples took. A shard that got exemplars but no points is
        // still involved: its buffer may already hold the parent samples from
        // an earlier request in this flush window.
        let mut exemplars_by_shard: HashMap<u32, Vec<IngestExemplar>> = HashMap::new();
        for exemplar in exemplars {
            let shard = shard_for(&exemplar.series_id, shard_count);
            exemplars_by_shard.entry(shard).or_default().push(exemplar);
        }
        let mut shard_ids: Vec<u32> = by_shard
            .keys()
            .chain(exemplars_by_shard.keys())
            .copied()
            .collect();
        shard_ids.sort_unstable();
        shard_ids.dedup();

        // The flush deferral cap (ADR-1642 deferral cap amendment): refuse the
        // whole write before any shard is sent anything if one of its shards
        // has a flush deferred for the whole cap. Like every refusal of a
        // buffered-mode write, it comes before enqueue, where that write is
        // acknowledged. A
        // dead shard is checked first, so a deferral its actor published
        // before dying cannot hide the death, and only an observed death
        // respawns it.
        for &shard in &shard_ids {
            let handle = &set[shard as usize];
            let (shard_tx, incarnation) = handle.send_target();
            if shard_tx.is_closed() {
                self.observe_shard_death(shard, handle, incarnation);
                return Err(WriteError::ShardUnavailable);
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
                .note_refusal(self.signal, capped);
            return Err(WriteError::DeferralCapReached);
        }
        let mut charges = ShardCharges::new(self.config.budget_refund, charge, || {
            shard_ids
                .iter()
                .map(|shard| {
                    est_request_bytes(
                        by_shard.get(shard).map_or(&[], Vec::as_slice),
                        exemplars_by_shard.get(shard).map_or(&[], Vec::as_slice),
                    )
                })
                .collect()
        });

        // Parallel to `ack_rxs`: the (shard, incarnation) each receiver belongs
        // to, so a closed ack channel is attributed to the right shard and to
        // the exact actor incarnation this request sent on (issue #1299), and
        // counted as that incarnation's death rather than a duplicate of one
        // already respawned.
        let mut ack_shards: Vec<(u32, u64)> = Vec::with_capacity(shard_ids.len());
        let mut ack_rxs = Vec::with_capacity(shard_ids.len());
        for shard in shard_ids {
            let points = by_shard.remove(&shard).unwrap_or_default();
            let unwritten = (mode == WriteMode::Buffered).then(|| {
                self.metrics
                    .acked_rows()
                    .raise_unwritten(points.len() as u64)
            });
            // The current live sender for this shard and the incarnation it
            // belongs to, captured together so a send failure or a dropped ack
            // is attributed to exactly the incarnation this request used.
            let (shard_tx, incarnation) = set[shard as usize].send_target();
            // Strict mode acknowledges the points this request sent. A shard
            // that received only exemplars gets no ack: an exemplar is a
            // decoration on a measurement (ADR-0047 decision 1), its loss is
            // counted and visible rather than acknowledged, and its flush may
            // write nothing at all when the parent samples are not buffered.
            // Minting an ack for that shard would leave a waiter its flush
            // path has no token to answer with, and a dropped oneshot reads as
            // a dead shard.
            let (ack, arrival) = match mode {
                WriteMode::Strict | WriteMode::StrictArrival if !points.is_empty() => {
                    let (tx, rx) = oneshot::channel();
                    ack_shards.push((shard, incarnation));
                    ack_rxs.push(rx);
                    (Some(tx), mode == WriteMode::StrictArrival)
                }
                WriteMode::Strict | WriteMode::StrictArrival | WriteMode::Buffered => (None, false),
            };
            let msg = ShardMsg::Write {
                tenant: tenant.clone(),
                points,
                exemplars: exemplars_by_shard.remove(&shard).unwrap_or_default(),
                ack,
                charge: charges.take_next(),
                arrival,
            };
            if shard_tx.send(msg).await.is_err() {
                // The actor task is gone (it never closes its own receiver
                // while alive), so this incarnation is dead. Observe it (which
                // counts the death once and respawns the shard within its
                // budget) and surface the typed error rather than acking as if
                // the points landed.
                self.observe_shard_death(shard, &set[shard as usize], incarnation);
                return Err(WriteError::ShardUnavailable);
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
        // durability (merge/encode/PUT happen in the shard), not a router
        // stage, and now lives in `Submitted::acks` rather than here.
        #[cfg(feature = "stage-timing")]
        self.stage_timings
            .record(MetricStage::Route, route_start.elapsed());

        if mode == WriteMode::Buffered {
            // Buffered mode acks at enqueue (docs/consistency-model.md): no
            // permit was ever taken (see the `match mode` above), so there is
            // nothing to release here.
            return Ok(Submitted {
                router: self,
                state: SubmittedState::Done(WriteReceipt::default()),
            });
        }

        Ok(Submitted {
            router: self,
            state: SubmittedState::Pending {
                ack_shards,
                ack_rxs,
                ack_deadline,
                set,
                tenant_hash,
                _permit: permit,
            },
        })
    }

    /// Observe one death report for `shard`'s actor at `observed_incarnation`
    /// (issue #1299). Deduped by incarnation, so concurrent observers of the
    /// same death, and later writes that route to an already-replaced actor,
    /// count the death once. Within the respawn budget it spawns a fresh actor
    /// and swaps in its sender under the same lock, so the next write to this
    /// shard reaches a live actor; past the budget the shard is condemned (no
    /// further respawn) and [`Self::ready`] reports not-ready, which sheds
    /// traffic from this replica without replacing it. The dead actor's
    /// buffered points are lost either way (docs/ingest.md "Metrics
    /// (self-observability)").
    ///
    /// The budget decays first: a shard that ran a whole
    /// [`Self::respawn_decay_window_ns`] without a death starts this one from
    /// zero, so the budget bounds a crash loop instead of a process lifetime.
    fn observe_shard_death(&self, shard: u32, handle: &ShardHandle, observed_incarnation: u64) {
        let mut inner = handle.lock();
        // A duplicate report of a death already handled: another observer got
        // here first and respawned (so the live incarnation moved on), or the
        // shard is already condemned. Count nothing.
        if inner.incarnation != observed_incarnation || inner.condemned {
            return;
        }
        self.metrics.record_shard_death();
        let now_ns = self.clock.now_ns();
        if inner.respawns > 0
            && now_ns.saturating_sub(inner.last_respawn_ns) >= self.respawn_decay_window_ns()
        {
            inner.respawns = 0;
        }
        if inner.respawns >= Self::MAX_SHARD_RESPAWNS {
            inner.condemned = true;
            self.metrics.record_shard_condemned();
            return;
        }
        inner.respawns += 1;
        inner.last_respawn_ns = now_ns;
        inner.incarnation += 1;
        inner.tx = self.spawn_shard_actor(
            shard,
            Arc::clone(&handle.flush_floor_ns),
            handle.cap_flag.clone(),
            Arc::clone(&handle.scope),
        );
    }

    /// Spawn a replacement actor for `shard` with a fresh writer identity and
    /// return its sender (issue #1299). A new `writer_id` keeps the
    /// replacement's object and commit keys disjoint from the dead
    /// incarnation's, so a late PUT from the old actor cannot collide with the
    /// new one. This restores write capacity for the shard, not the buffered
    /// points the dead actor lost.
    ///
    /// `flush_floor_ns` is the shard's existing ADR-1307 floor, not a fresh
    /// one: the replacement must not be free to stamp a `created_unix_ns`
    /// behind what the dead incarnation already published for the same shard.
    fn spawn_shard_actor(
        &self,
        shard: u32,
        flush_floor_ns: Arc<AtomicI64>,
        cap_flag: DeferralCapFlag,
        scope: Arc<dyn FlushScope<ShardMsg>>,
    ) -> mpsc::Sender<ShardMsg> {
        let (writer_id, epoch) = draw_writer_identity(self.rng.as_ref(), self.clock.as_ref());
        let (tx, rx) = mpsc::channel(self.config.channel_depth);
        let actor = ShardActor::new(
            shard,
            self.signal,
            writer_id,
            epoch,
            Arc::clone(&self.store),
            Arc::clone(&self.clock),
            Arc::clone(&self.rng),
            self.config,
            Arc::clone(&self.metrics),
            rx,
            flush_floor_ns,
            self.backstop_ceiling.clone(),
            cap_flag,
            scope,
            self.write_gate.clone(),
            #[cfg(feature = "stage-timing")]
            Arc::clone(&self.stage_timings),
        );
        tokio::spawn(actor.run());
        tx
    }

    /// Whether every shard actor this router owns is live enough to serve:
    /// false once any shard has exhausted its respawn budget and been condemned
    /// (issue #1299). `services/ravel-server` ANDs it into `/readyz`, so a
    /// false here sheds traffic from this replica: Kubernetes removes the pod
    /// from its Service endpoints. It does not restart or reschedule the pod
    /// (`/healthz` is deliberately independent of ingest health), so recovering
    /// the shard needs an operator to roll it.
    ///
    /// Monotonic, deliberately. It reads the condemned-shard counter rather
    /// than counting live condemned handles, because a `ShardHandle` is never
    /// dropped for the process lifetime: `GenerationSwitch::evict_idle` sweeps
    /// only the per-tenant views and never the shard-actor sets (see
    /// `generation.rs`), so a live count would equal this counter and cost a
    /// generation lock plus a per-handle lock on a path that must stay
    /// lock-free. Condemnation is terminal for the process either way, since
    /// nothing un-condemns a shard; what recovers a transient is the respawn
    /// budget's decay ([`Self::respawn_decay_window_ns`]), which keeps a shard
    /// out of condemnation in the first place.
    pub fn ready(&self) -> bool {
        self.metrics.condemned_shards() == 0
    }

    /// Forces every shard to flush all buffered tenants now, for tests and
    /// graceful shutdown paths that need durability without waiting on
    /// `max_flush_delay`.
    ///
    /// A pass that handed rows back (ADR-1642 scan-set amendment) may have
    /// delivered them to a shard that had already answered its own flush, so
    /// the fan-out repeats until a pass hands nothing back, at most
    /// `HAND_BACK_DRAIN_PASSES` (3) times; rows handed over on the last pass
    /// stay buffered at their target for its next trigger. Handed-back rows
    /// land in the set of the generation the check named: the current one for
    /// a retired index, the hour's owner for a generation mismatch. That set's
    /// own check passes them unless the clock has meanwhile moved into an hour
    /// a third generation owns, which only the pass bound covers.
    ///
    /// A hand-back whose send failed, on a full or closed mailbox or a target
    /// that is not live, moves no counter, so this loop cannot see it. Each
    /// shard's own drain covers it instead. Rows a generation-mismatch
    /// hand-back could not give a target that is not live are written in
    /// place by the flush that found it; rows a full mailbox returned are
    /// retried across the shard's passes and, if its last pass still cannot
    /// deliver them, written in place, both counted on
    /// `generation_mismatch_written_in_place`. A shard can still answer this
    /// drain with them buffered when that last pass is refused by the clock
    /// lag or regression check, finds no view it can trust, or finds the hour
    /// turned into a retired-index hand-back that fails; a later trigger
    /// retries them. Rows a retired-index hand-back could not deliver stay
    /// buffered for a later flush, since written in place they would sit where
    /// readers do not scan.
    pub async fn flush_all(&self) {
        for _ in 0..HAND_BACK_DRAIN_PASSES {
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
                let (done_tx, done_rx) = oneshot::channel();
                let (shard_tx, _) = shard.send_target();
                if shard_tx
                    .send(ShardMsg::FlushNow { done: done_tx })
                    .await
                    .is_ok()
                {
                    dones.push(done_rx);
                }
            }
        }
        for rx in dones {
            let _ = rx.await;
        }
    }

    /// Flushes every live generation's shard actors, across all generations, so
    /// a retiring generation's buffers drain too (ADR-0052 section 2). The actor
    /// tasks end on their own once their channels close after the drain; the
    /// `done` acknowledgement fires after the flush, so durability holds without
    /// joining the detached tasks.
    ///
    /// Sets drain largest first, each finished before the next is signalled:
    /// a retiring set's drain may hand rows back (ADR-1642 scan-set
    /// amendment). A retired-index hand-back always goes to a smaller set,
    /// which is still running and takes the rows. A generation-mismatch
    /// hand-back to a larger set finds that set already draining or drained:
    /// each actor closes its mailbox before its teardown flush and absorbs
    /// every hand-back it had already accepted into the buffers that flush
    /// writes, so such a send either landed before the close and is written
    /// by the larger set, or finds the target closed and the source writes
    /// the rows in place on the flush that tried. The sets are listed again
    /// after each one, since a hand-back can construct the current
    /// generation's set during the drain.
    pub async fn shutdown(self) {
        let mut drained = Vec::new();
        while let Some((count, set)) = self.switch.largest_undrained_set(&drained) {
            drained.push(count);
            let mut dones = Vec::new();
            for shard in set.iter() {
                let (done_tx, done_rx) = oneshot::channel();
                let (shard_tx, _) = shard.send_target();
                let _ = shard_tx.send(ShardMsg::Shutdown { done: done_tx }).await;
                dones.push(done_rx);
            }
            for rx in dones {
                let _ = rx.await;
            }
        }
    }
}

/// How many fan-outs a router's `flush_all` makes at most while passes keep
/// handing rows back. Two always suffice when every hand-back goes to the
/// current generation; the third covers a reshard activating mid-drain.
pub(crate) const HAND_BACK_DRAIN_PASSES: usize = 3;

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::{AtomicI64, Ordering};

    use ravel_catalog::ShardGeneration;
    use ravel_object_store::list_all;
    use ravel_object_store::memory::MemoryStore;
    use ravel_types::{Label, LabelSet, METRIC_NAME_LABEL, Sample, SeriesId};

    use super::*;

    const NS_PER_HOUR: i64 = 3_600_000_000_000;

    struct FrozenClock(AtomicI64);

    impl Clock for FrozenClock {
        fn now_ns(&self) -> i64 {
            self.0.load(Ordering::SeqCst)
        }

        fn sleep(&self, _dur: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
            // Never resolves: the test drives flushing explicitly via
            // `flush_all`, not via the actor's age-based tick. A sleep that
            // completes immediately turns the actor's `tokio::select!` loop
            // into a synchronous spin that never yields to the executor.
            Box::pin(std::future::pending())
        }
    }

    fn test_point(tenant: &TenantId, metric: &str, ts_ns: i64, value: f64) -> NormalizedPoint {
        let labels = LabelSet::new(vec![Label {
            name: METRIC_NAME_LABEL.to_string(),
            value: metric.to_string(),
        }])
        .expect("valid labels");
        let series_id = SeriesId::compute(tenant, metric, &labels).expect("series id");
        NormalizedPoint {
            series_id,
            labels: Arc::new(labels),
            sample: Sample { ts_ns, value },
            is_monotonic_sum: false,
            temporality: ravel_otlp::Temporality::Cumulative,
        }
    }

    /// Test debt (formal/tla/TRACEABILITY.md, ingest row 3, `DoAdmit` write
    /// path): an admitted write lands on the shard `shard_for` selects for
    /// the generation's active count at the write's hour, not on the
    /// process's default (generation 0) count -- so a write flushed after a
    /// reshard has activated is durable on the *new* topology's shard, and
    /// that shard is independently confirmed both by the returned commit
    /// token and by the commit record actually found in the store.
    #[tokio::test]
    async fn admitted_write_lands_on_the_shard_the_routed_count_selects() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        // Flush open checks the reading against the 2020 plausibility floor
        // (crate::config::MIN_PLAUSIBLE_INGEST_CLOCK_NS), so the test clock
        // must sit in real epoch-hour territory, not small offsets from 0.
        let base_hour = crate::config::MIN_PLAUSIBLE_INGEST_CLOCK_NS / NS_PER_HOUR + 10;
        let t0 = base_hour * NS_PER_HOUR;
        let clock = Arc::new(FrozenClock(AtomicI64::new(t0)));
        let router = IngestRouter::new(
            IngestConfig {
                shard_count: 4,
                ..IngestConfig::default()
            },
            Arc::clone(&store),
            Signal::Metrics,
            clock.clone(),
            Arc::new(crate::pending_ack::PendingAckBudget::new(0)),
        );

        let tenant = TenantId::new("acme");
        // A reshard to 8 shards activates at the seed hour itself. Seeding
        // this via `refresh_generations` (never touches the store) and
        // writing at that same instant keeps the cached view fresh (well
        // within the refresh interval `C`), so the write routes on this
        // history directly instead of falling back to the process default.
        let activation_hour = u32::try_from(base_hour).expect("fits u32");
        router.refresh_generations(
            tenant.hash(),
            vec![
                ShardGeneration {
                    generation: 0,
                    shard_count: 4,
                    activation_hour: 0,
                    appended_unix_ns: 0,
                },
                ShardGeneration {
                    generation: 1,
                    shard_count: 8,
                    activation_hour,
                    appended_unix_ns: 0,
                },
            ],
            t0,
        );

        let point = test_point(&tenant, "cpu_usage", t0, 1.0);
        let expected_shard = shard_for(&point.series_id, 8);
        // The process default (4 shards) must route this point to a
        // different shard than the routed (post-reshard, 8-shard) count, or a
        // write that used the wrong count would land on `expected_shard` by
        // coincidence and both assertions below would still pass.
        assert_ne!(
            shard_for(&point.series_id, 4),
            expected_shard,
            "this series id must not land on the same shard under the process \
             default count (4) and the routed count (8), or routing with the \
             wrong count would go undetected"
        );

        // The frozen clock never ages past `max_flush_delay` on its own, so
        // `flush_all` must run concurrently with (not after) the write, and
        // after (not before) the write's own enqueue; joining the two
        // futures interleaves them correctly (crates/ravel-ingest/tests/
        // acks_and_modes.rs uses the same pattern).
        let (write_result, ()) = tokio::join!(
            router.write(
                tenant.clone(),
                vec![point],
                WriteMode::Strict,
                Duration::from_secs(5),
            ),
            router.flush_all(),
        );
        let receipt = write_result.expect("strict write on the routed 8-shard generation succeeds");

        assert_eq!(receipt.tokens.len(), 1, "one shard was involved");
        assert_eq!(
            receipt.tokens[0].shard, expected_shard,
            "the receipt's token names the shard `shard_for` selects for the \
             routed (post-reshard) count, not the process default"
        );

        let objects = list_all(store.as_ref(), "t/").await.expect("list");
        let commit_key = objects
            .iter()
            .find(|o| o.key.contains("/c/"))
            .expect("exactly one commit record")
            .key
            .clone();
        let raw = store
            .get(&commit_key, ravel_object_store::GetRange::Full)
            .await
            .expect("get commit record");
        let decoded = ravel_commit::record::decode(&raw.data).expect("decode commit record");
        assert_eq!(
            decoded.shard, expected_shard,
            "the commit record durably placed in the store names the same \
             routed shard, not a stale generation-0 count"
        );
        assert_eq!(decoded.series_count, 1);
        assert_eq!(decoded.sample_count, 1);
    }

    async fn buffered_write(
        router: &IngestRouter,
        tenant: &TenantId,
        ts_ns: i64,
    ) -> Result<WriteReceipt, WriteError> {
        router
            .write(
                tenant.clone(),
                vec![test_point(tenant, "cpu", ts_ns, 1.0)],
                WriteMode::Buffered,
                Duration::from_secs(5),
            )
            .await
    }

    const NS_PER_SEC: i64 = 1_000_000_000;

    /// Issue #3653: while a tenant's provisioning record cannot be read, the
    /// router reads it at most once per backoff window, refuses every write in
    /// between with `StaleProvisioningView` without a GET, reads again once the
    /// window passes, and routes, with the backoff entry gone, once a read
    /// succeeds. The failure counter counts GETs, not refused writes.
    #[tokio::test]
    async fn failed_provisioning_read_is_retried_once_per_backoff_window() {
        use ravel_object_store::fault::{FaultKind, Op};

        let tenant = TenantId::new("acme");
        let key = ravel_catalog::provisioning_key(&tenant.hash(), Signal::Metrics);
        let store = crate::read_backoff::failing_then_passing_get_store(&key, 2);
        let base_hour = crate::config::MIN_PLAUSIBLE_INGEST_CLOCK_NS / NS_PER_HOUR + 10;
        let t0 = base_hour * NS_PER_HOUR;
        let clock = Arc::new(FrozenClock(AtomicI64::new(t0)));
        let router = IngestRouter::new(
            IngestConfig {
                shard_count: 4,
                ..IngestConfig::default()
            },
            store.clone(),
            Signal::Metrics,
            clock.clone(),
            Arc::new(PendingAckBudget::new(0)),
        );
        const K: u64 = 5;

        // First window: K refused writes, one GET.
        for _ in 0..K {
            let err = buffered_write(&router, &tenant, t0)
                .await
                .expect_err("an unread record refuses the write");
            assert!(matches!(err, WriteError::StaleProvisioningView), "{err:?}");
            assert_eq!(store.sequence_progress(0), 1, "one GET in the first window");
        }
        assert_eq!(store.fault_count(Op::Get, FaultKind::Transient), 1);
        let entry = router
            .switch
            .read_backoff_entry(tenant.hash())
            .expect("a failed read arms the backoff");
        assert_eq!(entry.retry_at_ns(), t0 + NS_PER_SEC);

        // The last nanosecond of the window still issues no GET.
        clock.0.store(t0 + NS_PER_SEC - 1, Ordering::SeqCst);
        buffered_write(&router, &tenant, t0)
            .await
            .expect_err("still inside the window");
        assert_eq!(store.sequence_progress(0), 1);

        // Past the window: exactly one more GET, which fails and doubles the
        // window to 2 s.
        let t1 = t0 + NS_PER_SEC;
        clock.0.store(t1, Ordering::SeqCst);
        for _ in 0..K {
            let err = buffered_write(&router, &tenant, t1)
                .await
                .expect_err("the second read fails too");
            assert!(matches!(err, WriteError::StaleProvisioningView), "{err:?}");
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
                .read_backoff_entry(tenant.hash())
                .expect("still backing off")
                .retry_at_ns(),
            t1 + 2 * NS_PER_SEC
        );

        // The fault has cleared; once the window passes the next write reads,
        // routes, and the backoff entry is gone.
        let t2 = t1 + 2 * NS_PER_SEC;
        clock.0.store(t2, Ordering::SeqCst);
        buffered_write(&router, &tenant, t2)
            .await
            .expect("the record reads back and the write routes");
        assert_eq!(store.sequence_progress(0), 3);
        assert_eq!(router.switch.read_backoff_entry(tenant.hash()), None);

        let snapshot = router.metrics_snapshot();
        assert_eq!(
            snapshot.provisioning_read_failures_store, 2,
            "one per failed GET, not per refused write"
        );
        assert_eq!(snapshot.provisioning_read_failures_decode, 0);
        assert_eq!(snapshot.stale_provisioning_flushes, 2 * K + 1);
    }

    /// Issue #3653: the backoff does not take away the grace window. A tenant
    /// with a cached view inside its grace horizon keeps routing while its
    /// record cannot be read, with one GET per backoff window, and idle
    /// eviction removes the backoff entry.
    #[tokio::test]
    async fn backoff_still_routes_inside_the_grace_window() {
        use ravel_object_store::fault::{FaultKind, Op};

        let tenant = TenantId::new("acme");
        let key = ravel_catalog::provisioning_key(&tenant.hash(), Signal::Metrics);
        let store = crate::read_backoff::failing_then_passing_get_store(&key, 8);
        let base_hour = crate::config::MIN_PLAUSIBLE_INGEST_CLOCK_NS / NS_PER_HOUR + 10;
        let t0 = base_hour * NS_PER_HOUR;
        let clock = Arc::new(FrozenClock(AtomicI64::new(t0)));
        let router = IngestRouter::new(
            IngestConfig {
                shard_count: 4,
                ..IngestConfig::default()
            },
            store.clone(),
            Signal::Metrics,
            clock.clone(),
            Arc::new(PendingAckBudget::new(0)),
        );
        router.refresh_generations(
            tenant.hash(),
            vec![ShardGeneration {
                generation: 0,
                shard_count: 4,
                activation_hour: 0,
                appended_unix_ns: 0,
            }],
            t0,
        );
        let stale = t0 + DEFAULT_REFRESH_INTERVAL_NS + 1;
        clock.0.store(stale, Ordering::SeqCst);
        const K: u64 = 4;
        for _ in 0..K {
            buffered_write(&router, &tenant, stale)
                .await
                .expect("inside the grace horizon the write routes");
        }
        assert_eq!(store.sequence_progress(0), 1, "one GET in the window");
        assert_eq!(store.fault_count(Op::Get, FaultKind::Transient), 1);
        let snapshot = router.metrics_snapshot();
        assert_eq!(snapshot.grace_extended_stale_flushes, K);
        assert_eq!(snapshot.stale_provisioning_flushes, 0);
        assert_eq!(snapshot.provisioning_read_failures_store, 1);
        assert!(router.switch.read_backoff_entry(tenant.hash()).is_some());

        // Past the window the router reads again, and still routes on grace.
        let next = stale + NS_PER_SEC;
        clock.0.store(next, Ordering::SeqCst);
        for _ in 0..K {
            buffered_write(&router, &tenant, next)
                .await
                .expect("still inside the grace horizon");
        }
        assert_eq!(
            store.sequence_progress(0),
            2,
            "one more GET after the window"
        );
        assert_eq!(
            router.metrics_snapshot().grace_extended_stale_flushes,
            2 * K
        );

        let ttl = 60 * NS_PER_SEC;
        router.evict_idle_generation_views(next + ttl + 1, ttl);
        assert_eq!(
            router.switch.read_backoff_entry(tenant.hash()),
            None,
            "idle eviction removes the backoff entry"
        );
    }

    /// Issue #4363: the grace window routes a row only when its flush opens
    /// inside the horizon. A buffered write whose flush trigger can fire past
    /// the horizon is refused with the retryable `StaleProvisioningView` and
    /// charges nothing, from `flush_trigger_age_bound_ns` before the horizon
    /// on; one nanosecond earlier the write routes on grace and is buffered.
    #[tokio::test]
    async fn grace_routing_refuses_a_write_whose_flush_opens_past_the_horizon() {
        use crate::budget::{IngestByteBudget, IngestByteBudgetLimit};

        let tenant = TenantId::new("acme");
        let key = ravel_catalog::provisioning_key(&tenant.hash(), Signal::Metrics);
        let store = crate::read_backoff::failing_then_passing_get_store(&key, 8);
        let base_hour = crate::config::MIN_PLAUSIBLE_INGEST_CLOCK_NS / NS_PER_HOUR + 10;
        let t0 = base_hour * NS_PER_HOUR;
        let clock = Arc::new(FrozenClock(AtomicI64::new(t0)));
        let config = IngestConfig {
            shard_count: 4,
            ..IngestConfig::default()
        };
        let lead = config.flush_trigger_age_bound_ns();
        assert!(lead > 0 && lead < NS_PER_HOUR, "{lead}");
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Unlimited);
        let router = IngestRouter::new(
            config,
            store.clone(),
            Signal::Metrics,
            clock.clone(),
            Arc::new(PendingAckBudget::new(0)),
        )
        .with_budget(Arc::clone(&budget));
        router.refresh_generations(
            tenant.hash(),
            vec![ShardGeneration {
                generation: 0,
                shard_count: 4,
                activation_hour: 0,
                appended_unix_ns: 0,
            }],
            t0,
        );
        // Refreshed in hour `base_hour`, the view is trusted before hour
        // `base_hour + 2` (min_lead_hours of the default C).
        let horizon_ns = (base_hour + 2) * NS_PER_HOUR;

        let last_window = horizon_ns - lead;
        clock.0.store(last_window, Ordering::SeqCst);
        let err = buffered_write(&router, &tenant, last_window)
            .await
            .expect_err("a flush that can open past the horizon is refused");
        assert!(matches!(err, WriteError::StaleProvisioningView), "{err:?}");
        assert!(err.is_retryable());
        assert_eq!(
            budget.in_flight_bytes(),
            0,
            "the refused write buffers nothing"
        );
        let snapshot = router.metrics_snapshot();
        assert_eq!(snapshot.stale_provisioning_flushes, 1);
        assert_eq!(snapshot.grace_extended_stale_flushes, 0);

        let earlier = last_window - 1;
        clock.0.store(earlier, Ordering::SeqCst);
        buffered_write(&router, &tenant, earlier)
            .await
            .expect("a flush that opens inside the horizon routes on grace");
        assert!(budget.in_flight_bytes() > 0, "the routed write is buffered");
        let snapshot = router.metrics_snapshot();
        assert_eq!(snapshot.stale_provisioning_flushes, 1);
        assert_eq!(snapshot.grace_extended_stale_flushes, 1);
    }

    /// Issue #5817, the metrics side of
    /// `log_router::tests::a_silent_provisioning_read_does_not_hold_a_write_inside_the_grace_window`.
    #[tokio::test(start_paused = true)]
    async fn a_silent_provisioning_read_does_not_hold_a_write_inside_the_grace_window() {
        use crate::generation::STALE_VIEW_READ_WAIT;

        let tenant = TenantId::new("acme");
        let key = ravel_catalog::provisioning_key(&tenant.hash(), Signal::Metrics);
        let (store, gate) = crate::read_backoff::silent_get_store(&key, 0);
        let base_hour = crate::config::MIN_PLAUSIBLE_INGEST_CLOCK_NS / NS_PER_HOUR + 10;
        let t0 = base_hour * NS_PER_HOUR;
        let stale = t0 + DEFAULT_REFRESH_INTERVAL_NS + 1;
        let router = IngestRouter::new(
            IngestConfig {
                shard_count: 4,
                ..IngestConfig::default()
            },
            store.clone(),
            Signal::Metrics,
            Arc::new(FrozenClock(AtomicI64::new(stale))),
            Arc::new(PendingAckBudget::new(0)),
        );
        router.refresh_generations(tenant.hash(), vec![], t0);

        for (writes, waits) in [(1, STALE_VIEW_READ_WAIT), (2, Duration::ZERO)] {
            let start = tokio::time::Instant::now();
            let write = buffered_write(&router, &tenant, stale);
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

    /// A one-shard router whose shard's mailbox holds one message and never
    /// flushes on its own.
    fn one_slot_router() -> IngestRouter {
        IngestRouter::new(
            IngestConfig {
                shard_count: 1,
                channel_depth: 1,
                max_flush_delay: Duration::from_secs(3600),
                max_flush_delay_idle: Duration::from_secs(3600),
                flush_tick: Duration::from_secs(3600),
                ..IngestConfig::default()
            },
            Arc::new(MemoryStore::new()),
            Signal::Metrics,
            Arc::new(crate::clock::SystemClock),
            Arc::new(PendingAckBudget::new(0)),
        )
    }

    /// The public methods that enqueue a metrics write. The `write*` ones call
    /// these.
    #[derive(Debug, Clone, Copy)]
    enum SendPath {
        Points,
        Values,
        ValuesWithExemplars,
        Admitted,
    }

    impl SendPath {
        const ALL: [SendPath; 4] = [
            SendPath::Points,
            SendPath::Values,
            SendPath::ValuesWithExemplars,
            SendPath::Admitted,
        ];

        /// Sends `count` points of tenant `acme`; `None` for an accepted write.
        async fn send(
            self,
            router: &IngestRouter,
            count: i64,
            mode: WriteMode,
        ) -> Option<WriteError> {
            let tenant = TenantId::new("acme");
            let deadline = Duration::from_secs(30);
            let points: Vec<NormalizedPoint> = (0..count)
                .map(|i| test_point(&tenant, "cpu", 1_000 + i, 1.0))
                .collect();
            let values = || points.iter().cloned().map(IngestPoint::from).collect();
            let submitted = match self {
                SendPath::Points => router.submit(tenant, points, mode, deadline).await,
                SendPath::Values => router.submit_values(tenant, values(), mode, deadline).await,
                SendPath::ValuesWithExemplars => {
                    router
                        .submit_values_with_exemplars(tenant, values(), Vec::new(), mode, deadline)
                        .await
                }
                SendPath::Admitted => {
                    router
                        .submit_admitted(tenant, values(), Vec::new(), mode, deadline, None)
                        .await
                }
            };
            match submitted {
                Ok(submitted) => submitted.acks().await.err(),
                Err(err) => Some(err),
            }
        }
    }

    /// The gauge of points acknowledged and not yet written rises before the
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
                snap.buffered_points_total, 3,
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
            let set = router
                .active_set(
                    TenantId::new("acme").hash(),
                    crate::clock::SystemClock.now_ns(),
                )
                .await
                .expect("active set");
            let (done, answered) = oneshot::channel();
            let (shard_tx, _) = set[0].send_target();
            assert!(
                shard_tx.try_send(ShardMsg::Shutdown { done }).is_ok(),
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
                    matches!(refused, Some(WriteError::ShardUnavailable)),
                    "{path:?}: {refused:?}"
                );
            }
            answered.await.expect("Shutdown answered");
            assert_eq!(gauge(), 0, "{path:?}");
            assert_eq!(router.metrics_snapshot().acked_rows, Default::default());
        }
    }

    /// ADR-1702 task 9: a gated encode that panics, or that the gate cancels,
    /// fails its flush with the retryable `ShardUnavailable` an encode panic
    /// gave before the gate, not the client-fault `SegmentBuild`. Nothing is
    /// stored, `flush_gate_faults` moves by exactly one and no abandoned_*
    /// counter moves, the shard does not die, and the next write commits.
    #[tokio::test]
    async fn gate_failed_metrics_encode_fails_the_strict_write_retryably() {
        for injected in [
            ravel_cpu_gate::CpuGateError::Panicked,
            ravel_cpu_gate::CpuGateError::Cancelled,
        ] {
            let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
            let gate = Arc::new(WriteGate::new(
                ravel_cpu_gate::CpuGateConfig {
                    inline_floor_bytes: 0,
                    ..ravel_cpu_gate::CpuGateConfig::with_permits(1)
                },
                Arc::new(ravel_cpu_gate::InstantClock::new()),
            ));
            let router = IngestRouter::new(
                IngestConfig {
                    shard_count: 1,
                    target_bytes: 1,
                    ..IngestConfig::default()
                },
                Arc::clone(&store),
                Signal::Metrics,
                Arc::new(crate::clock::SystemClock),
                Arc::new(PendingAckBudget::new(0)),
            )
            .with_write_gate(gate);
            router.write_gate.fail_next_encode(injected);
            let tenant = TenantId::new("acme");
            let err = router
                .write(
                    tenant.clone(),
                    vec![test_point(&tenant, "cpu", 1_000, 1.0)],
                    WriteMode::Strict,
                    Duration::from_secs(30),
                )
                .await
                .expect_err("a failed gate encode fails the write");
            assert!(
                matches!(err, WriteError::ShardUnavailable),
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
                    tenant.clone(),
                    vec![test_point(&tenant, "cpu", 2_000, 2.0)],
                    WriteMode::Strict,
                    Duration::from_secs(30),
                )
                .await
                .expect("the shard survives and the next write commits");
            assert_eq!(router.metrics().snapshot().flush_gate_faults, 1);
        }
    }

    const STRICT_METRICS_ACK: &str = "commit: a strict metrics ack names a durable commit record";
    const ONE_IDENTITY_ONE_CONTENT: &str = "commit: one commit identity holds one content hash";

    /// A one-shard strict-mode router over `store` that flushes on every
    /// write, on a clock that never moves on its own: no flush deadline or
    /// age trigger can fire during a test.
    fn flush_every_write(store: Arc<dyn ObjectStoreBackend>) -> IngestRouter {
        IngestRouter::new(
            IngestConfig {
                shard_count: 1,
                target_bytes: 1,
                ..IngestConfig::default()
            },
            store,
            Signal::Metrics,
            crate::compat_signal_tests::ManualClock::new(),
            Arc::new(PendingAckBudget::new(0)),
        )
    }

    /// The router's ack wait is on the tokio timer, not the injected clock. A
    /// write that must ack while its commit PUT is held gets this bound, so a
    /// build that waits for the commit fails in seconds.
    const HELD_COMMIT_ACK_BOUND: Duration = Duration::from_secs(2);

    #[tokio::test]
    async fn strict_metrics_ack_names_a_durable_commit_record() {
        if !invariant_capture::capturing() {
            return;
        }
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let router = flush_every_write(Arc::clone(&store));
        let tenant = TenantId::new("strict-ack-holds");
        let receipt = router
            .write(
                tenant.clone(),
                vec![test_point(&tenant, "cpu", 1_000, 1.0)],
                WriteMode::Strict,
                Duration::from_secs(30),
            )
            .await
            .expect("strict write");
        assert_eq!(receipt.tokens.len(), 1);

        let evaluations =
            invariant_capture::evaluations(STRICT_METRICS_ACK, &tenant.hash().to_hex());
        assert_eq!(evaluations.len(), 1, "{evaluations:?}");
        assert!(evaluations[0].0, "{evaluations:?}");
        assert!(evaluations[0].1.contains(&receipt.tokens[0].encode()));
        router.flush_all().await;
    }

    /// `commit/ack-before-commit`: the flush acks its waiters as soon as it
    /// starts, so the strict write returns while its commit PUT is held. The
    /// property's HEAD of the token's commit key answers NotFound.
    #[tokio::test]
    async fn mutant_ack_at_enqueue_acks_before_the_commit_exists() {
        use ravel_object_store::fault::{FaultPlan, FaultStore, Occurrence, Op};

        let Some(_mutant) = invariant_capture::scoped_mutant("commit/ack-before-commit") else {
            return;
        };
        let fault_store = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
        let gate = fault_store.hold(Op::Put, Some("/c/".to_owned()), Occurrence::Nth(1));
        let store: Arc<dyn ObjectStoreBackend> = fault_store.clone();
        let router = flush_every_write(Arc::clone(&store));
        let tenant = TenantId::new("strict-ack-mutant");
        let outcome = router
            .write(
                tenant.clone(),
                vec![test_point(&tenant, "cpu", 1_000, 1.0)],
                WriteMode::Strict,
                HELD_COMMIT_ACK_BOUND,
            )
            .await;

        let evaluations =
            invariant_capture::evaluations(STRICT_METRICS_ACK, &tenant.hash().to_hex());
        assert!(
            evaluations.iter().any(|(held, _)| !held),
            "the strict-ack property never evaluated false under the mutant: {evaluations:?}"
        );
        outcome.expect("the mutant acks the write before its commit PUT");
        assert_eq!(gate.held_count(), 1, "the commit PUT is still held");
        for id in gate.held() {
            assert!(gate.release(id));
        }
        router.flush_all().await;
    }

    /// A key that cannot be constructed is no evidence of a missing record:
    /// [`commit_records_exist`] returns `None` (evaluate nothing), not
    /// `Some(false)` as reading an unconstructable key as a NotFound would.
    /// Non-vacuity: a well-formed token with no object returns `Some(false)`,
    /// so the function does read the store on a buildable key.
    #[tokio::test]
    async fn commit_records_exist_evaluates_nothing_on_a_key_construction_error() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = TenantId::new("commit-records-exist-key-error");
        let hash = tenant.hash();
        // `format_shard` refuses a shard above 9999, so this token has no key.
        let unbuildable = CommitToken {
            shard: 10_000,
            writer_id: uuid::Uuid::from_u128(1),
            epoch: 1,
            seq: 1,
            ingest_hour_bucket: 7,
        };
        assert_eq!(
            commit_records_exist(
                store.as_ref(),
                &hash,
                Signal::Metrics,
                std::slice::from_ref(&unbuildable),
                std::future::pending,
            )
            .await,
            None,
            "an unconstructable key evaluates nothing"
        );
        let absent = CommitToken {
            shard: 0,
            writer_id: uuid::Uuid::from_u128(2),
            epoch: 1,
            seq: 1,
            ingest_hour_bucket: 7,
        };
        assert_eq!(
            commit_records_exist(
                store.as_ref(),
                &hash,
                Signal::Metrics,
                std::slice::from_ref(&absent),
                std::future::pending,
            )
            .await,
            Some(false),
            "a buildable token whose record is absent is Some(false)"
        );
    }

    /// `commit/mismatched-identity-idempotent` pins the writer identity where
    /// the metrics router's first generation draws it and skips the hash
    /// compare. Two routers with the production identity source then commit
    /// different records under one commit key, and the second is told it
    /// published. Fails against drawing the first generation's identity inline
    /// with `rng.new_uuid()` (the mutant then never reaches that draw, so the
    /// two routers pick distinct identities and never collide).
    #[tokio::test]
    async fn mutant_pinned_writer_identity_breaks_metrics_first_generation() {
        let Some(_mutant) =
            invariant_capture::scoped_mutant("commit/mismatched-identity-idempotent")
        else {
            return;
        };
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let first = flush_every_write(Arc::clone(&store));
        let second = flush_every_write(Arc::clone(&store));
        let tenant = TenantId::new("metrics-one-identity-mutant");
        let a = first
            .write(
                tenant.clone(),
                vec![test_point(&tenant, "cpu", 1_000, 1.0)],
                WriteMode::Strict,
                HELD_COMMIT_ACK_BOUND,
            )
            .await
            .expect("the first router commits");
        let b = second
            .write(
                tenant.clone(),
                vec![test_point(&tenant, "cpu", 2_000, 2.0)],
                WriteMode::Strict,
                HELD_COMMIT_ACK_BOUND,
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

/// Test access to ravel-invariant's capture record and mutant selection.
/// This crate has no feature of its own that forwards
/// `ravel-invariant/capture` or `ravel-invariant/antithesis-mutants`, so the
/// gate is an assertion macro: its condition is compiled and run only when
/// ravel-invariant evaluates assertions (`antithesis` or `capture`), and the
/// default build expands it to nothing.
#[cfg(test)]
#[allow(clippy::expect_used)]
pub(crate) mod invariant_capture {
    use std::any::Any;
    use std::cell::{Cell, RefCell};

    /// True in the invariants lane, where evaluations are recorded
    /// (`ravel-invariant/capture`); false under `antithesis` alone, which
    /// evaluates the assertions and records nothing.
    pub(crate) fn capturing() -> bool {
        let on = Cell::new(false);
        ravel_invariant::inv_sometimes!(
            {
                on.set(ravel_invariant::test_support::capturing());
                true
            },
            "ravel-ingest test: evaluations are captured",
            ""
        );
        on.get()
    }

    /// Selects mutant `name` on this thread until the returned guard drops;
    /// `None` outside the invariants lane.
    pub(crate) fn scoped_mutant(name: &'static str) -> Option<Box<dyn Any>> {
        let guard: RefCell<Option<Box<dyn Any>>> = RefCell::new(None);
        let _ = name;
        ravel_invariant::inv_sometimes!(
            {
                *guard.borrow_mut() = ravel_invariant::test_support::scoped_mutant(name)
                    .expect("a registered mutant");
                true
            },
            "ravel-ingest test: a mutant is scoped",
            ""
        );
        guard.into_inner()
    }

    /// `(condition, details)` of every captured evaluation of `message` whose
    /// details mention `needle`; empty outside the invariants lane.
    pub(crate) fn evaluations(message: &'static str, needle: &str) -> Vec<(bool, String)> {
        let found = RefCell::new(Vec::new());
        let _ = (message, needle);
        ravel_invariant::inv_sometimes!(
            {
                *found.borrow_mut() =
                    ravel_invariant::test_support::evaluations(message, needle).unwrap_or_default();
                true
            },
            "ravel-ingest test: evaluations are read",
            ""
        );
        found.into_inner()
    }
}
