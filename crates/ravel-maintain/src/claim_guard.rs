//! The maintenance side of the bucket claim protocol (ADR-1029 decisions 3
//! to 5 and its 2026-10-03 amendment): take a per-bucket claim before a
//! compaction or an erasure rewrite builds, consult it at the pipeline's
//! quiescent checkpoints, and cancel a run whose claim is gone.
//!
//! # What this buys, and what it does not
//!
//! Between two compactions a claim suppresses DUPLICATE WORK and nothing else.
//! Two processes that compact one sealed bucket already converge on a single
//! compaction record at its `CreateIfAbsent` ([`crate::publish`]), so a
//! duplicate is a cost problem, never a correctness one, and a paused owner
//! that lost its claim, woke, and finished anyway still converges at the
//! content-addressed part keys and the record PUT.
//!
//! Between a compaction and an erasure rewrite it is a fence: their records
//! have different keys, so `CreateIfAbsent` does not serialize them, and a
//! compaction published over inputs an erasure rewrite already rewrote serves
//! the erased rows again (issue #2199). See the section on the fence below.
//!
//! The primitive itself -- the key space, the payload, acquire/renew/steal/
//! complete and their outcome enums -- lives in [`ravel_fleet::claim`]. This
//! module is the compaction-specific half: when a claim is worth taking, where
//! the run is allowed to stop, and how a lost claim turns into
//! [`crate::publish::PublishOutcome::Abandoned`].
//!
//! # The checkpoints
//!
//! The claim is acquired at the first of ADR-1029 decision 3's five quiescent
//! points, and [`Checkpoint`] names the other four. At each of those the guard
//! renews if a third of the lease has elapsed since its last successful write,
//! and reports [`Verdict::Cancel`] if that renewal was
//! rejected because the claim was stolen or is gone. Any other store error on
//! the renewal is not a cancel: the checkpoint returns it, and the run fails
//! with it before its record PUT. A cancelled run publishes nothing:
//! the parts it already PUT stay where they are, which is safe for exactly the
//! reason [`crate::publish::PublishOutcome::Abandoned`] documents (parts are
//! content-addressed and deterministic over the frozen input set, so a later
//! run republishes the identical keys, and sweep rule 3 collects any leftover).
//!
//! # Where the claim is taken
//!
//! A compaction acquires the claim after the bucket listing and after the
//! input commit records are read, where the retired cost gate needed it; an
//! erasure rewrite acquires it after its live-record resolution. Both precede
//! every catalog and block read and every PUT. Outside its claim requests, a contender refused the claim has paid the
//! bucket listing and one GET per input commit record, and no catalog, block
//! or part request (ADR-1029, the amendment on where the claim is taken).
//!
//! # Jitter is paid on the contended path only
//!
//! The first `CreateIfAbsent` is issued with no wait: it resolves the race on
//! its own, and an uncontended bucket has nobody to decorrelate from. The
//! deterministic jitter is waited out, through the participant's
//! [`ClaimSleeper`], before the two writes that follow a refused create: the
//! steal of an expired claim, and the second `CreateIfAbsent` after a claim
//! vanished between the refusal and its read. Each of those waits once. The
//! third write that can follow a refused create, the same-process reclaim,
//! pays none: it contends with no other process.
//! [`ClaimSkip::reschedule_after_unix_ms`] for a held claim is one millisecond
//! past the holder's expiry and carries no jitter, so the retry scheduled from
//! it pays the jitter once, before its steal (ADR-1029, the amendment on
//! jitter on the contended path).
//!
//! # An unreadable claim holds its bucket up to the lease ceiling
//!
//! A claim whose payload does not decode (corruption or a forged object; a
//! claim at a newer or zero `format_version` is version-protected instead,
//! below) declares no lease this build can read, so it is judged by
//! [`ravel_fleet::claim::MAX_OBSERVED_LEASE_MS`].
//! Until its age by the store's `last_modified` exceeds that ceiling plus this
//! contender's jitter, the bucket is deferred with
//! [`ClaimSkipReason::UnreadableClaim`]. Past it, [`ClaimGuard::acquire`]
//! steals the claim under CAS on the observed version, so the pass that runs
//! holds the claim and is fenced like any other (ADR-1029, the 2026-10-03 and
//! 2026-11-09 amendments). The reschedule point already carries the jitter,
//! so that steal waits none. The skip's [`ClaimSkip::recheck_after_unix_ms`]
//! is capped at one configured lease (capped at the 24 h ceiling) plus the
//! jitter past the observation, so a caller looks again about once per lease
//! and a claim deleted by hand releases the bucket within that, not at the
//! steal threshold.
//!
//! # A version-protected claim is never stolen
//!
//! A claim whose `format_version` is 0 (never written by any build) or above
//! [`ravel_fleet::claim::CLAIM_FORMAT_VERSION`] (written by a newer build) is
//! not merely unreadable, it is version-protected (ADR-4233 decision 4, H8):
//! [`ClaimGuard::acquire`] never attempts a steal, at any age, and reports
//! [`ClaimSkipReason::VersionProtectedClaim`] instead of
//! [`ClaimSkipReason::UnreadableClaim`]. The bucket stays held until an
//! operator deletes the claim object by hand or a build that knows the
//! version reclaims it; the skip's recheck point is one lease plus jitter
//! away, as for an unreadable claim, so a running process notices a hand
//! delete without a restart. This process logs the hazard once per claim at
//! `warn`, not on every tick.
//!
//! # The claim fences compaction against the erasure rewrite
//!
//! Since the 2026-10-03 amendment a claim is not only a cost measure. The
//! compaction pass and the erasure rewrite pass each take the bucket's claim
//! through [`claim_bucket`] before they build, and hold it through their record
//! PUT, so one cannot publish over a record set the other planned from. Neither
//! pass skips it for a small bucket. Each pass also re-lists the bucket after
//! its last checkpoint and aborts if the record set changed
//! ([`crate::rewrite::relist_changed`]). That second check narrows the window
//! a claim leaves open (an owner paused past its lease after its last
//! checkpoint), and it is the only fence for a caller that takes no claims at
//! all: no [`ClaimParticipant`] installed, or coordination off.
//!
//! # Time and requests
//!
//! Every decision reads the injected [`crate::clock::Clock`] the caller
//! installed on [`ClaimParticipant`]; nothing here reads `SystemTime::now()`.
//! The store requests the protocol issues are counted under
//! [`RequestPhase::Coordinate`], never pooled into the merge's own phases, and
//! as requests only: the payloads are built inside [`ravel_fleet::claim`] and
//! do not cross this seam. One interleaving undercounts by a single metadata
//! request, and says so where it is counted ([`ClaimGuard::acquire`]'s
//! `Vanished` arm).
//!
//! [`RequestPhase::Coordinate`]: crate::request_ledger::RequestPhase::Coordinate
//!
//! # A lost claim is not a store error
//!
//! A CAS that comes back `PreconditionFailed` means the claim was stolen, and
//! `NotFound` means the claim object is gone (a `MemoryStore` maps a CAS
//! against a missing key to `PreconditionFailed`, while the S3 adapter answers
//! `NotFound`, so both spellings reach this code from a live deployment).
//! Both are the same protocol fact -- this attempt is no longer the owner --
//! and both cancel the run at the next checkpoint rather than escalating. A
//! steal answered either way is the same lost race
//! ([`ClaimSkipReason::StealLost`]), and a completion answered either way is a
//! no-op.
//!
//! # A process reclaims its own leftover claim at once
//!
//! A renewal that fails with a genuine store error aborts the run
//! ([`crate::error::MaintainError::ClaimRenewFailed`]) and leaves the claim in
//! place: it was never confirmed lost, so it is never released. The next time
//! this same process contends for that bucket, [`ClaimGuard::contend`]
//! recognizes the observed holder as itself (by process id) and reclaims the
//! claim at once via [`ravel_fleet::claim::reclaim`], without waiting for the
//! lease to expire and without the jitter wait a contended steal pays. A
//! reclaim is reported as an acquisition, not a steal; a different process
//! still waits out the lease as before (ADR-1029, 2026-09-30 amendment; issue
//! #2156).

use std::collections::HashSet;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use futures::future::BoxFuture;

use ravel_fleet::claim::{
    self, Acquisition, ClaimConfig, ClaimObservation, ClaimOwner, Completion, Reclaim, Renewal,
    Steal, WorkId, WorkIdentity, jitter_ms,
};
use ravel_object_store::{ObjectStoreBackend, StoreError, Version};
use ravel_proto::sys::v1::CompactionClaim;
use uuid::Uuid;

use crate::bucket::Bucket;
use crate::clock::Clock;
use crate::config::{ClaimParticipant, CompactorConfig, Coordination};
use crate::error::{MaintainError, Result};
use crate::held_claims::HeldClaims;
use crate::request_ledger::{RequestLedger, RequestTimer, note_coordinate, request_timer};

/// One of the quiescent points a claimed run may be cancelled at (ADR-1029
/// decision 3). Ordered as the pipeline reaches them. Decision 3's first
/// point, after the gates, is where the claim is acquired, so it has no
/// variant here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Checkpoint {
    /// After the input listing and `input_set_hash`, before the per-input
    /// catalog fan-out.
    InputSet,
    /// The per-signal merge loop head: one stream (RLOG), one trace (RSPAN),
    /// one fetch window (RSEG).
    MergeLoop,
    /// Each part boundary, after the part PUT returns.
    PartBoundary,
    /// Immediately before the record publish.
    Publish,
}

impl Checkpoint {
    /// Stable snake_case name, for logs and error text.
    pub fn name(self) -> &'static str {
        match self {
            Checkpoint::InputSet => "input_set",
            Checkpoint::MergeLoop => "merge_loop",
            Checkpoint::PartBoundary => "part_boundary",
            Checkpoint::Publish => "publish",
        }
    }
}

/// What a checkpoint decided.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// The claim is held (or none was taken); the run continues.
    Continue,
    /// The claim is gone; the run stops here and publishes nothing.
    Cancel,
}

/// Why a bucket was not claimed by this run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimSkipReason {
    /// Another attempt holds a live claim.
    HeldByAnother,
    /// The claim had expired, but another thief's CAS landed first (or the
    /// owner was not dead and renewed, which moves the version and defeats the
    /// steal), or the claim object was gone by the steal's CAS.
    StealLost,
    /// The claim's payload does not decode, carries the never-written
    /// `UNSPECIFIED` state, or carries owner ids that do not parse, at a
    /// `format_version` this build understands, and the claim is not yet
    /// older than [`ravel_fleet::claim::MAX_OBSERVED_LEASE_MS`] plus this
    /// contender's jitter by the store's `last_modified`. Past that age the
    /// guard steals it, so without a write to the object the bucket is held
    /// for at most that long.
    UnreadableClaim,
    /// The claim's `format_version` is 0 (never written by any build) or
    /// above [`ravel_fleet::claim::CLAIM_FORMAT_VERSION`] (written by a newer
    /// build this one does not understand): ADR-4233 decision 4 (H8). Never
    /// stolen or overwritten at any age, unlike [`Self::UnreadableClaim`];
    /// the bucket is held until an operator deletes the claim object by hand
    /// or a build that knows the version reclaims it.
    VersionProtectedClaim,
    /// The claim existed at the `CreateIfAbsent` and was gone by the read that
    /// followed, twice in a row. One retry is free; a second vanishing means
    /// something outside this protocol is deleting claims, so the bucket is
    /// skipped rather than merged on an unproven assumption.
    VanishedTwice,
}

impl ClaimSkipReason {
    /// Stable snake_case name, for logs and reports.
    pub fn name(self) -> &'static str {
        match self {
            ClaimSkipReason::HeldByAnother => "held_by_another",
            ClaimSkipReason::StealLost => "steal_lost",
            ClaimSkipReason::UnreadableClaim => "unreadable_claim",
            ClaimSkipReason::VersionProtectedClaim => "version_protected_claim",
            ClaimSkipReason::VanishedTwice => "vanished_twice",
        }
    }
}

/// Everything a caller needs to report a claimed-away bucket and schedule its
/// retry, from one observation and with no polling.
#[derive(Debug, Clone)]
pub struct ClaimSkip {
    /// Why this run did not take the claim.
    pub reason: ClaimSkipReason,
    /// The claim's work id, in hex (the tail of its object key).
    pub work_id_hex: String,
    /// The holding process, when the claim payload was readable.
    pub holder_process_id: Option<Uuid>,
    /// `last_modified + lease`, from the store's own timestamp. `0` when there
    /// was no observation to date (a vanished claim). [`i64::MAX`], as is the
    /// reschedule point below, for [`ClaimSkipReason::VersionProtectedClaim`];
    /// its recheck point is one lease plus jitter from now, so a claim removed
    /// by hand releases the bucket without a restart.
    pub expiry_unix_ms: i64,
    /// The earliest this bucket should be retried: one millisecond past the
    /// holder's expiry (past the observation instant for a vanished claim).
    /// It carries no jitter, because the retry waits out this contender's
    /// jitter itself before it steals the expired claim. For an unreadable
    /// claim it is the instant the claim stops holding the bucket back, one
    /// millisecond past the lease ceiling plus this contender's jitter, and
    /// the retry from it steals without a further wait. Never steal before
    /// it.
    pub reschedule_after_unix_ms: i64,
    /// When a caller should next look at this bucket. Equal to
    /// `reschedule_after_unix_ms` for every reason except
    /// [`ClaimSkipReason::UnreadableClaim`], where it is capped at one
    /// configured lease (capped at the 24 h ceiling) plus this contender's
    /// jitter plus one millisecond past
    /// the observation, so a claim deleted by hand stops holding the bucket
    /// within about one lease rather than at the 24 h steal threshold. Each
    /// such look costs the rejected PUT plus one GET and one HEAD.
    pub recheck_after_unix_ms: i64,
}

/// What [`ClaimGuard::acquire`] did.
#[derive(Debug)]
pub enum Acquire {
    /// This run holds the claim: fresh, or stolen from an expired holder.
    /// Which is [`ClaimGuard::stolen`] (ADR-1029 decision 3's contended
    /// path), read after this returns.
    Acquired,
    /// The claim is not available to this run; see [`ClaimSkip`].
    Skipped(ClaimSkip),
}

/// How the contended-path jitter is waited out.
///
/// The jitter is a duration, not an instant, so the injected
/// [`crate::clock::Clock`] cannot shorten it; this hook is what lets a test
/// record the requested wait without paying it. Production uses
/// [`TokioSleeper`].
pub trait ClaimSleeper: Send + Sync {
    /// Wait for `duration`.
    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()>;
}

/// The production [`ClaimSleeper`]: tokio's timer.
#[derive(Debug, Default, Clone, Copy)]
pub struct TokioSleeper;

impl ClaimSleeper for TokioSleeper {
    fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
        Box::pin(tokio::time::sleep(duration))
    }
}

/// One bucket's claim, for the length of one compaction run.
///
/// Cheap to clone (one `Arc`): the driver installs a clone on its per-run
/// [`CompactorConfig`] so the merge's checkpoints can reach the same state.
/// Interior state is behind an async mutex, so a checkpoint reached from
/// inside a merge future is safe without the merge threading a `&mut`
/// anywhere.
#[derive(Clone)]
pub struct ClaimGuard {
    inner: Arc<Inner>,
}

struct Inner {
    identity: WorkIdentity,
    work_id: WorkId,
    owner: ClaimOwner,
    cfg: ClaimConfig,
    clock: Arc<dyn Clock>,
    sleeper: Arc<dyn ClaimSleeper>,
    ledger: Option<RequestLedger>,
    /// A third of the lease, in nanoseconds: the renewal cadence
    /// (ADR-1029 decision 3), evaluated at checkpoints and never on a timer.
    renew_after_ns: i64,
    /// The process's table of held claims, when the caller keeps one.
    held_claims: Option<HeldClaims>,
    state: tokio::sync::Mutex<State>,
}

impl Inner {
    /// List this guard's claim as acquired at `now_ns`.
    fn list_held(&self, now_ns: i64) {
        if let Some(table) = &self.held_claims {
            table.insert(
                &self.identity,
                self.work_id,
                self.owner.attempt_id,
                self.cfg.lease_duration,
                now_ns,
            );
        }
    }

    /// Record a successful renewal at `now_ns`.
    fn list_renewed(&self, now_ns: i64) {
        if let Some(table) = &self.held_claims {
            table.renewed(self.work_id, self.owner.attempt_id, now_ns);
        }
    }

    /// Take this guard's own entry off the table, if it has one.
    fn unlist(&self) {
        if let Some(table) = &self.held_claims {
            table.remove(self.work_id, self.owner.attempt_id);
        }
    }
}

/// Runs when the last clone of the guard goes, so a run that ends without
/// completing its claim leaves no entry behind.
impl Drop for Inner {
    fn drop(&mut self) {
        self.unlist();
    }
}

#[derive(Default)]
struct State {
    /// `Some` while this run owns the claim.
    held: Option<Held>,
    /// The checkpoint that cancelled the run, once one has.
    cancelled_at: Option<Checkpoint>,
    /// Whether [`ClaimGuard::acquire`] took this claim over from an expired
    /// holder (the contended path) rather than creating it fresh.
    stolen: bool,
    /// Successful renewals this run made.
    renewals: u32,
    /// Store requests the claim protocol issued for this run. The ledger
    /// counts the same events; this is readable without one installed.
    requests: u32,
}

struct Held {
    key: String,
    version: Version,
    payload: CompactionClaim,
    /// The injected clock's reading at the last successful acquire, steal, or
    /// renewal: what the renewal cadence measures from.
    last_write_ns: i64,
}

impl std::fmt::Debug for ClaimGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClaimGuard")
            .field("work_id", &self.inner.work_id.hex())
            .field("owner_process_id", &self.inner.owner.process_id)
            .finish_non_exhaustive()
    }
}

/// Process-wide dedup for the version-protected warn log: `true` the first
/// time `work_id` is seen, `false` on every later observation by this
/// process, across however many [`ClaimGuard`] instances contend for the same
/// bucket over the process's life. Process-global rather than per-guard
/// because a wedged bucket is re-contended by a fresh `ClaimGuard` on every
/// maintenance tick, and the hazard is worth one line per process, not one
/// per tick.
fn warn_version_protected_once(work_id: WorkId) -> bool {
    static WARNED: OnceLock<Mutex<HashSet<WorkId>>> = OnceLock::new();
    WARNED
        .get_or_init(|| Mutex::new(HashSet::new()))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(work_id)
}

impl ClaimGuard {
    /// A guard for `bucket`, claiming as `participant`, with `cfg`'s lease and
    /// jitter. No store request is issued until [`Self::acquire`].
    ///
    /// `attempt_id` is fresh per guard, so two successive runs by one process
    /// are distinguishable in the payload, which `process_id` alone cannot
    /// express.
    pub fn new(
        bucket: &Bucket,
        participant: &ClaimParticipant,
        cfg: ClaimConfig,
        ledger: Option<RequestLedger>,
    ) -> Self {
        Self::build(bucket, participant, cfg, ledger, None)
    }

    /// [`Self::new`], keeping this guard's entry in `held_claims` current: added
    /// once the claim is acquired, updated by each successful renewal, and
    /// removed when the claim is completed, when a checkpoint or the completion
    /// finds it lost, or when the last clone of the guard is dropped.
    ///
    /// A renewal or completion that fails with a store error leaves the entry
    /// as it was: the claim was not confirmed lost.
    pub fn with_held_claims(
        bucket: &Bucket,
        participant: &ClaimParticipant,
        cfg: ClaimConfig,
        ledger: Option<RequestLedger>,
        held_claims: HeldClaims,
    ) -> Self {
        Self::build(bucket, participant, cfg, ledger, Some(held_claims))
    }

    fn build(
        bucket: &Bucket,
        participant: &ClaimParticipant,
        cfg: ClaimConfig,
        ledger: Option<RequestLedger>,
        held_claims: Option<HeldClaims>,
    ) -> Self {
        let identity = WorkIdentity::new(
            bucket.tenant_hash,
            bucket.signal,
            bucket.shard,
            bucket.ingest_hour_bucket,
        );
        let clock = Arc::clone(participant.clock());
        let owner = ClaimOwner::new(participant.process_id(), Uuid::new_v4(), clock.now_ns());
        let lease_ns = i64::try_from(cfg.lease_duration.as_nanos()).unwrap_or(i64::MAX);
        ClaimGuard {
            inner: Arc::new(Inner {
                work_id: identity.work_id(),
                identity,
                owner,
                cfg,
                clock,
                sleeper: Arc::clone(participant.sleeper()),
                ledger,
                renew_after_ns: (lease_ns / 3).max(1),
                held_claims,
                state: tokio::sync::Mutex::new(State::default()),
            }),
        }
    }

    /// The claimed bucket's work id, in hex.
    pub fn work_id_hex(&self) -> String {
        self.inner.work_id.hex()
    }

    /// The checkpoint that cancelled this run, if one did.
    pub async fn cancelled_at(&self) -> Option<Checkpoint> {
        self.inner.state.lock().await.cancelled_at
    }

    /// Whether [`Self::acquire`] took this claim over from an expired holder
    /// rather than creating it fresh (ADR-1029 decision 3). `false` before
    /// `acquire` has returned `Ok(Acquire::Acquired)`.
    pub async fn stolen(&self) -> bool {
        self.inner.state.lock().await.stolen
    }

    /// Successful renewals this run has made.
    pub async fn renewals(&self) -> u32 {
        self.inner.state.lock().await.renewals
    }

    /// Store requests this run's claim protocol has issued so far. The same
    /// events land in [`crate::request_ledger::RequestPhase::Coordinate`] when
    /// a ledger is installed.
    pub async fn requests(&self) -> u32 {
        self.inner.state.lock().await.requests
    }

    /// Whether this run currently holds the claim.
    pub async fn is_held(&self) -> bool {
        self.inner.state.lock().await.held.is_some()
    }

    /// Take the claim.
    ///
    /// The first `CreateIfAbsent` goes out with no wait. The deterministic
    /// jitter (a pure function of the work id and this process id, see
    /// [`jitter_ms`]) is waited out through the participant's [`ClaimSleeper`]
    /// only on the contended path: once before the retried `CreateIfAbsent`
    /// that follows a vanished claim, and once before a steal. The reschedule
    /// point a held claim's skip reports carries none.
    ///
    /// An expired claim is stolen in the same call: the steal CASes against the
    /// observed version, so exactly one of N thieves wins and a renewal by an
    /// owner that was merely slow defeats every thief.
    pub async fn acquire(&self, store: &dyn ObjectStoreBackend) -> Result<Acquire> {
        let inner = &self.inner;
        // One free retry: a claim that existed at the `CreateIfAbsent` and was
        // gone by the read that followed is an ordinary interleaving, and the
        // retry takes the now-absent key.
        for attempt in 0..2 {
            if attempt > 0 {
                self.wait_jitter().await;
            }
            let timer = request_timer(inner.ledger.as_ref());
            let outcome = claim::acquire(store, &inner.identity, &inner.owner, &inner.cfg).await?;
            match outcome {
                Acquisition::Acquired {
                    key,
                    version,
                    payload,
                    ..
                } => {
                    // The uncontended path is exactly one PUT and no reads.
                    self.note_requests(1, timer).await;
                    let now_ns = inner.clock.now_ns();
                    let mut state = inner.state.lock().await;
                    state.held = Some(Held {
                        key,
                        version,
                        payload,
                        last_write_ns: now_ns,
                    });
                    inner.list_held(now_ns);
                    return Ok(Acquire::Acquired);
                }
                Acquisition::Held { observed } => {
                    // The contention path is the rejected PUT plus exactly one
                    // GET and one `head()`.
                    self.note_requests(3, timer).await;
                    return self.contend(store, observed).await;
                }
                Acquisition::Vanished { .. } => {
                    // The rejected PUT plus the GET that found the key gone.
                    // The observation's `head()` is only reached when the GET
                    // succeeded, and which of the two 404ed is not visible at
                    // this seam, so a claim that vanishes between them counts
                    // one request short here.
                    self.note_requests(2, timer).await;
                    if attempt == 1 {
                        let now_ms = self.now_unix_ms();
                        return Ok(Acquire::Skipped(ClaimSkip {
                            reason: ClaimSkipReason::VanishedTwice,
                            work_id_hex: inner.work_id.hex(),
                            holder_process_id: None,
                            expiry_unix_ms: 0,
                            reschedule_after_unix_ms: now_ms.saturating_add(1),
                            recheck_after_unix_ms: now_ms.saturating_add(1),
                        }));
                    }
                }
            }
        }
        // Unreachable in practice: the loop returns on every outcome except a
        // first `Vanished`, which retries once and then returns above. Written
        // as a typed invariant rather than a panic, per the crate's no-panic
        // rule.
        Err(MaintainError::Invariant(
            "claim acquisition loop ended without an outcome".to_string(),
        ))
    }

    /// Wait out this contender's deterministic jitter through the
    /// participant's sleeper. Called only on the contended path.
    async fn wait_jitter(&self) {
        let inner = &self.inner;
        let jitter = self.jitter_ms();
        if jitter > 0 {
            inner
                .sleeper
                .sleep(Duration::from_millis(jitter.unsigned_abs()))
                .await;
        }
    }

    /// This contender's deterministic jitter, in milliseconds. The jitter span
    /// is a fraction of the lease, so it is priced from [`Self::lease_ms`],
    /// the configured lease clamped at the 24 h ceiling.
    fn jitter_ms(&self) -> i64 {
        let inner = &self.inner;
        jitter_ms(
            &inner.work_id,
            &inner.owner.process_id,
            self.lease_ms(),
            &inner.cfg,
        )
    }

    /// This guard's configured lease, in whole milliseconds, floored at 1 and
    /// capped at [`claim::MAX_OBSERVED_LEASE_MS`]. The observation applies
    /// the same clamp before it prices a jitter, so for an unreadable claim,
    /// and for a readable one whose holder declared this guard's lease, the
    /// jitter this guard waits out before a steal equals the one the
    /// observation computed. Either way a lease configured above 24 h cannot
    /// widen that wait past `jitter_span_fraction` of 24 h. A lost steal
    /// reschedules one clamped lease from now, so it waits at most the 24 h
    /// ceiling. In the unreadable-claim recheck cap the clamp changes
    /// nothing: for a lease at or above the ceiling the steal threshold is
    /// always the earlier of the two points.
    fn lease_ms(&self) -> i64 {
        i64::try_from(self.inner.cfg.lease_duration.as_millis())
            .unwrap_or(i64::MAX)
            .clamp(1, claim::MAX_OBSERVED_LEASE_MS)
    }

    /// The contention path: steal an expired claim (an unreadable one once
    /// past the lease ceiling plus this contender's jitter), or report the
    /// skip.
    async fn contend(
        &self,
        store: &dyn ObjectStoreBackend,
        observed: ClaimObservation,
    ) -> Result<Acquire> {
        let inner = &self.inner;
        let now_ms = self.now_unix_ms();
        let unreadable = observed.holder.is_none();
        let skip = |reason: ClaimSkipReason| {
            // A held claim's retry steals, and waits out the jitter before it,
            // so its reschedule point is the bare expiry. An unreadable claim
            // is rescheduled to the observation's own point, which adds the
            // jitter, and its retry steals with no further wait. A lost steal
            // or reclaim means another write just gave the claim a fresh
            // lease, so the observed expiry no longer bounds it and the retry
            // waits one lease from now, capped at the 24 h ceiling an observer
            // applies to any claim's lease.
            let reschedule_after_unix_ms = match reason {
                ClaimSkipReason::UnreadableClaim => observed.reschedule_after_unix_ms,
                ClaimSkipReason::StealLost => now_ms.saturating_add(self.lease_ms()),
                _ => observed.expiry_unix_ms.saturating_add(1),
            };
            // An unreadable or version-protected claim is looked at again about
            // once per lease, so a claim deleted by hand releases the bucket
            // long before the ceiling-based steal threshold above (for a
            // version-protected claim, which is never stolen, the recheck is
            // the only way the bucket is released without a restart).
            let recheck_after_unix_ms = match reason {
                ClaimSkipReason::UnreadableClaim | ClaimSkipReason::VersionProtectedClaim => {
                    reschedule_after_unix_ms.min(
                        now_ms
                            .saturating_add(self.lease_ms())
                            .saturating_add(self.jitter_ms())
                            .saturating_add(1),
                    )
                }
                _ => reschedule_after_unix_ms,
            };
            Acquire::Skipped(ClaimSkip {
                reason,
                work_id_hex: observed.work_id.hex(),
                holder_process_id: observed.holder_process_id(),
                expiry_unix_ms: observed.expiry_unix_ms,
                reschedule_after_unix_ms,
                recheck_after_unix_ms,
            })
        };
        if observed.version_protected {
            // Never stolen at any age (ADR-4233 decision 4, H8): logged once
            // per claim per process, not on every tick this bucket is
            // reconsidered, so a wedged claim does not spam the log.
            if warn_version_protected_once(observed.work_id) {
                tracing::warn!(
                    key = %observed.key,
                    work_id = %observed.work_id.hex(),
                    "compaction claim is version-protected (format_version 0 or above this \
                     build's known version) and is held forever; an operator must delete the \
                     claim object by hand or run a build that knows the version (ADR-4233 \
                     decision 4, H8)"
                );
            }
            return Ok(skip(ClaimSkipReason::VersionProtectedClaim));
        }
        if unreadable && now_ms < observed.reschedule_after_unix_ms {
            return Ok(skip(ClaimSkipReason::UnreadableClaim));
        }
        if observed.holder_process_id() == Some(inner.owner.process_id) {
            // This process's own claim, left behind by an earlier run of this
            // bucket in this process (a renewal store error, any other error
            // after the claim was taken, or a completed run). No contention
            // with another process, so no jitter wait, and no requirement
            // that it be expired.
            let timer = request_timer(inner.ledger.as_ref());
            let reclaimed = match claim::reclaim(store, &observed, &inner.owner, &inner.cfg).await {
                // Deleted between the observation and the CAS: the S3
                // adapter's spelling of a lost race, as for `steal` below.
                Err(StoreError::NotFound) => Reclaim::Lost,
                other => other?,
            };
            return match reclaimed {
                Reclaim::Acquired {
                    key,
                    version,
                    payload,
                } => {
                    self.note_requests(1, timer).await;
                    let now_ns = inner.clock.now_ns();
                    let mut state = inner.state.lock().await;
                    state.held = Some(Held {
                        key,
                        version,
                        payload,
                        last_write_ns: now_ns,
                    });
                    inner.list_held(now_ns);
                    // `stolen` stays false: a reclaim of this process's own
                    // claim is reported as an acquisition, not a steal.
                    Ok(Acquire::Acquired)
                }
                Reclaim::Lost => {
                    self.note_requests(1, timer).await;
                    Ok(skip(ClaimSkipReason::StealLost))
                }
                Reclaim::Refused => Err(MaintainError::Invariant(
                    "reclaim refused despite a matching holder process id".to_string(),
                )),
            };
        }
        if !observed.is_expired(now_ms) {
            return Ok(skip(ClaimSkipReason::HeldByAnother));
        }

        if unreadable {
            // No jitter wait: the only spread between contenders is the one
            // their skip's reschedule point gave them, and that is at most one
            // jitter span, so contenders on their periodic pass can still
            // arrive together. The CAS on the observed version makes that
            // harmless: one steal lands, the rest get StealLost and a
            // full-lease reschedule.
            tracing::warn!(
                key = %observed.key,
                work_id = %observed.work_id.hex(),
                last_modified_unix_ms = observed.last_modified_unix_ms,
                "compaction claim is unreadable and older than the lease ceiling plus \
                 jitter; stealing it under CAS (ADR-1029)"
            );
        } else {
            // Contenders rescheduled to the same expiry arrive here together;
            // the jitter spreads their steals.
            self.wait_jitter().await;
        }
        let now_ms = self.now_unix_ms();
        let timer = request_timer(inner.ledger.as_ref());
        let stolen = match claim::steal(store, &observed, &inner.owner, &inner.cfg, now_ms).await {
            // The claim object was deleted between the observation and the
            // steal's CAS: the S3 adapter's spelling of the lost race a
            // `MemoryStore` answers with `PreconditionFailed`.
            Err(StoreError::NotFound) => Steal::Lost,
            other => other?,
        };
        match stolen {
            Steal::Acquired {
                key,
                version,
                payload,
            } => {
                self.note_requests(1, timer).await;
                let now_ns = inner.clock.now_ns();
                let mut state = inner.state.lock().await;
                state.held = Some(Held {
                    key,
                    version,
                    payload,
                    last_write_ns: now_ns,
                });
                inner.list_held(now_ns);
                state.stolen = true;
                Ok(Acquire::Acquired)
            }
            Steal::Lost => {
                self.note_requests(1, timer).await;
                Ok(skip(ClaimSkipReason::StealLost))
            }
            // Refused locally: no store request was issued at all.
            Steal::Refused(claim::StealRefused::NotExpired { .. }) => {
                Ok(skip(ClaimSkipReason::HeldByAnother))
            }
        }
    }

    /// Consult the claim at `at`: renew when a third of the lease has elapsed
    /// since the last successful write, and report [`Verdict::Cancel`] once the
    /// claim is gone.
    ///
    /// A run that never took a claim (coordination off, or no participant
    /// installed) never reaches here: the driver installs no guard, so the
    /// checkpoint is a single `Option` check. A run whose claim was already
    /// lost keeps reporting `Cancel`, so a second checkpoint after the first
    /// costs no request.
    pub async fn checkpoint(
        &self,
        store: &dyn ObjectStoreBackend,
        at: Checkpoint,
    ) -> Result<Verdict> {
        let inner = &self.inner;
        let now_ns = inner.clock.now_ns();
        let mut state = inner.state.lock().await;
        if state.cancelled_at.is_some() {
            return Ok(Verdict::Cancel);
        }
        let Some(held) = state.held.as_ref() else {
            // No claim was taken for this run.
            return Ok(Verdict::Continue);
        };
        if now_ns.saturating_sub(held.last_write_ns) < inner.renew_after_ns {
            return Ok(Verdict::Continue);
        }
        // The CAS inputs are copied out so the borrow ends before the await;
        // the lock is held across it either way, so no other checkpoint can
        // interleave and the copies cannot go stale.
        let (key, version, payload) =
            (held.key.clone(), held.version.clone(), held.payload.clone());

        let timer = request_timer(inner.ledger.as_ref());
        let renewal = claim::renew(store, &key, &version, &payload, now_ns).await;
        note_coordinate(inner.ledger.as_ref(), 1, timer);
        state.requests = state.requests.saturating_add(1);
        match renewal {
            Ok(Renewal::Renewed { version, payload }) => {
                state.held = Some(Held {
                    key,
                    version,
                    payload,
                    last_write_ns: now_ns,
                });
                state.renewals = state.renewals.saturating_add(1);
                inner.list_renewed(now_ns);
                Ok(Verdict::Continue)
            }
            // The claim was stolen, or the claim object is gone. Both mean this
            // attempt is no longer the owner; neither is escalated.
            Ok(Renewal::ClaimLost) | Err(StoreError::NotFound) => {
                tracing::warn!(
                    work_id = %inner.work_id.hex(),
                    checkpoint = at.name(),
                    "compaction claim lost; cancelling the run without publishing (ADR-1029)"
                );
                state.held = None;
                state.cancelled_at = Some(at);
                inner.unlist();
                Ok(Verdict::Cancel)
            }
            // A genuine store error, distinct from a lost claim above: the
            // claim may still be held, this renewal just could not confirm it
            // (ADR-1029 decision 3).
            Err(err) => Err(MaintainError::ClaimRenewFailed {
                at: at.name(),
                source: err,
            }),
        }
    }

    /// Mark the claim completed after a successful run (ADR-1029 decision 1
    /// step 6). A forensic marker for operators, and nothing more: neither
    /// expiry nor steal reads the completed state, so another process that
    /// observes a completed claim still defers until its expiry (this
    /// process reclaims its own at once). What spares
    /// later runs is the published compaction record, which sends them out at
    /// the already-compacted gate before they reach the claim. A `NotOwner`
    /// outcome (someone stole the claim) and a vanished claim are both fine.
    ///
    /// Any other store error is returned, and the driver logs it rather than
    /// failing a run whose pipeline has already finished.
    ///
    /// Never a DELETE. An unconditional delete here is exactly the write that
    /// would destroy a newer owner's claim (ADR-1029 rejected alternative 4).
    pub async fn complete(&self, store: &dyn ObjectStoreBackend) -> Result<()> {
        let inner = &self.inner;
        let now_ns = inner.clock.now_ns();
        let mut state = inner.state.lock().await;
        let Some(held) = state.held.as_ref() else {
            return Ok(());
        };
        let (key, version, payload) =
            (held.key.clone(), held.version.clone(), held.payload.clone());
        let timer = request_timer(inner.ledger.as_ref());
        let marked = claim::mark_completed(store, &key, &version, &payload, now_ns).await;
        note_coordinate(inner.ledger.as_ref(), 1, timer);
        state.requests = state.requests.saturating_add(1);
        match marked {
            Ok(Completion::Marked { version, payload }) => {
                state.held = Some(Held {
                    key,
                    version,
                    payload,
                    last_write_ns: now_ns,
                });
                inner.unlist();
                Ok(())
            }
            Ok(Completion::NotOwner) | Err(StoreError::NotFound) => {
                state.held = None;
                inner.unlist();
                Ok(())
            }
            Err(err) => Err(MaintainError::Store(err)),
        }
    }

    /// The injected clock as unix milliseconds, the base the store's
    /// `last_modified` and every expiry are compared in.
    fn now_unix_ms(&self) -> i64 {
        self.inner.clock.now_ns() / 1_000_000
    }

    /// Account `n` store requests the claim protocol just issued, in this
    /// guard's own counter and in the run's ledger when one is installed.
    ///
    /// Requests only: the claim payloads are built inside
    /// [`ravel_fleet::claim`] and never cross this seam, so the coordinate
    /// phase's two byte figures stay zero, exactly as they do for a phase that
    /// only issues LIST or HEAD.
    ///
    /// `timer` was started before the one `ravel_fleet::claim` call that
    /// issued all `n`, and its span is recorded before the state lock is
    /// awaited, so the wait for the lock is not in it.
    async fn note_requests(&self, n: u32, timer: RequestTimer) {
        note_coordinate(self.inner.ledger.as_ref(), n, timer);
        let mut state = self.inner.state.lock().await;
        state.requests = state.requests.saturating_add(n);
    }
}

/// Consult the run's claim, if one is installed, and turn a cancel verdict into
/// the typed signal the pipeline unwinds on.
///
/// This is what every seam inside the merge calls. With no guard installed
/// (every unclaimed run: coordination off, or a caller that installed no
/// [`ClaimParticipant`]) it is one `Option` check and
/// no await of anything.
///
/// The error is internal plumbing, not an operator-facing failure:
/// [`crate::rewrite::rewrite_and_publish`] catches it and returns
/// [`crate::publish::PublishOutcome::Abandoned`], so a cancelled run is an
/// ordinary outcome that published nothing.
pub(crate) async fn checkpoint(
    config: &CompactorConfig,
    store: &dyn ObjectStoreBackend,
    at: Checkpoint,
) -> Result<()> {
    if let Some(guard) = config.claim_guard.as_ref()
        && guard.checkpoint(store, at).await? == Verdict::Cancel
    {
        return Err(MaintainError::ClaimLost { at: at.name() });
    }
    Ok(())
}

/// Whether `config` takes bucket claims at all: a participant is installed and
/// coordination is on. The bucket's size is deliberately not an input: the
/// claim fences the compaction and erasure rewrite publishes, so a small
/// bucket needs it as much as a large one (ADR-1029, the 2026-10-03
/// amendment).
pub(crate) fn claims_bucket(config: &CompactorConfig) -> bool {
    config.claim_participant.is_some() && config.coordination == Coordination::On
}

/// What [`claim_bucket`] produced for one pass over one bucket.
pub(crate) enum BucketClaim {
    /// This pass holds the bucket's claim and keeps it through its record PUT.
    Held {
        guard: ClaimGuard,
        /// Whether this claim was taken over from an expired holder rather
        /// than created fresh.
        stolen: bool,
    },
    /// This caller takes no claims at all: no [`ClaimParticipant`] is
    /// installed, or coordination is off. Its only fence is the pre-publish
    /// re-list.
    NotParticipating,
    /// The claim is not available to this pass. The pass backs off without
    /// building or publishing anything and looks again at
    /// [`ClaimSkip::recheck_after_unix_ms`].
    Skipped(ClaimSkip),
}

/// Take `bucket`'s claim for one compaction or erasure rewrite pass (ADR-1029,
/// the 2026-10-03 amendment). `pass` names the pass in the logs.
///
/// Both passes call this, so both contend for the one claim object the
/// bucket's work id names: a compaction and an erasure rewrite of the same
/// bucket can never both hold it. Every outcome other than an acquisition is a
/// back-off when the caller participates. An unreadable claim is one such
/// back-off ([`ClaimSkipReason::UnreadableClaim`]) only until it is older than
/// [`ravel_fleet::claim::MAX_OBSERVED_LEASE_MS`] plus this contender's jitter;
/// after that the guard steals it and the pass runs holding the claim.
pub(crate) async fn claim_bucket(
    store: &dyn ObjectStoreBackend,
    config: &CompactorConfig,
    bucket: &Bucket,
    pass: &'static str,
) -> Result<BucketClaim> {
    if !claims_bucket(config) {
        return Ok(BucketClaim::NotParticipating);
    }
    let Some(participant) = config.claim_participant.as_ref() else {
        return Ok(BucketClaim::NotParticipating);
    };
    // Claim writes ignore `dry_run`. Every caller that installs a participant
    // keeps `claim_participant` unset on a dry run, so the two never meet. The
    // claim's `input_set_hash` forensics field stays empty: the claim identity
    // deliberately excludes it (ADR-1029 rejected alternative 3).
    let claim_config = ClaimConfig {
        lease_duration: config.claim_lease_duration,
        ..ClaimConfig::default()
    };
    let ledger = config.request_ledger.clone();
    let guard = match participant.held_claims() {
        Some(table) => {
            ClaimGuard::with_held_claims(bucket, participant, claim_config, ledger, table.clone())
        }
        None => ClaimGuard::new(bucket, participant, claim_config, ledger),
    };
    let skip = match guard.acquire(store).await? {
        Acquire::Acquired => {
            let stolen = guard.stolen().await;
            return Ok(BucketClaim::Held { guard, stolen });
        }
        Acquire::Skipped(skip) => skip,
    };
    tracing::info!(
        pass,
        signal = ?bucket.signal,
        shard = bucket.shard,
        ingest_hour_bucket = bucket.ingest_hour_bucket,
        work_id = %skip.work_id_hex,
        reason = skip.reason.name(),
        holder = ?skip.holder_process_id,
        reschedule_after_unix_ms = skip.reschedule_after_unix_ms,
        recheck_after_unix_ms = skip.recheck_after_unix_ms,
        "pass skipped: another attempt holds this bucket's claim (ADR-1029)"
    );
    Ok(BucketClaim::Skipped(skip))
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use std::time::Duration;

    use prost::Message;
    use ravel_fleet::claim::{COMPACTION_CLAIMS_PREFIX, MAX_OBSERVED_LEASE_MS};
    use ravel_object_store::fault::{FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault};
    use ravel_object_store::memory::MemoryStore;
    use ravel_object_store::{GetRange, PutOptions};
    use ravel_types::{Signal, TenantId};

    use super::*;
    use crate::clock::FixedClock;
    use crate::held_claims::HeldClaim;

    const HOUR: u32 = 495_000;

    fn bucket() -> Bucket {
        Bucket::new(TenantId::new("acme").hash(), Signal::Logs, 3, HOUR)
    }

    /// A participant on a fixed clock, so every renewal and expiry decision in
    /// these tests is driven by the test rather than by wall time.
    ///
    /// Its sleeper records the jitter waits it is asked for and returns at
    /// once, so no test here waits on the real timer.
    fn participant(process: u128, clock: &FixedClock) -> ClaimParticipant {
        recording_participant(process, clock).0
    }

    /// [`participant`], also returning the waits its sleeper was asked for.
    fn recording_participant(
        process: u128,
        clock: &FixedClock,
    ) -> (ClaimParticipant, Arc<RecordingSleeper>) {
        let sleeper = Arc::new(RecordingSleeper::default());
        let participant = ClaimParticipant::new(
            Uuid::from_u128(process),
            Arc::new(clock.clone()) as Arc<dyn Clock>,
        )
        .with_sleeper(Arc::clone(&sleeper) as Arc<dyn ClaimSleeper>);
        (participant, sleeper)
    }

    /// A [`ClaimSleeper`] that records every requested wait and returns at
    /// once.
    #[derive(Default)]
    struct RecordingSleeper {
        waits: std::sync::Mutex<Vec<Duration>>,
    }

    impl RecordingSleeper {
        fn waits(&self) -> Vec<Duration> {
            self.waits.lock().expect("sleeper lock").clone()
        }
    }

    impl ClaimSleeper for RecordingSleeper {
        fn sleep(&self, duration: Duration) -> BoxFuture<'static, ()> {
            self.waits.lock().expect("sleeper lock").push(duration);
            Box::pin(std::future::ready(()))
        }
    }

    /// A 3 s lease: a 1 s renewal cadence the tests move the clock across.
    fn cfg() -> ClaimConfig {
        ClaimConfig {
            lease_duration: Duration::from_secs(3),
            ..ClaimConfig::default()
        }
    }

    fn guard(clock: &FixedClock, process: u128, ledger: Option<RequestLedger>) -> ClaimGuard {
        ClaimGuard::new(&bucket(), &participant(process, clock), cfg(), ledger)
    }

    /// The uncontended acquisition, the renewal cadence, and completion, with
    /// exact coordinate-phase figures at each step.
    ///
    /// Renewal cadence (ADR-1029 decision 3): a checkpoint BEFORE a third of
    /// the lease has elapsed issues no renewal, and one after it issues exactly
    /// one. Demonstrated failing against a guard that renews at every
    /// checkpoint (the first assertion below reads 1 renewal instead of 0) and
    /// against one that never renews (the second reads 0 instead of 1).
    #[tokio::test]
    async fn renewal_waits_for_a_third_of_the_lease() {
        let store = MemoryStore::new();
        let ledger = RequestLedger::new();
        ledger.reset_for_run();
        let clock = FixedClock::new(0);
        let guard = guard(&clock, 1, Some(ledger.clone()));

        assert!(matches!(
            guard.acquire(&store).await.expect("acquire"),
            Acquire::Acquired
        ));
        assert_eq!(
            ledger.report().coordinate.requests,
            1,
            "the uncontended acquisition is exactly one PUT and no reads"
        );

        // One third of a 3 s lease is 1 s. Just under it: no renewal.
        clock.set(999_000_000);
        assert_eq!(
            guard
                .checkpoint(&store, Checkpoint::MergeLoop)
                .await
                .expect("checkpoint"),
            Verdict::Continue
        );
        assert_eq!(guard.renewals().await, 0, "no renewal before the cadence");
        assert_eq!(
            ledger.report().coordinate.requests,
            1,
            "and no request for it"
        );

        // At the cadence: exactly one renewal.
        clock.set(1_000_000_000);
        assert_eq!(
            guard
                .checkpoint(&store, Checkpoint::MergeLoop)
                .await
                .expect("checkpoint"),
            Verdict::Continue
        );
        assert_eq!(guard.renewals().await, 1, "exactly one renewal");
        assert_eq!(ledger.report().coordinate.requests, 2);

        // The cadence restarts from the renewal, so the next checkpoint at the
        // same instant renews nothing.
        assert_eq!(
            guard
                .checkpoint(&store, Checkpoint::PartBoundary)
                .await
                .expect("checkpoint"),
            Verdict::Continue
        );
        assert_eq!(guard.renewals().await, 1);
        assert_eq!(ledger.report().coordinate.requests, 2);

        guard.complete(&store).await.expect("complete");
        assert_eq!(
            ledger.report().coordinate.requests,
            3,
            "acquire, one renewal, one completion"
        );
        assert_eq!(
            ledger.report().coordinate.wire_bytes_sent,
            0,
            "claim payloads are built inside the primitive and never cross this seam"
        );
    }

    /// A second contender does not take a live claim: it observes the holder
    /// and gets a reschedule point strictly past the holder's expiry, so it
    /// walks away instead of polling.
    #[tokio::test]
    async fn a_live_claim_is_observed_and_rescheduled_around() {
        let store = MemoryStore::new();
        store.set_clock_ms(1_700_000_000_000);
        let clock = FixedClock::new(1_700_000_000_000 * 1_000_000);
        let a = guard(&clock, 1, None);
        let b = guard(&clock, 2, None);

        assert!(matches!(
            a.acquire(&store).await.expect("a acquires"),
            Acquire::Acquired
        ));
        let skip = match b.acquire(&store).await.expect("b observes") {
            Acquire::Skipped(skip) => skip,
            other => panic!("expected a skip, got {other:?}"),
        };
        assert_eq!(skip.reason, ClaimSkipReason::HeldByAnother);
        assert_eq!(skip.holder_process_id, Some(Uuid::from_u128(1)));
        assert_eq!(
            skip.expiry_unix_ms,
            1_700_000_000_000 + 3_000,
            "expiry is the store's last_modified plus the lease"
        );
        assert!(
            skip.reschedule_after_unix_ms > skip.expiry_unix_ms,
            "the retry lands strictly after expiry: {} vs {}",
            skip.reschedule_after_unix_ms,
            skip.expiry_unix_ms
        );
        assert!(!b.is_held().await, "the contender holds nothing");
        assert_eq!(b.requests().await, 3, "one rejected PUT, one GET, one HEAD");
    }

    /// An expired claim is stolen, and the dispossessed owner learns it lost at
    /// its next checkpoint: the checkpoint names itself as the cancel site and
    /// the run publishes nothing after it.
    #[tokio::test]
    async fn an_expired_claim_is_stolen_and_the_owner_cancels() {
        let store = MemoryStore::new();
        store.set_clock_ms(1_700_000_000_000);
        let clock = FixedClock::new(1_700_000_000_000 * 1_000_000);
        let a = guard(&clock, 1, None);
        assert!(matches!(
            a.acquire(&store).await.expect("a acquires"),
            Acquire::Acquired
        ));

        // Past the lease: the store's own timestamp is the expiry base, so the
        // thief's clock moves with it.
        store.set_clock_ms(1_700_000_004_000);
        clock.set(1_700_000_004_000 * 1_000_000);
        let b = guard(&clock, 2, None);
        assert!(
            matches!(
                b.acquire(&store).await.expect("b steals"),
                Acquire::Acquired
            ),
            "an expired claim is stealable"
        );

        assert_eq!(
            a.checkpoint(&store, Checkpoint::PartBoundary)
                .await
                .expect("checkpoint"),
            Verdict::Cancel,
            "the dispossessed owner cancels at its next checkpoint"
        );
        assert_eq!(a.cancelled_at().await, Some(Checkpoint::PartBoundary));
        assert!(!a.is_held().await);
        // A later checkpoint keeps cancelling, and costs no further request.
        let after = a.requests().await;
        assert_eq!(
            a.checkpoint(&store, Checkpoint::Publish)
                .await
                .expect("checkpoint"),
            Verdict::Cancel
        );
        assert_eq!(a.requests().await, after);
        assert_eq!(
            a.cancelled_at().await,
            Some(Checkpoint::PartBoundary),
            "the cancel site is the first checkpoint that saw the loss"
        );
    }

    /// `NotFound` from a claim CAS is treated exactly like a lost claim, never
    /// escalated as an error: a `MemoryStore` answers `PreconditionFailed` for
    /// a CAS against a missing key while the S3 adapter answers `NotFound`, so
    /// both spellings reach this code from a live deployment. Driven by a
    /// store that answers `NotFound` to every `CasVersion` PUT, which is what
    /// the S3 adapter returns for a renewal of a claim deleted under its
    /// owner; the claim object itself is never deleted here.
    #[tokio::test]
    async fn not_found_on_renew_cancels_rather_than_erroring() {
        let store = NotFoundOnCas(MemoryStore::new());
        let clock = FixedClock::new(0);
        let guard = guard(&clock, 1, None);
        assert!(matches!(
            guard.acquire(&store).await.expect("acquire"),
            Acquire::Acquired
        ));

        clock.set(2_000_000_000);
        let verdict = guard
            .checkpoint(&store, Checkpoint::InputSet)
            .await
            .expect("a NotFound CAS must not surface as an error");
        assert_eq!(verdict, Verdict::Cancel);
        assert_eq!(guard.cancelled_at().await, Some(Checkpoint::InputSet));
    }

    /// A store that answers every conditional-version PUT with `NotFound`, the
    /// S3 adapter's spelling for a CAS against a key that is gone. Only the
    /// `CasVersion` mode is affected, so the acquisition still lands.
    struct NotFoundOnCas(MemoryStore);

    #[async_trait::async_trait]
    impl ObjectStoreBackend for NotFoundOnCas {
        async fn put(
            &self,
            key: &str,
            data: bytes::Bytes,
            opts: PutOptions,
        ) -> std::result::Result<ravel_object_store::PutOutcome, StoreError> {
            if matches!(opts.mode, ravel_object_store::PutMode::CasVersion(_)) {
                return Err(StoreError::NotFound);
            }
            self.0.put(key, data, opts).await
        }
        async fn get(
            &self,
            key: &str,
            range: GetRange,
        ) -> std::result::Result<ravel_object_store::GetOutcome, StoreError> {
            self.0.get(key, range).await
        }
        async fn head(
            &self,
            key: &str,
        ) -> std::result::Result<ravel_object_store::ObjectMeta, StoreError> {
            self.0.head(key).await
        }
        async fn list(
            &self,
            prefix: &str,
            page: Option<ravel_object_store::PageToken>,
        ) -> std::result::Result<ravel_object_store::ListPage, StoreError> {
            self.0.list(prefix, page).await
        }
        async fn list_delimited(
            &self,
            prefix: &str,
        ) -> std::result::Result<ravel_object_store::DelimitedList, StoreError> {
            self.0.list_delimited(prefix).await
        }
        async fn delete(&self, key: &str) -> std::result::Result<(), StoreError> {
            self.0.delete(key).await
        }
        fn capabilities(&self) -> ravel_object_store::Capabilities {
            self.0.capabilities()
        }
    }

    /// The claim key is the bucket's identity and nothing else: two runs over
    /// one bucket collide on one claim however their input listings differ,
    /// which is what makes excluding `input_set_hash` from the work id
    /// load-bearing (ADR-1029 rejected alternative 3).
    #[tokio::test]
    async fn two_runs_over_one_bucket_share_one_claim_key() {
        let store = MemoryStore::new();
        let clock = FixedClock::new(0);
        let a = guard(&clock, 1, None);
        let b = guard(&clock, 2, None);
        assert_eq!(a.work_id_hex(), b.work_id_hex());
        a.acquire(&store).await.expect("a acquires");
        let keys = ravel_object_store::list_all(&store, claim::COMPACTION_CLAIMS_PREFIX)
            .await
            .expect("list claims");
        assert_eq!(keys.len(), 1, "exactly one claim object exists");
        assert_eq!(
            keys[0].key,
            format!("{}{}", claim::COMPACTION_CLAIMS_PREFIX, a.work_id_hex())
        );
        assert!(matches!(
            b.acquire(&store).await.expect("b observes"),
            Acquire::Skipped(_)
        ));
    }

    /// Contender 2's jitter draw for [`bucket`] under [`cfg`], asserted
    /// non-zero so a test built on it cannot pass vacuously.
    fn contender_jitter() -> Duration {
        let draw = jitter_ms(
            &bucket_identity().work_id(),
            &Uuid::from_u128(2),
            cfg().lease_duration.as_millis() as i64,
            &cfg(),
        );
        assert!(draw > 0, "a zero draw would make this test vacuous");
        Duration::from_millis(draw as u64)
    }

    /// An uncontended acquisition asks the sleeper for no wait at all: its one
    /// `CreateIfAbsent` settles the claim, and there is no contender to
    /// decorrelate from.
    ///
    /// Shown failing against the guard that waited out the jitter before every
    /// first `CreateIfAbsent`: "an uncontended claim waits for nothing" reads
    /// left [163ms], right [].
    #[tokio::test]
    async fn an_uncontended_claim_requests_no_jitter_wait() {
        let store = MemoryStore::new();
        let clock = FixedClock::new(1_700_000_000_000 * 1_000_000);
        let expected = contender_jitter();
        let (participant, sleeper) = recording_participant(2, &clock);
        let guard = ClaimGuard::new(&bucket(), &participant, cfg(), None);
        assert!(matches!(
            guard.acquire(&store).await.expect("acquire"),
            Acquire::Acquired
        ));
        assert_eq!(
            sleeper.waits(),
            Vec::<Duration>::new(),
            "an uncontended claim waits for nothing (its draw would be {expected:?})"
        );
        assert_eq!(guard.requests().await, 1, "one CreateIfAbsent, no reads");
    }

    /// A held claim is observed with no wait, the skip it reports reschedules
    /// to one millisecond past expiry with no jitter folded in, and the retry
    /// at that point asks for exactly its jitter once, before the steal.
    ///
    /// Shown failing against the pre-change reschedule (the observation's own
    /// `reschedule_after_unix_ms`, which adds the jitter): "the reschedule
    /// point carries no jitter" reads left 1700000003164, right
    /// 1700000003001 (a 163 ms draw for this work id and process). Against the
    /// guard that waited before every first `CreateIfAbsent`, "observing a
    /// live claim waits for nothing" reads left [163ms], right [].
    #[tokio::test]
    async fn a_steal_requests_the_jitter_once_and_the_reschedule_carries_none() {
        let store = MemoryStore::new();
        store.set_clock_ms(1_700_000_000_000);
        let clock = FixedClock::new(1_700_000_000_000 * 1_000_000);
        let holder = guard(&clock, 1, None);
        assert!(matches!(
            holder.acquire(&store).await.expect("holder acquires"),
            Acquire::Acquired
        ));

        let (contender, sleeper) = recording_participant(2, &clock);
        let expected = contender_jitter();

        let first = ClaimGuard::new(&bucket(), &contender, cfg(), None);
        let skip = match first.acquire(&store).await.expect("contender observes") {
            Acquire::Skipped(skip) => skip,
            other => panic!("expected a skip, got {other:?}"),
        };
        assert_eq!(skip.reason, ClaimSkipReason::HeldByAnother);
        assert_eq!(
            sleeper.waits(),
            Vec::<Duration>::new(),
            "observing a live claim waits for nothing"
        );
        assert_eq!(
            skip.reschedule_after_unix_ms,
            skip.expiry_unix_ms + 1,
            "the reschedule point carries no jitter"
        );

        // The retry lands exactly at the reschedule point, where the holder's
        // claim has expired and is stolen.
        store.set_clock_ms(skip.reschedule_after_unix_ms as u64);
        clock.set(skip.reschedule_after_unix_ms * 1_000_000);
        let retry = ClaimGuard::new(&bucket(), &contender, cfg(), None);
        assert!(matches!(
            retry.acquire(&store).await.expect("retry steals"),
            Acquire::Acquired
        ));
        assert_eq!(
            sleeper.waits(),
            vec![expected],
            "the steal requests the jitter exactly once"
        );
        assert_eq!(
            retry.requests().await,
            4,
            "rejected PUT, GET, HEAD, and the steal CAS"
        );
    }

    /// A lease configured above the 24 h ceiling prices the contender's jitter
    /// from the clamped lease, on both sides: the wait before a steal and the
    /// jitter the observation folds into an unreadable claim's reschedule
    /// point are the same figure.
    #[tokio::test]
    async fn a_lease_above_the_ceiling_prices_the_jitter_from_the_clamped_lease() {
        const T0: i64 = 1_700_000_000_000;
        const LONG_MS: i64 = 48 * 60 * 60 * 1000;
        let long = ClaimConfig {
            lease_duration: Duration::from_secs(48 * 60 * 60),
            ..ClaimConfig::default()
        };
        let work_id = bucket_identity().work_id();
        let clamped = jitter_ms(&work_id, &Uuid::from_u128(2), MAX_OBSERVED_LEASE_MS, &long);
        let raw = jitter_ms(&work_id, &Uuid::from_u128(2), LONG_MS, &long);
        assert!(clamped > 0, "a zero draw would make this test vacuous");
        assert_ne!(
            raw, clamped,
            "an equal draw would make this test vacuous (the raw span is twice the clamped one)"
        );

        // Steal path: the wait before the steal.
        let store = MemoryStore::new();
        store.set_clock_ms(T0 as u64);
        let clock = FixedClock::new(T0 * 1_000_000);
        let holder = ClaimGuard::new(&bucket(), &participant(1, &clock), long, None);
        assert!(matches!(
            holder.acquire(&store).await.expect("holder acquires"),
            Acquire::Acquired
        ));
        let (contender, sleeper) = recording_participant(2, &clock);
        let first = ClaimGuard::new(&bucket(), &contender, long, None);
        let skip = match first.acquire(&store).await.expect("contender observes") {
            Acquire::Skipped(skip) => skip,
            other => panic!("expected a skip, got {other:?}"),
        };
        assert_eq!(skip.reason, ClaimSkipReason::HeldByAnother);
        assert_eq!(
            skip.expiry_unix_ms,
            T0 + MAX_OBSERVED_LEASE_MS,
            "the observation clamps the holder's 48 h lease at the ceiling"
        );
        assert_eq!(skip.reschedule_after_unix_ms, skip.expiry_unix_ms + 1);
        assert_eq!(sleeper.waits(), Vec::<Duration>::new());

        let reschedule = skip.reschedule_after_unix_ms;
        store.set_clock_ms(reschedule as u64);
        clock.set(reschedule * 1_000_000);
        let retry = ClaimGuard::new(&bucket(), &contender, long, None);
        assert!(matches!(
            retry.acquire(&store).await.expect("retry steals"),
            Acquire::Acquired
        ));
        assert!(retry.stolen().await, "the retry steals the expired claim");
        let waits = sleeper.waits();
        assert_eq!(
            waits,
            vec![Duration::from_millis(clamped as u64)],
            "the steal waits the jitter drawn from the clamped lease, the figure the observation used"
        );
        let bound = Duration::from_millis(
            (MAX_OBSERVED_LEASE_MS as f64 * long.jitter_span_fraction) as u64,
        );
        assert!(waits[0] <= bound, "bounded by the clamped lease");

        // Observation side: an unreadable claim's reschedule point carries the
        // jitter observe priced.
        let store2 = MemoryStore::new();
        store2.set_clock_ms(T0 as u64);
        store2
            .put(
                &claim::compaction_claim_key(&work_id),
                bytes::Bytes::from_static(b"\xffnot a claim"),
                PutOptions::create_if_absent(),
            )
            .await
            .expect("seed an unreadable claim");
        clock.set((T0 + 1_000) * 1_000_000);
        let guard = ClaimGuard::new(&bucket(), &contender, long, None);
        let skip = match guard.acquire(&store2).await.expect("contender observes") {
            Acquire::Skipped(skip) => skip,
            other => panic!("expected a skip, got {other:?}"),
        };
        assert_eq!(skip.reason, ClaimSkipReason::UnreadableClaim);
        assert_eq!(
            skip.reschedule_after_unix_ms - skip.expiry_unix_ms - 1,
            clamped,
            "observe prices the unreadable claim's jitter from the clamped lease; \
             the steal above waited the same figure"
        );
    }

    /// A create refused for a claim that is gone by the read retries its
    /// `CreateIfAbsent` once, and asks for exactly its jitter once, before
    /// that retry and not before the first attempt.
    ///
    /// The total wait is one jitter either way, so the figure that tells the
    /// two orders apart is what the sleeper had been asked for at the moment
    /// the first create was refused. Shown failing against the guard that
    /// waited before every first `CreateIfAbsent`: "the refused first attempt
    /// waited for nothing" reads left Some([163ms]), right Some([]).
    #[tokio::test]
    async fn a_refused_then_retried_create_requests_the_jitter_once() {
        let clock = FixedClock::new(1_700_000_000_000 * 1_000_000);
        let expected = contender_jitter();
        let (participant, sleeper) = recording_participant(2, &clock);
        let store = RefuseFirstCreate {
            inner: MemoryStore::new(),
            refused: std::sync::atomic::AtomicBool::new(false),
            sleeper: Arc::clone(&sleeper),
            waits_at_refusal: std::sync::Mutex::new(None),
        };
        let guard = ClaimGuard::new(&bucket(), &participant, cfg(), None);

        assert!(matches!(
            guard.acquire(&store).await.expect("acquire"),
            Acquire::Acquired
        ));
        assert_eq!(
            store.waits_at_refusal.lock().expect("refusal lock").clone(),
            Some(Vec::<Duration>::new()),
            "the refused first attempt waited for nothing"
        );
        assert_eq!(
            sleeper.waits(),
            vec![expected],
            "the retried create waits out the jitter once"
        );
        assert_eq!(
            guard.requests().await,
            3,
            "the refused PUT, the GET that found the claim gone, and the retried PUT"
        );
    }

    /// A store that answers the first `CreateIfAbsent` with `AlreadyExists`
    /// without writing anything, so the GET that follows finds the key absent:
    /// the claim-vanished interleaving, on demand. At that refusal it records
    /// the waits `sleeper` had been asked for so far.
    struct RefuseFirstCreate {
        inner: MemoryStore,
        refused: std::sync::atomic::AtomicBool,
        sleeper: Arc<RecordingSleeper>,
        waits_at_refusal: std::sync::Mutex<Option<Vec<Duration>>>,
    }

    #[async_trait::async_trait]
    impl ObjectStoreBackend for RefuseFirstCreate {
        async fn put(
            &self,
            key: &str,
            data: bytes::Bytes,
            opts: PutOptions,
        ) -> std::result::Result<ravel_object_store::PutOutcome, StoreError> {
            if matches!(opts.mode, ravel_object_store::PutMode::CreateIfAbsent)
                && !self.refused.swap(true, std::sync::atomic::Ordering::SeqCst)
            {
                *self.waits_at_refusal.lock().expect("refusal lock") = Some(self.sleeper.waits());
                return Err(StoreError::AlreadyExists);
            }
            self.inner.put(key, data, opts).await
        }
        async fn get(
            &self,
            key: &str,
            range: GetRange,
        ) -> std::result::Result<ravel_object_store::GetOutcome, StoreError> {
            self.inner.get(key, range).await
        }
        async fn head(
            &self,
            key: &str,
        ) -> std::result::Result<ravel_object_store::ObjectMeta, StoreError> {
            self.inner.head(key).await
        }
        async fn list(
            &self,
            prefix: &str,
            page: Option<ravel_object_store::PageToken>,
        ) -> std::result::Result<ravel_object_store::ListPage, StoreError> {
            self.inner.list(prefix, page).await
        }
        async fn list_delimited(
            &self,
            prefix: &str,
        ) -> std::result::Result<ravel_object_store::DelimitedList, StoreError> {
            self.inner.list_delimited(prefix).await
        }
        async fn delete(&self, key: &str) -> std::result::Result<(), StoreError> {
            self.inner.delete(key).await
        }
        fn capabilities(&self) -> ravel_object_store::Capabilities {
            self.inner.capabilities()
        }
    }

    /// An unreadable claim is deferred while its age by the store's
    /// `last_modified` is at most the lease ceiling plus this contender's
    /// jitter, and one millisecond past that the guard steals it under CAS
    /// with no further jitter wait, so the pass runs holding the claim.
    ///
    /// Shown failing against an observation that gives an unreadable claim
    /// the configured lease (the young step's expiry reads one lease), against
    /// a guard that never steals one (the step past the ceiling skips),
    /// against one that waits out the jitter again before the steal (the
    /// sleeper records a wait), and against a young-claim threshold of the
    /// bare expiry (the step at exactly the ceiling plus jitter steals).
    #[tokio::test]
    async fn an_unreadable_claim_defers_until_the_lease_ceiling_plus_jitter_then_steals() {
        let store = MemoryStore::new();
        let written_ms: i64 = 1_700_000_000_000;
        store.set_clock_ms(written_ms as u64);
        let key = claim::compaction_claim_key(&bucket_identity().work_id());
        let garbage = bytes::Bytes::from_static(b"\xffnot a claim");
        let written = store
            .put(&key, garbage.clone(), PutOptions::create_if_absent())
            .await
            .expect("seed an unreadable claim");
        let lease_ms = cfg().lease_duration.as_millis() as i64;
        let jitter = contender_jitter().as_millis() as i64;
        let ceiling = written_ms + MAX_OBSERVED_LEASE_MS;
        let clock = FixedClock::new(0);
        let (contender, sleeper) = recording_participant(2, &clock);
        let guard_at = |now_ms: i64| {
            clock.set(now_ms * 1_000_000);
            ClaimGuard::new(&bucket(), &contender, cfg(), None)
        };
        let skipped = |outcome: Acquire, what: &str| match outcome {
            Acquire::Skipped(skip) => skip,
            other => panic!("{what}: expected a skip, got {other:?}"),
        };

        // Younger than the lease: deferred to one millisecond past the ceiling
        // plus jitter.
        let young = guard_at(written_ms + 1_000);
        let skip = skipped(young.acquire(&store).await.expect("young"), "young");
        assert_eq!(skip.reason, ClaimSkipReason::UnreadableClaim);
        assert_eq!(skip.expiry_unix_ms, ceiling);
        assert_eq!(
            skip.reschedule_after_unix_ms,
            ceiling + jitter + 1,
            "the retry is scheduled for the attempt that steals"
        );
        assert_eq!(
            young.requests().await,
            3,
            "rejected PUT, GET, HEAD; no steal"
        );

        // One configured lease plus jitter old: still deferred.
        let one_lease = guard_at(written_ms + lease_ms + jitter + 1);
        let skip = skipped(
            one_lease.acquire(&store).await.expect("one lease"),
            "one configured lease past the write",
        );
        assert_eq!(
            skip.reason,
            ClaimSkipReason::UnreadableClaim,
            "one configured lease does not release an unreadable claim"
        );

        // Exactly the ceiling plus jitter: still deferred.
        let boundary = guard_at(ceiling + jitter);
        let skip = skipped(
            boundary.acquire(&store).await.expect("boundary"),
            "at exactly the ceiling plus jitter",
        );
        assert_eq!(skip.reason, ClaimSkipReason::UnreadableClaim);
        assert_eq!(
            sleeper.waits(),
            Vec::<Duration>::new(),
            "a deferral waits for nothing"
        );
        let after = store.get(&key, GetRange::Full).await.expect("claim read");
        assert_eq!(after.data, garbage, "a deferral writes nothing");
        assert_eq!(after.version, written.version);

        // One millisecond past: stolen, with the jitter already spent in the
        // reschedule point.
        let past = guard_at(ceiling + jitter + 1);
        assert!(
            matches!(past.acquire(&store).await.expect("past"), Acquire::Acquired),
            "past the ceiling plus jitter the unreadable claim is stolen"
        );
        assert!(past.stolen().await, "the acquisition is a steal");
        assert!(past.is_held().await);
        assert_eq!(
            past.requests().await,
            4,
            "rejected PUT, GET, HEAD, and the steal CAS"
        );
        assert_eq!(
            sleeper.waits(),
            Vec::<Duration>::new(),
            "the steal of an unreadable claim waits no second jitter"
        );
        let after = store.get(&key, GetRange::Full).await.expect("claim read");
        assert_ne!(after.version, written.version, "the version moved");
        let stored = CompactionClaim::decode(after.data.as_ref()).expect("decodes");
        assert_eq!(
            stored.owner_process_id,
            Uuid::from_u128(2).as_bytes().to_vec()
        );
        assert_eq!(
            stored.lease_duration_ns,
            cfg().lease_duration.as_nanos() as i64,
            "this guard's payload, on its own lease"
        );
    }

    /// A claim at a future `format_version` is version-protected (ADR-4233
    /// decision 4, H8): the guard reports
    /// [`ClaimSkipReason::VersionProtectedClaim`], not
    /// [`ClaimSkipReason::UnreadableClaim`], with the reschedule point pinned
    /// at [`i64::MAX`] and the recheck point one lease plus jitter from now
    /// (so a claim deleted by hand is noticed without a restart), and it is
    /// never stolen however far the clock runs past the ordinary ceiling.
    ///
    /// Shown failing against a guard that folds every unreadable payload into
    /// one reason (the reason reads `UnreadableClaim`) and against one that
    /// still bounds the hold at the ceiling (the pass at the ceiling plus
    /// jitter, which used to be exactly when an ordinary unreadable claim is
    /// stolen, steals here too).
    #[tokio::test]
    async fn a_version_protected_claim_is_never_stolen() {
        let store = MemoryStore::new();
        let written_ms: i64 = 1_700_000_000_000;
        store.set_clock_ms(written_ms as u64);
        let key = claim::compaction_claim_key(&bucket_identity().work_id());
        let future = CompactionClaim {
            format_version: ravel_fleet::claim::CLAIM_FORMAT_VERSION + 1,
            owner_process_id: Uuid::from_u128(0xA1).as_bytes().to_vec(),
            attempt_id: Uuid::from_u128(0xA2).as_bytes().to_vec(),
            input_set_hash: Vec::new(),
            state: ravel_proto::sys::v1::ClaimState::Running as i32,
            renewed_count: 0,
            lease_duration_ns: 1_000_000_000,
            owner_clock_ns: written_ms * 1_000_000,
        };
        let planted = store
            .put(
                &key,
                future.encode_to_vec().into(),
                PutOptions::create_if_absent(),
            )
            .await
            .expect("seed a future-format claim");
        let lease_ms = cfg().lease_duration.as_millis() as i64;
        let jitter = contender_jitter().as_millis() as i64;
        let ceiling = written_ms + MAX_OBSERVED_LEASE_MS;
        let clock = FixedClock::new(0);
        let (contender, sleeper) = recording_participant(2, &clock);
        let guard_at = |now_ms: i64| {
            clock.set(now_ms * 1_000_000);
            ClaimGuard::new(&bucket(), &contender, cfg(), None)
        };
        let skipped = |outcome: Acquire, what: &str| match outcome {
            Acquire::Skipped(skip) => skip,
            other => panic!("{what}: expected a skip, got {other:?}"),
        };

        // Younger than any ordinary claim's lease: a version-protected skip.
        let young = guard_at(written_ms + 1_000);
        let skip = skipped(young.acquire(&store).await.expect("young"), "young");
        assert_eq!(skip.reason, ClaimSkipReason::VersionProtectedClaim);
        assert_eq!(skip.reason.name(), "version_protected_claim");
        assert_eq!(skip.expiry_unix_ms, i64::MAX);
        assert_eq!(skip.reschedule_after_unix_ms, i64::MAX);
        assert_eq!(
            skip.recheck_after_unix_ms,
            written_ms + 1_000 + lease_ms + jitter + 1,
            "a version-protected claim is rechecked once per lease, so a hand \
             delete releases the bucket without a restart"
        );

        // Exactly the ordinary ceiling plus jitter, and the configured lease
        // past it besides: still never stolen.
        for now_ms in [
            ceiling + jitter,
            ceiling + jitter + 1,
            ceiling + lease_ms + jitter + 1,
        ] {
            let later = guard_at(now_ms);
            let skip = skipped(
                later.acquire(&store).await.expect("later"),
                "past the ordinary ceiling",
            );
            assert_eq!(skip.reason, ClaimSkipReason::VersionProtectedClaim);
        }
        assert_eq!(
            sleeper.waits(),
            Vec::<Duration>::new(),
            "a version-protected claim is never stolen, so it is never waited for"
        );
        let after = store.get(&key, GetRange::Full).await.expect("claim read");
        assert_eq!(
            after.version, planted.version,
            "the claim object is never written to"
        );
        assert_eq!(
            after.data,
            future.encode_to_vec(),
            "the claim's stored bytes are untouched"
        );
    }

    /// The dedup gate behind the version-protected warn log fires exactly
    /// once per work id, and independently per work id: a second call for
    /// the same claim returns `false` (already warned, so `contend` logs
    /// nothing further), and a first call for a *different* claim still
    /// returns `true`, so one wedged claim never silences the warning for
    /// another.
    ///
    /// This is tested directly against the gate rather than by capturing
    /// `tracing` output: `tracing`'s per-callsite interest cache is a single
    /// global (not thread-local) structure, and this crate's test binary
    /// runs every test in one process across many threads, so a capturing
    /// test at this callsite races any other test that reaches the same
    /// callsite on another thread without installing a subscriber --
    /// `a_version_protected_claim_is_never_stolen` above is exactly such a
    /// test, and does so from four acquisitions. Asserting on the gate's
    /// return value is equivalent and immune to that race.
    #[test]
    fn version_protected_warn_fires_once_per_work_id() {
        let a =
            WorkIdentity::new(TenantId::new("acme").hash(), Signal::Logs, 7_001, HOUR).work_id();
        let b =
            WorkIdentity::new(TenantId::new("acme").hash(), Signal::Logs, 7_002, HOUR).work_id();

        assert!(
            warn_version_protected_once(a),
            "the first observation of a's claim warns"
        );
        assert!(
            !warn_version_protected_once(a),
            "a second observation of the same claim does not warn again"
        );
        assert!(
            warn_version_protected_once(b),
            "a different claim's first observation still warns"
        );
        assert!(
            !warn_version_protected_once(b),
            "and is itself deduplicated thereafter"
        );
    }

    /// An unreadable claim's skip is rechecked one configured lease plus this
    /// contender's jitter plus one millisecond after the observation, never
    /// later than its steal threshold, while the steal threshold itself stays
    /// one millisecond past the lease ceiling plus jitter. A held claim's skip
    /// rechecks at its reschedule point.
    ///
    /// Shown failing against a skip whose recheck point is the steal
    /// threshold: "a young unreadable claim is rechecked after one lease"
    /// reads left 1700086400164, right 1700000004164 (the figures carry this
    /// contender's jitter).
    #[tokio::test]
    async fn an_unreadable_claim_is_rechecked_once_per_lease_before_its_steal() {
        let store = MemoryStore::new();
        let written_ms: i64 = 1_700_000_000_000;
        store.set_clock_ms(written_ms as u64);
        let key = claim::compaction_claim_key(&bucket_identity().work_id());
        store
            .put(
                &key,
                bytes::Bytes::from_static(b"\xffnot a claim"),
                PutOptions::create_if_absent(),
            )
            .await
            .expect("seed an unreadable claim");
        let lease_ms = cfg().lease_duration.as_millis() as i64;
        let jitter = contender_jitter().as_millis() as i64;
        let steal_at = written_ms + MAX_OBSERVED_LEASE_MS + jitter + 1;
        let clock = FixedClock::new(0);
        let (contender, _sleeper) = recording_participant(2, &clock);
        let skip_at = |now_ms: i64| {
            clock.set(now_ms * 1_000_000);
            let guard = ClaimGuard::new(&bucket(), &contender, cfg(), None);
            let store = &store;
            async move {
                match guard.acquire(store).await.expect("acquire") {
                    Acquire::Skipped(skip) => skip,
                    other => panic!("expected a skip, got {other:?}"),
                }
            }
        };

        let young_ms = written_ms + 1_000;
        let young = skip_at(young_ms).await;
        assert_eq!(young.reason, ClaimSkipReason::UnreadableClaim);
        assert_eq!(young.reschedule_after_unix_ms, steal_at);
        assert_eq!(
            young.recheck_after_unix_ms,
            young_ms + lease_ms + jitter + 1,
            "a young unreadable claim is rechecked after one lease"
        );

        // Within one lease of the threshold the recheck is the steal itself.
        let late = skip_at(steal_at - 2).await;
        assert_eq!(late.reason, ClaimSkipReason::UnreadableClaim);
        assert_eq!(late.reschedule_after_unix_ms, steal_at);
        assert_eq!(
            late.recheck_after_unix_ms, steal_at,
            "the recheck never lands past the steal threshold"
        );
    }

    /// A held claim's skip rechecks at its reschedule point: the cap applies
    /// to an unreadable claim only.
    #[tokio::test]
    async fn a_held_claim_is_rechecked_at_its_reschedule_point() {
        let store = MemoryStore::new();
        store.set_clock_ms(1_700_000_000_000);
        let clock = FixedClock::new(1_700_000_000_000 * 1_000_000);
        let a = guard(&clock, 1, None);
        let b = guard(&clock, 2, None);
        assert!(matches!(
            a.acquire(&store).await.expect("a acquires"),
            Acquire::Acquired
        ));
        let skip = match b.acquire(&store).await.expect("b observes") {
            Acquire::Skipped(skip) => skip,
            other => panic!("expected a skip, got {other:?}"),
        };
        assert_eq!(skip.reason, ClaimSkipReason::HeldByAnother);
        assert_eq!(skip.recheck_after_unix_ms, skip.reschedule_after_unix_ms);
    }

    /// `NotFound` on the steal's CAS (the claim was deleted between the
    /// observation and the steal, as the S3 adapter reports it) is the same
    /// lost race a `MemoryStore`'s `PreconditionFailed` is, not a store error.
    ///
    /// Shown failing with the `NotFound` arm removed from `contend`, which is
    /// the pre-change propagation: "a NotFound steal is a lost race, not an
    /// error" panics with `Store(NotFound)`.
    #[tokio::test]
    async fn not_found_on_steal_is_a_lost_race() {
        let store = NotFoundOnCas(MemoryStore::new());
        store.0.set_clock_ms(1_700_000_000_000);
        let clock = FixedClock::new(1_700_000_000_000 * 1_000_000);
        let holder = guard(&clock, 1, None);
        assert!(matches!(
            holder.acquire(&store).await.expect("holder acquires"),
            Acquire::Acquired
        ));

        store.0.set_clock_ms(1_700_000_004_000);
        clock.set(1_700_000_004_000 * 1_000_000);
        let thief = guard(&clock, 2, None);
        let skip = match thief
            .acquire(&store)
            .await
            .expect("a NotFound steal is a lost race, not an error")
        {
            Acquire::Skipped(skip) => skip,
            other => panic!("expected a skip, got {other:?}"),
        };
        assert_eq!(skip.reason, ClaimSkipReason::StealLost);
        assert_eq!(
            skip.reschedule_after_unix_ms,
            1_700_000_004_000 + cfg().lease_duration.as_millis() as i64,
            "a lost steal waits one full lease from now, not the lapsed expiry"
        );
        assert!(!thief.is_held().await);
        assert_eq!(
            thief.requests().await,
            4,
            "rejected PUT, GET, HEAD, and the steal CAS"
        );
    }

    /// A lost steal reschedules one lease from now, capped at the 24 h
    /// ceiling: a 48 h lease reschedules at now plus
    /// [`MAX_OBSERVED_LEASE_MS`], and the 300 s default at now plus 300 s.
    #[tokio::test]
    async fn a_lost_steal_reschedules_within_the_lease_ceiling() {
        const T0: i64 = 1_700_000_000_000;
        async fn lost_steal(lease: Duration) -> (i64, ClaimSkip) {
            let lease_cfg = ClaimConfig {
                lease_duration: lease,
                ..ClaimConfig::default()
            };
            let store = NotFoundOnCas(MemoryStore::new());
            store.0.set_clock_ms(T0 as u64);
            let clock = FixedClock::new(T0 * 1_000_000);
            let holder = ClaimGuard::new(&bucket(), &participant(1, &clock), lease_cfg, None);
            assert!(matches!(
                holder.acquire(&store).await.expect("holder acquires"),
                Acquire::Acquired
            ));

            let observed_lease_ms = (lease.as_millis() as i64).min(MAX_OBSERVED_LEASE_MS);
            let now = T0 + observed_lease_ms + 1;
            store.0.set_clock_ms(now as u64);
            clock.set(now * 1_000_000);
            let thief = ClaimGuard::new(&bucket(), &participant(2, &clock), lease_cfg, None);
            let skip = match thief.acquire(&store).await.expect("a lost steal is a skip") {
                Acquire::Skipped(skip) => skip,
                other => panic!("expected a skip, got {other:?}"),
            };
            assert_eq!(skip.reason, ClaimSkipReason::StealLost);
            (now, skip)
        }

        let (now, skip) = lost_steal(Duration::from_secs(48 * 60 * 60)).await;
        assert_eq!(
            skip.reschedule_after_unix_ms,
            now + MAX_OBSERVED_LEASE_MS,
            "a 48 h lease reschedules a lost steal at the 24 h ceiling"
        );
        assert_eq!(skip.recheck_after_unix_ms, skip.reschedule_after_unix_ms);

        let (now, skip) = lost_steal(Duration::from_secs(300)).await;
        assert_eq!(
            skip.reschedule_after_unix_ms,
            now + 300_000,
            "the 300 s default reschedules a lost steal one lease from now"
        );
    }

    fn bucket_identity() -> WorkIdentity {
        let b = bucket();
        WorkIdentity::new(b.tenant_hash, b.signal, b.shard, b.ingest_hour_bucket)
    }

    /// A scripted fault that rejects the SECOND PUT to the claim key: the
    /// first is the acquisition's `CreateIfAbsent`, which must succeed for a
    /// renewal to be reachable at all.
    fn faulted_store() -> FaultStore<MemoryStore> {
        let plan = FaultPlan::empty().with_rule(
            Rule::new(
                Op::Put,
                ScriptedFault::Transient("renewal store error".into()),
            )
            .with_key_contains(COMPACTION_CLAIMS_PREFIX)
            .with_occurrence(Occurrence::Nth(2)),
        );
        FaultStore::new(MemoryStore::new(), plan)
    }

    /// A genuine store error on renewal surfaces as `ClaimRenewFailed`, never
    /// swallowed into `ClaimLost`: the claim was never confirmed lost, so the
    /// run must abort loudly rather than silently cancel. The fault counter
    /// proves the scripted rejection actually fired.
    #[tokio::test]
    async fn renewal_store_error_is_claim_renew_failed_not_lost() {
        let store = faulted_store();
        let clock = FixedClock::new(0);
        let guard = guard(&clock, 1, None);

        assert!(matches!(
            guard.acquire(&store).await.expect("acquire"),
            Acquire::Acquired
        ));

        // One third of the 3 s lease: past the renewal cadence, nowhere near
        // expiry.
        clock.set(1_000_000_000);
        let err = guard
            .checkpoint(&store, Checkpoint::MergeLoop)
            .await
            .expect_err("a genuine store error on renewal must not be swallowed");
        assert!(
            matches!(err, MaintainError::ClaimRenewFailed { .. }),
            "expected ClaimRenewFailed, got {err:?}"
        );
        assert_eq!(
            store.fault_count(Op::Put, ravel_object_store::fault::FaultKind::Transient),
            1,
            "the scripted renewal fault fired exactly once"
        );
        assert!(
            guard.is_held().await,
            "the claim was never confirmed lost, so this run still believes it holds it"
        );
    }

    /// After a renewal store error leaves the claim in place, a NEW guard for
    /// the SAME bucket in the SAME process reclaims it at once, well before
    /// the lease would expire, and reports the reclaim as an acquisition, not
    /// a steal (ADR-1029, 2026-09-30 amendment; issue #2156).
    ///
    /// Demonstrated failing (mutation c) by reverting the `contend` branch
    /// that recognizes a matching process id: the new guard would then read
    /// the still-unexpired claim as `HeldByAnother` and skip its own bucket.
    #[tokio::test]
    async fn same_process_reclaims_leftover_claim_before_lease_expiry() {
        let store = faulted_store();
        let clock = FixedClock::new(0);
        let first = guard(&clock, 1, None);
        assert!(matches!(
            first.acquire(&store).await.expect("acquire"),
            Acquire::Acquired
        ));

        clock.set(1_000_000_000);
        first
            .checkpoint(&store, Checkpoint::MergeLoop)
            .await
            .expect_err("renewal store error");
        assert_eq!(
            store.fault_count(Op::Put, ravel_object_store::fault::FaultKind::Transient),
            1,
            "the scripted renewal fault fired exactly once"
        );

        // Nowhere near the 3 s lease's expiry (the store's clock never moved
        // off 0): a plain `steal` would refuse this locally.
        let retry = guard(&clock, 1, None);
        assert!(
            matches!(
                retry.acquire(&store).await.expect("same-process reclaim"),
                Acquire::Acquired
            ),
            "the same process reclaims its own leftover claim at once"
        );
        assert!(
            !retry.stolen().await,
            "a reclaim of this process's own claim is reported as an acquisition, not a steal"
        );
        assert!(retry.is_held().await);
    }

    /// A DIFFERENT process observing the same leftover claim still waits out
    /// the lease as before: only a matching process id skips the expiry
    /// check. Demonstrated failing (mutation a) by dropping the process-id
    /// equality check from `contend`, which would let this different process
    /// take the claim over immediately too.
    #[tokio::test]
    async fn different_process_still_skips_held_by_another_after_renew_failure() {
        let store = faulted_store();
        let clock = FixedClock::new(0);
        let first = guard(&clock, 1, None);
        assert!(matches!(
            first.acquire(&store).await.expect("acquire"),
            Acquire::Acquired
        ));

        clock.set(1_000_000_000);
        first
            .checkpoint(&store, Checkpoint::MergeLoop)
            .await
            .expect_err("renewal store error");

        let other = guard(&clock, 2, None);
        let skip = match other.acquire(&store).await.expect("other observes") {
            Acquire::Skipped(skip) => skip,
            other => panic!("expected a skip, got {other:?}"),
        };
        assert_eq!(skip.reason, ClaimSkipReason::HeldByAnother);
        assert!(!other.is_held().await);
    }

    /// A same-process race: guard A still believes it holds the claim (its
    /// last successful write was the original acquisition) when guard B, in
    /// the SAME process, reclaims the same bucket. B's reclaim is a real CAS
    /// against the version A last wrote, so it moves the version out from
    /// under A, and A's next checkpoint discovers the loss exactly like a
    /// steal by another process would.
    ///
    /// Demonstrated failing (mutation b) by setting `stolen` true on the
    /// reclaim path: this test's own `!b.stolen()` assertion then fails.
    #[tokio::test]
    async fn same_process_race_reclaim_cancels_the_original_guard() {
        let store = MemoryStore::new();
        store.set_clock_ms(1_700_000_000_000);
        let clock = FixedClock::new(1_700_000_000_000 * 1_000_000);
        let a = guard(&clock, 1, None);
        assert!(matches!(
            a.acquire(&store).await.expect("a acquires"),
            Acquire::Acquired
        ));

        // B is a second guard in the same process, contending for the same
        // bucket while A's claim is still live and unexpired.
        let b = guard(&clock, 1, None);
        assert!(
            matches!(
                b.acquire(&store).await.expect("b reclaims"),
                Acquire::Acquired
            ),
            "the same process reclaims its own live claim without waiting for expiry"
        );
        assert!(!b.stolen().await);

        // Past the renewal cadence (a third of the 3 s lease), so A's
        // checkpoint actually attempts a renewal rather than short-circuiting
        // on elapsed time.
        clock.set(1_700_000_001_000 * 1_000_000);
        assert_eq!(
            a.checkpoint(&store, Checkpoint::PartBoundary)
                .await
                .expect("checkpoint"),
            Verdict::Cancel,
            "A's version was moved out from under it by B's reclaim"
        );
        assert!(!a.is_held().await);
    }

    fn listed_guard(clock: &FixedClock, process: u128, table: &HeldClaims) -> ClaimGuard {
        ClaimGuard::with_held_claims(
            &bucket(),
            &participant(process, clock),
            cfg(),
            None,
            table.clone(),
        )
    }

    /// The entry `guard` should have on [`bucket`] when it acquired at
    /// `acquired_at_ns` and has not renewed.
    fn fresh_entry(guard: &ClaimGuard, acquired_at_ns: i64) -> HeldClaim {
        HeldClaim {
            tenant_hash: TenantId::new("acme").hash(),
            signal: Signal::Logs,
            shard: 3,
            ingest_hour_bucket: HOUR,
            work_id: bucket_identity().work_id(),
            attempt_id: guard.inner.owner.attempt_id,
            lease_duration: Duration::from_secs(3),
            acquired_at_ns,
            last_renewed_at_ns: None,
            renewals: 0,
        }
    }

    async fn acquired(guard: &ClaimGuard, store: &dyn ObjectStoreBackend) {
        assert!(matches!(
            guard.acquire(store).await.expect("acquire"),
            Acquire::Acquired
        ));
    }

    #[tokio::test]
    async fn held_claims_table_tracks_acquire_renew_and_release() {
        let store = MemoryStore::new();
        let clock = FixedClock::new(5);
        let table = HeldClaims::new();
        let guard = listed_guard(&clock, 1, &table);
        assert_eq!(table.snapshot(), vec![], "nothing listed before acquire");

        clock.set(7);
        acquired(&guard, &store).await;
        let fresh = fresh_entry(&guard, 7);
        assert_eq!(table.snapshot(), vec![fresh]);

        // Before the cadence: no renewal, so the entry does not move.
        clock.set(1_000_000_006);
        guard
            .checkpoint(&store, Checkpoint::MergeLoop)
            .await
            .expect("checkpoint");
        assert_eq!(table.snapshot(), vec![fresh]);

        clock.set(1_000_000_123);
        guard
            .checkpoint(&store, Checkpoint::MergeLoop)
            .await
            .expect("checkpoint");
        assert_eq!(
            table.snapshot(),
            vec![HeldClaim {
                last_renewed_at_ns: Some(1_000_000_123),
                renewals: 1,
                ..fresh
            }]
        );

        guard.complete(&store).await.expect("complete");
        assert_eq!(table.snapshot(), vec![], "complete removes the entry");
    }

    /// A contender skipped by a live holder, and one whose acquisition fails
    /// with a store error, are both absent from the table.
    #[tokio::test]
    async fn an_acquisition_that_does_not_take_the_claim_lists_nothing() {
        let clock = FixedClock::new(0);
        let table = HeldClaims::new();

        let store = MemoryStore::new();
        let holder = guard(&clock, 1, None);
        acquired(&holder, &store).await;
        let skipped = listed_guard(&clock, 2, &table);
        assert!(matches!(
            skipped.acquire(&store).await.expect("observes"),
            Acquire::Skipped(_)
        ));
        assert_eq!(table.snapshot(), vec![]);

        let plan = FaultPlan::empty().with_rule(
            Rule::new(Op::Put, ScriptedFault::Transient("acquire error".into()))
                .with_key_contains(COMPACTION_CLAIMS_PREFIX)
                .with_occurrence(Occurrence::Nth(1)),
        );
        let store = FaultStore::new(MemoryStore::new(), plan);
        let refused = listed_guard(&clock, 1, &table);
        refused.acquire(&store).await.expect_err("store error");
        assert_eq!(
            store.fault_count(Op::Put, ravel_object_store::fault::FaultKind::Transient),
            1
        );
        assert_eq!(table.snapshot(), vec![]);
    }

    /// The steal path (another process id, lease expired) and the reclaim path
    /// (this process id, lease live): the loser's checkpoint removes its own
    /// entry and leaves the taker's.
    #[tokio::test]
    async fn a_lost_claim_removes_only_the_losers_entry() {
        for (taker_process, taken_at_ms) in [(2, 1_700_000_004_000), (1, 1_700_000_001_000)] {
            let store = MemoryStore::new();
            store.set_clock_ms(1_700_000_000_000);
            let clock = FixedClock::new(1_700_000_000_000 * 1_000_000);
            let table = HeldClaims::new();
            let loser = listed_guard(&clock, 1, &table);
            acquired(&loser, &store).await;

            store.set_clock_ms(taken_at_ms as u64);
            clock.set(taken_at_ms * 1_000_000);
            let taker = listed_guard(&clock, taker_process, &table);
            acquired(&taker, &store).await;
            assert_eq!(taker.stolen().await, taker_process == 2);
            let taker_entry = fresh_entry(&taker, taken_at_ms * 1_000_000);
            let snapshot = table.snapshot();
            assert_eq!(snapshot.len(), 2, "the loser has not looked yet");
            assert!(snapshot.contains(&taker_entry));
            assert!(snapshot.contains(&fresh_entry(&loser, 1_700_000_000_000 * 1_000_000)));

            assert_eq!(
                loser
                    .checkpoint(&store, Checkpoint::PartBoundary)
                    .await
                    .expect("checkpoint"),
                Verdict::Cancel
            );
            assert_eq!(table.snapshot(), vec![taker_entry]);
            drop(loser);
            assert_eq!(table.snapshot(), vec![taker_entry]);
        }
    }

    /// A completion that finds the claim taken removes the loser's entry too.
    #[tokio::test]
    async fn completing_a_claim_someone_took_removes_only_the_losers_entry() {
        let store = MemoryStore::new();
        let clock = FixedClock::new(0);
        let table = HeldClaims::new();
        let loser = listed_guard(&clock, 1, &table);
        acquired(&loser, &store).await;
        let taker = listed_guard(&clock, 1, &table);
        acquired(&taker, &store).await;

        loser.complete(&store).await.expect("not the owner is fine");
        assert!(!loser.is_held().await);
        assert_eq!(table.snapshot(), vec![fresh_entry(&taker, 0)]);
    }

    /// The entry outlives one clone and goes with the last.
    #[tokio::test]
    async fn dropping_the_last_clone_without_completing_removes_the_entry() {
        let store = MemoryStore::new();
        let clock = FixedClock::new(0);
        let table = HeldClaims::new();
        let guard = listed_guard(&clock, 1, &table);
        acquired(&guard, &store).await;
        let entry = fresh_entry(&guard, 0);

        let clone = guard.clone();
        drop(guard);
        assert_eq!(table.snapshot(), vec![entry], "a clone still holds it");
        drop(clone);
        assert_eq!(table.snapshot(), vec![]);
    }

    /// The second PUT to the claim key fails: once as a renewal, once as a
    /// completion. Neither confirms a loss, so the entry stays, unrenewed,
    /// until the guard is dropped.
    #[tokio::test]
    async fn a_store_error_leaves_the_entry_unchanged_until_drop() {
        for renew in [true, false] {
            let store = faulted_store();
            let clock = FixedClock::new(0);
            let table = HeldClaims::new();
            let guard = listed_guard(&clock, 1, &table);
            acquired(&guard, &store).await;
            let entry = fresh_entry(&guard, 0);

            clock.set(1_000_000_000);
            if renew {
                guard
                    .checkpoint(&store, Checkpoint::MergeLoop)
                    .await
                    .expect_err("renewal store error");
            } else {
                guard
                    .complete(&store)
                    .await
                    .expect_err("completion store error");
            }
            assert_eq!(
                store.fault_count(Op::Put, ravel_object_store::fault::FaultKind::Transient),
                1
            );
            assert_eq!(table.snapshot(), vec![entry]);
            drop(guard);
            assert_eq!(table.snapshot(), vec![]);
        }
    }

    #[tokio::test]
    async fn two_work_ids_are_listed_in_work_id_order() {
        let store = MemoryStore::new();
        let clock = FixedClock::new(0);
        let on_shard =
            |shard: u32| Bucket::new(TenantId::new("acme").hash(), Signal::Logs, shard, HOUR);
        let work_id = |b: &Bucket| {
            WorkIdentity::new(b.tenant_hash, b.signal, b.shard, b.ingest_hour_bucket).work_id()
        };
        let mut buckets = [on_shard(0), on_shard(1)];
        buckets.sort_by_key(work_id);
        let expected: Vec<WorkId> = buckets.iter().map(work_id).collect();

        // Both acquisition orders, so insertion order cannot pass for sorting.
        for order in [[0, 1], [1, 0]] {
            let table = HeldClaims::new();
            let mut guards = Vec::new();
            for i in order {
                let guard = ClaimGuard::with_held_claims(
                    &buckets[i],
                    &participant(1, &clock),
                    cfg(),
                    None,
                    table.clone(),
                );
                acquired(&guard, &store).await;
                guards.push(guard);
            }
            let listed: Vec<WorkId> = table.snapshot().iter().map(|e| e.work_id).collect();
            assert_eq!(listed, expected);
        }
    }

    /// A pass lists its claim in the table its participant carries, and in no
    /// table when the participant carries none.
    #[tokio::test]
    async fn claim_bucket_lists_the_claim_in_the_participants_table() {
        let clock = FixedClock::new(1_000);
        let table = HeldClaims::new();
        let config = |participant: ClaimParticipant| CompactorConfig {
            claim_participant: Some(participant),
            claim_lease_duration: Duration::from_secs(3),
            ..CompactorConfig::default()
        };

        let store = MemoryStore::new();
        let listing = config(participant(1, &clock).with_held_claims(table.clone()));
        let claim = claim_bucket(&store, &listing, &bucket(), "test")
            .await
            .expect("claim the bucket");
        let BucketClaim::Held { guard, .. } = claim else {
            panic!("an unclaimed bucket is acquired");
        };
        assert_eq!(table.snapshot(), vec![fresh_entry(&guard, 1_000)]);
        guard.complete(&store).await.expect("complete");
        assert_eq!(table.snapshot(), vec![]);

        let store = MemoryStore::new();
        let unlisted = config(participant(1, &clock));
        let claim = claim_bucket(&store, &unlisted, &bucket(), "test")
            .await
            .expect("claim the bucket");
        assert!(matches!(claim, BucketClaim::Held { .. }));
        assert_eq!(table.snapshot(), vec![]);
    }
}
