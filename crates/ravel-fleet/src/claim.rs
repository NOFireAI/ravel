//! Advisory work claims over object-store CAS (ADR-1029 decisions 1 and 2).
//!
//! # What a claim is
//!
//! A claim is one small mutable advisory object per unit of expensive work:
//!
//! ```text
//! sys/maintain/claims/compaction/<work_id_hex>
//! ```
//!
//! It exists to stop two processes paying for the same merge. Compaction is
//! already coordinated for *correctness* -- racing runs serialize at the
//! compaction record's `CreateIfAbsent` and converge on one record -- but the
//! loser pays the full merge first and discards it. Claims suppress that
//! duplicate work in the three windows the rendezvous ownership gate cannot
//! reach: a `ravel-cli maintain compact-tenant` run the fleet's membership
//! cannot see, a membership handoff's bounded double-ownership window, and a
//! live-but-wedged owner an operator takes over from by hand.
//!
//! # This is NOT a lease, and NOT membership
//!
//! Three vocabularies coexist in this codebase and must not blur (ADR-0065
//! decision 1, ADR-1029 decision 1):
//!
//! - [`crate::worker_set::WorkerSet`] is **membership**: heartbeat keys, a
//!   `live_set`, and rendezvous `owner`/`owns` over it. It answers "which
//!   process should look at this unit".
//! - `ravel_maintain::sweep::LeaseCheck` is the **GC reader-protection gate**.
//!   It answers "may this object be physically deleted yet".
//! - This module is a **claim**. It answers "is someone already paying for this
//!   merge". Its vocabulary is `claim`, `acquire`, `renew`, `steal`,
//!   `complete`, `work_id`, and nothing here is called a lease or a lock.
//!
//! The distinction is not cosmetic. A lease is logically a lock, and Ravel's
//! architectural statement is that there are no correctness-critical
//! distributed locks: immutable content-addressed parts and CAS record
//! publication remain the correctness mechanism between two compactions. There
//! a claim confers zero publication rights (ADR-1029 decision 2), the record
//! publish never reads one, and a claim bug can only waste work. A compaction
//! record and an erasure rewrite record have different keys, so CAS
//! publication does not serialize those two passes, and in `ravel-maintain`
//! holding the claim is a condition of a participating pass's publish
//! (ADR-1029, the 2026-10-03 amendment). The store enforces no lock: each pass checks its own
//! claim before its PUT, with a re-list of the bucket behind it.
//!
//! # Work identity
//!
//! ```text
//! work_id = blake3::derive_key("ravel-compaction-claim-v1",
//!                              tenant_hash || signal_key_prefix
//!                                          || shard_le || hour_le)
//! ```
//!
//! `derive_key` is blake3 keyed by the domain tag, so this hash space cannot
//! collide with any other blake3 use in the codebase even on identical input
//! bytes.
//!
//! The identity is exactly the four fields of a compaction bucket, the
//! granularity at which merges are paid for and the same granularity the
//! compaction record key's bucket prefix is built from. Two things are
//! deliberately **excluded**:
//!
//! - `input_set_hash`. Two nodes whose listings diverge on a sealed bucket must
//!   collide on ONE claim and run once. Hashing the input view into the key
//!   would let both nodes run and publish under two separate claims, which is
//!   the exact duplicate this module exists to prevent (ADR-1029 rejected
//!   alternative 3). Divergent listings that do both run publish two separate
//!   compaction records, not an `InputSetHashDivergence` error (ADR-1029's
//!   2026-09-28 amendment). The hash travels in the payload as forensics.
//! - Policy and geometry knobs (`max_l1_part_bytes`,
//!   `l1_part_memory_target_bytes`, and any future compaction policy version).
//!   They already change part sets without changing compaction record identity,
//!   and the claim mirrors record identity rather than inventing a finer one. If
//!   a policy version is ever introduced, the domain tag versions the whole
//!   claim key space at once.
//!
//! # Protocol
//!
//! Every step uses only contract-mandatory operations
//! ([`PutMode::CreateIfAbsent`], [`PutMode::CasVersion`], `head()`):
//!
//! 1. [`acquire`] with `CreateIfAbsent`. Success means this attempt owns the
//!    claim and holds the [`Version`] every later write CASes against, with no
//!    extra read. `AlreadyExists` means someone else holds it: read it ONCE
//!    (one GET) plus ONE `head()` for `last_modified`, and return a
//!    [`ClaimObservation`]. **Never poll an active claim**: the caller
//!    reschedules the bucket to [`ClaimObservation::reschedule_after_unix_ms`]
//!    and moves on.
//! 2. [`renew`] with `CasVersion`, using the version from the last successful
//!    write. `PreconditionFailed` is not an error to escalate, it is
//!    [`Renewal::ClaimLost`]: the claim was stolen, and the run stops at its
//!    next cancellation checkpoint and publishes nothing.
//! 3. [`steal`] an expired claim with `CasVersion` against the **observed**
//!    version. The version token is what makes exactly one of N simultaneous
//!    thieves win, and what makes a concurrent renewal by a not-actually-dead
//!    owner defeat the steal (the owner's renewal moves the version, so every
//!    thief's CAS fails). A steal is refused locally, with no store request at
//!    all, while `now < expiry`.
//! 4. [`mark_completed`] with `CasVersion`, or let the claim age out.
//!
//! There is **no unconditional delete anywhere in this module**, and there must
//! never be one: a stale worker's DELETE, issued after its claim was already
//! stolen, would destroy the newer owner's claim and re-open the duplicate
//! window this module closes (ADR-1029 rejected alternative 4). Every mutation
//! is conditional, so a write by a process that is no longer the owner fails
//! instead of clobbering. Claims are reclaimed by lifecycle aging, not by this
//! code.
//!
//! # Expiry comes from the store, not from any node
//!
//! Expiry is `last_modified + lease_duration`, where `last_modified` is the
//! store's own server-generated timestamp read by `head()` on the contention
//! path. The expiry BASE is store time (ADR-1029 rejected alternative 5): the
//! store is the one time base every contender shares. The observer still
//! compares that base against its own clock, so skew can steal early, which
//! the ADR accepts. `last_modified`'s 1-second granularity is noise against
//! the 300 s default lease. Between two compactions an early steal is merely
//! wasteful; between a compaction and an erasure rewrite it opens the window
//! the pre-publish re-list alone then guards (ADR-1029, the compaction-fence
//! amendment). `CompactionClaim::owner_clock_ns`
//! exists for operator forensics and is never read here.
//!
//! A claim whose payload this reader cannot read because it does not decode,
//! carries the `UNSPECIFIED` state, or has malformed owner ids declares no
//! lease it can honor, so its lease is [`MAX_OBSERVED_LEASE_MS`]. Past that
//! expiry it is stolen under CAS exactly like a readable claim (ADR-1029, the
//! 2026-11-09 amendment).
//!
//! A claim whose `format_version` is 0 (never written by any build) or above
//! [`CLAIM_FORMAT_VERSION`] (written by a newer build) is different: it is
//! **never** stolen or overwritten, at any age (ADR-4233 decision 4, H8). A
//! newer build may be relying on a lease this reader cannot compute, and a
//! version-0 claim is corruption or a bug in some other writer, never a lease
//! this reader may contest. Both are judged unexpired forever, not merely
//! past the lease ceiling: the claimant observes it, treats the unit as held
//! by another, and moves on without ever attempting the CAS.
//!
//! # Time and randomness are injected
//!
//! No `SystemTime::now()` and no RNG. Time enters only as explicit
//! `now_unix_ms` / `now_unix_ns` parameters, and the acquisition jitter is
//! derived by hashing (see [`jitter_ms`]), so a test pins both.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use prost::Message;
use ravel_object_store::{
    DrainStep, GetRange, MAX_LIST_PAGES, ObjectMeta, ObjectStoreBackend, PutMode, PutOptions,
    StoreError, Version, drain_pages,
};
use ravel_proto::sys::v1::{ClaimState, CompactionClaim};
use ravel_types::{Signal, TenantHash};
use uuid::Uuid;

use crate::record_auth::MAX_RECORD_BYTES;
use crate::worker_set::mtime_stale;

/// Domain tag separating this hash space from every other blake3 use in the
/// codebase, and versioning the whole claim key space at once: bumping it
/// retires every existing claim key rather than mutating any (ADR-1029
/// decision 1).
pub const WORK_ID_DOMAIN_TAG: &str = "ravel-compaction-claim-v1";

/// Format floor for [`CompactionClaim`] (the guard every `sys/` message uses).
/// A stored claim advertising a higher floor, or a floor of 0, is one this
/// reader does not understand and never steals or overwrites, at any age
/// (ADR-4233 decision 4, H8): it is not judged by [`MAX_OBSERVED_LEASE_MS`] at
/// all, unlike an ordinary unreadable claim at a known version.
pub const CLAIM_FORMAT_VERSION: u32 = 1;

/// Ceiling on EVERY lease an observer honors when computing expiry: the
/// holder-declared lease and the observer's own configured fallback alike,
/// since a local misconfiguration above 24 hours has the same
/// suppress-the-bucket-forever property as a holder's. 24 hours is far above
/// any real merge stage and far below "forever". Nothing ever deletes a
/// claim, so an unclamped absurd lease (misconfiguration, or corruption that
/// still decodes) would suppress claimed compaction of its bucket
/// indefinitely; the clamp bounds the outage to one day per incident on the
/// advisory layer.
///
/// No ordinary claim object holds its work past its store `last_modified`
/// plus this ceiling plus one contender's jitter without a write to the
/// object: a claim whose payload cannot be read, but whose `format_version`
/// is a known one, is given exactly this lease, since its own is unknown and
/// a live owner renews well inside any lease up to it, and is then stolen
/// under CAS like any expired claim. This ceiling does not apply at all to a
/// claim whose `format_version` is 0 or above [`CLAIM_FORMAT_VERSION`]: that
/// one is version-protected and held forever (ADR-4233 decision 4, H8).
pub const MAX_OBSERVED_LEASE_MS: i64 = 24 * 60 * 60 * 1000;

/// The prefix every compaction claim lives under: a new additive advisory
/// control-plane prefix beside `sys/maintain/workers/` and `sys/maintain/memo/`.
/// Like both siblings it must sit outside any WORM-protected prefix, since
/// claims are mutated under CAS.
pub const COMPACTION_CLAIMS_PREFIX: &str = "sys/maintain/claims/compaction/";

/// Default lease duration (ADR-1029 decision 1): 300 seconds.
///
/// The lease must exceed the longest non-cancellable stage of a merge (one
/// stream's cursor drain, or one part encode plus PUT), not the whole job: the
/// owner renews at cancellation checkpoints, so only a stage it cannot be
/// interrupted inside can let a live owner's claim expire under it.
pub const DEFAULT_LEASE_DURATION: Duration = Duration::from_secs(300);

/// Default jitter span, as a fraction of the lease duration: 10% (30 s at the
/// 300 s default). See [`jitter_ms`] for the formula and why it is a fraction
/// of the lease rather than an absolute span.
pub const DEFAULT_JITTER_SPAN_FRACTION: f64 = 0.10;

/// The four fields that identify one unit of claimable compaction work: exactly
/// the fields of a compaction bucket, which is exactly the granularity at which
/// a merge is paid for.
///
/// Held here rather than taken as `ravel_maintain::bucket::Bucket` so this crate
/// keeps its existing dependency direction (`ravel-maintain` depends on
/// `ravel-fleet`, never the reverse) and so the primitive stays reusable by
/// retention, sweep, folds, and erasure later.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkIdentity {
    pub tenant_hash: TenantHash,
    pub signal: Signal,
    pub shard: u32,
    pub ingest_hour_bucket: u32,
}

impl WorkIdentity {
    pub fn new(
        tenant_hash: TenantHash,
        signal: Signal,
        shard: u32,
        ingest_hour_bucket: u32,
    ) -> Self {
        WorkIdentity {
            tenant_hash,
            signal,
            shard,
            ingest_hour_bucket,
        }
    }

    /// The keyed-blake3 work id of this identity (see the module docs).
    ///
    /// The hashed body is fixed-width and self-delimiting: the 16-byte tenant
    /// hash, the signal's one-byte key-prefix discriminator (part of the frozen
    /// object-key layout), then the shard and ingest hour as 4 little-endian
    /// bytes each. No field can borrow bytes from its neighbour, so two
    /// different identities always differ in at least one hashed byte.
    pub fn work_id(&self) -> WorkId {
        let mut body = Vec::with_capacity(16 + 1 + 4 + 4);
        body.extend_from_slice(&self.tenant_hash.0);
        body.extend_from_slice(self.signal.key_prefix().as_bytes());
        body.extend_from_slice(&self.shard.to_le_bytes());
        body.extend_from_slice(&self.ingest_hour_bucket.to_le_bytes());
        WorkId(blake3::derive_key(WORK_ID_DOMAIN_TAG, &body))
    }
}

/// The 32-byte identity of one unit of claimable work.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WorkId(pub [u8; 32]);

impl WorkId {
    /// Lowercase hex, as it appears in the claim key.
    pub fn hex(&self) -> String {
        hex::encode(self.0)
    }
}

/// The claim key for one work id:
/// `sys/maintain/claims/compaction/<work_id_hex>`.
pub fn compaction_claim_key(work_id: &WorkId) -> String {
    format!("{COMPACTION_CLAIMS_PREFIX}{}", work_id.hex())
}

/// Claim timing configuration. A plain struct held by the caller: no global
/// state, no clock, no RNG.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ClaimConfig {
    /// How long after its last write a claim is treated as expired and
    /// stealable. Default [`DEFAULT_LEASE_DURATION`].
    pub lease_duration: Duration,
    /// Width of the acquisition jitter window, as a fraction of
    /// `lease_duration`. Default [`DEFAULT_JITTER_SPAN_FRACTION`].
    pub jitter_span_fraction: f64,
}

impl Default for ClaimConfig {
    fn default() -> Self {
        ClaimConfig {
            lease_duration: DEFAULT_LEASE_DURATION,
            jitter_span_fraction: DEFAULT_JITTER_SPAN_FRACTION,
        }
    }
}

impl ClaimConfig {
    /// The lease in whole milliseconds, saturating and floored at 1 ms so a
    /// zero or absurd configuration cannot make every claim instantly
    /// stealable.
    fn lease_ms(&self) -> i64 {
        i64::try_from(self.lease_duration.as_millis())
            .unwrap_or(i64::MAX)
            .max(1)
    }

    fn lease_ns(&self) -> i64 {
        i64::try_from(self.lease_duration.as_nanos()).unwrap_or(i64::MAX)
    }
}

/// Who is acquiring, and the forensic fields the payload carries for them.
///
/// `input_set_hash` and `owner_clock_ns` are written for operator forensics and
/// are never read by any decision in this module; see [`CompactionClaim`].
#[derive(Debug, Clone)]
pub struct ClaimOwner {
    /// The id this claiming task acquires under. A process may claim under
    /// more than one id, one per concurrent claiming task (ADR-1029, the
    /// 2026-11-18 amendment): the maintenance tick claims under the
    /// ADR-0057/0065 startup UUID its `sys/maintain/workers/<process_id>`
    /// heartbeat is keyed under, and background migrate under its own id,
    /// which has no heartbeat key.
    pub process_id: Uuid,
    /// Fresh per acquisition, so two successive acquisitions by one process are
    /// distinguishable (which `process_id` alone cannot express).
    pub attempt_id: Uuid,
    /// Informational only.
    pub input_set_hash: Vec<u8>,
    /// The acquiring process's clock, informational only. Injected rather than
    /// read here, per the no-`SystemTime::now()`-in-library-logic rule.
    pub owner_clock_ns: i64,
}

impl ClaimOwner {
    /// An owner carrying no input-set hash and a zero clock stamp: the shape a
    /// caller uses before it has listed the bucket's inputs.
    pub fn new(process_id: Uuid, attempt_id: Uuid, owner_clock_ns: i64) -> Self {
        ClaimOwner {
            process_id,
            attempt_id,
            input_set_hash: Vec::new(),
            owner_clock_ns,
        }
    }

    fn payload(&self, cfg: &ClaimConfig) -> CompactionClaim {
        CompactionClaim {
            format_version: CLAIM_FORMAT_VERSION,
            owner_process_id: self.process_id.as_bytes().to_vec(),
            attempt_id: self.attempt_id.as_bytes().to_vec(),
            input_set_hash: self.input_set_hash.clone(),
            state: ClaimState::Running as i32,
            renewed_count: 0,
            lease_duration_ns: cfg.lease_ns(),
            owner_clock_ns: self.owner_clock_ns,
        }
    }
}

/// The decoded facts about whoever currently holds an observed claim. Every
/// field is forensic: the protocol decides ownership by CAS version tokens, not
/// by comparing any of these.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimHolder {
    /// `None` when the stored bytes are not a 16-byte UUID.
    pub process_id: Option<Uuid>,
    /// `None` when the stored bytes are not a 16-byte UUID.
    pub attempt_id: Option<Uuid>,
    pub state: ClaimState,
    pub renewed_count: u32,
    pub lease_duration_ns: i64,
    pub input_set_hash: Vec<u8>,
    pub owner_clock_ns: i64,
}

/// One contention-path observation of a claim another attempt holds: the result
/// of exactly one GET plus one `head()`, and everything a caller needs to
/// reschedule without ever polling.
#[derive(Debug, Clone)]
pub struct ClaimObservation {
    pub key: String,
    pub work_id: WorkId,
    /// The version the GET returned. A [`steal`] CASes against exactly this, so
    /// any write that lands between the observation and the steal (another
    /// thief winning, or the owner renewing) defeats it.
    pub version: Version,
    /// The store's server-generated write time, from `head()`. The only time
    /// base expiry is judged against.
    pub last_modified_unix_ms: i64,
    /// `last_modified_unix_ms + lease_duration`, where the lease is the one the
    /// holder declared when readable (or this reader's configured default when
    /// it declared none), [`MAX_OBSERVED_LEASE_MS`] when the payload is
    /// unreadable, and [`i64::MAX`] when `version_protected` is `true` (so it
    /// never expires).
    pub expiry_unix_ms: i64,
    /// When to retry this unit: strictly after `expiry_unix_ms`, offset by this
    /// contender's deterministic [`jitter_ms`] so N contenders do not stampede
    /// the instant a claim expires.
    pub reschedule_after_unix_ms: i64,
    /// `None` when the stored payload does not decode, carries the
    /// `UNSPECIFIED` state, has malformed owner ids, or advertises a
    /// `format_version` of 0 or above [`CLAIM_FORMAT_VERSION`].
    pub holder: Option<ClaimHolder>,
    /// `true` when `format_version` is 0 or above [`CLAIM_FORMAT_VERSION`]:
    /// this claim is never stolen or overwritten, at any age (ADR-4233
    /// decision 4, H8). `expiry_unix_ms` is [`i64::MAX`] in that case, so
    /// [`is_expired`](Self::is_expired) is always `false` and [`steal`]
    /// always refuses it locally. Distinct from the ordinary
    /// unreadable-payload case (`holder.is_none()` with this `false`), which
    /// is still judged by the lease ceiling and stolen past it.
    pub version_protected: bool,
}

impl ClaimObservation {
    /// The holding process id, when the payload was readable and carried a
    /// well-formed UUID.
    pub fn holder_process_id(&self) -> Option<Uuid> {
        self.holder.as_ref().and_then(|h| h.process_id)
    }

    /// Whether `now_unix_ms` is at or past the observed expiry. Exactly at
    /// expiry counts as expired (the claim is advisory and its base timestamp
    /// is 1-second-granular, so the boundary is noise either way).
    pub fn is_expired(&self, now_unix_ms: i64) -> bool {
        now_unix_ms >= self.expiry_unix_ms
    }
}

/// The result of an [`acquire`].
#[derive(Debug)]
pub enum Acquisition {
    /// This attempt owns the claim. `version` is the CAS token every later
    /// [`renew`] and [`mark_completed`] writes against; it came back with the
    /// PUT, so acquiring costs exactly one request and zero reads.
    Acquired {
        key: String,
        work_id: WorkId,
        version: Version,
        payload: CompactionClaim,
    },
    /// Another attempt holds the claim. The caller reschedules to
    /// `observed.reschedule_after_unix_ms` and does NOT poll.
    Held { observed: ClaimObservation },
    /// The claim existed at the `CreateIfAbsent` and was gone by the read that
    /// followed (a lifecycle sweep, or the owner's own completion aging out
    /// under a bucket policy). A typed retryable outcome, not an error: the
    /// caller may immediately re-`acquire`, which will take the now-absent key.
    Vanished { key: String, work_id: WorkId },
}

/// The result of a [`renew`].
#[derive(Debug)]
pub enum Renewal {
    Renewed {
        version: Version,
        payload: CompactionClaim,
    },
    /// The CAS precondition failed: this attempt is no longer the owner (its
    /// expired claim was stolen). Typed, deliberately not an escalated
    /// `StoreError`: losing a claim is an expected protocol outcome, and the
    /// caller's response is to stop at its next cancellation checkpoint and
    /// publish nothing, not to retry a failed request.
    ClaimLost,
}

/// Why a [`steal`] was refused locally, before any store request was issued.
#[derive(Debug, PartialEq, Eq)]
pub enum StealRefused {
    /// The claim is still live. Stealing an unexpired claim would defeat the
    /// whole mechanism, so it is refused here rather than attempted and lost.
    NotExpired { expiry_unix_ms: i64 },
}

/// The result of a [`steal`].
#[derive(Debug)]
pub enum Steal {
    /// This attempt took the expired claim over. `version` is the fresh CAS
    /// token for its renewals.
    Acquired {
        key: String,
        version: Version,
        payload: CompactionClaim,
    },
    /// The CAS precondition failed: another thief moved first, or the owner was
    /// not actually dead and renewed. Back off to the reschedule path.
    Lost,
    /// Refused locally; no store request was issued.
    Refused(StealRefused),
}

/// The result of a [`reclaim`].
#[derive(Debug)]
pub enum Reclaim {
    /// This owner took its own claim back. `version` is the fresh CAS token
    /// for its renewals.
    Acquired {
        key: String,
        version: Version,
        payload: CompactionClaim,
    },
    /// The CAS precondition failed: a concurrent write (a sibling attempt in
    /// this same process, or a second reclaim racing this one) moved the
    /// version first.
    Lost,
    /// Refused locally, with no store request: the observed holder is not
    /// this owner's own process id.
    Refused,
}

/// Take back a claim this process itself is already holding, without
/// requiring it to be expired (ADR-1029, 2026-09-30 amendment; issue #2156).
///
/// Process ids are fresh per process start and per CLI invocation, so an
/// observed claim whose holder process id equals `owner.process_id` was
/// written by this process: left behind by an earlier run of the same bucket
/// (a renewal store error, any other error after the claim was taken, or a
/// completed run's marker), or held by a concurrent sibling run in this
/// process, which then cancels at its next renewal if that falls before it
/// publishes and otherwise duplicates the merge. Between two compactions the
/// worst case is a cancelled or duplicated merge. When the sibling is an
/// erasure rewrite of the same bucket the claim also fences the two
/// publishes (ADR-1029, the 2026-10-03 amendment): a sibling past its last
/// renewal is then stopped only by its pre-publish re-list, which leaves the
/// short window between that re-list and its record PUT.
///
/// The caller maps `Err(StoreError::NotFound)` (a claim deleted between the
/// observation and the CAS, as the S3 adapter reports it) to a lost race, as
/// it does for [`steal`].
///
/// Refused locally, with no store request at all, unless
/// `observed.holder_process_id() == Some(owner.process_id)`. Otherwise this
/// CASes against the **observed** version exactly like [`steal`], so a
/// concurrent write (a sibling's renewal, or a second reclaim) defeats it
/// with [`Reclaim::Lost`]. Never a DELETE, and the payload format is
/// unchanged: this writes the same [`CompactionClaim`] shape as every other
/// mutation in this module.
pub async fn reclaim(
    store: &dyn ObjectStoreBackend,
    observed: &ClaimObservation,
    owner: &ClaimOwner,
    cfg: &ClaimConfig,
) -> Result<Reclaim, StoreError> {
    if observed.holder_process_id() != Some(owner.process_id) {
        return Ok(Reclaim::Refused);
    }

    // A fresh acquisition: `renewed_count` restarts at 0 and `attempt_id` is
    // this call's own, so a reclaimed claim is distinguishable from one
    // merely renewed in place.
    let payload = owner.payload(cfg);
    match store
        .put(
            &observed.key,
            payload.encode_to_vec().into(),
            PutOptions {
                mode: PutMode::CasVersion(observed.version.clone()),
                checksum: None,
            },
        )
        .await
    {
        Ok(outcome) => Ok(Reclaim::Acquired {
            key: observed.key.clone(),
            version: outcome.version,
            payload,
        }),
        Err(StoreError::PreconditionFailed) => Ok(Reclaim::Lost),
        Err(err) => Err(err),
    }
}

/// The result of a [`mark_completed`].
#[derive(Debug)]
pub enum Completion {
    Marked {
        version: Version,
        payload: CompactionClaim,
    },
    /// The CAS precondition failed, so nothing was written. Fine, and not an
    /// error: someone stole the claim, which makes it their lifecycle to close.
    /// The published compaction record, not this marker, is what actually means
    /// the work is done.
    NotOwner,
}

/// Deterministic per-contender acquisition jitter, in milliseconds.
///
/// ```text
/// h          = first 8 bytes, little-endian, of blake3(work_id || process_id)
/// span_ms    = lease_ms * jitter_span_fraction        (clamped to >= 0)
/// jitter_ms  = (h * span_ms) >> 64                    (uniform in [0, span_ms))
/// ```
///
/// Properties this shape is chosen for:
///
/// - **No clock and no RNG.** The value is a pure function of `(work_id,
///   process_id, cfg)`, so it is identical on every call in a process and
///   reproducible in a test, and it needs no shared time base between
///   contenders.
/// - **Stable per contender, distinct across contenders.** Hashing the process
///   id in means two contenders on the same work id draw different offsets, so
///   they do not re-collide the instant a claim expires; hashing the work id in
///   means one process's N concurrent buckets (issue #1028's bucket-level
///   concurrency) spread rather than stampede together.
/// - **Relative to the lease, not absolute.** The jitter's job is to spread
///   retries around an expiry whose own scale is the lease, so a deployment
///   that shortens the lease shortens the spread with it automatically.
///
/// The multiply-and-shift maps a full-width `u64` into `[0, span_ms)` without
/// the modulo bias a `%` would introduce, in u128 so nothing overflows.
///
/// `lease_ms` is the lease the spread is relative to, already clamped by
/// [`MAX_OBSERVED_LEASE_MS`], never a raw configured or declared value, so a
/// misconfigured lease cannot draw a jitter that outlives the documented
/// suppression bound. Which lease that is depends on the claim:
///
/// - A readable claim: the effective lease its expiry was computed from (the
///   holder's declared lease, or the observer's own when it declared none,
///   clamped by the ceiling).
/// - An unreadable claim: the observer's own configured lease, clamped by the
///   ceiling, and NOT the ceiling its expiry uses. Drawn from the ceiling the
///   jitter would scale with 24 h (2.4 h at the default span fraction); drawn
///   from the observer's lease the hold past the ceiling stays under one
///   lease.
pub fn jitter_ms(work_id: &WorkId, process_id: &Uuid, lease_ms: i64, cfg: &ClaimConfig) -> i64 {
    let mut hasher = blake3::Hasher::new();
    hasher.update(&work_id.0);
    hasher.update(process_id.as_bytes());
    let digest = *hasher.finalize().as_bytes();
    let mut head = [0u8; 8];
    head.copy_from_slice(&digest[..8]);
    let h = u64::from_le_bytes(head);

    // The span is clamped to the effective lease itself: jitter exists to
    // spread retries around one expiry window, so a public, unbounded
    // `jitter_span_fraction` above 1.0 must not stretch a reschedule past a
    // second lease (or, at absurd values, saturate it to the end of time).
    let lease = lease_ms.max(0);
    let span_ms = ((lease as f64 * cfg.jitter_span_fraction).max(0.0) as u64).min(lease as u64);
    if span_ms == 0 {
        return 0;
    }
    let scaled = (u128::from(h) * u128::from(span_ms)) >> 64;
    i64::try_from(scaled).unwrap_or(i64::MAX)
}

/// Acquire the claim for `identity`, or observe whoever already holds it.
///
/// One PUT (`CreateIfAbsent`) on the uncontended path, and zero reads: the
/// version needed for later renewals comes back with the PUT. On contention,
/// exactly one GET plus one `head()` and no polling at all -- the caller
/// reschedules the unit to [`ClaimObservation::reschedule_after_unix_ms`].
///
/// Errors are real store failures only. Contention
/// ([`StoreError::AlreadyExists`]) and a claim vanishing under the read
/// ([`StoreError::NotFound`]) are typed [`Acquisition`] outcomes, since both are
/// ordinary protocol states rather than faults.
pub async fn acquire(
    store: &dyn ObjectStoreBackend,
    identity: &WorkIdentity,
    owner: &ClaimOwner,
    cfg: &ClaimConfig,
) -> Result<Acquisition, StoreError> {
    let work_id = identity.work_id();
    let key = compaction_claim_key(&work_id);
    let payload = owner.payload(cfg);

    match store
        .put(
            &key,
            payload.encode_to_vec().into(),
            PutOptions::create_if_absent(),
        )
        .await
    {
        Ok(outcome) => Ok(Acquisition::Acquired {
            key,
            work_id,
            version: outcome.version,
            payload,
        }),
        Err(StoreError::AlreadyExists) => {
            match observe(store, &key, work_id, &owner.process_id, cfg).await? {
                Some(observed) => Ok(Acquisition::Held { observed }),
                None => Ok(Acquisition::Vanished { key, work_id }),
            }
        }
        Err(err) => Err(err),
    }
}

/// Read a held claim once and describe it: one GET for the payload and version,
/// one `head()` for the store's `last_modified`.
///
/// Returns `Ok(None)` when either read finds the key absent -- the claim was
/// swept between the `CreateIfAbsent` and this read. That is a real, benign
/// interleaving, so it is a typed retryable outcome rather than an error or a
/// panic.
async fn observe(
    store: &dyn ObjectStoreBackend,
    key: &str,
    work_id: WorkId,
    observer_process_id: &Uuid,
    cfg: &ClaimConfig,
) -> Result<Option<ClaimObservation>, StoreError> {
    let got = match store.get(key, GetRange::Full).await {
        Ok(got) => got,
        Err(StoreError::NotFound) => return Ok(None),
        Err(err) => return Err(err),
    };
    let meta = match store.head(key).await {
        Ok(meta) => meta,
        Err(StoreError::NotFound) => return Ok(None),
        Err(err) => return Err(err),
    };

    let (holder, version_protected) = match classify(got.data.as_ref()) {
        Ok(h) => (Some(h), false),
        Err(Unreadable::Opaque) => (None, false),
        Err(Unreadable::VersionProtected { format_version }) => {
            tracing::debug!(
                version = format_version,
                "claim: observing a version-protected claim (0 or above the known \
                 version); it is never stolen"
            );
            (None, true)
        }
    };
    let observer_lease_ms = cfg.lease_ms().min(MAX_OBSERVED_LEASE_MS);
    let lease_ms = honored_lease_ms(holder.as_ref(), observer_lease_ms);
    let expiry_unix_ms = expiry_unix_ms(meta.last_modified_unix_ms, lease_ms, version_protected);
    // An unreadable claim's jitter is drawn from this observer's own lease,
    // not the ceiling, so the hold past the ceiling stays under one lease.
    let jitter_lease_ms = if holder.is_some() {
        lease_ms
    } else {
        observer_lease_ms
    };
    let jitter = jitter_ms(&work_id, observer_process_id, jitter_lease_ms, cfg);
    // Strictly after expiry even when the jitter draw is 0: retrying in the
    // same millisecond expiry lands on would race the boundary for nothing.
    // Saturating: expiry_unix_ms is i64::MAX for a version-protected claim, so
    // this stays i64::MAX rather than wrapping.
    let reschedule_after_unix_ms = expiry_unix_ms.saturating_add(jitter).saturating_add(1);

    Ok(Some(ClaimObservation {
        key: key.to_string(),
        work_id,
        version: got.version,
        last_modified_unix_ms: meta.last_modified_unix_ms,
        expiry_unix_ms,
        reschedule_after_unix_ms,
        holder,
        version_protected,
    }))
}

/// The lease a claim is judged by, in milliseconds.
///
/// Expiry uses the lease the OWNER declared when it is readable and sane, so
/// an observer configured with a shorter lease does not steal out from under
/// a longer-leased owner. The base is always the store's timestamp.
/// Clamped above by [`MAX_OBSERVED_LEASE_MS`]: nothing ever deletes a claim, so
/// trusting an absurd holder-declared lease (misconfiguration, or decodable
/// corruption) would suppress claimed compaction of the bucket until the
/// heat death of i64. The clamp is an availability guard. A lease it cuts
/// short lets a steal come sooner; a stolen owner cancels at its next
/// renewal, and its pre-publish re-list catches a steal after that, apart
/// from the short window before its record PUT (ADR-1029, the 2026-10-03
/// amendment).
fn honored_lease_ms(holder: Option<&ClaimHolder>, observer_lease_ms: i64) -> i64 {
    match holder {
        Some(h) => Some(h.lease_duration_ns)
            .filter(|ns| *ns > 0)
            .map(|ns| ns / 1_000_000)
            .filter(|ms| *ms > 0)
            .unwrap_or(observer_lease_ms)
            .min(MAX_OBSERVED_LEASE_MS),
        // The writer's lease is unreadable, and a live writer of any lease up
        // to the ceiling renews inside it, so the ceiling is the expiry.
        None => MAX_OBSERVED_LEASE_MS,
    }
}

/// A version-protected claim never expires (ADR-4233 decision 4, H8): unlike
/// an opaque-unreadable claim, it is not merely held to the lease ceiling,
/// it is never stolen at all, so its expiry is pinned past any real clock
/// value rather than computed from a lease.
fn expiry_unix_ms(last_modified_unix_ms: i64, lease_ms: i64, version_protected: bool) -> i64 {
    if version_protected {
        i64::MAX
    } else {
        last_modified_unix_ms.saturating_add(lease_ms)
    }
}

/// Why an observed claim's ownership could not be attributed to any holder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Unreadable {
    /// The bytes do not decode as a `CompactionClaim`, carry the
    /// never-written `UNSPECIFIED` state, or carry owner ids that do not
    /// parse as UUIDs. Judged by [`MAX_OBSERVED_LEASE_MS`], and past it the
    /// claim is stolen under CAS like any other expired claim.
    Opaque,
    /// `format_version` is 0 (never written by any build) or above
    /// [`CLAIM_FORMAT_VERSION`] (written by a newer build this reader does
    /// not understand). Never stolen or overwritten, at any age (ADR-4233
    /// decision 4, H8).
    VersionProtected { format_version: u32 },
}

/// Classify an observed claim's payload: either a readable [`ClaimHolder`], or
/// why it is not one.
fn classify(bytes: &[u8]) -> Result<ClaimHolder, Unreadable> {
    let claim = CompactionClaim::decode(bytes).map_err(|_| Unreadable::Opaque)?;
    // Checked before anything else in the payload: a claim at version 0 or
    // above this build's known version carries no attributable ownership this
    // reader will act on, whatever its other fields contain (ADR-4233
    // decision 4, H8).
    if claim.format_version == 0 || claim.format_version > CLAIM_FORMAT_VERSION {
        return Err(Unreadable::VersionProtected {
            format_version: claim.format_version,
        });
    }
    let state = ClaimState::try_from(claim.state).map_err(|_| Unreadable::Opaque)?;
    if state == ClaimState::Unspecified {
        return Err(Unreadable::Opaque);
    }
    // A claim whose ownership identifiers do not parse is unreadable as a
    // whole: treating it as held-with-unknown-owner would trust a lease from a
    // writer it cannot attribute. Unreadable means the observer judges expiry
    // by MAX_OBSERVED_LEASE_MS instead.
    let process_id = uuid_from(&claim.owner_process_id).ok_or(Unreadable::Opaque)?;
    let attempt_id = uuid_from(&claim.attempt_id).ok_or(Unreadable::Opaque)?;
    Ok(ClaimHolder {
        process_id: Some(process_id),
        attempt_id: Some(attempt_id),
        state,
        renewed_count: claim.renewed_count,
        lease_duration_ns: claim.lease_duration_ns,
        input_set_hash: claim.input_set_hash,
        owner_clock_ns: claim.owner_clock_ns,
    })
}

fn uuid_from(bytes: &[u8]) -> Option<Uuid> {
    <[u8; 16]>::try_from(bytes).ok().map(Uuid::from_bytes)
}

/// Renew a held claim under `CasVersion(current_version)`, refreshing the
/// store-side `last_modified` that expiry is judged from.
///
/// The written payload is `payload` with `renewed_count` incremented and
/// `owner_clock_ns` restamped, so the counter means what its name says without
/// every caller having to maintain it. `PreconditionFailed` maps to
/// [`Renewal::ClaimLost`], never to an error: the claim was stolen, and the run
/// stops at its next cancellation checkpoint.
pub async fn renew(
    store: &dyn ObjectStoreBackend,
    key: &str,
    current_version: &Version,
    payload: &CompactionClaim,
    now_unix_ns: i64,
) -> Result<Renewal, StoreError> {
    let next = CompactionClaim {
        renewed_count: payload.renewed_count.saturating_add(1),
        owner_clock_ns: now_unix_ns,
        ..payload.clone()
    };
    match store
        .put(
            key,
            next.encode_to_vec().into(),
            PutOptions {
                mode: PutMode::CasVersion(current_version.clone()),
                checksum: None,
            },
        )
        .await
    {
        Ok(outcome) => Ok(Renewal::Renewed {
            version: outcome.version,
            payload: next,
        }),
        Err(StoreError::PreconditionFailed) => Ok(Renewal::ClaimLost),
        Err(err) => Err(err),
    }
}

/// Take over an expired claim under `CasVersion(observed.version)`.
///
/// Legal only once `now_unix_ms >= observed.expiry_unix_ms`; an earlier attempt
/// is [`StealRefused::NotExpired`] and issues no store request at all. A claim
/// whose payload could not be read is stolen the same way once past its
/// expiry, which [`MAX_OBSERVED_LEASE_MS`] sets for it.
///
/// CASing against the **observed** version is what makes the race safe in both
/// directions: of N thieves observing the same version exactly one write lands,
/// and a renewal by an owner that was merely slow rather than dead moves the
/// version first, defeating every thief.
pub async fn steal(
    store: &dyn ObjectStoreBackend,
    observed: &ClaimObservation,
    owner: &ClaimOwner,
    cfg: &ClaimConfig,
    now_unix_ms: i64,
) -> Result<Steal, StoreError> {
    if !observed.is_expired(now_unix_ms) {
        return Ok(Steal::Refused(StealRefused::NotExpired {
            expiry_unix_ms: observed.expiry_unix_ms,
        }));
    }

    // A fresh acquisition: `renewed_count` restarts at 0 and `attempt_id` is
    // the thief's, so a stolen claim is distinguishable from a renewed one.
    let payload = owner.payload(cfg);
    match store
        .put(
            &observed.key,
            payload.encode_to_vec().into(),
            PutOptions {
                mode: PutMode::CasVersion(observed.version.clone()),
                checksum: None,
            },
        )
        .await
    {
        Ok(outcome) => Ok(Steal::Acquired {
            key: observed.key.clone(),
            version: outcome.version,
            payload,
        }),
        Err(StoreError::PreconditionFailed) => Ok(Steal::Lost),
        Err(err) => Err(err),
    }
}

/// Mark a held claim `completed` under `CasVersion(current_version)`.
///
/// This is a courtesy marker for operators and for a contender that would
/// otherwise wait out the lease; it is **not** a completion record. The
/// published compaction record is the only completion marker that means
/// anything (ADR-1029 decision 2).
///
/// `PreconditionFailed` is [`Completion::NotOwner`], not an error: someone stole
/// the claim, so its lifecycle is theirs. Deliberately a CAS update and never a
/// DELETE -- an unconditional delete here is exactly the write that would
/// destroy a newer owner's claim (ADR-1029 rejected alternative 4).
pub async fn mark_completed(
    store: &dyn ObjectStoreBackend,
    key: &str,
    current_version: &Version,
    payload: &CompactionClaim,
    now_unix_ns: i64,
) -> Result<Completion, StoreError> {
    let next = CompactionClaim {
        state: ClaimState::Completed as i32,
        owner_clock_ns: now_unix_ns,
        ..payload.clone()
    };
    match store
        .put(
            key,
            next.encode_to_vec().into(),
            PutOptions {
                mode: PutMode::CasVersion(current_version.clone()),
                checksum: None,
            },
        )
        .await
    {
        Ok(outcome) => Ok(Completion::Marked {
            version: outcome.version,
            payload: next,
        }),
        Err(StoreError::PreconditionFailed) => Ok(Completion::NotOwner),
        Err(err) => Err(err),
    }
}

/// The request bounds of one [`list_claims`] call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClaimListCaps {
    pub max_list_pages: usize,
    pub max_gets: usize,
}

/// What the payload of a listed claim says.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaimPayload {
    /// The owner, attempt, state, renewal count and declared lease.
    Readable(ClaimHolder),
    /// Does not decode, carries the `UNSPECIFIED` state or malformed owner ids,
    /// or is longer than [`MAX_RECORD_BYTES`]. Judged by
    /// [`MAX_OBSERVED_LEASE_MS`].
    Malformed,
    /// `format_version` is 0 or above [`CLAIM_FORMAT_VERSION`]: this build
    /// treats the claim as held at any age ([`ClaimObservation::version_protected`]).
    VersionProtected,
}

/// One claim [`list_claims`] read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimEntry {
    /// From the key.
    pub work_id: WorkId,
    pub payload: ClaimPayload,
    pub last_modified_unix_ms: i64,
    /// `now` minus `last_modified_unix_ms`, negative when the store's clock is
    /// ahead. `None` when the store reported no modification time.
    pub age_ms: Option<i64>,
    /// The lease the claim is judged by, clamped to [`MAX_OBSERVED_LEASE_MS`].
    /// `None` for a version-protected claim, which has no expiry.
    pub lease_ms: Option<i64>,
    /// Whether an observer at `now` would find the claim expired, by the rule
    /// [`ClaimObservation::is_expired`] applies. Says nothing about the state: a
    /// completed claim's lease runs out too.
    ///
    /// A payload longer than [`MAX_RECORD_BYTES`] is the exception: the listing
    /// reports it as [`ClaimPayload::Malformed`] with the 24 h lease, where
    /// [`acquire`] reads the claim in full and judges it by its own content.
    pub lease_expired: bool,
}

/// The result of [`list_claims`].
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ClaimListing {
    /// In key order.
    pub entries: Vec<ClaimEntry>,
    /// Either cap was reached with work left: `not_fetched` is not zero, or
    /// `list_incomplete` is set.
    pub truncated: bool,
    /// Listed claims inside the 24 h lease cap left unread by the GET cap.
    /// Exact for the pages that were listed, and a lower bound when the listing
    /// stopped at the page cap (`list_incomplete`).
    pub not_fetched: u64,
    /// The page cap was reached and the store offered another page.
    pub list_incomplete: bool,
    /// Listed claims left out because their modification time is past
    /// [`MAX_OBSERVED_LEASE_MS`]. Not a truncation. They were not read, so the
    /// count can include a version-protected claim, which this build still
    /// treats as held.
    pub past_lease_cap: u64,
    /// Listed keys that name no work id, left out without a GET.
    pub foreign_keys: u64,
    /// Claims deleted between the LIST and their GET.
    pub vanished: u64,
}

/// List the compaction claims under [`COMPACTION_CLAIMS_PREFIX`] and read the
/// recent ones, writing and deleting nothing.
///
/// Costs at most `caps.max_list_pages` LIST pages and one GET per claim whose
/// modification time is inside [`MAX_OBSERVED_LEASE_MS`], at most
/// `caps.max_gets` of them, taken in key order. A claim with no usable
/// modification time counts as recent. A claim that declares no lease is judged
/// by [`DEFAULT_LEASE_DURATION`].
///
/// Only a failed LIST or GET is an `Err`.
pub async fn list_claims(
    store: &dyn ObjectStoreBackend,
    now_ns: i64,
    caps: ClaimListCaps,
) -> Result<ClaimListing, StoreError> {
    let mut listing = ClaimListing::default();
    if caps.max_list_pages == 0 {
        listing.truncated = true;
        listing.list_incomplete = true;
        return Ok(listing);
    }
    let max_pages = caps.max_list_pages.min(MAX_LIST_PAGES);
    let (pages, incomplete) = (&AtomicUsize::new(0), &AtomicBool::new(false));
    let mut recent = Vec::new();
    let unaddressable = drain_pages(
        COMPACTION_CLAIMS_PREFIX,
        None,
        max_pages,
        |_start_after, token| async move {
            let mut page = store.list(COMPACTION_CLAIMS_PREFIX, token).await?;
            let listed = pages.fetch_add(1, Ordering::Relaxed) + 1;
            if listed >= max_pages && page.next.take().is_some() {
                incomplete.store(true, Ordering::Relaxed);
            }
            Ok::<_, StoreError>(page)
        },
        |meta| {
            match work_id_of(&meta.key) {
                None => listing.foreign_keys += 1,
                Some(_)
                    if mtime_stale(
                        now_ns,
                        meta.last_modified_unix_ms,
                        MAX_OBSERVED_LEASE_MS.saturating_mul(1_000_000),
                    ) =>
                {
                    listing.past_lease_cap += 1;
                }
                Some(work_id) => recent.push((work_id, meta)),
            }
            Ok(DrainStep::Continue)
        },
    )
    .await?;
    listing.foreign_keys += unaddressable.count;
    listing.list_incomplete = incomplete.load(Ordering::Relaxed);
    let left = recent.len().saturating_sub(caps.max_gets);
    listing.not_fetched = u64::try_from(left).unwrap_or(u64::MAX);
    listing.truncated = listing.list_incomplete || left > 0;

    for (work_id, meta) in recent.into_iter().take(caps.max_gets) {
        match read_claim_payload(store, &meta.key).await? {
            Some(payload) => {
                listing
                    .entries
                    .push(claim_entry(work_id, payload, &meta, now_ns));
            }
            None => listing.vanished += 1,
        }
    }
    Ok(listing)
}

/// The work id a claim key names, or `None` for a key [`compaction_claim_key`]
/// does not produce.
fn work_id_of(key: &str) -> Option<WorkId> {
    let raw = key.strip_prefix(COMPACTION_CLAIMS_PREFIX)?;
    let mut bytes = [0u8; 32];
    hex::decode_to_slice(raw, &mut bytes).ok()?;
    Some(WorkId(bytes)).filter(|work_id| work_id.hex() == raw)
}

/// One GET of at most [`MAX_RECORD_BYTES`] plus one byte. `None` when the claim
/// is gone.
async fn read_claim_payload(
    store: &dyn ObjectStoreBackend,
    key: &str,
) -> Result<Option<ClaimPayload>, StoreError> {
    match store
        .get(key, GetRange::Range(0, MAX_RECORD_BYTES + 1))
        .await
    {
        Ok(got) => Ok(Some(claim_payload(got.data.as_ref()))),
        // An empty object has no byte 0 to range over.
        Err(StoreError::InvalidRange(_)) => Ok(Some(claim_payload(&[]))),
        Err(StoreError::NotFound) => Ok(None),
        Err(err) => Err(err),
    }
}

fn claim_payload(bytes: &[u8]) -> ClaimPayload {
    if u64::try_from(bytes.len()).unwrap_or(u64::MAX) > MAX_RECORD_BYTES {
        return ClaimPayload::Malformed;
    }
    match classify(bytes) {
        Ok(holder) => ClaimPayload::Readable(holder),
        Err(Unreadable::Opaque) => ClaimPayload::Malformed,
        Err(Unreadable::VersionProtected { .. }) => ClaimPayload::VersionProtected,
    }
}

fn claim_entry(
    work_id: WorkId,
    payload: ClaimPayload,
    meta: &ObjectMeta,
    now_ns: i64,
) -> ClaimEntry {
    let now_ms = now_ns.div_euclid(1_000_000);
    let holder = match &payload {
        ClaimPayload::Readable(holder) => Some(holder),
        ClaimPayload::Malformed | ClaimPayload::VersionProtected => None,
    };
    let version_protected = payload == ClaimPayload::VersionProtected;
    let lease_ms = honored_lease_ms(holder, ClaimConfig::default().lease_ms());
    let expiry = expiry_unix_ms(meta.last_modified_unix_ms, lease_ms, version_protected);
    ClaimEntry {
        work_id,
        payload,
        last_modified_unix_ms: meta.last_modified_unix_ms,
        age_ms: (meta.last_modified_unix_ms > 0)
            .then(|| now_ms.saturating_sub(meta.last_modified_unix_ms)),
        lease_ms: (!version_protected).then_some(lease_ms),
        lease_expired: now_ms >= expiry,
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use ravel_object_store::fault::{
        FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
    };
    use ravel_object_store::memory::MemoryStore;
    use ravel_object_store::{InstrumentedStore, StoreOp};
    use ravel_types::TenantId;

    use super::*;

    const LEASE_MS: i64 = 300_000;

    fn identity() -> WorkIdentity {
        WorkIdentity::new(TenantId::new("acme").hash(), Signal::Logs, 3, 480_000)
    }

    fn owner_at(clock_ns: i64) -> ClaimOwner {
        ClaimOwner::new(Uuid::new_v4(), Uuid::new_v4(), clock_ns)
    }

    fn instrumented() -> InstrumentedStore<MemoryStore> {
        InstrumentedStore::new(MemoryStore::new())
    }

    /// `(put, get, head)` completed-call counts on an instrumented store.
    fn counts(store: &InstrumentedStore<MemoryStore>) -> (u64, u64, u64) {
        let snap = store.metrics().snapshot();
        (
            snap.op(StoreOp::Put).calls,
            snap.op(StoreOp::Get).calls,
            snap.op(StoreOp::Head).calls,
        )
    }

    fn acquired(outcome: Acquisition) -> (String, Version, CompactionClaim) {
        match outcome {
            Acquisition::Acquired {
                key,
                version,
                payload,
                ..
            } => (key, version, payload),
            other => panic!("expected Acquired, got {other:?}"),
        }
    }

    fn held(outcome: Acquisition) -> ClaimObservation {
        match outcome {
            Acquisition::Held { observed } => observed,
            other => panic!("expected Held, got {other:?}"),
        }
    }

    async fn stored_claim(store: &dyn ObjectStoreBackend, key: &str) -> CompactionClaim {
        let got = store.get(key, GetRange::Full).await.expect("claim present");
        CompactionClaim::decode(got.data.as_ref()).expect("claim decodes")
    }

    /// The uncontended acquisition costs exactly one PUT and no reads: the CAS
    /// token every later renewal needs comes back with the `CreateIfAbsent`.
    /// This is the "+1 PUT, +0 GET per claimed bucket" figure ADR-1029's
    /// Consequences section commits to, asserted rather than assumed.
    #[tokio::test]
    async fn uncontended_acquire_costs_one_put_and_no_reads() {
        let store = instrumented();
        let cfg = ClaimConfig::default();
        let a = owner_at(1_000);

        let outcome = acquire(&store, &identity(), &a, &cfg)
            .await
            .expect("acquire");
        let (key, _, payload) = acquired(outcome);

        assert_eq!(key, compaction_claim_key(&identity().work_id()));
        assert_eq!(payload.state, ClaimState::Running as i32);
        assert_eq!(payload.renewed_count, 0);
        assert_eq!(counts(&store), (1, 0, 0), "one PUT, zero reads");
    }

    /// An absurd holder-declared lease is clamped to [`MAX_OBSERVED_LEASE_MS`]:
    /// nothing ever deletes a claim, so an unclamped ten-year lease would
    /// suppress claimed compaction of the bucket for ten years. Demonstrated
    /// failing by removing the `.min(MAX_OBSERVED_LEASE_MS)` in `observe`.
    #[tokio::test]
    async fn an_absurd_declared_lease_is_clamped() {
        let store = instrumented();
        store.inner().set_clock_ms(1_700_000_000_000);
        let ten_years = ClaimConfig {
            lease_duration: Duration::from_secs(10 * 365 * 24 * 60 * 60),
            ..ClaimConfig::default()
        };
        let owner = owner_at(1);
        acquired(
            acquire(&store, &identity(), &owner, &ten_years)
                .await
                .expect("acquire"),
        );
        let observed = held(
            acquire(&store, &identity(), &owner_at(2), &ClaimConfig::default())
                .await
                .expect("observe"),
        );
        assert_eq!(
            observed.expiry_unix_ms,
            1_700_000_000_000 + MAX_OBSERVED_LEASE_MS,
            "the declared ten-year lease is honored only up to the 24 h ceiling"
        );
    }

    /// A second contender does NOT take the claim: it observes the holder,
    /// computes expiry from the STORE's `last_modified` (never from any node
    /// clock), and gets a reschedule point strictly past that expiry -- so it
    /// walks away instead of polling. The observation costs exactly one GET and
    /// one HEAD, the "+1 GET +1 HEAD per contender observation" figure.
    #[tokio::test]
    async fn acquire_conflict_observes_holder_and_reschedules() {
        let store = instrumented();
        // A non-zero store clock, so an expiry accidentally computed from a
        // node clock (0 here) could not coincidentally match.
        store.inner().set_clock_ms(1_700_000_000_000);
        let cfg = ClaimConfig::default();
        let a = owner_at(11);
        let b = owner_at(22);

        let first = acquire(&store, &identity(), &a, &cfg)
            .await
            .expect("acquire");
        let (_, _, first_payload) = acquired(first);
        let before = counts(&store);

        let observed = held(
            acquire(&store, &identity(), &b, &cfg)
                .await
                .expect("acquire"),
        );

        assert_eq!(
            observed.holder_process_id(),
            Some(a.process_id),
            "the observation names the first holder"
        );
        assert_eq!(
            observed.holder.as_ref().map(|h| h.attempt_id),
            Some(uuid_from(&first_payload.attempt_id)),
            "and the first holder's attempt"
        );
        assert_eq!(observed.last_modified_unix_ms, 1_700_000_000_000);
        assert_eq!(
            observed.expiry_unix_ms,
            1_700_000_000_000 + LEASE_MS,
            "expiry is the store's last_modified plus the lease, exactly"
        );
        assert!(
            observed.reschedule_after_unix_ms > observed.expiry_unix_ms,
            "reschedule lands strictly after expiry: {} vs {}",
            observed.reschedule_after_unix_ms,
            observed.expiry_unix_ms
        );
        assert_eq!(
            observed.reschedule_after_unix_ms,
            observed.expiry_unix_ms
                + jitter_ms(&identity().work_id(), &b.process_id, cfg.lease_ms(), &cfg)
                + 1,
            "and is exactly expiry + this contender's jitter + 1ms"
        );

        let after = counts(&store);
        assert_eq!(
            (after.0 - before.0, after.1 - before.1, after.2 - before.2),
            (1, 1, 1),
            "the contention path is one rejected PUT, exactly one GET, exactly one HEAD"
        );
    }

    /// Two thieves observing the same expired claim race on `CasVersion`
    /// against the SAME observed version: exactly one lands, the other gets
    /// `PreconditionFailed` mapped to `Lost`. The winner's payload carries its
    /// own fresh `attempt_id`, proving the claim really changed hands rather
    /// than being renewed in place.
    #[tokio::test]
    async fn steal_requires_matching_version() {
        let store = MemoryStore::new();
        let cfg = ClaimConfig::default();
        let original = owner_at(1);
        let thief_one = owner_at(2);
        let thief_two = owner_at(3);

        let (_, _, original_payload) = acquired(
            acquire(&store, &identity(), &original, &cfg)
                .await
                .expect("acquire"),
        );

        let seen_one = held(
            acquire(&store, &identity(), &thief_one, &cfg)
                .await
                .expect("acquire"),
        );
        let seen_two = held(
            acquire(&store, &identity(), &thief_two, &cfg)
                .await
                .expect("acquire"),
        );
        assert_eq!(
            seen_one.version, seen_two.version,
            "both thieves observed the same version"
        );
        let expiry = seen_one.expiry_unix_ms;

        let first = steal(&store, &seen_one, &thief_one, &cfg, expiry)
            .await
            .expect("steal");
        let (_, _, winner_payload) = match first {
            Steal::Acquired {
                key,
                version,
                payload,
            } => (key, version, payload),
            other => panic!("the first thief must win, got {other:?}"),
        };

        let second = steal(&store, &seen_two, &thief_two, &cfg, expiry)
            .await
            .expect("steal");
        assert!(
            matches!(second, Steal::Lost),
            "the second thief must lose on the stale version, got {second:?}"
        );

        assert_ne!(
            winner_payload.attempt_id, original_payload.attempt_id,
            "the winner wrote a fresh attempt id"
        );
        assert_eq!(
            winner_payload.owner_process_id,
            thief_one.process_id.as_bytes().to_vec()
        );
        assert_eq!(
            stored_claim(&store, &seen_one.key).await.attempt_id,
            winner_payload.attempt_id,
            "and exactly one of the two writes survives in the store"
        );
    }

    /// The dispossessed owner learns it lost only when it tries to renew: its
    /// version is stale, so the CAS fails and the outcome is the typed
    /// `ClaimLost`, not an escalated store error. That is the signal the merge
    /// pipeline cancels on.
    #[tokio::test]
    async fn renew_after_steal_fails_precondition() {
        let store = MemoryStore::new();
        let cfg = ClaimConfig::default();
        let original = owner_at(1);
        let thief = owner_at(2);

        let (key, original_version, original_payload) = acquired(
            acquire(&store, &identity(), &original, &cfg)
                .await
                .expect("acquire"),
        );

        let observed = held(
            acquire(&store, &identity(), &thief, &cfg)
                .await
                .expect("acquire"),
        );
        let taken = steal(&store, &observed, &thief, &cfg, observed.expiry_unix_ms)
            .await
            .expect("steal");
        assert!(matches!(taken, Steal::Acquired { .. }), "the steal lands");

        let renewal = renew(&store, &key, &original_version, &original_payload, 99)
            .await
            .expect("renew is not an error");
        assert!(
            matches!(renewal, Renewal::ClaimLost),
            "a renewal on a stolen claim is ClaimLost, got {renewal:?}"
        );
        assert_eq!(
            stored_claim(&store, &key).await.owner_process_id,
            thief.process_id.as_bytes().to_vec(),
            "and the losing renewal wrote nothing over the thief's claim"
        );
    }

    /// Test debt (formal/tla/TRACEABILITY.md: `GuardedPublish`, `AbandonPublish`,
    /// `LostClaimNeverPublishesThroughGuardedPath`, all three mapped to one
    /// "ClaimGuard-abandons-on-lost-claim" test against `renew`). No
    /// `ClaimGuard` type exists in this crate: the guard is a caller
    /// convention (publish a compaction result only when `renew` reports
    /// `Renewed`, never on `ClaimLost`), implemented by callers in
    /// `ravel-maintain`/`services/ravel-cli`, outside this task's scope. This
    /// test pins the contract those callers depend on, with the guard
    /// convention modeled locally: a renew that discovers the claim was
    /// stolen returns `Renewal::ClaimLost`, the guarded publish step is
    /// therefore skipped, and the store carries no trace of a publish -- only
    /// the thief's claim.
    #[tokio::test]
    async fn claim_guard_abandons_publish_when_the_claim_is_lost() {
        let store = MemoryStore::new();
        let cfg = ClaimConfig::default();
        let original = owner_at(1);
        let thief = owner_at(2);

        let (key, original_version, original_payload) = acquired(
            acquire(&store, &identity(), &original, &cfg)
                .await
                .expect("acquire"),
        );

        let observed = held(
            acquire(&store, &identity(), &thief, &cfg)
                .await
                .expect("acquire"),
        );
        let taken = steal(&store, &observed, &thief, &cfg, observed.expiry_unix_ms)
            .await
            .expect("steal");
        assert!(matches!(taken, Steal::Acquired { .. }), "the steal lands");

        let renewal = renew(&store, &key, &original_version, &original_payload, 99)
            .await
            .expect("renew is not an error");

        // The guard convention every real caller of `renew` follows: publish
        // the compaction result only on `Renewed`, never on `ClaimLost`.
        let publish_key = "t/acme/compaction/result";
        if let Renewal::Renewed { .. } = &renewal {
            store
                .put(
                    publish_key,
                    b"compaction result".to_vec().into(),
                    PutOptions {
                        mode: PutMode::Overwrite,
                        checksum: None,
                    },
                )
                .await
                .expect("publish");
        }

        assert!(
            matches!(renewal, Renewal::ClaimLost),
            "a renewal on a stolen claim is ClaimLost, got {renewal:?}"
        );
        assert!(
            store.head(publish_key).await.is_err(),
            "a lost-claim renewal must never publish through the guarded path"
        );
    }

    /// Completion is CAS-guarded like every other write in this module: a
    /// process holding a stale version cannot flip the state, and the stored
    /// payload is byte-identical afterwards. This is what makes "never an
    /// unconditional delete" more than a comment -- even the benign-looking
    /// terminal write cannot clobber a newer owner.
    #[tokio::test]
    async fn completed_mark_is_cas_guarded() {
        let store = MemoryStore::new();
        let cfg = ClaimConfig::default();
        let owner = owner_at(1);

        let (key, v1, payload) = acquired(
            acquire(&store, &identity(), &owner, &cfg)
                .await
                .expect("acquire"),
        );
        let renewed = renew(&store, &key, &v1, &payload, 500)
            .await
            .expect("renew");
        let (v2, payload_v2) = match renewed {
            Renewal::Renewed { version, payload } => (version, payload),
            other => panic!("expected Renewed, got {other:?}"),
        };
        assert_eq!(payload_v2.renewed_count, 1, "renewal counts itself");
        let before = stored_claim(&store, &key).await;

        let stale = mark_completed(&store, &key, &v1, &payload_v2, 600)
            .await
            .expect("mark_completed is not an error");
        assert!(
            matches!(stale, Completion::NotOwner),
            "a stale version cannot complete the claim, got {stale:?}"
        );
        let after = stored_claim(&store, &key).await;
        assert_eq!(before, after, "the stored payload is unchanged");
        assert_eq!(after.state, ClaimState::Running as i32);

        // The current version still can, and that write is also a CAS.
        let fresh = mark_completed(&store, &key, &v2, &payload_v2, 700)
            .await
            .expect("mark_completed");
        assert!(matches!(fresh, Completion::Marked { .. }));
        assert_eq!(
            stored_claim(&store, &key).await.state,
            ClaimState::Completed as i32
        );
    }

    /// A steal before expiry is refused in this process, with ZERO store
    /// requests. The refusal has to be local: an attempted-and-lost steal would
    /// still cost a PUT (the expensive request class) on every contender on
    /// every tick, which is exactly the per-tick cost shape ADR-1029 rejects.
    #[tokio::test]
    async fn steal_before_expiry_is_refused() {
        let store = instrumented();
        let cfg = ClaimConfig::default();
        let owner = owner_at(1);
        let thief = owner_at(2);

        acquire(&store, &identity(), &owner, &cfg)
            .await
            .expect("acquire");
        let observed = held(
            acquire(&store, &identity(), &thief, &cfg)
                .await
                .expect("acquire"),
        );
        let before = counts(&store);

        let refused = steal(&store, &observed, &thief, &cfg, observed.expiry_unix_ms - 1)
            .await
            .expect("steal");

        assert_eq!(
            refused_reason(refused),
            StealRefused::NotExpired {
                expiry_unix_ms: observed.expiry_unix_ms
            }
        );
        assert_eq!(
            counts(&store),
            before,
            "no store request of any kind was issued"
        );
        assert_eq!(counts(&store).0 - before.0, 0, "zero PUTs in particular");
    }

    fn refused_reason(outcome: Steal) -> StealRefused {
        match outcome {
            Steal::Refused(reason) => reason,
            other => panic!("expected a local refusal, got {other:?}"),
        }
    }

    fn owner_with_process(process_id: Uuid, clock_ns: i64) -> ClaimOwner {
        ClaimOwner::new(process_id, Uuid::new_v4(), clock_ns)
    }

    /// A process reclaims its own unexpired claim at once (ADR-1029, 2026-09-30
    /// amendment; issue #2156): no expiry requirement, unlike `steal`. The
    /// reclaiming owner shares the process id with the original acquisition but
    /// is otherwise a fresh attempt, and the fresh attempt id in the stored
    /// payload after the reclaim proves the claim really changed CAS
    /// generation rather than merely being re-observed.
    #[tokio::test]
    async fn reclaim_succeeds_on_own_unexpired_claim() {
        let store = MemoryStore::new();
        store.set_clock_ms(1_700_000_000_000);
        let cfg = ClaimConfig::default();
        let process = Uuid::new_v4();
        let original = owner_with_process(process, 1);

        let (key, _, original_payload) = acquired(
            acquire(&store, &identity(), &original, &cfg)
                .await
                .expect("acquire"),
        );

        // Same process, a fresh attempt: this is what a new `ClaimGuard` in the
        // same process looks like after the old attempt's renewal failed with a
        // genuine store error and left the claim in place.
        let same_process_retry = owner_with_process(process, 2);
        let observed = held(
            acquire(&store, &identity(), &same_process_retry, &cfg)
                .await
                .expect("acquire"),
        );
        assert!(
            !observed.is_expired(1_700_000_000_000),
            "the claim must still be unexpired for this test to pin the no-expiry-required claim"
        );

        let reclaimed = reclaim(&store, &observed, &same_process_retry, &cfg)
            .await
            .expect("reclaim is not a store error");
        let (_, _, reclaimed_payload) = match reclaimed {
            Reclaim::Acquired {
                key,
                version,
                payload,
            } => (key, version, payload),
            other => panic!("expected Acquired, got {other:?}"),
        };

        assert_ne!(
            reclaimed_payload.attempt_id, original_payload.attempt_id,
            "the reclaim wrote a fresh attempt id"
        );
        assert_eq!(
            stored_claim(&store, &key).await.attempt_id,
            reclaimed_payload.attempt_id,
            "the reclaimed payload is what's actually stored"
        );
    }

    /// A reclaim attempt against a claim held by a DIFFERENT process is refused
    /// locally, with ZERO store requests -- the same local-refusal shape as
    /// `steal_before_expiry_is_refused`. `reclaim` must never let one process
    /// take another's unexpired claim; that is still `steal`'s job, gated on
    /// expiry.
    #[tokio::test]
    async fn reclaim_refuses_locally_for_different_process() {
        let store = instrumented();
        let cfg = ClaimConfig::default();
        let owner = owner_at(1);
        let other_process = owner_at(2);

        acquire(&store, &identity(), &owner, &cfg)
            .await
            .expect("acquire");
        let observed = held(
            acquire(&store, &identity(), &other_process, &cfg)
                .await
                .expect("acquire"),
        );
        assert_ne!(
            observed.holder_process_id(),
            Some(other_process.process_id),
            "the observing owner is a genuinely different process"
        );
        let before = counts(&store);

        let refused = reclaim(&store, &observed, &other_process, &cfg)
            .await
            .expect("reclaim is not a store error");

        assert!(
            matches!(refused, Reclaim::Refused),
            "a different process must be refused, got {refused:?}"
        );
        assert_eq!(
            counts(&store),
            before,
            "no store request of any kind was issued"
        );
    }

    /// Two reclaim attempts from the same process, racing on the same observed
    /// version, behave like `steal_requires_matching_version`: exactly one CAS
    /// lands and the other gets `Reclaim::Lost`. This is the same-process
    /// sibling-attempt race the module doc describes.
    #[tokio::test]
    async fn reclaim_cas_race_returns_lost() {
        let store = MemoryStore::new();
        let cfg = ClaimConfig::default();
        let process = Uuid::new_v4();
        let original = owner_with_process(process, 1);

        acquired(
            acquire(&store, &identity(), &original, &cfg)
                .await
                .expect("acquire"),
        );

        let sibling_a = owner_with_process(process, 2);
        let sibling_b = owner_with_process(process, 3);
        let seen_a = held(
            acquire(&store, &identity(), &sibling_a, &cfg)
                .await
                .expect("acquire"),
        );
        let seen_b = held(
            acquire(&store, &identity(), &sibling_b, &cfg)
                .await
                .expect("acquire"),
        );
        assert_eq!(
            seen_a.version, seen_b.version,
            "both siblings observed the same version"
        );

        let first = reclaim(&store, &seen_a, &sibling_a, &cfg)
            .await
            .expect("reclaim is not a store error");
        assert!(
            matches!(first, Reclaim::Acquired { .. }),
            "the first sibling must win, got {first:?}"
        );

        let second = reclaim(&store, &seen_b, &sibling_b, &cfg)
            .await
            .expect("reclaim is not a store error");
        assert!(
            matches!(second, Reclaim::Lost),
            "the second sibling must lose on the stale version, got {second:?}"
        );
    }

    /// A store that rejects the renewal's conditional write surfaces as
    /// `ClaimLost`, the same typed outcome a real steal produces: the caller
    /// has one cancellation path, not two. The fault counter proves the
    /// scripted rejection actually fired rather than the test passing on a
    /// happy path.
    #[tokio::test]
    async fn scripted_precondition_failure_on_renew_is_claim_lost() {
        // Nth(2): the acquire's CreateIfAbsent is PUT 1 and must succeed; the
        // renewal's CasVersion is PUT 2 and is the one rejected.
        let plan = FaultPlan::empty().with_rule(
            Rule::new(Op::Put, ScriptedFault::FailedConditionalWrite)
                .with_key_contains(COMPACTION_CLAIMS_PREFIX)
                .with_occurrence(Occurrence::Nth(2)),
        );
        let store = FaultStore::new(MemoryStore::new(), plan);
        let cfg = ClaimConfig::default();
        let owner = owner_at(1);

        let (key, version, payload) = acquired(
            acquire(&store, &identity(), &owner, &cfg)
                .await
                .expect("acquire"),
        );

        let renewal = renew(&store, &key, &version, &payload, 42)
            .await
            .expect("a rejected conditional write is not an error");
        assert!(
            matches!(renewal, Renewal::ClaimLost),
            "a scripted PreconditionFailed maps to ClaimLost, got {renewal:?}"
        );
        assert_eq!(
            store.fault_count(Op::Put, FaultKind::FailedConditionalWrite),
            1,
            "the scripted rejection fired exactly once"
        );
    }

    /// The claim is swept between the contention-path GET and the HEAD that
    /// dates it. There is no observation to return and nothing to reschedule
    /// against, so the outcome is the typed retryable `Vanished` -- not a
    /// panic, and not an unwrap on a missing `ObjectMeta`.
    #[tokio::test]
    async fn swept_claim_on_head_surfaces_as_vanished() {
        let plan = FaultPlan::empty().with_rule(
            Rule::new(Op::Head, ScriptedFault::NotFoundBlip)
                .with_key_contains(COMPACTION_CLAIMS_PREFIX),
        );
        let store = FaultStore::new(MemoryStore::new(), plan);
        let cfg = ClaimConfig::default();
        let owner = owner_at(1);
        let contender = owner_at(2);

        acquire(&store, &identity(), &owner, &cfg)
            .await
            .expect("acquire");
        let outcome = acquire(&store, &identity(), &contender, &cfg)
            .await
            .expect("a vanished claim is not an error");

        match outcome {
            Acquisition::Vanished { key, work_id } => {
                assert_eq!(key, compaction_claim_key(&identity().work_id()));
                assert_eq!(work_id, identity().work_id());
            }
            other => panic!("expected Vanished, got {other:?}"),
        }
        assert_eq!(
            store.fault_count(Op::Head, FaultKind::NotFoundBlip),
            1,
            "the scripted NotFound on head() fired exactly once"
        );
    }

    /// Jitter is a pure function of `(work_id, process_id, cfg)`: stable across
    /// calls (so a contender does not re-draw and re-collide), and different per
    /// contender (so N contenders on one work id do not stampede the instant it
    /// expires). Both halves matter; either alone is satisfiable by a constant.
    #[test]
    fn jitter_is_deterministic_and_distinct() {
        let cfg = ClaimConfig::default();
        let work = identity().work_id();
        let a = Uuid::from_u128(0xA);
        let b = Uuid::from_u128(0xB);

        let first = jitter_ms(&work, &a, cfg.lease_ms(), &cfg);
        for _ in 0..16 {
            assert_eq!(
                jitter_ms(&work, &a, cfg.lease_ms(), &cfg),
                first,
                "jitter must not vary"
            );
        }
        assert_ne!(
            jitter_ms(&work, &b, cfg.lease_ms(), &cfg),
            first,
            "two contenders on one work id must draw different offsets"
        );

        // And it stays inside the configured span, which is what bounds the
        // reschedule delay a contender pays.
        let span = (LEASE_MS as f64 * DEFAULT_JITTER_SPAN_FRACTION) as i64;
        for pid in [a, b, Uuid::from_u128(0xC), Uuid::from_u128(0xD)] {
            let j = jitter_ms(&work, &pid, cfg.lease_ms(), &cfg);
            assert!((0..span).contains(&j), "jitter {j} outside [0, {span})");
        }

        // A different work id moves the offset too, so one process's concurrent
        // buckets spread rather than firing together.
        let other =
            WorkIdentity::new(TenantId::new("acme").hash(), Signal::Logs, 4, 480_000).work_id();
        assert_ne!(jitter_ms(&other, &a, cfg.lease_ms(), &cfg), first);

        // The public span fraction is unbounded; the span itself is not. An
        // absurd fraction draws inside one lease, never to the end of time.
        let absurd = ClaimConfig {
            jitter_span_fraction: 1.0e15,
            ..ClaimConfig::default()
        };
        for pid in [a, b] {
            let j = jitter_ms(&work, &pid, absurd.lease_ms(), &absurd);
            assert!(
                (0..=absurd.lease_ms()).contains(&j),
                "an absurd span fraction stays inside one lease: {j}"
            );
        }
    }

    /// A claim that decodes as protobuf but carries malformed UUID identity
    /// bytes is unreadable as a whole: ownership cannot be attributed, so the
    /// holder is None, expiry is the lease ceiling rather than the 300 s lease
    /// the payload declares, and a steal past that declared lease is refused.
    /// Without the gate in decode_holder, the declared lease would be trusted
    /// and this claim stolen after 300 s.
    #[tokio::test]
    async fn a_claim_with_malformed_uuid_identity_is_judged_by_the_lease_ceiling() {
        let store = instrumented();
        store.inner().set_clock_ms(1_700_000_000_000);
        let cfg = ClaimConfig::default();
        let key = compaction_claim_key(&identity().work_id());
        let bad = CompactionClaim {
            format_version: CLAIM_FORMAT_VERSION,
            owner_process_id: vec![0xAB; 3],
            attempt_id: vec![0xCD; 5],
            input_set_hash: Vec::new(),
            state: ClaimState::Running as i32,
            renewed_count: 0,
            lease_duration_ns: 300_000_000_000,
            owner_clock_ns: 0,
        };
        store
            .put(
                &key,
                bad.encode_to_vec().into(),
                PutOptions {
                    mode: PutMode::CreateIfAbsent,
                    checksum: None,
                },
            )
            .await
            .expect("seed the malformed-identity claim");

        let observed = held(
            acquire(&store, &identity(), &owner_at(1), &cfg)
                .await
                .expect("acquire over a malformed-identity claim must not error"),
        );
        assert!(
            observed.holder.is_none(),
            "unattributable ownership makes the whole claim unreadable"
        );
        assert_eq!(
            observed.expiry_unix_ms,
            1_700_000_000_000 + MAX_OBSERVED_LEASE_MS
        );
        let refused = steal(
            &store,
            &observed,
            &owner_at(2),
            &cfg,
            1_700_000_000_000 + LEASE_MS + 1,
        )
        .await
        .expect("steal");
        assert_eq!(
            refused_reason(refused),
            StealRefused::NotExpired {
                expiry_unix_ms: 1_700_000_000_000 + MAX_OBSERVED_LEASE_MS
            },
            "the declared 300 s lease is not trusted"
        );
    }

    /// A claim whose payload is raw garbage (not protobuf at all) degrades
    /// gracefully: acquire returns Held rather than panicking or erroring, the
    /// observation takes the lease ceiling for expiry, and a steal before that
    /// is refused locally.
    #[tokio::test]
    async fn a_corrupt_claim_payload_is_observed_and_judged_by_the_lease_ceiling() {
        let store = instrumented();
        store.inner().set_clock_ms(1_700_000_000_000);
        let cfg = ClaimConfig::default();
        let key = compaction_claim_key(&identity().work_id());
        store
            .put(
                &key,
                b"\xff\xfenot a protobuf".to_vec().into(),
                PutOptions {
                    mode: PutMode::CreateIfAbsent,
                    checksum: None,
                },
            )
            .await
            .expect("seed the corrupt claim");

        let observed = held(
            acquire(&store, &identity(), &owner_at(1), &cfg)
                .await
                .expect("acquire over a corrupt claim must not error"),
        );
        assert!(observed.holder.is_none(), "the payload must not decode");
        assert_eq!(
            observed.expiry_unix_ms,
            1_700_000_000_000 + MAX_OBSERVED_LEASE_MS,
            "an undecodable payload is judged by the lease ceiling"
        );
        let refused = steal(
            &store,
            &observed,
            &owner_at(2),
            &cfg,
            observed.expiry_unix_ms - 1,
        )
        .await
        .expect("steal");
        assert_eq!(
            refused_reason(refused),
            StealRefused::NotExpired {
                expiry_unix_ms: observed.expiry_unix_ms
            }
        );
    }

    /// A future-version claim is version-protected (ADR-4233 decision 4, H8):
    /// it is observed with no holder and an expiry pinned at [`i64::MAX`], and
    /// is refused locally well before any lease ceiling would otherwise apply.
    #[tokio::test]
    async fn a_future_version_claim_is_not_stolen_before_the_lease_ceiling() {
        let store = MemoryStore::new();
        let cfg = ClaimConfig::default();
        let contender = owner_at(1);
        let key = compaction_claim_key(&identity().work_id());
        let future = CompactionClaim {
            format_version: CLAIM_FORMAT_VERSION + 1,
            ..owner_at(0).payload(&cfg)
        };
        store
            .put(
                &key,
                future.encode_to_vec().into(),
                PutOptions::create_if_absent(),
            )
            .await
            .expect("seed a future-version claim");

        let observed = held(
            acquire(&store, &identity(), &contender, &cfg)
                .await
                .expect("acquire"),
        );
        assert!(observed.holder.is_none(), "the payload is not understood");
        assert!(observed.version_protected, "above the known version");
        assert_eq!(
            observed.expiry_unix_ms,
            i64::MAX,
            "a version-protected claim never expires"
        );

        // Long past this reader's own lease, the steal is still refused locally.
        let refused = steal(
            &store,
            &observed,
            &contender,
            &cfg,
            observed.last_modified_unix_ms + LEASE_MS + 1_000_000,
        )
        .await
        .expect("steal");
        assert_eq!(
            refused_reason(refused),
            StealRefused::NotExpired {
                expiry_unix_ms: observed.expiry_unix_ms
            }
        );
        assert_eq!(
            stored_claim(&store, &key).await,
            future,
            "the future-version claim is untouched"
        );
    }

    /// An unreadable claim, i.e. one holding garbage bytes, holds its work
    /// until its store `last_modified` plus [`MAX_OBSERVED_LEASE_MS`] and no
    /// longer: before that a steal is refused with no store request, at it the
    /// steal lands under CAS, and a write to the object after the observation
    /// defeats the steal and is left as written. A version-protected claim
    /// (future format, or version 0) is a different case covered by
    /// [`claim_above_known_version_or_zero_is_never_stolen`]: it is never
    /// stolen at all, at any age.
    ///
    /// Shown failing against an unreadable claim given the configured lease or
    /// a zero lease (the expiry reads one lease, or `last_modified`), and
    /// against a steal written with `PutMode::Overwrite` (the rewritten claim
    /// is taken over instead of defeating the steal).
    #[tokio::test]
    async fn an_unreadable_claim_is_stolen_once_older_than_the_lease_ceiling() {
        let cfg = ClaimConfig::default();
        let written_ms: i64 = 1_700_000_000_000;
        let key = compaction_claim_key(&identity().work_id());
        let cases: [(&str, Vec<u8>); 1] = [("garbage", b"\xff\xfenot a protobuf".to_vec())];
        for (case, bytes) in cases {
            let store = instrumented();
            store.inner().set_clock_ms(written_ms as u64);
            store
                .put(&key, bytes.clone().into(), PutOptions::create_if_absent())
                .await
                .expect("seed the unreadable claim");

            let thief = owner_at(1);
            let observed = held(
                acquire(&store, &identity(), &thief, &cfg)
                    .await
                    .expect("acquire"),
            );
            assert!(observed.holder.is_none(), "{case}: unreadable");
            assert_eq!(
                observed.expiry_unix_ms,
                written_ms + MAX_OBSERVED_LEASE_MS,
                "{case}: expiry is last_modified plus the ceiling"
            );

            let before = counts(&store);
            let early = steal(&store, &observed, &thief, &cfg, written_ms + LEASE_MS)
                .await
                .expect("steal");
            assert_eq!(
                refused_reason(early),
                StealRefused::NotExpired {
                    expiry_unix_ms: written_ms + MAX_OBSERVED_LEASE_MS
                },
                "{case}: one configured lease is not enough"
            );
            assert_eq!(counts(&store), before, "{case}: no store request");

            let taken = steal(&store, &observed, &thief, &cfg, observed.expiry_unix_ms)
                .await
                .expect("steal");
            let (taken_key, version) = match taken {
                Steal::Acquired { key, version, .. } => (key, version),
                other => panic!("{case}: expected Acquired at the ceiling, got {other:?}"),
            };
            assert_eq!(taken_key, key);
            assert_ne!(version, observed.version, "{case}: the version moved");
            let stored = stored_claim(&store, &key).await;
            assert_eq!(stored, thief.payload(&cfg), "{case}: the thief's payload");

            // The CAS: a write after the observation defeats the steal.
            let store = instrumented();
            store.inner().set_clock_ms(written_ms as u64);
            store
                .put(&key, bytes.clone().into(), PutOptions::create_if_absent())
                .await
                .expect("seed the unreadable claim");
            let observed = held(
                acquire(&store, &identity(), &thief, &cfg)
                    .await
                    .expect("acquire"),
            );
            let rewritten = store
                .put(
                    &key,
                    bytes.clone().into(),
                    PutOptions {
                        mode: PutMode::Overwrite,
                        checksum: None,
                    },
                )
                .await
                .expect("re-put the unreadable claim");
            let lost = steal(&store, &observed, &thief, &cfg, observed.expiry_unix_ms)
                .await
                .expect("steal");
            assert!(
                matches!(lost, Steal::Lost),
                "{case}: a moved version defeats the steal: {lost:?}"
            );
            let after = store.get(&key, GetRange::Full).await.expect("claim read");
            assert_eq!(after.data.as_ref(), bytes.as_slice(), "{case}: untouched");
            assert_eq!(after.version, rewritten.version, "{case}: version kept");
        }
    }

    /// A claim above the known version, or at version 0, is never stolen or
    /// overwritten, at any age (ADR-4233 decision 4, H8). This is distinct
    /// from `an_unreadable_claim_is_stolen_once_older_than_the_lease_ceiling`:
    /// both cases here sit far past where that test's lease ceiling would
    /// have admitted a steal, and are refused anyway because the version gate
    /// is checked before, and independently of, the ceiling. A fix that only
    /// refuses versions strictly above the known one (and still admits 0), or
    /// one that refuses before the ceiling but steals after it, fails this.
    #[tokio::test]
    async fn claim_above_known_version_or_zero_is_never_stolen() {
        let cfg = ClaimConfig::default();
        let written_ms: i64 = 1_700_000_000_000;
        let key = compaction_claim_key(&identity().work_id());
        let far_past_ceiling = written_ms + MAX_OBSERVED_LEASE_MS * 1000;

        let newer = CompactionClaim {
            format_version: CLAIM_FORMAT_VERSION + 1,
            ..owner_at(0).payload(&cfg)
        };
        let zero = CompactionClaim {
            format_version: 0,
            ..owner_at(0).payload(&cfg)
        };
        let cases: [(&str, CompactionClaim); 2] =
            [("newer version", newer), ("version zero", zero)];

        for (case, claim) in cases {
            let store = instrumented();
            store.inner().set_clock_ms(written_ms as u64);
            let bytes = claim.encode_to_vec();
            store
                .put(&key, bytes.clone().into(), PutOptions::create_if_absent())
                .await
                .expect("seed the version-protected claim");

            let thief = owner_at(1);
            let observed = held(
                acquire(&store, &identity(), &thief, &cfg)
                    .await
                    .expect("acquire"),
            );
            assert!(observed.holder.is_none(), "{case}: no attributable holder");
            assert!(observed.version_protected, "{case}: version-protected");
            assert_eq!(observed.expiry_unix_ms, i64::MAX, "{case}: never expires");

            let refused = steal(&store, &observed, &thief, &cfg, far_past_ceiling)
                .await
                .expect("steal");
            assert_eq!(
                refused_reason(refused),
                StealRefused::NotExpired {
                    expiry_unix_ms: i64::MAX
                },
                "{case}: refused far past the lease ceiling"
            );
            let stored = store.get(&key, GetRange::Full).await.expect("claim read");
            assert_eq!(stored.data.as_ref(), bytes.as_slice(), "{case}: untouched");
        }
    }

    /// Two divergent input-set views of one bucket collide on ONE claim. This
    /// is the property that makes excluding `input_set_hash` from the work id
    /// load-bearing: if it were hashed in, these two would take two claims and
    /// both merge, which is the duplicate the module exists to prevent.
    #[tokio::test]
    async fn divergent_input_set_hashes_collide_on_one_claim() {
        let store = MemoryStore::new();
        let cfg = ClaimConfig::default();
        let mut a = owner_at(1);
        a.input_set_hash = vec![0xAA; 16];
        let mut b = owner_at(2);
        b.input_set_hash = vec![0xBB; 16];

        let (key_a, _, _) = acquired(acquire(&store, &identity(), &a, &cfg).await.expect("a"));
        let observed = held(acquire(&store, &identity(), &b, &cfg).await.expect("b"));

        assert_eq!(key_a, observed.key, "one key, whatever each node listed");
        assert_eq!(observed.holder_process_id(), Some(a.process_id));
    }

    /// Golden vector pinning the byte-level derivation the key layout doc
    /// freezes: 16 raw tenant-hash bytes, the one-byte signal prefix, shard
    /// and hour as little-endian u32, under the v1 domain tag. The proptest
    /// below proves stability and collision-freedom but survives a field
    /// reorder or an endianness flip; this exact hex does not.
    #[test]
    fn work_id_matches_the_frozen_golden_vector() {
        let id = WorkIdentity::new(
            TenantHash([
                0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd,
                0xee, 0xff,
            ]),
            Signal::Logs,
            3,
            491_000,
        );
        assert_eq!(
            id.work_id().hex(),
            "9dce3a3a7f3fbda97c47741ec90e0e09f91a4140bd6303967a8cfdcf3c816039",
            "the work-id derivation is frozen by docs/catalog-and-mvcc.md; a \
             field reorder, endianness flip, or domain-tag edit lands here"
        );
    }

    proptest::proptest! {
        /// The work id is a function of the four identity fields alone: stable
        /// across calls, and collision-free over the sampled identity domain.
        /// The key is derived from it, so a collision would silently merge two
        /// buckets' claims and let one starve the other.
        #[test]
        fn work_id_is_stable_and_collision_free(
            tenants in proptest::collection::vec("[a-z]{1,12}", 1..6),
            shards in proptest::collection::vec(0u32..64, 1..6),
            hours in proptest::collection::vec(0u32..1_000_000, 1..6),
        ) {
            let signals = [Signal::Metrics, Signal::Logs, Signal::Spans];
            let mut seen = std::collections::HashMap::new();
            for tenant in &tenants {
                let hash = TenantId::new(tenant).hash();
                for signal in signals {
                    for shard in &shards {
                        for hour in &hours {
                            let identity =
                                WorkIdentity::new(hash, signal, *shard, *hour);
                            let id = identity.work_id();
                            proptest::prop_assert_eq!(
                                id,
                                identity.work_id(),
                                "work_id must be stable across calls"
                            );
                            let previous = seen.insert(id, identity);
                            proptest::prop_assert!(
                                previous.is_none_or(|p| p == identity),
                                "work id collision between distinct identities"
                            );
                        }
                    }
                }
            }
        }
    }

    /// `now` of the claim listing fixture.
    const LIST_NOW_MS: i64 = 1_700_000_000_000;
    const ROOMY: ClaimListCaps = ClaimListCaps {
        max_list_pages: 100,
        max_gets: 100,
    };

    type CountedStore = InstrumentedStore<FaultStore<MemoryStore>>;

    /// Completed `[list, get, put, delete, head]` calls, one per LIST page.
    fn requests(store: &CountedStore) -> [u64; 5] {
        let snap = store.metrics().snapshot();
        [
            snap.op(StoreOp::List).calls,
            snap.op(StoreOp::Get).calls,
            snap.op(StoreOp::Put).calls,
            snap.op(StoreOp::Delete).calls,
            snap.op(StoreOp::Head).calls,
        ]
    }

    /// `n` in every byte, so keys sort by `n`.
    fn wid(n: u8) -> WorkId {
        WorkId([n; 32])
    }

    async fn seed_claim(store: &MemoryStore, key: &str, age_ms: i64, bytes: Vec<u8>) {
        store.set_clock_ms((LIST_NOW_MS - age_ms) as u64);
        store
            .put(key, bytes.into(), PutOptions::create_if_absent())
            .await
            .expect("seed claim");
        store.set_clock_ms(LIST_NOW_MS as u64);
    }

    fn payload(n: u8, state: ClaimState, lease_ns: i64) -> CompactionClaim {
        CompactionClaim {
            format_version: CLAIM_FORMAT_VERSION,
            owner_process_id: vec![n; 16],
            attempt_id: vec![n + 100; 16],
            input_set_hash: Vec::new(),
            state: state as i32,
            renewed_count: u32::from(n) * 10,
            lease_duration_ns: lease_ns,
            owner_clock_ns: 0,
        }
    }

    fn readable(n: u8, state: ClaimState, lease_ns: i64) -> ClaimPayload {
        ClaimPayload::Readable(ClaimHolder {
            process_id: Some(Uuid::from_bytes([n; 16])),
            attempt_id: Some(Uuid::from_bytes([n + 100; 16])),
            state,
            renewed_count: u32::from(n) * 10,
            lease_duration_ns: lease_ns,
            input_set_hash: Vec::new(),
            owner_clock_ns: 0,
        })
    }

    fn listed(
        n: u8,
        payload: ClaimPayload,
        age_ms: i64,
        lease_ms: Option<i64>,
        lease_expired: bool,
    ) -> ClaimEntry {
        ClaimEntry {
            work_id: wid(n),
            payload,
            last_modified_unix_ms: LIST_NOW_MS - age_ms,
            age_ms: Some(age_ms),
            lease_ms,
            lease_expired,
        }
    }

    const LEASE_NS: i64 = LEASE_MS * 1_000_000;

    /// In key order: a running claim inside its lease, one exactly at its end,
    /// a completed one, one past the 24 h cap, a malformed one, an empty one,
    /// one exactly at the 24 h cap whose declared lease is clamped to it, an
    /// oversize one, and one from a newer build. A key that names no work id
    /// sorts after them.
    async fn seed_claims(memory: &MemoryStore) {
        let encoded =
            |n, state, lease_ns| CompactionClaim::encode_to_vec(&payload(n, state, lease_ns));
        let newer = CompactionClaim {
            format_version: CLAIM_FORMAT_VERSION + 1,
            ..payload(9, ClaimState::Running, LEASE_NS)
        };
        for (n, age_ms, bytes) in [
            (1, LEASE_MS - 1, encoded(1, ClaimState::Running, LEASE_NS)),
            (2, LEASE_MS, encoded(2, ClaimState::Running, LEASE_NS)),
            (3, 1_000, encoded(3, ClaimState::Completed, LEASE_NS)),
            (
                4,
                MAX_OBSERVED_LEASE_MS + 1,
                encoded(4, ClaimState::Running, LEASE_NS),
            ),
            (5, 2_000, vec![0xFF; 9]),
            (6, 3_000, Vec::new()),
            (
                7,
                MAX_OBSERVED_LEASE_MS,
                encoded(7, ClaimState::Running, i64::MAX),
            ),
            (8, 4_000, vec![0; MAX_RECORD_BYTES as usize + 1]),
            (9, 5_000, newer.encode_to_vec()),
        ] {
            seed_claim(memory, &compaction_claim_key(&wid(n)), age_ms, bytes).await;
        }
        let foreign = format!("{COMPACTION_CLAIMS_PREFIX}not-a-work-id");
        seed_claim(memory, &foreign, 1_000, vec![1]).await;
    }

    fn all_entries() -> Vec<ClaimEntry> {
        let ceiling = Some(MAX_OBSERVED_LEASE_MS);
        let running = ClaimState::Running;
        vec![
            listed(
                1,
                readable(1, running, LEASE_NS),
                LEASE_MS - 1,
                Some(LEASE_MS),
                false,
            ),
            listed(
                2,
                readable(2, running, LEASE_NS),
                LEASE_MS,
                Some(LEASE_MS),
                true,
            ),
            listed(
                3,
                readable(3, ClaimState::Completed, LEASE_NS),
                1_000,
                Some(LEASE_MS),
                false,
            ),
            listed(5, ClaimPayload::Malformed, 2_000, ceiling, false),
            listed(6, ClaimPayload::VersionProtected, 3_000, None, false),
            listed(
                7,
                readable(7, running, i64::MAX),
                MAX_OBSERVED_LEASE_MS,
                ceiling,
                true,
            ),
            listed(8, ClaimPayload::Malformed, 4_000, ceiling, false),
            listed(9, ClaimPayload::VersionProtected, 5_000, None, false),
        ]
    }

    /// The fixture store, on which any GET of the claim past the 24 h cap fails.
    async fn claims_store(memory: MemoryStore) -> CountedStore {
        seed_claims(&memory).await;
        InstrumentedStore::new(FaultStore::new(
            memory,
            FaultPlan::empty().with_rule(
                Rule::new(Op::Get, ScriptedFault::Transient("a dead claim".into()))
                    .with_key_contains(wid(4).hex())
                    .with_occurrence(Occurrence::Always),
            ),
        ))
    }

    async fn list(store: &CountedStore, max_list_pages: usize, max_gets: usize) -> ClaimListing {
        let caps = ClaimListCaps {
            max_list_pages,
            max_gets,
        };
        list_claims(store, LIST_NOW_MS * 1_000_000, caps)
            .await
            .expect("list claims")
    }

    /// 10 keys: 9 claims, of which 1 is past the 24 h cap, and 1 foreign key.
    /// 8 GETs. At page size 2 that is 5 full pages plus the empty one the
    /// store offers after a full page = 6 LISTs.
    #[tokio::test]
    async fn claim_listing_reports_each_recent_claim_and_writes_nothing() {
        for (memory, pages) in [(MemoryStore::new(), 1), (MemoryStore::with_page_size(2), 6)] {
            let store = claims_store(memory).await;
            assert_eq!(
                list(&store, ROOMY.max_list_pages, ROOMY.max_gets).await,
                ClaimListing {
                    entries: all_entries(),
                    truncated: false,
                    not_fetched: 0,
                    list_incomplete: false,
                    past_lease_cap: 1,
                    foreign_keys: 1,
                    vanished: 0,
                }
            );
            assert_eq!(requests(&store), [pages, 8, 0, 0, 0]);
            assert_eq!(store.inner().fault_count(Op::Get, FaultKind::Transient), 0);
        }
    }

    /// The GET cap leaves 8 - 3 = 5 recent claims unread. A cap of exactly 8
    /// leaves none and is no truncation.
    #[tokio::test]
    async fn claim_listing_get_cap_truncates_with_the_exact_count() {
        let store = claims_store(MemoryStore::new()).await;
        let expected = |gets: usize| ClaimListing {
            entries: all_entries()[..gets].to_vec(),
            truncated: gets < 8,
            not_fetched: 8 - gets as u64,
            list_incomplete: false,
            past_lease_cap: 1,
            foreign_keys: 1,
            vanished: 0,
        };
        assert_eq!(list(&store, 100, 3).await, expected(3));
        assert_eq!(requests(&store), [1, 3, 0, 0, 0]);
        assert_eq!(list(&store, 100, 0).await, expected(0));
        assert_eq!(requests(&store), [2, 3, 0, 0, 0]);
        assert_eq!(list(&store, 100, 8).await, expected(8));
        assert_eq!(requests(&store), [3, 11, 0, 0, 0]);
    }

    /// Two pages of 2 show claims 1 to 4, of which 3 are recent. With a GET cap
    /// of 1 on top, 2 of those are left unread. The last page being the last
    /// allowed one is no truncation.
    #[tokio::test]
    async fn claim_listing_page_cap_truncates_with_the_exact_count_of_listed_claims() {
        let store = claims_store(MemoryStore::with_page_size(2)).await;
        let expected = |gets: usize| ClaimListing {
            entries: all_entries()[..gets].to_vec(),
            truncated: true,
            not_fetched: 3 - gets as u64,
            list_incomplete: true,
            past_lease_cap: 1,
            foreign_keys: 0,
            vanished: 0,
        };
        assert_eq!(list(&store, 2, 100).await, expected(3));
        assert_eq!(requests(&store), [2, 3, 0, 0, 0]);
        assert_eq!(list(&store, 2, 1).await, expected(1));
        assert_eq!(requests(&store), [4, 4, 0, 0, 0]);

        assert_eq!(
            list(&store, 0, 100).await,
            ClaimListing {
                truncated: true,
                list_incomplete: true,
                ..ClaimListing::default()
            }
        );
        assert_eq!(requests(&store), [4, 4, 0, 0, 0], "no page, no request");

        let whole = list(&store, 6, 100).await;
        assert!(!whole.truncated && !whole.list_incomplete);
        assert_eq!(whole.entries, all_entries());
    }

    /// A failed LIST or GET is an error; a claim gone by its GET is counted.
    #[tokio::test]
    async fn claim_listing_surfaces_store_faults_and_counts_vanished_claims() {
        for (op, fault, kind) in [
            (
                Op::List,
                ScriptedFault::Transient("a blip".into()),
                FaultKind::Transient,
            ),
            (
                Op::Get,
                ScriptedFault::Transient("a blip".into()),
                FaultKind::Transient,
            ),
            (
                Op::Get,
                ScriptedFault::NotFoundBlip,
                FaultKind::NotFoundBlip,
            ),
        ] {
            let memory = MemoryStore::new();
            seed_claims(&memory).await;
            let plan = FaultPlan::empty()
                .with_rule(Rule::new(op, fault).with_occurrence(Occurrence::Nth(1)));
            let store = FaultStore::new(memory, plan);
            let result = list_claims(&store, LIST_NOW_MS * 1_000_000, ROOMY).await;
            assert_eq!(store.fault_count(op, kind), 1);
            if kind == FaultKind::NotFoundBlip {
                let listing = result.expect("a vanished claim is no failure");
                assert_eq!(listing.vanished, 1);
                assert_eq!(listing.entries, all_entries()[1..]);
            } else {
                let err = result.expect_err("the fault surfaces");
                assert!(matches!(err, StoreError::Transient(_)), "{err:?}");
            }
        }
    }

    /// A store that reports no modification time gives a claim no age, and the
    /// claim is read rather than taken for old. A claim that declares no lease
    /// is judged by the default one.
    #[tokio::test]
    async fn a_listed_claim_without_a_time_or_a_lease_uses_the_defaults() {
        let store = MemoryStore::new();
        let key = compaction_claim_key(&wid(1));
        seed_claim(
            &store,
            &key,
            LIST_NOW_MS,
            payload(1, ClaimState::Running, 0).encode_to_vec(),
        )
        .await;
        let listing = list_claims(&store, LIST_NOW_MS * 1_000_000, ROOMY)
            .await
            .expect("list claims");
        assert_eq!(
            listing.entries,
            [ClaimEntry {
                work_id: wid(1),
                payload: readable(1, ClaimState::Running, 0),
                last_modified_unix_ms: 0,
                age_ms: None,
                lease_ms: Some(LEASE_MS),
                lease_expired: true,
            }]
        );
        assert_eq!(listing.past_lease_cap, 0);
    }

    proptest::proptest! {
        /// Arbitrary bytes, and a valid claim with one byte changed, each come
        /// back as one entry.
        #[test]
        fn claim_listing_gives_every_payload_one_typed_outcome(
            arbitrary in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..200),
            flip in proptest::prelude::any::<(proptest::sample::Index, u8)>(),
        ) {
            let mut flipped = payload(1, ClaimState::Running, LEASE_NS).encode_to_vec();
            let index = flip.0.index(flipped.len());
            flipped[index] ^= flip.1;
            for bytes in [arbitrary, flipped] {
                let store = MemoryStore::new();
                let key = compaction_claim_key(&wid(1));
                futures::executor::block_on(seed_claim(&store, &key, 1_000, bytes));
                let listing = futures::executor::block_on(list_claims(
                    &store,
                    LIST_NOW_MS * 1_000_000,
                    ROOMY,
                ))
                .expect("no store fault");
                proptest::prop_assert_eq!(listing.entries.len(), 1);
                proptest::prop_assert_eq!(listing.entries[0].work_id, wid(1));
            }
        }
    }
}
