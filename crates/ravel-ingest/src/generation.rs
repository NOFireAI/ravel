//! Router live switch for online resharding (ADR-0052 sections 2-3).
//!
//! Each ingest router owns a fixed shard-actor set built once at construction.
//! Resharding replaces that with a *generation-versioned* view: a tenant's
//! provisioning record ([`ravel_catalog`]) carries an append-only history of
//! `(generation, shard_count, activation_hour)` entries, and a record routed at
//! wall-clock hour `h` uses the count of the latest generation whose
//! `activation_hour <= h` (the pure rule [`ravel_catalog::active_shard_count`]).
//!
//! [`GenerationSwitch`] is the shared mechanism all three routers embed. It:
//!
//! - keeps one shard-actor set per distinct `shard_count` seen, keyed by count
//!   and shared across every tenant currently routing at that count (a set is
//!   constructed lazily via the router-supplied factory the first time a count
//!   becomes active, and old sets are never force-closed: they keep draining
//!   and flushing under their original shard indices, ADR-0052 section 2); and
//! - caches each tenant's decoded generation history plus the wall-clock time
//!   its view was last refreshed.
//!
//! **Refresh interval `C` and fail-closed staleness (ADR-0052 section 3).** A
//! router routes on a cached view only while it is younger than `C`
//! ([`DEFAULT_REFRESH_INTERVAL_NS`]). When the cache is older than `C` (or the
//! tenant has never been resolved from a persisted record), a write waits for a
//! re-read of the provisioning record ([`GenerationSwitch::route_write`]). When
//! that read has installed no view within [`STALE_VIEW_READ_WAIT`] of its start,
//! the write routes on the cached view only inside the grace window
//! ([`GenerationSwitch::try_grace_extend`]). Outside it the write waits for the
//! read to end, and if that installs no view (a store error, or a
//! corrupt/undecodable record whose true generation set is unknown) the router
//! **fails the write closed** with a typed error and a metrics-visible counter,
//! rather than route on an untrusted view. This is the load-bearing
//! safety property: the CLI computes a reshard's activation lead
//! `L >= ceil(C) + 1` hours, so a writer that keeps writing always refreshes and
//! observes a new generation within `C` — well before it activates — and a
//! writer that cannot reach the record stops rather than route past an
//! activation it may not have seen.
//!
//! Nothing here moves, rewrites, or re-keys existing data: a switch only
//! changes which shard-actor set *new* records route to (ADR-0052, "No data
//! movement anywhere").
//!
//! **The scan-set check at flush open (ADR-1642 scan-set amendment).** Each
//! shard actor holds a [`FlushScope`] onto its router's switch. Before a flush
//! pins ingest hour `h`, the actor asks [`GenerationSwitch::scan_check`]
//! whether its shard index is inside `ravel_catalog::scan_count(h)` for the
//! tenant, the read side's own rule, on the same cached view routing uses and
//! trusted only inside the grace-window horizon. Outside it, the rows are
//! handed back to the shard set of the tenant's current generation through
//! [`FlushScope::live_sender`]; on a view it cannot trust, the flush does not
//! open and the switch starts one background re-read of the record. A drain
//! waits for that re-read instead ([`reread_and_check`]), so one drain flushes
//! every buffer whose view the re-read confirms.
//!
//! The same check hands rows back when the hour is owned by a generation that
//! routes at another count (issue #2429): a flush writes only in hours its
//! routing generation can own, so every hour a pushdown split treats as one
//! generation's holds each key at that generation's index.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock, RwLock, Weak};
use std::time::Duration;

use prost::Message;
use ravel_catalog::{
    DEFAULT_SCAN_SLACK_HOURS, ShardGeneration, active_shard_count, current_floor, provisioning_key,
    read_floors_checked, read_generations_checked, scan_count, stable_generation_for_hour,
};
use ravel_object_store::instrument::StoreErrorClass;
use ravel_object_store::{GetRange, ObjectStoreBackend, StoreError};
use ravel_proto::sys::v1 as sysproto;
use ravel_types::{Signal, TenantHash};
use tokio::sync::{Notify, mpsc};
use tokio::time::Instant;

use crate::clock::Clock;
use crate::compat::{BucketCompat, CompatPublishRefusal, CompatSlot, PublishGrant};
use crate::format_floor::{BelowFormatFloor, FloorAdmission, FormatFamily, FormatFloorPolicy};
use crate::read_backoff::{ProvisioningReadCause, ProvisioningReadFailures, ReadBackoff};

/// Default router refresh interval `C` (ADR-0052 section 3, an open question
/// the ADR left to the implementing task). 60 seconds: frequent enough that a
/// reshard's minimum lead of `ceil(C) + 1 = 2` hours leaves a wide margin, and
/// cheap enough that re-reading one small provisioning record per active
/// (tenant, signal) at most once per `C` is negligible. A router whose cached
/// view for a tenant is older than this re-reads the record; what a write does
/// meanwhile is [`GenerationSwitch::route_write`]'s to say.
pub const DEFAULT_REFRESH_INTERVAL_NS: i64 = 60 * 1_000_000_000;

/// How long after a provisioning read STARTED a write on a stale view still
/// waits for it before it asks for the grace window (issue #5817). Measured
/// from the start of the read, not from the arrival of the write: a write that
/// joins a read already this old asks for the grace window at once. Tokio time,
/// not the injected clock: it bounds a real wait and stamps nothing.
pub(crate) const STALE_VIEW_READ_WAIT: Duration = Duration::from_millis(250);

/// Nanoseconds per unix hour, the unit `activation_hour` counts in.
const NS_PER_HOUR: i64 = 3_600_000_000_000;

/// Wall-clock hour bucket for a `now_ns` reading, clamped to `u32` (the width
/// `activation_hour` uses). A non-positive reading maps to hour 0.
fn hour_of(now_ns: i64) -> u32 {
    u32::try_from(now_ns.div_euclid(NS_PER_HOUR).max(0)).unwrap_or(u32::MAX)
}

/// Ceiling of `ns` in whole hours, mirroring the ADR-0052 section 3 lead-time
/// floor `L >= ceil(C) + 1`. Zero or negative maps to zero hours.
fn ceil_hours(ns: i64) -> u32 {
    if ns <= 0 {
        return 0;
    }
    u32::try_from((ns + NS_PER_HOUR - 1) / NS_PER_HOUR).unwrap_or(u32::MAX)
}

/// The ADR-0052 section 3 minimum reshard lead time `L >= ceil(C) + 1` for a
/// refresh interval `C`, in hours. The grace window reuses
/// this exact bound in reverse: a generation appended after a router's last
/// successful refresh cannot activate within `min_lead_hours(C)` hours of that
/// refresh, so a cached view stays provably authoritative for any wall-clock
/// hour strictly before that horizon, even once the view is older than `C`
/// itself. See [`GenerationSwitch::try_grace_extend`].
fn min_lead_hours(refresh_interval_ns: i64) -> u32 {
    ceil_hours(refresh_interval_ns) + 1
}

/// A tenant's cached view of its provisioning record's generation history, plus
/// when the router last refreshed it. `refreshed_at_ns` is what the staleness
/// guard compares against `C`.
///
/// `last_touched_ns` is a separate stamp used only by idle-tenant eviction
/// (ADR-0069 decision 2): it advances on every access (a cache-hit route as
/// well as a refresh), whereas `refreshed_at_ns` advances only on a refresh.
/// The two differ precisely for a tenant whose view stays fresh under `C` and
/// is hit repeatedly without a re-read: it is not idle, but its
/// `refreshed_at_ns` does not move. Eviction keys off last touch so such a
/// tenant is never evicted mid-use.
///
/// `format_floor` is the record's floor for this router's format family, the
/// floor a flush checks before it publishes (ADR-1746 decision 4). Floors are
/// only ever raised, so a refresh keeps the higher of the cached and the read
/// value, and a refresh that carries no floor reading keeps the cached one.
#[derive(Debug, Clone)]
struct TenantView {
    generations: Vec<ShardGeneration>,
    format_floor: Option<u32>,
    compat_epoch: Option<u64>,
    refreshed_at_ns: i64,
    last_touched_ns: i64,
}

/// What one read of a tenant's provisioning record gives the switch: the
/// generation history routing uses, the format floor for the router's
/// family (`None`: no floor recorded), and the record's `compat_epoch`
/// (`None`: no record).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ProvisioningView {
    pub(crate) generations: Vec<ShardGeneration>,
    pub(crate) format_floor: Option<u32>,
    pub(crate) compat_epoch: Option<u64>,
}

/// The format-floor check a flush makes at flush open (ADR-1746 decision 4),
/// on the record the switch cached for routing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FloorCheck {
    /// No floor, or the object is at or above it.
    Write,
    /// Below the floor, written under `--write-below-format-floor`; counted.
    WriteBelow(BelowFormatFloor),
    /// Below the floor and refused; counted.
    Refuse(BelowFormatFloor),
    /// The switch holds no view of the tenant's record to read a floor from.
    NoView,
}

/// The outcome of consulting the cache for a tenant's write ([`GenerationSwitch::route_cached`]).
pub enum Routed<H> {
    /// A cached view younger than `C` routed the write to this shard-actor set.
    Fresh(Arc<Vec<H>>),
    /// No cached view, or one older than `C`: the provisioning record has to be
    /// re-read. [`GenerationSwitch::route_write`] does that for a write.
    Stale,
}

/// Where [`GenerationSwitch::route_write`] sends one write.
pub(crate) enum WriteRoute<H> {
    /// A view younger than `C`, cached or just installed.
    View(Arc<Vec<H>>),
    /// The cached view, older than `C` and inside its grace window. The caller
    /// counts the write as grace-extended.
    Grace(Arc<Vec<H>>),
    /// No view this router can trust. The caller counts the refusal.
    Refused,
}

/// A provisioning-record read for the live switch could not be trusted, so the
/// flush must fail closed (ADR-0052 section 3): a store error, or a
/// corrupt/undecodable record whose true generation set is unknown. A genuine
/// absence is not an error — it resolves to the default (generation 0) view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GenerationLoadError {
    /// The GET of the record failed, with the store error's class
    /// (`corrupted`, `transient`, `timeout`, ...). `not_found` never appears:
    /// an absent record is the default view, not an error.
    Store(StoreErrorClass),
    /// The GET returned bytes that did not decode as a provisioning record, or
    /// whose generation or floor history failed its checked read.
    Decode,
}

impl GenerationLoadError {
    /// The `cause` label this failure counts under.
    pub fn cause(self) -> ProvisioningReadCause {
        match self {
            GenerationLoadError::Store(_) => ProvisioningReadCause::Store,
            GenerationLoadError::Decode => ProvisioningReadCause::Decode,
        }
    }
}

impl std::fmt::Display for GenerationLoadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            GenerationLoadError::Store(class) => {
                write!(f, "store GET failed ({})", class.name())
            }
            GenerationLoadError::Decode => {
                f.write_str("record did not decode or failed its checked read")
            }
        }
    }
}

/// What the scan-set check at flush open found (ADR-1642 scan-set amendment).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ScanCheck {
    /// The shard index is inside the scan set of the hour: write in place.
    InScanSet,
    /// Write nothing under this shard index and hand the rows back to the
    /// `target_count`-shard set, for `reason`.
    HandBack {
        scan_count: u32,
        target_count: u32,
        reason: HandBackReason,
    },
    /// No view this router can trust for the hour: do not open the flush.
    Unknown,
}

/// Why a flush hands its rows back instead of writing them (ADR-1642 scan-set
/// amendment).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandBackReason {
    /// The shard index is outside the scan set of the hour, after a decrease.
    /// The rows go to the count active at the flush-open reading.
    RetiredIndex,
    /// The index is inside the scan set, but the hour is owned alone by a
    /// generation that routes at another count (issue #2429). The rows go to
    /// the owner's count, so each lands at the index the owner routes it to.
    GenerationMismatch,
}

impl HandBackReason {
    /// The name of this reason in the hand-back WARN line, and the value of
    /// the `reason` label on `ravel_ingest_rerouted_flushes_total`.
    pub fn label(self) -> &'static str {
        match self {
            HandBackReason::RetiredIndex => "retired_index",
            HandBackReason::GenerationMismatch => "generation_mismatch",
        }
    }

    /// The `Abandoned` message a strict waiter on the handed-back buffer gets.
    pub(crate) fn abandoned_message(self) -> &'static str {
        match self {
            HandBackReason::RetiredIndex => SCAN_SET_HANDBACK_ABANDONED,
            HandBackReason::GenerationMismatch => GENERATION_HANDBACK_ABANDONED,
        }
    }
}

/// The `Abandoned` message for a [`HandBackReason::GenerationMismatch`]
/// hand-back, the counterpart of [`SCAN_SET_HANDBACK_ABANDONED`]. The waiter
/// is answered before the rows are sent, so a send that fails leaves them with
/// the source shard, which retries and may write them in place.
pub(crate) const GENERATION_HANDBACK_ABANDONED: &str = "strict ack withheld: the flush \
     would have written rows routed under one shard generation into an ingest hour another \
     generation owns; its rows are being handed to that generation's shards, and if those \
     cannot take them they stay with this shard, which may write them where they are";

/// The `Abandoned` message a strict waiter gets when its buffer is handed back
/// at flush open. The waiter is answered before the rows are sent, and they
/// are written either by a shard of the target generation or, if a send fails,
/// by this shard on a later attempt, so the outcome is unknown to this waiter
/// rather than failed.
pub(crate) const SCAN_SET_HANDBACK_ABANDONED: &str = "strict ack withheld: the flush would \
     have written under a shard index outside the read-side scan set of its ingest hour; \
     its rows are being handed to the tenant's current shard generation, and if those \
     shards cannot take them they stay with this shard for a later attempt";

/// The arrival bookkeeping of handed-back rows, carried so the receiving
/// buffer's age trigger and ingest bounds reflect when the rows really arrived
/// rather than when they were handed over.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct HandBackArrival {
    pub(crate) oldest_arrival_ns: Option<i64>,
    pub(crate) min_ingest_ts_ns: Option<i64>,
    pub(crate) max_ingest_ts_ns: Option<i64>,
}

impl HandBackArrival {
    /// Widen a receiving buffer's bookkeeping to cover these rows.
    pub(crate) fn fold_into(
        self,
        oldest_arrival_ns: &mut Option<i64>,
        min_ingest_ts_ns: &mut Option<i64>,
        max_ingest_ts_ns: &mut Option<i64>,
    ) {
        fn widen(slot: &mut Option<i64>, other: Option<i64>, pick: fn(i64, i64) -> i64) {
            *slot = match (*slot, other) {
                (Some(a), Some(b)) => Some(pick(a, b)),
                (a, b) => a.or(b),
            };
        }
        widen(oldest_arrival_ns, self.oldest_arrival_ns, i64::min);
        widen(min_ingest_ts_ns, self.min_ingest_ts_ns, i64::min);
        widen(max_ingest_ts_ns, self.max_ingest_ts_ns, i64::max);
    }
}

/// A router's shard handle as the hand-back path sees it.
pub(crate) trait LiveSender<M>: Send + Sync {
    /// The live actor's mailbox, or `None` when the actor is dead or its
    /// mailbox closed: a hand-back never sends to a dead shard.
    fn live_sender(&self) -> Option<mpsc::Sender<M>>;
}

/// A shard actor's handle on its router's generation state, consulted at
/// flush open (ADR-1642 scan-set amendment).
pub(crate) trait FlushScope<M>: Send + Sync {
    /// Whether shard `shard` may write the tenant's flush that is about to pin
    /// ingest hour `hour`. `now_ns` is the flush-open clock reading, which
    /// selects the generation a hand-back routes under.
    fn check(&self, tenant: TenantHash, shard: u32, hour: u32, now_ns: i64) -> ScanCheck;
    /// The live mailbox of shard `shard` in the `count`-shard set.
    fn live_sender(&self, count: u32, shard: u32) -> Option<mpsc::Sender<M>>;
    /// Whether a hand-back to the `count`-shard set may wait for room in the
    /// target's mailbox. Only a strictly smaller set than this actor's may be
    /// awaited, so the waits between sets form no cycle; a hand-back to any
    /// other set sends only if the mailbox has room now.
    fn may_wait_on(&self, count: u32) -> bool;
    /// Re-read the tenant's provisioning record, joining a read already in
    /// flight. Resolves `true` once a read succeeded and its view is installed.
    fn reread(&self, tenant: TenantHash) -> Reread;
    /// Start a background read of the tenant's provisioning record, or join
    /// the one in flight, without waiting for it, and return its issue time.
    /// `None` when no read is issued: inside the tenant's read backoff window,
    /// or with no switch or refresh source to read through.
    fn request_read(&self, tenant: TenantHash) -> Option<i64>;
    /// The issue time of the latest provisioning read of the tenant that
    /// failed, or `None` when none is remembered.
    fn failed_read_at(&self, tenant: TenantHash) -> Option<i64>;
    /// The issue time of the read behind the tenant's cached view, or `None`
    /// when no view is cached.
    fn view_refreshed_at(&self, tenant: TenantHash) -> Option<i64>;
    /// The format-floor check of a flush about to publish a `family` object at
    /// version `writing` for `tenant`, against the floor of the cached view
    /// (ADR-1746 decision 4). Counts a refusal or an overridden write.
    fn floor_check(&self, tenant: TenantHash, family: FormatFamily, writing: u32) -> FloorCheck;
    /// The version a `family` flush opened now is checked against the floor
    /// at: [`FormatFamily::writable_version_under`] the installed activation
    /// policy. The version is chosen again at permit grant.
    fn writing_version(&self, family: FormatFamily) -> u32;
    /// The version a flush of `tenant` granted its permit now publishes
    /// `family` at, or the activation policy's refusal (ADR-4233 decision 2).
    /// With no policy installed, the family's `CURRENT` version.
    fn compat_grant(
        &self,
        tenant: TenantHash,
        family: FormatFamily,
    ) -> Result<PublishGrant, CompatPublishRefusal>;
}

/// A hand-back send that did not deliver, with the message it returns.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct SendRefused<M> {
    pub(crate) msg: M,
    /// The mailbox is closed, so its actor will never take the message. A
    /// `false` here is a full mailbox on a send that may not wait.
    pub(crate) closed: bool,
}

/// Sends one hand-back message, awaiting room in the target's mailbox only
/// when `wait` is set ([`FlushScope::may_wait_on`]). A closed or, without
/// `wait`, full mailbox returns the message.
pub(crate) async fn send_hand_back<M>(
    tx: &mpsc::Sender<M>,
    msg: M,
    wait: bool,
) -> Result<(), SendRefused<M>> {
    if wait {
        tx.send(msg).await.map_err(|err| SendRefused {
            msg: err.0,
            closed: true,
        })
    } else {
        tx.try_send(msg).map_err(|err| match err {
            mpsc::error::TrySendError::Full(msg) => SendRefused { msg, closed: false },
            mpsc::error::TrySendError::Closed(msg) => SendRefused { msg, closed: true },
        })
    }
}

/// What a shard actor's hand-back did with a buffer `B`'s rows.
pub(crate) struct HandedBack<B> {
    /// Whether any target took rows.
    pub(crate) delivered: bool,
    /// The rows no target took, with their charges: the whole buffer when a
    /// target was not live at the check, or the rows of every send that
    /// failed on a closed or full mailbox.
    pub(crate) kept: Option<B>,
    /// Whether a target that left rows in `kept` is not live: not live at the
    /// check (dead, condemned, or its mailbox closed), or closed by the send.
    /// Such a target cannot take the rows on a later flush, which a full
    /// mailbox can.
    pub(crate) target_dead: bool,
}

/// Whether a buffer whose generation-mismatch hand-back already left rows
/// undelivered, at `mismatch_held_since_ns`, has been retried for the whole
/// flush deferral cap (`cap_ns`, [`crate::IngestConfig::flush_deferral_cap_ns`]),
/// counted from the earlier of that and its queued-flush deferral, the start
/// the shard's at-cap flag reads. The flush then writes the rows in place,
/// where readers find them, rather than keep them, and with them the
/// deferral that would keep the shard refusing writes, for as long as the
/// target's mailbox stays full. A target that is not live is not retried at
/// all ([`HandedBack::target_dead`]).
pub(crate) fn mismatch_retry_spent(
    mismatch_held_since_ns: Option<i64>,
    deferred_since_ns: Option<i64>,
    now_ns: i64,
    cap_ns: i64,
) -> bool {
    mismatch_held_since_ns.is_some_and(|held| {
        let since = deferred_since_ns.map_or(held, |deferred| deferred.min(held));
        crate::deferral::deferral_cap_reached(since, now_ns, cap_ns)
    })
}

/// A pending [`FlushScope::reread`].
pub(crate) type Reread = Pin<Box<dyn Future<Output = bool> + Send>>;

/// How many synchronous re-reads one drain makes for one tenant. The second
/// covers joining a read issued long enough ago that the view it installs is
/// already past its horizon.
const DRAIN_REREADS: usize = 2;

/// The scan-set check a drain applies after a flush found no view it can
/// trust: re-read the tenant's record, waiting at most `bound` on `clock` for
/// each read, and check again. Returns [`ScanCheck::Unknown`] only when a
/// re-read failed, timed out, or installed a view still past its horizon.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn reread_and_check<M>(
    scope: &dyn FlushScope<M>,
    clock: &dyn Clock,
    bound: Duration,
    tenant: TenantHash,
    shard: u32,
    hour: u32,
    now_ns: i64,
) -> ScanCheck {
    let mut verdict = ScanCheck::Unknown;
    for _ in 0..DRAIN_REREADS {
        let reread = scope.reread(tenant);
        let installed = tokio::select! {
            installed = reread => installed,
            () = clock.sleep(bound) => false,
        };
        if !installed {
            break;
        }
        verdict = scope.check(tenant, shard, hour, now_ns);
        if verdict != ScanCheck::Unknown {
            break;
        }
    }
    verdict
}

/// The `Abandoned` message a strict waiter gets when its buffer is dropped
/// because its flush was held on an untrusted view for `max_flush_lifetime`
/// and a provisioning read issued after the hold was spent failed, or
/// `max_flush_lifetime` more passed with no read confirming the view, or a
/// teardown drain did not confirm it (issue #4363). Nothing from the buffer is
/// written, so a retry stores one copy.
pub(crate) const STALE_VIEW_ABANDONED: &str = "flush dropped: the flush was held on an untrusted \
     view for max_flush_lifetime and a provisioning read issued after the hold was spent failed, \
     or max_flush_lifetime more passed with no read confirming the view, or a teardown drain did \
     not confirm it; the rows were not written";

/// A buffer's hold on a generation view the router cannot trust (issue
/// #4363). The hold starts at the first enforced flush open that finds no
/// trusted view, and restarts whenever the tenant's view is refreshed by a
/// read issued at or after its start, so `max_flush_lifetime` counts only
/// time with no successful read. Once that bound has passed the hold is
/// spent: the actor starts or joins a background provisioning read without
/// waiting for it and records the read's issue time. A read the backoff
/// window refuses is not issued, and is asked for again on a later trigger.
/// The buffer is dropped only once a read issued at or after that time has
/// failed, or one more `max_flush_lifetime` has passed since the hold was
/// spent with no read confirming the view.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct StaleViewHold {
    since_ns: Option<i64>,
    spent_at_ns: Option<i64>,
    read_issued_ns: Option<i64>,
}

impl StaleViewHold {
    /// Ends the hold: a flush open got a scan-set or hand-back verdict.
    pub(crate) fn clear(&mut self) {
        *self = Self::default();
    }

    /// The issue time of the read requested after the hold was spent, once
    /// one was issued.
    #[cfg(test)]
    pub(crate) fn read_issued_ns(&self) -> Option<i64> {
        self.read_issued_ns
    }

    /// Moves the hold for a flush attempt at `now_ns` whose scan-set check
    /// found no trusted view of `tenant`, requesting the read a spent hold
    /// needs, and returns where the hold stands. Never waits on the store.
    /// `enforced` is false on a teardown pass, which starts no hold.
    pub(crate) fn advance<M>(
        &mut self,
        scope: &dyn FlushScope<M>,
        tenant: TenantHash,
        now_ns: i64,
        bound: Duration,
        enforced: bool,
    ) -> HoldState {
        self.step(
            scope.view_refreshed_at(tenant),
            scope.failed_read_at(tenant),
            || scope.request_read(tenant),
            now_ns,
            bound,
            enforced,
        )
    }

    /// [`Self::advance`] over the scope's answers: the tenant view's refresh
    /// stamp, the issue time of its latest failed read, and the read request.
    fn step(
        &mut self,
        refreshed_at_ns: Option<i64>,
        failed_read_at_ns: Option<i64>,
        request_read: impl FnOnce() -> Option<i64>,
        now_ns: i64,
        bound: Duration,
        enforced: bool,
    ) -> HoldState {
        if self
            .since_ns
            .is_some_and(|since| refreshed_at_ns.is_some_and(|at| at >= since))
        {
            self.clear();
        }
        if enforced && self.since_ns.is_none() {
            self.since_ns = Some(now_ns);
        }
        let Some(since) = self.since_ns else {
            return HoldState::Inside;
        };
        let bound_ns = crate::config::duration_nanos_saturating(bound);
        if now_ns.saturating_sub(since) < bound_ns {
            return HoldState::Inside;
        }
        let spent_at = *self.spent_at_ns.get_or_insert(now_ns);
        if self
            .read_issued_ns
            .is_some_and(|issued| failed_read_at_ns.is_some_and(|failed| failed >= issued))
        {
            return HoldState::Drop;
        }
        if now_ns.saturating_sub(spent_at) >= bound_ns {
            return HoldState::Drop;
        }
        if self.read_issued_ns.is_none() {
            // A joined read issued before the hold was spent does not count:
            // the next trigger asks again once it has ended.
            self.read_issued_ns = request_read().filter(|&issued| issued >= spent_at);
        }
        HoldState::Spent
    }
}

/// Where a [`StaleViewHold`] stands after [`StaleViewHold::advance`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HoldState {
    /// No hold, or one held for less than `max_flush_lifetime`.
    Inside,
    /// Spent, with the read that would confirm the view requested or in
    /// flight: an enforced flush keeps the buffer.
    Spent,
    /// Spent, and a read issued after it was spent failed, or the deadline
    /// passed with no read confirming the view: the buffer is dropped.
    Drop,
}

impl HoldState {
    /// Whether the buffer is dropped. A teardown pass (`enforced` false)
    /// cannot keep a spent hold for a later read, since the actor is ending.
    pub(crate) fn drops(self, enforced: bool) -> bool {
        match self {
            HoldState::Inside => false,
            HoldState::Spent => !enforced,
            HoldState::Drop => true,
        }
    }
}

/// The per-tenant `compat_epoch` a switch caches from provisioning records,
/// in its own `Arc` so a shard's [`SwitchScope`] keeps reading it after the
/// router's switch is dropped. A teardown flush (ADR-1685 teardown bypass)
/// then still fences its bucket from the cached epoch instead of being refused
/// `no_bucket_view` and dropping acknowledged rows, which only a crash may
/// lose (docs/consistency-model.md). The switch mirrors every `compat_epoch`
/// it caches into this map, so it holds the same epochs the switch's own
/// [`BucketCompat`] answers from while the switch is alive.
#[derive(Clone, Default)]
pub(crate) struct BucketCompatCache(Arc<RwLock<HashMap<TenantHash, u64>>>);

impl BucketCompatCache {
    /// Raise `tenant`'s cached epoch to `compat_epoch` (monotone). `None` is a
    /// read that carried no record; it caches nothing, so a never-cached
    /// tenant stays absent, as the switch's own view does.
    fn raise(&self, tenant: TenantHash, compat_epoch: Option<u64>) {
        let Some(epoch) = compat_epoch else {
            return;
        };
        let mut map = self.0.write().unwrap_or_else(|p| p.into_inner());
        let slot = map.entry(tenant).or_insert(0);
        *slot = (*slot).max(epoch);
    }

    /// Drop `tenant`'s cached epoch when its switch view is evicted as idle, so
    /// the cache tracks the switch's own per-tenant memory.
    fn forget(&self, tenant: &TenantHash) {
        self.0
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .remove(tenant);
    }
}

impl BucketCompat for BucketCompatCache {
    fn bucket_compat_epoch(&self, tenant: TenantHash) -> Option<u64> {
        self.0
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(&tenant)
            .copied()
    }

    fn note_compat_fence(&self, tenant: TenantHash, compat_epoch: u64) {
        self.raise(tenant, Some(compat_epoch));
    }
}

/// The production [`FlushScope`] of one shard-actor set: a weak reference to
/// the router's switch, so an actor never keeps its router's shard sets (and
/// with them every actor's mailbox) alive after the router is dropped, and the
/// shard count of the set, which is what identifies the generation that routed
/// its rows. `compat` is the switch's own activation-policy slot, held here
/// too so a flush still applies the policy after its router is dropped.
/// `bucket` is the switch's per-tenant compat-epoch cache, held by `Arc` for
/// the same reason: a teardown flush after the switch is dropped still finds
/// its bucket's epoch here and fences, rather than being refused
/// `no_bucket_view`.
pub(crate) struct SwitchScope<H> {
    switch: Weak<GenerationSwitch<H>>,
    count: u32,
    compat: CompatSlot,
    bucket: BucketCompatCache,
}

impl<H> SwitchScope<H> {
    pub(crate) fn new(
        switch: Weak<GenerationSwitch<H>>,
        count: u32,
        compat: CompatSlot,
        bucket: BucketCompatCache,
    ) -> Self {
        SwitchScope {
            switch,
            count,
            compat,
            bucket,
        }
    }
}

impl<H, M> FlushScope<M> for SwitchScope<H>
where
    H: LiveSender<M> + 'static,
    M: Send + 'static,
{
    fn check(&self, tenant: TenantHash, shard: u32, hour: u32, now_ns: i64) -> ScanCheck {
        match self.switch.upgrade() {
            Some(switch) => switch.scan_check(tenant, self.count, shard, hour, now_ns),
            None => ScanCheck::Unknown,
        }
    }

    fn live_sender(&self, count: u32, shard: u32) -> Option<mpsc::Sender<M>> {
        let switch = self.switch.upgrade()?;
        let set = switch.set_for_count(count);
        set.get(shard as usize)?.live_sender()
    }

    fn may_wait_on(&self, count: u32) -> bool {
        count < self.count
    }

    fn reread(&self, tenant: TenantHash) -> Reread {
        match self.switch.upgrade() {
            Some(switch) => switch.reread(tenant),
            None => Box::pin(std::future::ready(false)),
        }
    }

    fn request_read(&self, tenant: TenantHash) -> Option<i64> {
        self.switch.upgrade()?.request_read(tenant)
    }

    fn failed_read_at(&self, tenant: TenantHash) -> Option<i64> {
        self.switch.upgrade()?.failed_read_at(tenant)
    }

    fn view_refreshed_at(&self, tenant: TenantHash) -> Option<i64> {
        self.switch.upgrade()?.view_refreshed_at(tenant)
    }

    fn floor_check(&self, tenant: TenantHash, family: FormatFamily, writing: u32) -> FloorCheck {
        match self.switch.upgrade() {
            Some(switch) => switch.floor_check(tenant, family, writing),
            None => FloorCheck::NoView,
        }
    }

    fn writing_version(&self, family: FormatFamily) -> u32 {
        family.writable_version_under(self.compat.get().as_deref())
    }

    fn compat_grant(
        &self,
        tenant: TenantHash,
        family: FormatFamily,
    ) -> Result<PublishGrant, CompatPublishRefusal> {
        // The live switch is the bucket view while it exists, so a fence
        // updates its routing cache too; once it is dropped (a teardown flush),
        // the switch's own compat-epoch cache, cloned into this scope, answers
        // and takes the fence, so the flush still publishes instead of being
        // refused `no_bucket_view` and losing acknowledged rows.
        let bucket: Arc<dyn BucketCompat> = match self.switch.upgrade() {
            Some(switch) => switch,
            None => Arc::new(self.bucket.clone()),
        };
        PublishGrant::at_grant(self.compat.installed(), family, tenant, Some(bucket))
    }
}

/// A [`FlushScope`] that finds every flush inside the scan set, for unit tests
/// that drive one actor with no router behind it.
#[cfg(test)]
pub(crate) struct AlwaysInScope;

#[cfg(test)]
impl<M> FlushScope<M> for AlwaysInScope {
    fn check(&self, _tenant: TenantHash, _shard: u32, _hour: u32, _now_ns: i64) -> ScanCheck {
        ScanCheck::InScanSet
    }

    fn live_sender(&self, _count: u32, _shard: u32) -> Option<mpsc::Sender<M>> {
        None
    }

    fn may_wait_on(&self, _count: u32) -> bool {
        true
    }

    fn reread(&self, _tenant: TenantHash) -> Reread {
        Box::pin(std::future::ready(true))
    }

    fn request_read(&self, _tenant: TenantHash) -> Option<i64> {
        None
    }

    fn failed_read_at(&self, _tenant: TenantHash) -> Option<i64> {
        None
    }

    fn view_refreshed_at(&self, _tenant: TenantHash) -> Option<i64> {
        None
    }

    fn floor_check(&self, _tenant: TenantHash, _family: FormatFamily, _writing: u32) -> FloorCheck {
        FloorCheck::Write
    }

    fn writing_version(&self, family: FormatFamily) -> u32 {
        family.writable_version()
    }

    fn compat_grant(
        &self,
        _tenant: TenantHash,
        family: FormatFamily,
    ) -> Result<PublishGrant, CompatPublishRefusal> {
        Ok(PublishGrant::unmanaged(family))
    }
}

/// Collects the message of every WARN event, and the fields of every ERROR
/// event, on the thread that installed it, until the guard [`WarnCapture::install`] returns is dropped. A shard actor
/// a `#[tokio::test]` spawns runs on the test's own thread, so its WARNs land
/// in that test's capture.
///
/// The layer behind it is the process-wide default, installed once, and not
/// a thread-scoped `set_default`: a callsite another test thread registers
/// while a scoped default is being registered can cache an interest that
/// leaves the scoped subscriber out, and the capture then sees nothing.
/// Because that layer marks every other level's callsites never, it is safe only
/// while no other unit test in this crate's `src` installs a subscriber.
#[cfg(test)]
#[derive(Clone, Default)]
pub(crate) struct WarnCapture {
    messages: Arc<Mutex<Vec<String>>>,
    errors: Arc<Mutex<Vec<String>>>,
}

#[cfg(test)]
thread_local! {
    static THREAD_CAPTURE: std::cell::RefCell<Option<WarnCapture>> =
        const { std::cell::RefCell::new(None) };
}

/// Hands each WARN and ERROR event to the capture installed on its thread, if any.
#[cfg(test)]
struct ThreadWarnLayer;

#[cfg(test)]
impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for ThreadWarnLayer {
    fn register_callsite(
        &self,
        metadata: &'static tracing::Metadata<'static>,
    ) -> tracing::subscriber::Interest {
        if matches!(
            *metadata.level(),
            tracing::Level::WARN | tracing::Level::ERROR
        ) {
            tracing::subscriber::Interest::always()
        } else {
            tracing::subscriber::Interest::never()
        }
    }

    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let level = *event.metadata().level();
        if level != tracing::Level::WARN && level != tracing::Level::ERROR {
            return;
        }
        THREAD_CAPTURE.with(|slot| {
            if let Some(capture) = slot.borrow().as_ref() {
                if level == tracing::Level::ERROR {
                    let mut visitor = FieldsVisitor::default();
                    event.record(&mut visitor);
                    capture
                        .errors
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .push(visitor.0);
                    return;
                }
                let mut visitor = MessageVisitor::default();
                event.record(&mut visitor);
                capture
                    .messages
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .push(visitor.0);
            }
        });
    }
}

#[cfg(test)]
#[derive(Default)]
struct MessageVisitor(String);

#[cfg(test)]
impl tracing::field::Visit for MessageVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        }
    }
}

/// Every field of an event as `name=value;`, in the event's order.
#[cfg(test)]
#[derive(Default)]
struct FieldsVisitor(String);

#[cfg(test)]
impl tracing::field::Visit for FieldsVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        use std::fmt::Write as _;
        let _ = write!(self.0, "{}={value:?};", field.name());
    }
}

/// Removes this thread's capture when dropped.
#[cfg(test)]
pub(crate) struct WarnCaptureGuard;

#[cfg(test)]
impl Drop for WarnCaptureGuard {
    fn drop(&mut self) {
        THREAD_CAPTURE.with(|slot| slot.borrow_mut().take());
    }
}

#[cfg(test)]
impl WarnCapture {
    /// Captures this thread's WARN and ERROR events until the guard drops.
    pub(crate) fn install(&self) -> WarnCaptureGuard {
        use tracing_subscriber::layer::SubscriberExt;
        static GLOBAL: std::sync::Once = std::sync::Once::new();
        GLOBAL.call_once(|| {
            // Err only when another global subscriber is already set, which
            // this test binary never does; the capture would then see nothing
            // and the caller's count assertion fails.
            let _ = tracing::subscriber::set_global_default(
                tracing_subscriber::registry().with(ThreadWarnLayer),
            );
        });
        THREAD_CAPTURE.with(|slot| *slot.borrow_mut() = Some(self.clone()));
        WarnCaptureGuard
    }

    /// Captured ERROR events containing `needle`, each as `name=value;`
    /// fields.
    pub(crate) fn errors(&self, needle: &str) -> Vec<String> {
        self.errors
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .filter(|line| line.contains(needle))
            .cloned()
            .collect()
    }

    /// Captured messages containing `needle`.
    pub(crate) fn count(&self, needle: &str) -> usize {
        self.messages
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .filter(|m| m.contains(needle))
            .count()
    }
}

/// A [`FlushScope`] whose verdict and hand-back target a unit test sets, so a
/// test can hand an actor a closed or absent target and read what it sends.
#[cfg(test)]
pub(crate) struct ScriptedScope<M> {
    verdict: Mutex<ScanCheck>,
    target: Mutex<Option<mpsc::Sender<M>>>,
    /// One target per shard index, used in place of `target` when non-empty.
    split: Mutex<Vec<mpsc::Sender<M>>>,
    wait: Mutex<bool>,
    floor: Mutex<FloorCheck>,
    /// The version a flush is checked against the floor at when it opens, in
    /// place of the family's own.
    open_version: Mutex<Option<u32>>,
    refreshed_at_ns: Mutex<Option<i64>>,
    /// Per-tenant verdicts, used in place of `verdict` for a tenant listed.
    tenant_verdicts: Mutex<HashMap<TenantHash, ScanCheck>>,
    /// What every later provisioning read does.
    read: Mutex<ScriptedRead>,
    /// The issue time of the latest failed read.
    failed_read_at_ns: Mutex<Option<i64>>,
    /// The issue time of the read a [`ScriptedRead::Hangs`] script holds in
    /// flight, which later requests join.
    hanging_since_ns: Mutex<Option<i64>>,
    /// The clock a read's issue time is taken from; reads at 0 until set.
    clock: Mutex<Option<Arc<dyn Clock>>>,
    rereads: Mutex<usize>,
    reads: Mutex<usize>,
}

/// What a [`ScriptedScope`]'s provisioning reads do.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ScriptedRead {
    /// Every read is issued and fails at once.
    Fails,
    /// Every read is issued, succeeds at once, and installs this verdict for
    /// the tenant, stamped with its issue time.
    Installs(ScanCheck),
    /// A read is issued and never resolves; later requests join it.
    Hangs,
    /// Every request falls inside a read backoff window: nothing is issued.
    BackedOff,
}

#[cfg(test)]
impl<M> ScriptedScope<M> {
    pub(crate) fn new(verdict: ScanCheck, target: Option<mpsc::Sender<M>>) -> Arc<Self> {
        Arc::new(ScriptedScope {
            verdict: Mutex::new(verdict),
            target: Mutex::new(target),
            split: Mutex::new(Vec::new()),
            wait: Mutex::new(true),
            floor: Mutex::new(FloorCheck::Write),
            open_version: Mutex::new(None),
            refreshed_at_ns: Mutex::new(None),
            tenant_verdicts: Mutex::new(HashMap::new()),
            read: Mutex::new(ScriptedRead::Fails),
            failed_read_at_ns: Mutex::new(None),
            hanging_since_ns: Mutex::new(None),
            clock: Mutex::new(None),
            rereads: Mutex::new(0),
            reads: Mutex::new(0),
        })
    }

    /// Clears every per-tenant verdict.
    pub(crate) fn set(&self, verdict: ScanCheck, target: Option<mpsc::Sender<M>>) {
        self.tenant_verdicts
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clear();
        *self.verdict.lock().unwrap_or_else(|p| p.into_inner()) = verdict;
        *self.target.lock().unwrap_or_else(|p| p.into_inner()) = target;
        self.split.lock().unwrap_or_else(|p| p.into_inner()).clear();
    }

    /// [`Self::set`] with target shard `i` of every set handed `targets[i]`,
    /// so one hand-back can deliver to one target and fail on another.
    pub(crate) fn set_split(&self, verdict: ScanCheck, targets: Vec<mpsc::Sender<M>>) {
        self.set(verdict, None);
        *self.split.lock().unwrap_or_else(|p| p.into_inner()) = targets;
    }

    /// Whether a hand-back may wait for room in the target's mailbox, as
    /// for a strictly smaller set; `false` scripts a larger one.
    pub(crate) fn set_wait(&self, wait: bool) {
        *self.wait.lock().unwrap_or_else(|p| p.into_inner()) = wait;
    }

    /// The format-floor verdict every flush gets; [`FloorCheck::Write`] until
    /// set. A [`FloorCheck::Refuse`] lets through a version at or above its
    /// floor.
    pub(crate) fn set_floor(&self, floor: FloorCheck) {
        *self.floor.lock().unwrap_or_else(|p| p.into_inner()) = floor;
    }

    /// The version a flush opens at. The grant still publishes at the family's
    /// own, so the floor is checked again there.
    pub(crate) fn set_open_version(&self, version: u32) {
        *self.open_version.lock().unwrap_or_else(|p| p.into_inner()) = Some(version);
    }

    /// The refresh stamp of the tenant view, as a successful read installed
    /// it; `None` (no view) until set.
    pub(crate) fn set_refreshed_at(&self, refreshed_at_ns: Option<i64>) {
        *self
            .refreshed_at_ns
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = refreshed_at_ns;
    }

    /// `tenant`'s verdict, in place of the one [`Self::set`] gives every
    /// tenant.
    pub(crate) fn set_tenant_verdict(&self, tenant: TenantHash, verdict: ScanCheck) {
        self.tenant_verdicts
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(tenant, verdict);
    }

    /// What every later read does; [`ScriptedRead::Fails`] until set.
    pub(crate) fn set_read(&self, read: ScriptedRead) {
        *self.read.lock().unwrap_or_else(|p| p.into_inner()) = read;
    }

    /// The clock reads are issued at.
    pub(crate) fn set_clock(&self, clock: Arc<dyn Clock>) {
        *self.clock.lock().unwrap_or_else(|p| p.into_inner()) = Some(clock);
    }

    /// How many drain re-reads were asked for.
    pub(crate) fn rereads(&self) -> usize {
        *self.rereads.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// How many background reads [`FlushScope::request_read`] issued, not
    /// counting requests that joined a hanging read or were backed off.
    pub(crate) fn reads(&self) -> usize {
        *self.reads.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn now_ns(&self) -> i64 {
        self.clock
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .map_or(0, |clock| clock.now_ns())
    }

    /// Issues one read of `tenant` at the scope's clock, as the script says:
    /// `None` when nothing is issued, else the read's issue time and whether
    /// it has resolved. `counted` adds it to [`Self::reads`].
    fn issue_read(&self, tenant: TenantHash, counted: bool) -> Option<(i64, bool)> {
        let now_ns = self.now_ns();
        let read = *self.read.lock().unwrap_or_else(|p| p.into_inner());
        match read {
            ScriptedRead::BackedOff => return None,
            ScriptedRead::Hangs => {
                let mut hanging = self
                    .hanging_since_ns
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                if let Some(since) = *hanging {
                    return Some((since, false));
                }
                *hanging = Some(now_ns);
            }
            ScriptedRead::Fails => {
                *self
                    .failed_read_at_ns
                    .lock()
                    .unwrap_or_else(|p| p.into_inner()) = Some(now_ns);
            }
            ScriptedRead::Installs(verdict) => {
                self.set_tenant_verdict(tenant, verdict);
                self.set_refreshed_at(Some(now_ns));
            }
        }
        if counted {
            *self.reads.lock().unwrap_or_else(|p| p.into_inner()) += 1;
        }
        Some((now_ns, read != ScriptedRead::Hangs))
    }
}

#[cfg(test)]
impl<M: Send + 'static> FlushScope<M> for ScriptedScope<M> {
    fn check(&self, tenant: TenantHash, _shard: u32, _hour: u32, _now_ns: i64) -> ScanCheck {
        if let Some(verdict) = self
            .tenant_verdicts
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&tenant)
        {
            return *verdict;
        }
        *self.verdict.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Every shard of every set is this one target, or its split target,
    /// returned even when its mailbox is closed: a target that closes after
    /// the liveness check.
    fn live_sender(&self, _count: u32, shard: u32) -> Option<mpsc::Sender<M>> {
        let split = self.split.lock().unwrap_or_else(|p| p.into_inner());
        if !split.is_empty() {
            return split.get(shard as usize).cloned();
        }
        self.target
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    fn may_wait_on(&self, _count: u32) -> bool {
        *self.wait.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Joins the script's read: a hanging read never resolves.
    fn reread(&self, tenant: TenantHash) -> Reread {
        *self.rereads.lock().unwrap_or_else(|p| p.into_inner()) += 1;
        match self.issue_read(tenant, false) {
            Some((_, false)) => Box::pin(std::future::pending()),
            _ => {
                let installed = matches!(
                    *self.read.lock().unwrap_or_else(|p| p.into_inner()),
                    ScriptedRead::Installs(_)
                );
                Box::pin(std::future::ready(installed))
            }
        }
    }

    fn request_read(&self, tenant: TenantHash) -> Option<i64> {
        self.issue_read(tenant, true)
            .map(|(issued_ns, _)| issued_ns)
    }

    fn failed_read_at(&self, _tenant: TenantHash) -> Option<i64> {
        *self
            .failed_read_at_ns
            .lock()
            .unwrap_or_else(|p| p.into_inner())
    }

    fn view_refreshed_at(&self, _tenant: TenantHash) -> Option<i64> {
        *self
            .refreshed_at_ns
            .lock()
            .unwrap_or_else(|p| p.into_inner())
    }

    fn floor_check(&self, _tenant: TenantHash, _family: FormatFamily, writing: u32) -> FloorCheck {
        match *self.floor.lock().unwrap_or_else(|p| p.into_inner()) {
            FloorCheck::Refuse(refused) if writing >= refused.floor => FloorCheck::Write,
            floor => floor,
        }
    }

    fn writing_version(&self, family: FormatFamily) -> u32 {
        self.open_version
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .unwrap_or_else(|| family.writable_version())
    }

    fn compat_grant(
        &self,
        _tenant: TenantHash,
        family: FormatFamily,
    ) -> Result<PublishGrant, CompatPublishRefusal> {
        Ok(PublishGrant::unmanaged(family))
    }
}

/// How a provisioning read ended, and the writes and flushes waiting for that.
///
/// A `Notify`, not a `watch` channel: `notify_waiters` wakes in the order the
/// waiters arrived, while `watch` spreads them over randomly chosen lists, so a
/// tenant's concurrent writes would reach the shards in a random order.
#[derive(Default)]
struct ReadEnd {
    /// `true` once the read's view is installed, `false` when it failed or its
    /// task died.
    installed: OnceLock<bool>,
    ended: Notify,
}

impl ReadEnd {
    /// Record how the read ended and wake every waiter. The first call decides.
    fn finish(&self, installed: bool) {
        if self.installed.set(installed).is_ok() {
            self.ended.notify_waiters();
        }
    }

    async fn installed(&self) -> bool {
        loop {
            // Created before the check, so a read that ends in between is seen.
            let ended = self.ended.notified();
            if let Some(installed) = self.installed.get() {
                return *installed;
            }
            ended.await;
        }
    }
}

/// Held by a read's task: dropping it ends the read as not installed, if the
/// task has not ended it before.
struct ReadTask(Arc<ReadEnd>);

impl Drop for ReadTask {
    fn drop(&mut self) {
        self.0.finish(false);
    }
}

/// A provisioning read in flight for one tenant. The read runs in its own task,
/// so dropping every clone of this does not cancel it.
#[derive(Clone)]
struct InFlightRead {
    /// The issue time, which stamps the view the read installs.
    issued_ns: i64,
    /// When the read started, on tokio's clock.
    started: Instant,
    end: Arc<ReadEnd>,
}

impl InFlightRead {
    /// Wait for the read to end: `true` once its view is installed.
    async fn installed(&self) -> bool {
        self.end.installed().await
    }

    /// Wait for the read to end, at most until `bound` after it started:
    /// `false` if it is still running then. Returns at once when the read is
    /// already that old.
    async fn ended_within(&self, bound: Duration) -> bool {
        self.started.elapsed() < bound
            && tokio::time::timeout_at(self.started + bound, self.installed())
                .await
                .is_ok()
    }

    /// The read has ended. A read that ends normally leaves
    /// [`Inner::refreshing`] first, so one still listed there that reads `true`
    /// had its task die (a panic, or its runtime shut down).
    fn is_dead(&self) -> bool {
        self.end.installed.get().is_some()
    }
}

/// What asking the switch for a background re-read of a tenant's record did.
enum RefreshStart {
    /// A read is in flight.
    InFlight(InFlightRead),
    /// The tenant's read backoff window has not passed: nothing was issued.
    BackedOff,
}

/// Where the switch re-reads a tenant's provisioning record, for a write on a
/// stale view and for a flush that finds no view it can trust.
struct RefreshSource {
    store: Arc<dyn ObjectStoreBackend>,
    signal: Signal,
    clock: Arc<dyn Clock>,
}

/// The last ingest hour a view refreshed at `refreshed_at_ns` is trusted for,
/// exclusive: the grace-window horizon [`GenerationSwitch::try_grace_extend`]
/// routes inside. A generation appended after the refresh cannot shrink the
/// scan set of any hour before it (ADR-1642 scan-set amendment).
fn trust_horizon(refreshed_at_ns: i64, refresh_interval_ns: i64) -> u32 {
    hour_of(refreshed_at_ns).saturating_add(min_lead_hours(refresh_interval_ns))
}

struct Inner<H> {
    /// The count a tenant with no persisted record routes at: the process's
    /// configured `shard_count`, which is generation 0's count for every tenant
    /// (the provisioning record's scalar, ADR-0050 section 5).
    default_count: u32,
    /// One shard-actor set per distinct active `shard_count`, shared across
    /// tenants at that count. Never removed: an old generation's actors drain
    /// and flush on their own (ADR-0052 section 2).
    sets: HashMap<u32, Arc<Vec<H>>>,
    /// Per-tenant cached generation history and last-refresh time.
    views: HashMap<TenantHash, TenantView>,
    /// Tenants with a provisioning read in flight, whichever path asked for it:
    /// a write on a stale view, a flush at its open, or a drain. The others
    /// join it, so writes and flush ticks against a stalled store start one
    /// read, not one each.
    refreshing: HashMap<TenantHash, InFlightRead>,
    /// The issue time of each tenant's latest failed provisioning read, from
    /// any path, which a spent stale-view hold compares with the read it
    /// requested ([`StaleViewHold`]). Swept with idle eviction.
    failed_reads: HashMap<TenantHash, i64>,
    /// Tenants whose last provisioning read failed, and when the next read is
    /// allowed (issue #3653). Holds an entry only while the last read failed:
    /// a successful read removes it, and so does idle eviction once the last
    /// failure is older than the idle threshold.
    read_backoff: ReadBackoff<TenantHash>,
}

/// The generation-versioned shard-actor topology of one router (ADR-0052
/// sections 2-3). Generic over the router's shard-handle type `H` so the
/// metrics, log, and span routers share one implementation.
pub struct GenerationSwitch<H> {
    inner: Mutex<Inner<H>>,
    /// Builds a fresh shard-actor set of the given size. Called once per
    /// distinct active count. Each call mints a fresh writer identity inside
    /// the router, so two sets never collide on a commit key for the same shard
    /// index.
    factory: Box<dyn Fn(u32) -> Vec<H> + Send + Sync>,
    /// The refresh interval `C`: a write that finds a cached tenant view older
    /// than this has the record re-read.
    refresh_interval_ns: i64,
    /// See [`Self::with_grace_lead`]. 0 unless a router sets it.
    grace_lead_ns: i64,
    /// Where the switch re-reads a tenant's record. `None` only for a switch
    /// built without one (unit tests): it issues no read, so a stale view
    /// routes on grace or not at all until [`Self::refresh`] replaces it.
    refresh_source: Option<RefreshSource>,
    /// What a flush below a tenant's format floor does (ADR-1746 decisions 4
    /// and 5). Set once at startup by the router's `with_format_floor_policy`.
    floor_policy: RwLock<FormatFloorPolicy>,
    /// The `sys/compat` activation policy every flush of this router's shards
    /// applies (ADR-4233), shared with each shard's [`SwitchScope`]. Empty
    /// unless the router's `with_compat_policy` installed one.
    compat: CompatSlot,
    /// The per-tenant compat-epoch cache (ADR-4233 decision 4), shared by `Arc`
    /// with each shard's [`SwitchScope`]. The switch mirrors every
    /// `compat_epoch` it caches into it, so a teardown flush after the switch
    /// is dropped still fences from the cached epoch.
    bucket_cache: BucketCompatCache,
    /// Failed provisioning reads by cause, shared with the router's metrics.
    read_failures: Arc<ProvisioningReadFailures>,
}

impl<H> GenerationSwitch<H> {
    /// Build a switch whose default (generation 0) set has `default_count`
    /// shards, constructed eagerly via `factory` so a never-resharded tenant
    /// routes with no lazy construction on its first write.
    pub fn new(
        default_count: u32,
        refresh_interval_ns: i64,
        factory: impl Fn(u32) -> Vec<H> + Send + Sync + 'static,
    ) -> Self {
        let mut sets = HashMap::new();
        sets.insert(default_count, Arc::new(factory(default_count)));
        GenerationSwitch {
            inner: Mutex::new(Inner {
                default_count,
                sets,
                views: HashMap::new(),
                refreshing: HashMap::new(),
                failed_reads: HashMap::new(),
                read_backoff: ReadBackoff::new(),
            }),
            factory: Box::new(factory),
            refresh_interval_ns,
            grace_lead_ns: 0,
            refresh_source: None,
            floor_policy: RwLock::new(FormatFloorPolicy::default()),
            compat: CompatSlot::default(),
            bucket_cache: BucketCompatCache::default(),
            read_failures: Arc::new(ProvisioningReadFailures::default()),
        }
    }

    /// Count failed provisioning reads into `counters`, the router metrics'
    /// own, rather than a private set nothing reports.
    #[must_use]
    pub(crate) fn with_read_failures(mut self, counters: Arc<ProvisioningReadFailures>) -> Self {
        self.read_failures = counters;
        self
    }

    /// Arm, double, or keep `tenant`'s read backoff after a failed read issued
    /// at `now_ns`, count it, and log it. Called once per failed read: a tenant
    /// has one read in flight at a time and none is issued inside a window, so
    /// the line repeats at most once per window.
    fn note_read_failure(
        &self,
        inner: &mut Inner<H>,
        signal: Signal,
        tenant: TenantHash,
        err: GenerationLoadError,
        now_ns: i64,
    ) {
        let delay_ns = inner.read_backoff.record_failure(tenant, now_ns);
        let failed_at = inner.failed_reads.entry(tenant).or_insert(now_ns);
        *failed_at = (*failed_at).max(now_ns);
        self.read_failures.record(err.cause());
        tracing::error!(
            tenant_hash = %tenant.to_hex(),
            signal = ?signal,
            cause = %err,
            retry_in_ms = delay_ns / 1_000_000,
            "provisioning record read failed: writes for this tenant and signal are refused \
             (or routed on the cached view while it is inside its grace window) until the \
             record reads back; the next read is not issued before the retry delay"
        );
    }

    /// The read backoff entry of `tenant`, for tests.
    #[cfg(test)]
    pub(crate) fn read_backoff_entry(
        &self,
        tenant: TenantHash,
    ) -> Option<crate::read_backoff::ReadBackoffEntry> {
        self.lock().read_backoff.entry(&tenant)
    }

    /// Share `slot` as this switch's activation-policy slot: the router hands
    /// the same slot to every [`SwitchScope`] it builds.
    #[must_use]
    pub(crate) fn with_compat_slot(mut self, slot: CompatSlot) -> Self {
        self.compat = slot;
        self
    }

    /// Share `cache` as this switch's per-tenant compat-epoch cache: the
    /// router hands the same cache to every [`SwitchScope`] it builds, so a
    /// teardown flush reaches the cached epoch after the switch is dropped.
    #[must_use]
    pub(crate) fn with_bucket_cache(mut self, cache: BucketCompatCache) -> Self {
        self.bucket_cache = cache;
        self
    }

    /// How long after routing a buffered row's flush may open:
    /// [`crate::IngestConfig::flush_trigger_age_bound_ns`] for the router's
    /// shards. [`Self::try_grace_extend`] routes only rows whose flush opens
    /// inside the horizon by then (issue #4363).
    #[must_use]
    pub(crate) fn with_grace_lead(mut self, lead_ns: i64) -> Self {
        self.grace_lead_ns = lead_ns.max(0);
        self
    }

    /// Install (or with `None` remove) the activation policy every flush of
    /// this router's shards applies, existing actors included, with the
    /// router's `max_flush_lifetime` admission checks against the record.
    pub(crate) fn set_compat_policy(
        &self,
        policy: Option<Arc<crate::compat::IngestCompatPolicy>>,
        max_flush_lifetime: std::time::Duration,
    ) {
        self.compat.set(policy, max_flush_lifetime);
    }

    /// The activation-policy check of a write at admission, before anything
    /// is buffered (ADR-4233 decision 2): refuses a write whose flush the
    /// policy would refuse at grant now, a stale view included. Passes with
    /// no policy installed.
    pub(crate) fn admit_compat(
        &self,
        tenant: TenantHash,
        family: FormatFamily,
    ) -> Result<(), CompatPublishRefusal> {
        let Some(installed) = self.compat.installed() else {
            return Ok(());
        };
        installed.policy.admit(
            family,
            self.cached_compat_epoch(tenant),
            installed.max_flush_lifetime,
        )
    }

    /// The `rseg` version the installed activation policy answers for a write
    /// of delta points now, or why it names none; `None` with no policy
    /// installed.
    pub(crate) fn compat_delta_version(
        &self,
        tenant: TenantHash,
    ) -> Option<Result<u16, CompatPublishRefusal>> {
        let policy = self.compat.get()?;
        Some(
            policy
                .delta_version(self.cached_compat_epoch(tenant))
                .map_err(|refusal| CompatPublishRefusal::Policy {
                    family: FormatFamily::Rseg,
                    refusal,
                }),
        )
    }

    /// Whether an activation policy is installed.
    pub(crate) fn has_compat_policy(&self) -> bool {
        self.compat.installed().is_some()
    }

    /// The version a `family` write admitted now is checked against the
    /// floor at: [`FormatFamily::writable_version_under`] the installed
    /// activation policy, the writer's `CURRENT` with none.
    pub(crate) fn writing_version(&self, family: FormatFamily) -> u32 {
        family.writable_version_under(self.compat.get().as_deref())
    }

    /// The `compat_epoch` of `tenant`'s cached provisioning record, whatever
    /// its age; `None` when no view, or a view of no record, is cached.
    fn cached_compat_epoch(&self, tenant: TenantHash) -> Option<u64> {
        self.lock().views.get(&tenant).and_then(|v| v.compat_epoch)
    }

    /// Replace the format-floor policy every flush of this router's shards
    /// checks with, existing actors included.
    pub(crate) fn set_floor_policy(&self, policy: FormatFloorPolicy) {
        *self
            .floor_policy
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = policy;
    }

    /// The format-floor check of a flush (ADR-1746 decision 4): the floor of
    /// `tenant`'s cached view, whatever its age, against `writing`. A view
    /// past its refresh horizon still answers: floors are only raised, so its
    /// floor is at most the record's. [`FloorCheck::NoView`] when no view is
    /// cached; the caller does not open the flush on it outside a teardown.
    pub(crate) fn floor_check(
        &self,
        tenant: TenantHash,
        family: FormatFamily,
        writing: u32,
    ) -> FloorCheck {
        let floor = match self.lock().views.get(&tenant) {
            Some(view) => view.format_floor,
            None => return FloorCheck::NoView,
        };
        let policy = self
            .floor_policy
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        match policy.admit(family, floor, writing) {
            Ok(FloorAdmission::AtOrAboveFloor) => FloorCheck::Write,
            Ok(FloorAdmission::BelowFloorOverridden(below)) => FloorCheck::WriteBelow(below),
            Err(refused) => FloorCheck::Refuse(refused),
        }
    }

    /// The format-floor check of a write at admission (ADR-1746 decision 4),
    /// before anything is buffered: refuses, and counts, a write whose
    /// `family` object at version `writing` would sit below the floor of
    /// `tenant`'s cached view. Reads only the cached view. Admits when the
    /// override is on (the flush counts the overridden write) and when no view
    /// is cached (the flush-open check then decides).
    pub(crate) fn admit_floor(
        &self,
        tenant: TenantHash,
        family: FormatFamily,
        writing: u32,
    ) -> Result<(), BelowFormatFloor> {
        let floor = match self.lock().views.get(&tenant) {
            Some(view) => view.format_floor,
            None => return Ok(()),
        };
        let policy = self
            .floor_policy
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        if policy.write_below_floor() {
            return Ok(());
        }
        policy.admit(family, floor, writing).map(|_| ())
    }

    /// Give the switch the store, signal and clock it re-reads a tenant's
    /// provisioning record with: for a write on a stale view, and for a flush
    /// that finds no view it can trust at its open (ADR-1642 scan-set
    /// amendment).
    #[must_use]
    pub(crate) fn with_refresh_source(
        mut self,
        store: Arc<dyn ObjectStoreBackend>,
        signal: Signal,
        clock: Arc<dyn Clock>,
    ) -> Self {
        self.refresh_source = Some(RefreshSource {
            store,
            signal,
            clock,
        });
        self
    }

    /// The refresh interval `C` this switch enforces.
    pub fn refresh_interval_ns(&self) -> i64 {
        self.refresh_interval_ns
    }

    /// Lock the inner state, recovering the guard if a prior holder panicked.
    /// The inner state is plain maps with no cross-field invariant a panic mid
    /// update could half-break, so recovering the poisoned guard is safe and
    /// keeps routing available rather than propagating a panic (no `expect` on a
    /// production path).
    fn lock(&self) -> std::sync::MutexGuard<'_, Inner<H>> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The default (generation 0) shard count, used to resolve a tenant with no
    /// persisted provisioning record.
    pub fn default_count(&self) -> u32 {
        let inner = self.lock();
        inner.default_count
    }

    /// Route a write against the tenant's cached view. Returns [`Routed::Fresh`]
    /// with the active shard-actor set when a view younger than `C` exists, and
    /// [`Routed::Stale`] when the cached view is older than `C`, or when the
    /// tenant has never been resolved from a persisted record, and must be
    /// (re-)read before routing.
    ///
    /// A never-seen tenant cannot be assumed to be at generation 0: the ADR-0052
    /// section 3 safety argument ("a reshard's lead time `L >= ceil(C) + 1`
    /// means every *live* writer refreshes and observes a new generation before
    /// it activates") only covers a process that was already routing before the
    /// append happened. A process that starts after the append — the common
    /// case for the first write this process ever sees for a tenant — has never
    /// read the record and has no basis for assuming generation 0 is still
    /// active; a prior process could have appended and activated a new
    /// generation before this one even started. So a first-touch tenant must go
    /// through the same real store read as a stale one, not a synthesized
    /// default view.
    pub fn route_cached(&self, tenant: TenantHash, now_ns: i64) -> Routed<H> {
        let mut inner = self.lock();
        // Stamp last-touch on a cache hit so idle-tenant eviction (ADR-0069
        // decision 2) never reaps a view that is still routing writes, even one
        // whose `refreshed_at_ns` has not moved since its last re-read. `get_mut`
        // so the stamp is recorded; the borrow ends before `ensure_set`.
        let count = match inner.views.get_mut(&tenant) {
            Some(view)
                if now_ns.saturating_sub(view.refreshed_at_ns) <= self.refresh_interval_ns =>
            {
                view.last_touched_ns = now_ns;
                active_shard_count(&view.generations, hour_of(now_ns))
            }
            Some(_) | None => return Routed::Stale,
        };
        Routed::Fresh(self.ensure_set(&mut inner, count))
    }

    /// The shard count [`Self::route_cached`] would route `tenant` at `now_ns`
    /// to, or `None` where it would return [`Routed::Stale`], read without
    /// side effects: the view's last-touch stamp is not moved and no
    /// shard-actor set is built (test
    /// `peek_count_neither_stamps_nor_builds_a_set`). A caller that splits a
    /// write by shard before submitting it reads the count here; the router
    /// checks it again at submit.
    pub fn peek_count(&self, tenant: TenantHash, now_ns: i64) -> Option<u32> {
        let inner = self.lock();
        let view = inner.views.get(&tenant)?;
        (now_ns.saturating_sub(view.refreshed_at_ns) <= self.refresh_interval_ns)
            .then(|| active_shard_count(&view.generations, hour_of(now_ns)))
    }

    /// Bounded degraded-safe fallback (ADR-0052 sections 2-3):
    /// called by [`GenerationSwitch::route_write`] when
    /// [`GenerationSwitch::route_cached`] returned [`Routed::Stale`] and the
    /// provisioning re-read failed, is backed off, or is still running
    /// [`STALE_VIEW_READ_WAIT`] after it started, so it can
    /// continue routing on the last-known-good view instead of failing every
    /// flush closed for as long as the store stays slow or unreachable — but
    /// only inside a bounded grace window where doing so is still provably
    /// correct, never as a general staleness override.
    ///
    /// Safety predicate: continue-on-stale is safe only when the cached
    /// generation's validity horizon has not been crossed AND no pending
    /// generation change is knowable. Concretely, this returns a set only when
    /// `hour_of(now_ns) < hour_of(view.refreshed_at_ns) + min_lead_hours(C)`.
    /// The ADR's own lead-time floor `L >= ceil(C) + 1` guarantees a generation
    /// appended after `refreshed_at_ns` cannot activate before
    /// `hour_of(refreshed_at_ns) + min_lead_hours(C)`; while `now_ns` maps to an
    /// hour strictly before that horizon, no unseen append could have already
    /// activated, so `active_shard_count` computed against the *cached* history
    /// is exactly what a fresh read would also return — the cached view is not
    /// approximated, it is proven current. A genuine, already-visible future
    /// generation already in the cached history is not a risk either way, since
    /// `active_shard_count` accounts for it regardless of staleness; the only
    /// risk this predicate rules out is an append this router has never seen.
    /// The argument reads only the refresh stamp and the clock, so it holds
    /// whether the missing read failed or has not answered yet.
    /// Once the horizon is crossed an unseen append becomes possible and this
    /// returns `None`: the write then waits for a read still in flight, and is
    /// refused if no read installs a view — correctness beats availability once
    /// the bound cannot be proven.
    ///
    /// Returns `None` for a tenant never resolved from a real read (no cached
    /// view exists to extend) and once the horizon above is crossed. This
    /// method only decides, it does not record: the router counts the write
    /// under the grace-extended metric or the ordinary stale-flush metric, by
    /// the [`WriteRoute`] it gets.
    ///
    /// The horizon is tested at `now_ns` plus the switch's grace lead, not at
    /// `now_ns`: a row routed here is acknowledged in buffered mode before its
    /// flush opens, and a flush that opens past the horizon finds no trusted
    /// view at its scan-set check and is held, and dropped if no provisioning
    /// read succeeds within the bounded stale-view hold. A row is refused
    /// when its undeferred flush trigger would open past the horizon, before
    /// it is buffered. A buffer held below the idle byte floor or whose flush
    /// is deferred can still open past the horizon and is then held under the
    /// same bound (consistency model, case nine).
    pub fn try_grace_extend(&self, tenant: TenantHash, now_ns: i64) -> Option<Arc<Vec<H>>> {
        let mut inner = self.lock();
        let refreshed_at_ns = inner.views.get(&tenant)?.refreshed_at_ns;
        let flush_opens_by_ns = now_ns.saturating_add(self.grace_lead_ns);
        if hour_of(flush_opens_by_ns) >= trust_horizon(refreshed_at_ns, self.refresh_interval_ns)
            && !ravel_invariant::inv_mutant!("resharding/no-writer-fence")
        {
            ravel_invariant::inv_reachable!(
                "resharding: a writer past the lead horizon was fenced",
                std::collections::BTreeMap::from([
                    ("tenant", tenant.to_hex()),
                    ("now_ns", now_ns.to_string()),
                    ("refreshed_at_ns", refreshed_at_ns.to_string()),
                ])
            );
            return None;
        }
        let count = {
            let view = inner.views.get_mut(&tenant)?;
            view.last_touched_ns = now_ns;
            active_shard_count(&view.generations, hour_of(now_ns))
        };
        // This property is the fence's complement: it is judged from the
        // refresh stamp and route time the fence above used, so passing the
        // fence makes it true, and only the no-writer-fence mutant makes it
        // false. It carries that mutant's target and its reachable sites; no
        // evidence independent of the fence exists inside this function. Its
        // form is the model's StaleWriterFailsClosed, which has no grace lead.
        ravel_invariant::inv_always!(
            u64::from(hour_of(now_ns))
                < u64::from(hour_of(refreshed_at_ns))
                    + u64::from(min_lead_hours(self.refresh_interval_ns)),
            "resharding: grace routing continues only within the lead horizon of the last refresh; past it the writer stops",
            std::collections::BTreeMap::from([
                ("tenant", tenant.to_hex()),
                ("now_ns", now_ns.to_string()),
                ("refreshed_at_ns", refreshed_at_ns.to_string()),
                ("count", count.to_string()),
            ])
        );
        ravel_invariant::inv_reachable!(
            "resharding: a stale writer routed on a grace-extended view",
            std::collections::BTreeMap::from([("tenant", tenant.to_hex())])
        );
        Some(self.ensure_set(&mut inner, count))
    }

    /// Install a generation history for a tenant, stamp the refresh time to
    /// `now_ns` (unless a view refreshed later is cached, which keeps its history
    /// and stamp), and return the active shard-actor set. An empty history is
    /// ignored (the caller passes the normalized, never-empty history
    /// [`ravel_catalog::read_generations`] returns) and falls back to the
    /// default view.
    ///
    /// A history carries no format floor (ADR-1746 decision 4). A tenant with
    /// a cached view keeps its cached floor; a tenant with none gets a fresh
    /// view with NO floor, which routes and admits writes without re-reading
    /// the record until the refresh interval passes. So this is a test seam,
    /// not a production path: the switch's own re-read installs the floor with
    /// the generations (`install_if_newer`), and nothing in the shipped
    /// server calls this.
    pub fn refresh(
        &self,
        tenant: TenantHash,
        generations: Vec<ShardGeneration>,
        now_ns: i64,
    ) -> Arc<Vec<H>> {
        let mut inner = self.lock();
        let (format_floor, compat_epoch) =
            inner.views.get(&tenant).map_or((None, None), |cached| {
                (cached.format_floor, cached.compat_epoch)
            });
        // A read issued after `now_ns` may have installed first; its view and
        // stamp are the newer ones, as in `install_if_newer`.
        let newer = inner
            .views
            .get(&tenant)
            .filter(|cached| cached.refreshed_at_ns > now_ns)
            .map(|cached| (cached.generations.clone(), cached.refreshed_at_ns));
        let (generations, refreshed_at_ns) = match newer {
            Some(newer) => newer,
            None => (generations, now_ns),
        };
        let generations = if generations.is_empty() {
            vec![ShardGeneration {
                generation: 0,
                shard_count: inner.default_count,
                activation_hour: 0,
                appended_unix_ns: 0,
            }]
        } else {
            generations
        };
        let count = active_shard_count(&generations, hour_of(now_ns));
        let set = self.ensure_set(&mut inner, count);
        inner.views.insert(
            tenant,
            TenantView {
                generations,
                format_floor,
                compat_epoch,
                refreshed_at_ns,
                last_touched_ns: refreshed_at_ns.max(now_ns),
            },
        );
        self.bucket_cache.raise(tenant, compat_epoch);
        set
    }

    /// Evict every cached tenant view last touched before `now_ns - ttl_ns`
    /// (ADR-0069 decision 2, idle-tenant state eviction). Returns the number of
    /// views dropped.
    ///
    /// Only the per-tenant `views` map is swept: the `sets` map holds one
    /// shard-actor set per distinct active `shard_count`, shared across every
    /// tenant at that count and drained on its own (ADR-0052 section 2), so it
    /// is topology, not per-tenant idle state, and is never touched here.
    ///
    /// Evicting a view is safe because it is re-derivable: the next
    /// [`GenerationSwitch::route_cached`] for that tenant returns
    /// [`Routed::Stale`] exactly as a first-touch tenant does, so the router
    /// re-reads the provisioning record and refreshes before routing. The cost
    /// is one provisioning-record read on the tenant's next write, bounded and
    /// rare (ADR-0069 consequences).
    ///
    /// `ttl_ns` is the injected idle threshold and `now_ns` the injected clock
    /// reading; this type never reads a clock (the caller's sweep loop supplies
    /// both), so eviction is deterministic under test.
    pub fn evict_idle(&self, now_ns: i64, ttl_ns: i64) -> usize {
        let mut inner = self.lock();
        let mut evicted = Vec::new();
        inner.views.retain(|tenant, view| {
            let keep = now_ns.saturating_sub(view.last_touched_ns) <= ttl_ns;
            if !keep {
                evicted.push(*tenant);
            }
            keep
        });
        inner.read_backoff.evict_idle(now_ns, ttl_ns);
        inner
            .failed_reads
            .retain(|_, failed_at| now_ns.saturating_sub(*failed_at) <= ttl_ns);
        drop(inner);
        for tenant in &evicted {
            self.bucket_cache.forget(tenant);
        }
        evicted.len()
    }

    /// Every live shard-actor set, for the router's `flush_all`/`shutdown`
    /// fan-out. Includes retiring generations so their buffers flush too.
    pub fn all_sets(&self) -> Vec<Arc<Vec<H>>> {
        let inner = self.lock();
        inner.sets.values().cloned().collect()
    }

    /// The largest live shard-actor set whose count is not in `drained`, for a
    /// shutdown that drains one set at a time. A retired-index hand-back
    /// always goes to a strictly smaller set, which is drained after the
    /// source; a generation-mismatch hand-back to a larger set reaches one
    /// that is draining or drained, whose closed mailbox refuses it and leaves
    /// the rows with the source. A hand-back may construct its target set
    /// mid-drain, so the caller asks again after each set rather than draining
    /// a list taken once: every set is drained, and none before a larger one.
    pub(crate) fn largest_undrained_set(&self, drained: &[u32]) -> Option<(u32, Arc<Vec<H>>)> {
        let inner = self.lock();
        inner
            .sets
            .iter()
            .filter(|(count, _)| !drained.contains(count))
            .max_by_key(|(count, _)| **count)
            .map(|(count, set)| (*count, Arc::clone(set)))
    }

    /// The shard-actor set for `count`, constructed if no tenant has routed at
    /// that count yet.
    pub(crate) fn set_for_count(&self, count: u32) -> Arc<Vec<H>> {
        let mut inner = self.lock();
        self.ensure_set(&mut inner, count)
    }

    /// Get or lazily construct the shard-actor set for `count`.
    fn ensure_set(&self, inner: &mut Inner<H>, count: u32) -> Arc<Vec<H>> {
        if let Some(set) = inner.sets.get(&count) {
            return Arc::clone(set);
        }
        let set = Arc::new((self.factory)(count));
        inner.sets.insert(count, Arc::clone(&set));
        set
    }
}

impl<H: Send + Sync> BucketCompat for GenerationSwitch<H> {
    fn bucket_compat_epoch(&self, tenant: TenantHash) -> Option<u64> {
        self.cached_compat_epoch(tenant)
    }

    fn note_compat_fence(&self, tenant: TenantHash, compat_epoch: u64) {
        if let Some(view) = self.lock().views.get_mut(&tenant) {
            view.compat_epoch = view.compat_epoch.max(Some(compat_epoch));
        }
        self.bucket_cache.raise(tenant, Some(compat_epoch));
    }
}

impl<H: Send + Sync + 'static> GenerationSwitch<H> {
    /// The scan-set check at flush open (ADR-1642 scan-set amendment): whether
    /// shard `shard` of the `count`-shard set may write a flush of `tenant`
    /// that is about to pin ingest hour `hour`, by the read side's own rules,
    /// `ravel_catalog::scan_count` and `ravel_catalog::stable_generation_for_hour`
    /// with [`DEFAULT_SCAN_SLACK_HOURS`].
    ///
    /// The cached view is trusted for `hour` only before [`trust_horizon`], the
    /// grace-window horizon routing uses, so a view younger than `C` always
    /// qualifies. A tenant with no view, or one past its horizon, is
    /// [`ScanCheck::Unknown`]: the caller does not open the flush, and this
    /// starts one background re-read of the tenant's record. An index outside
    /// the scan set is [`ScanCheck::HandBack`] to the count active at
    /// `now_ns`, which is never above `scan_count(hour)` because the latest
    /// generation activated by `now_ns` stays in the scan set of every later
    /// hour until `S` hours past its successor; a view that claimed otherwise
    /// is treated as untrusted rather than handed a loop.
    ///
    /// An index inside the scan set is still handed back, with
    /// [`HandBackReason::GenerationMismatch`], when one generation owns `hour`
    /// alone and routes at a count other than `count` (issue #2429): written
    /// in place, its rows would sit at indices the owner does not route them
    /// to, in an hour a pushdown split treats as the owner's. The rows go to
    /// the owner's set, whose own check passes them. The generation that
    /// routed the rows is identified by `count`, since the sets are keyed by
    /// count and two generations with one count route every row alike. An
    /// hour no single generation owns, the overlap after an activation, writes
    /// in place as the scan set allows.
    pub(crate) fn scan_check(
        self: &Arc<Self>,
        tenant: TenantHash,
        count: u32,
        shard: u32,
        hour: u32,
        now_ns: i64,
    ) -> ScanCheck {
        let verdict = {
            let inner = self.lock();
            match inner.views.get(&tenant) {
                Some(view)
                    if hour < trust_horizon(view.refreshed_at_ns, self.refresh_interval_ns) =>
                {
                    let scan = scan_count(&view.generations, hour, DEFAULT_SCAN_SLACK_HOURS);
                    let active = active_shard_count(&view.generations, hour_of(now_ns));
                    if shard < scan {
                        // `Err` for an owner the view does not list. The owner
                        // is read from this same list, so that cannot happen;
                        // it fails closed like an untrusted view rather than
                        // write.
                        let owner = match stable_generation_for_hour(
                            &view.generations,
                            hour,
                            DEFAULT_SCAN_SLACK_HOURS,
                        ) {
                            None => Ok(None),
                            Some(owner) => view
                                .generations
                                .iter()
                                .find(|g| g.generation == owner)
                                .map(|owner| Some(owner.shard_count))
                                .ok_or(()),
                        };
                        match owner {
                            Ok(Some(owner)) if owner != count => ScanCheck::HandBack {
                                scan_count: scan,
                                target_count: owner,
                                reason: HandBackReason::GenerationMismatch,
                            },
                            Ok(_) => ScanCheck::InScanSet,
                            Err(()) => ScanCheck::Unknown,
                        }
                    } else if active <= shard {
                        ScanCheck::HandBack {
                            scan_count: scan,
                            target_count: active,
                            reason: HandBackReason::RetiredIndex,
                        }
                    } else {
                        ScanCheck::Unknown
                    }
                }
                Some(_) | None => ScanCheck::Unknown,
            }
        };
        if verdict == ScanCheck::Unknown {
            self.request_refresh(tenant);
        }
        verdict
    }

    /// Route one write of `tenant` that arrived at `now_ns` (ADR-0052 section
    /// 3 and its read-wait amendment). In order:
    ///
    /// 1. A cached view younger than `C` routes it.
    /// 2. Otherwise it joins the tenant's provisioning read in flight, or
    ///    starts one, and waits for it at most until [`STALE_VIEW_READ_WAIT`]
    ///    after the read started. A view installed by then routes it.
    /// 3. If the read failed, is backed off, or is still running at that bound,
    ///    [`Self::try_grace_extend`] decides.
    /// 4. If that refuses and the read is still running, it waits for the read
    ///    to end, with no bound of its own, and then routes on the cached view
    ///    if that is younger than `C`, or inside its grace window, and is
    ///    refused otherwise. It does not start a second read.
    ///
    /// After a wait the view is judged at `now_ns` plus the time that passed on
    /// the switch's clock, so a view that aged past `C` or its horizon meanwhile
    /// is not trusted. Dropping the future leaves the read running for the
    /// other writes. A switch with no refresh source skips step 2: it has no
    /// read to wait for, so grace decides at once.
    pub(crate) async fn route_write(
        self: &Arc<Self>,
        tenant: TenantHash,
        now_ns: i64,
    ) -> WriteRoute<H> {
        if let Routed::Fresh(set) = self.route_cached(tenant, now_ns) {
            return WriteRoute::View(set);
        }
        let Some(source) = self.refresh_source.as_ref() else {
            return self.grace_or_refuse(tenant, now_ns);
        };
        let RefreshStart::InFlight(read) = self.start_refresh_at(source, tenant, now_ns) else {
            return self.grace_or_refuse(tenant, now_ns);
        };
        let waited_from_ns = source.clock.now_ns();
        let judged_at = || {
            let waited_ns = source.clock.now_ns().saturating_sub(waited_from_ns);
            now_ns.saturating_add(waited_ns.max(0))
        };
        if !read.ended_within(STALE_VIEW_READ_WAIT).await {
            if let Some(set) = self.try_grace_extend(tenant, judged_at()) {
                return WriteRoute::Grace(set);
            }
            read.installed().await;
        }
        let now_ns = judged_at();
        match self.route_cached(tenant, now_ns) {
            Routed::Fresh(set) => WriteRoute::View(set),
            Routed::Stale => self.grace_or_refuse(tenant, now_ns),
        }
    }

    fn grace_or_refuse(&self, tenant: TenantHash, now_ns: i64) -> WriteRoute<H> {
        self.try_grace_extend(tenant, now_ns)
            .map_or(WriteRoute::Refused, WriteRoute::Grace)
    }

    /// Start one background re-read of `tenant`'s provisioning record unless
    /// one is already in flight.
    fn request_refresh(self: &Arc<Self>, tenant: TenantHash) {
        let _ = self.start_refresh(tenant);
    }

    /// Re-read `tenant`'s provisioning record, joining a read already in
    /// flight, and resolve `true` once a read succeeded and its view is
    /// installed. A switch with no refresh source resolves `false`.
    pub(crate) fn reread(self: &Arc<Self>, tenant: TenantHash) -> Reread {
        let Some(RefreshStart::InFlight(read)) = self.start_refresh(tenant) else {
            return Box::pin(std::future::ready(false));
        };
        Box::pin(async move { read.installed().await })
    }

    /// Start a background re-read of `tenant`'s record, or join the one in
    /// flight, without waiting, and return its issue time. `None` inside the
    /// tenant's read backoff window or with no refresh source.
    pub(crate) fn request_read(self: &Arc<Self>, tenant: TenantHash) -> Option<i64> {
        match self.start_refresh(tenant)? {
            RefreshStart::InFlight(read) => Some(read.issued_ns),
            RefreshStart::BackedOff => None,
        }
    }

    /// The issue time of `tenant`'s latest failed provisioning read.
    pub(crate) fn failed_read_at(&self, tenant: TenantHash) -> Option<i64> {
        self.lock().failed_reads.get(&tenant).copied()
    }

    /// The issue time of the read behind `tenant`'s cached view, or `None`
    /// when none is cached.
    pub(crate) fn view_refreshed_at(&self, tenant: TenantHash) -> Option<i64> {
        self.lock()
            .views
            .get(&tenant)
            .map(|view| view.refreshed_at_ns)
    }

    /// [`Self::start_refresh_at`] at the switch's own clock. `None` with no
    /// refresh source.
    fn start_refresh(self: &Arc<Self>, tenant: TenantHash) -> Option<RefreshStart> {
        let source = self.refresh_source.as_ref()?;
        Some(self.start_refresh_at(source, tenant, source.clock.now_ns()))
    }

    /// The in-flight re-read of `tenant`'s record, started here, issued at
    /// `issued_ns`, if none is and the read backoff allows one. The issue time
    /// is read before the read starts. A successful read is installed stamped
    /// with that time, not when it returned, since the record may have been
    /// appended to while the read was in flight. The task holds only a weak
    /// reference, so a store that never answers cannot keep the router's shard
    /// sets alive after the router is dropped. A read whose task died is
    /// replaced, not joined.
    fn start_refresh_at(
        self: &Arc<Self>,
        source: &RefreshSource,
        tenant: TenantHash,
        issued_ns: i64,
    ) -> RefreshStart {
        let (default_count, read, task) = {
            let mut inner = self.lock();
            if let Some(read) = inner.refreshing.get(&tenant)
                && !read.is_dead()
            {
                return RefreshStart::InFlight(read.clone());
            }
            if inner
                .read_backoff
                .blocked_until(&tenant, issued_ns)
                .is_some()
            {
                return RefreshStart::BackedOff;
            }
            let end = Arc::new(ReadEnd::default());
            let task = ReadTask(Arc::clone(&end));
            let read = InFlightRead {
                issued_ns,
                started: Instant::now(),
                end,
            };
            inner.refreshing.insert(tenant, read.clone());
            (inner.default_count, read, task)
        };
        let store = Arc::clone(&source.store);
        let signal = source.signal;
        let switch = Arc::downgrade(self);
        tokio::spawn(async move {
            let loaded = load_view(store.as_ref(), signal, &tenant, default_count).await;
            let installed = loaded.is_ok();
            if let Some(switch) = switch.upgrade() {
                let mut inner = switch.lock();
                inner.refreshing.remove(&tenant);
                match loaded {
                    Ok(view) => {
                        inner.read_backoff.clear(&tenant);
                        install_if_newer(
                            &mut inner.views,
                            &switch.bucket_cache,
                            tenant,
                            view,
                            issued_ns,
                        );
                    }
                    Err(err) => {
                        switch.note_read_failure(&mut inner, signal, tenant, err, issued_ns)
                    }
                }
            }
            task.0.finish(installed);
        });
        RefreshStart::InFlight(read)
    }
}

/// Install a re-read view unless the cache already holds one refreshed at or
/// after `refreshed_at_ns`: [`GenerationSwitch::refresh`] may have refreshed
/// the tenant while the read was in flight.
///
/// The view's format floor and `compat_epoch` are merged in either way: both
/// are only raised, so the higher value is the current one whichever read
/// saw it.
fn install_if_newer(
    views: &mut HashMap<TenantHash, TenantView>,
    bucket_cache: &BucketCompatCache,
    tenant: TenantHash,
    read: ProvisioningView,
    refreshed_at_ns: i64,
) {
    let ProvisioningView {
        generations,
        format_floor,
        compat_epoch,
    } = read;
    if generations.is_empty() {
        return;
    }
    match views.get_mut(&tenant) {
        Some(view) if view.refreshed_at_ns >= refreshed_at_ns => {
            view.format_floor = view.format_floor.max(format_floor);
            view.compat_epoch = view.compat_epoch.max(compat_epoch);
        }
        Some(view) => {
            view.generations = generations;
            view.format_floor = view.format_floor.max(format_floor);
            view.compat_epoch = view.compat_epoch.max(compat_epoch);
            view.refreshed_at_ns = refreshed_at_ns;
        }
        None => {
            views.insert(
                tenant,
                TenantView {
                    generations,
                    format_floor,
                    compat_epoch,
                    refreshed_at_ns,
                    last_touched_ns: refreshed_at_ns,
                },
            );
        }
    }
    bucket_cache.raise(tenant, compat_epoch);
}

/// Read and decode the current shard-generation history for one (tenant,
/// signal) for a live-switch refresh (ADR-0052 section 3). A genuine absence
/// (`NotFound`) resolves to the single implicit generation 0 at `default_count`
/// — a tenant whose record has not been written yet routes at the configured
/// count. A store error, an undecodable/corrupt record, a record from a future
/// format version, or a record misfiled for a different tenant or signal is a
/// [`GenerationLoadError`]: the caller fails the flush closed rather than route
/// on an untrusted view. Uses [`read_generations_checked`], not
/// [`read_generations`] directly, because this path reads the record straight
/// off the store rather than through [`ravel_catalog::validate_or_adopt`],
/// which is where that guard normally lives.
#[cfg(test)]
pub(crate) async fn load_generations(
    store: &dyn ObjectStoreBackend,
    signal: Signal,
    tenant: &TenantHash,
    default_count: u32,
) -> Result<Vec<ShardGeneration>, GenerationLoadError> {
    load_view(store, signal, tenant, default_count)
        .await
        .map(|view| view.generations)
}

/// [`load_generations`], also returning the record's format floor for
/// `signal`'s format family from the same GET (ADR-1746 decision 4). A floor
/// history that fails [`read_floors_checked`] fails the read closed like a
/// corrupt generation history: a flush cannot honour a floor it cannot read.
/// An absent record has no floor.
pub(crate) async fn load_view(
    store: &dyn ObjectStoreBackend,
    signal: Signal,
    tenant: &TenantHash,
    default_count: u32,
) -> Result<ProvisioningView, GenerationLoadError> {
    let key = provisioning_key(tenant, signal);
    match store.get(&key, GetRange::Full).await {
        Ok(outcome) => {
            let record = sysproto::ProvisioningRecord::decode(outcome.data.as_ref())
                .map_err(|_| GenerationLoadError::Decode)?;
            let generations = read_generations_checked(&record, &key, tenant, signal)
                .map_err(|_| GenerationLoadError::Decode)?;
            let format_floor = match FormatFamily::for_signal(signal) {
                Some(family) => {
                    let floors = read_floors_checked(&record, &key, tenant, signal)
                        .map_err(|_| GenerationLoadError::Decode)?;
                    current_floor(&floors, family.as_str())
                }
                None => None,
            };
            Ok(ProvisioningView {
                generations,
                format_floor,
                compat_epoch: Some(record.compat_epoch),
            })
        }
        Err(StoreError::NotFound) => Ok(ProvisioningView {
            generations: vec![ShardGeneration {
                generation: 0,
                shard_count: default_count,
                activation_hour: 0,
                appended_unix_ns: 0,
            }],
            format_floor: None,
            compat_epoch: None,
        }),
        Err(err) => Err(GenerationLoadError::Store(StoreErrorClass::of(&err))),
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn gen0(count: u32) -> ShardGeneration {
        ShardGeneration {
            generation: 0,
            shard_count: count,
            activation_hour: 0,
            appended_unix_ns: 0,
        }
    }

    fn gen1(count: u32, activation_hour: u32) -> ShardGeneration {
        ShardGeneration {
            generation: 1,
            shard_count: count,
            activation_hour,
            appended_unix_ns: 0,
        }
    }

    fn index_switch(default_count: u32, c_ns: i64) -> GenerationSwitch<u32> {
        GenerationSwitch::new(default_count, c_ns, |count| (0..count).collect())
    }

    fn tenant(byte: u8) -> TenantHash {
        TenantHash([byte; 16])
    }

    /// A never-seen tenant reports Stale on its first write: this process has
    /// never read the tenant's provisioning record, so it cannot assume
    /// generation 0 is still active (a prior process could have appended and
    /// activated a reshard before this one started). The caller must do a real
    /// store read via `load_generations` and `refresh` before routing.
    #[test]
    fn first_touch_tenant_is_stale_and_requires_a_real_read() {
        let sw = index_switch(4, DEFAULT_REFRESH_INTERVAL_NS);
        assert!(matches!(
            sw.route_cached(tenant(1), 10 * NS_PER_HOUR),
            Routed::Stale
        ));
        // After the caller refreshes from the (in this case NotFound-mapped)
        // record, routing resumes from cache at the default count.
        let set = sw.refresh(tenant(1), vec![gen0(4)], 10 * NS_PER_HOUR);
        assert_eq!(set.len(), 4);
    }

    /// The live switch: after refreshing to a history whose latest active
    /// generation is 8 shards, routing lands on the count-8 set, while the
    /// count-4 set handed out before the switch stays valid (an in-flight write
    /// on the old generation completes; the old actors are not force-closed).
    #[test]
    fn refresh_switches_routing_and_old_set_survives() {
        let sw = index_switch(4, DEFAULT_REFRESH_INTERVAL_NS);
        let t = tenant(2);
        let history = vec![gen0(4), gen1(8, 100)];

        // Before activation (hour 50): active count is still 4.
        let before_ns = 50 * NS_PER_HOUR;
        let old_set = sw.refresh(t, history.clone(), before_ns);
        assert_eq!(old_set.len(), 4);

        // At activation (hour 100): active count becomes 8.
        let after_ns = 100 * NS_PER_HOUR;
        let new_set = sw.refresh(t, history, after_ns);
        assert_eq!(new_set.len(), 8);

        // The set handed out before the switch is still alive and usable.
        assert_eq!(
            old_set.len(),
            4,
            "the old generation's set survives the switch"
        );
    }

    /// ADR-5213 decision 4: `peek_count` reads the count `route_cached` would
    /// route at, and nothing else. Over a view whose activated generation has
    /// no shard-actor set yet, the peek reports its count but the factory is
    /// never called for it, and after the peek the view is still idle enough
    /// for the sweep to evict. `route_cached` at the same instant does both,
    /// which is what the two assertions would see from a peek that stamped or
    /// built.
    #[test]
    fn peek_count_neither_stamps_nor_builds_a_set() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let built = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&built);
        let big_c = 1_000_000 * NS_PER_HOUR;
        let sw: GenerationSwitch<u32> = GenerationSwitch::new(4, big_c, move |count| {
            counter.fetch_add(1, Ordering::SeqCst);
            (0..count).collect()
        });
        assert_eq!(built.load(Ordering::SeqCst), 1, "the default set");
        let t = tenant(9);
        let t0 = 50 * NS_PER_HOUR;
        // Installed before the generation activates, so no count-8 set yet.
        sw.refresh(t, vec![gen0(4), gen1(8, 100)], t0);
        assert_eq!(built.load(Ordering::SeqCst), 1);
        assert_eq!(sw.all_sets().len(), 1);

        assert_eq!(sw.peek_count(tenant(10), t0), None, "no view, no count");
        let ttl_ns = 10 * NS_PER_HOUR;
        let later = 100 * NS_PER_HOUR;
        assert_eq!(sw.peek_count(t, later), Some(8));
        assert_eq!(sw.peek_count(t, t0), Some(4));
        assert_eq!(
            built.load(Ordering::SeqCst),
            1,
            "the peek built no set for count 8"
        );
        assert_eq!(sw.all_sets().len(), 1);
        assert_eq!(
            sw.evict_idle(later, ttl_ns),
            1,
            "the peek did not stamp the view, so it is idle since t0"
        );

        // The contrast: route_cached at the same instant builds and stamps.
        sw.refresh(t, vec![gen0(4), gen1(8, 100)], t0);
        assert!(matches!(sw.route_cached(t, later), Routed::Fresh(set) if set.len() == 8));
        assert_eq!(
            built.load(Ordering::SeqCst),
            2,
            "route_cached built the set"
        );
        assert_eq!(sw.evict_idle(later, ttl_ns), 0, "route_cached stamped it");

        // A view older than `C` reads as no count, as route_cached is Stale.
        let small = index_switch(4, NS_PER_HOUR);
        small.refresh(t, vec![gen0(4)], t0);
        assert_eq!(small.peek_count(t, t0 + NS_PER_HOUR), Some(4));
        assert_eq!(small.peek_count(t, t0 + NS_PER_HOUR + 1), None);
    }

    /// A cached view younger than `C` routes from cache; once it ages past `C`
    /// the switch reports `Stale` so the router re-reads before routing.
    #[test]
    fn cached_view_goes_stale_past_c() {
        let c = DEFAULT_REFRESH_INTERVAL_NS;
        let sw = index_switch(4, c);
        let t = tenant(3);
        let t0 = 10 * NS_PER_HOUR;
        sw.refresh(t, vec![gen0(4)], t0);

        // Just within C: routes from cache.
        assert!(
            matches!(sw.route_cached(t, t0 + c), Routed::Fresh(_)),
            "within C routes from cache"
        );
        // Past C: stale, must re-read.
        assert!(
            matches!(sw.route_cached(t, t0 + c + 1), Routed::Stale),
            "past C reports stale"
        );
        // A refresh clears staleness.
        sw.refresh(t, vec![gen0(4)], t0 + c + 1);
        assert!(matches!(sw.route_cached(t, t0 + c + 1), Routed::Fresh(_)));
    }

    /// ADR-0069 decision 2: an idle tenant's generation view is
    /// evicted once it has gone untouched past the TTL, its next access
    /// re-derives it by re-reading the provisioning record and succeeds, and a
    /// tenant still being written survives the same sweep.
    ///
    /// Deterministic via the injected `now_ns`: no clock is read anywhere on
    /// this path. The re-read step drives the real [`load_generations`] free
    /// function against a `MemoryStore` (a `NotFound` record resolves to the
    /// implicit generation 0, a genuine successful re-read), then `refresh`
    /// reinstalls the view exactly as the router's `active_set` does after a
    /// `Routed::Stale`.
    #[tokio::test]
    async fn idle_tenant_state_evicted_and_rederived() {
        use ravel_object_store::memory::MemoryStore;

        let ttl_ns = 100 * NS_PER_HOUR;
        // A refresh interval `C` far larger than the whole test window, so a
        // cached view never goes stale-by-`C`: this isolates the last-touch
        // refinement (which advances on a cache-hit route, not only a refresh)
        // as the sole thing keeping the active tenant alive across the sweep.
        let big_c = 1_000_000 * NS_PER_HOUR;
        let sw = index_switch(4, big_c);
        let idle = tenant(1);
        let active = tenant(2);

        // Both tenants routed at t0: each gets a cached view.
        let t0 = 1_000 * NS_PER_HOUR;
        sw.refresh(idle, vec![gen0(4)], t0);
        sw.refresh(active, vec![gen0(4)], t0);

        // The active tenant keeps writing: a cache-hit route just before the
        // sweep advances its last-touch even though its `refreshed_at_ns` (t0)
        // does not move. This is the case last-touch tracking exists to protect.
        let sweep_ns = t0 + ttl_ns + 1;
        assert!(
            matches!(sw.route_cached(active, sweep_ns), Routed::Fresh(_)),
            "the active tenant routes from cache right before the sweep"
        );

        // Sweep: the idle tenant is past the TTL (last touched at t0), the
        // active tenant was just touched, so exactly one view is evicted.
        let evicted = sw.evict_idle(sweep_ns, ttl_ns);
        assert_eq!(evicted, 1, "only the idle tenant's view is evicted");

        // The active tenant's view survives: still routes from cache.
        assert!(
            matches!(sw.route_cached(active, sweep_ns), Routed::Fresh(_)),
            "the active tenant's view survives the sweep"
        );
        // The idle tenant's view is gone: it now reports Stale exactly like a
        // first-touch tenant, which is the trigger for the router to re-read.
        assert!(
            matches!(sw.route_cached(idle, sweep_ns), Routed::Stale),
            "the evicted view forces a re-read on the next access"
        );

        // Re-derive: the router's stale path re-reads the provisioning record
        // via `load_generations` and refreshes. The record is absent, which is
        // a successful read resolving to the implicit generation 0.
        let store = MemoryStore::new();
        let generations = load_generations(&store, Signal::Metrics, &idle, sw.default_count())
            .await
            .expect("re-read of the provisioning record succeeds");
        let set = sw.refresh(idle, generations, sweep_ns);
        assert_eq!(
            set.len(),
            4,
            "the re-derived view routes to the default set"
        );
        assert!(
            matches!(sw.route_cached(idle, sweep_ns), Routed::Fresh(_)),
            "after re-derivation the idle tenant routes from cache again"
        );
    }

    /// `min_lead_hours` mirrors the ADR-0052 section 3 lead-time floor `L >=
    /// ceil(C) + 1` for a range of refresh intervals, including the default and
    /// a non-hour-aligned one, and is deterministic (repeat calls agree).
    #[test]
    fn min_lead_hours_matches_ceil_c_plus_one() {
        assert_eq!(min_lead_hours(0), 1, "C = 0 still requires 1 hour of lead");
        assert_eq!(min_lead_hours(DEFAULT_REFRESH_INTERVAL_NS), 2, "C = 60s");
        assert_eq!(
            min_lead_hours(NS_PER_HOUR + 1),
            3,
            "C just over 1h ceils to 2h, plus 1"
        );
        assert_eq!(
            min_lead_hours(DEFAULT_REFRESH_INTERVAL_NS),
            min_lead_hours(DEFAULT_REFRESH_INTERVAL_NS),
            "deterministic: no clock read, repeat calls agree"
        );
    }

    /// A router whose cached view has gone stale by `C` but
    /// whose `shard_count` provably has not (and cannot have) changed continues
    /// routing inside the bounded grace window, rather than failing every flush
    /// closed. `min_lead_hours(C) = 2` for the default `C`, so the grace window
    /// here spans wall-clock hours `[10, 12)` from a refresh at hour 10.
    #[test]
    fn try_grace_extend_continues_routing_within_horizon() {
        let c = DEFAULT_REFRESH_INTERVAL_NS;
        let sw = index_switch(4, c);
        let t = tenant(5);
        let t0 = 10 * NS_PER_HOUR;
        sw.refresh(t, vec![gen0(4)], t0);

        // Past C (a store re-read could not complete), but still inside the
        // horizon: continues routing on the cached view.
        let still_within_horizon_ns = 11 * NS_PER_HOUR;
        let set = sw
            .try_grace_extend(t, still_within_horizon_ns)
            .expect("within the horizon, grace-extension continues routing");
        assert_eq!(
            set.len(),
            4,
            "routes with the cached, unchanged shard_count"
        );
    }

    /// Once the grace horizon is crossed, an unseen generation append
    /// becomes possible, so the switch refuses to extend and the caller must
    /// fail the flush closed exactly as it did before this fallback existed.
    #[test]
    fn try_grace_extend_refuses_once_horizon_crossed() {
        let c = DEFAULT_REFRESH_INTERVAL_NS;
        let sw = index_switch(4, c);
        let t = tenant(6);
        let t0 = 10 * NS_PER_HOUR;
        sw.refresh(t, vec![gen0(4)], t0);

        // Horizon is hour 10 + min_lead_hours(C) = hour 12. At hour 12 an
        // append this router never saw could already have activated, so no
        // amount of "shard_count looks unchanged in the cached view" is provable
        // any more.
        let horizon_crossed_ns = 12 * NS_PER_HOUR;
        assert!(
            sw.try_grace_extend(t, horizon_crossed_ns).is_none(),
            "past the horizon, grace-extension must refuse (fail closed)"
        );
    }

    const STALE_WRITER_FAILS_CLOSED: &str = "resharding: grace routing continues only within the lead horizon of the last refresh; past it the writer stops";

    /// A view refreshed at hour 10 with the default `C`: a grace route at
    /// hour 11 (inside the horizon), then a route attempt at hour 13 (past
    /// it). Returns what the hour-13 attempt routed.
    fn grace_inside_then_past_horizon(t: TenantHash) -> Option<Arc<Vec<u32>>> {
        let sw = index_switch(4, DEFAULT_REFRESH_INTERVAL_NS);
        sw.refresh(t, vec![gen0(4)], 10 * NS_PER_HOUR);
        assert!(sw.try_grace_extend(t, 11 * NS_PER_HOUR).is_some());
        sw.try_grace_extend(t, 13 * NS_PER_HOUR)
    }

    /// StaleWriterFailsClosed holds: the inside-horizon grace route is
    /// evaluated true, and the past-horizon attempt is fenced, routes nothing
    /// and evaluates nothing.
    #[test]
    fn stale_writer_fails_closed_holds_past_the_horizon() {
        use crate::router::invariant_capture::{capturing, evaluations};
        let t = tenant(0xD1);
        assert!(grace_inside_then_past_horizon(t).is_none(), "fenced");
        if !capturing() {
            return;
        }
        let found = evaluations(STALE_WRITER_FAILS_CLOSED, &t.to_hex());
        assert_eq!(found.len(), 1, "{found:?}");
        assert!(found[0].0, "{found:?}");
        let fenced = evaluations(
            "resharding: a writer past the lead horizon was fenced",
            &t.to_hex(),
        );
        assert_eq!(fenced.len(), 1, "{fenced:?}");
        let routed = evaluations(
            "resharding: a stale writer routed on a grace-extended view",
            &t.to_hex(),
        );
        assert_eq!(routed.len(), 1, "{routed:?}");
    }

    /// With the staleness fence off, the hour-13 attempt routes on a view two
    /// hours past its lead horizon, and StaleWriterFailsClosed is evaluated
    /// false for it.
    #[test]
    fn mutant_no_writer_fence_breaks_stale_writer_fails_closed() {
        use crate::router::invariant_capture::{capturing, evaluations, scoped_mutant};
        let Some(_mutant) = scoped_mutant("resharding/no-writer-fence") else {
            return;
        };
        let t = tenant(0xD2);
        let routed = grace_inside_then_past_horizon(t);
        assert!(routed.is_some(), "the mutant routes past the horizon");
        if !capturing() {
            return;
        }
        let found = evaluations(STALE_WRITER_FAILS_CLOSED, &t.to_hex());
        assert!(
            found.iter().any(|(held, _)| !held),
            "StaleWriterFailsClosed is evaluated false for the past-horizon route: {found:?}"
        );
    }

    /// A tenant never resolved from a real read has no cached view to
    /// extend, so grace-extension cannot help it either -- it must go through
    /// the normal re-read (and fail closed if that fails), identically to a
    /// tenant whose view has gone stale.
    #[test]
    fn try_grace_extend_refuses_for_a_never_resolved_tenant() {
        let sw = index_switch(4, DEFAULT_REFRESH_INTERVAL_NS);
        let t = tenant(7);
        assert!(
            sw.try_grace_extend(t, 10 * NS_PER_HOUR).is_none(),
            "no cached view exists yet, so there is nothing provable to extend"
        );
    }

    /// Grace-extension is exactly as safe when a future generation change
    /// is already visible in the cached view -- `active_shard_count` accounts
    /// for it regardless of staleness, so routing through the grace window on a
    /// tenant with a known upcoming reshard still returns the count that will
    /// actually be active at `now_ns`, not a stale pre-reshard count.
    #[test]
    fn try_grace_extend_honors_a_known_future_generation() {
        let c = DEFAULT_REFRESH_INTERVAL_NS;
        let sw = index_switch(4, c);
        let t = tenant(8);
        let t0 = 10 * NS_PER_HOUR;
        // The cached view already knows about a reshard to 8 shards activating
        // at hour 11, refreshed at hour 10.
        sw.refresh(t, vec![gen0(4), gen1(8, 11)], t0);

        // Still within the grace horizon (hour 10 + 2 = 12), and past the known
        // activation: routes at the new count, not the stale old one.
        let after_known_activation_ns = 11 * NS_PER_HOUR;
        let set = sw
            .try_grace_extend(t, after_known_activation_ns)
            .expect("within the horizon, grace-extension continues routing");
        assert_eq!(
            set.len(),
            8,
            "a known future generation is honored even through the grace window"
        );
    }

    /// The flush-open check against a 4 to 3 decrease activating at hour 100,
    /// on a view refreshed at hour 102 (trusted before hour 104): the retired
    /// index 3 is in the scan set through hour 102 (`S` = 3), handed back to
    /// the 3-shard set from hour 103, and an hour past the trust horizon or a
    /// tenant with no view is unknown. An index the successor covers writes in
    /// place through the overlap, hours 100 to 102, and from hour 103, which
    /// the 3-shard generation owns alone, a 4-shard flush on it is handed back
    /// to the owner while a 3-shard flush on it writes in place.
    #[test]
    fn scan_check_follows_the_read_side_rule_inside_the_trust_horizon() {
        let sw = Arc::new(index_switch(4, DEFAULT_REFRESH_INTERVAL_NS));
        let t = tenant(9);
        sw.refresh(t, vec![gen0(4), gen1(3, 100)], 102 * NS_PER_HOUR);
        assert_eq!(
            sw.scan_check(t, 4, 3, 102, 102 * NS_PER_HOUR),
            ScanCheck::InScanSet
        );
        assert_eq!(
            sw.scan_check(t, 4, 3, 103, 103 * NS_PER_HOUR),
            ScanCheck::HandBack {
                scan_count: 3,
                target_count: 3,
                reason: HandBackReason::RetiredIndex,
            }
        );
        for hour in 100..=102 {
            assert_eq!(
                sw.scan_check(t, 4, 2, hour, 102 * NS_PER_HOUR),
                ScanCheck::InScanSet,
                "hour {hour} is inside the activation overlap"
            );
        }
        assert_eq!(
            sw.scan_check(t, 4, 2, 103, 103 * NS_PER_HOUR),
            ScanCheck::HandBack {
                scan_count: 3,
                target_count: 3,
                reason: HandBackReason::GenerationMismatch,
            }
        );
        assert_eq!(
            sw.scan_check(t, 3, 2, 103, 103 * NS_PER_HOUR),
            ScanCheck::InScanSet
        );
        assert_eq!(
            sw.scan_check(t, 4, 3, 104, 104 * NS_PER_HOUR),
            ScanCheck::Unknown
        );
        assert_eq!(
            sw.scan_check(tenant(10), 4, 0, 102, 102 * NS_PER_HOUR),
            ScanCheck::Unknown
        );
    }

    /// The generation-mismatch hand-back compares shard counts: after 4 to 3
    /// to 4, an hour the second 4-shard generation owns alone takes a flush of
    /// the first generation's 4-shard set in place, since both route every row
    /// alike. On an increase, 3 to 4, a 3-shard flush into an hour the 4-shard
    /// generation owns is handed back up to the 4-shard set, and before the
    /// increase an hour generation 0 owns takes it in place.
    #[test]
    fn generation_mismatch_compares_the_routing_count() {
        let sw = Arc::new(index_switch(4, DEFAULT_REFRESH_INTERVAL_NS));
        let t = tenant(11);
        let history = vec![
            gen0(4),
            gen1(3, 100),
            ShardGeneration {
                generation: 2,
                shard_count: 4,
                activation_hour: 110,
                appended_unix_ns: 0,
            },
        ];
        sw.refresh(t, history, 114 * NS_PER_HOUR);
        assert_eq!(
            sw.scan_check(t, 4, 1, 114, 114 * NS_PER_HOUR),
            ScanCheck::InScanSet
        );
        assert_eq!(
            sw.scan_check(t, 3, 1, 114, 114 * NS_PER_HOUR),
            ScanCheck::HandBack {
                scan_count: 4,
                target_count: 4,
                reason: HandBackReason::GenerationMismatch,
            }
        );

        let up = tenant(12);
        sw.refresh(up, vec![gen0(3), gen1(4, 100)], 103 * NS_PER_HOUR);
        assert_eq!(
            sw.scan_check(up, 3, 2, 103, 103 * NS_PER_HOUR),
            ScanCheck::HandBack {
                scan_count: 4,
                target_count: 4,
                reason: HandBackReason::GenerationMismatch,
            }
        );
        assert_eq!(
            sw.scan_check(up, 3, 2, 99, 103 * NS_PER_HOUR),
            ScanCheck::InScanSet
        );
    }

    /// The generation-mismatch hand-back targets the owner of the pinned hour,
    /// while routing uses the generation active at the flush-open clock
    /// reading. The pinned hour comes from the flush-open stamp, which the
    /// ADR-1307 floor holds at most `MAX_FLUSH_CLOCK_HOLD_NS` (300 s) ahead of
    /// that reading, so it is at most one hour later; an owned hour is at
    /// least `DEFAULT_SCAN_SLACK_HOURS` (3) hours past its owner's activation,
    /// and the reading is never later than the stamp. Hence whenever the
    /// pinned hour has an owner, the reading's active generation is that
    /// owner, and the hand-back goes to the current generation's set. Checked
    /// over every hour and hold of three histories, through `scan_check`
    /// itself, and shown to depend on the bound: a hold longer than the
    /// overlap reaches an owned hour from a reading before its activation.
    #[test]
    fn the_owner_of_the_pinned_hour_is_active_at_the_reading() {
        use crate::config::MAX_FLUSH_CLOCK_HOLD_NS;
        let overlap_ns = i64::from(DEFAULT_SCAN_SLACK_HOURS) * NS_PER_HOUR;
        const { assert!(MAX_FLUSH_CLOCK_HOLD_NS < NS_PER_HOUR) };
        assert!(MAX_FLUSH_CLOCK_HOLD_NS < overlap_ns);
        let gen2 = |count: u32, activation_hour: u32| ShardGeneration {
            generation: 2,
            shard_count: count,
            activation_hour,
            appended_unix_ns: 0,
        };
        let histories = [
            vec![gen0(4), gen1(3, 100)],
            vec![gen0(3), gen1(4, 100)],
            vec![gen0(4), gen1(3, 100), gen2(4, 106)],
        ];
        let owner_count = |history: &[ShardGeneration], hour: u32| {
            stable_generation_for_hour(history, hour, DEFAULT_SCAN_SLACK_HOURS).map(|owner| {
                history
                    .iter()
                    .find(|g| g.generation == owner)
                    .map(|g| g.shard_count)
            })
        };
        // A reading whose active generation is not the owner of the hour
        // `hold` later pins, if any.
        let disagreement = |history: &[ShardGeneration], hold: i64| {
            (95 * NS_PER_HOUR..115 * NS_PER_HOUR)
                .step_by((NS_PER_HOUR / 4) as usize)
                .flat_map(|ns| [ns, ns + NS_PER_HOUR / 4 - 1])
                .find(|&raw_ns| {
                    owner_count(history, hour_of(raw_ns + hold)).is_some_and(|owner| {
                        owner != Some(active_shard_count(history, hour_of(raw_ns)))
                    })
                })
        };
        for (i, history) in histories.iter().enumerate() {
            for hold in [0, 1, MAX_FLUSH_CLOCK_HOLD_NS / 2, MAX_FLUSH_CLOCK_HOLD_NS] {
                assert_eq!(
                    disagreement(history, hold),
                    None,
                    "history {i}, hold {hold} ns"
                );
            }
        }
        assert!(
            disagreement(&histories[0], overlap_ns + NS_PER_HOUR / 2).is_some(),
            "a hold longer than the overlap would hand back to a generation not yet active"
        );

        // Through the check itself: a 4-shard flush pinned one hold ahead of
        // a reading inside the 3-shard generation's owned hours is handed to
        // the 3-shard set, the one active at the reading.
        let sw = Arc::new(index_switch(4, DEFAULT_REFRESH_INTERVAL_NS));
        let t = tenant(13);
        sw.refresh(t, histories[0].clone(), 104 * NS_PER_HOUR);
        let raw_ns = 104 * NS_PER_HOUR - 1;
        let pinned = hour_of(raw_ns + MAX_FLUSH_CLOCK_HOLD_NS);
        assert_eq!(pinned, 104);
        assert_eq!(
            sw.scan_check(t, 4, 1, pinned, raw_ns),
            ScanCheck::HandBack {
                scan_count: 3,
                target_count: active_shard_count(&histories[0], hour_of(raw_ns)),
                reason: HandBackReason::GenerationMismatch,
            }
        );
    }

    /// Only a strictly smaller set is awaited by a hand-back, and a send that
    /// may not wait returns the message when the mailbox is full.
    #[tokio::test]
    async fn a_hand_back_waits_only_on_a_smaller_set() {
        struct NoSender;
        impl LiveSender<()> for NoSender {
            fn live_sender(&self) -> Option<mpsc::Sender<()>> {
                None
            }
        }
        let scope = SwitchScope::<NoSender>::new(
            Weak::new(),
            4,
            CompatSlot::default(),
            BucketCompatCache::default(),
        );
        assert!(FlushScope::<()>::may_wait_on(&scope, 3));
        assert!(!FlushScope::<()>::may_wait_on(&scope, 4));
        assert!(!FlushScope::<()>::may_wait_on(&scope, 5));

        let (tx, mut rx) = mpsc::channel::<u32>(1);
        assert_eq!(send_hand_back(&tx, 1, false).await, Ok(()));
        assert_eq!(
            send_hand_back(&tx, 2, false).await,
            Err(SendRefused {
                msg: 2,
                closed: false
            }),
            "a full mailbox is not a closed one"
        );
        assert_eq!(rx.recv().await, Some(1));
        drop(rx);
        assert_eq!(
            send_hand_back(&tx, 3, true).await,
            Err(SendRefused {
                msg: 3,
                closed: true
            })
        );
        assert_eq!(
            send_hand_back(&tx, 4, false).await,
            Err(SendRefused {
                msg: 4,
                closed: true
            })
        );
    }

    /// Handed-back rows widen the receiving buffer's arrival bookkeeping in
    /// the direction each field means: oldest and min down, max up.
    #[test]
    fn hand_back_arrival_widens_the_receiving_buffer() {
        let arrival = HandBackArrival {
            oldest_arrival_ns: Some(10),
            min_ingest_ts_ns: Some(10),
            max_ingest_ts_ns: Some(20),
        };
        let (mut oldest, mut min, mut max) = (Some(15), Some(15), Some(15));
        arrival.fold_into(&mut oldest, &mut min, &mut max);
        assert_eq!((oldest, min, max), (Some(10), Some(10), Some(20)));
        let (mut oldest, mut min, mut max) = (None, None, None);
        arrival.fold_into(&mut oldest, &mut min, &mut max);
        assert_eq!((oldest, min, max), (Some(10), Some(10), Some(20)));
    }

    /// `all_sets` exposes every live generation's set for the flush/shutdown
    /// fan-out, including a retired one.
    #[test]
    fn all_sets_includes_every_generation() {
        let sw = index_switch(4, DEFAULT_REFRESH_INTERVAL_NS);
        let t = tenant(4);
        sw.refresh(t, vec![gen0(4), gen1(8, 100)], 100 * NS_PER_HOUR);
        let lens: std::collections::BTreeSet<usize> =
            sw.all_sets().iter().map(|s| s.len()).collect();
        assert!(lens.contains(&4), "the default generation set is present");
        assert!(lens.contains(&8), "the activated generation set is present");
    }

    /// A clock a test sets by hand.
    struct SetClock(std::sync::atomic::AtomicI64);

    impl Clock for SetClock {
        fn now_ns(&self) -> i64 {
            self.0.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    /// A write-path install of a read issued before the cached view's read
    /// keeps the cached history and stamp, so a slow router read does not set
    /// a stale-view hold's restart evidence back (issue #4363).
    ///
    /// Guard: the `cached.refreshed_at_ns > now_ns` filter in `refresh`.
    /// Without it the stamp moves back to the older read's issue time and the
    /// older history routes at 8 shards.
    #[test]
    fn an_older_read_does_not_replace_a_newer_view() {
        let sw = index_switch(4, DEFAULT_REFRESH_INTERVAL_NS);
        let t = tenant(9);
        let (older, newer) = (10 * NS_PER_HOUR, 10 * NS_PER_HOUR + 5);
        sw.refresh(t, vec![gen0(4)], newer);
        let set = sw.refresh(t, vec![gen0(8)], older);
        assert_eq!(sw.view_refreshed_at(t), Some(newer));
        assert_eq!(set.len(), 4, "the newer read's history routes");
        let set = sw.refresh(t, vec![gen0(8)], newer);
        assert_eq!(set.len(), 8, "a read issued at the same instant installs");
    }

    const HOLD_BOUND: Duration = Duration::from_secs(60);
    const HOLD_BOUND_NS: i64 = 60_000_000_000;

    /// One enforced [`StaleViewHold::step`] at `now_ns`, with no refreshed
    /// view, a latest failed read issued at `failed`, and a read request that
    /// answers `issue` and is counted in `requests`.
    fn hold_step(
        hold: &mut StaleViewHold,
        requests: &std::cell::Cell<usize>,
        now_ns: i64,
        failed: Option<i64>,
        issue: Option<i64>,
    ) -> HoldState {
        hold.step(
            None,
            failed,
            || {
                requests.set(requests.get() + 1);
                issue
            },
            now_ns,
            HOLD_BOUND,
            true,
        )
    }

    /// A spent hold requests one read without waiting, keeps the buffer while
    /// that read is outstanding, and drops it only once a read issued at or
    /// after that request has failed (issue #4363). No read is requested
    /// inside the bound, and a failure of a read issued before the hold was
    /// spent does not drop.
    ///
    /// Guards, each shown failing: dropping on any failure since the hold
    /// started (drops at `spent`, where a pre-spend failure exists); dropping
    /// once the hold is spent without a read (drops at `spent`); requesting a
    /// read on every trigger (`requests` reaches 2); never dropping on a
    /// failed read (still `Spent` at `spent + 6`).
    #[test]
    fn a_spent_hold_drops_only_once_a_read_issued_since_fails() {
        let t0 = 10 * NS_PER_HOUR;
        let spent = t0 + HOLD_BOUND_NS;
        let requests = std::cell::Cell::new(0);
        let mut hold = StaleViewHold::default();

        assert_eq!(
            hold_step(&mut hold, &requests, t0, None, None),
            HoldState::Inside
        );
        assert_eq!(
            hold_step(&mut hold, &requests, spent - 1, Some(t0), Some(spent - 1)),
            HoldState::Inside,
            "a failure inside the bound does not drop"
        );
        assert_eq!(requests.get(), 0, "no read is requested inside the bound");

        assert_eq!(
            hold_step(&mut hold, &requests, spent, Some(spent - 1), Some(spent)),
            HoldState::Spent,
            "a failure of a read issued before the spend does not drop"
        );
        assert_eq!(requests.get(), 1);
        assert_eq!(hold.read_issued_ns(), Some(spent));

        assert_eq!(
            hold_step(
                &mut hold,
                &requests,
                spent + 5,
                Some(spent - 1),
                Some(spent + 5)
            ),
            HoldState::Spent
        );
        assert_eq!(
            requests.get(),
            1,
            "the recorded read is not requested again"
        );

        assert_eq!(
            hold_step(&mut hold, &requests, spent + 6, Some(spent), None),
            HoldState::Drop,
            "the read issued after the spend failed"
        );
    }

    /// A spent hold whose read never resolves drops one `max_flush_lifetime`
    /// after it was spent, and not one nanosecond earlier.
    ///
    /// Guards, each shown failing: no deadline (still `Spent` at
    /// `spent + bound`); a deadline counted from the hold's start (drops at
    /// `spent`).
    #[test]
    fn a_spent_hold_with_no_answer_drops_at_its_deadline() {
        let t0 = 10 * NS_PER_HOUR;
        let spent = t0 + HOLD_BOUND_NS;
        let requests = std::cell::Cell::new(0);
        let mut hold = StaleViewHold::default();
        hold_step(&mut hold, &requests, t0, None, None);
        assert_eq!(
            hold_step(&mut hold, &requests, spent, None, Some(spent)),
            HoldState::Spent
        );
        assert_eq!(
            hold_step(&mut hold, &requests, spent + HOLD_BOUND_NS - 1, None, None),
            HoldState::Spent
        );
        assert_eq!(
            hold_step(&mut hold, &requests, spent + HOLD_BOUND_NS, None, None),
            HoldState::Drop
        );
    }

    /// A read the backoff window refuses counts as not issued: the hold stays
    /// spent, asks again on each trigger, and drops only once a read issued
    /// after the window has failed (finding 2 of the #4363 review). A joined
    /// read issued before the spend is not recorded either.
    ///
    /// Guards, each shown failing: treating a backed-off request as a failed
    /// read (drops at `spent`); recording the joined older read (drops at
    /// `spent + 1` on its failure); requesting only once after the spend (no
    /// read recorded at `spent + 2`, still `Spent` at `spent + 3`).
    #[test]
    fn a_backed_off_read_is_requested_again_before_any_drop() {
        let t0 = 10 * NS_PER_HOUR;
        let spent = t0 + HOLD_BOUND_NS;
        let requests = std::cell::Cell::new(0);
        let mut hold = StaleViewHold::default();
        hold_step(&mut hold, &requests, t0, None, None);

        assert_eq!(
            hold_step(&mut hold, &requests, spent, Some(spent - 1), None),
            HoldState::Spent,
            "backed off: nothing issued"
        );
        assert_eq!(hold.read_issued_ns(), None);
        assert_eq!(
            hold_step(
                &mut hold,
                &requests,
                spent + 1,
                Some(spent - 1),
                Some(spent - 7)
            ),
            HoldState::Spent,
            "a joined read issued before the spend"
        );
        assert_eq!(hold.read_issued_ns(), None);
        assert_eq!(
            hold_step(
                &mut hold,
                &requests,
                spent + 2,
                Some(spent - 7),
                Some(spent + 2)
            ),
            HoldState::Spent
        );
        assert_eq!(hold.read_issued_ns(), Some(spent + 2));
        assert_eq!(
            requests.get(),
            3,
            "one request per trigger until one issues"
        );
        assert_eq!(
            hold_step(&mut hold, &requests, spent + 3, Some(spent + 2), None),
            HoldState::Drop
        );
    }

    /// A read issued at or after the hold's start that installs a view ends
    /// the hold, spent or not, and a new one starts at the attempt; a
    /// teardown pass starts no hold and drops a spent one.
    #[test]
    fn a_refreshed_view_restarts_the_hold_and_teardown_starts_none() {
        let t0 = 10 * NS_PER_HOUR;
        let spent = t0 + HOLD_BOUND_NS;
        let requests = std::cell::Cell::new(0);
        let mut hold = StaleViewHold::default();
        hold_step(&mut hold, &requests, t0, None, None);
        hold_step(&mut hold, &requests, spent, None, Some(spent));
        let state = hold.step(
            Some(spent),
            Some(spent - 1),
            || Some(spent + 1),
            spent + 1,
            HOLD_BOUND,
            true,
        );
        assert_eq!(state, HoldState::Inside);
        assert_eq!(hold.read_issued_ns(), None);
        assert_eq!(
            hold_step(&mut hold, &requests, spent + HOLD_BOUND_NS, None, None),
            HoldState::Inside,
            "the restarted hold counts from spent + 1"
        );

        let mut teardown = StaleViewHold::default();
        assert_eq!(
            teardown.step(None, None, || None, t0, HOLD_BOUND, false),
            HoldState::Inside
        );
        assert_eq!(teardown, StaleViewHold::default(), "no hold starts");
        assert!(!HoldState::Inside.drops(false));
        assert!(HoldState::Spent.drops(false));
        assert!(!HoldState::Spent.drops(true));
        assert!(HoldState::Drop.drops(true));
    }

    /// Against a real switch (issue #4363, finding 2): a hold spent inside the
    /// read backoff window issues no GET and does not drop although a read
    /// failed just before the spend; once the window ends the next trigger
    /// issues a read, and the hold drops after that read fails, or restarts
    /// when it installs the view. The actor side never awaits the read: the
    /// test joins it with [`GenerationSwitch::reread`].
    ///
    /// Guards, each shown failing: `request_read` answering a backed-off
    /// request with the clock reading (records a read no GET backs, which the
    /// pre-spend failure never matches, so `read_issued_ns` is not `None`);
    /// `failed_reads` not recorded in `note_read_failure` (`Spent`, not
    /// `Drop`, at the end).
    #[tokio::test]
    async fn a_spent_hold_waits_out_the_read_backoff_on_the_switch() {
        const BOUND: Duration = Duration::from_secs(2);
        const MS: i64 = 1_000_000;
        for (faults, recovers) in [(2, false), (1, true)] {
            let t = tenant(7);
            let key = provisioning_key(&t, Signal::Metrics);
            let store = crate::read_backoff::failing_then_passing_get_store(&key, faults);
            ravel_catalog::validate_or_adopt(
                store.inner(),
                &t,
                Signal::Metrics,
                1,
                1,
                ravel_catalog::AbsentPolicy::CreateFromConfig,
            )
            .await
            .expect("provision");
            let t0 = 10 * NS_PER_HOUR;
            let clock = Arc::new(SetClock(std::sync::atomic::AtomicI64::new(t0)));
            let set = |now: i64| clock.0.store(now, std::sync::atomic::Ordering::SeqCst);
            let sw = Arc::new(
                index_switch(1, DEFAULT_REFRESH_INTERVAL_NS).with_refresh_source(
                    store.clone(),
                    Signal::Metrics,
                    clock.clone(),
                ),
            );
            let step = |hold: &mut StaleViewHold, now: i64| {
                set(now);
                hold.step(
                    sw.view_refreshed_at(t),
                    sw.failed_read_at(t),
                    || sw.request_read(t),
                    now,
                    BOUND,
                    true,
                )
            };

            let mut hold = StaleViewHold::default();
            assert_eq!(step(&mut hold, t0), HoldState::Inside);
            set(t0 + 1_900 * MS);
            assert!(!sw.reread(t).await, "a read just before the spend fails");
            assert_eq!(sw.failed_read_at(t), Some(t0 + 1_900 * MS));
            assert_eq!(store.sequence_progress(0), 1);

            assert_eq!(step(&mut hold, t0 + 2_000 * MS), HoldState::Spent);
            assert_eq!(step(&mut hold, t0 + 2_899 * MS), HoldState::Spent);
            assert_eq!(hold.read_issued_ns(), None);
            assert_eq!(store.sequence_progress(0), 1, "no GET inside the window");

            assert_eq!(step(&mut hold, t0 + 2_900 * MS), HoldState::Spent);
            assert_eq!(hold.read_issued_ns(), Some(t0 + 2_900 * MS));
            assert_eq!(sw.reread(t).await, recovers, "the test joins the read");
            assert_eq!(store.sequence_progress(0), 2, "one GET after the window");

            let expected = if recovers {
                HoldState::Inside
            } else {
                HoldState::Drop
            };
            assert_eq!(step(&mut hold, t0 + 2_901 * MS), expected);
        }
    }

    /// The flush-open background re-read ([`GenerationSwitch::reread`]) merges
    /// a floor it reads into the cached view, so the next flush's
    /// [`GenerationSwitch::floor_check`] refuses. Both arms of
    /// `install_if_newer` are reached: tenant 1's cached view was refreshed at
    /// the instant the re-read is issued, so its generations are kept and only
    /// the floor merges; tenant 2's view is older than the re-read, so the
    /// re-read replaces it. Deleting either arm's floor merge leaves that
    /// tenant's check at `Write`.
    #[tokio::test]
    async fn a_background_reread_raising_the_floor_is_seen_by_the_next_flush_check() {
        use ravel_object_store::memory::MemoryStore;

        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let t0 = 10 * NS_PER_HOUR;
        let family = FormatFamily::Rseg;
        let writing = family.writable_version();
        let floor = writing + 1;
        let (kept, replaced) = (tenant(1), tenant(2));
        for t in [kept, replaced] {
            ravel_catalog::validate_or_adopt(
                store.as_ref(),
                &t,
                Signal::Metrics,
                1,
                1,
                ravel_catalog::AbsentPolicy::CreateFromConfig,
            )
            .await
            .expect("provision");
        }
        let clock = Arc::new(SetClock(std::sync::atomic::AtomicI64::new(t0)));
        let sw = Arc::new(
            index_switch(1, DEFAULT_REFRESH_INTERVAL_NS).with_refresh_source(
                store.clone(),
                Signal::Metrics,
                clock.clone(),
            ),
        );
        let metrics = Arc::new(crate::format_floor::FormatFloorMetrics::default());
        sw.set_floor_policy(FormatFloorPolicy::new(false, Arc::clone(&metrics)));
        sw.refresh(kept, vec![gen0(1)], t0);
        sw.refresh(replaced, vec![gen0(1)], t0);
        assert_eq!(sw.floor_check(kept, family, writing), FloorCheck::Write);
        for t in [kept, replaced] {
            ravel_catalog::raise_format_floor(
                store.as_ref(),
                &t,
                Signal::Metrics,
                family.as_str(),
                floor,
                ravel_catalog::FloorBasis {
                    observed_entries: 0,
                    observed_newest_created_unix_ns: 0,
                    observed_shards: 1,
                },
                "test",
                2,
            )
            .await
            .expect("raise floor");
        }
        let refused = FloorCheck::Refuse(BelowFormatFloor {
            family,
            floor,
            writing,
        });

        assert!(sw.reread(kept).await, "the re-read installs");
        assert_eq!(sw.floor_check(kept, family, writing), refused);

        clock.0.store(t0 + 1, std::sync::atomic::Ordering::SeqCst);
        assert!(sw.reread(replaced).await, "the re-read installs");
        assert_eq!(sw.floor_check(replaced, family, writing), refused);
        assert_eq!(metrics.refused(family), 2);
    }

    /// Issue #3653: the flush-open background re-read obeys the same read
    /// backoff as the write path. A failed re-read arms the window; a re-read
    /// requested inside it resolves `false` without a GET, from either path;
    /// one requested after it reads again; and a read that succeeds clears the
    /// entry. Each failed re-read is counted once.
    #[tokio::test]
    async fn background_reread_obeys_the_read_backoff() {
        const NS_PER_SEC: i64 = 1_000_000_000;
        let t = tenant(3);
        let key = provisioning_key(&t, Signal::Metrics);
        let store = crate::read_backoff::failing_then_passing_get_store(&key, 2);
        let t0 = 10 * NS_PER_HOUR;
        let clock = Arc::new(SetClock(std::sync::atomic::AtomicI64::new(t0)));
        let failures = Arc::new(ProvisioningReadFailures::default());
        let sw = Arc::new(
            index_switch(1, DEFAULT_REFRESH_INTERVAL_NS)
                .with_refresh_source(store.clone(), Signal::Metrics, clock.clone())
                .with_read_failures(Arc::clone(&failures)),
        );

        assert!(!sw.reread(t).await, "the first re-read fails");
        assert_eq!(store.sequence_progress(0), 1);
        assert!(!sw.reread(t).await, "inside the window");
        assert!(matches!(sw.route_write(t, t0).await, WriteRoute::Refused));
        assert_eq!(store.sequence_progress(0), 1, "no GET inside the window");

        clock
            .0
            .store(t0 + NS_PER_SEC, std::sync::atomic::Ordering::SeqCst);
        assert!(!sw.reread(t).await, "the second re-read fails");
        assert_eq!(store.sequence_progress(0), 2);
        assert_eq!(
            sw.read_backoff_entry(t).map(|e| e.delay_ns),
            Some(2 * NS_PER_SEC)
        );
        assert_eq!(failures.store(), 2);

        clock
            .0
            .store(t0 + 3 * NS_PER_SEC, std::sync::atomic::Ordering::SeqCst);
        assert!(sw.reread(t).await, "the record reads back");
        assert_eq!(store.sequence_progress(0), 3);
        assert_eq!(sw.read_backoff_entry(t), None);
        assert_eq!(failures.store(), 2);
    }

    /// A switch with no refresh source issues no read: a write on a stale view
    /// is decided by the grace rule at once.
    #[tokio::test]
    async fn route_write_without_a_refresh_source_goes_straight_to_grace() {
        let sw = Arc::new(index_switch(4, DEFAULT_REFRESH_INTERVAL_NS));
        let t = tenant(1);
        let t0 = 10 * NS_PER_HOUR;
        assert!(matches!(sw.route_write(t, t0).await, WriteRoute::Refused));
        sw.refresh(t, vec![gen0(4)], t0);
        assert!(matches!(sw.route_write(t, t0).await, WriteRoute::View(_)));
        assert!(matches!(
            sw.route_write(t, 11 * NS_PER_HOUR).await,
            WriteRoute::Grace(set) if set.len() == 4
        ));
        assert!(matches!(
            sw.route_write(t, 12 * NS_PER_HOUR).await,
            WriteRoute::Refused
        ));
    }

    /// A read whose task died reports no outcome. The write waiting for it is
    /// refused rather than left waiting, and the next write starts a new read
    /// instead of joining the dead one.
    ///
    /// Guard: `!read.is_dead()` in `start_refresh_at`. Without it the last
    /// write is refused too and no GET is issued.
    #[tokio::test(start_paused = true)]
    async fn a_read_whose_task_died_is_replaced() {
        let t = tenant(2);
        let t0 = 10 * NS_PER_HOUR;
        let key = provisioning_key(&t, Signal::Metrics);
        let store = crate::read_backoff::failing_then_passing_get_store(&key, 0);
        let sw = Arc::new(
            index_switch(4, DEFAULT_REFRESH_INTERVAL_NS).with_refresh_source(
                store.clone(),
                Signal::Metrics,
                Arc::new(SetClock(std::sync::atomic::AtomicI64::new(t0))),
            ),
        );
        let end = Arc::new(ReadEnd::default());
        let task = ReadTask(Arc::clone(&end));
        sw.lock().refreshing.insert(
            t,
            InFlightRead {
                issued_ns: t0,
                started: Instant::now(),
                end,
            },
        );
        let mut write = Box::pin(sw.route_write(t, t0));
        let waited = tokio::time::timeout(2 * STALE_VIEW_READ_WAIT, write.as_mut()).await;
        assert!(waited.is_err(), "no view to route on while the read runs");
        drop(task);
        assert!(matches!(write.await, WriteRoute::Refused));
        assert_eq!(store.sequence_progress(0), 0, "it had joined the read");

        assert!(matches!(sw.route_write(t, t0).await, WriteRoute::View(_)));
        assert_eq!(store.sequence_progress(0), 1);
    }

    /// Writes that wait for one read go on in the order they arrived. It fails
    /// against a `watch` channel, which wakes its receivers in random order.
    #[tokio::test(start_paused = true)]
    async fn writes_waiting_for_one_read_go_on_in_arrival_order() {
        const WRITES: usize = 64;
        let t = tenant(2);
        let t0 = 10 * NS_PER_HOUR;
        let key = provisioning_key(&t, Signal::Metrics);
        let store = crate::read_backoff::failing_then_passing_get_store(&key, 0);
        let sw = Arc::new(
            index_switch(4, DEFAULT_REFRESH_INTERVAL_NS).with_refresh_source(
                store.clone(),
                Signal::Metrics,
                Arc::new(SetClock(std::sync::atomic::AtomicI64::new(t0))),
            ),
        );
        let end = Arc::new(ReadEnd::default());
        sw.lock().refreshing.insert(
            t,
            InFlightRead {
                issued_ns: t0,
                started: Instant::now(),
                end: Arc::clone(&end),
            },
        );
        let went_on = Arc::new(Mutex::new(Vec::new()));
        let writes: Vec<_> = (0..WRITES)
            .map(|write| {
                let (sw, went_on) = (Arc::clone(&sw), Arc::clone(&went_on));
                tokio::spawn(async move {
                    let _ = sw.route_write(t, t0).await;
                    went_on.lock().expect("order lock").push(write);
                })
            })
            .collect();
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(
            went_on.lock().expect("order lock").is_empty(),
            "every write waits for the read"
        );
        end.finish(false);
        for write in writes {
            write.await.expect("write task");
        }
        assert_eq!(
            *went_on.lock().expect("order lock"),
            (0..WRITES).collect::<Vec<_>>()
        );
        assert_eq!(store.sequence_progress(0), 0, "they had joined the read");
    }

    /// A record whose bytes do not decode is a `Decode` failure, counted under
    /// `decode`, and a failed GET carries its store error class.
    #[tokio::test]
    async fn load_error_carries_its_cause() {
        use ravel_object_store::PutOptions;
        use ravel_object_store::fault::{FaultPlan, FaultStore, Op, Rule, ScriptedFault};
        use ravel_object_store::memory::MemoryStore;

        let t = tenant(5);
        let key = provisioning_key(&t, Signal::Metrics);
        let garbage = MemoryStore::new();
        garbage
            .put(&key, vec![0xff; 7].into(), PutOptions::default())
            .await
            .expect("put");
        let err = load_view(&garbage, Signal::Metrics, &t, 1)
            .await
            .expect_err("garbage does not decode");
        assert_eq!(err, GenerationLoadError::Decode);
        assert_eq!(err.cause(), ProvisioningReadCause::Decode);

        let timing_out = FaultStore::new(
            MemoryStore::new(),
            FaultPlan::empty().with_rule(Rule::new(Op::Get, ScriptedFault::Timeout)),
        );
        let err = load_view(&timing_out, Signal::Metrics, &t, 1)
            .await
            .expect_err("a timed-out GET fails");
        assert_eq!(err, GenerationLoadError::Store(StoreErrorClass::Timeout));
        assert_eq!(err.to_string(), "store GET failed (timeout)");

        let failures = Arc::new(ProvisioningReadFailures::default());
        let sw = Arc::new(
            index_switch(1, DEFAULT_REFRESH_INTERVAL_NS)
                .with_refresh_source(
                    Arc::new(garbage),
                    Signal::Metrics,
                    Arc::new(SetClock(std::sync::atomic::AtomicI64::new(0))),
                )
                .with_read_failures(Arc::clone(&failures)),
        );
        assert!(matches!(sw.route_write(t, 0).await, WriteRoute::Refused));
        assert_eq!((failures.store(), failures.decode()), (0, 1));
    }
}
