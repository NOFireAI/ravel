//! Process-wide ingest buffer byte budget (ADR-0069 decision 1).
//!
//! Ravel's memory model is configuration-bounded per tenant and per query, but
//! nothing bounded the *sum* of buffered ingest state across tenants: each
//! per-(tenant, shard, signal) buffer may hold up to the memory backstop
//! ([`crate::config::buffer_memory_backstop_bytes`]: an eighth of this ceiling,
//! capped at 64 MiB and never below `target_bytes`), so the worst case grows
//! with active-tenant count and can exceed an 8 GB host's RAM before any
//! per-tenant limit trips (ADR-0069 Context). The backstop is derived from the
//! ceiling configured here, so raising or lowering `--max-ingest-buffer-bytes`
//! moves the per-buffer bound with it and no single buffer can take a large
//! share of the budget. [`IngestByteBudget`] is the one
//! process-wide gauge that bounds it: a request's estimated buffered bytes are
//! charged at admission (after decode, before buffering), and refunded when the
//! flush that held them completes or fails.
//!
//! # Charge / refund ownership
//!
//! [`IngestByteBudget::try_charge`] performs both the ceiling check and the
//! charge in one atomic step and hands back an [`IngestByteCharge`] guard. The
//! guard refunds the exact charged amount on `Drop`, once, no matter how the
//! bytes stop being held: a normal flush completion, an abandoned or failed
//! flush, a series-id-collision rejection, a stale-provisioning early return,
//! or a panic on the flush task. Because every refund is exactly what its guard
//! holds, the gauge returns to its baseline once every in-flight flush has
//! drained, under both rules below.
//!
//! [`crate::IngestBudgetRefund`] chooses which guard a request's shard messages
//! carry. Both rules check and charge the request once, whole, and a shard
//! buffer holds the guards it was sent until its flush ends:
//!
//! - `Request`, the default: every message carries a clone of one guard
//!   (`Arc`). The refund fires when the last clone drops, i.e. when the last
//!   flush holding any of the request's bytes has ended.
//! - `ShardPiece` (ADR-5567 decision 1): the guard is divided into one guard
//!   for each message, in proportion to the bytes each shard is sent
//!   (`IngestByteCharge::split`). Each part is refunded when the flush holding
//!   that shard's bytes ends, whatever the request's other shards do.
//!
//! `ShardCharges` makes that choice for all three routers. A router that
//! returns early drops what it has not sent: its own clone, or the unsent
//! parts. Rows handed back to another shard set carry a clone of every guard of
//! their buffer, so there a part is refunded when the last target has flushed.
//!
//! Deliberately process-local, like [`crate::AdmissionController`]'s per-process
//! caps and unlike the fleet-reconciled query admission (ADR-0061): it holds no
//! durable state and coordinates nothing across processes. With N ingest
//! replicas the fleet-wide effective ceiling is N times the configured one.
//!
//! # Waiting charges (ADR-2614 decision 5)
//!
//! The server sheds at the ceiling; the bulk loader cannot, because its input
//! is a file it must finish. [`IngestByteBudget::charge_waiting`] and
//! [`IngestByteCharge::resize_waiting`] block the calling thread until the
//! bytes fit instead of shedding. One charge larger than the whole ceiling is
//! admitted once nothing else is held, so a waiter can always make progress;
//! [`IngestByteBudget::peak_bytes`] records the highest gauge reading, which
//! exceeds the ceiling only in that case and by the flush charges below.
//! [`IngestByteBudget::take_recent_peak`] is the same mark since the last take.
//!
//! # Flush charges (ADR-5699)
//!
//! A log flush that copies declared body paths into columns builds cells the
//! admission charge does not count, because which paths a tenant declares is
//! known only when the flush resolves its config. It charges them on this gauge
//! while it encodes (`charge_for_flush`), without shedding or waiting.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use crate::config::IngestBudgetRefund;

/// Upper bound on one condvar wait in [`IngestByteBudget::wait_for_room`]. The
/// wake-up protocol does not lose notifications; the bound only keeps a waiter
/// re-checking if it ever did.
const WAIT_RECHECK: Duration = Duration::from_millis(100);

/// `--max-ingest-buffer-bytes`: `Bounded(n)` caps the process-wide sum of
/// estimated buffered ingest bytes at `n`; `Unlimited` (the flag's `0` value)
/// disables the ceiling, matching every other admission ceiling in this crate
/// that spells "no limit" as `0` rather than a sentinel `u64::MAX`. A charge
/// still updates the gauge under `Unlimited`, so the `ravel_ingest_buffer_bytes`
/// metric stays meaningful for capacity planning even with the ceiling off.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestByteBudgetLimit {
    Bounded(u64),
    Unlimited,
}

/// The process-wide ceiling was reached: charging this request's estimated
/// bytes would push the gauge past the configured ceiling. Carries no reason
/// beyond this; there is exactly one thing this budget sheds for. The gateway
/// maps it to HTTP 429 with a fixed `Retry-After` (a slot frees as soon as any
/// in-flight flush completes, so there is no per-caller refill estimate to
/// surface, the same shape the in-flight shed uses) or gRPC
/// `RESOURCE_EXHAUSTED`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("process ingest buffer byte budget reached")]
pub struct IngestByteShed;

/// Process-wide gauge over estimated buffered ingest bytes (ADR-0069).
///
/// One instance is built in `services/ravel-server` at startup and shared (via
/// `Arc`) into every ingest router -- metrics, logs, and spans -- so a single
/// `--max-ingest-buffer-bytes` ceiling bounds the sum across all signals and
/// tenants regardless of which pipeline a request lands in.
#[derive(Debug)]
pub struct IngestByteBudget {
    /// `None` for `Unlimited`: the gauge still tracks, but `try_charge` never
    /// sheds.
    limit: Option<u64>,
    /// Currently-held estimated buffered bytes: incremented by a successful
    /// charge, decremented by the matching refund on `IngestByteCharge::drop`.
    in_flight: AtomicU64,
    /// Cumulative sheds since process start, for the `/metrics` counter.
    shed_total: AtomicU64,
    /// Highest `in_flight` reading any charge or resize produced.
    peak: AtomicU64,
    /// Highest `in_flight` value any charge or resize produced since
    /// [`Self::take_recent_peak`] last reset it.
    recent_peak: AtomicU64,
    /// Threads blocked in [`Self::wait_for_room`].
    waiters: AtomicUsize,
    /// Cumulative count of charges and resizes that had to block.
    waits_total: AtomicU64,
    /// Held by a waiter between its check and its wait, and by a refund
    /// before it notifies, so a refund cannot slip between the two.
    wake_lock: Mutex<()>,
    wake: Condvar,
}

impl IngestByteBudget {
    pub fn new(limit: IngestByteBudgetLimit) -> Self {
        IngestByteBudget {
            limit: match limit {
                IngestByteBudgetLimit::Bounded(n) => Some(n),
                IngestByteBudgetLimit::Unlimited => None,
            },
            in_flight: AtomicU64::new(0),
            shed_total: AtomicU64::new(0),
            peak: AtomicU64::new(0),
            recent_peak: AtomicU64::new(0),
            waiters: AtomicUsize::new(0),
            waits_total: AtomicU64::new(0),
            wake_lock: Mutex::new(()),
            wake: Condvar::new(),
        }
    }

    pub fn shared(limit: IngestByteBudgetLimit) -> Arc<Self> {
        Arc::new(Self::new(limit))
    }

    /// Atomically checks the ceiling and, if `bytes` fit, charges them,
    /// returning an [`IngestByteCharge`] guard that refunds exactly `bytes` on
    /// `Drop`. On a ceiling breach nothing is charged, the shed counter is
    /// incremented, and [`IngestByteShed`] is returned so the caller sheds the
    /// request before any buffering.
    ///
    /// Under `Unlimited` the charge always succeeds and the gauge is still
    /// updated. A `bytes == 0` charge always succeeds (an empty request), and
    /// its guard's refund is a no-op.
    pub fn try_charge(self: &Arc<Self>, bytes: u64) -> Result<IngestByteCharge, IngestByteShed> {
        let charged_to = match self.limit {
            None => self
                .in_flight
                .fetch_add(bytes, Ordering::AcqRel)
                .saturating_add(bytes),
            Some(limit) => {
                let mut current = self.in_flight.load(Ordering::Acquire);
                loop {
                    // saturating_add: an adversarial estimate near u64::MAX
                    // must shed, never wrap past the ceiling.
                    let next = current.saturating_add(bytes);
                    if next > limit {
                        self.shed_total.fetch_add(1, Ordering::Relaxed);
                        return Err(IngestByteShed);
                    }
                    match self.in_flight.compare_exchange_weak(
                        current,
                        next,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => break next,
                        Err(observed) => current = observed,
                    }
                }
            }
        };
        self.note_peak(charged_to);
        Ok(IngestByteCharge {
            budget: Arc::clone(self),
            bytes,
        })
    }

    /// Charges `bytes`, blocking the calling thread until they fit under the
    /// ceiling instead of shedding. A charge larger than the ceiling is
    /// admitted once nothing else is held. Never call this from an async task:
    /// it parks the thread, and the refunds it waits for may need that thread.
    pub fn charge_waiting(self: &Arc<Self>, bytes: u64) -> IngestByteCharge {
        self.wait_for_room(bytes, 0);
        IngestByteCharge {
            budget: Arc::clone(self),
            bytes,
        }
    }

    /// Charges `bytes` whatever the ceiling, neither shedding nor waiting, for
    /// memory a flush needs in order to finish: refusing it would drop rows
    /// already admitted, and waiting for it could wait on the flush's own
    /// charges. The gauge can pass the ceiling by it, and [`Self::try_charge`]
    /// sheds new writes until it is back under.
    pub(crate) fn charge_for_flush(self: &Arc<Self>, bytes: u64) -> IngestByteCharge {
        let held_before = self.in_flight.fetch_add(bytes, Ordering::AcqRel);
        self.note_peak(held_before.saturating_add(bytes));
        IngestByteCharge {
            budget: Arc::clone(self),
            bytes,
        }
    }

    /// Adds `bytes` to the gauge once `in_flight + bytes` fits under the
    /// ceiling, or once the gauge holds no more than `own` (the caller's
    /// already-held bytes, so a resize of the only held charge never waits on
    /// itself).
    fn wait_for_room(&self, bytes: u64, own: u64) {
        let Some(limit) = self.limit else {
            let held_before = self.in_flight.fetch_add(bytes, Ordering::AcqRel);
            self.note_peak(held_before.saturating_add(bytes));
            return;
        };
        let admit = |current: u64| current.saturating_add(bytes) <= limit || current <= own;
        let mut guard = None;
        let mut current = self.in_flight.load(Ordering::Acquire);
        let charged_to = loop {
            if admit(current) {
                let next = current.saturating_add(bytes);
                match self.in_flight.compare_exchange_weak(
                    current,
                    next,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => break next,
                    Err(observed) => {
                        current = observed;
                        continue;
                    }
                }
            }
            match guard.take() {
                None => {
                    // Register, take the lock, and re-check before waiting: a
                    // refund that lands after this re-check must take the
                    // lock to notify, which it cannot do until the wait below
                    // has released it.
                    self.waiters.fetch_add(1, Ordering::SeqCst);
                    self.waits_total.fetch_add(1, Ordering::Relaxed);
                    guard = Some(self.wake_lock.lock().unwrap_or_else(|e| e.into_inner()));
                }
                Some(held) => {
                    let (held, _) = self
                        .wake
                        .wait_timeout(held, WAIT_RECHECK)
                        .unwrap_or_else(|e| e.into_inner());
                    guard = Some(held);
                }
            }
            current = self.in_flight.load(Ordering::SeqCst);
        };
        if guard.is_some() {
            self.waiters.fetch_sub(1, Ordering::SeqCst);
        }
        drop(guard);
        self.note_peak(charged_to);
    }

    /// Raises both high-water marks for a charge that took the gauge to
    /// `charged_to`. Called after the gauge has moved, which
    /// [`Self::take_recent_peak`] relies on. The recent mark is raised to
    /// `charged_to` and not to a new reading, which the refund of another
    /// charge can already have lowered.
    fn note_peak(&self, charged_to: u64) {
        self.peak
            .fetch_max(self.in_flight.load(Ordering::Acquire), Ordering::AcqRel);
        self.recent_peak.fetch_max(charged_to, Ordering::AcqRel);
    }

    /// Takes the highest gauge value since the last take and starts the next
    /// one from what is held now.
    ///
    /// No charge is lost to a take that runs beside it. A charge moves the
    /// gauge and then raises the mark; a take empties the mark and then raises
    /// it to the gauge. The mark is one atomic, so the charge's raise comes
    /// before the take's swap or after it:
    ///
    /// - before: the value returned has the charge. The swap also saw the
    ///   gauge move, so the raise below carries the charge into the next value
    ///   while it is still held.
    /// - after: the next value has it.
    ///
    /// Reading the gauge before the swap would break the first case: a charge
    /// that lands between the two would be held all through the next interval
    /// and be missing from its value. In this order a charge refunded right
    /// after the gauge is read can be counted twice, never zero times.
    pub fn take_recent_peak(&self) -> u64 {
        let taken = self.recent_peak.swap(0, Ordering::AcqRel);
        self.recent_peak
            .fetch_max(self.in_flight.load(Ordering::Acquire), Ordering::AcqRel);
        taken
    }

    /// What [`Self::take_recent_peak`] would return now, left in place. Too low
    /// while a take on another thread is between its two steps, so a caller
    /// that shows this value keeps the two apart with a lock of its own.
    pub fn recent_peak_bytes(&self) -> u64 {
        self.recent_peak.load(Ordering::Acquire)
    }

    /// The highest gauge reading since construction. Under a bounded ceiling
    /// it exceeds the ceiling only when a single waiting charge larger than the
    /// ceiling was admitted alone, or by what flushes in progress charged for
    /// the body-path columns they were building.
    pub fn peak_bytes(&self) -> u64 {
        self.peak.load(Ordering::Acquire)
    }

    /// Threads currently blocked in [`Self::charge_waiting`] or
    /// [`IngestByteCharge::resize_waiting`].
    pub fn waiting(&self) -> usize {
        self.waiters.load(Ordering::SeqCst)
    }

    /// How many [`Self::charge_waiting`] or [`IngestByteCharge::resize_waiting`]
    /// calls found no room and registered to wait, since construction. One
    /// that registers counts even if its re-check under the lock admits it
    /// before it parks.
    pub fn waits_total(&self) -> u64 {
        self.waits_total.load(Ordering::Relaxed)
    }

    /// Estimated buffered bytes currently held, for the
    /// `ravel_ingest_buffer_bytes` gauge on `/metrics`.
    pub fn in_flight_bytes(&self) -> u64 {
        self.in_flight.load(Ordering::Acquire)
    }

    /// The configured ceiling, or `None` when unlimited. For `/metrics` and
    /// operational visibility.
    pub fn ceiling(&self) -> Option<u64> {
        self.limit
    }

    /// The configured ceiling in the form the callers configured it, for a
    /// router to publish to its shard actors via [`BufferBudgetCeiling`].
    pub(crate) fn limit(&self) -> IngestByteBudgetLimit {
        match self.limit {
            Some(n) => IngestByteBudgetLimit::Bounded(n),
            None => IngestByteBudgetLimit::Unlimited,
        }
    }

    /// Cumulative requests shed at the ceiling since process start, for the
    /// `ravel_ingest_buffer_shed_total` counter on `/metrics`.
    pub fn shed_total(&self) -> u64 {
        self.shed_total.load(Ordering::Relaxed)
    }

    fn refund(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        // A refund can never take the gauge below zero: every refund matches a
        // prior successful charge of the same amount. `fetch_sub` on an
        // unsigned atomic would wrap on an accounting bug, so guard against it
        // rather than corrupt the gauge into a huge value that sheds forever.
        let mut current = self.in_flight.load(Ordering::Acquire);
        loop {
            let next = current.saturating_sub(bytes);
            debug_assert!(
                current >= bytes,
                "ingest byte budget refund {bytes} exceeds in-flight {current}"
            );
            match self.in_flight.compare_exchange_weak(
                current,
                next,
                Ordering::SeqCst,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(observed) => current = observed,
            }
        }
        if self.waiters.load(Ordering::SeqCst) > 0 {
            let _held = self.wake_lock.lock().unwrap_or_else(|e| e.into_inner());
            self.wake.notify_all();
        }
    }
}

/// The configured ceiling, shared live with every shard actor of one router so
/// the per-buffer memory backstop
/// ([`crate::config::buffer_memory_backstop_bytes`]) can be a fraction of the
/// limit an operator actually set rather than of the default.
///
/// It is a shared cell rather than a plain value because the budget arrives
/// after the actors exist: [`crate::IngestRouter::new`] spawns the shard-actor
/// factory, and `services/ravel-server` installs the configured budget
/// afterwards with `with_budget`. Every actor clones this cell and reads it at
/// trigger time, so the install order does not matter and a later generation's
/// actors see the same value.
///
/// `u64::MAX` encodes [`IngestByteBudgetLimit::Unlimited`]. That makes
/// `Bounded(u64::MAX)` indistinguishable from `Unlimited`, which costs nothing:
/// the backstop is capped well below an eighth of `u64::MAX`, so both spellings
/// derive the identical backstop.
#[derive(Debug, Clone)]
pub(crate) struct BufferBudgetCeiling(Arc<AtomicU64>);

/// The `Unlimited` encoding for [`BufferBudgetCeiling`].
const CEILING_UNLIMITED: u64 = u64::MAX;

impl BufferBudgetCeiling {
    pub(crate) fn unlimited() -> Self {
        BufferBudgetCeiling(Arc::new(AtomicU64::new(CEILING_UNLIMITED)))
    }

    pub(crate) fn set(&self, limit: IngestByteBudgetLimit) {
        let encoded = match limit {
            IngestByteBudgetLimit::Bounded(n) => n,
            IngestByteBudgetLimit::Unlimited => CEILING_UNLIMITED,
        };
        self.0.store(encoded, Ordering::Relaxed);
    }

    pub(crate) fn get(&self) -> IngestByteBudgetLimit {
        match self.0.load(Ordering::Relaxed) {
            CEILING_UNLIMITED => IngestByteBudgetLimit::Unlimited,
            n => IngestByteBudgetLimit::Bounded(n),
        }
    }
}

/// A held charge against an [`IngestByteBudget`]. Refunds its exact bytes on
/// `Drop`, exactly once. A router shares it between a request's shard messages
/// via `Arc`, or splits it into one guard for each (the module header has both
/// rules).
///
/// This is why no ingest path needs an explicit refund call: the guard's `Drop`
/// covers every exit -- flush success, flush abandonment, a fail-loud
/// collision rejection, a stale-provisioning early return, or a panic that
/// drops a flush task's future.
#[derive(Debug)]
pub struct IngestByteCharge {
    budget: Arc<IngestByteBudget>,
    bytes: u64,
}

impl IngestByteCharge {
    /// The charged amount, for tests and diagnostics.
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// The budget this charge is held against.
    pub fn budget(&self) -> &Arc<IngestByteBudget> {
        &self.budget
    }

    /// Changes the charged amount to `bytes`, for a charge taken on an
    /// estimate and corrected once the real size is known. Shrinking refunds
    /// the difference at once. Growing blocks the calling thread, as
    /// [`IngestByteBudget::charge_waiting`] does, until the difference fits or
    /// this charge is the only one held.
    pub fn resize_waiting(&mut self, bytes: u64) {
        if bytes < self.bytes {
            self.budget.refund(self.bytes - bytes);
        } else if bytes > self.bytes {
            self.budget.wait_for_room(bytes - self.bytes, self.bytes);
        }
        self.bytes = bytes;
    }

    /// Divides this charge into one guard for each weight, without touching the
    /// gauge. Every part but the last is `bytes * weight / total`, rounded down
    /// (0 when the weights sum to 0); the last is the rest, so the parts add up
    /// to the charge. With no weights the charge is refunded.
    pub(crate) fn split(mut self, weights: &[u64]) -> Vec<IngestByteCharge> {
        let Some((_, all_but_last)) = weights.split_last() else {
            return Vec::new();
        };
        let bytes = std::mem::take(&mut self.bytes);
        let total: u128 = weights.iter().map(|&weight| u128::from(weight)).sum();
        let part = |bytes| IngestByteCharge {
            budget: Arc::clone(&self.budget),
            bytes,
        };
        let mut rest = bytes;
        let mut parts = Vec::with_capacity(weights.len());
        for &weight in all_but_last {
            let share = (u128::from(bytes) * u128::from(weight))
                .checked_div(total)
                .unwrap_or(0) as u64;
            rest -= share;
            parts.push(part(share));
        }
        parts.push(part(rest));
        parts
    }
}

impl Drop for IngestByteCharge {
    fn drop(&mut self) {
        self.budget.refund(self.bytes);
    }
}

/// The guards for one request's shard messages, in the order a router sends
/// them. Parts not taken are refunded when this drops.
#[derive(Debug)]
pub(crate) enum ShardCharges {
    /// [`IngestBudgetRefund::Request`]: every message gets a clone.
    Shared(Arc<IngestByteCharge>),
    /// [`IngestBudgetRefund::ShardPiece`]: each message takes its own part.
    Split(std::vec::IntoIter<IngestByteCharge>),
}

impl ShardCharges {
    /// Divides `charge` by `rule`. `weights` gives one weight for each message,
    /// in send order, and is called only when the charge is split.
    pub(crate) fn new(
        rule: IngestBudgetRefund,
        charge: IngestByteCharge,
        weights: impl FnOnce() -> Vec<u64>,
    ) -> Self {
        match rule {
            IngestBudgetRefund::Request => ShardCharges::Shared(Arc::new(charge)),
            IngestBudgetRefund::ShardPiece => {
                ShardCharges::Split(charge.split(&weights()).into_iter())
            }
        }
    }

    /// The guard for the next message; `None` only past the last weight.
    pub(crate) fn take_next(&mut self) -> Option<Arc<IngestByteCharge>> {
        match self {
            ShardCharges::Shared(charge) => Some(Arc::clone(charge)),
            ShardCharges::Split(parts) => parts.next().map(Arc::new),
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn charge_updates_gauge_and_refund_on_drop_returns_to_baseline() {
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Bounded(1_000));
        assert_eq!(budget.in_flight_bytes(), 0);
        let charge = budget.try_charge(400).expect("under ceiling");
        assert_eq!(budget.in_flight_bytes(), 400);
        drop(charge);
        assert_eq!(budget.in_flight_bytes(), 0, "refund returns to baseline");
    }

    #[test]
    fn charge_at_the_ceiling_is_admitted_over_it_is_shed() {
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Bounded(1_000));
        let _held = budget.try_charge(1_000).expect("exactly at ceiling admits");
        assert_eq!(budget.in_flight_bytes(), 1_000);
        let shed = budget.try_charge(1).expect_err("one byte over sheds");
        assert_eq!(shed, IngestByteShed);
        assert_eq!(budget.shed_total(), 1);
        // A shed request charged nothing: the gauge is untouched.
        assert_eq!(budget.in_flight_bytes(), 1_000);
    }

    #[test]
    fn released_charge_frees_room_for_the_next() {
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Bounded(1_000));
        let first = budget.try_charge(1_000).expect("at ceiling");
        assert!(budget.try_charge(1).is_err());
        drop(first);
        let _second = budget.try_charge(1_000).expect("room freed after refund");
        assert_eq!(budget.in_flight_bytes(), 1_000);
    }

    #[test]
    fn unlimited_never_sheds_but_still_tracks_the_gauge() {
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Unlimited);
        let charges: Vec<_> = (0..1_000)
            .map(|_| budget.try_charge(1_000_000).expect("unlimited never sheds"))
            .collect();
        assert_eq!(budget.in_flight_bytes(), 1_000 * 1_000_000);
        assert_eq!(budget.shed_total(), 0);
        drop(charges);
        assert_eq!(budget.in_flight_bytes(), 0);
    }

    #[test]
    fn shed_counter_is_cumulative() {
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Bounded(10));
        let _held = budget.try_charge(10).expect("at ceiling");
        for _ in 0..5 {
            assert!(budget.try_charge(1).is_err());
        }
        assert_eq!(budget.shed_total(), 5);
    }

    #[test]
    fn zero_byte_charge_is_a_noop_guard() {
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Bounded(10));
        let charge = budget.try_charge(0).expect("zero always admits");
        assert_eq!(charge.bytes(), 0);
        assert_eq!(budget.in_flight_bytes(), 0);
        drop(charge);
        assert_eq!(budget.in_flight_bytes(), 0);
    }

    #[test]
    fn charges_are_shared_and_refund_only_when_the_last_clone_drops() {
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Bounded(1_000));
        let charge = Arc::new(budget.try_charge(300).expect("under ceiling"));
        let clone_a = Arc::clone(&charge);
        let clone_b = Arc::clone(&charge);
        assert_eq!(budget.in_flight_bytes(), 300);
        drop(charge);
        drop(clone_a);
        assert_eq!(budget.in_flight_bytes(), 300, "held while a clone survives");
        drop(clone_b);
        assert_eq!(budget.in_flight_bytes(), 0, "refunded on last clone drop");
    }

    /// Splitting moves neither the gauge nor the peak, and each part refunds
    /// its own bytes once, in whatever order the parts drop.
    #[test]
    fn split_parts_sum_to_the_charge_and_refund_once() {
        let cases: [(&[u64], &[u64]); 5] = [
            (&[250, 250, 250, 250], &[250, 250, 250, 250]),
            (&[1, 1, 1], &[333, 333, 334]),
            (&[0, 0, 0], &[0, 0, 1_000]),
            (&[u64::MAX, u64::MAX], &[500, 500]),
            (&[], &[]),
        ];
        // Each picks the index of the next part to drop, of `n` left.
        let orders: [fn(usize) -> usize; 3] = [|_| 0, |n| n - 1, |n| n / 2];
        for (weights, want) in cases {
            for (i, next) in orders.into_iter().enumerate() {
                let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Bounded(2_000));
                let other = budget.try_charge(7).expect("under ceiling");
                let charge = budget.try_charge(1_000).expect("under ceiling");
                let mut parts = charge.split(weights);
                let bytes: Vec<u64> = parts.iter().map(IngestByteCharge::bytes).collect();
                assert_eq!(bytes, want, "parts by {weights:?}");

                let mut gauge = 7 + want.iter().sum::<u64>();
                assert_eq!(budget.in_flight_bytes(), gauge, "split by {weights:?}");
                while !parts.is_empty() {
                    let part = parts.swap_remove(next(parts.len()));
                    gauge -= part.bytes();
                    drop(part);
                    assert_eq!(budget.in_flight_bytes(), gauge, "{weights:?}, order {i}");
                }
                assert_eq!(budget.in_flight_bytes(), 7, "only the other charge is left");
                assert_eq!(budget.peak_bytes(), 1_007);
                drop(other);
                assert_eq!(budget.in_flight_bytes(), 0);
            }
        }
    }

    /// Spins until `n` threads are parked in the budget's wait, which is the
    /// proof a charge blocked rather than a timing guess.
    fn await_waiters(budget: &IngestByteBudget, n: usize) {
        while budget.waiting() != n {
            std::thread::yield_now();
        }
    }

    #[test]
    fn charge_waiting_blocks_until_a_refund_makes_room() {
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Bounded(1_000));
        let held = budget.try_charge(700).expect("under ceiling");
        let waiter = {
            let budget = Arc::clone(&budget);
            std::thread::spawn(move || budget.charge_waiting(400))
        };
        await_waiters(&budget, 1);
        assert_eq!(
            budget.in_flight_bytes(),
            700,
            "the waiter charged nothing yet"
        );
        drop(held);
        let charge = waiter.join().expect("waiter thread");
        assert_eq!(charge.bytes(), 400);
        assert_eq!(budget.in_flight_bytes(), 400);
        assert_eq!(budget.waiting(), 0);
        assert_eq!(budget.waits_total(), 1, "the blocked charge is counted");
        assert_eq!(budget.shed_total(), 0, "waiting never sheds");
    }

    #[test]
    fn charge_larger_than_the_ceiling_is_admitted_alone() {
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Bounded(1_000));
        let held = budget.try_charge(1).expect("under ceiling");
        let waiter = {
            let budget = Arc::clone(&budget);
            std::thread::spawn(move || budget.charge_waiting(5_000))
        };
        await_waiters(&budget, 1);
        drop(held);
        let big = waiter.join().expect("waiter thread");
        assert_eq!(budget.in_flight_bytes(), 5_000);
        assert_eq!(budget.peak_bytes(), 5_000);
        drop(big);
        assert_eq!(budget.in_flight_bytes(), 0);
    }

    /// A flush charge is never refused and never waits, sheds the next write
    /// while it holds the gauge over the ceiling, and refunds what it charged.
    #[test]
    fn a_flush_charge_passes_the_ceiling_and_sheds_new_writes_until_refunded() {
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Bounded(1_000));
        let payload = budget.try_charge(900).expect("under ceiling");
        let cells = budget.charge_for_flush(300);
        assert_eq!(budget.in_flight_bytes(), 1_200);
        assert_eq!(budget.peak_bytes(), 1_200);
        assert_eq!(
            budget.shed_total(),
            0,
            "the flush charge itself never sheds"
        );
        assert!(budget.try_charge(1).is_err());
        drop(cells);
        assert_eq!(budget.in_flight_bytes(), 900);
        let _next = budget.try_charge(100).expect("room again");
        drop(payload);
    }

    #[test]
    fn resize_shrink_refunds_and_wakes_a_waiter() {
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Bounded(1_000));
        let mut estimate = budget.charge_waiting(1_000);
        let waiter = {
            let budget = Arc::clone(&budget);
            std::thread::spawn(move || budget.charge_waiting(600))
        };
        await_waiters(&budget, 1);
        estimate.resize_waiting(300);
        let second = waiter.join().expect("waiter thread");
        assert_eq!(budget.in_flight_bytes(), 900);
        drop(estimate);
        drop(second);
        assert_eq!(
            budget.in_flight_bytes(),
            0,
            "resized charge refunds its new size"
        );
    }

    #[test]
    fn resize_grow_waits_for_room_but_not_on_itself() {
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Bounded(1_000));
        // Alone, a grow past the ceiling never waits on its own bytes.
        let mut alone = budget.charge_waiting(400);
        alone.resize_waiting(1_500);
        assert_eq!(budget.in_flight_bytes(), 1_500);
        drop(alone);

        let other = budget.try_charge(500).expect("under ceiling");
        let grower = {
            let budget = Arc::clone(&budget);
            std::thread::spawn(move || {
                let mut charge = budget.charge_waiting(400);
                charge.resize_waiting(800);
                charge
            })
        };
        await_waiters(&budget, 1);
        assert_eq!(
            budget.in_flight_bytes(),
            900,
            "grow waits; base charge held"
        );
        drop(other);
        let grown = grower.join().expect("grower thread");
        assert_eq!(grown.bytes(), 800);
        assert_eq!(budget.in_flight_bytes(), 800);
    }

    #[test]
    fn peak_tracks_the_highest_gauge_reading() {
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Bounded(1_000));
        let a = budget.charge_waiting(300);
        let b = budget.try_charge(600).expect("under ceiling");
        drop(a);
        let _c = budget.charge_waiting(100);
        assert_eq!(budget.peak_bytes(), 900);
        assert_eq!(budget.waits_total(), 0, "no charge here had to wait");
        drop(b);
        assert_eq!(budget.peak_bytes(), 900, "a refund never lowers the peak");
    }

    /// E6. Each take returns the highest gauge value since the one before it,
    /// and the next one starts from what is still held.
    #[test]
    fn buffer_high_water_mark_is_taken_and_reset() {
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Bounded(1_000));
        assert_eq!(budget.take_recent_peak(), 0);

        let held = budget.try_charge(300).expect("under ceiling");
        let gone = budget.try_charge(600).expect("under ceiling");
        drop(gone);
        assert_eq!(budget.recent_peak_bytes(), 900, "a look takes nothing");
        assert_eq!(budget.take_recent_peak(), 900);
        assert_eq!(budget.take_recent_peak(), 300, "300 is still held");
        assert!(budget.try_charge(701).is_err());
        assert_eq!(budget.take_recent_peak(), 300, "a refusal raises nothing");

        drop(budget.charge_waiting(150));
        assert_eq!(budget.take_recent_peak(), 450);
        drop(budget.charge_for_flush(900));
        assert_eq!(budget.take_recent_peak(), 1_200);
        let mut resized = budget.charge_waiting(100);
        resized.resize_waiting(250);
        resized.resize_waiting(50);
        assert_eq!(budget.take_recent_peak(), 550);
        assert_eq!(budget.take_recent_peak(), 350);

        drop((held, resized));
        assert_eq!(budget.take_recent_peak(), 350, "held since the last take");
        assert_eq!(budget.take_recent_peak(), 0);
        assert_eq!(budget.peak_bytes(), 1_200, "the peak since start stays");

        let unlimited = IngestByteBudget::shared(IngestByteBudgetLimit::Unlimited);
        drop(unlimited.try_charge(70).expect("no ceiling"));
        assert_eq!(unlimited.take_recent_peak(), 70);
        drop(unlimited.charge_waiting(80));
        assert_eq!(unlimited.take_recent_peak(), 80);
    }

    /// Takes that run beside short charges: once a charge has ended, a value
    /// taken so far is at least that charge.
    #[test]
    fn a_take_beside_a_charge_does_not_lose_it() {
        const ROUNDS: u64 = 20_000;
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Unlimited);
        let ended = AtomicU64::new(0);
        let mut highest_taken = 0;
        std::thread::scope(|scope| {
            scope.spawn(|| {
                // Each charge is larger than every one before it.
                for bytes in 1..=ROUNDS {
                    drop(budget.try_charge(bytes).expect("no ceiling"));
                    ended.store(bytes, Ordering::SeqCst);
                }
            });
            loop {
                let ended = ended.load(Ordering::SeqCst);
                highest_taken = budget.take_recent_peak().max(highest_taken);
                assert!(highest_taken >= ended, "{ended} is in no value");
                if ended == ROUNDS {
                    break;
                }
            }
        });
    }

    /// Takes that run beside a charge that stays: every value taken while it is
    /// held has it, also the one after a take that overlapped the charge.
    #[test]
    fn a_held_charge_is_in_every_value_taken_after_it() {
        const ROUNDS: u64 = 5_000;
        const DONE: u64 = u64::MAX;
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Unlimited);
        let (held, takes) = (AtomicU64::new(0), AtomicU64::new(0));
        let (mut checked, mut missed) = (0, 0);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                for bytes in 1..=ROUNDS {
                    let charge = budget.try_charge(bytes).expect("no ceiling");
                    held.store(bytes, Ordering::SeqCst);
                    let seen = takes.load(Ordering::SeqCst);
                    while takes.load(Ordering::SeqCst) < seen + 2 {
                        std::thread::yield_now();
                    }
                    held.store(0, Ordering::SeqCst);
                    drop(charge);
                }
                held.store(DONE, Ordering::SeqCst);
            });
            loop {
                let before = held.load(Ordering::SeqCst);
                if before == DONE {
                    break;
                }
                let taken = budget.take_recent_peak();
                if before != 0 && held.load(Ordering::SeqCst) == before {
                    checked += 1;
                    missed += u64::from(taken < before);
                }
                takes.fetch_add(1, Ordering::SeqCst);
            }
        });
        assert!(checked >= ROUNDS, "{checked} takes inside a held charge");
        assert_eq!(missed, 0, "of {checked}");
    }
}
