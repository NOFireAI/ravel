//! Process-wide in-flight ingest-request limit.
//!
//! One [`IngestConcurrencyController`] is built in [`crate::start`] and shared
//! (via `Arc`) into every `GatewayState`/`RemoteWriteState` built for the
//! public listener, the mTLS listener, and both the axum and tonic surfaces,
//! so a single `--max-inflight-ingest-requests` ceiling bounds gateway memory
//! regardless of which transport or listener a request arrives on. It covers
//! only the OTLP metrics/logs/traces and Remote Write ingest routes; query,
//! health, and `/metrics` are unaffected.
//!
//! Deliberately process-local: unlike `ravel_query::QueryAdmissionController`
//! (ADR-0061), which reconciles a fleet-wide ceiling through object storage,
//! this holds no durable state and coordinates nothing across processes. A
//! request that does not fit under this process's ceiling is shed
//! immediately, never queued (docs/consistency-model.md: "admission failures
//! ... reject before buffering"), so the caller's own retry/backoff decides
//! where the request lands next.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};

use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};

use crate::ingest_admission::HeadRefusalDrain;
use crate::ingest_hold::IngestHoldGate;

/// `--max-inflight-ingest-requests`: `Bounded(n)` caps process-wide in-flight
/// ingest requests at `n`; `Unlimited` (the flag's `0` value) disables the
/// gate, matching every other admission ceiling in this crate that spells
/// "no limit" as `0` rather than a sentinel `u64::MAX`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestConcurrencyLimit {
    Bounded(u64),
    Unlimited,
}

/// Process-wide admission gate over in-flight ingest requests. Backed by a
/// [`tokio::sync::Semaphore`] rather than the hand-rolled `Mutex<state>` shape
/// `ravel_query::QueryAdmissionController` uses, since a permit here needs no
/// custom release bookkeeping: `OwnedSemaphorePermit::drop` returns the slot
/// on every exit path (normal return, early error return, or panic) with no
/// help from the caller.
pub struct IngestConcurrencyController {
    /// `None` for `Unlimited`: no semaphore to acquire, so `try_admit` never
    /// sheds. `Some` holds the bound as the semaphore's starting permit count.
    semaphore: Option<Arc<Semaphore>>,
    shed_total: AtomicU64,
    head_refusal_drain: HeadRefusalDrain,
    /// `Arc`-wrapped so [`Self::ingest_hold_handle`] can hand the background
    /// detector task (`crate::ingest_hold::Detector::run`, spawned once in
    /// `crate::start`) its own owned clone to publish into, independent of
    /// this controller's own lifetime.
    ingest_hold: Arc<IngestHoldGate>,
    /// The maintenance CPU share's ingest activity (issue #3853): every
    /// [`Self::try_admit`] call, admitted or shed, is an ingest request.
    ingest_activity: Option<Arc<ravel_maintain::cpu_share::IngestActivity>>,
}

/// A held admission slot. Carries no reference back to the controller: the
/// wrapped [`OwnedSemaphorePermit`] already owns the `Arc<Semaphore>` it must
/// release into, so dropping this is sufficient and no manual `release()`
/// call is needed anywhere a permit goes out of scope.
#[derive(Debug)]
pub struct IngestPermit {
    _permit: Option<OwnedSemaphorePermit>,
}

/// The release handle for one request's [`IngestPermit`] (ADR-2793 decision
/// 4). Every clone shares one slot: the admission layer keeps a clone for the
/// request's lifetime and the handler takes another, so the permit is
/// returned either when the handler calls [`Self::release`] once its write is
/// enqueued, or when the last clone drops, whichever comes first. Dropping a
/// clone while another is alive never releases it, which is what lets a clone
/// sit in request extensions that tonic drops mid-handler.
#[derive(Debug, Clone, Default)]
pub struct IngestPermitHandle(Arc<Mutex<Option<IngestPermit>>>);

impl IngestPermitHandle {
    pub fn new(permit: IngestPermit) -> Self {
        IngestPermitHandle(Arc::new(Mutex::new(Some(permit))))
    }

    /// Empties the slot, returning the permit to the controller. Idempotent.
    pub fn release(&self) {
        let permit = self.slot().take();
        drop(permit);
    }

    /// Whether the slot still holds the permit.
    pub fn is_held(&self) -> bool {
        self.slot().is_some()
    }

    fn slot(&self) -> MutexGuard<'_, Option<IngestPermit>> {
        // The guarded value is an `Option` with no invariant a panicking
        // holder could have broken, so a poisoned lock is still usable.
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// The process-wide in-flight ceiling is reached. Never carries a reason
/// beyond this: there is exactly one thing this controller rejects for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("process in-flight ingest-request limit reached")]
pub struct IngestShed;

impl IngestConcurrencyController {
    /// A controller whose head hold is off.
    pub fn new(limit: IngestConcurrencyLimit) -> Self {
        Self::with_hold(limit, IngestHoldGate::default())
    }

    /// A controller that holds admitted requests at the head through `hold`.
    pub fn with_hold(limit: IngestConcurrencyLimit, hold: IngestHoldGate) -> Self {
        let semaphore = match limit {
            IngestConcurrencyLimit::Bounded(n) => Some(Arc::new(Semaphore::new(n as usize))),
            IngestConcurrencyLimit::Unlimited => None,
        };
        IngestConcurrencyController {
            semaphore,
            shed_total: AtomicU64::new(0),
            head_refusal_drain: HeadRefusalDrain::default(),
            ingest_hold: Arc::new(hold),
            ingest_activity: None,
        }
    }

    /// This controller, recording every ingest request on `activity`, the
    /// tracker the maintenance CPU share reads idle time from.
    pub fn with_ingest_activity(
        mut self,
        activity: Option<Arc<ravel_maintain::cpu_share::IngestActivity>>,
    ) -> Self {
        self.ingest_activity = activity;
        self
    }

    pub fn shared(limit: IngestConcurrencyLimit) -> Arc<Self> {
        Arc::new(Self::new(limit))
    }

    /// [`Self::with_hold`], shared.
    pub fn shared_with_hold(limit: IngestConcurrencyLimit, hold: IngestHoldGate) -> Arc<Self> {
        Arc::new(Self::with_hold(limit, hold))
    }

    /// Admits the caller immediately or sheds it: this never queues. Call
    /// this on the request head, before the body is read, before tenant
    /// resolution and before any per-signal admission check, so a shed
    /// request is never decoded or charged and reaches neither a shard channel
    /// nor a commit token. The HTTP layer then checks the shed request's
    /// credential, without the unauthorized hook or a rejected-request
    /// count, only to decide whether to read and
    /// discard its body before answering (`crate::ingest_admission`). The
    /// transport layers there call this for every ingest route; a handler
    /// takes a permit itself only when no layer did.
    pub fn try_admit(&self) -> Result<IngestPermit, IngestShed> {
        if let Some(activity) = &self.ingest_activity {
            activity.note_request();
        }
        let Some(semaphore) = &self.semaphore else {
            return Ok(IngestPermit { _permit: None });
        };
        match semaphore.clone().try_acquire_owned() {
            Ok(permit) => Ok(IngestPermit {
                _permit: Some(permit),
            }),
            Err(TryAcquireError::NoPermits) => {
                self.shed_total.fetch_add(1, Ordering::Relaxed);
                Err(IngestShed)
            }
            Err(TryAcquireError::Closed) => {
                unreachable!("this semaphore is never closed: no code path calls close()")
            }
        }
    }

    /// Cumulative sheds since process start, for the `/metrics` counter
    /// (`services/ravel-server/src/metrics.rs`).
    pub fn shed_total(&self) -> u64 {
        self.shed_total.load(Ordering::Relaxed)
    }

    /// The drain slots and undrained-refusal counts the HTTP ingest layer
    /// uses when it answers a shed request (`crate::ingest_admission`).
    pub fn head_refusal_drain(&self) -> &HeadRefusalDrain {
        &self.head_refusal_drain
    }

    /// ADR-3718's head hold and its counters: the congested flag is
    /// published by the background detector (`crate::ingest_hold::Detector`,
    /// spawned in `crate::start`), and every ingest admission path holds on
    /// it right after this same controller's `try_admit`.
    pub fn ingest_hold(&self) -> &IngestHoldGate {
        &self.ingest_hold
    }

    /// An owned clone of the hold gate, for the background detector task to
    /// publish into independent of this controller's own lifetime
    /// (`crate::start` spawns the detector with this, right after building
    /// the shared controller).
    pub fn ingest_hold_handle(&self) -> Arc<IngestHoldGate> {
        self.ingest_hold.clone()
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn admits_up_to_the_bound() {
        let controller = IngestConcurrencyController::new(IngestConcurrencyLimit::Bounded(2));
        let first = controller.try_admit().expect("first admit under bound");
        let second = controller.try_admit().expect("second admit under bound");
        assert_eq!(controller.shed_total(), 0);
        drop(first);
        drop(second);
    }

    #[test]
    fn sheds_the_request_over_the_bound() {
        let controller = IngestConcurrencyController::new(IngestConcurrencyLimit::Bounded(1));
        let _first = controller.try_admit().expect("first admit under bound");
        let second = controller.try_admit();
        assert_eq!(second.unwrap_err(), IngestShed);
        assert_eq!(controller.shed_total(), 1);
    }

    #[test]
    fn dropping_a_permit_frees_the_slot_for_the_next_admit() {
        let controller = IngestConcurrencyController::new(IngestConcurrencyLimit::Bounded(1));
        let first = controller.try_admit().expect("first admit under bound");
        assert!(controller.try_admit().is_err());
        drop(first);
        let second = controller.try_admit();
        assert!(second.is_ok());
        assert_eq!(controller.shed_total(), 1);
    }

    #[test]
    fn unlimited_never_sheds() {
        let controller = IngestConcurrencyController::new(IngestConcurrencyLimit::Unlimited);
        let permits: Vec<_> = (0..10_000)
            .map(|_| controller.try_admit().expect("unlimited never sheds"))
            .collect();
        assert_eq!(controller.shed_total(), 0);
        drop(permits);
    }

    #[test]
    fn handle_release_frees_the_slot_while_clones_are_alive() {
        let controller = IngestConcurrencyController::new(IngestConcurrencyLimit::Bounded(1));
        let handle = IngestPermitHandle::new(controller.try_admit().expect("admit under bound"));
        let layer_clone = handle.clone();
        assert!(controller.try_admit().is_err());
        handle.release();
        assert!(!layer_clone.is_held());
        let next = controller.try_admit().expect("released slot is free");
        drop(next);
        layer_clone.release();
        assert!(controller.try_admit().is_ok());
    }

    #[test]
    fn dropping_one_handle_clone_keeps_the_permit() {
        let controller = IngestConcurrencyController::new(IngestConcurrencyLimit::Bounded(1));
        let handle = IngestPermitHandle::new(controller.try_admit().expect("admit under bound"));
        let extension_clone = handle.clone();
        drop(extension_clone);
        assert!(handle.is_held());
        assert!(controller.try_admit().is_err());
        drop(handle);
        assert!(controller.try_admit().is_ok());
    }

    #[test]
    fn shed_counter_is_cumulative_across_repeated_sheds() {
        let controller = IngestConcurrencyController::new(IngestConcurrencyLimit::Bounded(1));
        let _held = controller.try_admit().expect("first admit under bound");
        for _ in 0..3 {
            assert!(controller.try_admit().is_err());
        }
        assert_eq!(controller.shed_total(), 3);
    }

    /// Issue #3853: every admission attempt, admitted or shed, is an ingest
    /// request for the maintenance CPU share's idle time.
    #[test]
    fn try_admit_records_ingest_activity_admitted_or_shed() {
        let clock = ravel_maintain::FixedClock::new(0);
        let activity = Arc::new(ravel_maintain::cpu_share::IngestActivity::new(Arc::new(
            clock.clone(),
        )));
        let controller = IngestConcurrencyController::new(IngestConcurrencyLimit::Bounded(1))
            .with_ingest_activity(Some(Arc::clone(&activity)));
        clock.set(10);
        let _held = controller.try_admit().expect("the only permit");
        assert_eq!(activity.idle_ns(), 0);
        clock.set(25);
        assert_eq!(activity.idle_ns(), 15);
        assert!(controller.try_admit().is_err());
        assert_eq!(activity.idle_ns(), 0);
    }
}
