//! The compaction claims a process holds now (ADR-5647 decision 6).
//!
//! A [`HeldClaims`] is handed to each [`crate::claim_guard::ClaimGuard`] built
//! with [`crate::claim_guard::ClaimGuard::with_held_claims`], which keeps its
//! own entry current. Reading the table issues no store request.
//!
//! The table says what each guard believes, not what the store says: a claim
//! another process stole stays listed until its guard's next renewal attempt
//! finds the loss, or the guard completes or is dropped.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use ravel_fleet::claim::{WorkId, WorkIdentity};
use ravel_types::{Signal, TenantHash};
use uuid::Uuid;

/// One claim a guard in this process holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeldClaim {
    pub tenant_hash: TenantHash,
    pub signal: Signal,
    pub shard: u32,
    pub ingest_hour_bucket: u32,
    pub work_id: WorkId,
    /// The holding guard's attempt id, as written in the claim payload.
    pub attempt_id: Uuid,
    /// The lease the guard was configured with.
    pub lease_duration: Duration,
    /// The guard's injected clock when it took the claim, in nanoseconds.
    pub acquired_at_ns: i64,
    /// The guard's injected clock at the last successful renewal, in
    /// nanoseconds. `None` until the first one.
    pub last_renewed_at_ns: Option<i64>,
    /// Successful renewals since the claim was acquired.
    pub renewals: u32,
}

/// A shared table of the claims held now. Clones share one table.
///
/// Entries are keyed by work id and attempt id, so a guard that lost its claim
/// cannot remove the entry of the guard that took it. The lock is taken only
/// inside this type's synchronous methods, so no caller can hold it across an
/// await.
#[derive(Debug, Clone, Default)]
pub struct HeldClaims {
    entries: Arc<Mutex<BTreeMap<(WorkId, Uuid), HeldClaim>>>,
}

impl HeldClaims {
    /// An empty table.
    pub fn new() -> Self {
        Self::default()
    }

    /// Copies of the entries, sorted by work id, then by attempt id.
    pub fn snapshot(&self) -> Vec<HeldClaim> {
        self.lock().values().copied().collect()
    }

    /// Record a claim just acquired, with no renewals yet.
    pub(crate) fn insert(
        &self,
        identity: &WorkIdentity,
        work_id: WorkId,
        attempt_id: Uuid,
        lease_duration: Duration,
        now_ns: i64,
    ) {
        self.lock().insert(
            (work_id, attempt_id),
            HeldClaim {
                tenant_hash: identity.tenant_hash,
                signal: identity.signal,
                shard: identity.shard,
                ingest_hour_bucket: identity.ingest_hour_bucket,
                work_id,
                attempt_id,
                lease_duration,
                acquired_at_ns: now_ns,
                last_renewed_at_ns: None,
                renewals: 0,
            },
        );
    }

    /// Record a successful renewal. Does nothing when the entry is absent.
    pub(crate) fn renewed(&self, work_id: WorkId, attempt_id: Uuid, now_ns: i64) {
        if let Some(entry) = self.lock().get_mut(&(work_id, attempt_id)) {
            entry.last_renewed_at_ns = Some(now_ns);
            entry.renewals = entry.renewals.saturating_add(1);
        }
    }

    /// Remove one attempt's entry. Does nothing when the entry is absent.
    pub(crate) fn remove(&self, work_id: WorkId, attempt_id: Uuid) {
        self.lock().remove(&(work_id, attempt_id));
    }

    fn lock(&self) -> MutexGuard<'_, BTreeMap<(WorkId, Uuid), HeldClaim>> {
        self.entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}
