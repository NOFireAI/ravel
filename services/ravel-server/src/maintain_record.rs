//! The writer of this process's own `sys/maintain/workers/` record.
//!
//! Two callers write that key, both with a plain overwrite: the heartbeat task
//! of the maintenance loop, with live stamps, and the shutdown sequence, once,
//! with the drained stamp (ADR-5812 decision 2). The PUT the store applies last
//! decides what siblings read, so both go through one [`WorkerRecord`], which
//! issues one PUT at a time and no live stamp once [`WorkerRecord::drain`] has
//! been called.
//!
//! One case is left. The S3 client gives up on an attempt after its request
//! timeout and sends the overwrite again. The store can still apply the
//! abandoned attempt of a heartbeat later, and so over the drained stamp. The
//! siblings then drop the worker after the liveness window, as after a crash.

use std::sync::Arc;

use ravel_maintain::WorkerSet;
use ravel_maintain::worker_set::MaintainMembership;
use ravel_object_store::{ObjectStoreBackend, StoreError};
use tokio::sync::{Mutex, watch};

pub(crate) struct WorkerRecord {
    store: Arc<dyn ObjectStoreBackend>,
    worker: Arc<WorkerSet>,
    membership: MaintainMembership,
    /// Held across every PUT of the record, until the store client returns.
    put: Mutex<()>,
    /// Set by the first [`WorkerRecord::drain`], and not cleared.
    stopped: watch::Sender<bool>,
}

impl WorkerRecord {
    pub(crate) fn new(
        store: Arc<dyn ObjectStoreBackend>,
        worker: Arc<WorkerSet>,
        membership: MaintainMembership,
    ) -> Self {
        WorkerRecord {
            store,
            worker,
            membership,
            put: Mutex::new(()),
            stopped: watch::Sender::new(false),
        }
    }

    /// Write a heartbeat stamped `now_ns`. `None`, with nothing written, once
    /// the record is stopped.
    ///
    /// Run it to its end: dropping it during the PUT releases the lock while
    /// the store can still apply the write.
    pub(crate) async fn beat(&self, now_ns: i64) -> Option<Result<(), StoreError>> {
        let _put = self.put.lock().await;
        // Read under the lock: `drain` sets it before it waits for the lock, so
        // a beat that finds it unset is one `drain` waits for.
        if *self.stopped.borrow() {
            return None;
        }
        Some(
            self.worker
                .write_heartbeat(self.store.as_ref(), &self.membership, now_ns)
                .await,
        )
    }

    /// Resolves once the record is stopped.
    pub(crate) async fn stopped(&self) {
        // The sender lives in `self`, so the wait does not end with an error.
        let _ = self.stopped.subscribe().wait_for(|stopped| *stopped).await;
    }

    /// Stop the heartbeats, wait for the store to answer one in flight, and
    /// write the drained stamp.
    ///
    /// Neither the wait nor the PUT has a deadline: call it under a timeout.
    /// Cut off during the wait, it writes no stamp, and the heartbeat in flight
    /// is the last write of the record.
    pub(crate) async fn drain(&self) -> Result<(), StoreError> {
        self.stopped.send_replace(true);
        let _put = self.put.lock().await;
        self.worker
            .mark_drained(self.store.as_ref(), &self.membership)
            .await
    }
}
