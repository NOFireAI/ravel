//! The writer of this process's own `sys/gateway/workers/` record (ADR-5812
//! decision 4): a task with live stamps, and [`GatewayHeartbeat::drain`], which
//! the shutdown sequence calls once, with the drained stamp.
//!
//! Nothing is decided from what the record says, so nothing here can fail a
//! start, a request or a shutdown: a failure is a log line.
//!
//! As for the maintain record, the store can still apply an attempt its client
//! gave up on, and so a live stamp over the drained one. The record is then
//! stale after the liveness window, as after a crash.

use std::mem::Discriminant;
use std::sync::Arc;

use ravel_fleet::gateway_workers::{GATEWAY_WORKERS_PREFIX, GatewayWorker, gateway_worker_key};
use ravel_fleet::worker_set::DEFAULT_HEARTBEAT_INTERVAL;
use ravel_maintain::Clock;
use ravel_object_store::{ObjectStoreBackend, StoreError};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::Instant;

/// How the last heartbeat PUT went. A line is logged when it changes.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Outcome {
    Written,
    /// The store had not answered one heartbeat interval after the PUT began.
    Unanswered,
    Failed(Discriminant<StoreError>),
}

/// The heartbeat task of a process that serves ingest and runs no maintenance
/// loop. Dropping it stops the task between two PUTs and writes no stamp.
pub(crate) struct GatewayHeartbeat {
    writer: Arc<GatewayWorker>,
    store: Arc<dyn ObjectStoreBackend>,
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

impl GatewayHeartbeat {
    /// Spawn the task. It writes the record at once, stamped from `clock`, and
    /// then every [`DEFAULT_HEARTBEAT_INTERVAL`].
    pub(crate) fn spawn(
        writer: GatewayWorker,
        store: Arc<dyn ObjectStoreBackend>,
        clock: Arc<dyn Clock>,
    ) -> Self {
        let writer = Arc::new(writer);
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(beat(writer.clone(), store.clone(), clock, stopped));
        GatewayHeartbeat {
            writer,
            store,
            stop,
            task,
        }
    }

    /// Stop the heartbeats, wait for the store to answer one in flight, and
    /// overwrite the record with the drained stamp. Given up at `deadline`, and
    /// not begun once that has passed: the record then becomes stale, as after
    /// a crash. A heartbeat in flight at `deadline` is the record's last write.
    pub(crate) async fn drain(self, deadline: Instant) {
        let GatewayHeartbeat {
            writer,
            store,
            stop,
            task,
        } = self;
        // Refused only when the task has ended.
        let _ = stop.send(());
        if Instant::now() >= deadline {
            tracing::warn!(
                prefix = GATEWAY_WORKERS_PREFIX,
                "no time is left for the gateway record's drained stamp; the record becomes stale \
                 once its last heartbeat is outside the liveness window"
            );
            return;
        }
        let stamp = async {
            if let Err(err) = task.await {
                tracing::warn!(error = %err, "gateway heartbeat task did not exit cleanly");
            }
            writer.mark_drained(store.as_ref()).await
        };
        match tokio::time::timeout_at(deadline, stamp).await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => tracing::warn!(
                prefix = GATEWAY_WORKERS_PREFIX,
                error = %err,
                "gateway drain write on shutdown failed; the record becomes stale once its last \
                 heartbeat is outside the liveness window"
            ),
            Err(_) => tracing::warn!(
                prefix = GATEWAY_WORKERS_PREFIX,
                "gateway drain write did not finish within its bound; unless the store still \
                 applies it, the record becomes stale once its last heartbeat is outside the \
                 liveness window"
            ),
        }
    }
}

/// Write heartbeats until `stop` fires or its sender is dropped. One PUT is in
/// flight at a time and is awaited to its end, so a store that does not answer
/// holds back the next heartbeat and not a growing number of them, and no PUT
/// of this task is outstanding once it has returned.
async fn beat(
    writer: Arc<GatewayWorker>,
    store: Arc<dyn ObjectStoreBackend>,
    clock: Arc<dyn Clock>,
    mut stop: oneshot::Receiver<()>,
) {
    let key = gateway_worker_key(&writer.process_id());
    let mut last = Outcome::Written;
    let mut ticks = tokio::time::interval(DEFAULT_HEARTBEAT_INTERVAL);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            biased;
            _ = &mut stop => return,
            _ = ticks.tick() => {}
        }
        let put = writer.write_heartbeat(store.as_ref(), clock.now_ns());
        tokio::pin!(put);
        let written = tokio::select! {
            biased;
            written = &mut put => written,
            () = tokio::time::sleep(DEFAULT_HEARTBEAT_INTERVAL) => {
                if last != Outcome::Unanswered {
                    tracing::warn!(
                        key,
                        "gateway heartbeat write has had no answer from the store for one \
                         heartbeat interval; the next is written after it returns"
                    );
                    last = Outcome::Unanswered;
                }
                put.await
            }
        };
        let outcome = match &written {
            Ok(()) => Outcome::Written,
            Err(err) => Outcome::Failed(std::mem::discriminant(err)),
        };
        if outcome == last {
            continue;
        }
        last = outcome;
        match written {
            Ok(()) => tracing::info!(
                key,
                "gateway heartbeat write succeeded; the last warning about it no longer applies"
            ),
            Err(err) => tracing::warn!(
                key,
                error = %err,
                "gateway heartbeat write failed; nothing else in this process depends on it, and it \
                 is tried again every heartbeat interval. Logged again when the outcome changes"
            ),
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::time::Duration;

    use ravel_fleet::gateway_workers::DRAINED_STAMP_NS;
    use ravel_fleet::worker_info::ProcessInfo;
    use ravel_maintain::FixedClock;
    use ravel_object_store::GetRange;
    use ravel_object_store::memory::MemoryStore;
    use ravel_proto::sys::v1::GatewayHeartbeat as Record;
    use uuid::Uuid;

    use super::*;

    /// A drain that begins at its deadline writes no stamp, also when the task
    /// has ended and there is nothing to wait for, and still stops the
    /// heartbeats. One that begins before its deadline writes the stamp.
    #[tokio::test(start_paused = true)]
    async fn a_drain_with_no_time_left_writes_no_stamp_and_stops_the_heartbeats() {
        for (left, ended, want) in [
            (Duration::ZERO, false, 7),
            (Duration::ZERO, true, 7),
            (Duration::from_secs(1), false, DRAINED_STAMP_NS),
        ] {
            let store = Arc::new(MemoryStore::new());
            let clock = FixedClock::new(7);
            let id = Uuid::from_u128(1);
            let writer = GatewayWorker::new(id, ProcessInfo::default(), 0, None);
            let heartbeat = GatewayHeartbeat::spawn(
                writer.expect("no value over its cap"),
                store.clone(),
                Arc::new(clock.clone()),
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
            if ended {
                heartbeat.task.abort();
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            heartbeat.drain(Instant::now() + left).await;
            clock.set(8);
            tokio::time::sleep(3 * DEFAULT_HEARTBEAT_INTERVAL).await;
            let record = store.get(&gateway_worker_key(&id), GetRange::Full).await;
            let record: Record =
                prost::Message::decode(record.expect("a record").data).expect("the record decodes");
            assert_eq!(
                record.heartbeat_unix_ns, want,
                "{left:?} left, ended={ended}"
            );
        }
    }
}
