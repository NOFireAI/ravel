//! Compute time for the samples scan operators (`RsegScanExec` and
//! `DistributedScanExec`), reported as their `elapsed_compute`.
//!
//! The figure is the time spent inside the scan stream's polls on the query's
//! task, on a monotonic clock, summed over partitions. It leaves out every
//! wait the scan awaits: store GETs, read-gate permits, a worker's next frame.
//! It also leaves out the segment catalog decodes the fetcher hands to the
//! read gate's blocking pool (those at or above the gate's inline floor; the
//! server always attaches the gate). It includes page decode, the merge and
//! batch building, and for the distributed scan the decoding of a worker's
//! frames. It is not operating-system CPU time, and each poll adds at least
//! 1 ns.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::error::Result as DFResult;
use datafusion::physical_plan::metrics::Time;
use datafusion::physical_plan::{RecordBatchStream, SendableRecordBatchStream};
use futures::Stream;
use ravel_cpu_gate::{InstantClock, MonotonicClock};

/// The production clock the scans time their polls with.
pub(crate) fn compute_clock() -> Arc<dyn MonotonicClock> {
    Arc::new(InstantClock::new())
}

/// A stream that adds the time spent inside each poll of `inner` to `time`.
pub(crate) struct TimedStream {
    inner: SendableRecordBatchStream,
    time: Time,
    clock: Arc<dyn MonotonicClock>,
}

impl TimedStream {
    pub(crate) fn new(
        inner: SendableRecordBatchStream,
        time: Time,
        clock: Arc<dyn MonotonicClock>,
    ) -> Self {
        TimedStream { inner, time, clock }
    }
}

impl Stream for TimedStream {
    type Item = DFResult<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let started = this.clock.now_nanos();
        let polled = this.inner.as_mut().poll_next(cx);
        let ended = this.clock.now_nanos();
        this.time
            .add_duration(Duration::from_nanos(ended.saturating_sub(started)));
        polled
    }
}

impl RecordBatchStream for TimedStream {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use futures::StreamExt;

    use super::*;

    struct ManualClock(Arc<AtomicU64>);

    impl MonotonicClock for ManualClock {
        fn now_nanos(&self) -> u64 {
            self.0.load(Ordering::SeqCst)
        }
    }

    /// Each poll advances the clock by its step's cost, then answers: Pending
    /// (waking itself), one batch, the end.
    struct Scripted {
        schema: SchemaRef,
        clock: Arc<AtomicU64>,
        batch: RecordBatch,
        polls: usize,
    }

    impl Stream for Scripted {
        type Item = DFResult<RecordBatch>;

        fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            let this = self.get_mut();
            this.polls += 1;
            match this.polls {
                1 => {
                    this.clock.fetch_add(500, Ordering::SeqCst);
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
                2 => {
                    this.clock.fetch_add(700, Ordering::SeqCst);
                    Poll::Ready(Some(Ok(this.batch.clone())))
                }
                _ => {
                    this.clock.fetch_add(300, Ordering::SeqCst);
                    Poll::Ready(None)
                }
            }
        }
    }

    impl RecordBatchStream for Scripted {
        fn schema(&self) -> SchemaRef {
            Arc::clone(&self.schema)
        }
    }

    #[test]
    fn compute_time_counts_only_time_inside_polls() {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![7_i64]))],
        )
        .expect("batch");
        let now = Arc::new(AtomicU64::new(0));
        let inner = Scripted {
            schema: Arc::clone(&schema),
            clock: Arc::clone(&now),
            batch: batch.clone(),
            polls: 0,
        };
        let time = Time::new();
        let mut timed = TimedStream::new(
            Box::pin(inner),
            time.clone(),
            Arc::new(ManualClock(Arc::clone(&now))),
        );
        let mut cx = Context::from_waker(std::task::Waker::noop());

        assert!(timed.poll_next_unpin(&mut cx).is_pending());
        // A wait outside any poll.
        now.fetch_add(1_000_000, Ordering::SeqCst);
        match timed.poll_next_unpin(&mut cx) {
            Poll::Ready(Some(Ok(got))) => assert_eq!(got, batch),
            other => panic!("one batch, got {other:?}"),
        }
        assert!(matches!(timed.poll_next_unpin(&mut cx), Poll::Ready(None)));
        assert_eq!(Arc::clone(&schema), timed.schema());
        assert_eq!(time.value(), 1_500);
    }
}
