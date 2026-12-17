//! Compute time for the samples scan operators (`RsegScanExec` and
//! `DistributedScanExec`), reported as their `elapsed_compute`.
//!
//! The figure is the time spent inside the scan stream's polls, on a monotonic
//! clock, summed over partitions. It leaves out every wait the scan awaits:
//! store GETs, read-gate permits, a worker's next frame. It also leaves out the
//! segment catalog decodes the read gate runs on its blocking pool: those whose
//! decode memory reservation is 256 KiB or more, the read gate's inline floor
//! (the server always attaches the gate). It includes page decode, the merge
//! and batch building. For `DistributedScanExec` it includes decoding a
//! worker's frames and the coordinator's own read of a slice that fell back to
//! it; a worker's own scan time is in no figure. It is not operating-system CPU
//! time, and each poll adds at least 1 ns.
//!
//! [`compute_clock`] is called once per stream, when `execute` builds it, and
//! each poll reads that clock.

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
#[cfg(not(test))]
pub(crate) fn compute_clock() -> Arc<dyn MonotonicClock> {
    Arc::new(InstantClock::new())
}

/// The clock [`with_compute_clock`] installed on this thread, else the
/// production clock.
#[cfg(test)]
pub(crate) fn compute_clock() -> Arc<dyn MonotonicClock> {
    COMPUTE_CLOCK
        .with(|installed| installed.borrow().clone())
        .unwrap_or_else(|| Arc::new(InstantClock::new()))
}

#[cfg(test)]
thread_local! {
    static COMPUTE_CLOCK: std::cell::RefCell<Option<Arc<dyn MonotonicClock>>> =
        const { std::cell::RefCell::new(None) };
}

/// Run `f` with `clock` as this thread's [`compute_clock`], restoring the
/// previous one afterwards, also when `f` panics.
#[cfg(test)]
pub(crate) fn with_compute_clock<T>(clock: Arc<dyn MonotonicClock>, f: impl FnOnce() -> T) -> T {
    struct Restore(Option<Arc<dyn MonotonicClock>>);

    impl Drop for Restore {
        fn drop(&mut self) {
            let previous = self.0.take();
            COMPUTE_CLOCK.with(|installed| *installed.borrow_mut() = previous);
        }
    }

    let previous = COMPUTE_CLOCK.with(|installed| installed.borrow_mut().replace(clock));
    let _restore = Restore(previous);
    f()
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

    /// The clock step: each reading returns the value and adds `STEP` to it,
    /// so the two readings of one poll differ by exactly `STEP`.
    const STEP: u64 = 1_000;

    /// A clock that ticks `STEP` on every reading.
    #[derive(Default)]
    struct TickingClock(AtomicU64);

    impl TickingClock {
        /// A wait outside any poll; not a reading.
        fn advance(&self, n: u64) {
            self.0.fetch_add(n, Ordering::SeqCst);
        }
    }

    impl MonotonicClock for TickingClock {
        fn now_nanos(&self) -> u64 {
            self.0.fetch_add(STEP, Ordering::SeqCst)
        }
    }

    /// The figure an operator reports, as the figures line reads it.
    fn compute_ns(plan: &dyn datafusion::physical_plan::ExecutionPlan) -> Option<usize> {
        plan.metrics().and_then(|m| m.elapsed_compute())
    }

    #[cfg(feature = "flight-sql")]
    mod distributed {
        use std::task::Waker;

        use datafusion::execution::TaskContext;
        use datafusion::physical_plan::ExecutionPlan;
        use ravel_query::ByteLimit;
        use ravel_types::TenantHash;
        use ravel_types::accounting::QueryAccounting;

        use super::*;
        use crate::distributed::{
            DistributedScanExec, SliceFallback, WorkerSlice, WorkerSliceClient,
        };
        use crate::flight_ticket::FlightTicket;
        use crate::schema::internal_schema;

        /// A slice stream that answers its first poll with Pending (waking
        /// itself), its second with one zero-row batch and every later poll
        /// with the end. It reads no clock.
        struct ScriptedSlice {
            polls: usize,
        }

        impl Stream for ScriptedSlice {
            type Item = DFResult<RecordBatch>;

            fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
                let this = self.get_mut();
                this.polls += 1;
                match this.polls {
                    1 => {
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    }
                    2 => Poll::Ready(Some(Ok(RecordBatch::new_empty(internal_schema())))),
                    _ => Poll::Ready(None),
                }
            }
        }

        impl RecordBatchStream for ScriptedSlice {
            fn schema(&self) -> SchemaRef {
                internal_schema()
            }
        }

        /// Answers every fetch with a fresh [`ScriptedSlice`].
        #[derive(Debug)]
        struct ScriptedClient;

        impl WorkerSliceClient for ScriptedClient {
            fn fetch_slice(
                &self,
                _location: &str,
                _ticket: &FlightTicket,
                _limit: Option<usize>,
                _context: &Arc<TaskContext>,
            ) -> DFResult<SendableRecordBatchStream> {
                Ok(Box::pin(ScriptedSlice { polls: 0 }))
            }
        }

        fn endpoint(location: &str, slice_index: u32) -> WorkerSlice {
            WorkerSlice {
                location: location.to_string(),
                ticket: FlightTicket {
                    tenant: TenantHash([4u8; 16]),
                    statement: String::new(),
                    segments: Vec::new(),
                    min_commit_tokens: Vec::new(),
                    now_ns: 0,
                    deadline_ns: 1_000_000_000,
                    slice_index,
                    slice_count: 2,
                    pending_erasure: Vec::new(),
                    declared_columns: Vec::new(),
                    parquet_tables: Vec::new(),
                    budgets: None,
                    signal_groups: Vec::new(),
                },
            }
        }

        #[test]
        fn distributed_scan_compute_time_is_its_polls_times_the_step() {
            let clock = Arc::new(TickingClock::default());
            let scan = DistributedScanExec::new(
                vec![endpoint("grpc://a", 0), endpoint("grpc://b", 1)],
                Arc::new(ScriptedClient),
                None,
                QueryAccounting::new(),
                ByteLimit::Unlimited,
                SliceFallback::remote_only(),
            )
            .expect("scan");
            assert_eq!(compute_ns(&scan), None, "absent before execute");

            let mut cx = Context::from_waker(Waker::noop());
            let mut counted = Vec::new();
            for partition in 0..2 {
                let mut stream =
                    with_compute_clock(Arc::clone(&clock) as Arc<dyn MonotonicClock>, || {
                        scan.execute(partition, Arc::new(TaskContext::default()))
                    })
                    .expect("execute");
                let mut polls = 0_usize;
                loop {
                    clock.advance(1_000_000);
                    polls += 1;
                    if let Poll::Ready(None) = stream.poll_next_unpin(&mut cx) {
                        break;
                    }
                }
                counted.push(polls);
                let total: usize = counted.iter().sum();
                assert_eq!(
                    compute_ns(&scan),
                    Some(total * STEP as usize),
                    "partition {partition}: {counted:?} polls"
                );
            }
            // Pending, the zero-row batch, the end: probe_slice reads the
            // first item inside the first two polls.
            assert_eq!(counted, [3, 3]);
            let outcomes: Vec<_> = scan
                .slice_figures()
                .into_iter()
                .map(|figures| figures.outcome)
                .collect();
            assert_eq!(
                outcomes,
                [Some("served_assigned"), Some("served_assigned")],
                "no fallback ran"
            );
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn local_scan_compute_time_is_its_polls_times_the_step() {
        use datafusion::execution::TaskContext;
        use datafusion::physical_plan::ExecutionPlan;
        use ravel_object_store::ObjectStoreBackend;
        use ravel_object_store::memory::MemoryStore;
        use ravel_query::{PhaseAccounting, SegmentFetcher};
        use ravel_types::accounting::QueryAccounting;
        use ravel_types::{Sample, TenantId, TimeRange};

        use crate::SqlConfig;
        use crate::executor::tests::{
            executor_over, publish_metric_samples, sql_request, wrap_fixture_store,
        };
        use crate::provider::RavelTableProvider;
        use crate::scan::RsegScanExec;

        fn find_scan(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
            if plan.downcast_ref::<RsegScanExec>().is_some() {
                return Some(Arc::clone(plan));
            }
            plan.children().into_iter().find_map(find_scan)
        }

        let tenant = TenantId::new("compute-time-local".to_string());
        let memory = MemoryStore::new();
        publish_metric_samples(
            &memory,
            &tenant,
            1,
            "m",
            vec![Sample {
                ts_ns: 0,
                value: 1.0,
            }],
        )
        .await;
        publish_metric_samples(
            &memory,
            &tenant,
            2,
            "m",
            vec![Sample {
                ts_ns: 100,
                value: 2.0,
            }],
        )
        .await;
        let store = wrap_fixture_store(memory);
        let executor = executor_over(Arc::clone(&store));
        let window = TimeRange {
            start_ns: 0,
            end_ns: 2_000,
        };
        let (snapshot, _) = executor
            .resolve_snapshot(
                tenant.hash(),
                &sql_request("SELECT ts, value FROM samples", window),
                &QueryAccounting::new(),
            )
            .await
            .expect("resolve");
        assert_eq!(snapshot.segments.len(), 2, "test setup: two segments");
        let segments = snapshot.segments.clone();
        let provider = RavelTableProvider::new(
            snapshot,
            tenant.hash(),
            SegmentFetcher::new(store as Arc<dyn ObjectStoreBackend>),
            SqlConfig::default(),
            PhaseAccounting::pooled_over(&QueryAccounting::new()),
        );
        let plan = provider.worker_fragment(2, &segments).expect("fragment");
        let scan = find_scan(&plan).expect("an RsegScanExec");
        assert_eq!(compute_ns(scan.as_ref()), None, "absent before execute");
        let partitions = scan.properties().output_partitioning().partition_count();
        assert_eq!(partitions, 2);

        let clock = Arc::new(TickingClock::default());
        let mut polls = 0_usize;
        let mut rows = 0_usize;
        for partition in 0..partitions {
            let mut stream =
                with_compute_clock(Arc::clone(&clock) as Arc<dyn MonotonicClock>, || {
                    scan.execute(partition, Arc::new(TaskContext::default()))
                })
                .expect("execute");
            loop {
                clock.advance(1_000_000);
                polls += 1;
                let polled =
                    futures::future::poll_fn(|cx| Poll::Ready(stream.poll_next_unpin(cx))).await;
                match polled {
                    Poll::Pending => tokio::task::yield_now().await,
                    Poll::Ready(Some(batch)) => rows += batch.expect("batch").num_rows(),
                    Poll::Ready(None) => break,
                }
            }
            assert_eq!(
                compute_ns(scan.as_ref()),
                Some(polls * STEP as usize),
                "after partition {partition}: {polls} polls"
            );
        }
        assert_eq!(rows, 2);
    }
}
