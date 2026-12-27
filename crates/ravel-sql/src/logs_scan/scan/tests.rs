//! The speculative budget (ADR-5480 decision 4) at the scan node: read-ahead
//! under it, and an admission given back on every way out of a stream. The
//! statements are in `tests/logs_limit_route.rs`.

use std::collections::BTreeSet;
use std::time::Duration;

use datafusion::physical_plan::SendableRecordBatchStream;
use ravel_object_store::fault::{
    FaultPlan, FaultStore, GateHandle, Occurrence, Op, Rule, ScriptedFault,
};
use ravel_object_store::memory::MemoryStore;

use super::fast_path_prefetch_tests::{
    exec_with, fixture_of, key, metric_total, ranged_fetcher, release_all, rows_of, timestamps,
};
use super::*;

type Store = Arc<FaultStore<MemoryStore>>;

const HANG: Duration = Duration::from_secs(20);

/// A ranged fast-path scan of `segments`, 4 rows each, under a budget of
/// `requests` opens and `bytes`. `fetch` is its pushed fetch; without one it
/// carries a limit hint of 2.
fn limited(
    fetcher: LogSegmentFetcher,
    segments: &[SegmentRef],
    partitions: usize,
    (requests, bytes): (usize, u64),
    fetch: Option<usize>,
) -> Arc<LogsScanExec> {
    let hint = fetch.is_none().then_some(2);
    let scan = exec_with(fetcher, segments, partitions, PhaseAccounting::new())
        .with_speculative_budget(SpeculativeBudget::new(requests, bytes))
        .with_fetch_pushed(fetch)
        .with_limit_hint(hint);
    Arc::new(scan)
}

fn execute(plan: &LogsScanExec, partition: usize) -> SendableRecordBatchStream {
    plan.execute(partition, Arc::new(TaskContext::default()))
        .expect("execute")
}

/// The scan's segments with a GET in flight, once no task makes progress.
async fn in_flight(gate: &GateHandle) -> BTreeSet<String> {
    for _ in 0..500 {
        tokio::task::yield_now().await;
    }
    let held = gate.held_details();
    held.into_iter().map(|(_, _, key)| key).collect()
}

/// Polls `stream` until it has been pending 50 times in a row, and returns
/// the rows it gave.
async fn park(stream: &mut SendableRecordBatchStream) -> Vec<i64> {
    let mut rows = Vec::new();
    let mut pending = 0;
    while pending < 50 {
        match futures::poll!(stream.next()) {
            Poll::Ready(Some(batch)) => rows.extend(timestamps(&[batch.expect("batch")])),
            Poll::Ready(None) => panic!("the stream ended instead of waiting"),
            Poll::Pending => pending += 1,
        }
        tokio::task::yield_now().await;
    }
    rows
}

async fn drain(mut stream: SendableRecordBatchStream) -> Vec<i64> {
    let drained = async {
        let mut rows = Vec::new();
        while let Some(batch) = stream.next().await {
            rows.extend(timestamps(&[batch.expect("batch")]));
        }
        rows
    };
    tokio::time::timeout(HANG, drained)
        .await
        .expect("the partition is woken")
}

/// 24 segments, a read-ahead share of 12 opens a partition, and a limit hint:
/// the first opens and the read-ahead behind them together stay within three
/// objects, by count and by bytes, at 1, 2, 4 and 8 partitions. One segment
/// drained, the budget is lifted and the read-ahead that was held back goes
/// out with no other segment finished: each partition has its share in
/// flight, or together all 23 other segments.
///
/// Fails against read-ahead outside the budget, against a budget for each
/// partition, and against a lift that does not wake a draining partition.
#[tokio::test]
async fn read_ahead_stays_within_budget_at_any_partition_count() {
    let (_, sized) = fixture_of(24, None, FaultPlan::empty()).await;
    let sizes: Vec<u64> = sized.iter().map(|seg| seg.object_size).collect();
    let (least, most) = (
        *sizes.iter().min().expect("sizes"),
        *sizes.iter().max().expect("sizes"),
    );
    assert!(3 * most < 4 * least, "three objects fit, not four");
    for budget in [(3, u64::MAX), (usize::MAX, 3 * most)] {
        for partitions in [1, 2, 4, 8] {
            let case = format!("{budget:?} at {partitions}");
            let (store, segments): (Store, _) = fixture_of(24, None, FaultPlan::empty()).await;
            let gate = store.hold(Op::Get, None, Occurrence::Always);
            let fetcher = ranged_fetcher(&store, 12 * partitions);
            let plan = limited(fetcher, &segments, partitions, budget, None);
            let tasks: Vec<_> = (0..partitions)
                .map(|p| tokio::spawn(drain(execute(&plan, p))))
                .collect();
            let first = in_flight(&gate).await;
            assert_eq!(first.len(), 3, "{case}: {first:?}");
            assert_eq!(metric_total(plan.as_ref(), "speculative_opens"), 3);
            assert_eq!(metric_total(plan.as_ref(), "speculative_budget_lifted"), 0);

            // Every GET of the first segment, and of no other.
            for _ in 0..8 {
                for (id, _, held) in gate.held_details() {
                    if held == key(0) {
                        gate.release(id);
                    }
                }
                in_flight(&gate).await;
            }
            let wide = in_flight(&gate).await;
            assert_eq!(wide.len(), (12 * partitions).min(23), "{case}");
            assert_eq!(metric_total(plan.as_ref(), "speculative_opens"), 3);
            assert_eq!(metric_total(plan.as_ref(), "speculative_budget_lifted"), 1);

            let releaser = release_all(gate);
            let mut rows = Vec::new();
            for task in tasks {
                rows.extend(task.await.expect("no panic"));
            }
            releaser.abort();
            rows.sort_unstable();
            assert_eq!(rows, rows_of(&(0..24).collect::<Vec<_>>()), "{case}");
        }
    }
}

/// How the partition that holds the one admission leaves.
#[derive(Clone, Copy, Debug)]
enum Exit {
    DroppedWhileOpening,
    DroppedWhileDraining,
    DroppedWithReadAhead,
    OpenFails,
}

/// The one admission of a scan comes back, and wakes the partition waiting
/// for it, when the partition that holds it is dropped or fails: no unit was
/// exhausted, so nothing was lifted.
///
/// Fails, by hanging, against an admission given back only by a unit that was
/// drained.
#[tokio::test]
async fn an_admission_comes_back_on_every_way_out() {
    for exit in [
        Exit::DroppedWhileOpening,
        Exit::DroppedWhileDraining,
        Exit::DroppedWithReadAhead,
        Exit::OpenFails,
    ] {
        let fault = Rule::new(Op::Get, ScriptedFault::Permanent("broken".into()))
            .with_key_contains(key(0))
            .with_occurrence(Occurrence::Always);
        let faults = match exit {
            Exit::OpenFails => FaultPlan::empty().with_rule(fault),
            _ => FaultPlan::empty(),
        };
        let (store, segments) = fixture_of(4, None, faults).await;
        let (requests, permits) = match exit {
            Exit::DroppedWithReadAhead => (2, 4),
            _ => (1, 4),
        };
        let held = match exit {
            Exit::DroppedWhileOpening | Exit::OpenFails => Some(key(0)),
            Exit::DroppedWithReadAhead => Some(key(2)),
            Exit::DroppedWhileDraining => None,
        };
        let gate = held.map(|key| store.hold(Op::Get, Some(key), Occurrence::Always));
        let fetcher = ranged_fetcher(&store, permits);
        let plan = limited(fetcher, &segments, 2, (requests, u64::MAX), None);
        let (mut s0, mut s1) = (execute(&plan, 0), execute(&plan, 1));
        match exit {
            Exit::DroppedWhileOpening | Exit::OpenFails => {
                assert!(park(&mut s0).await.is_empty());
            }
            Exit::DroppedWhileDraining | Exit::DroppedWithReadAhead => {
                s0.next().await.expect("a batch").expect("batch");
            }
        }
        assert_eq!(metric_total(plan.as_ref(), "speculative_opens"), requests);
        assert!(park(&mut s1).await.is_empty(), "{exit:?}: s1 waits");
        assert_eq!(metric_total(plan.as_ref(), "speculative_waits"), 1);
        assert_eq!(metric_total(plan.as_ref(), "speculative_budget_lifted"), 0);
        let waiting = tokio::spawn(drain(s1));
        tokio::task::yield_now().await;
        // A failed stream stays alive: its failure gives the admission back.
        let failed = if let (Exit::OpenFails, Some(gate)) = (exit, &gate) {
            gate.held().into_iter().for_each(|id| {
                gate.release(id);
            });
            assert!(s0.next().await.expect("an item").is_err(), "{exit:?}");
            Some(s0)
        } else {
            drop(s0);
            None
        };
        let rows = waiting.await.expect("the partition is woken");
        assert_eq!(rows, rows_of(&[1, 3]), "{exit:?}");
        drop(failed);
    }
}

/// With a pushed fetch, an admission returned once the emitted rows fill it
/// is not handed on: the waiting partition opens nothing. Partition 0 hands
/// up the two rows of the fetch and stops at it.
#[tokio::test]
async fn a_filled_fetch_hands_no_admission_on() {
    let (store, segments) = fixture_of(4, None, FaultPlan::empty()).await;
    let fetcher = ranged_fetcher(&store, 4);
    let plan = limited(fetcher, &segments, 2, (1, u64::MAX), Some(2));
    let (mut s0, mut s1) = (execute(&plan, 0), execute(&plan, 1));
    let first = s0.next().await.expect("a batch").expect("batch");
    assert!(park(&mut s1).await.is_empty(), "one admission, held");
    let mut rows = timestamps(&[first]);
    rows.extend(drain(s0).await);
    assert_eq!(rows, [0, 1]);
    assert!(park(&mut s1).await.is_empty(), "nothing more is needed");
    assert_eq!(metric_total(plan.as_ref(), "segments_opened"), 1);
    assert_eq!(metric_total(plan.as_ref(), "speculative_opens"), 1);
    assert_eq!(metric_total(plan.as_ref(), "speculative_waits"), 1);
    assert_eq!(metric_total(plan.as_ref(), "speculative_budget_lifted"), 0);
}
