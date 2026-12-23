//! The catalog fan-out of a rewrite: one load per input, taken as they finish
//! and handed over in input order.

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use futures::FutureExt;
use futures::stream::{FuturesUnordered, StreamExt};

use crate::error::{MaintainError, Result};
use crate::request_ledger::{RequestLedger, note_catalog_loads_in_flight};

/// How many finished catalogs may wait for an earlier input, as a multiple of
/// the fan-out's concurrency.
const WAITING_PER_LOAD: usize = 4;

/// Run `loads`, one per input in canonical input order, at most `concurrency`
/// at once (0 counts as 1), and return their catalogs in that order.
///
/// A load that finishes frees its slot for the next one at once, whether or
/// not the loads before it have finished. `admit` is called on each catalog
/// once, in input order, as soon as every earlier input's catalog has been
/// admitted.
///
/// # Memory
///
/// A finished catalog whose turn has not come waits unadmitted. At most
/// `4 * concurrency` wait: a load starts only when no more than that many
/// inputs lie between it and the first input not yet admitted, so behind one
/// slow load the fan-out runs until that many wait and then stops starting
/// loads. The bound exists because a metrics catalog holds its own copy of
/// every label set until `admit` interns them; without it, one slow load
/// would leave a copy per (input, series) for the whole bucket.
///
/// # Errors
///
/// The first failure to finish ends the fan-out. No further load starts, and
/// the loads in flight are polled without waiting and then dropped. The error
/// returned is that of the lowest input index among the failures seen by then.
/// A load of an earlier input that was still waiting on the store is not
/// waited for, so its failure, had it come, is not reported.
///
/// The largest number of loads in flight at once goes into `ledger`
/// ([`crate::RunLatencyReport::catalog_load_in_flight_max`]).
pub(crate) async fn load_in_input_order<T, F>(
    loads: Vec<F>,
    concurrency: usize,
    ledger: Option<&RequestLedger>,
    mut admit: impl FnMut(&mut T),
) -> Result<Vec<T>>
where
    F: Future<Output = Result<T>>,
{
    let concurrency = concurrency.max(1);
    let max_waiting = concurrency.saturating_mul(WAITING_PER_LOAD);
    let total = loads.len();
    let gate = LoadGate::default();
    let mut queued = loads.into_iter().enumerate();
    let mut running = FuturesUnordered::new();
    let mut started = 0usize;
    let mut admitted: Vec<T> = Vec::with_capacity(total);
    let mut waiting: BTreeMap<usize, T> = BTreeMap::new();
    loop {
        // The first input not admitted is still in flight, so of the inputs
        // started past it at most `max_waiting` can be waiting.
        while running.len() < concurrency && started - admitted.len() <= max_waiting {
            let Some((index, load)) = queued.next() else {
                break;
            };
            running.push(run_load(index, load, &gate, ledger));
            started += 1;
        }
        let Some((index, loaded)) = running.next().await else {
            break;
        };
        match loaded {
            Ok(catalog) => {
                waiting.insert(index, catalog);
            }
            Err(err) => {
                gate.closed.store(true, Ordering::Relaxed);
                let mut lowest = (index, err);
                while let Some(Some((index, loaded))) = running.next().now_or_never() {
                    if let Err(err) = loaded
                        && index < lowest.0
                    {
                        lowest = (index, err);
                    }
                }
                return Err(lowest.1);
            }
        }
        while let Some(mut catalog) = waiting.remove(&admitted.len()) {
            admit(&mut catalog);
            admitted.push(catalog);
        }
    }
    if admitted.len() != total {
        return Err(MaintainError::Invariant(format!(
            "catalog load admitted {} of {total} inputs",
            admitted.len()
        )));
    }
    Ok(admitted)
}

/// What the loads of one fan-out share.
#[derive(Debug, Default)]
struct LoadGate {
    /// Loads polled at least once and not finished.
    in_flight: AtomicU64,
    /// Set on the first failure: a load not polled before then never runs.
    closed: AtomicBool,
}

/// Run one load, tagged with its input index and counted while in flight.
async fn run_load<T, F>(
    index: usize,
    load: F,
    gate: &LoadGate,
    ledger: Option<&RequestLedger>,
) -> (usize, Result<T>)
where
    F: Future<Output = Result<T>>,
{
    if gate.closed.load(Ordering::Relaxed) {
        std::future::pending::<()>().await;
    }
    let in_flight = gate.in_flight.fetch_add(1, Ordering::Relaxed) + 1;
    note_catalog_loads_in_flight(ledger, in_flight);
    let loaded = load.await;
    gate.in_flight.fetch_sub(1, Ordering::Relaxed);
    (index, loaded)
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use super::*;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Event {
        Start(usize),
        Finish(usize),
        Admit(usize),
    }

    /// What one fan-out did, in order.
    #[derive(Clone, Default)]
    struct Trace(Arc<Mutex<Vec<Event>>>);

    impl Trace {
        fn push(&self, event: Event) {
            self.0.lock().unwrap().push(event);
        }

        fn events(&self) -> Vec<Event> {
            self.0.lock().unwrap().clone()
        }

        fn admits(&self) -> Vec<usize> {
            self.events()
                .into_iter()
                .filter_map(|e| match e {
                    Event::Admit(i) => Some(i),
                    _ => None,
                })
                .collect()
        }

        fn started(&self) -> usize {
            self.events()
                .iter()
                .filter(|e| matches!(e, Event::Start(_)))
                .count()
        }

        /// The events before input `index` finished.
        fn before_finish(&self, index: usize) -> Vec<Event> {
            self.events()
                .into_iter()
                .take_while(|e| *e != Event::Finish(index))
                .collect()
        }

        /// The most catalogs that were finished and unadmitted at once, the
        /// one whose turn it is left out.
        fn peak_waiting(&self) -> usize {
            let (mut waiting, mut next, mut peak) = (0usize, 0usize, 0usize);
            for event in self.events() {
                match event {
                    Event::Start(_) => {}
                    Event::Finish(i) if i == next => waiting += 1,
                    Event::Finish(_) => {
                        waiting += 1;
                        peak = peak.max(waiting);
                    }
                    Event::Admit(i) => {
                        waiting -= 1;
                        next = i + 1;
                    }
                }
            }
            peak
        }
    }

    /// How one test load ends, and after how many milliseconds.
    #[derive(Debug, Clone, Copy)]
    enum Load {
        Ok(u64),
        Fail(u64),
        /// Fails that late too, on a timer set a millisecond after the others,
        /// so it is woken after a [`Load::Fail`] due at the same time.
        FailLast(u64),
    }

    async fn load(index: usize, plan: Load, trace: Trace) -> Result<usize> {
        trace.push(Event::Start(index));
        let waits = match plan {
            Load::Ok(ms) | Load::Fail(ms) => [ms, 0],
            Load::FailLast(ms) => [1, ms - 1],
        };
        for ms in waits.into_iter().filter(|ms| *ms > 0) {
            tokio::time::sleep(Duration::from_millis(ms)).await;
        }
        trace.push(Event::Finish(index));
        match plan {
            Load::Ok(_) => Ok(index),
            Load::Fail(_) | Load::FailLast(_) => {
                Err(MaintainError::Invariant(format!("input {index}")))
            }
        }
    }

    async fn run(plans: &[Load], concurrency: usize) -> (Result<Vec<usize>>, Trace, u64) {
        let trace = Trace::default();
        let ledger = RequestLedger::new();
        let loads: Vec<_> = plans
            .iter()
            .enumerate()
            .map(|(index, plan)| load(index, *plan, trace.clone()))
            .collect();
        let admits = trace.clone();
        let loaded = load_in_input_order(loads, concurrency, Some(&ledger), |index| {
            admits.push(Event::Admit(*index));
        })
        .await;
        let in_flight_max = ledger.latency_report().catalog_load_in_flight_max;
        (loaded, trace, in_flight_max)
    }

    /// Input 0 takes a second and every other input a millisecond.
    fn slow_head(inputs: usize) -> Vec<Load> {
        let mut plans = vec![Load::Ok(1); inputs];
        plans[0] = Load::Ok(1_000);
        plans
    }

    /// Behind a pending head every other load runs, and each one that starts
    /// after the first wave starts with the other slots full.
    ///
    /// Fails against `stream_iter(loads).buffered(concurrency)`: only the
    /// first wave of four starts while the head is pending.
    #[tokio::test(start_paused = true)]
    async fn a_pending_head_does_not_stop_later_loads() {
        // No two loads finish in the same millisecond, so one slot is refilled
        // at a time.
        let plans: Vec<Load> = std::iter::once(1_000)
            .chain((1..12).map(|i| 10 + i))
            .map(Load::Ok)
            .collect();
        let (loaded, trace, in_flight_max) = run(&plans, 4).await;
        assert_eq!(loaded.expect("load"), (0..12).collect::<Vec<_>>());
        assert_eq!(in_flight_max, 4);

        let (mut in_flight, mut started, mut later_waves) = (0usize, 0usize, Vec::new());
        for event in trace.before_finish(0) {
            match event {
                Event::Start(_) => {
                    in_flight += 1;
                    started += 1;
                    if started > 4 {
                        later_waves.push(in_flight);
                    }
                }
                Event::Finish(_) => in_flight -= 1,
                Event::Admit(i) => panic!("input {i} admitted before input 0 loaded"),
            }
        }
        assert_eq!(started, 12, "every load ran while the head was pending");
        assert_eq!(
            later_waves,
            vec![4; 8],
            "in flight as each later load began"
        );
    }

    /// Catalogs are admitted and returned in input order when the loads finish
    /// in another one, and each is admitted once the prefix before it is in,
    /// not after the last load.
    ///
    /// Fails against an admit called as each load finishes, against a result
    /// pushed as each load finishes, and against an admit pass run after the
    /// last load.
    #[tokio::test(start_paused = true)]
    async fn catalogs_are_admitted_and_returned_in_input_order() {
        let plans = [30, 10, 20, 5, 25, 1, 60, 2].map(Load::Ok);
        let (loaded, trace, _) = run(&plans, 3).await;
        let order: Vec<usize> = (0..plans.len()).collect();
        let finished: Vec<usize> = trace
            .events()
            .into_iter()
            .filter_map(|e| match e {
                Event::Finish(i) => Some(i),
                _ => None,
            })
            .collect();
        assert_ne!(finished, order, "the loads finish out of order");
        assert_eq!(loaded.expect("load"), order);
        assert_eq!(trace.admits(), order);

        let before_slowest = trace.before_finish(6);
        assert!(
            before_slowest.contains(&Event::Admit(5)),
            "the prefix is admitted before the slowest load ends: {before_slowest:?}"
        );
    }

    /// The catalogs waiting behind a pending head reach four per load in
    /// flight and no more, and the loads past them start once it is in.
    ///
    /// Fails against a fill loop without the `max_waiting` condition: 99
    /// catalogs wait.
    #[tokio::test(start_paused = true)]
    async fn catalogs_waiting_behind_a_pending_head_are_bounded() {
        for (concurrency, waiting) in [(4usize, 16usize), (2, 8), (1, 0)] {
            let (loaded, trace, _) = run(&slow_head(100), concurrency).await;
            assert_eq!(loaded.expect("load"), (0..100).collect::<Vec<_>>());
            assert_eq!(trace.peak_waiting(), waiting, "concurrency {concurrency}");
            let started = trace
                .before_finish(0)
                .iter()
                .filter(|e| matches!(e, Event::Start(_)))
                .count();
            assert_eq!(started, waiting + 1, "concurrency {concurrency}");
        }
    }

    /// Of two failures due together the lower input's is returned, though the
    /// higher one is handed over first; of two that are not, the first to
    /// finish, whose return does not wait for the other. No load starts after
    /// the first wave of three.
    ///
    /// Fails against a fan-out that returns the first failure it is handed
    /// (the first case then names input 2), and against one that waits for the
    /// loads in flight (the second then names input 1).
    #[tokio::test(start_paused = true)]
    async fn the_lowest_failure_seen_is_returned_without_waiting() {
        let ok = Load::Ok(50);
        for (input_1, lowest) in [(Load::FailLast(10), 1), (Load::Fail(20), 2)] {
            let plans = [ok, input_1, Load::Fail(10), ok, ok, ok];
            let (loaded, trace, _) = run(&plans, 3).await;
            let err = loaded.expect_err("a load fails").to_string();
            assert!(err.contains(&format!("input {lowest}")), "{plans:?}: {err}");
            let finished = trace.events().into_iter();
            let finished = finished.filter(|e| matches!(e, Event::Finish(_)));
            assert_eq!(finished.count(), 3 - lowest, "{plans:?}");
            assert_eq!(trace.started(), 3, "{plans:?}");
        }
    }

    /// A load whose slot was filled but which was never polled when another
    /// failed does not run.
    ///
    /// Fails against a `run_load` that does not check `closed`: the pass over
    /// the loads in flight starts inputs 1 to 3.
    #[tokio::test(start_paused = true)]
    async fn a_failure_starts_no_load_that_had_not_begun() {
        let mut plans = [Load::Ok(1); 6];
        plans[0] = Load::Fail(0);
        let (loaded, trace, _) = run(&plans, 4).await;
        loaded.expect_err("input 0 fails");
        assert_eq!(trace.started(), 1);
    }

    /// No inputs load to no catalogs, and a concurrency of 0 runs one load at
    /// a time.
    #[tokio::test(start_paused = true)]
    async fn empty_input_and_zero_concurrency() {
        let (loaded, _, in_flight_max) = run(&[], 4).await;
        assert_eq!((loaded.expect("load"), in_flight_max), (Vec::new(), 0));
        let (loaded, _, in_flight_max) = run(&[Load::Ok(1); 3], 0).await;
        assert_eq!((loaded.expect("load"), in_flight_max), (vec![0, 1, 2], 1));
    }
}
