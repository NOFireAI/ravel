//! The oldest arrival among the rows one signal's shard actors hold in no
//! commit record (ADR-5567 decision 4, task 7a).
//!
//! Each actor publishes one number in a cell of its own: shard indices are
//! shared by the actors of every shard generation (ADR-0052) and by the
//! successive actors of a metrics shard, so one cell per index would let one
//! actor overwrite what another still holds. Rows handed to another shard have
//! a cell of their own until that shard takes them over.
//!
//! An actor's number is never later than the arrival of a row it holds: an
//! arrival lowers it at once, and it rises only where the actor reads all its
//! buffers and flushes. So it can only be too old, until the actor's next tick.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::task;

use crate::clock::Clock;

/// Published while there is no such row.
const NONE: i64 = i64::MAX;

/// Cells kept before the ones whose owner is gone are first folded into
/// [`Cells::left_ns`].
const MIN_CELLS_TO_COMPACT: usize = 64;

/// The cells of one signal. A clone shares them.
#[derive(Debug, Clone, Default)]
pub(crate) struct UnwrittenArrivals {
    cells: Arc<Mutex<Cells>>,
}

#[derive(Debug)]
struct Cells {
    cells: Vec<Arc<AtomicI64>>,
    /// The least arrival that owners which are gone left behind.
    left_ns: i64,
    compact_at: usize,
}

impl Default for Cells {
    fn default() -> Self {
        Cells {
            cells: Vec::new(),
            left_ns: NONE,
            compact_at: MIN_CELLS_TO_COMPACT,
        }
    }
}

impl Cells {
    fn add(&mut self, arrival_ns: i64) -> Arc<AtomicI64> {
        if self.cells.len() >= self.compact_at {
            let left_ns = &mut self.left_ns;
            self.cells.retain(|cell| {
                let owned = Arc::strong_count(cell) > 1;
                if !owned {
                    *left_ns = (*left_ns).min(cell.load(Ordering::Acquire));
                }
                owned
            });
            self.compact_at = (self.cells.len() * 2).max(MIN_CELLS_TO_COMPACT);
        }
        let cell = Arc::new(AtomicI64::new(arrival_ns));
        self.cells.push(Arc::clone(&cell));
        cell
    }
}

impl UnwrittenArrivals {
    fn lock(&self) -> MutexGuard<'_, Cells> {
        self.cells.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The record of an actor that holds no rows yet.
    pub(crate) fn actor(&self) -> ShardUnwritten {
        ShardUnwritten {
            published: self.lock().add(NONE),
            flushes: HashMap::new(),
        }
    }

    /// Covers rows about to be sent to another shard, `holds_buffered` when a
    /// buffered-mode write brought one of them.
    pub(crate) fn hand_over(
        &self,
        oldest_arrival_ns: Option<i64>,
        holds_buffered: bool,
    ) -> HandedArrival {
        let arrival_ns = oldest_arrival_ns.unwrap_or(NONE);
        HandedArrival {
            cell: self.lock().add(arrival_ns),
            arrivals: self.clone(),
            arrival_ns,
            holds_buffered,
        }
    }

    /// The lock is held across every read, so rows that move from one cell to
    /// another during the walk are seen in at least one of them.
    fn oldest_ns(&self) -> Option<i64> {
        let cells = self.lock();
        let oldest_ns = cells
            .cells
            .iter()
            .map(|cell| cell.load(Ordering::Acquire))
            .fold(cells.left_ns, i64::min);
        (oldest_ns != NONE).then_some(oldest_ns)
    }

    /// Nanoseconds since the oldest arrival, by `clock`: 0 when there is none
    /// or the clock reads earlier than it.
    pub(crate) fn oldest_age_ns(&self, clock: &dyn Clock) -> u64 {
        self.oldest_ns().map_or(0, |oldest_ns| {
            u64::try_from(clock.now_ns().saturating_sub(oldest_ns)).unwrap_or(0)
        })
    }
}

/// The arrival of rows inside a hand-back message. Dropped with its message,
/// which is what a shard that died with the message queued does, it goes on
/// counting when the message held buffered-mode rows, as
/// [`crate::AckedRowsSnapshot::unwritten`] does.
#[derive(Debug)]
pub(crate) struct HandedArrival {
    arrivals: UnwrittenArrivals,
    cell: Arc<AtomicI64>,
    arrival_ns: i64,
    holds_buffered: bool,
}

impl HandedArrival {
    /// The rows are back with the actor that sent them, whose own number still
    /// covers them.
    pub(crate) fn returned(mut self) {
        self.holds_buffered = false;
    }

    /// For a test that sends a hand-back of its own.
    #[cfg(test)]
    pub(crate) fn untracked() -> Self {
        UnwrittenArrivals::default().hand_over(None, false)
    }
}

impl Drop for HandedArrival {
    fn drop(&mut self) {
        if !self.holds_buffered {
            let _reads_wait = self.arrivals.lock();
            self.cell.store(NONE, Ordering::Release);
        }
    }
}

/// Moved into a flush task to say whether the flush still holds rows of a
/// buffered-mode write. It says no once the task has ended, every row written
/// or counted as lost, and keeps its answer when the task panics.
#[derive(Debug)]
pub(crate) struct FlushRows {
    holds_buffered: Arc<AtomicBool>,
}

impl FlushRows {
    pub(crate) fn new(holds_buffered: bool) -> Self {
        FlushRows {
            holds_buffered: Arc::new(AtomicBool::new(holds_buffered)),
        }
    }

    pub(crate) fn set_holds_buffered(&self, holds_buffered: bool) {
        self.holds_buffered.store(holds_buffered, Ordering::Release);
    }
}

impl Drop for FlushRows {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            self.set_holds_buffered(false);
        }
    }
}

/// A flush about to be spawned, as [`ShardUnwritten::spawned`] records it.
#[derive(Debug)]
pub(crate) struct OpenFlush {
    oldest_arrival_ns: i64,
    holds_buffered: Arc<AtomicBool>,
}

impl OpenFlush {
    pub(crate) fn new(oldest_arrival_ns: i64, rows: &FlushRows) -> Self {
        OpenFlush {
            oldest_arrival_ns,
            holds_buffered: Arc::clone(&rows.holds_buffered),
        }
    }
}

/// One shard actor's record of its flushes that are spawned and not reaped,
/// and the number it publishes. The actor is the only writer of its cell.
#[derive(Debug)]
pub(crate) struct ShardUnwritten {
    published: Arc<AtomicI64>,
    flushes: HashMap<task::Id, OpenFlush>,
}

impl ShardUnwritten {
    /// A row joined a buffer. One comparison, and a store when it is the
    /// oldest.
    pub(crate) fn arrived(&self, arrival_ns: i64) {
        if arrival_ns < self.published.load(Ordering::Relaxed) {
            self.published.store(arrival_ns, Ordering::Release);
        }
    }

    /// The rows of a hand-back are in this actor's buffers or its flushes, or
    /// counted as lost.
    pub(crate) fn take_over(&self, handed: HandedArrival) {
        self.arrived(handed.arrival_ns);
        handed.returned();
    }

    pub(crate) fn spawned(&mut self, task: task::Id, flush: OpenFlush) {
        self.flushes.insert(task, flush);
    }

    pub(crate) fn reaped(&mut self, task: task::Id) {
        self.flushes.remove(&task);
    }

    /// Publishes the least arrival of `buffers`, which are all the actor holds,
    /// and the open flushes.
    pub(crate) fn publish(&self, buffers: impl Iterator<Item = Option<i64>>) {
        let flushes = self.flushes.values().map(|flush| flush.oldest_arrival_ns);
        self.publish_least(buffers.flatten().chain(flushes));
    }

    /// The actor is about to end on a flush that panicked. What stays published
    /// is the least arrival of `buffers`, the ones that hold buffered-mode
    /// rows, and of the open flushes that do: the rows
    /// [`crate::AckedRowsSnapshot::unwritten`] keeps counting.
    pub(crate) fn leave(&self, buffers: impl Iterator<Item = Option<i64>>) {
        let flushes = self
            .flushes
            .values()
            .filter(|flush| flush.holds_buffered.load(Ordering::Acquire))
            .map(|flush| flush.oldest_arrival_ns);
        self.publish_least(buffers.flatten().chain(flushes));
    }

    /// A teardown drain ended: every row is written or counted as lost.
    pub(crate) fn drained(&self) {
        self.publish_least(std::iter::empty());
    }

    fn publish_least(&self, arrivals: impl Iterator<Item = i64>) {
        self.published
            .store(arrivals.min().unwrap_or(NONE), Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A clock at one reading.
    struct At(i64);

    impl Clock for At {
        fn now_ns(&self) -> i64 {
            self.0
        }
    }

    #[test]
    fn the_age_is_zero_without_a_row_and_when_the_clock_went_back() {
        let arrivals = UnwrittenArrivals::default();
        assert_eq!(arrivals.oldest_age_ns(&At(i64::MAX)), 0);
        let actor = arrivals.actor();
        assert_eq!(arrivals.oldest_age_ns(&At(i64::MAX)), 0);
        actor.arrived(1_000);
        assert_eq!(arrivals.oldest_age_ns(&At(1_700)), 700);
        assert_eq!(arrivals.oldest_age_ns(&At(999)), 0);
    }

    /// Two actors at one shard index, as two shard generations have: the one
    /// with no row does not hide the other's.
    #[test]
    fn each_actor_publishes_for_itself() {
        let arrivals = UnwrittenArrivals::default();
        let (old, new) = (arrivals.actor(), arrivals.actor());
        old.arrived(100);
        new.arrived(300);
        new.arrived(400);
        assert_eq!(arrivals.oldest_ns(), Some(100));
        new.publish(std::iter::empty());
        assert_eq!(arrivals.oldest_ns(), Some(100));
        new.publish([Some(400), None, Some(300)].into_iter());
        old.drained();
        assert_eq!(arrivals.oldest_ns(), Some(300));
    }

    /// A task that ended keeps nothing for [`ShardUnwritten::leave`], even
    /// while the actor has not reaped it; one that panicked keeps its rows.
    #[tokio::test]
    async fn an_actor_leaves_the_buffered_rows_of_the_flushes_that_did_not_end() {
        let arrivals = UnwrittenArrivals::default();
        let mut actor = arrivals.actor();
        let mut flushes = task::JoinSet::new();
        for (arrival_ns, holds_buffered, panics) in [
            (100, true, false),
            (200, false, true),
            (300, true, true),
            (400, true, true),
        ] {
            let rows = FlushRows::new(holds_buffered);
            let open = OpenFlush::new(arrival_ns, &rows);
            let flush = flushes.spawn(async move {
                let _rows = rows;
                assert!(!panics, "a flush task that panics");
            });
            actor.spawned(flush.id(), open);
        }
        while flushes.join_next().await.is_some() {}
        actor.publish(std::iter::empty());
        assert_eq!(arrivals.oldest_ns(), Some(100), "not reaped yet");
        actor.leave([Some(350)].into_iter());
        assert_eq!(arrivals.oldest_ns(), Some(300));
        drop(actor);
        assert_eq!(arrivals.oldest_ns(), Some(300), "after the actor is gone");
    }

    /// Cells whose owner is gone do not pile up, and the arrivals they left
    /// stay.
    #[test]
    fn cells_of_owners_that_are_gone_are_folded() {
        let arrivals = UnwrittenArrivals::default();
        let live = arrivals.actor();
        live.arrived(500);
        arrivals.actor().arrived(200);
        for _ in 0..1_000 {
            arrivals.hand_over(Some(1), true).returned();
            drop(arrivals.hand_over(Some(2), false));
            drop(arrivals.hand_over(Some(300), true));
        }
        assert!(arrivals.lock().cells.len() <= MIN_CELLS_TO_COMPACT);
        assert_eq!(arrivals.oldest_ns(), Some(200));
        live.arrived(50);
        assert_eq!(arrivals.oldest_ns(), Some(50));
    }
}
