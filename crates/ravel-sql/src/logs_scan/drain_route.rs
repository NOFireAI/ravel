//! The route decision of a full drain whose projection break-even comes from
//! the store cost profile (ADR-2414's coverage-verdict amendment).
//!
//! The drain's first ranged-routed segments, as many as it has partitions,
//! are its sample. Each sample open reports whether its projection covered the
//! object, and once every one has reported or ended, the drain's route is
//! decided for good: whole objects when more than half were covered, the
//! per-segment route of [`PartitionCtx`](super::scan::PartitionCtx) otherwise.

use std::collections::HashSet;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Waker};

use ravel_query::{CoverageVerdict, CoverageVerdictSink};

/// How a decided drain opens the segments it takes from then on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum DrainDecision {
    /// Every segment [`PartitionCtx::open_by_column_chunk`] routes ranged,
    /// for the projection estimate or for a `trace_id IS NOT NULL` conjunct,
    /// is opened whole, with no probe.
    ///
    /// [`PartitionCtx::open_by_column_chunk`]: super::scan::PartitionCtx::open_by_column_chunk
    Whole,
    /// Every segment keeps the route [`PartitionCtx::open_by_column_chunk`]
    /// gives it.
    ///
    /// [`PartitionCtx::open_by_column_chunk`]: super::scan::PartitionCtx::open_by_column_chunk
    PerSegment,
}

/// One full drain's sample and decision, shared by its partitions through
/// their [`UnitQueue`](super::plan::UnitQueue).
pub(super) struct DrainRoute {
    state: Mutex<RouteState>,
}

struct RouteState {
    /// The sample's segments, by snapshot ordinal, whose opens have neither
    /// reported a verdict nor ended. Empty once the route is decided.
    awaited: HashSet<usize>,
    sample: usize,
    covered: usize,
    /// The waker of each partition that skipped a read-ahead claim because
    /// the route was undecided.
    wakers: Vec<Option<Waker>>,
}

impl RouteState {
    fn decision(&self) -> Option<DrainDecision> {
        self.awaited
            .is_empty()
            .then_some(if self.covered * 2 > self.sample {
                DrainDecision::Whole
            } else {
                DrainDecision::PerSegment
            })
    }
}

impl DrainRoute {
    /// The route of a drain of `partitions` partitions whose sample is the
    /// segments at the snapshot ordinals `sample`. An empty sample is decided
    /// at once: the drain has no ranged-routed segment.
    pub(super) fn new(sample: impl IntoIterator<Item = usize>, partitions: usize) -> Self {
        let awaited: HashSet<usize> = sample.into_iter().collect();
        DrainRoute {
            state: Mutex::new(RouteState {
                sample: awaited.len(),
                awaited,
                covered: 0,
                wakers: vec![None; partitions],
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, RouteState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The decision, or `None` while a sample open is still awaited.
    pub(super) fn decision(&self) -> Option<DrainDecision> {
        self.lock().decision()
    }

    /// [`Self::decision`], registering `cx`'s waker for `partition` while
    /// there is none, under one lock so the decision cannot fall between the
    /// two.
    pub(super) fn poll_decision(
        &self,
        partition: usize,
        cx: &Context<'_>,
    ) -> Option<DrainDecision> {
        let mut state = self.lock();
        let decision = state.decision();
        if decision.is_none()
            && let Some(slot) = state.wakers.get_mut(partition)
        {
            match slot {
                Some(waker) => waker.clone_from(cx.waker()),
                None => *slot = Some(cx.waker().clone()),
            }
        }
        decision
    }

    /// The sample membership of the segment at snapshot ordinal `ordinal`,
    /// for the partition that just took it; `None` when it is not in the
    /// sample.
    pub(super) fn sample_open(self: &Arc<Self>, ordinal: usize) -> Option<SampleOpen> {
        if !self.lock().awaited.contains(&ordinal) {
            return None;
        }
        let route = Arc::clone(self);
        Some(SampleOpen {
            route: Arc::clone(self),
            ordinal,
            sink: CoverageVerdictSink::new(move |verdict| {
                route.settle(ordinal, verdict == CoverageVerdict::Covered);
            }),
        })
    }

    /// Counts the sample open of the segment at `ordinal` once: a later call
    /// for the same segment changes nothing. The one that settles the last
    /// sample open decides the route and wakes every registered partition.
    fn settle(&self, ordinal: usize, covered: bool) {
        let wake = {
            let mut state = self.lock();
            if !state.awaited.remove(&ordinal) {
                return;
            }
            state.covered += usize::from(covered);
            if !state.awaited.is_empty() {
                return;
            }
            std::mem::take(&mut state.wakers)
        };
        wake.into_iter().flatten().for_each(Waker::wake);
    }
}

/// A partition's hold on one sample segment while it opens it, a retried open
/// included. Dropping it ends the open: one that reported no verdict counts
/// as ranged, so a failed or abandoned open cannot leave the route undecided.
/// An open whose every block was pruned has no page to weigh, reports none and
/// counts as ranged the same way.
pub(super) struct SampleOpen {
    route: Arc<DrainRoute>,
    ordinal: usize,
    sink: CoverageVerdictSink,
}

impl SampleOpen {
    /// The sink every open of this segment reports its verdict to.
    pub(super) fn sink(&self) -> CoverageVerdictSink {
        self.sink.clone()
    }
}

impl Drop for SampleOpen {
    fn drop(&mut self) {
        self.route.settle(self.ordinal, false);
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use futures::task::noop_waker;

    /// The decision once the sample's opens settle with `verdicts`, `None`
    /// for one dropped without a verdict.
    fn decide(verdicts: &[Option<bool>]) -> Option<DrainDecision> {
        let route = Arc::new(DrainRoute::new(0..verdicts.len(), 1));
        for (ordinal, verdict) in verdicts.iter().enumerate() {
            assert_eq!(route.decision(), None, "undecided before the last");
            let open = route.sample_open(ordinal).expect("in the sample");
            if let Some(covered) = verdict {
                route.settle(ordinal, *covered);
            }
            drop(open);
        }
        route.decision()
    }

    #[test]
    fn whole_needs_more_than_half_of_the_sample_covered() {
        use DrainDecision::{PerSegment, Whole};
        let (c, r) = (Some(true), Some(false));
        for (verdicts, expected) in [
            (vec![c], Whole),
            (vec![r], PerSegment),
            (vec![None], PerSegment),
            (vec![c, r], PerSegment),
            (vec![c, None], PerSegment),
            (vec![c, c, r], Whole),
            (vec![r, c, c], Whole),
            (vec![c, None, None], PerSegment),
            (vec![c, c, None], Whole),
        ] {
            assert_eq!(decide(&verdicts), Some(expected), "{verdicts:?}");
        }
    }

    /// A segment settles once: neither its open ending nor a second verdict
    /// changes what the first one counted, and one outside the sample counts
    /// nothing.
    #[test]
    fn a_segment_counts_once() {
        let route = Arc::new(DrainRoute::new([3, 5, 7], 1));
        assert!(route.sample_open(4).is_none());
        for ordinal in [3, 3, 4, 3, 5] {
            route.settle(ordinal, true);
        }
        assert!(route.sample_open(3).is_none(), "already settled");
        assert_eq!(route.decision(), None, "segment 7 is still out");
        route.settle(7, false);
        assert_eq!(route.decision(), Some(DrainDecision::Whole));
        for ordinal in [3, 5, 7] {
            route.settle(ordinal, false);
        }
        assert_eq!(route.decision(), Some(DrainDecision::Whole), "final");
    }

    #[test]
    fn an_empty_sample_is_decided_at_once() {
        let route = DrainRoute::new([], 2);
        let waker = noop_waker();
        assert_eq!(
            route.poll_decision(0, &Context::from_waker(&waker)),
            Some(DrainDecision::PerSegment)
        );
    }
}
