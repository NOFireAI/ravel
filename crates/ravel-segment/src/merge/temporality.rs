//! Which of a series' samples are delta. The merge keeps a cumulative and a
//! delta sample at one timestamp apart (ADR-5698 decision 5) and returns this
//! beside the merged samples.

use crate::ValueKind;

/// Whether a sample is the change over its own interval (delta) or not
/// (ADR-5698). `Cumulative` covers every sample that is not delta: cumulative
/// counters and gauges alike.
///
/// The variant order is the order of the two samples a series may hold at one
/// timestamp: the cumulative one comes first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Temporality {
    Cumulative,
    Delta,
}

/// The temporality of a stored value kind.
pub fn temporality_of(kind: ValueKind) -> Temporality {
    if kind.is_delta() {
        Temporality::Delta
    } else {
        Temporality::Cumulative
    }
}

/// One maximal stretch of a series' samples sharing a temporality: it starts at
/// sample index `start` and ends where the next run starts, or at the last
/// sample.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TemporalityRun {
    pub start: usize,
    pub temporality: Temporality,
}

/// Which of a series' samples are delta, as runs over their indexes. A series
/// with no delta sample holds no run and allocates nothing.
///
/// Built by [`push`](Self::push)ing each sample's index and temporality in
/// order, so the runs are ascending by `start`, the first starts at 0, and
/// neighbours differ.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TemporalityRuns {
    /// Empty unless some sample is delta.
    runs: Vec<TemporalityRun>,
}

impl TemporalityRuns {
    /// No delta sample.
    pub const fn cumulative() -> Self {
        TemporalityRuns { runs: Vec::new() }
    }

    /// No run yet, with room for `runs` of them.
    pub fn with_capacity(runs: usize) -> Self {
        TemporalityRuns {
            runs: Vec::with_capacity(runs),
        }
    }

    /// Records the temporality of the sample at `index`. Indexes must be
    /// pushed in ascending order from 0. Allocates only once a delta sample
    /// has been pushed.
    pub fn push(&mut self, index: usize, temporality: Temporality) {
        let last = self.runs.last().map(|run| run.temporality);
        if last.unwrap_or(Temporality::Cumulative) == temporality {
            return;
        }
        if last.is_none() && index > 0 {
            self.runs.push(TemporalityRun {
                start: 0,
                temporality: Temporality::Cumulative,
            });
        }
        self.runs.push(TemporalityRun {
            start: index,
            temporality,
        });
    }

    /// Whether any sample is delta.
    pub fn has_delta(&self) -> bool {
        !self.runs.is_empty()
    }

    /// The runs, ascending by `start`; empty when no sample is delta.
    pub fn runs(&self) -> &[TemporalityRun] {
        &self.runs
    }

    /// The temporality of the sample at `index`.
    pub fn at(&self, index: usize) -> Temporality {
        let next = self.runs.partition_point(|run| run.start <= index);
        next.checked_sub(1)
            .and_then(|i| self.runs.get(i))
            .map_or(Temporality::Cumulative, |run| run.temporality)
    }

    /// The one temporality of the samples whose index is in `range`, or `None`
    /// when both occur there. An empty range is cumulative. One binary search
    /// over the runs.
    pub fn classify(&self, range: std::ops::Range<usize>) -> Option<Temporality> {
        if range.is_empty() {
            return Some(Temporality::Cumulative);
        }
        let next = self.runs.partition_point(|run| run.start <= range.start);
        // Neighbouring runs differ, so a range reaching past the run its first
        // sample is in holds both temporalities.
        if self.runs.get(next).is_some_and(|run| run.start < range.end) {
            return None;
        }
        Some(
            next.checked_sub(1)
                .and_then(|i| self.runs.get(i))
                .map_or(Temporality::Cumulative, |run| run.temporality),
        )
    }

    /// The runs of the samples in `range`, indexed from its start.
    pub fn slice(&self, range: std::ops::Range<usize>) -> Self {
        let mut out = Self::cumulative();
        if range.is_empty() || !self.has_delta() {
            return out;
        }
        out.push(0, self.at(range.start));
        for run in &self.runs {
            if run.start > range.start && run.start < range.end {
                out.push(run.start - range.start, run.temporality);
            }
        }
        out
    }

    /// The heap bytes the runs hold, by capacity.
    pub fn heap_bytes(&self) -> u64 {
        (self.runs.capacity() as u64).saturating_mul(std::mem::size_of::<TemporalityRun>() as u64)
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn runs_of(kinds: &[Temporality]) -> TemporalityRuns {
        let mut runs = TemporalityRuns::cumulative();
        for (index, kind) in kinds.iter().enumerate() {
            runs.push(index, *kind);
        }
        runs
    }

    #[test]
    fn an_all_cumulative_series_allocates_no_run() {
        let runs = runs_of(&[Temporality::Cumulative; 1_000]);
        assert_eq!(runs, TemporalityRuns::cumulative());
        assert_eq!(runs.heap_bytes(), 0);
        assert!(!runs.has_delta());
    }

    proptest! {
        /// The runs answer every question a per-sample column would.
        #[test]
        fn temporality_runs_answer_as_a_per_sample_column(
            delta in prop::collection::vec(any::<bool>(), 0..20),
            lo in 0usize..22,
            len in 0usize..22,
        ) {
            let kinds: Vec<Temporality> = delta
                .iter()
                .map(|d| if *d { Temporality::Delta } else { Temporality::Cumulative })
                .collect();
            let runs = runs_of(&kinds);
            prop_assert_eq!(runs.has_delta(), delta.contains(&true));
            for (index, kind) in kinds.iter().enumerate() {
                prop_assert_eq!(runs.at(index), *kind);
            }
            let lo = lo.min(kinds.len());
            let hi = (lo + len).min(kinds.len());
            let window = &delta[lo..hi];
            let want = match (window.contains(&false), window.contains(&true)) {
                (true, true) => None,
                (false, true) => Some(Temporality::Delta),
                _ => Some(Temporality::Cumulative),
            };
            prop_assert_eq!(runs.classify(lo..hi), want);
            prop_assert_eq!(runs.slice(lo..hi), runs_of(&kinds[lo..hi]));
            let changes = kinds.windows(2).filter(|w| w[0] != w[1]).count();
            let want = if delta.contains(&true) { changes + 1 } else { 0 };
            prop_assert_eq!(runs.runs().len(), want);
        }
    }
}
