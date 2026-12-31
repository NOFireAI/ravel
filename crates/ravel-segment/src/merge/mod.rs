//! The merge of one series' metric samples across sources: the duplicate-sample
//! order, the k-way merge of decoded runs, and the two-run step the query
//! engine's streaming fold is built from.
//!
//! The query engine calls it, and `ravel_promql::series_merge::merge_series`
//! offers it to a reader outside the engine. It covers metric samples only:
//! samples derived from log records (ADR-1103) may repeat a timestamp and each
//! of them counts, so they must not be merged here.

mod level;
mod order;
mod runs;
mod temporality;

pub use level::{
    DELTA_TAG, FoldValue, FoldedSample, ProvenancePrefix, first_after, first_at_least, merge_into,
    merged_len, push_sample,
};
pub use order::{DedupKey, serves_over};
pub use runs::{
    HistogramSeriesRun, HistogramSortKey, RunMergeError, RunPriorities, SeriesRun, YieldBudget,
    histogram_sort_key, merge_histogram_series_runs, merge_series_runs,
};
pub use temporality::{Temporality, TemporalityRun, TemporalityRuns, temporality_of};

#[cfg(test)]
#[allow(clippy::expect_used)]
mod delta_tests;

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use ravel_types::Sample;

    use super::*;
    use crate::SampleProvenance;

    /// A staleness marker's bits.
    const STALE: u64 = 0x7ff0_0000_0000_0002;

    fn run(samples: &[(i64, u64)], created: i64) -> SeriesRun {
        SeriesRun {
            timestamps: samples.iter().map(|s| s.0).collect(),
            values: samples.iter().map(|s| f64::from_bits(s.1)).collect(),
            priorities: RunPriorities::RunWide((created, 1, 1)),
            temporality: Temporality::Cumulative,
        }
    }

    fn merge(runs: &[SeriesRun], max: usize) -> Result<Vec<(i64, u64)>, RunMergeError> {
        let mut out: Vec<Sample> = Vec::new();
        merge_series_runs(runs, &mut YieldBudget { yielded: 0, max }, &mut out)?;
        Ok(out.iter().map(|s| (s.ts_ns, s.value.to_bits())).collect())
    }

    #[test]
    fn the_newer_write_wins_a_shared_timestamp_marker_or_not() {
        let five = 5.0f64.to_bits();
        let older = run(&[(1, u64::MAX), (2, STALE), (3, five)], 1);
        let newer = run(&[(1, STALE), (2, five)], 2);
        let want = Ok(vec![(1, STALE), (2, five), (3, five)]);
        assert_eq!(merge(&[older.clone(), newer.clone()], 3), want);
        assert_eq!(merge(&[newer, older], 3), want);
    }

    #[test]
    fn a_malformed_run_or_a_spent_budget_is_a_typed_error() {
        assert_eq!(
            merge(&[run(&[(5, 0), (3, 0)], 1)], 9),
            Err(RunMergeError::NonMonotonicSamples { prev: 5, next: 3 })
        );
        assert_eq!(
            merge(&[run(&[(1, 0), (2, 0), (3, 0)], 1)], 2),
            Err(RunMergeError::TooManySamples { count: 3, max: 2 })
        );
        let mut short = run(&[(1, 0), (2, 0)], 1);
        short.priorities = RunPriorities::PerSample(vec![SampleProvenance {
            created_unix_ns: 1,
            writer_epoch: 1,
            writer_seq: 1,
            in_page_index: 0,
        }]);
        assert_eq!(
            merge(&[short], 9),
            Err(RunMergeError::PrioritySampleCountMismatch {
                priorities: 1,
                samples: 2
            })
        );
    }

    #[test]
    fn a_level_keeps_the_served_sample_of_a_repeated_timestamp() {
        let prefixes = [(1, 1, 1), (2, 1, 1)];
        let sample = |ts, prefix, value| FoldedSample {
            ts,
            prefix,
            in_page_index: 0,
            value,
        };
        let mut level = Vec::new();
        push_sample(&prefixes, &mut level, sample(1, 1, 7.0)).expect("first");
        push_sample(&prefixes, &mut level, sample(1, 0, 9.0)).expect("older write loses");
        push_sample(&prefixes, &mut level, sample(2, 0, 1.0)).expect("later sample");
        push_sample(&prefixes, &mut level, sample(2, 1, 0.5)).expect("newer write wins");
        let held: Vec<(i64, f64)> = level.iter().map(|s| (s.ts, s.value)).collect();
        assert_eq!(held, [(1, 7.0), (2, 0.5)]);
        assert_eq!(
            push_sample(&prefixes, &mut level, sample(1, 1, 0.0)),
            Err(RunMergeError::NonMonotonicSamples { prev: 2, next: 1 })
        );
    }
}
