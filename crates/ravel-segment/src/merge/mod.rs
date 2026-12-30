//! The merge of one series' metric samples across sources: the duplicate-sample
//! order, the k-way merge of decoded runs, and the two-run step the query
//! engine's streaming fold is built from.
//!
//! The query engine and any other reader that must see the samples a query
//! sees call this one implementation. It covers metric samples only: samples
//! derived from log records (ADR-1103) may repeat a timestamp, each of them
//! counts, and none of them passes through here.

mod level;
mod order;
mod runs;

pub use level::{
    FoldValue, FoldedSample, ProvenancePrefix, first_after, first_at_least, merge_into, merged_len,
    push_sample,
};
pub use order::{DedupKey, serves_over};
pub use runs::{
    HistogramSeriesRun, HistogramSortKey, RunMergeError, RunPriorities, SeriesRun, YieldBudget,
    histogram_sort_key, merge_histogram_series_runs, merge_series_runs,
};
