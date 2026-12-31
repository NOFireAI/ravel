//! The k-way merge of one series' decoded runs under the duplicate-sample
//! order ([`serves_over`]), for scalar and native-histogram runs.

use std::cmp::Reverse;
use std::collections::BinaryHeap;

use ravel_types::Sample;

use super::order::{DedupKey, serves_over};
use super::temporality::{Temporality, TemporalityRuns};
use crate::histogram::{HistogramCounts, HistogramSpan, HistogramValue, ResetHint};
use crate::reader::SampleProvenance;
use crate::writer::HistogramSample;

/// A merge of one series' runs that failed. No partial result is an answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum RunMergeError {
    #[error("decoded segment run is not ascending by timestamp: {prev} was followed by {next}")]
    NonMonotonicSamples { prev: i64, next: i64 },
    #[error(
        "run carries {priorities} per-sample dedup priorities but {samples} samples; the column must be parallel to the samples"
    )]
    PrioritySampleCountMismatch { priorities: usize, samples: usize },
    #[error("merge yielded {count} samples, exceeding the limit of {max}")]
    TooManySamples { count: usize, max: usize },
}

/// One candidate sample for a (series, timestamp, temporality) slot, carrying
/// the ordering tuple from ADR-0010 §5 plus the raw value, for the
/// greatest-wins comparison in [`is_greater`]. The timestamp and temporality
/// are the merge key and live outside the candidate; only the fields that
/// break a tie within one slot are held here.
#[derive(Debug, Clone, Copy)]
pub(super) struct Candidate {
    pub(super) value: f64,
    pub(super) priority: (i64, u64, u64, u32),
}

/// Cross-segment (and within-segment) duplicate-sample order: the shared
/// [`serves_over`] rule, which documents it.
///
/// When the query engine feeds this merge from cross-cluster federation
/// (`federate_scalar`) the winner for a mirrored `(series_id, ts)` is
/// deterministic but not meaningfully ordered (ADR-0071). The discovery union
/// (`federate_discovery`) does not reach this site: it enumerates series
/// identities with no per-sample tie-break.
#[inline]
pub(super) fn is_greater(a: &Candidate, b: &Candidate) -> bool {
    serves_over(
        &DedupKey::new(a.priority, a.value),
        &DedupKey::new(b.priority, b.value),
    )
}

/// Where one run's samples get their ADR-0010 §5 dedup priorities from. The
/// two shapes are exclusive by construction (an enum, not a prefix plus an
/// optional column): a run either shares one write's provenance or carries its
/// own per-sample column, and "both" or "neither" must not be
/// representable, since either would leave the winner at an overlapping
/// timestamp silently ambiguous.
///
/// [`RunWide`](Self::RunWide) is the common path: it holds three integers
/// inline, allocates nothing, and derives the fourth element of the key from
/// array position. [`PerSample`](Self::PerSample) is for a run that merged several
/// writes' samples, where positions no longer reconstruct that fourth element
/// (ADR-0092 "Why 11.46 is not the target", decision 1).
#[derive(Debug, Clone)]
pub enum RunPriorities {
    /// `(created_unix_ns, writer_epoch, writer_seq)` shared by every sample in
    /// the run; the sample's position in `timestamps` is the fourth element.
    RunWide((i64, u64, u64)),
    /// One explicit four-element key per sample, positionally parallel to the
    /// run's `timestamps`/`values`.
    PerSample(Vec<SampleProvenance>),
}

impl RunPriorities {
    /// The dedup priority of the sample at `pos`, or `None` if a per-sample
    /// column is too short to have one (impossible after
    /// [`check_len`](Self::check_len), and an error rather than an index panic
    /// if that ever regresses).
    #[inline]
    pub fn at(&self, pos: usize) -> Option<(i64, u64, u64, u32)> {
        match self {
            RunPriorities::RunWide((created, epoch, seq)) => Some((
                *created,
                *epoch,
                *seq,
                u32::try_from(pos).unwrap_or(u32::MAX),
            )),
            RunPriorities::PerSample(column) => column.get(pos).map(SampleProvenance::as_tuple),
        }
    }

    /// Number of entries a per-sample column holds; `None` for the run-wide
    /// shape, which has no column to disagree with anything.
    pub fn column_len(&self) -> Option<usize> {
        match self {
            RunPriorities::RunWide(_) => None,
            RunPriorities::PerSample(column) => Some(column.len()),
        }
    }

    /// Rejects a per-sample column that is not parallel to a run of `samples`
    /// samples. A short column would leave later samples with no priority and a
    /// long one would carry priorities for samples that do not exist; both are
    /// a typed error, never a silent truncation of either side.
    pub fn check_len(&self, samples: usize) -> Result<(), RunMergeError> {
        match self.column_len() {
            None => Ok(()),
            Some(len) if len == samples => Ok(()),
            Some(len) => Err(RunMergeError::PrioritySampleCountMismatch {
                priorities: len,
                samples,
            }),
        }
    }
}

/// One decoded run of a single series, kept in on-disk order (ascending ts,
/// duplicate timestamps preserved; docs/segment-format.md "Sample order within
/// a page"). `priorities` says where each sample's ADR-0010 §5 dedup key comes
/// from: one run-wide prefix plus array position, or an explicit per-sample
/// column (a run-merged run, issue #315).
#[derive(Debug, Clone)]
pub struct SeriesRun {
    pub timestamps: Vec<i64>,
    /// Parallel to `timestamps`.
    pub values: Vec<f64>,
    pub priorities: RunPriorities,
    /// Of every sample in the run: an object stores a series' run under one
    /// value kind.
    pub temporality: Temporality,
}

/// Counts samples as the k-way merge *yields* them (post-dedup), enforcing
/// the max-samples budget on the yielded stream rather than on a fully
/// materialized window. The budget trips at exactly `max + 1`, so peak work
/// is bounded by the budget itself, not by the query's full result size
/// (docs/query-engine.md "Budgets", count-yielded semantics).
pub struct YieldBudget {
    pub yielded: usize,
    pub max: usize,
}

impl YieldBudget {
    fn count_one(&mut self) -> Result<(), RunMergeError> {
        self.yielded += 1;
        if self.yielded > self.max {
            return Err(RunMergeError::TooManySamples {
                count: self.yielded,
                max: self.max,
            });
        }
        Ok(())
    }
}

/// Lazily k-way merges one series' per-segment `runs` into `out`, ascending
/// by timestamp, then cumulative before delta, with one sample per
/// `(timestamp, temporality)`, and returns which of `out`'s samples are delta.
/// The returned runs index into `out`, which must be empty. Each run is
/// individually sorted ascending by ts (RSEG page order) and holds one
/// temporality, so a min-heap keyed by both suffices; there is no full sort.
/// At each distinct key every candidate across all runs (including duplicate
/// timestamps within a run) is considered and the greatest under
/// [`serves_over`] wins, whatever order the runs are given in. Every emitted
/// sample is counted through `budget`.
///
/// A candidate's priority comes from its run's [`RunPriorities`], so a
/// run-merged run's explicit per-sample column is read per sample while a
/// run-wide run derives the fourth element from position.
///
/// Each run's `values` must be as long as its `timestamps`; a shorter one
/// panics on the index. `ravel_promql::series_merge::merge_series` checks it.
pub fn merge_series_runs(
    runs: &[SeriesRun],
    budget: &mut YieldBudget,
    out: &mut Vec<Sample>,
) -> Result<TemporalityRuns, RunMergeError> {
    // Up front, before any sample is emitted: a per-sample column that is not
    // parallel to its run fails the whole merge rather than yielding a prefix
    // of the right answer.
    for run in runs {
        run.priorities.check_len(run.timestamps.len())?;
    }
    // Min-heap of each run's current head as (ts, temporality, run_idx);
    // `Reverse` turns the max-heap into a min-heap so the smallest pending key
    // pops first.
    let mut heap: BinaryHeap<Reverse<(i64, Temporality, usize)>> = BinaryHeap::new();
    let mut temporality_runs = TemporalityRuns::cumulative();
    let mut cursors = vec![0usize; runs.len()];
    for (idx, run) in runs.iter().enumerate() {
        if let Some(&ts) = run.timestamps.first() {
            heap.push(Reverse((ts, run.temporality, idx)));
        }
    }

    while let Some(&Reverse((ts, temporality, _))) = heap.peek() {
        // Gather the winner across every run head equal to this key, draining
        // each run's consecutive equal-ts streak before advancing it.
        let mut best: Option<Candidate> = None;
        while let Some(Reverse((head_ts, head_temporality, idx))) = heap.pop() {
            if (head_ts, head_temporality) != (ts, temporality) {
                heap.push(Reverse((head_ts, head_temporality, idx)));
                break;
            }
            let run = &runs[idx];
            let mut pos = cursors[idx];
            while pos < run.timestamps.len() && run.timestamps[pos] == ts {
                let Some(priority) = run.priorities.at(pos) else {
                    return Err(RunMergeError::PrioritySampleCountMismatch {
                        priorities: run.priorities.column_len().unwrap_or(0),
                        samples: run.timestamps.len(),
                    });
                };
                let candidate = Candidate {
                    value: run.values[pos],
                    priority,
                };
                best = match best {
                    Some(current) if is_greater(&current, &candidate) => Some(current),
                    _ => Some(candidate),
                };
                pos += 1;
            }
            cursors[idx] = pos;
            if let Some(&next_ts) = run.timestamps.get(pos) {
                // A run is a decoded RSEG page and must be ascending
                // (docs/segment-format.md "Sample order within a page"). The
                // drain above stops only once `next_ts != ts`; if it fell
                // below `ts` the run itself is out of order, which would
                // otherwise re-enter the heap as a fresh, already-visited
                // minimum and double-emit or misorder output.
                if next_ts < ts {
                    return Err(RunMergeError::NonMonotonicSamples {
                        prev: ts,
                        next: next_ts,
                    });
                }
                heap.push(Reverse((next_ts, temporality, idx)));
            }
        }
        if let Some(candidate) = best {
            budget.count_one()?;
            temporality_runs.push(out.len(), temporality);
            out.push(Sample {
                ts_ns: ts,
                value: candidate.value,
            });
        }
    }
    Ok(temporality_runs)
}

// --- Native-histogram dedup total order ---
//
// Generalizes `is_greater`/`merge_series_runs` to histogram structural
// comparison by bit pattern. The query engine groups the per-segment
// histogram runs and drains them through `merge_histogram_series_runs` below;
// the evaluator's float form of each result is
// `ravel_promql::series_merge::histogram_value_to_float`.

/// Bit-pattern total order over one [`HistogramValue`]'s full structure:
/// every float field compared by its raw bit pattern (never `==`/`PartialOrd`
/// on `f64` itself), so NaN payloads and -0.0 are significant, matching
/// `f64::to_bits()`'s role in the scalar tiebreak ([`serves_over`]).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct HistogramSortKey {
    scale: i32,
    zero_threshold_bits: u64,
    sum_bits: Option<u64>,
    custom_values_bits: Option<Vec<u64>>,
    positive_spans: Vec<(i32, u32)>,
    negative_spans: Vec<(i32, u32)>,
    counts: CountsSortKey,
    reset_hint_rank: u8,
}

/// Bit-pattern projection of [`HistogramCounts`]. Variant order (`Int` before
/// `Float`) gives the two kinds a stable, deterministic relative rank;
/// nothing in the format requires one kind to structurally outrank the other,
/// so any fixed order is correct as long as it never changes (it decides
/// duplicate-sample winners).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum CountsSortKey {
    Int {
        zero_count: u64,
        count: u64,
        positive: Vec<u64>,
        negative: Vec<u64>,
    },
    Float {
        zero_count_bits: u64,
        count_bits: u64,
        positive_bits: Vec<u64>,
        negative_bits: Vec<u64>,
    },
}

/// Stable, deterministic rank for [`ResetHint`] (which has no `Ord` of its
/// own): only used to make [`HistogramSortKey`] total, not tied to the format's
/// wire encoding.
fn reset_hint_rank(hint: ResetHint) -> u8 {
    match hint {
        ResetHint::Unknown => 0,
        ResetHint::Yes => 1,
        ResetHint::No => 2,
        ResetHint::Gauge => 3,
    }
}

fn spans_sort_key(spans: &[HistogramSpan]) -> Vec<(i32, u32)> {
    spans.iter().map(|s| (s.offset, s.length)).collect()
}

pub fn histogram_sort_key(v: &HistogramValue) -> HistogramSortKey {
    let counts = match &v.counts {
        HistogramCounts::Int {
            zero_count,
            count,
            positive,
            negative,
        } => CountsSortKey::Int {
            zero_count: *zero_count,
            count: *count,
            positive: positive.clone(),
            negative: negative.clone(),
        },
        HistogramCounts::Float {
            zero_count,
            count,
            positive,
            negative,
        } => CountsSortKey::Float {
            zero_count_bits: zero_count.to_bits(),
            count_bits: count.to_bits(),
            positive_bits: positive.iter().map(|f| f.to_bits()).collect(),
            negative_bits: negative.iter().map(|f| f.to_bits()).collect(),
        },
    };
    HistogramSortKey {
        scale: v.scale,
        zero_threshold_bits: v.zero_threshold.to_bits(),
        sum_bits: v.sum.map(f64::to_bits),
        custom_values_bits: v
            .custom_values
            .as_ref()
            .map(|cv| cv.iter().map(|f| f.to_bits()).collect()),
        positive_spans: spans_sort_key(&v.positive_spans),
        negative_spans: spans_sort_key(&v.negative_spans),
        counts,
        reset_hint_rank: reset_hint_rank(v.reset_hint),
    }
}

/// Histogram counterpart to [`Candidate`]: same provenance priority, paired
/// with a full [`HistogramValue`] instead of a plain `f64`.
struct HistogramCandidate {
    value: HistogramValue,
    priority: (i64, u64, u64, u32),
}

/// Histogram counterpart to [`is_greater`]: same priority-prefix-first
/// total order, tie-broken by [`histogram_sort_key`] instead of a plain
/// `value.to_bits()`.
fn histogram_is_greater(a: &HistogramCandidate, b: &HistogramCandidate) -> bool {
    (a.priority, histogram_sort_key(&a.value)) > (b.priority, histogram_sort_key(&b.value))
}

/// Histogram counterpart to [`SeriesRun`]: one decoded run of a single
/// histogram-kind series, kept in on-disk order, carrying its dedup priorities
/// in either [`RunPriorities`] shape.
#[derive(Debug, Clone)]
pub struct HistogramSeriesRun {
    pub timestamps: Vec<i64>,
    /// Parallel to `timestamps`.
    pub values: Vec<HistogramValue>,
    pub priorities: RunPriorities,
    /// Of every sample in the run, as in [`SeriesRun::temporality`].
    pub temporality: Temporality,
}

/// Histogram counterpart to [`merge_series_runs`]: identical k-way merge
/// shape (min-heap by ts and temporality, drain equal heads, pick the winner by
/// priority and then by [`histogram_sort_key`]) and the same returned runs,
/// yielding [`HistogramSample`]s. Priorities are read through
/// [`RunPriorities`] per sample, exactly as on the scalar path. Like it, this
/// panics on a run with fewer values than timestamps.
pub fn merge_histogram_series_runs(
    runs: &[HistogramSeriesRun],
    budget: &mut YieldBudget,
    out: &mut Vec<HistogramSample>,
) -> Result<TemporalityRuns, RunMergeError> {
    for run in runs {
        run.priorities.check_len(run.timestamps.len())?;
    }
    let mut heap: BinaryHeap<Reverse<(i64, Temporality, usize)>> = BinaryHeap::new();
    let mut temporality_runs = TemporalityRuns::cumulative();
    let mut cursors = vec![0usize; runs.len()];
    for (idx, run) in runs.iter().enumerate() {
        if let Some(&ts) = run.timestamps.first() {
            heap.push(Reverse((ts, run.temporality, idx)));
        }
    }

    while let Some(&Reverse((ts, temporality, _))) = heap.peek() {
        let mut best: Option<HistogramCandidate> = None;
        while let Some(Reverse((head_ts, head_temporality, idx))) = heap.pop() {
            if (head_ts, head_temporality) != (ts, temporality) {
                heap.push(Reverse((head_ts, head_temporality, idx)));
                break;
            }
            let run = &runs[idx];
            let mut pos = cursors[idx];
            while pos < run.timestamps.len() && run.timestamps[pos] == ts {
                let Some(priority) = run.priorities.at(pos) else {
                    return Err(RunMergeError::PrioritySampleCountMismatch {
                        priorities: run.priorities.column_len().unwrap_or(0),
                        samples: run.timestamps.len(),
                    });
                };
                let candidate = HistogramCandidate {
                    value: run.values[pos].clone(),
                    priority,
                };
                best = match best {
                    Some(current) if histogram_is_greater(&current, &candidate) => Some(current),
                    _ => Some(candidate),
                };
                pos += 1;
            }
            cursors[idx] = pos;
            if let Some(&next_ts) = run.timestamps.get(pos) {
                if next_ts < ts {
                    return Err(RunMergeError::NonMonotonicSamples {
                        prev: ts,
                        next: next_ts,
                    });
                }
                heap.push(Reverse((next_ts, temporality, idx)));
            }
        }
        if let Some(candidate) = best {
            budget.count_one()?;
            temporality_runs.push(out.len(), temporality);
            out.push(HistogramSample {
                ts_ns: ts,
                value: candidate.value,
            });
        }
    }
    Ok(temporality_runs)
}
