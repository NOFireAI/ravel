//! The query fold's incremental form of the merge: a level is one series'
//! samples in ascending timestamp order with one sample per timestamp, and
//! [`push_sample`] and [`merge_into`] keep it so under the order
//! [`merge_series_runs`](super::merge_series_runs) and
//! [`merge_histogram_series_runs`](super::merge_histogram_series_runs) use.
//!
//! Nothing here charges a memory budget. The caller sizes each buffer
//! ([`merged_len`]) and charges it before allocating it; a push past that
//! capacity grows the buffer uncharged. [`merge_into`] reports the heap bytes
//! of the samples it drops.

use super::runs::{Candidate, RunMergeError, histogram_sort_key, is_greater};
use crate::histogram::{HistogramCounts, HistogramSpan, HistogramValue};

/// `(created_unix_ns, writer_epoch, writer_seq)`: the part of a sample's
/// dedup key its object shares. The fold stores it once per distinct value.
pub type ProvenancePrefix = (i64, u64, u64);

/// A sample value the fold can rank and charge.
pub trait FoldValue: Clone {
    /// Whether `(a_priority, a)` is served over `(b_priority, b)` at one
    /// `(series, ts)` slot.
    fn serves_over(
        a_priority: (i64, u64, u64, u32),
        a: &Self,
        b_priority: (i64, u64, u64, u32),
        b: &Self,
    ) -> bool;

    /// Heap bytes the value holds beyond its inline size.
    fn heap_len(&self) -> u64;
}

impl FoldValue for f64 {
    #[inline]
    fn serves_over(
        a_priority: (i64, u64, u64, u32),
        a: &Self,
        b_priority: (i64, u64, u64, u32),
        b: &Self,
    ) -> bool {
        is_greater(
            &Candidate {
                value: *a,
                priority: a_priority,
            },
            &Candidate {
                value: *b,
                priority: b_priority,
            },
        )
    }

    #[inline]
    fn heap_len(&self) -> u64 {
        0
    }
}

impl FoldValue for HistogramValue {
    /// The histogram merge's order. It compares the priority first and the
    /// structural key only on a priority tie, so the key is built only then.
    #[inline]
    fn serves_over(
        a_priority: (i64, u64, u64, u32),
        a: &Self,
        b_priority: (i64, u64, u64, u32),
        b: &Self,
    ) -> bool {
        match a_priority.cmp(&b_priority) {
            std::cmp::Ordering::Equal => histogram_sort_key(a) > histogram_sort_key(b),
            ordering => ordering == std::cmp::Ordering::Greater,
        }
    }

    #[inline]
    fn heap_len(&self) -> u64 {
        let spans = self.positive_spans.len() + self.negative_spans.len();
        let buckets = match &self.counts {
            HistogramCounts::Int {
                positive, negative, ..
            } => positive.len() + negative.len(),
            HistogramCounts::Float {
                positive, negative, ..
            } => positive.len() + negative.len(),
        };
        let custom = self.custom_values.as_ref().map_or(0, Vec::len);
        (spans * std::mem::size_of::<HistogramSpan>()
            + (buckets + custom) * std::mem::size_of::<u64>()) as u64
    }
}

/// One held sample: its timestamp, value, and dedup priority, the priority's
/// shared prefix stored as an index into the fold's prefix table.
#[derive(Debug, Clone)]
pub struct FoldedSample<V> {
    pub ts: i64,
    pub prefix: u32,
    pub in_page_index: u32,
    pub value: V,
}

/// Appends `sample` to `level`, or, when the level's last sample has its
/// timestamp, keeps the one of the two served over the other. A sample older
/// than the level's last is [`RunMergeError::NonMonotonicSamples`].
#[inline]
pub fn push_sample<V: FoldValue>(
    prefixes: &[ProvenancePrefix],
    level: &mut Vec<FoldedSample<V>>,
    sample: FoldedSample<V>,
) -> Result<(), RunMergeError> {
    match level.last_mut() {
        Some(last) if sample.ts < last.ts => {
            return Err(RunMergeError::NonMonotonicSamples {
                prev: last.ts,
                next: sample.ts,
            });
        }
        Some(last) if sample.ts == last.ts => {
            if serves_over(prefixes, &sample, last) {
                *last = sample;
            }
        }
        _ => level.push(sample),
    }
    Ok(())
}

fn priority<V>(prefixes: &[ProvenancePrefix], s: &FoldedSample<V>) -> (i64, u64, u64, u32) {
    let (created, epoch, seq) =
        prefixes
            .get(s.prefix as usize)
            .copied()
            .unwrap_or((i64::MIN, 0, 0));
    (created, epoch, seq, s.in_page_index)
}

fn serves_over<V: FoldValue>(
    prefixes: &[ProvenancePrefix],
    a: &FoldedSample<V>,
    b: &FoldedSample<V>,
) -> bool {
    V::serves_over(
        priority(prefixes, a),
        &a.value,
        priority(prefixes, b),
        &b.value,
    )
}

/// The samples [`merge_into`] keeps from `a` and `b`, two sorted runs of
/// one sample per timestamp: both lengths less the timestamps they share,
/// which can only lie where their spans overlap.
pub fn merged_len<V>(a: &[FoldedSample<V>], b: &[FoldedSample<V>]) -> usize {
    let total = a.len() + b.len();
    let (Some(a_first), Some(a_last), Some(b_first), Some(b_last)) =
        (a.first(), a.last(), b.first(), b.last())
    else {
        return total;
    };
    let lo = a_first.ts.max(b_first.ts);
    let hi = a_last.ts.min(b_last.ts);
    if lo > hi {
        return total;
    }
    let window = |run: &[FoldedSample<V>]| -> (usize, usize) {
        (first_at_least(run, lo), first_after(run, hi))
    };
    let ((mut i, a_end), (mut j, b_end)) = (window(a), window(b));
    let mut shared = 0usize;
    while i < a_end && j < b_end {
        let (Some(x), Some(y)) = (a.get(i), b.get(j)) else {
            break;
        };
        match x.ts.cmp(&y.ts) {
            std::cmp::Ordering::Less => i += 1,
            std::cmp::Ordering::Greater => j += 1,
            std::cmp::Ordering::Equal => {
                shared += 1;
                i += 1;
                j += 1;
            }
        }
    }
    total - shared
}

/// The first index of sorted `run` whose timestamp is at least `lo`. A
/// level's overlap with the next lies at its end, so the search gallops back
/// from there rather than bisecting the whole level, which touches cold
/// cache lines across it.
pub fn first_at_least<V>(run: &[FoldedSample<V>], lo: i64) -> usize {
    if run.first().is_none_or(|s| s.ts >= lo) {
        return 0;
    }
    // Every sample in `run[found..]` is at or after `lo`.
    let mut found = run.len();
    let mut step = 1usize;
    loop {
        let probe = found.saturating_sub(step);
        match run.get(probe) {
            Some(s) if s.ts >= lo => {
                found = probe;
                step = step.saturating_mul(2);
            }
            _ => {
                let span = run.get(probe..found).unwrap_or_default();
                return probe + span.partition_point(|s| s.ts < lo);
            }
        }
    }
}

/// The first index of sorted `run` whose timestamp is after `hi`, galloping
/// forward from its start, where a level's overlap with the one before lies.
pub fn first_after<V>(run: &[FoldedSample<V>], hi: i64) -> usize {
    if run.last().is_none_or(|s| s.ts <= hi) {
        return run.len();
    }
    // Every sample in `run[..found]` is at or before `hi`.
    let mut found = 0usize;
    let mut step = 1usize;
    loop {
        let bound = found.saturating_add(step).min(run.len());
        match run.get(bound - 1) {
            Some(s) if s.ts <= hi => {
                found = bound;
                step = step.saturating_mul(2);
            }
            _ => {
                let span = run.get(found..bound).unwrap_or_default();
                return found + span.partition_point(|s| s.ts <= hi);
            }
        }
    }
}

/// Merges two sorted runs of one sample per timestamp into `out`, sized by
/// the caller for [`merged_len`] samples, keeping the sample served over
/// the other where both hold a timestamp, and adds the heap bytes of every
/// sample it drops to `dropped`.
pub fn merge_into<V: FoldValue>(
    prefixes: &[ProvenancePrefix],
    a: Vec<FoldedSample<V>>,
    b: Vec<FoldedSample<V>>,
    out: &mut Vec<FoldedSample<V>>,
    dropped: &mut u64,
) {
    let mut a = a.into_iter().peekable();
    let mut b = b.into_iter().peekable();
    loop {
        let take_a = match (a.peek(), b.peek()) {
            (None, None) => break,
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (Some(x), Some(y)) if x.ts != y.ts => x.ts < y.ts,
            (Some(x), Some(y)) => {
                let a_wins = serves_over(prefixes, x, y);
                let loser = if a_wins { b.next() } else { a.next() };
                if let Some(loser) = loser {
                    *dropped = dropped.saturating_add(loser.value.heap_len());
                }
                a_wins
            }
        };
        let next = if take_a { a.next() } else { b.next() };
        if let Some(sample) = next {
            out.push(sample);
        }
    }
}
