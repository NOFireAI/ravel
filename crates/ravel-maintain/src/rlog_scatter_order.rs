//! Exact per-stream row order for the one-pass scatter compaction route
//! (issue #3853, phase 4 task T4b). Nothing calls it in production yet.
//!
//! # The order
//!
//! Within one reservation batch, the RLOG merge ([`crate::rlog`]) pushes each
//! stream's rows ordered by `(ts.div_euclid(W), input_index)`, each input's
//! rows in their stored order within a coarse bucket: a stable sort of the
//! batch inputs' slices, concatenated in canonical `(writer_id, writer_epoch,
//! writer_seq)` order ([`crate::read::load_inputs`]), by `ts.div_euclid(W)`.
//! `W` is the widest sort-descriptor bucket width among the inputs, 1 ns when
//! none has one, in which case the order is `(ts, input_index)`.
//!
//! The merge cuts a stream into several batches only when `W > 1` and some
//! coarse bucket's summed cursor reservations exceed
//! `merge_cursor_budget_bytes`; it then cuts the inputs greedily in canonical
//! order and emits the batches one after another, so a later batch's early
//! buckets follow an earlier batch's late ones. This module has no notion of
//! batches: given all of a stream's fragments it emits one global sort, which
//! is the merge's order only for a single-batch stream. A caller must either
//! hand it one batch's fragments at a time, in batch order, or refuse a
//! batched stream to the k-way route as it does on
//! [`ScatterOrderError::OverBudget`].
//!
//! This module reproduces that order from a stream's *fragments*: slices of
//! one input's rows for one stream, each stored in that input's order. A row's
//! full key is [`OrderKey`] `(ts.div_euclid(W), input ordinal, row ordinal)`,
//! where the input ordinal is the input's position in canonical order and the
//! row ordinal its position in the input's stored order. Full keys are unique,
//! so ordering rows by full key is exactly the stable sort above, duplicates
//! (equal `ts`) included.
//!
//! # Runs, not rows
//!
//! [`ScatterOrderIter`] yields [`OrderRun`]s, a fragment id and a row range,
//! so a caller can slice columnar batches without per-row work:
//!
//! - **Fast path.** When a fragment opens as the only one open, every row of
//!   it before the first key of the next unopened fragment is emitted as one
//!   run: the whole fragment, or a prefix of it.
//! - **Overlap path.** While several fragments are open, a k-way merge picks
//!   the minimum head and emits the run of its rows that precede both the
//!   second-smallest head and the next unopened fragment's first key. The
//!   rest of a fragment the merge leaves as the only one open is emitted the
//!   same way, still counted as overlap rows.
//!
//! [`ScatterOrderStats`] counts the rows of each path.
//!
//! Both bounds compare full keys, never `ts` alone: a row at the same `ts` as
//! another fragment's first row may still precede it by input ordinal.
//!
//! # Admission and the open-head budget
//!
//! Fragments open in first-key order, and every unopened fragment whose first
//! coarse bucket is at or below the minimum open head's bucket is opened
//! before the next run, as the RLOG merge admits cursors. Every open fragment
//! then spans the minimum head's bucket, so the number open at once never
//! exceeds the overlap depth: the most fragments whose `[first bucket, last
//! bucket]` ranges share one bucket. [`ScatterOrderIter::new`] computes that
//! depth from the fragments' first and last keys and refuses a stream whose
//! depth exceeds [`ScatterOrderConfig::max_open_heads`] with
//! [`ScatterOrderError::OverBudget`], before emitting anything. The caller
//! maps that error to the existing k-way route; this module never merges in
//! passes, since a pass would have to hold its intermediate runs and the
//! scatter route exists to avoid exactly that. On the measured shard-hour
//! (issue #3853) the largest displacement was 6 inputs, so a stream's depth
//! there is predicted, not measured, to be about 7 inputs (more where one
//! input's adjacent fragments share a boundary bucket), well inside
//! [`DEFAULT_MAX_OPEN_HEADS`]; a refusal is reserved for streams that are far
//! more interleaved than that one.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::ops::Range;

/// Default [`ScatterOrderConfig::max_open_heads`].
pub const DEFAULT_MAX_OPEN_HEADS: usize = 64;

/// A row's full merge key: coarse bucket `ts.div_euclid(W)`, then input
/// ordinal in canonical order, then row ordinal in the input's stored order.
/// Field order is the comparison order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OrderKey {
    pub bucket: i64,
    pub input: u32,
    pub row: u64,
}

/// One input's rows for one stream, in that input's stored order.
///
/// Rows must be strictly increasing in [`OrderKey`]: coarse bucket
/// non-decreasing and row ordinal strictly increasing. The iterator checks
/// this when it opens the fragment.
///
/// Every `quantum_ns` argument must be positive, as [`ScatterOrderIter::new`]
/// enforces; the provided methods panic on zero.
pub trait StreamFragment {
    /// The input's position in canonical `(writer_id, writer_epoch,
    /// writer_seq)` order.
    fn input_ordinal(&self) -> u32;
    fn len(&self) -> usize;
    fn ts(&self, index: usize) -> i64;
    /// The row's position in its input's stored order.
    fn row_ordinal(&self, index: usize) -> u64;

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The full key of row `index` under coarse width `quantum_ns`.
    fn key_at(&self, index: usize, quantum_ns: i64) -> OrderKey {
        OrderKey {
            bucket: self.ts(index).div_euclid(quantum_ns),
            input: self.input_ordinal(),
            row: self.row_ordinal(index),
        }
    }

    /// The first row's full key, `None` when empty.
    fn first_key(&self, quantum_ns: i64) -> Option<OrderKey> {
        (!self.is_empty()).then(|| self.key_at(0, quantum_ns))
    }

    /// The last row's full key, `None` when empty.
    fn last_key(&self, quantum_ns: i64) -> Option<OrderKey> {
        let len = self.len();
        (len > 0).then(|| self.key_at(len - 1, quantum_ns))
    }
}

/// Rows `rows` of fragment `fragment` (its index in the slice given to
/// [`ScatterOrderIter::new`]), emitted consecutively.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderRun {
    pub fragment: usize,
    pub rows: Range<usize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScatterOrderConfig {
    /// The merge's coarse width `W` in nanoseconds; 1 when no input has a
    /// sort descriptor.
    pub quantum_ns: i64,
    /// The most fragments the iterator may hold open at once.
    pub max_open_heads: usize,
}

impl Default for ScatterOrderConfig {
    fn default() -> Self {
        Self {
            quantum_ns: 1,
            max_open_heads: DEFAULT_MAX_OPEN_HEADS,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ScatterOrderStats {
    pub rows_emitted: u64,
    /// Rows emitted as a whole fragment or a prefix of one while it was the
    /// only fragment open.
    pub fast_path_rows: u64,
    /// Every other row: runs picked by the k-way merge, and the rest of a
    /// fragment once the fragments it overlapped are drained.
    pub merge_path_rows: u64,
    pub runs: u64,
    /// The most fragments open at once so far.
    pub peak_open_heads: usize,
    /// The stream's overlap depth, computed up front.
    pub overlap_depth: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ScatterOrderError {
    #[error("scatter order: quantum_ns must be positive, got {0}")]
    InvalidQuantum(i64),
    /// The stream needs more open fragments than the budget allows; the
    /// caller falls back to the k-way route.
    #[error("scatter order: overlap depth {depth} exceeds the open-head budget {budget}")]
    OverBudget { depth: usize, budget: usize },
    /// Row `index` of `fragment` does not follow its predecessor in full-key
    /// order.
    #[error("scatter order: fragment {fragment} row {index} is out of key order")]
    FragmentOutOfOrder { fragment: usize, index: usize },
    /// Two rows carry the same input and row ordinal at the same bucket.
    #[error("scatter order: fragment {fragment} row {index} repeats another fragment's key")]
    DuplicateKey { fragment: usize, index: usize },
}

/// Emits one stream's rows as [`OrderRun`]s in exact full-key order. After an
/// error it yields nothing more.
pub struct ScatterOrderIter<'a, F> {
    fragments: &'a [F],
    quantum_ns: i64,
    /// Non-empty fragments by first key, with that key.
    unopened: Vec<(OrderKey, usize)>,
    next_unopened: usize,
    /// Open fragments by head key, with the head's row index.
    open: BinaryHeap<Reverse<(OrderKey, usize, usize)>>,
    stats: ScatterOrderStats,
    failed: bool,
}

impl<'a, F: StreamFragment> ScatterOrderIter<'a, F> {
    pub fn new(fragments: &'a [F], config: ScatterOrderConfig) -> Result<Self, ScatterOrderError> {
        let q = config.quantum_ns;
        if q <= 0 {
            return Err(ScatterOrderError::InvalidQuantum(q));
        }
        let mut unopened = Vec::with_capacity(fragments.len());
        let mut events: Vec<(i128, i8)> = Vec::with_capacity(fragments.len() * 2);
        for (id, f) in fragments.iter().enumerate() {
            let (Some(first), Some(last)) = (f.first_key(q), f.last_key(q)) else {
                continue;
            };
            unopened.push((first, id));
            // Ends sort before starts at one position: the end event sits one
            // bucket past the last, so the range covers `[first, last]`.
            events.push((i128::from(first.bucket), 1));
            events.push((i128::from(last.bucket) + 1, -1));
        }
        unopened.sort_unstable();
        events.sort_unstable();
        let mut depth = 0usize;
        let mut live = 0usize;
        for (_, delta) in events {
            if delta > 0 {
                live += 1;
                depth = depth.max(live);
            } else {
                live = live.saturating_sub(1);
            }
        }
        if depth > config.max_open_heads {
            return Err(ScatterOrderError::OverBudget {
                depth,
                budget: config.max_open_heads,
            });
        }
        Ok(Self {
            fragments,
            quantum_ns: q,
            unopened,
            next_unopened: 0,
            open: BinaryHeap::new(),
            stats: ScatterOrderStats {
                overlap_depth: depth,
                ..ScatterOrderStats::default()
            },
            failed: false,
        })
    }

    pub fn stats(&self) -> ScatterOrderStats {
        self.stats
    }

    fn key_at(&self, fragment: usize, index: usize) -> OrderKey {
        self.fragments[fragment].key_at(index, self.quantum_ns)
    }

    /// Checks the fragment's rows are strictly increasing in full key, then
    /// pushes its head.
    fn open_fragment(&mut self, first: OrderKey, id: usize) -> Result<(), ScatterOrderError> {
        let f = &self.fragments[id];
        let mut prev = first;
        for index in 1..f.len() {
            let key = f.key_at(index, self.quantum_ns);
            if key <= prev {
                return Err(ScatterOrderError::FragmentOutOfOrder {
                    fragment: id,
                    index,
                });
            }
            prev = key;
        }
        self.open.push(Reverse((first, id, 0)));
        self.stats.peak_open_heads = self.stats.peak_open_heads.max(self.open.len());
        Ok(())
    }

    /// Opens the next fragment when none is open, then every unopened
    /// fragment whose first bucket is at or below the minimum head's.
    fn admit(&mut self) -> Result<(), ScatterOrderError> {
        while let Some(&(first, id)) = self.unopened.get(self.next_unopened) {
            let admit = match self.open.peek() {
                None => true,
                Some(Reverse((head, _, _))) => first.bucket <= head.bucket,
            };
            if !admit {
                break;
            }
            self.next_unopened += 1;
            self.open_fragment(first, id)?;
        }
        Ok(())
    }

    /// The end of the run of `fragment`'s rows from `start` whose keys are
    /// below `bound`: an exponential then binary search over its keys.
    fn run_end(&self, fragment: usize, start: usize, bound: Option<OrderKey>) -> usize {
        let len = self.fragments[fragment].len();
        let Some(bound) = bound else {
            return len;
        };
        let below = |i: usize| self.key_at(fragment, i) < bound;
        // `lo` is known below the bound; find the first index that is not.
        let mut lo = start;
        let mut step = 1usize;
        let mut hi = loop {
            let probe = lo.saturating_add(step);
            if probe >= len {
                break len;
            }
            if !below(probe) {
                break probe;
            }
            lo = probe;
            step = step.saturating_mul(2);
        };
        while lo + 1 < hi {
            let mid = lo + (hi - lo) / 2;
            if below(mid) {
                lo = mid;
            } else {
                hi = mid;
            }
        }
        hi
    }

    fn step(&mut self) -> Result<Option<OrderRun>, ScatterOrderError> {
        self.admit()?;
        let Some(Reverse((head, id, start))) = self.open.pop() else {
            return Ok(None);
        };
        let next_open = self.open.peek().map(|Reverse((k, _, _))| *k);
        let next_unopened = self.unopened.get(self.next_unopened).map(|(k, _)| *k);
        let bound = match (next_open, next_unopened) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        if bound == Some(head) {
            return Err(ScatterOrderError::DuplicateKey {
                fragment: id,
                index: start,
            });
        }
        let end = self.run_end(id, start, bound);
        let rows = (end - start) as u64;
        self.stats.rows_emitted += rows;
        self.stats.runs += 1;
        if start == 0 && next_open.is_none() {
            self.stats.fast_path_rows += rows;
        } else {
            self.stats.merge_path_rows += rows;
        }
        if end < self.fragments[id].len() {
            self.open.push(Reverse((self.key_at(id, end), id, end)));
        }
        Ok(Some(OrderRun {
            fragment: id,
            rows: start..end,
        }))
    }
}

impl<F: StreamFragment> Iterator for ScatterOrderIter<'_, F> {
    type Item = Result<OrderRun, ScatterOrderError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        match self.step() {
            Ok(run) => run.map(Ok),
            Err(e) => {
                self.failed = true;
                Some(Err(e))
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[derive(Debug, Clone)]
    struct Frag {
        input: u32,
        ts: Vec<i64>,
        rows: Vec<u64>,
    }

    impl StreamFragment for Frag {
        fn input_ordinal(&self) -> u32 {
            self.input
        }
        fn len(&self) -> usize {
            self.ts.len()
        }
        fn ts(&self, index: usize) -> i64 {
            self.ts[index]
        }
        fn row_ordinal(&self, index: usize) -> u64 {
            self.rows[index]
        }
    }

    /// One input's rows for the stream, in stored order.
    #[derive(Debug, Clone)]
    struct Input {
        ts: Vec<i64>,
    }

    /// Splits each input (indexed by canonical ordinal) at `cuts` into
    /// fragments, row ordinals running across the input's fragments.
    fn fragment(inputs: &[Input], cuts: &[Vec<usize>]) -> Vec<Frag> {
        let mut out = Vec::new();
        for (ordinal, input) in inputs.iter().enumerate() {
            let mut bounds: Vec<usize> = cuts
                .get(ordinal)
                .map(|c| c.iter().map(|&x| x.min(input.ts.len())).collect())
                .unwrap_or_default();
            bounds.push(0);
            bounds.push(input.ts.len());
            bounds.sort_unstable();
            for w in bounds.windows(2) {
                out.push(Frag {
                    input: ordinal as u32,
                    ts: input.ts[w[0]..w[1]].to_vec(),
                    rows: (w[0] as u64..w[1] as u64).collect(),
                });
            }
        }
        out
    }

    /// The reference: concatenate the inputs in canonical order and stable
    /// sort by `ts.div_euclid(W)`.
    fn reference(inputs: &[Input], quantum: i64) -> Vec<(u32, u64)> {
        let mut rows: Vec<(i64, u32, u64)> = inputs
            .iter()
            .enumerate()
            .flat_map(|(i, input)| {
                input
                    .ts
                    .iter()
                    .enumerate()
                    .map(move |(r, &ts)| (ts, i as u32, r as u64))
            })
            .collect();
        rows.sort_by_key(|&(ts, _, _)| ts.div_euclid(quantum));
        rows.into_iter().map(|(_, i, r)| (i, r)).collect()
    }

    /// Emitted `(input, row ordinal)` pairs, the runs, and the final stats.
    type Emitted = (Vec<(u32, u64)>, Vec<OrderRun>, ScatterOrderStats);

    fn run_all(frags: &[Frag], config: ScatterOrderConfig) -> Result<Emitted, ScatterOrderError> {
        let mut it = ScatterOrderIter::new(frags, config)?;
        let mut rows = Vec::new();
        let mut runs = Vec::new();
        for run in it.by_ref() {
            let run = run?;
            assert!(!run.rows.is_empty(), "empty run {run:?}");
            let f = &frags[run.fragment];
            rows.extend(run.rows.clone().map(|i| (f.input, f.rows[i])));
            runs.push(run);
        }
        let stats = it.stats();
        assert_eq!(stats.rows_emitted, rows.len() as u64);
        assert_eq!(
            stats.fast_path_rows + stats.merge_path_rows,
            stats.rows_emitted
        );
        assert!(stats.peak_open_heads <= stats.overlap_depth);
        Ok((rows, runs, stats))
    }

    fn unlimited(quantum_ns: i64) -> ScatterOrderConfig {
        ScatterOrderConfig {
            quantum_ns,
            max_open_heads: usize::MAX,
        }
    }

    /// Inputs in canonical order and their fragments in a shuffled arrival
    /// order, empty fragments included, under a quantum of 1, 3 or 8.
    fn arb_stream() -> impl Strategy<Value = (Vec<Input>, Vec<Frag>, i64)> {
        // Each input's ts window starts at 4 * (ordinal - displacement): a
        // displacement d puts the input's rows among those of the input d
        // places earlier in canonical order. Offsets span 0..24, so ties
        // across inputs are heavy.
        let input = (0usize..=12, proptest::collection::vec(0i64..24, 0..30));
        (
            proptest::collection::vec(input, 1..10),
            proptest::collection::vec(proptest::collection::vec(0usize..30, 0..4), 10),
            proptest::sample::select(vec![1i64, 3, 8]),
        )
            .prop_flat_map(|(raw, cuts, quantum)| {
                let inputs: Vec<Input> = raw
                    .into_iter()
                    .enumerate()
                    .map(|(i, (disp, mut offs))| {
                        offs.sort_unstable();
                        let base = 4 * (i as i64 - disp as i64);
                        Input {
                            ts: offs.into_iter().map(|o| base + o).collect(),
                        }
                    })
                    .collect();
                let frags = fragment(&inputs, &cuts);
                (Just(inputs), Just(frags).prop_shuffle(), Just(quantum))
            })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(2000))]

        /// Matches the reference stable sort with fragments in any arrival
        /// order, empty fragments included.
        #[test]
        fn matches_reference_stable_sort((inputs, frags, quantum) in arb_stream()) {
            let (rows, _, _) = run_all(&frags, unlimited(quantum)).expect("exact run");
            prop_assert_eq!(rows, reference(&inputs, quantum));
        }

        /// Under any budget the iterator is exact or refuses up front.
        #[test]
        fn budget_is_exact_or_refused(
            (inputs, frags, quantum) in arb_stream(),
            budget in 1usize..8,
        ) {
            let config = ScatterOrderConfig { quantum_ns: quantum, max_open_heads: budget };
            match run_all(&frags, config) {
                Ok((rows, _, stats)) => {
                    prop_assert!(stats.peak_open_heads <= budget);
                    prop_assert_eq!(rows, reference(&inputs, quantum));
                }
                Err(ScatterOrderError::OverBudget { depth, budget: b }) => {
                    prop_assert_eq!(b, budget);
                    prop_assert!(depth > budget);
                }
                Err(e) => prop_assert!(false, "unexpected error {e}"),
            }
        }
    }

    /// Equal timestamps keep canonical input order across writers and epochs,
    /// whatever order the fragments arrive in.
    #[test]
    fn equal_ts_across_inputs_and_epochs_keep_input_order() {
        // (writer_id, writer_epoch, writer_seq) per input, out of canonical
        // order; ordinals come from sorting them.
        let ids = [
            (2u64, 1u64, 0u64),
            (1, 2, 0),
            (1, 1, 5),
            (1, 1, 3),
            (2, 0, 9),
        ];
        let mut canonical: Vec<_> = ids.iter().copied().enumerate().collect();
        canonical.sort_by_key(|&(_, id)| id);
        let ordinal_of = |arrival: usize| {
            canonical
                .iter()
                .position(|&(a, _)| a == arrival)
                .expect("present") as u32
        };
        // Arrival order puts the canonically last input first.
        let frags: Vec<Frag> = (0..ids.len())
            .map(|arrival| Frag {
                input: ordinal_of(arrival),
                ts: vec![100, 100, 200],
                rows: vec![0, 1, 2],
            })
            .collect();
        let (rows, _, _) = run_all(&frags, unlimited(1)).expect("exact run");
        let mut want = Vec::new();
        for ts_rows in [&[0u64, 1][..], &[2][..]] {
            for input in 0..ids.len() as u32 {
                want.extend(ts_rows.iter().map(|&r| (input, r)));
            }
        }
        assert_eq!(rows, want);
        assert_eq!(rows[0], (0, 0));
        assert_eq!(rows[1], (0, 1));
        assert_eq!(rows[2], (1, 0));
    }

    /// Distinguishes a tie broken by fragment arrival order: the fragment
    /// that arrives first belongs to the later input.
    #[test]
    fn tie_breaks_by_input_ordinal_not_arrival() {
        let frags = vec![
            Frag {
                input: 1,
                ts: vec![5],
                rows: vec![0],
            },
            Frag {
                input: 0,
                ts: vec![5],
                rows: vec![0],
            },
        ];
        let (rows, runs, _) = run_all(&frags, unlimited(1)).expect("exact run");
        assert_eq!(rows, vec![(0, 0), (1, 0)]);
        assert_eq!(runs[0].fragment, 1);
    }

    /// Distinguishes a fast path that decides "clear" on `ts` alone. Input 1
    /// ends at ts 5 where input 0 starts: its ts-5 row must wait. Input 2's
    /// ts-9 row precedes input 3's ts-9 row by full key, so its whole fragment
    /// is clear while it is the only one open.
    #[test]
    fn fast_path_compares_full_key() {
        let frags = vec![
            Frag {
                input: 1,
                ts: vec![1, 2, 5],
                rows: vec![0, 1, 2],
            },
            Frag {
                input: 0,
                ts: vec![5, 6],
                rows: vec![0, 1],
            },
            Frag {
                input: 2,
                ts: vec![7, 9],
                rows: vec![0, 1],
            },
            Frag {
                input: 3,
                ts: vec![9, 10],
                rows: vec![0, 1],
            },
        ];
        let (rows, runs, stats) = run_all(&frags, unlimited(1)).expect("exact run");
        assert_eq!(
            rows,
            vec![
                (1, 0),
                (1, 1),
                (0, 0),
                (1, 2),
                (0, 1),
                (2, 0),
                (2, 1),
                (3, 0),
                (3, 1)
            ]
        );
        assert_eq!(
            runs,
            vec![
                OrderRun {
                    fragment: 0,
                    rows: 0..2
                },
                OrderRun {
                    fragment: 1,
                    rows: 0..1
                },
                OrderRun {
                    fragment: 0,
                    rows: 2..3
                },
                OrderRun {
                    fragment: 1,
                    rows: 1..2
                },
                OrderRun {
                    fragment: 2,
                    rows: 0..2
                },
                OrderRun {
                    fragment: 3,
                    rows: 0..2
                },
            ]
        );
        // Fragment 0's prefix, fragment 2 whole and fragment 3 whole; fragment
        // 1's last row follows the merge, so it is not a prefix.
        assert_eq!(stats.fast_path_rows, 2 + 2 + 2);
        assert_eq!(stats.merge_path_rows, 3);
    }

    #[test]
    fn fast_path_counts_in_order_fixture_all_rows() {
        // 50 inputs, each a disjoint ts window after the previous one, two
        // fragments per input; adjacent fragments touch at one ts.
        let frags: Vec<Frag> = (0..50u32)
            .flat_map(|i| {
                let base = i64::from(i) * 100;
                [
                    Frag {
                        input: i,
                        ts: (base..base + 50).collect(),
                        rows: (0..50).collect(),
                    },
                    Frag {
                        input: i,
                        ts: (base + 49..base + 100).collect(),
                        rows: (50..101).collect(),
                    },
                ]
            })
            .collect();
        let (rows, runs, stats) = run_all(&frags, unlimited(1)).expect("exact run");
        assert_eq!(rows.len(), 50 * 101);
        assert_eq!(stats.fast_path_rows, 50 * 101);
        assert_eq!(stats.merge_path_rows, 0);
        assert_eq!(runs.len(), 100);
    }

    #[test]
    fn fast_path_counts_interleaved_fixture_no_rows() {
        // Eight inputs over the same ts range, every row of each input
        // between two rows of every other.
        let frags: Vec<Frag> = (0..8u32)
            .map(|i| Frag {
                input: i,
                ts: (0..200).map(|t| t * 8 + i64::from(i)).collect(),
                rows: (0..200).collect(),
            })
            .map(|mut f| {
                // Every fragment starts at ts 0, so all open together.
                f.ts[0] = 0;
                f
            })
            .collect();
        let (rows, _, stats) = run_all(&frags, unlimited(1)).expect("exact run");
        assert_eq!(rows.len(), 8 * 200);
        assert_eq!(stats.fast_path_rows, 0);
        assert_eq!(stats.merge_path_rows, 8 * 200);
        assert_eq!(stats.peak_open_heads, 8);
    }

    #[test]
    fn over_budget_refuses_before_emitting() {
        // Four inputs over one ts range: depth 4.
        let frags: Vec<Frag> = (0..4u32)
            .map(|i| Frag {
                input: i,
                ts: vec![0, 10],
                rows: vec![0, 1],
            })
            .collect();
        let tight = ScatterOrderConfig {
            quantum_ns: 1,
            max_open_heads: 3,
        };
        assert_eq!(
            ScatterOrderIter::new(&frags, tight).err(),
            Some(ScatterOrderError::OverBudget {
                depth: 4,
                budget: 3
            })
        );
        let fits = ScatterOrderConfig {
            quantum_ns: 1,
            max_open_heads: 4,
        };
        let (rows, _, stats) = run_all(&frags, fits).expect("exact run");
        assert_eq!(stats.peak_open_heads, 4);
        assert_eq!(
            rows,
            vec![
                (0, 0),
                (1, 0),
                (2, 0),
                (3, 0),
                (0, 1),
                (1, 1),
                (2, 1),
                (3, 1)
            ]
        );
    }

    #[test]
    fn hot_stream_ten_thousand_fragments() {
        // 200 inputs, 50 fragments of 20 rows each, each input displaced up
        // to 6 places, with ts ties across inputs.
        let inputs: Vec<Input> = (0..200i64)
            .map(|i| {
                let disp = (i * 5) % 7;
                let base = (i - disp) * 10;
                Input {
                    ts: (0..1000i64).map(|r| base + r / 3).collect(),
                }
            })
            .collect();
        let cuts: Vec<Vec<usize>> = (0..200)
            .map(|_| (1..50).map(|k| k * 20).collect())
            .collect();
        let frags = fragment(&inputs, &cuts);
        assert_eq!(frags.len(), 10_000);
        let (rows, _, stats) = run_all(&frags, unlimited(1)).expect("exact run");
        assert_eq!(rows, reference(&inputs, 1));
        assert_eq!(stats.rows_emitted, 200_000);
    }

    #[test]
    fn coarse_quantum_keeps_stored_order_within_bucket() {
        // Under W = 10 input 0 is keyed: within bucket 0 its stored order has
        // ts 7 before ts 3. Input 1's ts-2 row follows both by input ordinal.
        let frags = vec![
            Frag {
                input: 1,
                ts: vec![2, 15],
                rows: vec![0, 1],
            },
            Frag {
                input: 0,
                ts: vec![7, 3, 12],
                rows: vec![0, 1, 2],
            },
        ];
        let (rows, _, _) = run_all(&frags, unlimited(10)).expect("exact run");
        assert_eq!(rows, vec![(0, 0), (0, 1), (1, 0), (0, 2), (1, 1)]);
        // Under W = 1 the same stored order is out of key order.
        let mut it = ScatterOrderIter::new(&frags, unlimited(1)).expect("config");
        let err = it.find_map(Result::err);
        assert_eq!(
            err,
            Some(ScatterOrderError::FragmentOutOfOrder {
                fragment: 1,
                index: 1
            })
        );
        assert!(it.next().is_none());
    }

    #[test]
    fn duplicate_key_is_refused() {
        let frags = vec![
            Frag {
                input: 0,
                ts: vec![1, 2],
                rows: vec![0, 1],
            },
            Frag {
                input: 0,
                ts: vec![2],
                rows: vec![1],
            },
        ];
        let mut it = ScatterOrderIter::new(&frags, unlimited(1)).expect("config");
        assert!(matches!(
            it.find_map(Result::err),
            Some(ScatterOrderError::DuplicateKey { .. })
        ));
    }

    #[test]
    fn invalid_quantum_is_refused() {
        let frags: Vec<Frag> = Vec::new();
        assert_eq!(
            ScatterOrderIter::new(&frags, unlimited(0)).err(),
            Some(ScatterOrderError::InvalidQuantum(0))
        );
        let (rows, _, _) = run_all(&frags, unlimited(1)).expect("empty stream");
        assert!(rows.is_empty());
    }

    /// Throughput on a 1M-row synthetic stream: 100 inputs displaced up to 6
    /// places, 100 fragments of 100 rows each. Run with `--ignored
    /// --nocapture` under an optimised profile.
    #[test]
    #[ignore = "throughput measurement, not a correctness check"]
    fn throughput_one_million_rows() {
        let inputs: Vec<Input> = (0..100i64)
            .map(|i| {
                let disp = (i * 5) % 7;
                let base = (i - disp) * 1_000;
                Input {
                    ts: (0..10_000i64).map(|r| base + r * 7 / 10).collect(),
                }
            })
            .collect();
        let cuts: Vec<Vec<usize>> = (0..100)
            .map(|_| (1..100).map(|k| k * 100).collect())
            .collect();
        let frags = fragment(&inputs, &cuts);
        let start = std::time::Instant::now();
        let mut it = ScatterOrderIter::new(&frags, unlimited(1)).expect("config");
        let mut runs = 0u64;
        for run in it.by_ref() {
            run.expect("run");
            runs += 1;
        }
        let secs = start.elapsed().as_secs_f64();
        let stats = it.stats();
        assert_eq!(stats.rows_emitted, 1_000_000);
        assert_eq!(stats.runs, runs);
        assert_eq!(runs, 695_070);
        assert_eq!(stats.fast_path_rows, 7_059);
        assert_eq!(stats.merge_path_rows, 992_941);
        assert_eq!(stats.overlap_depth, 7);
        println!(
            "secs={secs:.4} rows_per_sec={:.0}",
            stats.rows_emitted as f64 / secs
        );
    }
}
