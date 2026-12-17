//! Process-global count-index output counters for `has_word` counts
//! (ADR-5255 decision 12).
//!
//! A `CountIndexExec` publishes, per statement, how many outputs (one per
//! (shard, ingest hour) group of served level-1 entries) took each outcome:
//! `covered` answered from the index, `erasure_pending` verified against
//! bodies, and every other outcome the reason that output fell back to the
//! scan. `ravel-sql` returns those figures on `SqlOutcome::stats`; the SQL
//! endpoint folds each statement's into here, and `/metrics` renders the
//! cumulative totals as `ravel_logs_count_index_outputs_total{reason}`.
//!
//! Process-global with a single source and no per-query state, like
//! [`crate::query_postings_metrics`]. The counters only ever increase.

use std::sync::atomic::{AtomicU64, Ordering};

use ravel_query::count_index_read::CountIndexOutcome;

static OUTPUTS: [AtomicU64; CountIndexOutcome::ALL.len()] =
    [const { AtomicU64::new(0) }; CountIndexOutcome::ALL.len()];

fn slot(outcome: CountIndexOutcome) -> usize {
    CountIndexOutcome::ALL
        .iter()
        .position(|o| *o == outcome)
        .unwrap_or(0)
}

/// Fold one statement's outputs per outcome into the process totals.
pub fn record(outputs: impl IntoIterator<Item = (CountIndexOutcome, u64)>) {
    for (outcome, n) in outputs {
        OUTPUTS[slot(outcome)].fetch_add(n, Ordering::Relaxed);
    }
}

/// The cumulative outputs per outcome, every outcome in
/// [`CountIndexOutcome::ALL`] order, zeros included.
pub fn snapshot() -> Vec<(CountIndexOutcome, u64)> {
    CountIndexOutcome::ALL
        .iter()
        .map(|o| (*o, OUTPUTS[slot(*o)].load(Ordering::Relaxed)))
        .collect()
}
