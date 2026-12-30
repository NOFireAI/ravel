//! The histogram behind `ravel_store_attempt_seconds`: how long each HTTP
//! request the adapters send was open, by operation and by [`Sent`].
//!
//! What one observation is, and how it differs from the latency of a call, is
//! in the [`crate::instrument`] module docs. The adapters' HTTP connector
//! records it (`s3/connector.rs`).

use std::sync::atomic::{AtomicU64, Ordering};

use crate::billed::{SENT_COUNT, Sent};
use crate::instrument::{LATENCY_BUCKET_COUNT, STORE_OP_COUNT, StoreOp, latency_bucket};

/// The requests of one operation and one [`Sent`].
#[derive(Debug, Default)]
struct Series {
    micros_buckets: [AtomicU64; LATENCY_BUCKET_COUNT],
    nanos_total: AtomicU64,
}

/// One series per operation and [`Sent`], indexed by [`StoreOp::index`] then
/// [`Sent::index`].
#[derive(Debug, Default)]
pub(crate) struct AttemptLatency {
    series: [[Series; SENT_COUNT]; STORE_OP_COUNT],
}

impl AttemptLatency {
    pub(crate) fn record(&self, op: StoreOp, sent: Sent, elapsed_nanos: u64) {
        let series = &self.series[op.index()][sent.index()];
        series.micros_buckets[latency_bucket(elapsed_nanos)].fetch_add(1, Ordering::Relaxed);
        series
            .nanos_total
            .fetch_add(elapsed_nanos, Ordering::Relaxed);
    }

    pub(crate) fn snapshot(&self, op: StoreOp, sent: Sent) -> AttemptLatencySnapshot {
        let series = &self.series[op.index()][sent.index()];
        AttemptLatencySnapshot {
            micros_buckets: std::array::from_fn(|i| {
                series.micros_buckets[i].load(Ordering::Relaxed)
            }),
            nanos_total: series.nanos_total.load(Ordering::Relaxed),
        }
    }
}

/// Point-in-time copy of one series, read with
/// [`StoreMetrics::attempt_latency`](crate::StoreMetrics::attempt_latency).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AttemptLatencySnapshot {
    /// Requests by the time they were open, over
    /// [`LATENCY_BUCKET_BOUNDS_MICROS`](crate::instrument::LATENCY_BUCKET_BOUNDS_MICROS)
    /// plus overflow. Not cumulative.
    pub micros_buckets: [u64; LATENCY_BUCKET_COUNT],
    /// Summed time of every request in the buckets.
    pub nanos_total: u64,
}

impl AttemptLatencySnapshot {
    /// The requests observed.
    pub fn count(&self) -> u64 {
        self.micros_buckets.iter().sum()
    }
}

/// Assert, for every operation, that the histogram and the billed counts
/// describe the same requests: its count under `retry` is the retries, its
/// count under `first` and `retry` is the attempts, and `unknown` is empty.
/// Only for a handle with no call in flight.
#[cfg(test)]
pub(crate) fn assert_agrees_with_billed_counts(metrics: &crate::StoreMetrics) {
    use crate::Count;

    let snapshot = metrics.snapshot();
    for op in StoreOp::ALL {
        let [first, retry, unknown] =
            Sent::ALL.map(|sent| metrics.attempt_latency(op, sent).count());
        let billed = snapshot.billed.op(op);
        assert_eq!(billed.retries, Count::Counted(retry), "{op:?} retries");
        let attempts: Option<u64> = billed
            .attempts_by_kind
            .iter()
            .map(|count| count.counted())
            .sum();
        assert_eq!(attempts, Some(first + retry), "{op:?} attempts");
        assert_eq!(unknown, 0, "{op:?} unknown");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_observation_lands_in_its_own_series_only() {
        let latency = AttemptLatency::default();
        latency.record(StoreOp::Put, Sent::Retry, 300_000_000);
        latency.record(StoreOp::Put, Sent::Retry, 6_000_000_000);
        for op in StoreOp::ALL {
            for sent in Sent::ALL {
                let mut expected = AttemptLatencySnapshot::default();
                if (op, sent) == (StoreOp::Put, Sent::Retry) {
                    // 250 ms < 300 ms <= 500 ms, and past the 5 s bound.
                    expected.micros_buckets[9] = 1;
                    expected.micros_buckets[LATENCY_BUCKET_COUNT - 1] = 1;
                    expected.nanos_total = 6_300_000_000;
                }
                assert_eq!(latency.snapshot(op, sent), expected, "{op:?} {sent:?}");
            }
        }
    }
}
