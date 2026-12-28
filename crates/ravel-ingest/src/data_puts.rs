//! Data-object PUTs of the shard flushes, by the trigger of the flush that
//! issued them (ADR-5559 decision 3).
//!
//! Data-PUT time, unlike the `flushes_by_*` counters: a flush is recorded here
//! once, when the PUT of its data object is accepted, so a flush abandoned
//! before that PUT, or whose PUT failed, is in `flushes_by_*` alone. A flush
//! whose data object landed and whose commit record then failed is in both:
//! its PUT was made.

use std::sync::atomic::{AtomicU64, Ordering};

use crate::metrics::FlushTrigger;

#[derive(Debug, Default)]
struct TriggerCell {
    puts: AtomicU64,
    bytes: AtomicU64,
}

impl TriggerCell {
    fn totals(&self) -> DataPutTotals {
        DataPutTotals {
            puts: self.puts.load(Ordering::Relaxed),
            bytes: self.bytes.load(Ordering::Relaxed),
        }
    }
}

/// One pipeline's data-object PUT counters, one cell per [`FlushTrigger`].
#[derive(Debug, Default)]
pub(crate) struct DataPutCounters {
    by_size: TriggerCell,
    by_age: TriggerCell,
    by_age_adaptive: TriggerCell,
    by_age_floor: TriggerCell,
    by_arrival: TriggerCell,
    manual: TriggerCell,
}

impl DataPutCounters {
    /// One data object of `object_bytes` accepted by the store for a flush
    /// `trigger` opened. Called once per object, after the flush's retry loop
    /// answered, so a retried PUT counts once.
    pub(crate) fn record(&self, trigger: FlushTrigger, object_bytes: u64) {
        let cell = match trigger {
            FlushTrigger::Size => &self.by_size,
            FlushTrigger::Age => &self.by_age,
            FlushTrigger::AgeAdaptive => &self.by_age_adaptive,
            FlushTrigger::AgeFloor => &self.by_age_floor,
            FlushTrigger::Arrival => &self.by_arrival,
            FlushTrigger::Manual => &self.manual,
        };
        cell.puts.fetch_add(1, Ordering::Relaxed);
        cell.bytes.fetch_add(object_bytes, Ordering::Relaxed);
    }

    pub(crate) fn snapshot(&self) -> DataPutsSnapshot {
        DataPutsSnapshot {
            by_size: self.by_size.totals(),
            by_age: self.by_age.totals(),
            by_age_adaptive: self.by_age_adaptive.totals(),
            by_age_floor: self.by_age_floor.totals(),
            by_arrival: self.by_arrival.totals(),
            manual: self.manual.totals(),
        }
    }
}

/// Data objects put and their body bytes, for one trigger.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DataPutTotals {
    /// Data objects whose PUT was accepted.
    pub puts: u64,
    /// Sizes of those objects, summed: the body once per object. Retried
    /// attempts, request headers and the commit record are not in it.
    pub bytes: u64,
}

/// Point-in-time copy of one pipeline's data-object PUT counters.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DataPutsSnapshot {
    pub by_size: DataPutTotals,
    pub by_age: DataPutTotals,
    /// Stays zero on the log and span pipelines, whose actors do not raise
    /// [`FlushTrigger::AgeAdaptive`].
    pub by_age_adaptive: DataPutTotals,
    pub by_age_floor: DataPutTotals,
    pub by_arrival: DataPutTotals,
    pub manual: DataPutTotals,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_trigger_moves_only_its_own_pair() {
        let totals = |puts, bytes| DataPutTotals { puts, bytes };
        let counters = DataPutCounters::default();
        assert_eq!(counters.snapshot(), DataPutsSnapshot::default());
        for (trigger, bytes) in [
            (FlushTrigger::Size, 1),
            (FlushTrigger::Age, 20),
            (FlushTrigger::AgeAdaptive, 300),
            (FlushTrigger::AgeFloor, 4_000),
            (FlushTrigger::Arrival, 50_000),
            (FlushTrigger::Manual, 600_000),
            (FlushTrigger::Manual, 7),
        ] {
            counters.record(trigger, bytes);
        }
        assert_eq!(
            counters.snapshot(),
            DataPutsSnapshot {
                by_size: totals(1, 1),
                by_age: totals(1, 20),
                by_age_adaptive: totals(1, 300),
                by_age_floor: totals(1, 4_000),
                by_arrival: totals(1, 50_000),
                manual: totals(2, 600_007),
            }
        );
    }
}
