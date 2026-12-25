//! What this process's compaction units did to the node they ran on
//! (ADR-3853, the foreground protection amendment, F3): how long after an
//! ingest hour became eligible its compaction was published, the scratch the
//! scatter route holds on disk, its hole punches, and how long CPU steps
//! waited for a permit. Reporting only: nothing here is read by a decision.
//!
//! One `UnitImpact` holds the process's figures; [`snapshot`] and
//! [`hour_publish_lag`] read them for `ravel-server`'s `/metrics`. Each route
//! unit also has a `UnitScratch` of its own, which the unit's extent writers
//! and readers update wherever [`ExtentCounters::allocated_bytes`] changes.
//!
//! [`ExtentCounters::allocated_bytes`]: crate::rlog_scratch_extent::ExtentCounters::allocated_bytes

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};

use ravel_cpu_gate::{InstantClock, MonotonicClock};
use ravel_types::Signal;

use crate::bucket::Bucket;
use crate::config::CompactorConfig;
use crate::late_commit::plannable_from_ns;

const NS_PER_SEC: u64 = 1_000_000_000;

/// The bucket bounds of the publish lag histogram, in nanoseconds: 5 minutes
/// to 12 hours, with 3,600 s, the bound run R2's pass rule reads, among them.
pub const HOUR_PUBLISH_LAG_BOUNDS_NS: &[u64] = &[
    300 * NS_PER_SEC,
    600 * NS_PER_SEC,
    900 * NS_PER_SEC,
    1_800 * NS_PER_SEC,
    2_700 * NS_PER_SEC,
    3_600 * NS_PER_SEC,
    5_400 * NS_PER_SEC,
    7_200 * NS_PER_SEC,
    10_800 * NS_PER_SEC,
    14_400 * NS_PER_SEC,
    21_600 * NS_PER_SEC,
    43_200 * NS_PER_SEC,
];

/// The bucket bounds of the CPU permit wait histogram, in nanoseconds: 100
/// microseconds to 60 s.
pub const CPU_PERMIT_WAIT_BOUNDS_NS: &[u64] = &[
    100_000,
    1_000_000,
    5_000_000,
    10_000_000,
    50_000_000,
    100_000_000,
    250_000_000,
    500_000_000,
    NS_PER_SEC,
    2_500_000_000,
    5 * NS_PER_SEC,
    10 * NS_PER_SEC,
    30 * NS_PER_SEC,
    60 * NS_PER_SEC,
];

/// A histogram of durations at one instant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DurationHistogram {
    /// The inclusive upper bounds of every bucket but the last, ascending.
    pub bounds_ns: &'static [u64],
    /// Observations per bucket, not cumulative: one count per bound, then
    /// the count above the last bound.
    pub buckets: Vec<u64>,
    /// The observations summed.
    pub sum_ns: u128,
}

impl DurationHistogram {
    /// No observations over `bounds_ns`.
    pub fn empty(bounds_ns: &'static [u64]) -> Self {
        DurationHistogram {
            bounds_ns,
            buckets: vec![0; bounds_ns.len() + 1],
            sum_ns: 0,
        }
    }

    /// The number of observations.
    pub fn count(&self) -> u64 {
        self.buckets.iter().sum()
    }

    fn observe(&mut self, ns: u64) {
        let bucket = self.bounds_ns.partition_point(|bound| *bound < ns);
        if let Some(count) = self.buckets.get_mut(bucket) {
            *count += 1;
        }
        self.sum_ns += u128::from(ns);
    }
}

/// Every figure but the publish lag, which [`hour_publish_lag`] reads by
/// signal, at one instant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnitImpactSnapshot {
    /// Scratch bytes the process's scatter route units hold on disk now.
    pub scratch_allocated_bytes: u64,
    /// Hole punches that succeeded, over every route unit.
    pub scratch_punch_calls: u64,
    /// The peak live scratch bytes of the last unit the route built.
    pub scratch_peak_bytes: u64,
    /// The scratch need that unit reserved.
    pub scratch_reserved_bytes: u64,
    /// The wait of each CPU step that took a permit.
    pub cpu_permit_wait: DurationHistogram,
}

impl Default for UnitImpactSnapshot {
    fn default() -> Self {
        UnitImpactSnapshot {
            scratch_allocated_bytes: 0,
            scratch_punch_calls: 0,
            scratch_peak_bytes: 0,
            scratch_reserved_bytes: 0,
            cpu_permit_wait: DurationHistogram::empty(CPU_PERMIT_WAIT_BOUNDS_NS),
        }
    }
}

/// The figures of one process, and the clock its units' scratch is
/// integrated over.
pub(crate) struct UnitImpact {
    clock: Arc<dyn MonotonicClock>,
    figures: Mutex<UnitImpactSnapshot>,
    publish_lag: Mutex<HashMap<Signal, DurationHistogram>>,
}

impl std::fmt::Debug for UnitImpact {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnitImpact")
            .field("figures", &self.snapshot())
            .finish_non_exhaustive()
    }
}

static PROCESS: OnceLock<Arc<UnitImpact>> = OnceLock::new();

#[cfg(test)]
thread_local! {
    /// What [`UnitImpact::process`] returns on this thread in place of the
    /// process's own, so a test reads only its own units.
    static PROCESS_OVERRIDE: std::cell::RefCell<Option<Arc<UnitImpact>>> =
        const { std::cell::RefCell::new(None) };
}

/// Puts the thread's [`UnitImpact::process`] back when dropped.
#[cfg(test)]
pub(crate) struct UnitImpactScope(());

#[cfg(test)]
impl Drop for UnitImpactScope {
    fn drop(&mut self) {
        PROCESS_OVERRIDE.with(|o| o.borrow_mut().take());
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl UnitImpact {
    fn new(clock: Arc<dyn MonotonicClock>) -> Self {
        UnitImpact {
            clock,
            figures: Mutex::default(),
            publish_lag: Mutex::default(),
        }
    }

    /// The one every unit of this process reports to.
    pub(crate) fn process() -> Arc<Self> {
        #[cfg(test)]
        if let Some(own) = PROCESS_OVERRIDE.with(|o| o.borrow().clone()) {
            return own;
        }
        Arc::clone(PROCESS.get_or_init(|| Arc::new(UnitImpact::new(Arc::new(InstantClock::new())))))
    }

    /// A fresh one on `clock` that [`Self::process`] returns on this thread
    /// until the guard drops.
    #[cfg(test)]
    pub(crate) fn scoped(clock: Arc<dyn MonotonicClock>) -> (Arc<Self>, UnitImpactScope) {
        let own = Arc::new(UnitImpact::new(clock));
        PROCESS_OVERRIDE.with(|o| *o.borrow_mut() = Some(Arc::clone(&own)));
        (own, UnitImpactScope(()))
    }

    pub(crate) fn snapshot(&self) -> UnitImpactSnapshot {
        lock(&self.figures).clone()
    }

    pub(crate) fn hour_publish_lag(&self, signal: Signal) -> DurationHistogram {
        lock(&self.publish_lag)
            .get(&signal)
            .cloned()
            .unwrap_or_else(|| DurationHistogram::empty(HOUR_PUBLISH_LAG_BOUNDS_NS))
    }

    /// A CPU step got its permit after `waited_ns`.
    pub(crate) fn note_permit_wait(&self, waited_ns: u64) {
        lock(&self.figures).cpu_permit_wait.observe(waited_ns);
    }

    /// The scatter route built a unit whose live scratch peaked at `peak`
    /// bytes under a reservation of `reserved`.
    pub(crate) fn note_unit_built(&self, peak: u64, reserved: u64) {
        let mut figures = lock(&self.figures);
        figures.scratch_peak_bytes = peak;
        figures.scratch_reserved_bytes = reserved;
    }

    /// The compaction record of `bucket` landed at `published_ns` on the
    /// compactor's clock: record and log how long after
    /// [`plannable_from_ns`] that is, 0 when it is before.
    pub(crate) fn note_hour_published(
        &self,
        bucket: &Bucket,
        config: &CompactorConfig,
        published_ns: i64,
    ) {
        let lag_ns = published_ns.saturating_sub(plannable_from_ns(bucket, config));
        let lag_ns = u64::try_from(lag_ns).unwrap_or(0);
        lock(&self.publish_lag)
            .entry(bucket.signal)
            .or_insert_with(|| DurationHistogram::empty(HOUR_PUBLISH_LAG_BOUNDS_NS))
            .observe(lag_ns);
        tracing::info!(
            signal = ?bucket.signal,
            shard = bucket.shard,
            ingest_hour_bucket = bucket.ingest_hour_bucket,
            publish_lag_seconds = lag_ns as f64 / NS_PER_SEC as f64,
            "ingest hour compaction published"
        );
    }
}

/// The process's figures, for `/metrics`.
pub fn snapshot() -> UnitImpactSnapshot {
    UnitImpact::process().snapshot()
}

/// How long after an ingest hour of `signal` became eligible
/// ([`plannable_from_ns`]) its compaction was published, one observation per
/// bucket this process published.
pub fn hour_publish_lag(signal: Signal) -> DurationHistogram {
    UnitImpact::process().hour_publish_lag(signal)
}

/// The scratch one route unit holds on disk, kept in step with
/// [`ExtentCounters::allocated_bytes`] of its writers and readers, and that
/// figure integrated over time. Every change also moves the process's gauge.
/// Dropping it takes what is left off the gauge: a directory whose removal
/// failed is no unit's any more.
///
/// [`ExtentCounters::allocated_bytes`]: crate::rlog_scratch_extent::ExtentCounters::allocated_bytes
#[derive(Debug)]
pub(crate) struct UnitScratch {
    impact: Arc<UnitImpact>,
    state: Mutex<ScratchState>,
}

#[derive(Debug, Default)]
struct ScratchState {
    allocated: u64,
    /// When `allocated` last changed; meaningless while it is 0.
    since_ns: u64,
    byte_ns: u128,
}

impl ScratchState {
    /// Add the bytes held since the last change, up to `now_ns`.
    fn integrate(&mut self, now_ns: u64) {
        let held_ns = now_ns.saturating_sub(self.since_ns);
        self.byte_ns += u128::from(self.allocated) * u128::from(held_ns);
        self.since_ns = now_ns;
    }
}

impl UnitScratch {
    /// A unit that holds no scratch, reporting to this process's figures.
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(UnitScratch {
            impact: UnitImpact::process(),
            state: Mutex::default(),
        })
    }

    /// `bytes` were written to the unit's scratch.
    pub(crate) fn wrote(&self, bytes: u64) {
        let mut state = lock(&self.state);
        state.integrate(self.impact.clock.now_nanos());
        state.allocated += bytes;
        lock(&self.impact.figures).scratch_allocated_bytes += bytes;
    }

    /// `bytes` of it went back to the file system.
    pub(crate) fn freed(&self, bytes: u64) {
        let mut state = lock(&self.state);
        state.integrate(self.impact.clock.now_nanos());
        let bytes = bytes.min(state.allocated);
        state.allocated -= bytes;
        lock(&self.impact.figures).scratch_allocated_bytes -= bytes;
    }

    /// One hole punch succeeded.
    pub(crate) fn punched(&self) {
        lock(&self.impact.figures).scratch_punch_calls += 1;
    }

    /// The bytes held, integrated over time up to now, in byte-nanoseconds.
    pub(crate) fn byte_ns(&self) -> u128 {
        let mut state = lock(&self.state);
        state.integrate(self.impact.clock.now_nanos());
        state.byte_ns
    }

    /// The unit's build ended; see [`UnitImpact::note_unit_built`].
    pub(crate) fn note_built(&self, peak: u64, reserved: u64) {
        self.impact.note_unit_built(peak, reserved);
    }
}

impl Drop for UnitScratch {
    fn drop(&mut self) {
        let left = lock(&self.state).allocated;
        lock(&self.impact.figures).scratch_allocated_bytes -= left;
    }
}

/// `byte_ns` byte-nanoseconds in byte-seconds.
pub(crate) fn byte_seconds(byte_ns: u128) -> f64 {
    byte_ns as f64 / NS_PER_SEC as f64
}

/// A clock a test sets.
#[cfg(test)]
#[derive(Debug, Default)]
pub(crate) struct ManualClock(std::sync::atomic::AtomicU64);

#[cfg(test)]
impl ManualClock {
    pub(crate) fn set(&self, ns: u64) {
        self.0.store(ns, std::sync::atomic::Ordering::SeqCst);
    }
}

#[cfg(test)]
impl MonotonicClock for ManualClock {
    fn now_nanos(&self) -> u64 {
        self.0.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    /// A bound is inclusive: 3,600 s counts at the 3,600 s bound and one
    /// nanosecond more counts above it. The last count holds what is past
    /// every bound.
    #[test]
    fn an_observation_at_a_bound_counts_under_it() {
        let mut lag = DurationHistogram::empty(HOUR_PUBLISH_LAG_BOUNDS_NS);
        let hour = 3_600 * NS_PER_SEC;
        let at = HOUR_PUBLISH_LAG_BOUNDS_NS
            .iter()
            .position(|b| *b == hour)
            .expect("3,600 s is a bound");
        for ns in [hour, hour + 1, u64::MAX] {
            lag.observe(ns);
        }
        let mut want = vec![0; HOUR_PUBLISH_LAG_BOUNDS_NS.len() + 1];
        want[at] = 1;
        want[at + 1] = 1;
        want[HOUR_PUBLISH_LAG_BOUNDS_NS.len()] = 1;
        assert_eq!(lag.buckets, want);
        assert_eq!(lag.count(), 3);
        assert_eq!(lag.sum_ns, 2 * u128::from(hour) + 1 + u128::from(u64::MAX));
        for bounds in [HOUR_PUBLISH_LAG_BOUNDS_NS, CPU_PERMIT_WAIT_BOUNDS_NS] {
            assert!(bounds.windows(2).all(|w| w[0] < w[1]), "{bounds:?}");
        }
    }

    /// Three steps on a manual clock: 100 bytes for 7 s, 350 for 3 s, 50 for
    /// 11 s, which is 100*7 + 350*3 + 50*11 = 2,300 byte-seconds. The wait
    /// before the first write adds nothing.
    #[test]
    fn byte_seconds_are_the_sum_of_bytes_times_time_held() {
        let clock = Arc::new(ManualClock::default());
        let (_impact, _scope) = UnitImpact::scoped(Arc::clone(&clock) as Arc<dyn MonotonicClock>);
        let unit = UnitScratch::new();
        clock.set(1_000 * NS_PER_SEC);
        unit.wrote(100);
        clock.set(1_007 * NS_PER_SEC);
        unit.wrote(250);
        clock.set(1_010 * NS_PER_SEC);
        unit.freed(300);
        clock.set(1_021 * NS_PER_SEC);
        assert_eq!(unit.byte_ns(), 2_300 * u128::from(NS_PER_SEC));
        assert_eq!(byte_seconds(unit.byte_ns()), 2_300.0);
    }

    /// A unit dropped with bytes no one gave back leaves the gauge at what
    /// the other unit holds.
    #[test]
    fn a_dropped_unit_takes_its_remainder_off_the_gauge() {
        let (impact, _scope) = UnitImpact::scoped(Arc::new(ManualClock::default()));
        let (first, second) = (UnitScratch::new(), UnitScratch::new());
        first.wrote(70);
        second.wrote(5);
        first.freed(20);
        assert_eq!(impact.snapshot().scratch_allocated_bytes, 55);
        drop(first);
        assert_eq!(impact.snapshot().scratch_allocated_bytes, 5);
        drop(second);
        assert_eq!(impact.snapshot().scratch_allocated_bytes, 0);
    }
}
