//! The calling thread's CPU clock, read by the `stage-timing` encode
//! sections (ADR-0104 decision 1: a measurement seam compiled out of every
//! shipping build, read by nothing that makes a decision), and the count of
//! bloom keys an encode hashed, taken inside its bloom section.

use crate::bloom::BloomBuilder;

/// The bloom keys an encode hashed, summed over its blocks: what the BLAKE3
/// part of the bloom section worked on. A clock read costs about as much as
/// one key hash, so the hashes are counted here and not timed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BloomKeyTotals {
    /// Distinct keys per block, each hashed once when its filter is built.
    pub keys: u64,
    /// The token bytes of those keys, without the 8-byte seed and 4-byte
    /// column id hashed with each.
    pub token_bytes: u64,
}

impl BloomKeyTotals {
    /// Adds one block's builder, read as its `finish` is about to run.
    pub(crate) fn add_block(&mut self, builder: &BloomBuilder) {
        let (keys, token_bytes) = builder.distinct_keys();
        self.add(&BloomKeyTotals { keys, token_bytes });
    }

    /// Adds another encode's totals to this sum.
    pub fn add(&mut self, o: &BloomKeyTotals) {
        self.keys = self.keys.saturating_add(o.keys);
        self.token_bytes = self.token_bytes.saturating_add(o.token_bytes);
    }
}

/// The calling thread's CPU time in nanoseconds (`ClockId::ThreadCPUTime`).
/// Only differences between two reads on the same thread mean anything.
pub fn thread_cpu_ns() -> u64 {
    #[cfg(test)]
    if let Some(ns) = fake::read() {
        return ns;
    }
    real_thread_cpu_ns()
}

fn real_thread_cpu_ns() -> u64 {
    let ts = rustix::time::clock_gettime(rustix::time::ClockId::ThreadCPUTime);
    let secs = u64::try_from(ts.tv_sec).unwrap_or(0);
    let nanos = u64::try_from(ts.tv_nsec).unwrap_or(0);
    secs.saturating_mul(1_000_000_000).saturating_add(nanos)
}

/// Called by `PageEncodeJob::run` between its two clock reads, so a test can
/// charge a known amount of fake CPU to each job a thread runs.
#[cfg(test)]
pub(crate) fn job_ran() {
    fake::job_ran();
}

/// Installs a fake CPU clock reading `ns` on this thread.
#[cfg(test)]
pub(crate) fn set_test_cpu_ns(ns: u64) {
    fake::set(ns);
}

/// Advances this thread's fake CPU clock by `ns`, installing it at zero first
/// when none is installed.
#[cfg(test)]
pub(crate) fn advance_test_cpu_ns(ns: u64) {
    fake::advance(ns);
}

/// Makes every `PageEncodeJob` this thread runs advance its fake CPU clock by
/// `ns`, installing the clock at zero first when none is installed.
#[cfg(test)]
pub(crate) fn set_test_job_cpu_ns(ns: u64) {
    fake::set_job(ns);
}

#[cfg(test)]
mod fake {
    use std::cell::Cell;

    thread_local! {
        static NOW: Cell<Option<u64>> = const { Cell::new(None) };
        static PER_JOB: Cell<u64> = const { Cell::new(0) };
    }

    pub(super) fn read() -> Option<u64> {
        NOW.with(Cell::get)
    }

    pub(super) fn set(ns: u64) {
        NOW.with(|c| c.set(Some(ns)));
    }

    pub(super) fn advance(ns: u64) {
        NOW.with(|c| c.set(Some(c.get().unwrap_or(0).saturating_add(ns))));
    }

    pub(super) fn set_job(ns: u64) {
        if read().is_none() {
            set(0);
        }
        PER_JOB.with(|c| c.set(ns));
    }

    pub(super) fn job_ran() {
        let ns = PER_JOB.with(Cell::get);
        if ns > 0 {
            advance(ns);
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn the_fake_clock_is_per_thread_and_advances_by_exactly_what_was_asked() {
        set_test_cpu_ns(100);
        advance_test_cpu_ns(23);
        assert_eq!(thread_cpu_ns(), 123);
        let other = std::thread::spawn(|| {
            let real = thread_cpu_ns();
            set_test_job_cpu_ns(5);
            job_ran();
            job_ran();
            (real, thread_cpu_ns())
        })
        .join()
        .expect("join");
        assert_ne!(other.0, 123, "a thread with no fake reads the real clock");
        assert_eq!(other.1, 10);
        assert_eq!(thread_cpu_ns(), 123);
    }

    #[test]
    fn the_real_clock_does_not_go_backwards() {
        let a = thread_cpu_ns();
        let mut x = 0u64;
        for i in 0..100_000u64 {
            x = x.wrapping_add(std::hint::black_box(i));
        }
        std::hint::black_box(x);
        assert!(thread_cpu_ns() >= a);
    }

    #[test]
    fn real_thread_cpu_clock_does_not_count_sleep() {
        let before = real_thread_cpu_ns();
        std::thread::sleep(std::time::Duration::from_millis(60));
        let used = real_thread_cpu_ns().saturating_sub(before);
        // hygiene-allow: wall-clock -- the subject is CPU time, not elapsed
        // time: a loaded host does not inflate the CPU a sleeping thread uses.
        assert!(
            used < 20_000_000,
            "a 60 ms sleep charged {used} ns of thread CPU"
        );
    }

    #[test]
    fn real_thread_cpu_clock_does_not_count_another_thread() {
        const SPIN_NS: u64 = 30_000_000;
        let before = real_thread_cpu_ns();
        let spinner = std::thread::spawn(|| {
            let start = real_thread_cpu_ns();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
            while real_thread_cpu_ns().saturating_sub(start) < SPIN_NS
                && std::time::Instant::now() < deadline
            {
                std::hint::black_box(0u64);
            }
            real_thread_cpu_ns().saturating_sub(start)
        })
        .join()
        .expect("join");
        let mine = real_thread_cpu_ns().saturating_sub(before);
        // hygiene-allow: wall-clock -- the subject is CPU time, not elapsed
        // time: a thread blocked on join uses no CPU however loaded the host.
        assert!(spinner >= SPIN_NS, "spinner advanced only {spinner} ns");
        // hygiene-allow: wall-clock -- same: CPU time of a blocked thread.
        assert!(
            mine < 15_000_000,
            "test thread charged {mine} ns while another thread spun"
        );
    }
}
