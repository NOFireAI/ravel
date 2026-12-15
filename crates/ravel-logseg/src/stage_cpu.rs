//! The calling thread's CPU clock, read by the `stage-timing` encode
//! sections (ADR-0104 decision 1: a measurement seam compiled out of every
//! shipping build, read by nothing that makes a decision).

/// The calling thread's CPU time in nanoseconds (`ClockId::ThreadCPUTime`).
/// Only differences between two reads on the same thread mean anything.
pub fn thread_cpu_ns() -> u64 {
    #[cfg(test)]
    if let Some(ns) = fake::read() {
        return ns;
    }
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
}
