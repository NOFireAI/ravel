//! The two log lines of a flush's store calls (ADR-5567 decision 4, task 1b):
//! INFO `flush upload slow`, one for a call that was open [`SLOW_CALL_NS`] or
//! more, and DEBUG `flush committed`, one for a flush whose commit record is
//! published.
//!
//! Each `run_flush` builds one [`FlushLog`] and hands it to its two retry
//! loops, which report every attempt as it ends. Nothing here feeds a decision
//! of the flush: no deadline, retry or acknowledgement reads a [`FlushLog`].

use std::collections::VecDeque;
use std::sync::{Mutex, PoisonError};

use ravel_types::{Signal, TenantHash};

use crate::flush_requests::FlushPut;
use crate::log_latency::elapsed_ns;
use crate::metrics::FlushTrigger;

/// How long a store call is open before it is worth a line.
const SLOW_CALL_NS: u64 = 1_000_000_000;

/// The most `flush upload slow` lines of one router in any
/// [`SLOW_LINE_WINDOW_NS`].
const MAX_SLOW_LINES: usize = 20;

const SLOW_LINE_WINDOW_NS: i64 = 1_000_000_000;

/// Limits the `flush upload slow` lines of one router, over all its shards.
/// The router's metrics hold it, since that is what its shard actors share.
#[derive(Debug, Default)]
pub(crate) struct SlowLineLimiter {
    written: Mutex<WrittenLines>,
}

#[derive(Debug, Default)]
struct WrittenLines {
    /// When each line of the last window was written, oldest first.
    at_ns: VecDeque<i64>,
    /// Lines dropped since the last one written.
    left_out: u64,
}

impl SlowLineLimiter {
    /// `Some` when a line may be written at `now_ns`, with the number dropped
    /// since the last one written; `None` counts this one as dropped.
    ///
    /// Two flushes can read the clock in one order and arrive here in the
    /// other, so a reading up to one window behind the newest line counts as
    /// that line's time. One further behind is a clock that stepped back, and
    /// starts the window again rather than stay silent until it catches up.
    fn admit(&self, now_ns: i64) -> Option<u64> {
        let mut written = self.written.lock().unwrap_or_else(PoisonError::into_inner);
        let newest_ns = written.at_ns.back().copied().unwrap_or(now_ns);
        let now_ns = if newest_ns.saturating_sub(now_ns) < SLOW_LINE_WINDOW_NS {
            now_ns.max(newest_ns)
        } else {
            written.at_ns.clear();
            now_ns
        };
        while written
            .at_ns
            .front()
            .is_some_and(|&at| now_ns.saturating_sub(at) >= SLOW_LINE_WINDOW_NS)
        {
            written.at_ns.pop_front();
        }
        if written.at_ns.len() >= MAX_SLOW_LINES {
            written.left_out += 1;
            return None;
        }
        written.at_ns.push_back(now_ns);
        Some(std::mem::take(&mut written.left_out))
    }
}

/// One attempt of a flush's store call, as it ended.
pub(crate) struct EndedCall {
    pub(crate) put: FlushPut,
    /// Clock readings just before the call and once its race against the flush
    /// deadline ended.
    pub(crate) started_ns: i64,
    pub(crate) ended_ns: i64,
    /// What the call's request tally read.
    pub(crate) requests: u64,
    pub(crate) outcome: &'static str,
}

/// The `outcome` of a call raced against the flush deadline: `None` is the
/// deadline.
pub(crate) fn outcome_of<T, E>(raced: &Option<Result<T, E>>) -> &'static str {
    match raced {
        Some(Ok(_)) => "ok",
        Some(Err(_)) => "error",
        None => "deadline",
    }
}

/// What only the `flush committed` line needs of its flush.
pub(crate) struct CommittedFlush {
    /// The commit record's `sample_count`.
    pub(crate) rows: u64,
    pub(crate) input_bytes: u64,
    pub(crate) trigger: FlushTrigger,
    pub(crate) flush_open_ns: i64,
    /// When the flush was first refused a slot, `None` when it was not.
    pub(crate) deferred_since_ns: Option<i64>,
}

/// One flush's identity in its log lines, and its request counts so far.
pub(crate) struct FlushLog<'a> {
    signal: Signal,
    shard: u32,
    tenant_hash: TenantHash,
    writer_seq: u64,
    limiter: &'a SlowLineLimiter,
    data_requests: u64,
    commit_requests: u64,
    last_call_ended_ns: i64,
}

impl<'a> FlushLog<'a> {
    pub(crate) fn new(
        signal: Signal,
        shard: u32,
        tenant_hash: TenantHash,
        writer_seq: u64,
        limiter: &'a SlowLineLimiter,
    ) -> Self {
        FlushLog {
            signal,
            shard,
            tenant_hash,
            writer_seq,
            limiter,
            data_requests: 0,
            commit_requests: 0,
            last_call_ended_ns: 0,
        }
    }

    /// Adds the call's requests to the flush's, and writes `flush upload slow`
    /// when it was open [`SLOW_CALL_NS`] or more and the limiter admits it. A
    /// faster call does not reach the limiter.
    pub(crate) fn call_ended(&mut self, call: EndedCall) {
        match call.put {
            FlushPut::Data => self.data_requests += call.requests,
            FlushPut::Commit => self.commit_requests += call.requests,
        }
        self.last_call_ended_ns = call.ended_ns;
        let open_ns = elapsed_ns(call.started_ns, call.ended_ns);
        if open_ns < SLOW_CALL_NS {
            return;
        }
        let Some(left_out) = self.limiter.admit(call.ended_ns) else {
            return;
        };
        tracing::info!(
            signal = ?self.signal,
            shard = self.shard,
            tenant_hash = %self.tenant_hash.to_hex(),
            writer_seq = self.writer_seq,
            put = call.put.as_str(),
            open_ms = open_ns / 1_000_000,
            requests = call.requests,
            outcome = call.outcome,
            left_out,
            "flush upload slow"
        );
    }

    /// Writes `flush committed`. Called once the publish has succeeded, so the
    /// last call that ended is the one that published the commit record.
    pub(crate) fn committed(&self, flush: CommittedFlush) {
        let open_ns = flush.flush_open_ns;
        let deferred_since_ns = flush.deferred_since_ns.unwrap_or(open_ns);
        tracing::debug!(
            signal = ?self.signal,
            shard = self.shard,
            writer_seq = self.writer_seq,
            rows = flush.rows,
            input_bytes = flush.input_bytes,
            trigger = flush.trigger.as_str(),
            deferred_ms = elapsed_ns(deferred_since_ns, open_ns) / 1_000_000,
            seal_to_commit_ms = elapsed_ns(open_ns, self.last_call_ended_ns) / 1_000_000,
            data_requests = self.data_requests,
            commit_requests = self.commit_requests,
            "flush committed"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: i64 = 1_000_000;

    /// The window slides: 20 lines over its second half leave no room in the
    /// first half of the next one, and each slot frees one second after its
    /// own line.
    #[test]
    fn no_second_holds_more_than_twenty_lines() {
        let limiter = SlowLineLimiter::default();
        for line in 0..20 {
            assert_eq!(limiter.admit((500 + line) * MS), Some(0));
        }
        assert_eq!(limiter.admit(1_000 * MS), None);
        assert_eq!(limiter.admit(1_500 * MS - 1), None);
        assert_eq!(limiter.admit(1_500 * MS), Some(2));
        assert_eq!(limiter.admit(1_500 * MS), None);
        assert_eq!(limiter.admit(1_501 * MS), Some(1));
        assert_eq!(limiter.admit(1_502 * MS), Some(0));
    }

    /// A reading a little behind the newest line is still inside its window.
    #[test]
    fn readings_that_arrive_out_of_order_do_not_free_a_slot() {
        let limiter = SlowLineLimiter::default();
        for _ in 0..19 {
            assert_eq!(limiter.admit(0), Some(0));
        }
        assert_eq!(limiter.admit(999 * MS), Some(0));
        assert_eq!(limiter.admit(998 * MS), None);
        assert_eq!(limiter.admit(0), None);
    }

    #[test]
    fn a_clock_that_steps_back_does_not_silence_the_lines() {
        let limiter = SlowLineLimiter::default();
        for _ in 0..20 {
            assert_eq!(limiter.admit(3_600_000 * MS), Some(0));
        }
        assert_eq!(limiter.admit(3_600_000 * MS), None);
        assert_eq!(limiter.admit(0), Some(1));
        assert_eq!(limiter.admit(0), Some(0));
    }
}
