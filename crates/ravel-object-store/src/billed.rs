//! The counts a request bill is explained with, kept beside the per-operation
//! counts of [`crate::instrument`] (ADR-5559 decision 2).
//!
//! Which of them a store records depends on the store, so every figure is
//! read as a [`Count`]: a number, or [`Count::NotCounted`]. What each one
//! counts is in the [`crate::instrument`] module docs.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use crate::instrument::{STORE_OP_COUNT, StoreOp};

/// What one HTTP request asked of the store.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AttemptKind {
    /// Every request that is none of the kinds below: an unranged GET, a
    /// single PUT, a HEAD, a listing page, a delete.
    Whole,
    /// A GET carrying a byte range.
    Range,
    MultipartCreate,
    MultipartPart,
    MultipartComplete,
    MultipartAbort,
}

/// Number of [`AttemptKind`] variants.
pub const ATTEMPT_KIND_COUNT: usize = 6;

impl AttemptKind {
    /// Every variant, in [`index`](Self::index) order.
    pub const ALL: [AttemptKind; ATTEMPT_KIND_COUNT] = [
        AttemptKind::Whole,
        AttemptKind::Range,
        AttemptKind::MultipartCreate,
        AttemptKind::MultipartPart,
        AttemptKind::MultipartComplete,
        AttemptKind::MultipartAbort,
    ];

    /// Dense array index, `< ATTEMPT_KIND_COUNT`.
    pub fn index(self) -> usize {
        match self {
            AttemptKind::Whole => 0,
            AttemptKind::Range => 1,
            AttemptKind::MultipartCreate => 2,
            AttemptKind::MultipartPart => 3,
            AttemptKind::MultipartComplete => 4,
            AttemptKind::MultipartAbort => 5,
        }
    }

    /// Label value, for an export built on a snapshot.
    pub fn name(self) -> &'static str {
        match self {
            AttemptKind::Whole => "whole",
            AttemptKind::Range => "range",
            AttemptKind::MultipartCreate => "multipart_create",
            AttemptKind::MultipartPart => "multipart_part",
            AttemptKind::MultipartComplete => "multipart_complete",
            AttemptKind::MultipartAbort => "multipart_abort",
        }
    }
}

/// A figure, or the statement that nothing records it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Count {
    Counted(u64),
    /// Nothing recording into this handle supplies the figure. Not a zero.
    NotCounted,
}

impl Count {
    /// The figure, or `None` when it is not counted.
    pub fn counted(self) -> Option<u64> {
        match self {
            Count::Counted(n) => Some(n),
            Count::NotCounted => None,
        }
    }
}

/// Which send of its request an attempt is, within one store call. A caller
/// that repeats a call makes a new one, whose first request is
/// [`Sent::First`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Sent {
    First,
    /// The same request again, after an earlier send of it failed.
    Retry,
    /// The recorder cannot tell.
    Unknown,
}

/// Number of [`Sent`] variants.
pub const SENT_COUNT: usize = 3;

impl Sent {
    /// Every variant, in [`index`](Self::index) order.
    pub const ALL: [Sent; SENT_COUNT] = [Sent::First, Sent::Retry, Sent::Unknown];

    /// Dense array index, `< SENT_COUNT`.
    pub fn index(self) -> usize {
        match self {
            Sent::First => 0,
            Sent::Retry => 1,
            Sent::Unknown => 2,
        }
    }

    /// Label value, for an export built on a snapshot.
    pub fn name(self) -> &'static str {
        match self {
            Sent::First => "first",
            Sent::Retry => "retry",
            Sent::Unknown => "unknown",
        }
    }
}

/// The counters of one task and operation.
#[derive(Debug, Default)]
pub(crate) struct BilledMetrics {
    kinds: [AtomicU64; ATTEMPT_KIND_COUNT],
    retries: AtomicU64,
    /// Attempts recorded as [`Sent::Unknown`]. While there is one, `retries`
    /// would be a lower bound, so it reads as not counted.
    undecided: AtomicU64,
    cancelled: AtomicU64,
    wire_sent: AtomicU64,
    wire_received: AtomicU64,
}

impl BilledMetrics {
    pub(crate) fn record_attempt(&self, kind: AttemptKind, sent: Sent) {
        self.kinds[kind.index()].fetch_add(1, Ordering::Relaxed);
        match sent {
            Sent::First => {}
            Sent::Retry => {
                self.retries.fetch_add(1, Ordering::Relaxed);
            }
            Sent::Unknown => {
                self.undecided.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    /// One call dropped before it completed.
    pub(crate) fn record_cancelled(&self) {
        self.cancelled.fetch_add(1, Ordering::Relaxed);
    }

    /// The body length of one request about to be sent.
    pub(crate) fn record_wire_sent(&self, bytes: u64) {
        self.wire_sent.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Bytes read off one response body.
    pub(crate) fn record_wire_received(&self, bytes: u64) {
        self.wire_received.fetch_add(bytes, Ordering::Relaxed);
    }

    pub(crate) fn totals(&self) -> BilledTotals {
        BilledTotals {
            kinds: AttemptKind::ALL.map(|kind| self.kinds[kind.index()].load(Ordering::Relaxed)),
            retries: self.retries.load(Ordering::Relaxed),
            undecided: self.undecided.load(Ordering::Relaxed),
            cancelled: self.cancelled.load(Ordering::Relaxed),
            wire_sent: self.wire_sent.load(Ordering::Relaxed),
            wire_received: self.wire_received.load(Ordering::Relaxed),
        }
    }
}

/// Plain copy of one [`BilledMetrics`], or a sum of several.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct BilledTotals {
    kinds: [u64; ATTEMPT_KIND_COUNT],
    retries: u64,
    undecided: u64,
    cancelled: u64,
    wire_sent: u64,
    wire_received: u64,
}

impl BilledTotals {
    /// Every attempt, whatever its kind.
    pub(crate) fn attempts(&self) -> u64 {
        self.kinds.iter().sum()
    }

    /// Destructured without a rest pattern, so a field added to the block does
    /// not compile until it is summed here.
    pub(crate) fn add(&mut self, other: &BilledTotals) {
        let BilledTotals {
            kinds,
            retries,
            undecided,
            cancelled,
            wire_sent,
            wire_received,
        } = other;
        for (total, n) in self.kinds.iter_mut().zip(kinds) {
            *total += n;
        }
        self.retries += retries;
        self.undecided += undecided;
        self.cancelled += cancelled;
        self.wire_sent += wire_sent;
        self.wire_received += wire_received;
    }
}

/// Which layers record into a [`StoreMetrics`](crate::StoreMetrics).
#[derive(Debug, Default)]
pub(crate) struct Recorders {
    connector: AtomicBool,
    decorator: AtomicBool,
}

impl Recorders {
    /// The HTTP connector of an adapter records here.
    pub(crate) fn add_connector(&self) {
        self.connector.store(true, Ordering::Relaxed);
    }

    /// An [`InstrumentedStore`](crate::InstrumentedStore) records here.
    pub(crate) fn add_decorator(&self) {
        self.decorator.store(true, Ordering::Relaxed);
    }

    pub(crate) fn present(&self) -> RecordersPresent {
        RecordersPresent {
            connector: self.connector.load(Ordering::Relaxed),
            decorator: self.decorator.load(Ordering::Relaxed),
        }
    }
}

/// Plain copy of a [`Recorders`].
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct RecordersPresent {
    connector: bool,
    decorator: bool,
}

/// Point-in-time copy of the billed counts of every operation, for one task or
/// summed over task.
///
/// Equality compares the counters and not which of them are recorded, so the
/// snapshot of a handle nothing has run through equals the default one.
#[derive(Debug, Clone, Copy, Default)]
pub struct BilledSnapshot {
    ops: [BilledTotals; STORE_OP_COUNT],
    recorders: RecordersPresent,
}

impl PartialEq for BilledSnapshot {
    fn eq(&self, other: &Self) -> bool {
        self.ops == other.ops
    }
}

impl Eq for BilledSnapshot {}

impl BilledSnapshot {
    pub(crate) fn new(ops: [BilledTotals; STORE_OP_COUNT], recorders: RecordersPresent) -> Self {
        BilledSnapshot { ops, recorders }
    }

    /// One operation's figures, for iterating [`StoreOp::ALL`] in an exporter.
    pub fn op(&self, op: StoreOp) -> OpBilledSnapshot {
        let totals = &self.ops[op.index()];
        let when = |recorded: bool, n: u64| {
            if recorded {
                Count::Counted(n)
            } else {
                Count::NotCounted
            }
        };
        let RecordersPresent {
            connector,
            decorator,
        } = self.recorders;
        OpBilledSnapshot {
            attempts_by_kind: totals.kinds.map(|n| when(connector, n)),
            retries: when(connector && totals.undecided == 0, totals.retries),
            cancelled: when(decorator, totals.cancelled),
            wire_bytes_sent: when(connector, totals.wire_sent),
            wire_bytes_received: when(connector, totals.wire_received),
        }
    }
}

/// One operation's billed counts. See the [`crate::instrument`] module docs
/// for what each one counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OpBilledSnapshot {
    /// Attempts by [`AttemptKind::index`].
    pub attempts_by_kind: [Count; ATTEMPT_KIND_COUNT],
    /// Attempts that re-sent a request. Not counted once an attempt was
    /// recorded that could not be told from a retry.
    pub retries: Count,
    /// Calls dropped before they completed.
    pub cancelled: Count,
    /// Request-body bytes, once per attempt that offered them.
    pub wire_bytes_sent: Count,
    /// Response-body bytes read off the connection, error bodies included.
    pub wire_bytes_received: Count,
}

impl OpBilledSnapshot {
    /// Attempts of one kind.
    pub fn attempts(&self, kind: AttemptKind) -> Count {
        self.attempts_by_kind[kind.index()]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kind_indices_are_dense_and_labels_are_pinned() {
        for (expected, kind) in AttemptKind::ALL.iter().enumerate() {
            assert_eq!(kind.index(), expected, "{} index moved", kind.name());
        }
        assert_eq!(
            AttemptKind::ALL.map(AttemptKind::name),
            [
                "whole",
                "range",
                "multipart_create",
                "multipart_part",
                "multipart_complete",
                "multipart_abort",
            ]
        );
    }

    #[test]
    fn sent_indices_are_dense_and_labels_are_pinned() {
        for (expected, sent) in Sent::ALL.iter().enumerate() {
            assert_eq!(sent.index(), expected, "{} index moved", sent.name());
        }
        assert_eq!(Sent::ALL.map(Sent::name), ["first", "retry", "unknown"]);
    }
}
