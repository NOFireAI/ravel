//! Rows acknowledged in buffered mode, counted in rows: the ones dropped
//! before their commit was confirmed, by cause, and the ones not yet written
//! (ADR-5479 decision 5 and its lost-row correction).
//!
//! A row is counted by how its write was acknowledged, not by who still waits
//! for its flush: one buffer can hold rows of buffered and strict writes, and
//! a strict waiter can be answered while its rows stay buffered. So each
//! buffer records the acknowledgement mode of its rows in [`AckedRuns`], and
//! only the buffered total reaches [`AckedRowCounters`].

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

use ravel_types::{Signal, TenantHash};

/// Why rows acknowledged in buffered mode were dropped: the `cause` label.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AckedLossCause {
    /// The data-object or commit-record PUT gave up. After a commit PUT whose
    /// reply was lost, the rows may be in the store all the same.
    RetryExhausted,
    /// The flush's lifetime elapsed before its task took a permit, or before
    /// its encode on the write gate returned.
    QueueDeadline,
    /// The flush was granted its permit past its pinned hour's flush bound.
    HourBound,
    /// The buffer was held closed on an untrusted provisioning view until the
    /// hold was spent, or a teardown drain did not confirm the view.
    StaleProvisioning,
    /// The flush could not be built: a clock reading that names no ingest
    /// hour, or an encode, data-key or commit-record failure.
    InputRejected,
    /// The write gate returned no encode result.
    GateFault,
    /// A teardown drain ended with the rows still buffered.
    ShutdownResidue,
    /// The flush's version is below the tenant's format floor.
    FormatFloor,
    /// The `sys/compat` activation policy refused the flush.
    CompatRefused,
    /// `--shutdown-timeout` ended a graceful drain. No shard decides this
    /// one.
    ShutdownOverrun,
    /// A buffer or a flush refused to merge the rows after they were
    /// acknowledged. Spans have no such refusal.
    MergeRefused,
    /// The listener join was abandoned and the shard actors were not joined,
    /// so rows acknowledged after the last flush are lost with the process.
    /// The drain itself completed in time (#5555).
    ListenerJoinAbandoned,
}

impl AckedLossCause {
    /// Every cause, in declaration order.
    pub const ALL: [AckedLossCause; 12] = [
        AckedLossCause::RetryExhausted,
        AckedLossCause::QueueDeadline,
        AckedLossCause::HourBound,
        AckedLossCause::StaleProvisioning,
        AckedLossCause::InputRejected,
        AckedLossCause::GateFault,
        AckedLossCause::ShutdownResidue,
        AckedLossCause::FormatFloor,
        AckedLossCause::CompatRefused,
        AckedLossCause::ShutdownOverrun,
        AckedLossCause::MergeRefused,
        AckedLossCause::ListenerJoinAbandoned,
    ];

    /// The `cause` label value.
    pub fn as_str(self) -> &'static str {
        match self {
            AckedLossCause::RetryExhausted => "retry_exhausted",
            AckedLossCause::QueueDeadline => "queue_deadline",
            AckedLossCause::HourBound => "hour_bound",
            AckedLossCause::StaleProvisioning => "stale_provisioning",
            AckedLossCause::InputRejected => "input_rejected",
            AckedLossCause::GateFault => "gate_fault",
            AckedLossCause::ShutdownResidue => "shutdown_residue",
            AckedLossCause::FormatFloor => "format_floor",
            AckedLossCause::CompatRefused => "compat_refused",
            AckedLossCause::ShutdownOverrun => "shutdown_overrun",
            AckedLossCause::MergeRefused => "merge_refused",
            AckedLossCause::ListenerJoinAbandoned => "listener_join_abandoned",
        }
    }

    fn index(self) -> usize {
        self as usize
    }
}

#[derive(Debug, Default)]
struct Counters {
    lost: [AtomicU64; AckedLossCause::ALL.len()],
    /// Signed, so a fall that outruns its rise cannot wrap; clamped at 0 on
    /// read.
    unwritten: AtomicI64,
}

/// One signal's lost-row counts and its gauge of rows acknowledged in buffered
/// mode and not yet written. A clone shares the same counters.
#[derive(Debug, Clone, Default)]
pub struct AckedRowCounters {
    counters: Arc<Counters>,
}

/// Point-in-time copy of [`AckedRowCounters`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AckedRowsSnapshot {
    /// Rows lost, at each cause's position in [`AckedLossCause::ALL`].
    pub lost_by_cause: [u64; AckedLossCause::ALL.len()],
    /// Rows enqueued in buffered mode, or waiting to be, that are neither in a
    /// published commit nor counted as lost. A gauge. It includes the rows a
    /// shard took from a request that then failed on another shard, and the
    /// rows a dead shard actor held.
    pub unwritten: u64,
}

impl AckedRowsSnapshot {
    /// Rows lost to `cause`.
    pub fn lost(&self, cause: AckedLossCause) -> u64 {
        self.lost_by_cause[cause.index()]
    }
}

impl AckedRowCounters {
    pub fn snapshot(&self) -> AckedRowsSnapshot {
        AckedRowsSnapshot {
            lost_by_cause: std::array::from_fn(|i| self.counters.lost[i].load(Ordering::Relaxed)),
            unwritten: u64::try_from(self.counters.unwritten.load(Ordering::Relaxed)).unwrap_or(0),
        }
    }

    /// Raises the gauge by `rows` for a buffered write about to be enqueued.
    /// Take the guard before the enqueue, so the shard cannot write or lose the
    /// rows before the gauge holds them, and call [`UnwrittenGuard::enqueued`]
    /// once the shard's mailbox has the rows.
    pub(crate) fn raise_unwritten(&self, rows: u64) -> UnwrittenGuard<'_> {
        self.add_unwritten(rows);
        UnwrittenGuard {
            counters: self,
            rows,
        }
    }

    /// Lowers the gauge for a flush whose commit is published, `rows` being
    /// its buffered rows.
    pub(crate) fn record_written(&self, rows: u64) {
        self.sub_unwritten(rows);
    }

    /// Counts `rows` buffered rows of one dropped flush or buffer under
    /// `cause`, lowers the gauge by the same number, and writes the ERROR line.
    /// Does nothing for a unit that held no buffered rows.
    pub(crate) fn record_lost(
        &self,
        signal: Signal,
        shard: u32,
        tenant: TenantHash,
        cause: AckedLossCause,
        rows: u64,
    ) {
        if rows == 0 {
            return;
        }
        self.counters.lost[cause.index()].fetch_add(rows, Ordering::Relaxed);
        self.sub_unwritten(rows);
        tracing::error!(
            signal = ?signal,
            shard,
            tenant_hash = %tenant.to_hex(),
            cause = cause.as_str(),
            rows,
            "ravel-ingest: dropped rows acknowledged in buffered mode before their commit was \
             confirmed"
        );
    }

    /// Counts the rows the gauge holds under
    /// [`AckedLossCause::ShutdownOverrun`], lowers the gauge by the same
    /// number, writes one ERROR line, and returns the number. For the process
    /// whose graceful drain `--shutdown-timeout` ended: the buffers' owner is
    /// gone, so there is no shard or tenant to name. At a gauge of 0 it does
    /// nothing. An upper bound: a flush still in flight can commit after this
    /// read, or be dropped and counted again under its own cause, and the
    /// gauge holds the rows of an enqueue that has not completed.
    pub fn record_shutdown_overrun(&self, signal: Signal) -> u64 {
        let rows = self.snapshot().unwritten;
        if rows == 0 {
            return 0;
        }
        let cause = AckedLossCause::ShutdownOverrun;
        self.counters.lost[cause.index()].fetch_add(rows, Ordering::Relaxed);
        self.sub_unwritten(rows);
        tracing::error!(
            signal = ?signal,
            cause = cause.as_str(),
            rows,
            "ravel-ingest: the shutdown timeout ended the drain with rows acknowledged in \
             buffered mode not yet written"
        );
        rows
    }

    /// Like [`Self::record_shutdown_overrun`], but for the case where the
    /// listener join was abandoned and the shard actors were not joined, while
    /// the drain itself completed in time. Rows still in the gauge are lost
    /// with the process (#5555).
    pub fn record_listener_join_abandoned(&self, signal: Signal) -> u64 {
        let rows = self.snapshot().unwritten;
        if rows == 0 {
            return 0;
        }
        let cause = AckedLossCause::ListenerJoinAbandoned;
        self.counters.lost[cause.index()].fetch_add(rows, Ordering::Relaxed);
        self.sub_unwritten(rows);
        tracing::error!(
            signal = ?signal,
            cause = cause.as_str(),
            rows,
            "ravel-ingest: the listener join was abandoned and the shard actors were not \
             joined, so rows acknowledged in buffered mode are lost with the process"
        );
        rows
    }

    fn add_unwritten(&self, rows: u64) {
        self.counters
            .unwritten
            .fetch_add(gauge_delta(rows), Ordering::Relaxed);
    }

    fn sub_unwritten(&self, rows: u64) {
        // A disarmed guard and a flush of strict rows alone have none.
        if rows == 0 {
            return;
        }
        self.counters
            .unwritten
            .fetch_sub(gauge_delta(rows), Ordering::Relaxed);
    }

    /// The gauge before the clamp [`Self::snapshot`] applies, so a test sees a
    /// fall that had no rise.
    #[cfg(test)]
    pub(crate) fn unwritten_signed(&self) -> i64 {
        self.counters.unwritten.load(Ordering::Relaxed)
    }
}

fn gauge_delta(rows: u64) -> i64 {
    i64::try_from(rows).unwrap_or(i64::MAX)
}

/// The gauge's rise for one buffered write's rows on one shard. Dropping it
/// lowers the gauge again, which covers both an enqueue that returned an error
/// and a request future dropped while it waited on the shard's mailbox.
#[must_use = "dropping the guard lowers the gauge again"]
#[derive(Debug)]
pub(crate) struct UnwrittenGuard<'a> {
    counters: &'a AckedRowCounters,
    rows: u64,
}

impl UnwrittenGuard<'_> {
    /// The shard's mailbox took the rows: the gauge stays raised until the
    /// shard writes them or counts them as lost.
    pub(crate) fn enqueued(mut self) {
        self.rows = 0;
    }
}

impl Drop for UnwrittenGuard<'_> {
    fn drop(&mut self) {
        self.counters.sub_unwritten(self.rows);
    }
}

/// Consecutive rows whose writes were acknowledged the same way.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Run {
    rows: u64,
    buffered: bool,
}

/// How each row of a buffer was acknowledged, in arrival order, as runs in
/// which adjacent equal modes are one entry. The last run is held inline, so
/// rows of a single mode allocate nothing.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct AckedRuns {
    earlier: Vec<Run>,
    /// The run a push extends; `rows` is 0 only while there are no rows.
    last: Run,
    buffered_rows: u64,
}

impl AckedRuns {
    /// Appends `rows` rows, `buffered` when their write had no strict waiter.
    pub(crate) fn push(&mut self, rows: u64, buffered: bool) {
        if rows == 0 {
            return;
        }
        if buffered {
            self.buffered_rows += rows;
        }
        if self.last.rows == 0 {
            self.last = Run { rows, buffered };
        } else if self.last.buffered == buffered {
            self.last.rows += rows;
        } else {
            self.earlier
                .push(std::mem::replace(&mut self.last, Run { rows, buffered }));
        }
    }

    /// Appends the runs of rows that arrive together, in their order.
    pub(crate) fn append(&mut self, other: AckedRuns) {
        for run in other.runs() {
            self.push(run.rows, run.buffered);
        }
    }

    /// Rows whose writes were acknowledged in buffered mode.
    pub(crate) fn buffered_rows(&self) -> u64 {
        self.buffered_rows
    }

    /// Each row's flag in arrival order, `true` for a buffered write's row.
    pub(crate) fn row_flags(&self) -> impl Iterator<Item = bool> + '_ {
        self.runs()
            .flat_map(|run| (0..run.rows).map(move |_| run.buffered))
    }

    fn runs(&self) -> impl Iterator<Item = Run> + '_ {
        self.earlier
            .iter()
            .copied()
            .chain((self.last.rows > 0).then_some(self.last))
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::collections::HashSet;

    use proptest::prelude::*;

    use super::*;

    #[test]
    fn causes_are_twelve_distinct_labels_at_their_own_index() {
        let labels: Vec<&str> = AckedLossCause::ALL.iter().map(|c| c.as_str()).collect();
        assert_eq!(
            labels,
            [
                "retry_exhausted",
                "queue_deadline",
                "hour_bound",
                "stale_provisioning",
                "input_rejected",
                "gate_fault",
                "shutdown_residue",
                "format_floor",
                "compat_refused",
                "shutdown_overrun",
                "merge_refused",
                "listener_join_abandoned",
            ]
        );
        assert_eq!(labels.iter().collect::<HashSet<_>>().len(), 12);
        for (i, cause) in AckedLossCause::ALL.iter().enumerate() {
            assert_eq!(cause.index(), i);
        }
    }

    /// Each cause has its own count, a loss lowers the gauge by the rows it
    /// counts, a commit lowers it and counts nothing, and a clone reads the
    /// same counters.
    #[test]
    fn a_loss_moves_its_own_cause_and_the_gauge() {
        let counters = AckedRowCounters::default();
        let total: u64 = (1..=12).sum();
        counters.raise_unwritten(total + 5).enqueued();
        for (i, cause) in AckedLossCause::ALL.into_iter().enumerate() {
            counters.clone().record_lost(
                Signal::Spans,
                0,
                TenantHash([7; 16]),
                cause,
                i as u64 + 1,
            );
        }
        let snap = counters.snapshot();
        assert_eq!(snap.lost_by_cause, [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]);
        assert_eq!(snap.lost(AckedLossCause::HourBound), 3);
        assert_eq!(snap.unwritten, 5);
        counters.record_written(5);
        assert_eq!(
            counters.snapshot(),
            AckedRowsSnapshot {
                unwritten: 0,
                ..snap
            }
        );
    }

    /// The overrun counts the whole gauge under its own cause, and a second
    /// call finds nothing left to count.
    #[test]
    fn a_shutdown_overrun_counts_the_gauge_once() {
        let counters = AckedRowCounters::default();
        assert_eq!(counters.record_shutdown_overrun(Signal::Logs), 0);
        assert_eq!(counters.snapshot(), AckedRowsSnapshot::default());
        counters.raise_unwritten(7).enqueued();
        assert_eq!(counters.record_shutdown_overrun(Signal::Logs), 7);
        assert_eq!(counters.record_shutdown_overrun(Signal::Logs), 0);
        let snap = counters.snapshot();
        assert_eq!(snap.lost_by_cause, [0, 0, 0, 0, 0, 0, 0, 0, 0, 7, 0, 0]);
        assert_eq!(counters.unwritten_signed(), 0);
    }

    /// #5555: the abandoned-join cause counts the gauge the same way the
    /// overrun does, under its own label.
    #[test]
    fn a_listener_join_abandoned_counts_the_gauge_once() {
        let counters = AckedRowCounters::default();
        assert_eq!(counters.record_listener_join_abandoned(Signal::Metrics), 0);
        counters.raise_unwritten(5).enqueued();
        assert_eq!(counters.record_listener_join_abandoned(Signal::Metrics), 5);
        assert_eq!(counters.record_listener_join_abandoned(Signal::Metrics), 0);
        let snap = counters.snapshot();
        assert_eq!(snap.lost(AckedLossCause::ListenerJoinAbandoned), 5);
        assert_eq!(counters.unwritten_signed(), 0);
    }

    #[test]
    fn the_guard_lowers_the_gauge_unless_the_enqueue_completed() {
        let counters = AckedRowCounters::default();
        counters.raise_unwritten(3).enqueued();
        assert_eq!(counters.unwritten_signed(), 3);
        let guard = counters.raise_unwritten(4);
        assert_eq!(counters.unwritten_signed(), 7);
        drop(guard);
        assert_eq!(counters.unwritten_signed(), 3);
    }

    #[test]
    fn rows_of_one_mode_hold_one_entry_and_no_allocation() {
        for buffered in [true, false] {
            let mut runs = AckedRuns::default();
            for _ in 0..1_000 {
                runs.push(3, buffered);
            }
            assert_eq!(runs.runs().count(), 1);
            assert_eq!(runs.earlier.capacity(), 0);
            assert_eq!(runs.buffered_rows(), if buffered { 3_000 } else { 0 });
        }
    }

    /// The canonical form: no empty run, no two adjacent runs of one mode,
    /// and a buffered total that matches the flags.
    fn assert_canonical(runs: &AckedRuns) {
        let entries: Vec<Run> = runs.runs().collect();
        assert!(entries.iter().all(|run| run.rows > 0));
        assert!(
            entries
                .windows(2)
                .all(|pair| pair[0].buffered != pair[1].buffered)
        );
        assert_eq!(
            runs.buffered_rows(),
            runs.row_flags().filter(|flag| *flag).count() as u64
        );
    }

    proptest! {
        /// Runs pushed in any order and split row by row over any targets
        /// keep every row's flag and the buffered total, and so does
        /// appending the parts back to one buffer.
        #[test]
        fn a_row_by_row_split_keeps_every_flag(
            pushes in proptest::collection::vec((0u64..6, any::<bool>()), 0..24),
            targets in proptest::collection::vec(0usize..4, 120),
        ) {
            let mut runs = AckedRuns::default();
            let mut flags = Vec::new();
            for (rows, buffered) in pushes {
                runs.push(rows, buffered);
                flags.extend((0..rows).map(|_| buffered));
            }
            assert_canonical(&runs);
            prop_assert_eq!(runs.row_flags().collect::<Vec<_>>(), flags.clone());

            let mut parts = vec![AckedRuns::default(); 4];
            let mut part_flags = vec![Vec::new(); 4];
            for ((flag, expected), target) in runs.row_flags().zip(&flags).zip(&targets) {
                parts[*target].push(1, flag);
                part_flags[*target].push(*expected);
            }
            let mut joined = AckedRuns::default();
            for (part, expected) in parts.iter().zip(&part_flags) {
                assert_canonical(part);
                prop_assert_eq!(&part.row_flags().collect::<Vec<_>>(), expected);
                joined.append(part.clone());
            }
            prop_assert_eq!(
                parts.iter().map(AckedRuns::buffered_rows).sum::<u64>(),
                runs.buffered_rows()
            );
            assert_canonical(&joined);
            prop_assert_eq!(joined.row_flags().collect::<Vec<_>>(), part_flags.concat());
        }
    }
}
