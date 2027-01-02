//! The one-second watch on the process-wide ingest byte budget (ADR-5567
//! decision 4). Each tick takes the budget's high-water mark for
//! `ravel_ingest_buffer_bytes_peak_1m`, and reads its count of refusals for one
//! pair of log lines around a period of refused requests.
//!
//! A tick writes the lines and not the call that refuses, so a flood of
//! refusals costs the request path nothing. The price is that both times are
//! right to within one tick.

use std::collections::VecDeque;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

use ravel_ingest::{
    IngestByteBudget, IngestRouter, LogIngestRouter, ShardSkewStats, SpanIngestRouter,
};
use tokio::task::JoinHandle;
use tokio::time::{Instant, MissedTickBehavior};

const TICK: Duration = Duration::from_secs(1);

/// The ticks whose marks `ravel_ingest_buffer_bytes_peak_1m` covers.
const PEAK_TICKS: usize = 60;

/// A period of refusals has ended after this long with none.
const QUIET: Duration = Duration::from_secs(10);

/// The marks of the last [`PEAK_TICKS`] ticks, shared by the watch and the
/// `/metrics` handler.
#[derive(Debug, Default)]
pub struct BufferPeaks {
    taken: Mutex<VecDeque<u64>>,
}

impl BufferPeaks {
    fn lock(&self) -> MutexGuard<'_, VecDeque<u64>> {
        self.taken.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Takes the budget's mark and keeps it. The lock is held over both, so
    /// [`Self::peak_bytes`] never misses a mark that is taken and not kept yet.
    fn take(&self, budget: &IngestByteBudget) -> u64 {
        let mut taken = self.lock();
        let peak = budget.take_recent_peak();
        if taken.len() == PEAK_TICKS {
            taken.pop_front();
        }
        taken.push_back(peak);
        peak
    }

    /// The largest of the marks kept and of the one not taken yet.
    pub fn peak_bytes(&self, budget: &IngestByteBudget) -> u64 {
        let taken = self.lock();
        let untaken = budget.recent_peak_bytes();
        taken.iter().copied().fold(untaken, u64::max)
    }
}

/// What one tick reads of the budget.
#[derive(Debug, Clone, Copy)]
struct BufferReading {
    shed_total: u64,
    bytes: u64,
    /// The mark this tick took.
    peak_bytes: u64,
    limit_bytes: u64,
}

impl BufferReading {
    /// The refusals are read before the mark is taken, so the charges that
    /// filled the buffer for a refusal counted here are not in a later mark
    /// only.
    fn take(budget: &IngestByteBudget, peaks: &BufferPeaks) -> Self {
        let shed_total = budget.shed_total();
        BufferReading {
            shed_total,
            peak_bytes: peaks.take(budget),
            bytes: budget.in_flight_bytes(),
            limit_bytes: budget.ceiling().unwrap_or(0),
        }
    }
}

/// What one router holds that is in no commit record.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SignalReading {
    unwritten_rows: u64,
    open_flushes: OpenFlushes,
    oldest_unwritten_ms: u64,
}

impl SignalReading {
    fn new(unwritten_rows: u64, shards: Vec<(u32, ShardSkewStats)>, oldest_age_ns: u64) -> Self {
        let open = shards
            .into_iter()
            .map(|(shard, stats)| (shard, stats.flushes_queued))
            .filter(|(_, open)| *open > 0);
        SignalReading {
            unwritten_rows,
            open_flushes: OpenFlushes(open.collect()),
            oldest_unwritten_ms: oldest_age_ns / 1_000_000,
        }
    }
}

/// The shards with an open flush, written as `shard:flushes`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct OpenFlushes(Vec<(u32, u64)>);

impl fmt::Display for OpenFlushes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0.is_empty() {
            return f.write_str("none");
        }
        for (i, (shard, open)) in self.0.iter().enumerate() {
            let comma = if i == 0 { "" } else { "," };
            write!(f, "{comma}{shard}:{open}")?;
        }
        Ok(())
    }
}

/// One reading for each signal that has a router.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct SignalReadings {
    metrics: Option<SignalReading>,
    logs: Option<SignalReading>,
    spans: Option<SignalReading>,
}

/// The process's ingest routers, held weakly: graceful shutdown joins a
/// router's shard actors only when it holds the last strong clone.
pub struct Routers {
    metrics: Weak<IngestRouter>,
    logs: Weak<LogIngestRouter>,
    spans: Weak<SpanIngestRouter>,
}

impl Routers {
    pub fn new(
        metrics: Option<&Arc<IngestRouter>>,
        logs: Option<&Arc<LogIngestRouter>>,
        spans: Option<&Arc<SpanIngestRouter>>,
    ) -> Self {
        Routers {
            metrics: metrics.map(Arc::downgrade).unwrap_or_default(),
            logs: logs.map(Arc::downgrade).unwrap_or_default(),
            spans: spans.map(Arc::downgrade).unwrap_or_default(),
        }
    }

    fn read(&self) -> SignalReadings {
        SignalReadings {
            metrics: self.metrics.upgrade().map(|router| {
                SignalReading::new(
                    router.metrics().snapshot().acked_rows.unwritten,
                    router.metrics().shard_skew_by_shard(),
                    router.unwritten_oldest_age_ns(),
                )
            }),
            logs: self.logs.upgrade().map(|router| {
                SignalReading::new(
                    router.metrics().snapshot().acked_rows.unwritten,
                    router.metrics().shard_skew_by_shard(),
                    router.unwritten_oldest_age_ns(),
                )
            }),
            spans: self.spans.upgrade().map(|router| {
                SignalReading::new(
                    router.metrics().snapshot().acked_rows.unwritten,
                    router.metrics().shard_skew_by_shard(),
                    router.unwritten_oldest_age_ns(),
                )
            }),
        }
    }
}

/// Refusals less than [`QUIET`] apart, by the ticks that saw them.
#[derive(Debug, Clone, Copy)]
struct Period {
    refused: u64,
    first_seen: Duration,
    last_seen: Duration,
}

/// Turns the budget's count of refusals into the lines to write.
#[derive(Debug, Default)]
struct RefusalWatch {
    /// The count at the last tick.
    shed_total: u64,
    period: Option<Period>,
}

impl RefusalWatch {
    /// One tick, `at` after the watch started. `signals` is called only for a
    /// line that needs it, because it walks every shard of every router.
    fn tick(
        &mut self,
        at: Duration,
        buffer: BufferReading,
        signals: impl FnOnce() -> SignalReadings,
    ) -> TickLines {
        // A tick wakes a little after it is due and never before. Whole seconds
        // give the tick itself, so that ten ticks are always `QUIET`.
        let at = Duration::from_secs(at.as_secs());
        // A count that went back is no new refusal, and the next tick counts
        // from it.
        let refused = buffer.shed_total.saturating_sub(self.shed_total);
        self.shed_total = buffer.shed_total;

        let ended = self
            .period
            .take_if(|period| at.saturating_sub(period.last_seen) >= QUIET);
        let mut refusing = None;
        if refused > 0 {
            match &mut self.period {
                Some(period) => {
                    period.refused += refused;
                    period.last_seen = at;
                }
                None => {
                    self.period = Some(Period {
                        refused,
                        first_seen: at,
                        last_seen: at,
                    });
                    refusing = Some(Refusing {
                        refused,
                        buffer,
                        signals: signals(),
                    });
                }
            }
        }
        TickLines { ended, refusing }
    }
}

/// The start of a period.
#[derive(Debug)]
struct Refusing {
    /// Since the tick before.
    refused: u64,
    buffer: BufferReading,
    signals: SignalReadings,
}

/// What one tick has to say. Both when a refusal is seen [`QUIET`] after the
/// one before it: the period of that one ends and a new one starts.
#[derive(Debug)]
struct TickLines {
    ended: Option<Period>,
    refusing: Option<Refusing>,
}

impl TickLines {
    fn write(&self) {
        if let Some(period) = &self.ended {
            let duration = period.last_seen.saturating_sub(period.first_seen);
            tracing::info!(
                refused = period.refused,
                duration_ms = duration.as_millis() as u64,
                "ingest buffer refusals ended"
            );
        }
        if let Some(Refusing {
            refused,
            buffer,
            signals,
        }) = &self.refusing
        {
            let (metrics, logs, spans) = (&signals.metrics, &signals.logs, &signals.spans);
            let rows = |signal: &Option<SignalReading>| signal.as_ref().map(|s| s.unwritten_rows);
            let age = |signal: &Option<SignalReading>| {
                let signal = signal.as_ref();
                signal.map(|s| s.oldest_unwritten_ms)
            };
            tracing::warn!(
                refused,
                buffer_bytes = buffer.bytes,
                buffer_peak_bytes = buffer.peak_bytes,
                limit_bytes = buffer.limit_bytes,
                metrics_unwritten_rows = rows(metrics),
                metrics_open_flushes = metrics
                    .as_ref()
                    .map(|s| tracing::field::display(&s.open_flushes)),
                metrics_oldest_unwritten_ms = age(metrics),
                logs_unwritten_rows = rows(logs),
                logs_open_flushes = logs
                    .as_ref()
                    .map(|s| tracing::field::display(&s.open_flushes)),
                logs_oldest_unwritten_ms = age(logs),
                spans_unwritten_rows = rows(spans),
                spans_open_flushes = spans
                    .as_ref()
                    .map(|s| tracing::field::display(&s.open_flushes)),
                spans_oldest_unwritten_ms = age(spans),
                "ingest buffer refusing requests"
            );
        }
    }
}

/// Handle to the spawned watch. Dropping it leaves the watch running.
pub struct WatchTask(JoinHandle<()>);

impl WatchTask {
    /// Starts the one-second tick over `budget`, whose marks go to `peaks`.
    pub fn spawn(budget: Arc<IngestByteBudget>, peaks: Arc<BufferPeaks>, routers: Routers) -> Self {
        let started = Instant::now();
        WatchTask(tokio::spawn(async move {
            let mut ticker = tokio::time::interval_at(started + TICK, TICK);
            ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
            let mut refusals = RefusalWatch::default();
            loop {
                ticker.tick().await;
                let buffer = BufferReading::take(&budget, &peaks);
                refusals
                    .tick(started.elapsed(), buffer, || routers.read())
                    .write();
            }
        }))
    }

    /// Ends the watch and waits until its task is gone. A period that is open
    /// then gets no closing line.
    pub async fn stop(self) {
        self.0.abort();
        let _ = self.0.await;
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::io;

    use ravel_ingest::IngestByteBudgetLimit;
    use tracing_subscriber::fmt::MakeWriter;

    use super::*;
    use crate::config::Mode;
    use crate::metrics::scrape_test_support::sample_value;
    use crate::metrics::{IngestBufferBudgetSnapshot, render_ingest_buffer_budget_family};

    const LIMIT: u64 = 1_000;

    fn seconds(at: u64) -> Duration {
        Duration::from_secs(at)
    }

    fn budget() -> Arc<IngestByteBudget> {
        IngestByteBudget::shared(IngestByteBudgetLimit::Bounded(LIMIT))
    }

    /// E6r. A charge that came and went between two ticks is exported from
    /// before the first tick until the 61st after it.
    #[test]
    fn buffer_peak_1m_is_the_largest_of_sixty_ticks() {
        let (budget, peaks) = (budget(), BufferPeaks::default());
        let exported = || {
            let mut page = String::new();
            let snapshot = IngestBufferBudgetSnapshot::read(&budget, &peaks);
            render_ingest_buffer_budget_family(&mut page, Mode::Gateway, snapshot);
            let gauge = "ravel_ingest_buffer_bytes{mode=\"gateway\"}";
            let peak = "ravel_ingest_buffer_bytes_peak_1m{mode=\"gateway\"}";
            (sample_value(&page, gauge), sample_value(&page, peak))
        };
        assert_eq!(exported(), (0, 0));

        let _held = budget.try_charge(300).expect("under the ceiling");
        drop(budget.try_charge(600).expect("under the ceiling"));
        assert_eq!(exported(), (300, 900), "before the first tick");
        for tick in 1..=60 {
            let taken = BufferReading::take(&budget, &peaks).peak_bytes;
            assert_eq!(taken, if tick == 1 { 900 } else { 300 }, "tick {tick}");
            assert_eq!(exported(), (300, 900), "after tick {tick}");
        }
        BufferReading::take(&budget, &peaks);
        assert_eq!(exported(), (300, 300), "after tick 61");

        drop(budget.try_charge(500).expect("under the ceiling"));
        assert_eq!(exported(), (300, 800), "between two ticks");
    }

    #[derive(Clone, Default)]
    struct CapturedLog(Arc<Mutex<Vec<u8>>>);

    impl io::Write for CapturedLog {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().expect("log buffer").extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for CapturedLog {
        type Writer = CapturedLog;

        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    /// A watch over a real budget, driven by hand.
    struct Rig {
        budget: Arc<IngestByteBudget>,
        peaks: BufferPeaks,
        watch: RefusalWatch,
    }

    impl Rig {
        fn new() -> Self {
            Rig {
                budget: budget(),
                peaks: BufferPeaks::default(),
                watch: RefusalWatch::default(),
            }
        }

        fn refuse(&self, times: u64) {
            for _ in 0..times {
                assert!(self.budget.try_charge(LIMIT + 1).is_err());
            }
        }

        /// The lines the tick at `at` seconds writes.
        fn tick(&mut self, at: u64) -> Vec<String> {
            let log = CapturedLog::default();
            let subscriber = tracing_subscriber::fmt()
                .with_writer(log.clone())
                .with_ansi(false)
                .with_target(false)
                .without_time()
                .finish();
            let buffer = BufferReading::take(&self.budget, &self.peaks);
            tracing::subscriber::with_default(subscriber, || {
                self.watch.tick(seconds(at), buffer, readings).write();
            });
            let bytes = log.0.lock().expect("log buffer").clone();
            let text = String::from_utf8(bytes).expect("utf-8");
            text.lines().map(|line| line.trim().to_string()).collect()
        }

        /// [`Self::tick`] for every second of `range`, with its second.
        fn ticks(&mut self, range: std::ops::RangeInclusive<u64>) -> Vec<(u64, String)> {
            range
                .flat_map(|at| self.tick(at).into_iter().map(move |line| (at, line)))
                .collect()
        }
    }

    /// Nine values that no two signals share. Shard 2 of the logs router has
    /// nine open flushes, and its shard 3 none.
    fn readings() -> SignalReadings {
        let reading = |rows, shards: &[(u32, u64)], age_ms: u64| {
            let shards = shards.iter().map(|&(shard, flushes_queued)| {
                let stats = ShardSkewStats {
                    flushes_queued,
                    ..ShardSkewStats::default()
                };
                (shard, stats)
            });
            Some(SignalReading::new(
                rows,
                shards.collect(),
                age_ms * 1_000_000,
            ))
        };
        SignalReadings {
            metrics: reading(11, &[(0, 1)], 210),
            logs: reading(4_400, &[(0, 1), (2, 9), (3, 0)], 8_238),
            spans: reading(33, &[], 40),
        }
    }

    fn warn(refused: u64, buffer: u64, peak: u64) -> String {
        format!(
            "WARN ingest buffer refusing requests refused={refused} buffer_bytes={buffer} \
             buffer_peak_bytes={peak} limit_bytes=1000 metrics_unwritten_rows=11 \
             metrics_open_flushes=0:1 metrics_oldest_unwritten_ms=210 logs_unwritten_rows=4400 \
             logs_open_flushes=0:1,2:9 logs_oldest_unwritten_ms=8238 spans_unwritten_rows=33 \
             spans_open_flushes=none spans_oldest_unwritten_ms=40"
        )
    }

    fn info(refused: u64, duration_ms: u64) -> String {
        format!("INFO ingest buffer refusals ended refused={refused} duration_ms={duration_ms}")
    }

    /// E7. 50 refusals seen by the ticks at 1, 2 and 3 s write one line at the
    /// first and one 10 s after the last; a later refusal writes a second pair.
    #[test]
    fn refusals_write_one_warn_and_one_info() {
        let mut rig = Rig::new();
        let _held = rig.budget.try_charge(900).expect("under the ceiling");
        drop(rig.budget.try_charge(100).expect("at the ceiling"));

        let mut lines = Vec::new();
        for (at, refused) in [(1, 17), (2, 17), (3, 16)] {
            rig.refuse(refused);
            lines.extend(rig.ticks(at..=at));
        }
        assert_eq!(rig.budget.shed_total(), 50);
        assert_eq!(lines, [(1, warn(17, 900, 1_000))]);
        assert_eq!(rig.ticks(4..=12), [], "9 s after the last refusal");
        assert_eq!(rig.ticks(13..=29), [(13, info(50, 2_000))]);

        rig.refuse(4);
        let second = [(30, warn(4, 900, 900)), (40, info(4, 0))];
        assert_eq!(rig.ticks(30..=60), second);
    }

    #[test]
    fn no_refusal_writes_no_line() {
        let mut rig = Rig::new();
        let _held = rig.budget.try_charge(LIMIT).expect("at the ceiling");
        assert_eq!(rig.ticks(1..=100), []);
    }

    #[test]
    fn refusals_nine_seconds_apart_are_one_period_and_ten_are_two() {
        let mut rig = Rig::new();
        rig.refuse(1);
        assert_eq!(rig.ticks(1..=9), [(1, warn(1, 0, 0))]);
        rig.refuse(2);
        assert_eq!(rig.ticks(10..=19), [], "9 s after the first");
        assert_eq!(rig.ticks(20..=20), [(20, info(3, 9_000))]);

        rig.refuse(1);
        assert_eq!(rig.ticks(21..=30), [(21, warn(1, 0, 0))]);
        rig.refuse(1);
        let both = [(31, info(1, 0)), (31, warn(1, 0, 0))];
        assert_eq!(rig.ticks(31..=40), both, "10 s after the one before");
        assert_eq!(rig.ticks(41..=60), [(41, info(1, 0))]);
    }

    /// A tick that comes late, as after a stall of the runtime, ends the period
    /// it is late for.
    #[test]
    fn a_late_tick_ends_the_period() {
        let mut rig = Rig::new();
        rig.refuse(3);
        assert_eq!(rig.ticks(1..=1), [(1, warn(3, 0, 0))]);
        assert_eq!(rig.ticks(75..=90), [(75, info(3, 0))]);
    }

    /// The tick that sees the refusal wakes 2 ms late and the tenth after it
    /// 1 ms late, which is 9.999 s apart.
    #[test]
    fn ten_ticks_end_the_period_when_their_wake_ups_are_uneven() {
        let mut watch = RefusalWatch::default();
        let mut tick = |at_ms, shed_total| {
            let buffer = BufferReading {
                shed_total,
                bytes: 0,
                peak_bytes: 0,
                limit_bytes: LIMIT,
            };
            let lines = watch.tick(Duration::from_millis(at_ms), buffer, readings);
            lines.ended.map(|period| period.refused)
        };
        assert_eq!(tick(3_002, 1), None);
        assert_eq!(tick(12_900, 1), None, "nine ticks");
        assert_eq!(tick(13_001, 1), Some(1), "ten ticks");
    }

    #[test]
    fn a_count_that_went_back_is_no_new_refusal() {
        let mut watch = RefusalWatch::default();
        let mut tick = |at, shed_total| {
            let buffer = BufferReading {
                shed_total,
                bytes: 0,
                peak_bytes: 0,
                limit_bytes: LIMIT,
            };
            let lines = watch.tick(seconds(at), buffer, readings);
            (
                lines.refusing.map(|line| line.refused),
                lines.ended.map(|period| period.refused),
            )
        };
        assert_eq!(tick(1, 5), (Some(5), None));
        assert_eq!(tick(2, 3), (None, None));
        assert_eq!(tick(11, 3), (None, Some(5)), "10 s after the tick at 1 s");
        assert_eq!(tick(12, 4), (Some(1), None), "counted from 3");
    }

    /// The spawned task ticks each second of tokio's clock, and lets go of
    /// what it held when it is stopped.
    #[tokio::test(start_paused = true)]
    async fn the_task_ticks_each_second_until_it_is_stopped() {
        let (budget, peaks) = (budget(), Arc::new(BufferPeaks::default()));
        drop(budget.try_charge(700).expect("under the ceiling"));
        let routers = Routers::new(None, None, None);
        let task = WatchTask::spawn(budget.clone(), peaks.clone(), routers);

        let half = Duration::from_millis(500);
        tokio::time::sleep(seconds(60) + half).await;
        assert_eq!(peaks.lock().len(), 60);
        assert_eq!(peaks.peak_bytes(&budget), 700);
        tokio::time::sleep(seconds(1)).await;
        assert_eq!(peaks.peak_bytes(&budget), 0);

        // A stall from 61.5 s to 67 s: the six ticks due in it are one.
        drop(budget.try_charge(200).expect("under the ceiling"));
        tokio::time::advance(seconds(5) + half).await;
        tokio::time::sleep(half).await;
        let kept: Vec<u64> = peaks.lock().iter().rev().take(2).copied().collect();
        assert_eq!(kept, [200, 0], "missed ticks are not caught up");

        task.stop().await;
        assert_eq!(
            (Arc::strong_count(&budget), Arc::strong_count(&peaks)),
            (1, 1)
        );
    }
}
