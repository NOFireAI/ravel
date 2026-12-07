//! Feature-gated per-stage timing seam for the logs ingest pipeline (ADR-0104
//! decision 1). Compiled only under the `stage-timing` cargo feature, which is
//! off by default, so the shipping actor is byte-for-byte what it is today and
//! the `clock.rs` prohibition on reading time outside the injected `Clock` is
//! not weakened for any build that ships.
//!
//! Stage boundaries read `Instant::now()`, never the injected [`crate::Clock`].
//! ADR-0104 decision 1 rejects the `Clock` explicitly: `Clock::now_ns()` is
//! wall-clock, so a clock step could make a stage duration negative or jumped;
//! and a deterministic test clock returns pinned values, so every stage
//! duration measured through it would be zero under exactly the tests that
//! verify the instrumentation. `Instant` is monotonic and independent of the
//! injected clock, so a pinned test clock does not zero these measurements.
//! This crate's own unit tests may swap `Instant::now()` at the encode and
//! declared-statistics fold boundaries for a monotonic clock they advance
//! (`LogStageTimings::set_test_clock`, compiled only under `cfg(test)`), so
//! the split between those two stages can be pinned exactly.
//!
//! The accumulated values are read ONLY by the bench reporter (next wave). No
//! control-flow, flush trigger, flush identity, or backpressure choice reads a
//! stage timing. That property is what keeps ADR-0104's `clock.rs` exception
//! sound; if it ever breaks, the exception stops being defensible.
//!
//! The stages here are verified against `log_router.rs` / `log_shard.rs` and
//! the RLOG flush, not transplanted from the metrics pipeline: merge and encode
//! are `RlogWriter` code in this pipeline, not `SegmentWriter`.

#[cfg(feature = "stage-timing")]
mod imp {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{Duration, Instant};

    /// A wired stage of the logs ingest pipeline (ADR-0104 decision 2, logs
    /// row, and its declared-statistics fold amendment for
    /// [`LogStage::DeclaredStatFold`]). Ordering here fixes the natural
    /// pipeline order used by [`LogStageSnapshot`]'s `BTreeMap`.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
    pub enum LogStage {
        /// Router-side admission gate: the ADR-0069 process-wide ingest byte
        /// budget charge in [`crate::LogIngestRouter::write`]
        /// (`est_record_bytes` + `IngestByteBudget::try_charge`).
        ///
        /// This is NOT the per-tenant [`crate::AdmissionController`] (ADR-0089):
        /// that controller runs in the server, upstream of this router, and the
        /// bulk-load path bypasses it by construction (surfaced to operators as
        /// `ADMISSION_BYPASS_WARNING`). It is never invoked inside `write`, so
        /// no `AdmissionController` cost is folded into this figure for either
        /// OTLP ingest or `load --parquet`. The number is the router's own
        /// byte-budget admission only, which runs for both paths.
        Admit,
        /// Router generation resolution + shard grouping + dispatch: the
        /// `active_set` re-read, the `shard_for_log` grouping, and the
        /// per-shard channel sends in [`crate::LogIngestRouter::write`]. It does
        /// not include the strict-mode ack wait, which is downstream durability,
        /// not routing.
        Route,
        /// Shard-actor buffer append: `LogTenantBuf::merge` in the log shard
        /// actor's write handler. The log analogue of the metrics merge, but a
        /// plain append here (the stream-identity collision check is deferred to
        /// `RlogWriter::finish`), so it is genuinely different code.
        Merge,
        /// The declared-statistics fold, `declared_stat_fold` (ADR-0873 wave
        /// 5a, issue #4957; ADR-0104, declared-statistics fold amendment):
        /// `DeclaredStatAccum::observe_batch` over each columnar batch the
        /// flush pushes into its `RlogWriter`, one sample per batch folded,
        /// logs pipeline only. It records only for a flush whose tenant
        /// declares an `I64` or `BOOL` typed attribute column; any other
        /// flush records nothing here.
        ///
        /// Each fold runs inside the [`LogStage::Encode`] window, just before
        /// its batch's push, but it is a slice cut out of the `encode` window,
        /// not nested in it like [`LogStage::Bloom`]: `Encode`'s figure is the
        /// window minus every fold interval, so a tenant's typed attribute
        /// columns do not grow the serialization figure, and this stage and
        /// `Encode` sum without double-counting. Recorded with `Encode`, so
        /// only for a flush whose encode completed.
        DeclaredStatFold,
        /// Flush-task RLOG serialization: the `RlogWriter::push` loop plus
        /// `finish_with_stats` in the spawned flush. `RlogWriter`, not
        /// `SegmentWriter`; it excludes the object-store PUT, which decision 5
        /// measures separately, and it excludes the
        /// [`LogStage::DeclaredStatFold`] intervals inside its window.
        ///
        /// [`LogStage::Bloom`] construction happens inside this window: it is
        /// a nested sub-phase, not a slice cut out of it, so `Encode`'s total
        /// is unchanged by `Bloom` existing. Summing every [`LogStage`]
        /// variant's `total_ns` double-counts bloom time for exactly that
        /// reason.
        Encode,
        /// Per-block bloom construction inside the RLOG block-write loop
        /// (issue #1516): each block's `BloomBuilder::new`-through-`finish`
        /// window in `ravel_logseg::RlogWriter`'s `build_object` /
        /// `build_object_columnar`, one sample per block. It covers the bloom
        /// build only, excluding `write_block` / `write_block_columnar`
        /// (block assembly), POSTINGS term accumulation, and everything else
        /// those functions do: the figure excludes POSTINGS term
        /// accumulation, so an indexed tenant is not charged for it here.
        ///
        /// `build_object` (row path, driven by `LogIngestRouter::write` and
        /// so by OTLP ingest) inserts every row's string column once per
        /// row. `build_object_columnar` (driven by `write_columnar`, and so
        /// by `ravel-cli load --parquet`) tokenizes a dict-encoded string
        /// column once per distinct value in the block instead. Both set the
        /// same bloom bits, but at different insert cost, so a `bloom`
        /// figure from one path is not comparable to one from the other
        /// whenever a string column dict-encodes.
        ///
        /// This window is INSIDE [`LogStage::Encode`], not subtracted from
        /// it: `Encode` still times the whole `RlogWriter::push` +
        /// `finish_with_stats` call, bloom construction included. `Bloom` is
        /// reported anyway, nested, because a profile (#1511) found bloom
        /// construction is 61% of `Encode` and the only way to see that
        /// number before this stage existed was hand-instrumenting two crates
        /// and reverting the patch afterward.
        Bloom,
    }

    impl LogStage {
        /// Stable lowercase name for reporting.
        pub fn name(self) -> &'static str {
            match self {
                LogStage::Admit => "admit",
                LogStage::Route => "route",
                LogStage::Merge => "merge",
                LogStage::DeclaredStatFold => "declared_stat_fold",
                LogStage::Encode => "encode",
                LogStage::Bloom => "bloom",
            }
        }
    }

    /// Accumulated samples and nanoseconds for one stage.
    #[derive(Debug, Default)]
    struct StageCell {
        samples: AtomicU64,
        total_ns: AtomicU64,
    }

    /// A read-only view of one stage's accumulated totals at snapshot time.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct StageTotals {
        /// How many times the stage recorded a duration.
        pub samples: u64,
        /// Sum of every recorded duration, in nanoseconds.
        pub total_ns: u64,
    }

    /// A test's replacement for `Instant::now()` at the [`EncodeTimer`]
    /// boundaries.
    #[cfg(test)]
    struct TestStageClock(Arc<dyn Fn() -> Instant + Send + Sync>);

    #[cfg(test)]
    impl std::fmt::Debug for TestStageClock {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("TestStageClock")
        }
    }

    /// Times one flush's encode window and the declared-statistics fold
    /// intervals inside it. [`Self::finish`] cuts every fold interval out of
    /// the window, so the fold lands under [`LogStage::DeclaredStatFold`] and
    /// not under [`LogStage::Encode`].
    pub(crate) struct EncodeTimer {
        timings: Arc<LogStageTimings>,
        start: Instant,
        fold: Duration,
        fold_samples: u64,
    }

    impl EncodeTimer {
        /// Opens the encode window now.
        pub(crate) fn start(timings: Arc<LogStageTimings>) -> Self {
            let start = timings.now();
            Self {
                timings,
                start,
                fold: Duration::ZERO,
                fold_samples: 0,
            }
        }

        /// Runs one batch's fold and times it as one fold sample.
        pub(crate) fn fold<R>(&mut self, fold: impl FnOnce() -> R) -> R {
            let fold_start = self.timings.now();
            let out = fold();
            let fold_end = self.timings.now();
            self.fold += fold_end.saturating_duration_since(fold_start);
            self.fold_samples += 1;
            out
        }

        /// Closes the encode window now.
        pub(crate) fn finish(self) -> EncodeSplit {
            let window = self.timings.now().saturating_duration_since(self.start);
            EncodeSplit {
                encode: window.saturating_sub(self.fold),
                fold: self.fold,
                fold_samples: self.fold_samples,
            }
        }
    }

    /// One flush's encode window split into its two disjoint parts.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) struct EncodeSplit {
        /// The encode window minus every fold interval in it.
        pub(crate) encode: Duration,
        /// The sum of the fold intervals.
        pub(crate) fold: Duration,
        /// How many batches the fold observed.
        pub(crate) fold_samples: u64,
    }

    /// Per-stage nanosecond accumulator for the logs pipeline, shared by `Arc`
    /// from [`crate::LogIngestRouter`] to every log shard actor and flush task.
    /// Every method is lock-free; the atomics use `Relaxed` because the only
    /// cross-task read (a caller taking a [`Self::snapshot`] after a write's ack
    /// resolves) is ordered by the oneshot ack channel, not by these atomics.
    #[derive(Debug, Default)]
    pub struct LogStageTimings {
        admit: StageCell,
        route: StageCell,
        merge: StageCell,
        declared_stat_fold: StageCell,
        encode: StageCell,
        bloom: StageCell,
        /// Replaces `Instant::now()` at the [`EncodeTimer`] boundaries, so a
        /// test can pin the encode and fold figures exactly.
        #[cfg(test)]
        test_clock: std::sync::OnceLock<TestStageClock>,
    }

    impl LogStageTimings {
        pub fn new() -> Self {
            Self::default()
        }

        fn cell(&self, stage: LogStage) -> &StageCell {
            match stage {
                LogStage::Admit => &self.admit,
                LogStage::Route => &self.route,
                LogStage::Merge => &self.merge,
                LogStage::DeclaredStatFold => &self.declared_stat_fold,
                LogStage::Encode => &self.encode,
                LogStage::Bloom => &self.bloom,
            }
        }

        /// Adds one sample of `dur` to `stage`. Called at stage boundaries with a
        /// duration measured by [`std::time::Instant`].
        pub fn record(&self, stage: LogStage, dur: Duration) {
            let cell = self.cell(stage);
            cell.samples.fetch_add(1, Ordering::Relaxed);
            let ns = u64::try_from(dur.as_nanos()).unwrap_or(u64::MAX);
            cell.total_ns.fetch_add(ns, Ordering::Relaxed);
        }

        /// Adds `samples` samples summing to `total` to `stage` in one fold, for
        /// a caller that already accumulated a count and a sum (for example,
        /// `WriteStats::bloom_blocks` and `bloom_total_ns`) rather than one
        /// [`std::time::Instant`] pair per sample. A no-op when `samples` is 0.
        pub fn record_n(&self, stage: LogStage, samples: u64, total: Duration) {
            if samples == 0 {
                return;
            }
            let cell = self.cell(stage);
            cell.samples.fetch_add(samples, Ordering::Relaxed);
            let ns = u64::try_from(total.as_nanos()).unwrap_or(u64::MAX);
            cell.total_ns.fetch_add(ns, Ordering::Relaxed);
        }

        /// Records one flush's [`EncodeSplit`]: one [`LogStage::Encode`]
        /// sample of the encode window with the fold intervals cut out, and
        /// the fold's batches and total under [`LogStage::DeclaredStatFold`]
        /// (nothing there when the flush folded no batch).
        pub(crate) fn record_encode(&self, split: EncodeSplit) {
            self.record(LogStage::Encode, split.encode);
            self.record_n(LogStage::DeclaredStatFold, split.fold_samples, split.fold);
        }

        /// The time at an [`EncodeTimer`] boundary: `Instant::now()`, or the
        /// test clock when a test installed one.
        fn now(&self) -> Instant {
            #[cfg(test)]
            if let Some(clock) = self.test_clock.get() {
                return (clock.0)();
            }
            Instant::now()
        }

        /// Installs `clock` in place of `Instant::now()` at every
        /// [`EncodeTimer`] boundary. The first installation wins.
        #[cfg(test)]
        pub(crate) fn set_test_clock(&self, clock: Arc<dyn Fn() -> Instant + Send + Sync>) {
            let _ = self.test_clock.set(TestStageClock(clock));
        }

        /// A point-in-time view holding one entry per stage that recorded at
        /// least one sample. A stage that was never wired (or never reached) is
        /// absent, not present-with-zero: that is what lets a caller assert the
        /// wired stage set exactly rather than only that the map is non-empty.
        pub fn snapshot(&self) -> LogStageSnapshot {
            let mut entries = BTreeMap::new();
            for stage in [
                LogStage::Admit,
                LogStage::Route,
                LogStage::Merge,
                LogStage::DeclaredStatFold,
                LogStage::Encode,
                LogStage::Bloom,
            ] {
                let cell = self.cell(stage);
                let samples = cell.samples.load(Ordering::Relaxed);
                if samples > 0 {
                    entries.insert(
                        stage,
                        StageTotals {
                            samples,
                            total_ns: cell.total_ns.load(Ordering::Relaxed),
                        },
                    );
                }
            }
            LogStageSnapshot { entries }
        }
    }

    /// An immutable snapshot of the per-stage totals, for the bench reporter.
    #[derive(Debug, Clone, Default)]
    pub struct LogStageSnapshot {
        entries: BTreeMap<LogStage, StageTotals>,
    }

    impl LogStageSnapshot {
        /// Every stage that recorded at least one sample, in pipeline order.
        pub fn stages(&self) -> impl Iterator<Item = LogStage> + '_ {
            self.entries.keys().copied()
        }

        /// Totals for `stage`, or `None` if it recorded nothing.
        pub fn get(&self, stage: LogStage) -> Option<StageTotals> {
            self.entries.get(&stage).copied()
        }

        /// Accumulated nanoseconds for `stage`, or `None` if it recorded
        /// nothing.
        pub fn total_ns(&self, stage: LogStage) -> Option<u64> {
            self.entries.get(&stage).map(|t| t.total_ns)
        }

        pub fn len(&self) -> usize {
            self.entries.len()
        }

        pub fn is_empty(&self) -> bool {
            self.entries.is_empty()
        }
    }

    /// A wired stage of the metrics ingest pipeline (ADR-0104 decision 2,
    /// metrics row). The four stages match the logs pipeline's by name, but each
    /// is verified against the metrics code (`router.rs` / `shard.rs` /
    /// `SegmentWriter`), not transplanted from [`LogStage`]: `merge` and `encode`
    /// are `SegmentWriter` code here, not `RlogWriter`, and the router's
    /// admission and routing steps differ from the log router's. Ordering fixes
    /// the natural pipeline order used by [`MetricStageSnapshot`]'s `BTreeMap`.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
    pub enum MetricStage {
        /// Router-side admission gate: the ADR-0069 process-wide ingest byte
        /// budget charge in [`crate::IngestRouter`]'s write path
        /// (`est_charge_bytes` fold over the request's points and exemplars, then
        /// `IngestByteBudget::try_charge`). On a budget shed the `?` returns
        /// before the `record` call, so a shed request contributes no admit
        /// sample: the stage measures the cost of admissions that succeeded.
        ///
        /// This is NOT the per-tenant [`crate::AdmissionController`] (ADR-0089):
        /// that controller runs in the server, upstream of this router, and is
        /// never invoked in the router's write path. The number is the router's
        /// own byte-budget admission only.
        Admit,
        /// Router generation resolution + shard grouping + dispatch: the
        /// `active_set` resolution, the `shard_for` grouping of points and
        /// exemplars, and the per-shard channel sends in [`crate::IngestRouter`]'s
        /// write path. It excludes the strict-mode ack wait, which is downstream
        /// durability (merge/encode/PUT happen in the shard), not routing.
        Route,
        /// Shard-actor buffer append: `TenantBuf::merge` in the metrics shard
        /// actor's write handler, the metrics analogue of the logs merge. A
        /// series-id collision (ADR-0005) rejects the batch before mutating the
        /// buffer, so a rejected batch records no merge sample; the exemplar
        /// absorb that follows is excluded, exactly as the logs merge times only
        /// the record append.
        Merge,
        /// Flush-task RSEG serialization: the `SeriesInputV3` build plus
        /// `SegmentWriter::write_histograms_with_exemplars` in the spawned flush.
        /// `SegmentWriter`, not `RlogWriter`; it excludes the flush-scoped
        /// exemplar admission and the object-store PUT (decision 5 measures the
        /// PUT separately).
        Encode,
    }

    impl MetricStage {
        /// Stable lowercase name for reporting.
        pub fn name(self) -> &'static str {
            match self {
                MetricStage::Admit => "admit",
                MetricStage::Route => "route",
                MetricStage::Merge => "merge",
                MetricStage::Encode => "encode",
            }
        }
    }

    /// Per-stage nanosecond accumulator for the metrics pipeline, shared by `Arc`
    /// from [`crate::IngestRouter`] to every metrics shard actor and flush task.
    /// The per-pipeline twin of [`LogStageTimings`] (ADR-0104 decision 2 keeps a
    /// separate table per pipeline). Every method is lock-free; the atomics use
    /// `Relaxed` because the only cross-task read (a caller taking a
    /// [`Self::snapshot`] after a write's ack resolves) is ordered by the oneshot
    /// ack channel, not by these atomics.
    #[derive(Debug, Default)]
    pub struct MetricStageTimings {
        admit: StageCell,
        route: StageCell,
        merge: StageCell,
        encode: StageCell,
    }

    impl MetricStageTimings {
        pub fn new() -> Self {
            Self::default()
        }

        fn cell(&self, stage: MetricStage) -> &StageCell {
            match stage {
                MetricStage::Admit => &self.admit,
                MetricStage::Route => &self.route,
                MetricStage::Merge => &self.merge,
                MetricStage::Encode => &self.encode,
            }
        }

        /// Adds one sample of `dur` to `stage`. Called at stage boundaries with a
        /// duration measured by [`std::time::Instant`].
        pub fn record(&self, stage: MetricStage, dur: Duration) {
            let cell = self.cell(stage);
            cell.samples.fetch_add(1, Ordering::Relaxed);
            let ns = u64::try_from(dur.as_nanos()).unwrap_or(u64::MAX);
            cell.total_ns.fetch_add(ns, Ordering::Relaxed);
        }

        /// A point-in-time view holding one entry per stage that recorded at
        /// least one sample. A stage that was never wired (or never reached) is
        /// absent, not present-with-zero: that is what lets a caller assert the
        /// wired stage set exactly rather than only that the map is non-empty.
        pub fn snapshot(&self) -> MetricStageSnapshot {
            let mut entries = BTreeMap::new();
            for stage in [
                MetricStage::Admit,
                MetricStage::Route,
                MetricStage::Merge,
                MetricStage::Encode,
            ] {
                let cell = self.cell(stage);
                let samples = cell.samples.load(Ordering::Relaxed);
                if samples > 0 {
                    entries.insert(
                        stage,
                        StageTotals {
                            samples,
                            total_ns: cell.total_ns.load(Ordering::Relaxed),
                        },
                    );
                }
            }
            MetricStageSnapshot { entries }
        }
    }

    /// An immutable snapshot of the metrics per-stage totals, for the bench
    /// reporter. The per-pipeline twin of [`LogStageSnapshot`].
    #[derive(Debug, Clone, Default)]
    pub struct MetricStageSnapshot {
        entries: BTreeMap<MetricStage, StageTotals>,
    }

    impl MetricStageSnapshot {
        /// Every stage that recorded at least one sample, in pipeline order.
        pub fn stages(&self) -> impl Iterator<Item = MetricStage> + '_ {
            self.entries.keys().copied()
        }

        /// Totals for `stage`, or `None` if it recorded nothing.
        pub fn get(&self, stage: MetricStage) -> Option<StageTotals> {
            self.entries.get(&stage).copied()
        }

        /// Accumulated nanoseconds for `stage`, or `None` if it recorded
        /// nothing.
        pub fn total_ns(&self, stage: MetricStage) -> Option<u64> {
            self.entries.get(&stage).map(|t| t.total_ns)
        }

        pub fn len(&self) -> usize {
            self.entries.len()
        }

        pub fn is_empty(&self) -> bool {
            self.entries.is_empty()
        }
    }
}

#[cfg(feature = "stage-timing")]
pub(crate) use imp::{EncodeSplit, EncodeTimer};
#[cfg(feature = "stage-timing")]
pub use imp::{
    LogStage, LogStageSnapshot, LogStageTimings, MetricStage, MetricStageSnapshot,
    MetricStageTimings, StageTotals,
};

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use ravel_logseg::stream_attrs_bytes;
    use ravel_object_store::ObjectStoreBackend;
    use ravel_object_store::memory::MemoryStore;
    use ravel_otlp::logs_normalize::NormalizedLogRecord;
    use ravel_types::TenantId;
    use ravel_types::logstream::{AttrValue, log_stream_id};

    use crate::clock::SystemClock;
    use crate::config::IngestConfig;
    use crate::log_router::LogIngestRouter;
    use crate::router::WriteMode;

    /// Flushes on the first record (`target_bytes: 1`) and never on age, so a
    /// single strict write drives one complete flush inline and the strict ack
    /// only resolves once the commit publishes (after encode).
    fn flush_on_first() -> IngestConfig {
        IngestConfig {
            shard_count: 1,
            target_bytes: 1,
            max_flush_delay: Duration::from_secs(3600),
            flush_tick: Duration::from_millis(10),
            put_retry_base_delay: Duration::from_millis(1),
            put_retry_max_delay: Duration::from_millis(5),
            ..IngestConfig::default()
        }
    }

    /// A consistently-built record: `stream_id` and `stream_attrs` derived from
    /// the same inputs, so `RlogWriter::finish`'s collision check passes.
    fn norm_record(service: &str, ts_ns: i64, body: &str) -> NormalizedLogRecord {
        let res: Vec<(String, AttrValue)> = vec![(
            "service.name".to_string(),
            AttrValue::Str(service.to_string()),
        )];
        let scope_attrs: Vec<(String, AttrValue)> = Vec::new();
        let stream_id = log_stream_id(&res, "scope", "", &scope_attrs);
        let stream_attrs = stream_attrs_bytes(&res, "scope", "", &scope_attrs);
        NormalizedLogRecord {
            stream_id,
            stream_attrs: stream_attrs.into(),
            ts_ns,
            observed_ts_ns: ts_ns,
            severity_num: 9,
            severity_text: "INFO".to_string(),
            body: body.to_string(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: Vec::new(),
        }
    }

    fn test_router(store: Arc<dyn ObjectStoreBackend>) -> LogIngestRouter {
        LogIngestRouter::new(
            flush_on_first(),
            store,
            Arc::new(SystemClock),
            Arc::new(crate::pending_ack::PendingAckBudget::new(0)),
        )
    }

    /// Drives a real logs write through the router to a flush and asserts the
    /// wired stage set is EXACTLY {admit, route, merge, encode, bloom} -- no
    /// missing stage, no extra one -- and every stage recorded a nonzero
    /// duration.
    ///
    /// The set is pinned exactly on purpose: a "the map is non-empty" assertion
    /// would still pass with several of the five stages silently unwired,
    /// which is the failure this test exists to catch (ADR-0104 decision 2
    /// wires the original four logs stages; issue #1516 adds `bloom` as a
    /// fifth, nested inside `encode`).
    #[cfg(feature = "stage-timing")]
    #[tokio::test]
    async fn logs_pipeline_records_every_wired_stage() {
        use super::LogStage;

        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let router = test_router(Arc::clone(&store));
        let timings = router.stage_timings();

        // A strict write blocks until the commit publishes, so on return every
        // wired stage -- admit/route on the router, merge/encode in the shard --
        // has already recorded.
        let receipt = router
            .write(
                TenantId::new("acme"),
                vec![
                    norm_record("api", 1_000, "first"),
                    norm_record("api", 2_000, "second"),
                ],
                WriteMode::Strict,
                Duration::from_secs(30),
            )
            .await
            .expect("a strict logs write commits");
        assert_eq!(receipt.tokens.len(), 1, "one shard, one flushed object");

        let snap = timings.snapshot();

        // The stage set is EXACTLY the wired set. Both directions: every wired
        // stage present, and nothing else.
        let wired = [
            LogStage::Admit,
            LogStage::Route,
            LogStage::Merge,
            LogStage::Encode,
            LogStage::Bloom,
        ];
        let recorded: Vec<LogStage> = snap.stages().collect();
        assert_eq!(
            recorded,
            wired.to_vec(),
            "recorded stage set must be exactly the five wired logs stages, got {:?}",
            recorded.iter().map(|s| s.name()).collect::<Vec<_>>(),
        );

        // Every wired stage has a NONZERO duration.
        for stage in wired {
            let ns = snap
                .total_ns(stage)
                .unwrap_or_else(|| panic!("stage {} is unwired: no sample recorded", stage.name()));
            assert!(
                ns > 0,
                "stage {} recorded a zero duration; it is not measuring real work",
                stage.name()
            );
        }

        router.shutdown().await;
    }

    /// A clock the test moves by hand: `now()` is a fixed base plus the
    /// nanoseconds the test has added.
    #[cfg(feature = "stage-timing")]
    struct ManualClock {
        base: std::time::Instant,
        offset_ns: std::sync::atomic::AtomicU64,
    }

    #[cfg(feature = "stage-timing")]
    impl ManualClock {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                base: std::time::Instant::now(),
                offset_ns: std::sync::atomic::AtomicU64::new(0),
            })
        }

        fn advance(&self, ns: u64) {
            self.offset_ns
                .fetch_add(ns, std::sync::atomic::Ordering::Relaxed);
        }

        fn now(&self) -> std::time::Instant {
            self.base
                + Duration::from_nanos(self.offset_ns.load(std::sync::atomic::Ordering::Relaxed))
        }
    }

    /// Time spent inside a fold lands under the fold and is cut out of the
    /// encode window: 300 ns of encode work around two folds of 700 ns and
    /// 50 ns split into exactly 330 ns of encode and 750 ns of fold over two
    /// samples, not 1,080 ns of encode.
    #[cfg(feature = "stage-timing")]
    #[test]
    fn encode_timer_cuts_fold_intervals_out_of_the_encode_window() {
        use super::{EncodeSplit, EncodeTimer, LogStage, LogStageTimings};

        let clock = ManualClock::new();
        let timings = Arc::new(LogStageTimings::new());
        let read = Arc::clone(&clock);
        timings.set_test_clock(Arc::new(move || read.now()));

        let mut timer = EncodeTimer::start(Arc::clone(&timings));
        clock.advance(100);
        let folded = timer.fold(|| {
            clock.advance(700);
            "first batch"
        });
        assert_eq!(folded, "first batch", "fold returns the closure's value");
        clock.advance(200);
        timer.fold(|| clock.advance(50));
        clock.advance(30);
        let split = timer.finish();
        assert_eq!(
            split,
            EncodeSplit {
                encode: Duration::from_nanos(330),
                fold: Duration::from_nanos(750),
                fold_samples: 2,
            }
        );

        timings.record_encode(split);
        let snap = timings.snapshot();
        assert_eq!(
            snap.stages().collect::<Vec<_>>(),
            vec![LogStage::DeclaredStatFold, LogStage::Encode]
        );
        let fold = snap.get(LogStage::DeclaredStatFold).expect("fold");
        assert_eq!((fold.samples, fold.total_ns), (2, 750));
        let encode = snap.get(LogStage::Encode).expect("encode");
        assert_eq!((encode.samples, encode.total_ns), (1, 330));
    }

    /// One strict flush of the same two rows for a tenant that declares `n` as
    /// an `I64` typed attribute column and for one that declares nothing. The
    /// stage clock advances 1,000 ns on every read, and the encode window
    /// reads it once at each end and once on each side of every fold, so the
    /// figures are exact: without the declaration, no `declared_stat_fold`
    /// entry and one 1,000 ns encode; with it, one 1,000 ns fold sample and a
    /// 2,000 ns encode, the 3,000 ns window minus the fold. A fold left inside
    /// `Encode` reads 3,000 ns there.
    #[cfg(feature = "stage-timing")]
    #[tokio::test]
    async fn declared_stat_fold_is_its_own_stage_and_outside_encode() {
        use super::LogStage;
        use ravel_catalog::{
            DeclaredColumnType, DeclaredTypedColumn, TenantConfig, TenantLifecycleState,
            set_tenant_config,
        };

        const STEP_NS: u64 = 1_000;

        async fn flush_once(declare_i64: bool) -> super::LogStageSnapshot {
            let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
            let tenant = TenantId::new("acme");
            let typed_attr_columns = if declare_i64 {
                vec![DeclaredTypedColumn {
                    key: "n".to_string(),
                    ty: DeclaredColumnType::I64,
                }]
            } else {
                Vec::new()
            };
            set_tenant_config(
                store.as_ref(),
                &tenant.hash(),
                &TenantConfig {
                    typed_attr_columns: Some(typed_attr_columns),
                    ..TenantConfig::new(TenantLifecycleState::Active)
                },
                1,
            )
            .await
            .expect("set tenant config");

            let router = test_router(Arc::clone(&store));
            let timings = router.stage_timings();
            let clock = ManualClock::new();
            timings.set_test_clock(Arc::new(move || {
                clock.advance(STEP_NS);
                clock.now()
            }));
            let rows = [(1_000, 4), (2_000, 0)]
                .into_iter()
                .map(|(ts, n)| {
                    let mut r = norm_record("api", ts, "row");
                    r.attrs.push(("n".to_string(), AttrValue::I64(n)));
                    r
                })
                .collect();
            router
                .write(tenant, rows, WriteMode::Strict, Duration::from_secs(30))
                .await
                .expect("a strict logs write commits");
            router.shutdown().await;
            timings.snapshot()
        }

        let without = flush_once(false).await;
        assert_eq!(
            without.stages().collect::<Vec<_>>(),
            vec![
                LogStage::Admit,
                LogStage::Route,
                LogStage::Merge,
                LogStage::Encode,
                LogStage::Bloom,
            ],
            "no typed I64 column: no fold stage"
        );
        let encode = without.get(LogStage::Encode).expect("encode");
        assert_eq!((encode.samples, encode.total_ns), (1, STEP_NS));

        let with = flush_once(true).await;
        assert_eq!(
            with.stages().collect::<Vec<_>>(),
            vec![
                LogStage::Admit,
                LogStage::Route,
                LogStage::Merge,
                LogStage::DeclaredStatFold,
                LogStage::Encode,
                LogStage::Bloom,
            ],
            "a typed I64 column: the fold is recorded"
        );
        let fold = with.get(LogStage::DeclaredStatFold).expect("fold");
        assert_eq!((fold.samples, fold.total_ns), (1, STEP_NS), "one batch");
        let encode = with.get(LogStage::Encode).expect("encode");
        assert_eq!(
            (encode.samples, encode.total_ns),
            (1, 2 * STEP_NS),
            "the fold interval is cut out of the encode window"
        );
    }

    /// With the feature off, the seam does not exist and the logs write path
    /// runs exactly as it does today: a strict write still drives a flush and
    /// commits. Proves feature-off behavior is unchanged (the router exposes no
    /// `stage_timings` accessor here, so this test cannot reference the seam).
    #[cfg(not(feature = "stage-timing"))]
    #[tokio::test]
    async fn feature_off_logs_write_still_commits() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let router = test_router(Arc::clone(&store));

        let receipt = router
            .write(
                TenantId::new("acme"),
                vec![norm_record("api", 1_000, "only")],
                WriteMode::Strict,
                Duration::from_secs(30),
            )
            .await
            .expect("a strict logs write commits with the feature off");
        assert_eq!(
            receipt.tokens.len(),
            1,
            "one shard, one flushed object, feature-off path intact"
        );

        router.shutdown().await;
    }

    /// A consistently-built metrics point: one series, one label set, a scalar
    /// sample. Two points of the same series drive a single-object flush.
    fn metric_points() -> Vec<crate::value::IngestPoint> {
        use ravel_types::{Label, LabelSet, Sample, SeriesId};

        use crate::value::{IngestPoint, IngestValue};

        let labels = Arc::new(
            LabelSet::new(vec![Label {
                name: "__name__".to_string(),
                value: "http_requests_total".to_string(),
            }])
            .expect("distinct label names"),
        );
        vec![
            IngestPoint {
                series_id: SeriesId([1u8; 16]),
                labels: Arc::clone(&labels),
                value: IngestValue::Scalar(Sample {
                    ts_ns: 1_000,
                    value: 1.0,
                }),
            },
            IngestPoint {
                series_id: SeriesId([1u8; 16]),
                labels,
                value: IngestValue::Scalar(Sample {
                    ts_ns: 2_000,
                    value: 2.0,
                }),
            },
        ]
    }

    /// Drives a real metrics write through the router to a flush and asserts the
    /// wired stage set is EXACTLY {admit, route, merge, encode} -- no missing
    /// stage, no extra one -- and every stage recorded a nonzero duration.
    ///
    /// The set is pinned exactly on purpose: a "the map is non-empty" assertion
    /// would still pass with three of the four stages silently unwired, which is
    /// the failure this test exists to catch (ADR-0104 decision 2 wires four
    /// metrics stages). The metrics analogue of
    /// [`logs_pipeline_records_every_wired_stage`].
    #[cfg(feature = "stage-timing")]
    #[tokio::test]
    async fn metrics_pipeline_records_every_wired_stage() {
        use ravel_types::Signal;

        use super::MetricStage;
        use crate::router::IngestRouter;

        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let router = IngestRouter::new(
            flush_on_first(),
            Arc::clone(&store),
            Signal::Metrics,
            Arc::new(SystemClock),
            Arc::new(crate::pending_ack::PendingAckBudget::new(0)),
        );
        let timings = router.stage_timings();

        // A strict write blocks until the commit publishes, so on return every
        // wired stage -- admit/route on the router, merge/encode in the shard --
        // has already recorded.
        let receipt = router
            .write_values(
                TenantId::new("acme"),
                metric_points(),
                WriteMode::Strict,
                Duration::from_secs(30),
            )
            .await
            .expect("a strict metrics write commits");
        assert_eq!(receipt.tokens.len(), 1, "one shard, one flushed object");

        let snap = timings.snapshot();

        // The stage set is EXACTLY the wired set. Both directions: every wired
        // stage present, and nothing else.
        let wired = [
            MetricStage::Admit,
            MetricStage::Route,
            MetricStage::Merge,
            MetricStage::Encode,
        ];
        let recorded: Vec<MetricStage> = snap.stages().collect();
        assert_eq!(
            recorded,
            wired.to_vec(),
            "recorded stage set must be exactly the four wired metrics stages, got {:?}",
            recorded.iter().map(|s| s.name()).collect::<Vec<_>>(),
        );

        // Every wired stage has a NONZERO duration.
        for stage in wired {
            let ns = snap
                .total_ns(stage)
                .unwrap_or_else(|| panic!("stage {} is unwired: no sample recorded", stage.name()));
            assert!(
                ns > 0,
                "stage {} recorded a zero duration; it is not measuring real work",
                stage.name()
            );
        }

        router.shutdown().await;
    }

    /// With the feature off, the seam does not exist and the metrics write path
    /// runs exactly as it does today: a strict write still drives a flush and
    /// commits. Proves feature-off behavior is unchanged (the router exposes no
    /// `stage_timings` accessor here, so this test cannot reference the seam).
    #[cfg(not(feature = "stage-timing"))]
    #[tokio::test]
    async fn feature_off_metrics_write_still_commits() {
        use ravel_types::Signal;

        use crate::router::IngestRouter;

        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let router = IngestRouter::new(
            flush_on_first(),
            Arc::clone(&store),
            Signal::Metrics,
            Arc::new(SystemClock),
            Arc::new(crate::pending_ack::PendingAckBudget::new(0)),
        );

        let receipt = router
            .write_values(
                TenantId::new("acme"),
                metric_points(),
                WriteMode::Strict,
                Duration::from_secs(30),
            )
            .await
            .expect("a strict metrics write commits with the feature off");
        assert_eq!(
            receipt.tokens.len(),
            1,
            "one shard, one flushed object, feature-off metrics path intact"
        );

        router.shutdown().await;
    }
}
