//! QueryEngine: snapshot resolution, bounded-concurrency segment fetch,
//! cross-segment duplicate-sample resolution, and PromQL evaluation
//! (docs/query-engine.md "Flow", docs/catalog-and-mvcc.md).

use std::borrow::Cow;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::stream::{self, StreamExt};
use promql_parser::parser::{Expr, Offset};
use ravel_catalog::{Catalog, SegmentOrigin, SegmentRef, ShardGeneration, Snapshot, SnapshotParts};
use ravel_cpu_gate::{InstantClock, JobSize, MonotonicClock, ReadGate, ReadSite};
use ravel_maintain::receipt::CatalogHead;
use ravel_object_store::{ObjectStoreBackend, StoreError};
use ravel_promql::{
    Annotations, Evaluator, FloatHistogram, HistogramSeriesData, LabelMatcher, MatchOp, PlanAnchor,
    RangeValue, SelectorPlan, SeriesData, SeriesSource, SourceError, Span, Value,
    from_ast_matchers, has_or_group, matches_series, ms_to_ns, plan_selectors,
};
use ravel_proto::queryfrag::v1 as pb;
use ravel_segment::ReaderLimits;
use ravel_types::accounting::{
    AccessIntent, AccountedOp, CostEstimate, QueryAccounting, QueryAccountingSnapshot,
};
use ravel_types::{
    CommitToken, LabelSet, METRIC_NAME_LABEL, Sample, SeriesId, Signal, TenantHash, TimeRange,
};

use crate::config::{ByteLimit, EngineConfig, RequestLimit};
use crate::distrib::WallDeadline;
use crate::erasure::ErasurePredicate;
use crate::error::{FoldLag, QueryError};
use crate::fetcher::{
    DictionaryProbeStats, FetchError, FetchStats, FetchedHistogramSeries, FetchedSeriesSoa,
    ReadCache, SamplePriority, SegmentFetcher,
};
use crate::io_shape::{IoShapeCounts, PlanClass, QueryIoShape};
use crate::limiter::GetLimiter;
use crate::log_fetcher::{DEFAULT_LOG_WHOLE_OBJECT_THRESHOLD, LogFetchError, LogSegmentFetcher};
use crate::log_series;
use crate::phase_accounting::{
    PhaseAccounting, PhaseAccountingSnapshot, QueryPhase, UnattributedGets,
};
use crate::request_budgets::RequestBudgets;
use crate::segment_admission::{self, RequestBudget};
use crate::timings::{FallbackReason, QueryRoute, QueryStage, QueryTimings};

mod sample_fold;
#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod shared_merge_tests;

#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub use sample_fold::support as run_fold_support;
use sample_fold::{HistogramFold, ScalarFold};

/// Which evaluation shape a prefetch is being computed for: an instant
/// query has one lookup instant, a range query spans a step grid whose
/// first and last instants bound every `PlanAnchor::Window` selector's own
/// lookup window (mirrors `ravel_promql::eval`'s per-step grid exactly, so
/// the prefetched window covers what evaluation will request).
enum EvalWindow {
    Instant {
        t_ns: i64,
    },
    Range {
        start_ns: i64,
        end_ns: i64,
        step_ns: i64,
    },
}

impl EvalWindow {
    fn range(start_ms: i64, end_ms: i64, step_ms: i64) -> Result<Self, QueryError> {
        if step_ms <= 0 {
            return Err(QueryError::NonPositiveStep { step_ms });
        }
        if start_ms > end_ms {
            return Err(QueryError::InvalidRange { start_ms, end_ms });
        }
        Ok(EvalWindow::Range {
            start_ns: ms_to_ns(start_ms)?,
            end_ns: ms_to_ns(end_ms)?,
            step_ns: ms_to_ns(step_ms)?,
        })
    }
}

/// Segment-level counters for one query's snapshot resolution.
/// `segments_pruned` counts only
/// snapshot-sourced segments postings-based pruning excluded; it is always
/// 0 when pruning did not apply -- no shared equality `__name__` filter
/// across the query's selectors, no usable postings, or a window served
/// entirely by listing/`min_token` lookup, both structurally unprunable
/// (`SnapshotWindow::extract_into`). This is
/// an exact count, never an estimate.
#[derive(Debug, Clone, PartialEq)]
pub struct QueryStats {
    /// Segments actually fetched (the post-pruning snapshot size).
    pub segments_fetched: u64,
    /// Snapshot-sourced segments postings pruning excluded.
    pub segments_pruned: u64,
    /// Fetched sparse objects the dictionary-first probe dropped because
    /// their LABEL_DICT lacked a positive equality name or value (ADR-3694
    /// decision 1, issue #3862). Counted within `segments_fetched`, which
    /// counts the objects opened, not the objects that yielded series.
    pub segments_pruned_by_dictionary: u64,
    /// Snapshot segments the key-index routes dropped for every selector
    /// before any was opened, on parts where the label-value route
    /// (ADR-3694 decision 3) answered at least one selector: a segment
    /// counts once no distinct selector would read it. Not counted in
    /// `segments_fetched`. With `segments_pruned_by_series_index` it adds
    /// up to every segment the key-index routes dropped; both are zero when
    /// a selector went unrouted, and this one when no metrics leaf covers
    /// the snapshot.
    pub segments_pruned_by_label_index: u64,
    /// Snapshot segments the key-index routes dropped for every selector, on
    /// parts where the series route (ADR-4146 decision 3) answered every
    /// selector. Not counted in `segments_fetched`.
    pub segments_pruned_by_series_index: u64,
    /// The series route's figures: (plan, part) pairs answered and declined
    /// by reason, and one row per pass (A, B, C). `None` when the series
    /// route did not run.
    pub series_index: Option<crate::key_index_route::SeriesRouteFigures>,
    /// The label-value route's passes, one per distinct routed value in the
    /// order they were issued: the value's labels and `key8`, its leaf GETs,
    /// wire bytes and cache hits, its part outcomes, and the segments it
    /// pruned, alone and in all. Their leaf GETs sum to the `keyIndex`
    /// phase's GETs. Empty when the route did not run.
    pub label_index_values: Vec<crate::key_index_route::ValueRouteFigures>,
    /// Fetched sparse objects whose probe read LABEL_DICT alone before the
    /// rest of the catalog, paying one GET a one-step probe would not. An
    /// object whose LABEL_DICT the footer tail already held is checked with
    /// no GET and is not counted here, though a miss on it still counts in
    /// `segments_pruned_by_dictionary` (`a_held_dictionary_is_not_counted_as_probed_two_step`).
    pub segments_probed_two_step: u64,
    /// True when at least one selector plan's gate switched off: the first
    /// two-step probes of that plan to complete (as many as the PromQL fetch
    /// fan-out) dropped fewer than half their objects, so that plan's later
    /// objects were probed in one step. Each plan has its own gate
    /// (`each_selector_plan_switches_its_own_gate`).
    pub dictionary_probe_switched_off: bool,
    /// Page-fetch counters summed across every segment this query opened
    /// (`FetchStats`), no longer discarded at the
    /// `fetch_all_samples_and_histograms` call site (ADR-0044). Distinct
    /// from `accounting.decompressed_bytes`: this counts only
    /// `ValPageKind::RawF64` pages, `accounting` counts every decoded
    /// sample's typed-output footprint regardless of encoding.
    pub page_stats: FetchStats,
    /// Actual per-query store/decode counters (ADR-0044 decision 1),
    /// recorded at the fetcher's funnels. Computed as
    /// `phase_accounting.pooled()`; kept alongside it unchanged so every
    /// existing reader of the pooled total sees the same number as before
    /// issue #796 split it by phase.
    pub accounting: QueryAccountingSnapshot,
    /// Per-phase split (issue #796) of the same GETs and bytes `accounting`
    /// pools: resolve (catalog snapshot resolve), plan (footer/skip-index
    /// probing), probe (segment catalog fetch), scan (block/page reads).
    /// See `crate::phase_accounting` for phase boundaries and what each
    /// byte counter counts. The GETs of a distributed slice or a federated
    /// remote land on the phase its slice report names; its other counters
    /// land on `scan`.
    pub phase_accounting: PhaseAccountingSnapshot,
    /// The share of `phase_accounting`'s scan GETs that a slice worker or a
    /// remote reported in no phase this build knows (ADR-5559 decision 4).
    pub unattributed: UnattributedGets,
    /// Upper-envelope cost estimate computed after snapshot resolution and
    /// before any page fetch (ADR-0044 decision 3).
    pub estimate: CostEstimate,
    /// True when `accounting` and `phase_accounting` include spend that
    /// `estimate` does not cover, so `estimate` is no upper envelope on the
    /// query's spend. `estimate` covers the coordinator's own resolve of the
    /// metrics snapshot and the fetches of that snapshot's segments; this is
    /// set when the query also spent through the log lane (a selector naming a
    /// log metric, ADR-1103), through a federated remote that answered
    /// (ADR-0071), through distributed workers whose fetch then fell back to
    /// a local re-fetch of the same segments, through a distributed slice
    /// that answered after a retry or reroute and carries the abandoned
    /// attempts' spend (issue #3789), or through the label-value route's
    /// key-index leaf GETs, when the route issued at least one (ADR-3694
    /// decision 3).
    pub estimate_excludes_spend: bool,
    /// True when the query's coverage is partial: at least one federated
    /// remote cluster was skipped because it was unavailable and its
    /// `skip_unavailable` was set (ADR-0071). Always false for a
    /// fully cluster-local query. Set after construction, in `prefetch`, once
    /// the federation fan-out has run.
    pub partial: bool,
    /// Prometheus-compatible `warnings` accumulated by the federation fan-out:
    /// one message per skipped remote cluster (ADR-0071). Empty for
    /// a fully cluster-local query, or a federated query with every remote
    /// healthy. Surfaced into the query response's `warnings` array alongside
    /// the evaluator's own [`Annotations`] warnings.
    pub warnings: Vec<String>,
    /// The query's I/O dependency shape (issue #1214): chain depth, LIST
    /// pagination, concurrency-forced batching, exact unfolded-record count,
    /// and pre-execution plan class. See `crate::io_shape` module docs for
    /// what each figure means, and how it differs from `phase_accounting`'s
    /// request/byte cost split above.
    pub io_shape: QueryIoShape,
    /// What this cluster's catalog resolved for the attempt that answered,
    /// one entry per lane: metrics, then logs. Empty for a query with no
    /// selector, and on an engine not built with
    /// [`QueryEngine::with_resolved_lanes`]. A remote cluster's objects are in
    /// none of them.
    pub resolved: Vec<ResolvedLane>,
    /// True when the query was also sent to the federated remotes its tenant
    /// reaches, so `resolved` is not everything it read.
    pub asked_remotes: bool,
}

/// One lane's resolved snapshot, as an investigation receipt records it
/// (ADR-5060 decision 8).
#[derive(Clone, PartialEq, Eq)]
pub struct ResolvedLane {
    pub signal: Signal,
    /// The key of every data object the resolve returned, before the
    /// key-index routes drop any.
    pub data_object_keys: Vec<String>,
    /// The erasure predicates pending in the snapshot. Their matcher values
    /// are personal data, so `Debug` prints only how many there are.
    pub pending_erasure: Vec<ErasurePredicate>,
    /// The catalog HEAD the resolve read.
    pub head: CatalogHead,
}

impl std::fmt::Debug for ResolvedLane {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let ResolvedLane {
            signal,
            data_object_keys,
            pending_erasure,
            head,
        } = self;
        f.debug_struct("ResolvedLane")
            .field("signal", signal)
            .field("data_object_keys", data_object_keys)
            .field(
                "pending_erasure",
                &format_args!("<{} redacted>", pending_erasure.len()),
            )
            .field("head", head)
            .finish()
    }
}

/// How often this thread did the work that only an audit receipt needs.
#[cfg(test)]
pub(crate) mod receipt_work {
    use std::cell::Cell;

    thread_local! {
        static LANES: Cell<usize> = const { Cell::new(0) };
        static WINDOWS: Cell<usize> = const { Cell::new(0) };
    }

    pub(super) fn lane() {
        LANES.with(|count| count.set(count.get() + 1));
    }

    pub(super) fn window() {
        WINDOWS.with(|count| count.set(count.get() + 1));
    }

    /// The lanes captured and the read windows planned since the last call.
    pub(crate) fn take() -> (usize, usize) {
        (LANES.with(Cell::take), WINDOWS.with(Cell::take))
    }
}

impl ResolvedLane {
    fn of(signal: Signal, snapshot: &Snapshot, head: CatalogHead) -> Self {
        #[cfg(test)]
        receipt_work::lane();
        ResolvedLane {
            signal,
            data_object_keys: snapshot
                .segments
                .iter()
                .map(|seg| seg.data_object_key.clone())
                .collect(),
            pending_erasure: snapshot_erasure_predicates(snapshot),
            head,
        }
    }
}

impl QueryStats {
    #[allow(clippy::too_many_arguments)]
    fn new(
        segments_fetched: u64,
        segments_pruned: u64,
        page_stats: FetchStats,
        spent: &PhaseAccounting,
        estimate: CostEstimate,
        io_shape: QueryIoShape,
        dictionary_probe: DictionaryProbeStats,
        resolved: Option<ResolvedLane>,
    ) -> Self {
        let phase_accounting = spent.snapshot();
        QueryStats {
            segments_fetched,
            segments_pruned,
            segments_pruned_by_dictionary: dictionary_probe.segments_pruned_by_dictionary,
            segments_pruned_by_label_index: 0,
            segments_pruned_by_series_index: 0,
            series_index: None,
            label_index_values: Vec::new(),
            segments_probed_two_step: dictionary_probe.segments_probed_two_step,
            dictionary_probe_switched_off: dictionary_probe.switched_off,
            page_stats,
            accounting: phase_accounting.pooled(),
            phase_accounting,
            unattributed: spent.unattributed(),
            estimate,
            estimate_excludes_spend: false,
            partial: false,
            warnings: Vec::new(),
            io_shape,
            resolved: resolved.into_iter().collect(),
            asked_remotes: false,
        }
    }
}

impl Default for QueryStats {
    /// `CostEstimate` has no `Default` (ADR-0044: an estimate is only ever
    /// computed from a real resolved snapshot, never assumed), so this is
    /// spelled out by hand rather than derived.
    fn default() -> Self {
        QueryStats {
            segments_fetched: 0,
            segments_pruned: 0,
            segments_pruned_by_dictionary: 0,
            segments_pruned_by_label_index: 0,
            segments_pruned_by_series_index: 0,
            series_index: None,
            label_index_values: Vec::new(),
            segments_probed_two_step: 0,
            dictionary_probe_switched_off: false,
            page_stats: FetchStats::default(),
            accounting: QueryAccountingSnapshot::default(),
            phase_accounting: PhaseAccountingSnapshot::default(),
            unattributed: UnattributedGets::default(),
            estimate: CostEstimate::new(0, 0, 0, 0, 0),
            estimate_excludes_spend: false,
            partial: false,
            warnings: Vec::new(),
            io_shape: QueryIoShape::default(),
            resolved: Vec::new(),
            asked_remotes: false,
        }
    }
}

/// Whether a query's result covers every cluster it targeted, or a federated
/// remote was skipped so the result omits that cluster's data (ADR-0071
/// "partial results are consent-gated and envelope-visible" amendment,
/// decision 4).
///
/// `#[must_use]`: a caller handed a value paired with its `Coverage` cannot
/// discard the coverage silently. Ignoring partial coverage must be a visible,
/// deliberate decision, so that a naive consumer can never mistake a partial
/// answer for a complete one.
///
/// This is derived from the [`QueryStats`] the stats-carrying engine wrappers
/// already produce (see [`Coverage::from_stats`]); it adds no new tracking, it
/// exposes what the fan-out already recorded.
#[must_use]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Coverage {
    /// Every targeted cluster contributed; the result is complete. Always the
    /// case for a fully cluster-local query (intra-cluster execution never
    /// returns partial results, ADR-0071).
    Complete,
    /// At least one federated remote was skipped (unavailable with its
    /// `skip_unavailable` opt-in set, soft-timed-out, or returned a data kind
    /// this build cannot decode across the slice boundary), so the result omits
    /// its data. `skipped` names the degraded clusters, operator-facing names
    /// only, redacted exactly as the response `warnings` are (cluster name,
    /// never endpoint or errno).
    Partial { skipped: Vec<String> },
}

impl Coverage {
    /// Derives coverage from a completed query's [`QueryStats`], the same source
    /// the wire rendering already reads (ADR-0071 amendment decision 4: coverage
    /// is exposed from what the stats-carrying variants already track, never
    /// newly computed). Partial exactly when `stats.partial` is set; the skipped
    /// clusters are the federation fan-out's already-redacted warnings.
    pub fn from_stats(stats: &QueryStats) -> Self {
        if stats.partial {
            Coverage::Partial {
                skipped: stats.warnings.clone(),
            }
        } else {
            Coverage::Complete
        }
    }

    /// True when coverage is [`Coverage::Partial`].
    #[must_use]
    pub fn is_partial(&self) -> bool {
        matches!(self, Coverage::Partial { .. })
    }

    /// The degraded cluster names when partial, an empty slice when complete.
    #[must_use]
    pub fn skipped(&self) -> &[String] {
        match self {
            Coverage::Partial { skipped } => skipped,
            Coverage::Complete => &[],
        }
    }
}

/// Requests one segment open (`fetcher.rs::open_segment`) can cost in the
/// worst case: the initial suffix/full GET, plus exactly one more GET if the
/// footer chase reports `NeedRange` (a second `NeedRange` there is treated
/// as corrupt, so this never recurses further).
const OPEN_REQUESTS_PER_SEGMENT: u64 = 2;

/// Requests the sparse catalog-probe path can cost for one segment
/// (`fetcher.rs::decode_sparse_catalog`): up to four named sections
/// (LABEL_DICT, SERIES_IDS, SERIES_IDX, SERIES_META_CHUNKS). `ensure_ranges`
/// coalesces sections that are contiguous or within its `coalesce_gap`, so
/// the real request count is usually 1; taking the un-coalesced count keeps
/// the estimate an upper bound regardless of section layout.
const CATALOG_REQUESTS_PER_SEGMENT: u64 = 4;

/// Requests one run's page fetch can cost (`fetcher.rs::fetch_pages`): a TS
/// range and a VAL/HIST range, worst case two separate GETs when
/// `ensure_ranges` cannot coalesce them.
const PAGE_REQUESTS_PER_RUN: u64 = 2;

/// Safety factor applied to a segment's `object_size` for the store-bytes
/// estimate. `open_segment`'s `NeedRange` chase issues its second GET
/// without first checking `regions.covers()` (fetcher.rs), so in the worst
/// case the initial suffix GET and the chase GET overlap and both get
/// counted -- up to roughly the object read twice. `ensure_ranges` itself
/// dedups via `covers()`, so page fetches alone would never exceed one
/// object's worth of bytes; a factor of 2 covers both paths together
/// without modeling their exact overlap.
const STORE_BYTES_SAFETY_FACTOR: u64 = 2;

/// Upper bound on one segment's total decompressed sample bytes, derived
/// from the segment's own value kinds rather than one constant (ADR-0044
/// decision 3, amended). `SegmentRef::sample_count` aggregates scalar and
/// native-histogram samples with no split by kind (neither the catalog's
/// `SegmentRef` nor the persisted `CommitRecord`/`CompactionPart` it is
/// built from records one -- proto/ravel/commit.proto), so which samples in
/// a given segment are histograms is not knowable before the segment is
/// opened and its catalog decoded, which is exactly the work this estimate
/// exists to run ahead of. A scalar sample decodes to exactly 16 bytes
/// (`i64` timestamp + `f64` value, `decode_run`'s accounting); a
/// native-histogram sample decodes to roughly
/// `45 + 8 * (buckets + spans + custom_values)` (`histogram_value_footprint`,
/// fetcher.rs) with no reader-enforced cap on the bucket count, so no
/// per-sample constant loose enough for a wide histogram and tight enough
/// for scalars exists.
///
/// Absent a persisted per-kind split, this bounds every sample at the one
/// per-sample ceiling every decoded sample is structurally guaranteed not
/// to exceed regardless of kind: the page containing it
/// (`ReaderLimits::max_page_uncompressed_bytes`, docs/segment-format.md). A
/// segment carries at most one VAL_PAGES and one HIST_PAGES section
/// (`section_kind`), each independently capped at
/// `max_section_uncompressed_bytes`, so the segment's total decompressed
/// sample bytes cannot exceed twice that either -- taking the smaller of
/// the two keeps the bound tight for segments large enough that the
/// per-sample scaling alone would be absurd, without ever under-shooting.
/// This never under-shoots, which is the one hard requirement; it is
/// deliberately loose for scalar-only segments, which is the still-open gap
/// (closing it needs a persisted per-kind sample
/// count, a frozen-format change out of scope here).
fn segment_decompressed_bytes_upper_bound(seg: &SegmentRef, limits: &ReaderLimits) -> u64 {
    let per_sample_scaled = seg
        .sample_count
        .saturating_mul(limits.max_page_uncompressed_bytes);
    let section_capped = limits.max_section_uncompressed_bytes.saturating_mul(2);
    per_sample_scaled.min(section_capped)
}

/// The resolved snapshot's L0 and L1 segment counts, before key-index
/// pruning, for the request's timings.
fn snapshot_levels(snapshot: &Snapshot) -> (u64, u64) {
    snapshot
        .segments
        .iter()
        .fold((0u64, 0u64), |(l0, l1), seg| match seg.level {
            ravel_catalog::SegmentLevel::L0 => (l0 + 1, l1),
            ravel_catalog::SegmentLevel::L1 { .. } => (l0, l1 + 1),
        })
}

/// Writes one fetch attempt's opened segments to the request's timings when
/// dropped: after the attempt returns, or when the deadline or a client
/// disconnect drops the attempt's future. Reads atomics only.
struct OpenedSegmentsWriter {
    accounting: PhaseAccounting,
}

impl OpenedSegmentsWriter {
    fn new(accounting: &PhaseAccounting) -> Self {
        OpenedSegmentsWriter {
            accounting: accounting.clone(),
        }
    }
}

impl Drop for OpenedSegmentsWriter {
    fn drop(&mut self) {
        if let Some(timings) = self.accounting.timings() {
            timings.record_segments_opened(self.accounting.snapshot().pooled().segments_opened);
        }
    }
}

/// Computes the upper-envelope [`CostEstimate`] for a resolved snapshot
/// (ADR-0044 decision 3), before any page fetch. `catalog_requests` is the
/// separately-computed catalog term (`Catalog::estimated_catalog_requests`),
/// bounded before `Catalog::resolve` runs; folded in here unconditionally so
/// a window that resolves to zero segments (e.g. an all-pruned window with
/// no snapshot HEAD) still carries a non-zero estimate for the LISTs
/// `resolve` actually issued, instead of a zero estimate against a non-zero
/// actual (`CostEstimate::divergence`'s `f64::INFINITY` case). `fetch_multiplier`
/// scales for query shapes that re-open every segment in the snapshot more
/// than once: `prefetch` fans out one independent fetch per selector
/// (`plans.len()`), so an N-selector query's actual cost is up to Nx a
/// single per-segment pass over the snapshot; `resolve_series_inner` fetches
/// the snapshot once, so its multiplier is 1. Without this factor the
/// estimate would not be a genuine upper bound for multi-selector queries.
fn estimate_cost(
    snapshot: &Snapshot,
    fetch_multiplier: u64,
    catalog_requests: u64,
) -> CostEstimate {
    let segments = snapshot.segments.len() as u64;
    let series: u64 = snapshot.segments.iter().map(|s| s.series_count).sum();
    let limits = ReaderLimits::default();
    let mut estimated_requests =
        catalog_requests + segments * (OPEN_REQUESTS_PER_SEGMENT + CATALOG_REQUESTS_PER_SEGMENT);
    let mut estimated_store_bytes: u64 = 0;
    let mut estimated_decompressed_bytes: u64 = 0;
    for seg in &snapshot.segments {
        estimated_requests += seg.series_count.saturating_mul(PAGE_REQUESTS_PER_RUN);
        estimated_store_bytes = estimated_store_bytes
            .saturating_add(seg.object_size.saturating_mul(STORE_BYTES_SAFETY_FACTOR));
        estimated_decompressed_bytes = estimated_decompressed_bytes
            .saturating_add(segment_decompressed_bytes_upper_bound(seg, &limits));
    }
    CostEstimate::new(
        estimated_requests.saturating_mul(fetch_multiplier),
        estimated_store_bytes.saturating_mul(fetch_multiplier),
        estimated_decompressed_bytes.saturating_mul(fetch_multiplier),
        segments,
        series,
    )
}

/// A running request's spend, readable from outside the call.
///
/// The engine builds a fresh [`PhaseAccounting`] per lane and per attempt and
/// returns its snapshot only inside a successful [`QueryStats`], so a caller
/// whose future is dropped mid-query has nothing to read. An engine handed one
/// of these through [`QueryEngine::with_live_usage`] registers each of those
/// handles here before it issues its first store call, so a drop guard can read
/// what the abandoned request had spent by then. The mirror of
/// `ravel_sql::LiveAccounting`, which is what the SQL surface reads on the
/// same path.
///
/// The view is ADDITIVE: it keeps every handle registered during the request
/// and [`Self::snapshot`] sums them. One request can spend through several
/// handles -- the metrics lane and the log lane of one PromQL query, one per
/// `match[]` selector of a metadata request, and one per attempt when a
/// snapshot is invalidated and the query re-resolves -- and a cancelled request
/// owes the total, not whichever handle happened to be installed last. Each
/// site registers a handle it just built, exactly once, so no counter block is
/// summed twice.
#[derive(Clone, Default)]
pub struct LiveQueryAccounting(Arc<std::sync::Mutex<Vec<PhaseAccounting>>>);

impl LiveQueryAccounting {
    /// A live view whose counters are all zero until a lane or an attempt
    /// registers its handle.
    pub fn new() -> Self {
        LiveQueryAccounting::default()
    }

    /// The spend issued so far across every registered handle, each pooled
    /// across phases the way [`QueryStats::accounting`] is and then summed.
    pub fn snapshot(&self) -> QueryAccountingSnapshot {
        self.lock()
            .iter()
            .fold(QueryAccountingSnapshot::default(), |total, accounting| {
                total.saturating_add(&accounting.snapshot().pooled())
            })
    }

    /// The spend issued so far across every registered handle, phase by
    /// phase and not pooled (ADR-4802 decision 1, "What a deadline or a
    /// cancellation leaves behind").
    pub fn phase_snapshot(&self) -> PhaseAccountingSnapshot {
        self.lock()
            .iter()
            .fold(PhaseAccountingSnapshot::default(), |total, accounting| {
                combine_phase_accounting(&total, &accounting.snapshot())
            })
    }

    /// The share of [`Self::phase_snapshot`]'s scan GETs that no known phase
    /// claims, summed over every registered handle.
    pub fn unattributed(&self) -> UnattributedGets {
        self.lock()
            .iter()
            .fold(UnattributedGets::default(), |total, accounting| {
                total.saturating_add(&accounting.unattributed())
            })
    }

    /// Register `accounting` (the lane or attempt about to run) with this
    /// view. Clones the handle, so the two share one counter block and every
    /// increment the lane makes is visible through [`Self::snapshot`].
    fn install(&self, accounting: &PhaseAccounting) {
        self.lock().push(accounting.clone());
    }

    /// Lock the inner slot, recovering a poisoned guard. The slot holds
    /// cheap-to-clone handles and no torn state, so recovering is strictly
    /// better than failing every later snapshot.
    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<PhaseAccounting>> {
        match self.0.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }
}

/// One admitted resolve's outputs, as `resolve_bounded` returns them.
struct ResolvedBounded {
    snapshot: Snapshot,
    /// The shard-generation history THIS resolve computed its scan set from
    /// (ADR-0103 decision 1(b)).
    generations: Vec<ShardGeneration>,
    /// Segments taken from the recent (unfolded) listing path rather than a
    /// folded snapshot part (issue #1214).
    unfolded_segments_resolved: u64,
    /// What this resolve's unsealed tail says about the fold (ADR-1306
    /// decision 6), carried to every request-budget check downstream of it so
    /// a refusal caused by fold lag reads as one.
    fold_lag: FoldLag,
    /// Data object keys of the snapshot-sourced segments the name postings
    /// filtered, empty when the postings pruned nothing or the statement has
    /// a positive equality that is not a name (issue #3862). The
    /// dictionary-first probe skips these for a statement whose only positive
    /// equalities are names; a recent or token-resolved segment never
    /// passed through the postings and is not here.
    postings_filtered: std::collections::HashSet<String>,
    /// The snapshot's parts and each segment's place in them, from this
    /// resolve, when the caller asked for them (ADR-3692 decision 1).
    parts: Option<SnapshotParts>,
    /// The catalog HEAD this resolve read.
    head: CatalogHead,
}

/// Resolves snapshots, fetches segments, merges cross-segment duplicates,
/// and evaluates PromQL over the result (docs/query-engine.md).
pub struct QueryEngine {
    catalog: Arc<Catalog>,
    fetcher: SegmentFetcher,
    /// Fetches log segments for `ravel_log_lines`/`ravel_log_bytes`
    /// selectors (ADR-1103). Built from the same store as `fetcher`,
    /// with the logs-specific fetch bounds from `config`.
    log_fetcher: LogSegmentFetcher,
    /// The one process-shareable GET limiter (ADR-1195) this engine's
    /// `fetcher` and `log_fetcher` were built to share. Kept so
    /// [`Self::with_get_limiter`] can hand out the SAME `Arc` a caller
    /// later wants a second engine (or a directly-constructed fetcher) to
    /// also draw permits from.
    get_limiter: Arc<GetLimiter>,
    /// The one process-shareable fetch memory budget (ADR-1170 decision 2)
    /// this engine's `fetcher` and `log_fetcher` were built to share. Kept, like
    /// [`get_limiter`](Self::get_limiter), so [`Self::with_memory_budget`] can
    /// hand out the SAME `Arc` a caller later wants a second engine (or a
    /// server task installing a finite budget) to also reserve against. The
    /// default from [`Self::new`] is [`ravel_memory::MemoryBudget::unlimited`],
    /// so nothing is refused until a caller installs a finite budget.
    memory_budget: Arc<ravel_memory::MemoryBudget>,
    config: EngineConfig,
    /// ADR-0071 distributed read fan-out. `None` is the default:
    /// the engine runs the local fetch path untouched. `Some` opts this engine
    /// into cost-gated fan-out to slice workers; see
    /// [`QueryEngine::with_distributed`].
    distributed: Option<Arc<crate::distrib::Distributed>>,
    /// ADR-0071 cross-cluster federation. `None` is the default:
    /// no remote clusters, a fully cluster-local query. `Some` opts this engine
    /// into fanning each query's matchers/window out to the configured remote
    /// clusters and unioning their series into the merge pool; see
    /// [`QueryEngine::with_federation`].
    federation: Option<Arc<crate::distrib::Federation>>,
    /// A caller's live view of this request's spend. Every site that builds a
    /// `PhaseAccounting` registers it here: each attempt in
    /// `resolve_snapshot_with_retry`, and the log lane in `prefetch`. `None`
    /// is the default: an engine nobody asked for a live view from registers
    /// nothing. See [`QueryEngine::with_live_usage`].
    live_usage: Option<LiveQueryAccounting>,
    /// The read CPU gate (ADR-1702 decisions 1 and 4) this engine's fetchers
    /// decode on and a PromQL evaluation over the gate's evaluation floor runs
    /// on. `None`, the default, keeps both inline. See
    /// [`QueryEngine::with_read_gate`].
    read_gate: Option<Arc<ReadGate>>,
    /// The metrics series route's bounds: the ADR's unless
    /// [`QueryEngine::with_series_route_s_max`] overrode `S_max`.
    series_route: crate::key_index_route::SeriesRouteOptions,
    /// The clock a request's [`QueryTimings`] reads (ADR-4802 decision 1).
    /// [`ravel_cpu_gate::InstantClock`] unless
    /// [`QueryEngine::with_monotonic_clock`] replaced it.
    clock: Arc<dyn MonotonicClock>,
    /// The stage timings of the one request this engine runs, set by
    /// [`QueryEngine::with_timings`]. `None` records nothing.
    timings: Option<Arc<QueryTimings>>,
    /// Whether [`QueryStats::resolved`] is filled in. See
    /// [`QueryEngine::with_resolved_lanes`].
    resolved_lanes: bool,
}

impl QueryEngine {
    pub fn new(
        catalog: Arc<Catalog>,
        store: Arc<dyn ObjectStoreBackend>,
        config: EngineConfig,
    ) -> Self {
        // `EngineConfig::validate` is not run by every caller of `new`
        // (services/ravel-server/src/query.rs's non-SQL path calls this
        // infallibly), so a zero bound is substituted here rather than
        // propagated as a constructor error.
        let fetch_run_bytes = if config.logs_max_fetch_run_bytes == 0 {
            crate::config::DEFAULT_LOG_MAX_FETCH_RUN_BYTES
        } else {
            config.logs_max_fetch_run_bytes
        };
        // One process-owned limiter shared by every fetcher this engine owns
        // (ADR-1195), built from `store_get_concurrency` rather than the
        // legacy `fetch_concurrency` the two `with_max_concurrent_gets` calls
        // below used before this change -- `store_get_concurrency()` resolves
        // to `fetch_concurrency` itself when unset, so an untouched
        // deployment is unaffected.
        //
        // The permit bounds GETs in flight, not tasks in flight: an RLOG
        // block-range read builds its `ObjectAssembler` before its first
        // extent reaches `store_get_pinned` and waits for a permit, so with
        // `promql_fetch_fanout` (or the SQL partition count) above
        // `store_get_concurrency` that many reads can sit queued behind the
        // limiter at once. Each holds only the regions it has already placed
        // (issue #2066), so a read queued before its first GET holds nothing
        // and reserves nothing; peak assembly memory scales with the fan-out
        // times the bytes each read places, not with this count.
        let get_limiter = Arc::new(GetLimiter::new_unchecked(
            config.store_get_concurrency().max(1),
        ));
        // One process-owned fetch memory budget shared by every fetcher this
        // engine owns (ADR-1170 decision 2), wired exactly like `get_limiter`.
        // The default is unlimited: no reservation is ever refused until a
        // caller installs a finite budget via `with_memory_budget`, so an
        // engine built with plain `new` behaves as it did before this budget.
        let memory_budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
        let log_fetcher = LogSegmentFetcher::new(store.clone())
            .with_block_range_threshold(config.logs_block_range_threshold)
            .with_get_limiter(get_limiter.clone())
            .with_memory_budget(memory_budget.clone())
            .with_request_cost_bytes(config.logs_request_cost_bytes)
            .with_projection_break_even_bytes(config.logs_projection_break_even_bytes)
            .with_wanted_bytes_reads(config.logs_wanted_bytes_reads)
            .with_wanted_request_cost(config.logs_wanted_request_cost)
            .with_max_fetch_run_bytes(fetch_run_bytes)
            .unwrap_or_else(|err| {
                tracing::warn!(
                    error = %err,
                    fetch_run_bytes,
                    "invalid logs_max_fetch_run_bytes; using the log fetcher's default bound"
                );
                LogSegmentFetcher::new(store.clone())
                    .with_block_range_threshold(config.logs_block_range_threshold)
                    .with_get_limiter(get_limiter.clone())
                    .with_memory_budget(memory_budget.clone())
                    .with_request_cost_bytes(config.logs_request_cost_bytes)
                    .with_projection_break_even_bytes(config.logs_projection_break_even_bytes)
                    .with_wanted_bytes_reads(config.logs_wanted_bytes_reads)
                    .with_wanted_request_cost(config.logs_wanted_request_cost)
            })
            .with_cache_admission(config.logs_cache_admission);
        QueryEngine {
            catalog,
            fetcher: SegmentFetcher::new(store)
                .with_get_limiter(get_limiter.clone())
                .with_memory_budget(memory_budget.clone()),
            log_fetcher,
            get_limiter,
            memory_budget,
            config,
            distributed: None,
            federation: None,
            live_usage: None,
            read_gate: None,
            series_route: crate::key_index_route::SeriesRouteOptions::default(),
            clock: Arc::new(InstantClock::new()),
            timings: None,
            resolved_lanes: false,
        }
    }

    /// Whether this engine fills in [`QueryStats::resolved`], which copies the
    /// key of every object a resolve returned and the erasures pending in it.
    /// Off by default: only an audit receipt reads them. Carried through
    /// [`Self::scoped_to`], [`Self::with_timings`] and
    /// [`Self::with_live_usage`].
    #[must_use]
    pub fn with_resolved_lanes(mut self, on: bool) -> Self {
        self.resolved_lanes = on;
        self
    }

    /// `snapshot`, resolved from `head`, as [`QueryStats::resolved`] has it, or
    /// `None` when this engine does not fill that in.
    fn resolved_lane(
        &self,
        signal: Signal,
        snapshot: &Snapshot,
        head: CatalogHead,
    ) -> Option<ResolvedLane> {
        self.resolved_lanes
            .then(|| ResolvedLane::of(signal, snapshot, head))
    }

    /// Replaces the monotonic clock request timings read (ADR-4802 decision
    /// 1). [`QueryEngine::new`] installs [`ravel_cpu_gate::InstantClock`].
    #[must_use]
    pub fn with_monotonic_clock(mut self, clock: Arc<dyn MonotonicClock>) -> Self {
        self.clock = clock;
        self
    }

    /// The monotonic clock request timings read.
    pub fn monotonic_clock(&self) -> Arc<dyn MonotonicClock> {
        Arc::clone(&self.clock)
    }

    /// The fetch memory budget this engine's fetchers share, whose reserved
    /// bytes a request's timings sample.
    pub(crate) fn memory_budget(&self) -> Arc<ravel_memory::MemoryBudget> {
        Arc::clone(&self.memory_budget)
    }

    /// This engine, recording one request's stage transitions, route and
    /// counts into `timings`. Built per request, as
    /// [`Self::with_live_usage`] is, and carried through [`Self::scoped_to`].
    pub fn with_timings(&self, timings: &Arc<QueryTimings>) -> QueryEngine {
        QueryEngine {
            catalog: Arc::clone(&self.catalog),
            fetcher: self.fetcher.clone(),
            log_fetcher: self.log_fetcher.clone(),
            get_limiter: Arc::clone(&self.get_limiter),
            memory_budget: Arc::clone(&self.memory_budget),
            config: self.config,
            distributed: self.distributed.clone(),
            federation: self.federation.clone(),
            live_usage: self.live_usage.clone(),
            read_gate: self.read_gate.clone(),
            series_route: self.series_route,
            clock: Arc::clone(&self.clock),
            timings: Some(Arc::clone(timings)),
            resolved_lanes: self.resolved_lanes,
        }
    }

    /// This engine with `tune` applied to its segment fetcher, for tests that
    /// need a fetcher knob the engine does not expose.
    #[cfg(test)]
    pub(crate) fn with_fetcher_tuning(
        mut self,
        tune: impl FnOnce(SegmentFetcher) -> SegmentFetcher,
    ) -> Self {
        self.fetcher = tune(self.fetcher);
        self
    }

    /// Opens `stage` on this request's timings, closing the open one.
    fn enter_stage(&self, stage: QueryStage) {
        if let Some(timings) = &self.timings {
            timings.enter(stage);
        }
    }

    /// Records the route one matcher set's metrics fetch took.
    fn note_route(&self, route: QueryRoute) {
        if let Some(timings) = &self.timings {
            timings.note_route(route);
        }
    }

    /// Overrides the metrics series route's `S_max` (ADR-4146 decision 3),
    /// the most series keys pass B probes for one part. For tests and the
    /// acceptance run only; no server flag sets it.
    #[must_use]
    pub fn with_series_route_s_max(mut self, s_max: usize) -> Self {
        self.series_route.s_max = s_max;
        self
    }

    /// Runs this engine's CPU-bound read work on `gate` (ADR-1702 decisions 1
    /// and 4): `fetcher`'s RSEG catalog decodes (`segment_section` and
    /// `segment_sparse_catalog`), `log_fetcher`'s RLOG decodes as
    /// [`LogSegmentFetcher::with_read_gate`] lists them (scan opens as
    /// `log_postings`, blocks as `log_block`, block-range directory sections
    /// as `log_section`), and each PromQL evaluation whose sample count, known
    /// once the prefetch has returned, is at or above the gate's evaluation
    /// floor. A smaller evaluation runs inline and counts as an inline job.
    /// RSEG page decodes stay inline.
    #[must_use]
    pub fn with_read_gate(mut self, gate: Arc<ReadGate>) -> Self {
        self.fetcher = self.fetcher.with_read_gate(Arc::clone(&gate));
        self.log_fetcher = self.log_fetcher.with_read_gate(Arc::clone(&gate));
        self.read_gate = Some(gate);
        self
    }

    /// The PromQL evaluator for one query: this engine's default subquery
    /// step and the query's deadline, with a range query's selector-cache
    /// entries reserved against the same memory budget the fetchers draw from
    /// and capped at two pool-sized float copies of `max_samples` (issue
    /// #3105).
    fn evaluator(&self, query_deadline: QueryDeadline) -> Result<Evaluator, QueryError> {
        Ok(Evaluator::new()
            .with_default_step(self.config.default_evaluation_interval)?
            .with_deadline(query_deadline.instant)
            .with_memory_budget(Arc::clone(&self.memory_budget))
            .with_max_selector_cache_bytes(ravel_promql::selector_cache_cap_for_pool(
                self.config.max_samples,
            )))
    }

    /// Evaluates over `source` with `eval`: on the read gate when one is set,
    /// sized by the samples `source` holds, and inline otherwise.
    async fn evaluate<R, F>(
        &self,
        source: MergedSource,
        query: &str,
        eval: F,
    ) -> Result<R, QueryError>
    where
        F: FnOnce(&MergedSource, &str) -> Result<R, ravel_promql::Error> + Send + 'static,
        R: Send + 'static,
    {
        let Some(gate) = &self.read_gate else {
            return Ok(eval(&source, query)?);
        };
        let size = JobSize::Samples(source.sample_count());
        let query = query.to_string();
        Ok(gate
            .run(ReadSite::PromqlEval, size, move || eval(&source, &query))
            .await??)
    }

    /// Opts this engine into ADR-0071 distributed read fan-out.
    /// Mirrors [`Self::with_cache`]: `QueryEngine::new` builds a local-only
    /// engine, and this is the single seam a caller uses to attach a
    /// distributed context after construction. Off by default; with no
    /// distributed context every query runs the byte-identical local path.
    #[must_use]
    pub fn with_distributed(mut self, distributed: Arc<crate::distrib::Distributed>) -> Self {
        self.distributed = Some(distributed);
        self
    }

    /// Opts this engine into ADR-0071 cross-cluster federation.
    /// Mirrors [`Self::with_distributed`]: off by default, and with no
    /// federation context every query runs the cluster-local path untouched.
    /// When set, a query fans its matchers/window out to each configured remote
    /// cluster, unions the returned series into the merge pool, and surfaces
    /// any skipped-cluster warnings and partial-coverage flag.
    #[must_use]
    pub fn with_federation(mut self, federation: Arc<crate::distrib::Federation>) -> Self {
        self.federation = Some(federation);
        self
    }

    /// Attaches the ADR-0046 read cache to this engine's fetcher, via
    /// [`SegmentFetcher::with_cache`]. `QueryEngine::new` builds its fetcher
    /// privately, so this is the only seam a caller has to opt a `QueryEngine`
    /// into the cache after construction.
    ///
    /// Accepts either tier configuration through [`ReadCache`] (#97): a caller
    /// passing a bare `Arc<Cache>` still works (it converts to
    /// [`ReadCache::Ram`]), and a caller with a `--cache-dir` disk tier passes a
    /// [`ReadCache::Tiered`] so the disk tier reaches this engine's fetcher.
    #[must_use]
    pub fn with_cache(mut self, cache: impl Into<ReadCache>) -> Self {
        let cache = cache.into();
        self.fetcher = self.fetcher.with_cache(cache.clone());
        self.log_fetcher = self.log_fetcher.with_cache(cache);
        self
    }

    /// Replaces the limiter on every fetcher this engine owns (`fetcher` and
    /// `log_fetcher`) with `limiter`, so a process can share one
    /// [`GetLimiter`] -- and so one process-wide GET ceiling -- across several
    /// `QueryEngine`s (ADR-1195). `QueryEngine::new` already builds one
    /// private limiter from `store_get_concurrency` and wires both fetchers to
    /// it; this is the seam a caller uses to replace that private limiter with
    /// a shared one after construction, mirroring [`Self::with_cache`].
    #[must_use]
    pub fn with_get_limiter(mut self, limiter: Arc<GetLimiter>) -> Self {
        self.fetcher = self.fetcher.with_get_limiter(limiter.clone());
        self.log_fetcher = self.log_fetcher.with_get_limiter(limiter.clone());
        self.get_limiter = limiter;
        self
    }

    /// Replaces the fetch memory budget on every fetcher this engine owns
    /// (`fetcher` and `log_fetcher`) with `budget`, so a process can share one
    /// [`ravel_memory::MemoryBudget`] -- and so one process-wide fetch memory
    /// ceiling -- across several `QueryEngine`s (ADR-1170 decision 2).
    /// `QueryEngine::new` already builds one unlimited budget and wires both
    /// fetchers to it; this is the seam a server task uses to replace that
    /// default with a finite, shared budget after construction, mirroring
    /// [`Self::with_get_limiter`].
    #[must_use]
    pub fn with_memory_budget(mut self, budget: Arc<ravel_memory::MemoryBudget>) -> Self {
        self.fetcher = self.fetcher.with_memory_budget(budget.clone());
        self.log_fetcher = self.log_fetcher.with_memory_budget(budget.clone());
        self.memory_budget = budget;
        self
    }

    pub fn config(&self) -> &EngineConfig {
        &self.config
    }

    /// This engine scoped to one request's lowered budgets (ADR-1374
    /// decision 3): the same catalog, fetchers, limiter, and fan-out
    /// contexts, with `config`'s three budget fields replaced by
    /// [`RequestBudgets::clamp`]'s output.
    ///
    /// Substituting the config rather than threading an extra parameter is
    /// what makes every enforcement site read the effective budget without
    /// each one having to consult a second value: `admit`, the three
    /// bytes-scanned checks, and the request-budget check all already read
    /// `self.config`. The clone is cheap and shares state by construction:
    /// [`SegmentFetcher`] and [`LogSegmentFetcher`] both share their cache
    /// and their [`GetLimiter`] across clones, so a scoped engine draws
    /// permits from the same limiter and hits the same cache entries as the
    /// engine it came from. It must stay that way; a fetcher clone that
    /// forked its limiter would turn one query's budget scope into a second
    /// concurrency allowance.
    fn scoped_to(&self, budgets: &RequestBudgets) -> QueryEngine {
        QueryEngine {
            catalog: Arc::clone(&self.catalog),
            fetcher: self.fetcher.clone(),
            log_fetcher: self.log_fetcher.clone(),
            get_limiter: Arc::clone(&self.get_limiter),
            memory_budget: Arc::clone(&self.memory_budget),
            config: budgets.clamp(&self.config).applied_to(&self.config),
            distributed: self.distributed.clone(),
            federation: self.federation.clone(),
            live_usage: self.live_usage.clone(),
            read_gate: self.read_gate.clone(),
            series_route: self.series_route,
            clock: Arc::clone(&self.clock),
            timings: self.timings.clone(),
            resolved_lanes: self.resolved_lanes,
        }
    }

    /// This engine, registering every lane's and every attempt's accounting
    /// handle with `live` before that lane issues a store call.
    ///
    /// The caller keeps `live` and can read it at any instant, including from
    /// a drop guard after the query's future was dropped, which is the one
    /// path that has no [`QueryStats`] to read a spend from. Without it a
    /// cancelled PromQL, metadata, or analytics query records a spend of zero
    /// no matter how many objects it had already fetched. `live` sums the
    /// handles, so one engine handed to a multi-selector metadata request
    /// reports every selector's spend and not only the last one's.
    ///
    /// The clone shares state exactly as [`Self::scoped_to`]'s does: same
    /// catalog, same fetchers, same [`GetLimiter`]. Handing a request-scoped
    /// engine to `instant_with_budgets` and friends keeps working, because
    /// `scoped_to` carries the live view through.
    pub fn with_live_usage(&self, live: &LiveQueryAccounting) -> QueryEngine {
        QueryEngine {
            catalog: Arc::clone(&self.catalog),
            fetcher: self.fetcher.clone(),
            log_fetcher: self.log_fetcher.clone(),
            get_limiter: Arc::clone(&self.get_limiter),
            memory_budget: Arc::clone(&self.memory_budget),
            config: self.config,
            distributed: self.distributed.clone(),
            federation: self.federation.clone(),
            live_usage: Some(live.clone()),
            read_gate: self.read_gate.clone(),
            series_route: self.series_route,
            clock: Arc::clone(&self.clock),
            timings: self.timings.clone(),
            resolved_lanes: self.resolved_lanes,
        }
    }

    /// The [`GetLimiter`] this engine's `fetcher` and `log_fetcher` currently
    /// share. Test-only: production code has no reason to reach behind the
    /// engine at its fetchers' shared limiter, only to replace it wholesale
    /// via [`Self::with_get_limiter`].
    #[cfg(test)]
    fn get_limiter_for_test(&self) -> &Arc<GetLimiter> {
        &self.get_limiter
    }

    /// The [`ravel_memory::MemoryBudget`] this engine's `fetcher` and
    /// `log_fetcher` currently share. Test-only, same rationale as
    /// [`Self::get_limiter_for_test`].
    #[cfg(test)]
    fn memory_budget_for_test(&self) -> &Arc<ravel_memory::MemoryBudget> {
        &self.memory_budget
    }

    /// Evaluates `query` as an instant query, returning its value paired with
    /// the [`Coverage`] that value was computed over.
    ///
    /// The `Coverage` is not optional: ADR-0071's "partial results are
    /// consent-gated and envelope-visible" amendment (decision 4) requires that
    /// no public entry point hand a caller a result which compiles away its
    /// coverage. A caller that does not care must bind the coverage to a name,
    /// so that ignoring it is a decision review can see. The coverage is
    /// derived by [`Coverage::from_stats`] from the same [`QueryStats`]
    /// [`Self::instant_with_stats`] returns, so this wrapper computes nothing
    /// new; it only refuses to drop what the fan-out already recorded.
    pub async fn instant(
        &self,
        tenant_hash: TenantHash,
        query: &str,
        t_ms: i64,
        min_tokens: &[CommitToken],
        now_ns: i64,
        deadline: Duration,
    ) -> Result<(Value, Coverage), QueryError> {
        let (value, stats) = self
            .instant_with_stats(tenant_hash, query, t_ms, min_tokens, now_ns, deadline)
            .await?;
        Ok((value, Coverage::from_stats(&stats)))
    }

    /// Same as [`Self::instant`], returning this query's full segment counters
    /// instead of just the [`Coverage`] derived from them. This is the source
    /// for the wire rendering, and its signature is unchanged by the ADR-0071
    /// amendment.
    pub async fn instant_with_stats(
        &self,
        tenant_hash: TenantHash,
        query: &str,
        t_ms: i64,
        min_tokens: &[CommitToken],
        now_ns: i64,
        deadline: Duration,
    ) -> Result<(Value, QueryStats), QueryError> {
        let (value, _annotations, stats) = self
            .instant_with_stats_annotated(tenant_hash, query, t_ms, min_tokens, now_ns, deadline)
            .await?;
        Ok((value, stats))
    }

    /// Same as [`Self::instant_with_stats`], additionally returning the
    /// evaluation [`Annotations`] (Prometheus' separate `warnings` and
    /// `infos`). The HTTP query handlers use this so both fields reach the
    /// response envelope; the stats-only and value-only wrappers discard the
    /// annotations.
    pub async fn instant_with_stats_annotated(
        &self,
        tenant_hash: TenantHash,
        query: &str,
        t_ms: i64,
        min_tokens: &[CommitToken],
        now_ns: i64,
        deadline: Duration,
    ) -> Result<(Value, Annotations, QueryStats), QueryError> {
        let query_deadline = QueryDeadline::from_entry(now_ns, deadline);
        let outcome = tokio::time::timeout(
            deadline,
            self.instant_inner(tenant_hash, query, t_ms, min_tokens, now_ns, query_deadline),
        )
        .await;
        unify_deadline(outcome, deadline)
    }

    /// [`Self::instant_with_stats_annotated`] under one request's
    /// caller-supplied budgets (ADR-1374 decision 3).
    ///
    /// `budgets` can only LOWER this engine's configured ceilings; see
    /// [`RequestBudgets::clamp`]. `None` delegates to
    /// [`Self::instant_with_stats_annotated`] unchanged, which is what every
    /// HTTP handler passes: the agent surface (#1381) is the caller that
    /// supplies budgets.
    #[allow(clippy::too_many_arguments)]
    pub async fn instant_with_budgets(
        &self,
        tenant_hash: TenantHash,
        query: &str,
        t_ms: i64,
        min_tokens: &[CommitToken],
        now_ns: i64,
        deadline: Duration,
        budgets: Option<&RequestBudgets>,
    ) -> Result<(Value, Annotations, QueryStats), QueryError> {
        match budgets {
            None => {
                self.instant_with_stats_annotated(
                    tenant_hash,
                    query,
                    t_ms,
                    min_tokens,
                    now_ns,
                    deadline,
                )
                .await
            }
            Some(budgets) => {
                self.scoped_to(budgets)
                    .instant_with_stats_annotated(
                        tenant_hash,
                        query,
                        t_ms,
                        min_tokens,
                        now_ns,
                        deadline,
                    )
                    .await
            }
        }
    }

    async fn instant_inner(
        &self,
        tenant_hash: TenantHash,
        query: &str,
        t_ms: i64,
        min_tokens: &[CommitToken],
        now_ns: i64,
        query_deadline: QueryDeadline,
    ) -> Result<(Value, Annotations, QueryStats), QueryError> {
        let t_ns = ms_to_ns(t_ms)?;
        let plans = plan_selectors(query, t_ms, t_ms)?;
        let eval_window = EvalWindow::Instant { t_ns };
        let (source, stats) = self
            .prefetch(
                tenant_hash,
                &plans,
                &eval_window,
                min_tokens,
                now_ns,
                query_deadline,
            )
            .await?;
        self.enter_stage(QueryStage::Evaluate);
        let evaluator = self.evaluator(query_deadline)?;
        let span = tracing::debug_span!("evaluate", eval_kind = "instant");
        let (value, annotations) = self
            .evaluate(source, query, move |source, query| {
                span.in_scope(|| evaluator.eval_instant_annotated(source, query, t_ms))
            })
            .await?;
        Ok((value, annotations, stats))
    }

    /// Evaluates `query` as a range query, returning its value paired with the
    /// [`Coverage`] that value was computed over. Same contract as
    /// [`Self::instant`]: the coverage cannot be dropped silently (ADR-0071
    /// amendment decision 4), and it is derived by [`Coverage::from_stats`] from
    /// the [`QueryStats`] [`Self::range_with_stats`] already produces.
    #[allow(clippy::too_many_arguments)]
    pub async fn range(
        &self,
        tenant_hash: TenantHash,
        query: &str,
        start_ms: i64,
        end_ms: i64,
        step_ms: i64,
        min_tokens: &[CommitToken],
        now_ns: i64,
        deadline: Duration,
    ) -> Result<(Value, Coverage), QueryError> {
        let (value, stats) = self
            .range_with_stats(
                tenant_hash,
                query,
                start_ms,
                end_ms,
                step_ms,
                min_tokens,
                now_ns,
                deadline,
            )
            .await?;
        Ok((value, Coverage::from_stats(&stats)))
    }

    /// Same as [`Self::range`], returning this query's full segment counters
    /// instead of just the [`Coverage`] derived from them. This is the source
    /// for the wire rendering, and its signature is unchanged by the ADR-0071
    /// amendment.
    #[allow(clippy::too_many_arguments)]
    pub async fn range_with_stats(
        &self,
        tenant_hash: TenantHash,
        query: &str,
        start_ms: i64,
        end_ms: i64,
        step_ms: i64,
        min_tokens: &[CommitToken],
        now_ns: i64,
        deadline: Duration,
    ) -> Result<(Value, QueryStats), QueryError> {
        let (value, _annotations, stats) = self
            .range_with_stats_annotated(
                tenant_hash,
                query,
                start_ms,
                end_ms,
                step_ms,
                min_tokens,
                now_ns,
                deadline,
            )
            .await?;
        Ok((value, stats))
    }

    /// Same as [`Self::range_with_stats`], additionally returning the
    /// evaluation [`Annotations`] (Prometheus' separate `warnings` and
    /// `infos`), for the HTTP range-query handler's response envelope.
    #[allow(clippy::too_many_arguments)]
    pub async fn range_with_stats_annotated(
        &self,
        tenant_hash: TenantHash,
        query: &str,
        start_ms: i64,
        end_ms: i64,
        step_ms: i64,
        min_tokens: &[CommitToken],
        now_ns: i64,
        deadline: Duration,
    ) -> Result<(Value, Annotations, QueryStats), QueryError> {
        let (value, annotations, stats) = self
            .range_hist_with_stats_annotated(
                tenant_hash,
                query,
                start_ms,
                end_ms,
                step_ms,
                min_tokens,
                now_ns,
                deadline,
            )
            .await?;
        Ok((range_value_into_value(value), annotations, stats))
    }

    /// Same as [`Self::range_with_stats_annotated`], but the matrix result is a
    /// histogram-aware [`RangeValue`] carrying per-step native-histogram
    /// elements alongside floats (ADR-0108 decision 9), the form the HTTP
    /// range renderer needs to emit Prometheus' `histograms` field. The
    /// float-only [`Self::range_with_stats_annotated`] is the thin wrapper that
    /// projects histogram elements away for callers that only render floats.
    #[allow(clippy::too_many_arguments)]
    pub async fn range_hist_with_stats_annotated(
        &self,
        tenant_hash: TenantHash,
        query: &str,
        start_ms: i64,
        end_ms: i64,
        step_ms: i64,
        min_tokens: &[CommitToken],
        now_ns: i64,
        deadline: Duration,
    ) -> Result<(RangeValue, Annotations, QueryStats), QueryError> {
        let query_deadline = QueryDeadline::from_entry(now_ns, deadline);
        let outcome = tokio::time::timeout(
            deadline,
            self.range_inner(
                tenant_hash,
                query,
                start_ms,
                end_ms,
                step_ms,
                min_tokens,
                now_ns,
                query_deadline,
            ),
        )
        .await;
        unify_deadline(outcome, deadline)
    }

    /// [`Self::range_hist_with_stats_annotated`] under one request's
    /// caller-supplied budgets (ADR-1374 decision 3). Same contract as
    /// [`Self::instant_with_budgets`]: lowering only, and `None` is the
    /// existing method unchanged.
    #[allow(clippy::too_many_arguments)]
    pub async fn range_hist_with_budgets(
        &self,
        tenant_hash: TenantHash,
        query: &str,
        start_ms: i64,
        end_ms: i64,
        step_ms: i64,
        min_tokens: &[CommitToken],
        now_ns: i64,
        deadline: Duration,
        budgets: Option<&RequestBudgets>,
    ) -> Result<(RangeValue, Annotations, QueryStats), QueryError> {
        match budgets {
            None => {
                self.range_hist_with_stats_annotated(
                    tenant_hash,
                    query,
                    start_ms,
                    end_ms,
                    step_ms,
                    min_tokens,
                    now_ns,
                    deadline,
                )
                .await
            }
            Some(budgets) => {
                self.scoped_to(budgets)
                    .range_hist_with_stats_annotated(
                        tenant_hash,
                        query,
                        start_ms,
                        end_ms,
                        step_ms,
                        min_tokens,
                        now_ns,
                        deadline,
                    )
                    .await
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn range_inner(
        &self,
        tenant_hash: TenantHash,
        query: &str,
        start_ms: i64,
        end_ms: i64,
        step_ms: i64,
        min_tokens: &[CommitToken],
        now_ns: i64,
        query_deadline: QueryDeadline,
    ) -> Result<(RangeValue, Annotations, QueryStats), QueryError> {
        let eval_window = EvalWindow::range(start_ms, end_ms, step_ms)?;
        let plans = plan_selectors(query, start_ms, end_ms)?;
        let (source, stats) = self
            .prefetch(
                tenant_hash,
                &plans,
                &eval_window,
                min_tokens,
                now_ns,
                query_deadline,
            )
            .await?;
        self.enter_stage(QueryStage::Evaluate);
        let evaluator = self.evaluator(query_deadline)?;
        let span = tracing::debug_span!("evaluate", eval_kind = "range");
        let (value, annotations) = self
            .evaluate(source, query, move |source, query| {
                span.in_scope(|| {
                    evaluator.eval_range_hist_annotated(source, query, start_ms, end_ms, step_ms)
                })
            })
            .await?;
        Ok((value, annotations, stats))
    }

    /// Resolves the series (labels only, no samples) matching `matchers` in
    /// `window`, for the labels/label-values/series HTTP endpoints, returning
    /// them paired with the [`Coverage`] they were resolved over. Same contract
    /// as [`Self::instant`]: the coverage cannot be dropped silently (ADR-0071
    /// amendment decision 4), and it is derived by [`Coverage::from_stats`] from
    /// the [`QueryStats`] [`Self::resolve_series_with_stats`] already produces.
    pub async fn resolve_series(
        &self,
        tenant_hash: TenantHash,
        matchers: &[LabelMatcher],
        window: TimeRange,
        min_tokens: &[CommitToken],
        now_ns: i64,
        deadline: Duration,
    ) -> Result<(Vec<(SeriesId, LabelSet)>, Coverage), QueryError> {
        let (series, stats) = self
            .resolve_series_with_stats(tenant_hash, matchers, window, min_tokens, now_ns, deadline)
            .await?;
        Ok((series, Coverage::from_stats(&stats)))
    }

    /// Same as [`Self::resolve_series`], returning this query's full segment
    /// counters instead of just the [`Coverage`] derived from them. This is the
    /// source for the wire rendering, and its signature is unchanged by the
    /// ADR-0071 amendment.
    pub async fn resolve_series_with_stats(
        &self,
        tenant_hash: TenantHash,
        matchers: &[LabelMatcher],
        window: TimeRange,
        min_tokens: &[CommitToken],
        now_ns: i64,
        deadline: Duration,
    ) -> Result<(Vec<(SeriesId, LabelSet)>, QueryStats), QueryError> {
        self.resolve_series_until(
            tenant_hash,
            matchers,
            window,
            min_tokens,
            now_ns,
            deadline,
            deadline,
        )
        .await
    }

    /// [`Self::resolve_series_with_stats`] under one request's
    /// caller-supplied budgets (ADR-1374 decision 3). Same contract as
    /// [`Self::instant_with_budgets`]: lowering only, and `None` is the
    /// existing method unchanged.
    #[allow(clippy::too_many_arguments)]
    pub async fn resolve_series_with_budgets(
        &self,
        tenant_hash: TenantHash,
        matchers: &[LabelMatcher],
        window: TimeRange,
        min_tokens: &[CommitToken],
        now_ns: i64,
        deadline: Duration,
        budgets: Option<&RequestBudgets>,
    ) -> Result<(Vec<(SeriesId, LabelSet)>, QueryStats), QueryError> {
        self.resolve_series_within(
            tenant_hash,
            matchers,
            window,
            min_tokens,
            now_ns,
            deadline,
            deadline,
            budgets,
        )
        .await
    }

    /// [`Self::resolve_series_with_budgets`] for one of several resolves that
    /// share one request's deadline, the way the metadata endpoints resolve
    /// each `match[]` selector: the request entered at `now_ns` with
    /// `deadline`, and `remaining` of it is left. The resolve stops after
    /// `remaining`, its distributed and federated reads carry the request's
    /// own wall clock deadline `now_ns + deadline`, and a deadline error
    /// names `remaining`, the budget this resolve was given.
    #[allow(clippy::too_many_arguments)]
    pub async fn resolve_series_within(
        &self,
        tenant_hash: TenantHash,
        matchers: &[LabelMatcher],
        window: TimeRange,
        min_tokens: &[CommitToken],
        now_ns: i64,
        deadline: Duration,
        remaining: Duration,
        budgets: Option<&RequestBudgets>,
    ) -> Result<(Vec<(SeriesId, LabelSet)>, QueryStats), QueryError> {
        match budgets {
            None => {
                self.resolve_series_until(
                    tenant_hash,
                    matchers,
                    window,
                    min_tokens,
                    now_ns,
                    deadline,
                    remaining,
                )
                .await
            }
            Some(budgets) => {
                self.scoped_to(budgets)
                    .resolve_series_until(
                        tenant_hash,
                        matchers,
                        window,
                        min_tokens,
                        now_ns,
                        deadline,
                        remaining,
                    )
                    .await
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn resolve_series_until(
        &self,
        tenant_hash: TenantHash,
        matchers: &[LabelMatcher],
        window: TimeRange,
        min_tokens: &[CommitToken],
        now_ns: i64,
        deadline: Duration,
        remaining: Duration,
    ) -> Result<(Vec<(SeriesId, LabelSet)>, QueryStats), QueryError> {
        let wall_deadline = QueryDeadline::within(now_ns, deadline, remaining).wall;
        let outcome = tokio::time::timeout(
            remaining,
            self.resolve_series_inner(
                tenant_hash,
                matchers,
                window,
                min_tokens,
                now_ns,
                wall_deadline,
            ),
        )
        .await;
        unify_deadline(outcome, remaining)
    }

    async fn resolve_series_inner(
        &self,
        tenant_hash: TenantHash,
        matchers: &[LabelMatcher],
        window: TimeRange,
        min_tokens: &[CommitToken],
        now_ns: i64,
        wall_deadline: WallDeadline,
    ) -> Result<(Vec<(SeriesId, LabelSet)>, QueryStats), QueryError> {
        if let Some(metric) = log_series::log_metric_of(matchers) {
            return self
                .resolve_log_series_inner(tenant_hash, metric, matchers, window, min_tokens, now_ns)
                .await;
        }

        let name_filter = equality_name_filter(matchers);
        // Discovery does not push aggregation down (ADR-0103 is scalar-sample
        // pushdown), so it ignores the resolve's generation history.
        let attempt = |snapshot: Snapshot,
                       _generations: Vec<ShardGeneration>,
                       accounting: PhaseAccounting,
                       fold_lag: FoldLag,
                       _parts: Option<SnapshotParts>| async move {
            // The bytes-scanned budget (ADR-0061 decision 1) is enforced
            // inside `fetch_all_series`, once per completed segment fetch, so a
            // labels/series query that matches zero series still evaluates the
            // budget against every segment its snapshot actually fetched.
            let mut fetched = self
                .fetch_all_series(
                    tenant_hash,
                    &snapshot,
                    matchers,
                    &accounting,
                    self.config.max_bytes_scanned,
                    RequestBudget::new(self.config.max_s3_requests, fold_lag),
                )
                .await?;
            // Cross-cluster federation for the discovery path (ADR-0071): fan the same matchers and window out to every configured
            // remote through the SAME `Federation` coordinator the query path
            // uses, and union the returned series identities into the local
            // pool. Without a federation context this is a cheap empty result,
            // so a single-cluster deployment runs the byte-identical local
            // discovery path. Run after the local fetch (not concurrently) for
            // the same reason `prefetch` runs `federate_scalar` sequentially:
            // an `async_trait` remote fetch nested inside a fan-out combinator
            // makes the whole query future fail axum's `Handler` `Send` bound.
            //
            // `federate_discovery` takes the whole `PhaseAccounting` (not
            // just `.scan()`): it folds the remote's spend into the `scan`
            // sub-handle (issue #796 finding: federation is an opaque remote
            // fetch, not phase-splittable without a remote-side accounting
            // change), but its budget re-check needs `pooled()` to see the
            // local resolve/plan/probe spend `fetch_all_series` already
            // recorded too.
            let (fed_series, fed_warnings, fed_partial, fed_spend_folded) = self
                .federate_discovery(
                    tenant_hash,
                    matchers.to_vec(),
                    window,
                    &accounting,
                    fold_lag,
                    wall_deadline,
                )
                .await?;
            // Union local + remote identities into the one fold, so
            // `max_series` counts the combined set, mirroring the query path's
            // single post-federation merge. A `SeriesId` is a canonical
            // function of its labels, so cross-cluster duplicate identities
            // collapse cleanly here (the first copy is kept, and every copy
            // carries the same `LabelSet`) -- the sample-level tie-break
            // ambiguity documented at `is_greater` does not arise for
            // discovery, which enumerates identities and carries no per-sample
            // provenance.
            fetched.absorb(fed_series)?;
            Ok((
                (
                    fetched.into_series(),
                    fed_warnings,
                    fed_partial,
                    fed_spend_folded,
                ),
                FetchStats::default(),
            ))
        };

        // resolve_series never re-opens the snapshot's segments more than
        // once, unlike `prefetch`'s per-selector fan-out.
        let ((series, warnings, partial, excludes_spend), mut stats) = self
            .resolve_snapshot_with_retry(
                tenant_hash,
                Signal::Metrics,
                window,
                min_tokens,
                now_ns,
                name_filter.as_deref(),
                false, // names_only: discovery runs no dictionary probe.
                1,
                1,
                true,  // metadata_only: discovery never fetches pages.
                false, // with_parts: discovery routes nothing.
                attempt,
            )
            .await?;
        stats.partial = partial;
        stats.warnings = warnings;
        stats.estimate_excludes_spend = excludes_spend;
        stats.asked_remotes = self.reaches_remotes(tenant_hash);
        Ok((series, stats))
    }

    /// Discovery-path counterpart of the metrics branch above, for a
    /// `match[]` selector naming `ravel_log_lines`/`ravel_log_bytes`
    /// (ADR-1103). Resolves `Signal::Logs` directly with no name-postings
    /// filter, contributes each derived series' label set the same way a
    /// metrics series would (same erasure, same dedup-by-label-set via
    /// `build_series_by_id`), and never fans the selector to a remote
    /// cluster: a federated deployment gets a warning annotation instead,
    /// mirroring `prefetch`'s log lane rather than `federate_discovery`.
    async fn resolve_log_series_inner(
        &self,
        tenant_hash: TenantHash,
        metric: log_series::LogMetric,
        matchers: &[LabelMatcher],
        window: TimeRange,
        min_tokens: &[CommitToken],
        now_ns: i64,
    ) -> Result<(Vec<(SeriesId, LabelSet)>, QueryStats), QueryError> {
        let attempt = |snapshot: Snapshot,
                       _generations: Vec<ShardGeneration>,
                       accounting: PhaseAccounting,
                       fold_lag: FoldLag,
                       _parts: Option<SnapshotParts>| async move {
            let erasure = snapshot_erasure_predicates(&snapshot);
            let req = log_series::LogSeriesRequest {
                metric,
                matchers,
                window,
                erasure: &erasure,
                max_samples: self.config.max_samples,
                max_series: self.config.max_series,
                max_bytes_scanned: self.config.max_bytes_scanned,
                max_s3_requests: self.config.max_s3_requests,
                deadline: None,
            };
            let out = log_series::fetch_log_series(
                &self.log_fetcher,
                tenant_hash,
                &snapshot.segments,
                &req,
                &accounting,
            )
            .await
            .map_err(|err| self.map_log_series_error(err, fold_lag))?;

            // Keyed on the remotes THIS tenant reaches, not on the presence of a
            // federation context: a local tenant with no mapped remote runs a
            // fully local query, so telling it a log selector was not federated
            // describes a fan-out that was never going to happen.
            let mut warnings = Vec::new();
            if self
                .federation
                .as_ref()
                .is_some_and(|f| f.has_remotes_for(tenant_hash))
            {
                warnings.push(log_not_federated_warning(metric.name()));
            }

            let by_id = build_series_by_id(
                out.series
                    .into_iter()
                    .map(|s| (log_series_discovery_id(&s.labels), s.labels)),
                self.config.max_series,
            )?;
            Ok((
                (by_id.into_iter().collect::<Vec<_>>(), warnings, false),
                FetchStats::default(),
            ))
        };

        let ((series, warnings, partial), mut stats) = self
            .resolve_snapshot_with_retry(
                tenant_hash,
                Signal::Logs,
                window,
                min_tokens,
                now_ns,
                None,
                false, // names_only: log discovery runs no dictionary probe.
                1,
                1,
                true,  // metadata_only: log discovery never fetches pages.
                false, // with_parts: log discovery routes nothing.
                attempt,
            )
            .await?;
        stats.partial = partial;
        stats.warnings = warnings;
        Ok((series, stats))
    }

    /// Cross-cluster federation fan-out for the discovery path (ADR-0071): the `/api/v1/series`, `/api/v1/labels`, and
    /// `/api/v1/label/<name>/values` endpoints. Mirrors [`Self::federate_scalar`]
    /// but returns `(SeriesId, LabelSet)` identity pairs rather than sample runs,
    /// because discovery enumerates series, not samples.
    ///
    /// Routes through the SAME [`crate::distrib::Federation`] coordinator the
    /// query path uses -- there is no second federation path. `tenant_hash`
    /// therefore selects the remotes this local tenant may use
    /// ([`crate::distrib::RemoteCluster::tenant`]), so discovery cannot enumerate
    /// a remote tenant's label namespace for a local tenant holding no
    /// credential for it; a local tenant no remote names enumerates local series
    /// only. Each selected remote then resolves under ITS OWN tenant auth (the
    /// operator credential baked into the fetcher, never a wire `tenant_hash`
    /// and never a client credential),
    /// enforces its own admission/limits/erasure, and returns decoded series that
    /// this method unions into the local pool. `skip_unavailable`, the
    /// deduplicated skipped-cluster warnings, and the partial-coverage marker all
    /// come straight from the coordinator, identical to the query path.
    ///
    /// A named `async fn` for the same higher-ranked-`Send` reason as
    /// `federate_scalar`: `matchers`/`window` are owned so no borrow crosses the
    /// inner `SliceFetcher` await into the axum `Handler` future. No federation
    /// configured is a cheap empty result.
    async fn federate_discovery(
        &self,
        tenant_hash: TenantHash,
        matchers: Vec<LabelMatcher>,
        window: TimeRange,
        accounting: &PhaseAccounting,
        fold_lag: FoldLag,
        wall_deadline: WallDeadline,
    ) -> Result<(Vec<(SeriesId, LabelSet)>, Vec<String>, bool, bool), QueryError> {
        let mut series: Vec<(SeriesId, LabelSet)> = Vec::new();
        let Some(federation) = &self.federation else {
            return Ok((series, Vec::new(), false, false));
        };
        // Empty erasure and empty min-commit-tokens cross the boundary, exactly
        // as in `federate_scalar`: the remote resolves its own snapshot and
        // enforces its own erasure, and commit tokens are cluster-local (also
        // structurally preventing this cluster's tokens from leaking). The
        // operator credential is baked into the fetcher, so no client credential
        // is threaded here and the remote's tenant identity comes from its own
        // auth, never the wire. The remote's GETs land on the phases its slice
        // report names, as in `federate_scalar`.
        let outcome = federation
            .fetch(
                tenant_hash,
                Signal::Metrics,
                matchers,
                Vec::new(),
                window.start_ns,
                window.end_ns,
                Vec::new(),
                accounting.clone(),
                self.config,
                wall_deadline,
            )
            .await?;
        // Re-enforce the coordinator's bytes-scanned budget over the combined
        // local+remote spend now folded into `accounting`, identical to the
        // query path. `pooled()` (not just `.scan()`) so the local
        // fetch_all_series spend recorded on resolve/plan/probe is included.
        // A budget trip is never masked by skip_unavailable.
        if let Some(err) = bytes_scanned_exceeded(
            accounting.snapshot().pooled().total_s3_bytes(),
            self.config.max_bytes_scanned,
        ) {
            return Err(err);
        }
        // Re-enforce the coordinator's request budget the same way (ADR-0073
        // decision 3): a budget trip is never masked by skip_unavailable.
        if let Some(err) = segment_admission::request_budget_exceeded(
            accounting.snapshot().pooled().total_s3_requests(),
            RequestBudget::new(self.config.max_s3_requests, fold_lag),
        ) {
            return Err(err);
        }
        // The coordinator returns sample-bearing `FetchedSeriesSoa` runs
        // (discovery reuses the query coordinator, which has no labels-only
        // resolve scope); take only each run's series identity for enumeration.
        for run in outcome.series {
            for fs in run {
                series.push((fs.series_id, fs.labels));
            }
        }
        Ok((
            series,
            outcome.warnings,
            outcome.partial,
            outcome.spend_folded,
        ))
    }

    /// Prefetches every selector `plan_selectors` reported, for BOTH signals
    /// (ADR-1103 decision 4/5): metrics selectors run through
    /// [`Self::prefetch_metric_plans`] unchanged, and any `ravel_log_lines`/
    /// `ravel_log_bytes` selector (`log_series::log_metric_of`) runs on a
    /// separate lane that resolves `Signal::Logs` directly, never through
    /// distributed fan-out or federation, and spends only the query-wide
    /// budget the metrics lane left remaining. A query naming no log metric
    /// takes the metrics-only path with zero added cost or `Signal::Logs`
    /// resolves.
    async fn prefetch(
        &self,
        tenant_hash: TenantHash,
        plans: &[SelectorPlan],
        eval_window: &EvalWindow,
        min_tokens: &[CommitToken],
        now_ns: i64,
        query_deadline: QueryDeadline,
    ) -> Result<(MergedSource, QueryStats), QueryError> {
        if plans.is_empty() {
            return Ok((
                MergedSource {
                    series: Vec::new(),
                    histogram_series: Vec::new(),
                    log_series: Vec::new(),
                    precomputed_count: None,
                    _held: Vec::new(),
                },
                QueryStats::default(),
            ));
        }

        let metric_plans: Vec<SelectorPlan> = plans
            .iter()
            .filter(|p| log_series::log_metric_of(&p.matchers).is_none())
            .cloned()
            .collect();
        let log_plans: Vec<SelectorPlan> = plans
            .iter()
            .filter(|p| log_series::log_metric_of(&p.matchers).is_some())
            .cloned()
            .collect();

        let (mut source, mut stats) = self
            .prefetch_metric_plans(
                tenant_hash,
                &metric_plans,
                eval_window,
                min_tokens,
                now_ns,
                query_deadline.wall,
            )
            .await?;

        if log_plans.is_empty() {
            return Ok((source, stats));
        }

        let log_windows: Vec<TimeRange> = log_plans
            .iter()
            .map(|plan| selector_fetch_window(plan, eval_window))
            .collect::<Result<_, _>>()?;
        let log_padded = union_window(log_windows[0], &log_windows[1..]);

        // The log lane never retries on `NotFound` the way
        // `resolve_snapshot_with_retry` does for metrics: it runs strictly
        // after the metrics lane has already produced its result, so a
        // concurrent GC/compaction race here is the same
        // `SnapshotInvalidated` class of rare failure the metrics lane's own
        // second attempt exists to paper over, not a case worth duplicating
        // that machinery for.
        let log_accounting = self.promql_accounting();
        // Before the log lane's own resolve, for the reason the metrics lane
        // installs before its own: this lane spends through a handle of its
        // own, and a caller's future dropped inside the log resolve or the
        // log fetch below must still find these counters through the live
        // view. Without it a query naming only `ravel_log_lines` (ADR-1103)
        // never registers a handle at all and a cancellation records zero.
        self.install_live_usage(&log_accounting);
        self.enter_stage(QueryStage::Resolve);
        let ResolvedBounded {
            snapshot: log_snapshot,
            unfolded_segments_resolved: log_unfolded,
            // This lane's own resolve verdict: a log selector resolves a
            // second tail, and a refusal on this lane names that one
            // (ADR-1306 decision 6), never the metrics lane's.
            fold_lag,
            head: log_head,
            ..
        } = self
            .resolve_bounded(
                tenant_hash,
                Signal::Logs,
                log_padded,
                min_tokens,
                now_ns,
                None,
                false, // names_only: the log lane runs no dictionary probe.
                false, // with_parts: the log lane routes nothing here.
                log_accounting.resolve(),
            )
            .await?;
        self.enter_stage(QueryStage::Fetch);

        // Checked here, right after the log lane's own resolve returns, for
        // the same reason the metrics lane checks in `resolve_snapshot_with_retry`
        // do: a log selector whose snapshot resolves to zero segments never
        // reaches the incremental checks in the log fetch loop below.
        //
        // Combined with the metrics lane's own already-spent total
        // (`stats.phase_accounting`, populated by `prefetch_metric_plans`
        // above), not the log lane's total alone: the two lanes share ONE
        // query-wide `max_s3_requests` ceiling (the same reasoning
        // `requests_remaining` below applies to the log fetch loop itself),
        // so a metrics lane that already spent most of the budget must not
        // let the log lane's resolve alone re-check against the whole
        // ceiling as if the metrics spend never happened.
        let combined_requests_so_far = stats
            .phase_accounting
            .pooled()
            .total_s3_requests()
            .saturating_add(log_accounting.snapshot().pooled().total_s3_requests());
        if let Some(err) = segment_admission::request_budget_exceeded(
            combined_requests_so_far,
            RequestBudget::new(self.config.max_s3_requests, fold_lag),
        ) {
            return Err(err);
        }

        // ADR-1103 decision 4 step 4: a query with both a metrics and a log
        // selector must not spend two full `max_segments` budgets. Each
        // `resolve_bounded` call above already checked its OWN sealed-segment
        // count individually (`segment_admission::admit`); this adds the
        // cumulative check across both lanes, using each lane's total
        // resolved segment count (not just the sealed subset `admit` checks)
        // as a conservative approximation -- `resolve_bounded` does not
        // return the sealed/exempt split to its caller. The metrics term is
        // the count resolved before the key-index routes: `segments_fetched`
        // has the routes' pruned segments taken out, so they are added back.
        let metrics_resolved = stats
            .segments_fetched
            .saturating_add(stats.segments_pruned_by_label_index)
            .saturating_add(stats.segments_pruned_by_series_index);
        let total_segments = metrics_resolved + log_snapshot.segments.len() as u64;
        if total_segments as usize > self.config.max_segments {
            return Err(QueryError::TooManySegments {
                count: total_segments as usize,
                max: self.config.max_segments,
            });
        }

        let erasure = snapshot_erasure_predicates(&log_snapshot);

        // Remaining query-wide budget after the metrics lane's own spend
        // (ADR-1103 decision 4 step 4): a log lane spending a second full
        // budget would let a query with both selector kinds cost twice what
        // `EngineConfig` bounds it to.
        let samples_so_far: usize = source.series.iter().map(|s| s.samples.len()).sum::<usize>()
            + source
                .histogram_series
                .iter()
                .map(|s| s.samples.len())
                .sum::<usize>();
        let series_so_far = source.series.len() + source.histogram_series.len();
        let mut samples_remaining = self.config.max_samples.saturating_sub(samples_so_far);
        let mut series_remaining = self.config.max_series.saturating_sub(series_so_far);

        let scanned_so_far = stats.phase_accounting.pooled().total_s3_bytes();
        let bytes_remaining = match self.config.max_bytes_scanned {
            ByteLimit::Bounded(max) => ByteLimit::Bounded(max.saturating_sub(scanned_so_far)),
            ByteLimit::Unlimited => ByteLimit::Unlimited,
        };
        let requests_so_far = stats.phase_accounting.pooled().total_s3_requests();
        let requests_remaining = match self.config.max_s3_requests {
            RequestLimit::Bounded(max) => {
                RequestLimit::Bounded(max.saturating_sub(requests_so_far))
            }
            RequestLimit::Unlimited => RequestLimit::Unlimited,
        };

        // `bytes_remaining`/`requests_remaining` are the absolute ceiling for
        // the WHOLE log lane (every log plan below shares `log_accounting`,
        // so `fetch_log_series`'s own per-segment check sees each plan's
        // predecessor's spend too and naturally enforces the combined
        // budget). `samples_remaining`/`series_remaining` are plain counts
        // with no shared live accounting behind them, so they are reduced by
        // hand after each plan below -- otherwise two log selectors would
        // each see, and could each spend, the full remaining budget.
        let mut log_series_out: Vec<SeriesData> = Vec::new();
        // Indexes into `log_snapshot.segments`, unioned across the lane's
        // plans: every plan walks that same slice, and a segment one plan
        // prunes can be the one another plan fetches (issue #1228).
        let mut log_fetched_segments: HashSet<usize> = HashSet::new();
        let mut fed_metric_names: Vec<&'static str> = Vec::new();
        for plan in &log_plans {
            // `log_plans` was filtered by `log_metric_of(...).is_some()`
            // above, so this is always `Some`; the `continue` never fires but
            // keeps this loop panic-free rather than relying on that
            // invariant holding across future edits to the filter above.
            let Some(metric) = log_series::log_metric_of(&plan.matchers) else {
                continue;
            };
            let req = log_series::LogSeriesRequest {
                metric,
                matchers: &plan.matchers,
                window: log_padded,
                erasure: &erasure,
                max_samples: samples_remaining,
                max_series: series_remaining,
                max_bytes_scanned: bytes_remaining,
                max_s3_requests: requests_remaining,
                // The query's own deadline, not a fresh `Instant::now()` plus
                // the duration: a log fetch started late in the query must
                // stop where the query does (ADR-1133, clock-reading
                // amendment).
                deadline: Some(query_deadline.instant),
            };
            let out = log_series::fetch_log_series(
                &self.log_fetcher,
                tenant_hash,
                &log_snapshot.segments,
                &req,
                &log_accounting,
            )
            .await
            .map_err(|err| self.map_log_series_error(err, fold_lag))?;
            let out_samples: usize = out.series.iter().map(|s| s.samples.len()).sum();
            samples_remaining = samples_remaining.saturating_sub(out_samples);
            series_remaining = series_remaining.saturating_sub(out.series.len());
            log_fetched_segments.extend(out.fetched_segments);
            log_series_out.extend(out.series);
            if !fed_metric_names.contains(&metric.name()) {
                fed_metric_names.push(metric.name());
            }
        }

        source.log_series = log_series_out;
        let log_segments_fetched = log_fetched_segments.len() as u64;
        // The union counts each segment once however many plans fetched it,
        // so the rest of the resolved set is pruned and
        // `fetched + pruned == log_snapshot.segments.len()` for any plan
        // count. Every caller today passes the whole slice, so the union
        // cannot exceed its length; the subtraction saturates only so a
        // future caller unioning indexes from a subslice cannot wrap.
        // `log_snapshot.segments_pruned` is 0 for this lane (the resolve
        // passes no name filter, see `log_plan_class` below); adding it keeps
        // a future resolve-side prune from being dropped.
        let log_segments_pruned =
            (log_snapshot.segments.len() as u64).saturating_sub(log_segments_fetched);
        stats.segments_fetched += log_segments_fetched;
        stats.segments_pruned += log_segments_pruned + log_snapshot.segments_pruned;
        stats.phase_accounting =
            combine_phase_accounting(&stats.phase_accounting, &log_accounting.snapshot());
        stats.accounting = stats.phase_accounting.pooled();
        stats.estimate_excludes_spend = true;
        stats
            .resolved
            .extend(self.resolved_lane(Signal::Logs, &log_snapshot, log_head));

        // Fold the log lane's own io_shape contribution into the metrics
        // lane's, mirroring the `combine_phase_accounting` fold above. The
        // two lanes run STRICTLY SERIALLY, never alongside each other (see
        // the comment above `resolve_bounded` at the top of this function:
        // the log lane's resolve is only reached after the metrics lane's
        // `prefetch_metric_plans` call has already been awaited to
        // completion). Each field's combining rule follows from ONE
        // criterion, stated once so the three do not silently drift onto
        // three different unstated rules:
        // - `list_page_depth` and `service_batches` are both
        //   SERIALIZATION-ROUND counts: the number of sequential rounds a
        //   lane's own fan-out actually waited through (LIST pages one
        //   lane's resolve issued; concurrency-permit batches one lane's
        //   fetch was forced into). Because the two lanes run one after the
        //   other in wall-clock time with no overlap, the rounds a query
        //   waits through end-to-end are the metrics lane's rounds followed
        //   by the log lane's rounds -- genuinely additive, not a max: a
        //   query whose metrics lane paginated 4 LIST pages and whose log
        //   lane paginated 2 more waited through 6 serial pages, not 4, and
        //   the same reasoning applies unchanged to `service_batches`'s
        //   fetch-concurrency rounds.
        // - `dependency_depth` uses a DIFFERENT criterion: DATA
        //   independence, not serialization order. It measures the longest
        //   chain of stages where a later stage needs an earlier stage's
        //   bytes to know its own keys. The log lane's fetch chain needs no
        //   byte the metrics lane fetched to know its own segment keys, so
        //   the two chains are independent chains that merely happen to run
        //   one after the other -- across lanes this stays max-based,
        //   matching `dependency_depth`'s own definition, which a serial but
        //   data-independent pair of chains does not satisfy.
        // `unfolded_segments_resolved` IS additive (an exact total count
        // across both lanes' resolves, with no ambiguity about how the two
        // lanes' costs compose), and `unfolded_records_served_from_cache`
        // follows the same rule for the same reason: it is an exact count of
        // commit records served from cache during each lane's own resolve,
        // and the two lanes' resolves are distinct resolves against
        // (possibly) distinct commit records, so the query's total is the
        // sum, not a max.
        //
        // The log lane's `whole_object_threshold` is not reachable from
        // here (`BlockRangeFetcher::effective_whole_object_threshold` is
        // private and, unlike `SegmentFetcher`'s fixed field, scales
        // dynamically with `request_cost_bytes`); `DEFAULT_LOG_WHOLE_OBJECT_THRESHOLD`
        // is used as a structural approximation, so a log fetcher configured
        // with a non-default override can misclassify a segment's
        // dependency_depth here.
        let mut log_counts = IoShapeCounts {
            dependency_depth: stats.io_shape.dependency_depth,
            list_page_depth: 0,
            service_batches: 0,
        };
        let log_depth = log_snapshot
            .segments
            .iter()
            .map(|seg| {
                crate::io_shape::depth_for_object(
                    seg.object_size,
                    DEFAULT_LOG_WHOLE_OBJECT_THRESHOLD,
                )
            })
            .max()
            .unwrap_or(0);
        log_counts.record_dependency_chain(log_depth);
        log_counts.record_service_batches(crate::io_shape::service_batches(
            log_snapshot.segments.len() as u64,
            self.config.fetch_concurrency.max(1) as u64,
        ));
        log_counts.service_batches = stats
            .io_shape
            .service_batches
            .saturating_add(log_counts.service_batches);
        let log_resolve_snapshot = log_accounting.resolve().snapshot();
        let log_list_requests = log_resolve_snapshot.s3_requests(AccountedOp::List);
        log_counts.record_list_pages(log_list_requests.min(u64::from(u32::MAX)) as u32);
        log_counts.list_page_depth = stats
            .io_shape
            .list_page_depth
            .saturating_add(log_counts.list_page_depth);
        // The log lane's `resolve_bounded` call above always passes
        // `name_filter: None` (ADR-1103's log discovery has no name-postings
        // filter to prune against), so `Snapshot::segments_pruned` is
        // structurally always 0 for this lane regardless of how narrow the
        // resolved window actually is: `postings_ordinals_for_filter`'s
        // first line returns `None` immediately when there is no name
        // filter, so the pruning-count increment in
        // `SnapshotWindow::extract_into` is unreachable here. Reporting
        // `ExhaustiveScan` on that basis would be fabricated severity this
        // lane cannot actually back up, and letting it through
        // `merge_plan_class` would wrongly outrank a metrics lane that DID
        // classify itself correctly. `Unclassified` says plainly that this
        // crate cannot tell, for this lane, whether the fetch was pruned or
        // exhaustive.
        let log_plan_class = PlanClass::Unclassified;
        stats.io_shape = log_counts.into_shape(
            stats.io_shape.unfolded_segments_resolved + log_unfolded,
            stats.io_shape.unfolded_records_served_from_cache
                + log_resolve_snapshot.commit_record_cache_hits,
            crate::io_shape::merge_plan_class(stats.io_shape.plan_class, log_plan_class),
        );

        // ADR-1103 decision 5: a federated query answers a log selector
        // locally only, never fanning it to a remote cluster; the client is
        // told so via the same `warnings` channel `federate_scalar` already
        // populates for a skipped remote. Keyed on the remotes THIS tenant
        // reaches: for a tenant with no mapped remote the whole query is local
        // and there is no fan-out to have excluded the log selector from.
        if self
            .federation
            .as_ref()
            .is_some_and(|f| f.has_remotes_for(tenant_hash))
        {
            for name in fed_metric_names {
                stats.warnings.push(log_not_federated_warning(name));
            }
        }

        Ok((source, stats))
    }

    /// Prefetches every metrics selector `plan_selectors` reported: one
    /// shared snapshot resolved against the union of every selector's own
    /// fetch window (`padded_range`, docs/query-engine.md), then one
    /// concurrency-bounded, independently budget-checked fetch+merge per
    /// selector's own matchers against that snapshot. A selector's fetch
    /// only prunes by its own matchers server-side; a later
    /// `SeriesSource::query` call still clips to its own window, so
    /// combining every selector's already-merged series into one flat
    /// source is correct regardless of how widely the selectors' windows
    /// or matchers differ. An empty plan list (no metrics selector in the
    /// query -- a bare scalar/string literal, or a query naming only log
    /// metrics) skips storage entirely and issues zero `Signal::Metrics`
    /// resolves. `wall_deadline` is the query's [`QueryDeadline::wall`],
    /// threaded to the distributed fan-out as every fragment capability's
    /// expiry; the local path does not read it.
    async fn prefetch_metric_plans(
        &self,
        tenant_hash: TenantHash,
        plans: &[SelectorPlan],
        eval_window: &EvalWindow,
        min_tokens: &[CommitToken],
        now_ns: i64,
        wall_deadline: WallDeadline,
    ) -> Result<(MergedSource, QueryStats), QueryError> {
        if plans.is_empty() {
            return Ok((
                MergedSource {
                    series: Vec::new(),
                    histogram_series: Vec::new(),
                    log_series: Vec::new(),
                    precomputed_count: None,
                    _held: Vec::new(),
                },
                QueryStats::default(),
            ));
        }

        let windows: Vec<TimeRange> = plans
            .iter()
            .map(|plan| selector_fetch_window(plan, eval_window))
            .collect::<Result<_, _>>()?;
        let padded = union_window(windows[0], &windows[1..]);

        let name_filter = shared_equality_name_filter(plans);
        // Only a statement whose positive equalities are all names reads the
        // resolve's postings-filtered set (the dictionary probe's gate), so
        // every other statement skips building it.
        let names_only = only_name_equalities(plans);
        let max_series = self.config.max_series;
        let max_samples = self.config.max_samples;
        let max_bytes_scanned = self.config.max_bytes_scanned;
        let max_s3_requests = self.config.max_s3_requests;
        let concurrency = self.config.promql_fetch_fanout().max(1);
        // One independent fetch per selector against the same snapshot
        // (below): an N-selector query re-opens every snapshot segment up to
        // N times in the worst case (no shared matcher set), so the
        // pre-fetch cost estimate must scale by this same factor to stay a
        // genuine upper bound. Deliberately NOT deduplicated by matcher
        // equality: `estimate_cost` is an upper envelope (like every other
        // term it computes), so over-counting a query whose plans happen to
        // share a matcher set is a legitimate conservative slop, not a bug.
        let fetch_multiplier = plans.len() as u64;
        // The fan-out `service_batches` actually measures (`io_shape.rs`'s
        // doc comment: "a LOWER bound on the serial service rounds this
        // query's per-segment fan-out needed") is real, not an envelope, for an
        // unrouted query: the
        // `attempt` closure below fetches exactly one distinct matcher set's
        // segments per pass (`distinct_plans_by_matcher`, same dedup the
        // closure's own `distinct_plans` uses), so `up + up offset 5m` --
        // two plans, one distinct matcher set -- runs as ONE fetch pass over
        // the snapshot, not two. Using `fetch_multiplier` here as well (the
        // upper-envelope, undeduplicated count) would report a round count
        // the fan-out never actually needed. Both figures are computed over
        // the whole resolved snapshot, before the label-value route runs:
        // when the route prunes, a pass reads only its plan's surviving
        // segments, so `service_batches` can then exceed the rounds the
        // routed fetch needed and is not a lower bound for that query, and
        // the estimate does not count the route's leaf GETs.
        let service_fetch_multiplier = distinct_plans_by_matcher(plans).len() as u64;
        // Captured by reference (like `plans`), so the `FnMut` attempt copies
        // the reference on each retry rather than moving the owned `Vec` out of
        // its environment. The per-plan futures below build owned pairs from it.
        let windows_ref = &windows;
        let attempt = |snapshot: Snapshot,
                       generations: Vec<ShardGeneration>,
                       accounting: PhaseAccounting,
                       fold_lag: FoldLag,
                       parts: Option<SnapshotParts>| async move {
            // Owned clones, not borrowed slice items: a closure capturing a
            // reference into `plans` through this combinator chain makes
            // rustc infer a fixed (non-higher-ranked) lifetime for the
            // closure, which later fails to unify with axum's `Handler`
            // blanket impl ("implementation of FnOnce is not general
            // enough") at the router call site in `http/mod.rs`. Cloning
            // each `SelectorPlan` into the future sidesteps that entirely.
            // Per-plan local result: the merged native-histogram series, the
            // page stats, and any honored ADR-0103 pushdown partials (`Some`
            // only for the single eligible matcher set; `None` for every other
            // plan). Every plan's scalar runs go into `scalar_fold`, below.
            type PerPlan = (
                Vec<HistogramSeriesData>,
                Vec<ravel_memory::Reservation>,
                FetchStats,
                Option<crate::distrib::PushedPartials>,
                bool,
            );
            // Two plans with equal `matchers` fetch byte-identical results
            // off the same snapshot: the fetch is matchers-only with no
            // per-plan window trim (this method's own doc comment), so its
            // output is a pure function of (snapshot, matchers). A query
            // whose plans share a matcher set (`up + up offset 5m`: same
            // selector, two `SelectorPlan`s with different `offset_ns`)
            // would otherwise pay for -- and account -- the same segment
            // fetch once per plan even though a cache/single-flight layer
            // underneath never re-hits the store for the repeat. Dedup by
            // matcher equality so each distinct matcher set is fetched,
            // decoded, and counted exactly once, however many plans
            // reference it -- `distinct_plans_by_matcher` is the same
            // dedup `service_fetch_multiplier` below was sized from, so the
            // two never drift onto two different notions of "distinct".
            let distinct_plans = distinct_plans_by_matcher(plans);
            // ADR-3694 decision 1 as amended for issue #3862: one gate per
            // distinct matcher set. For a statement whose only positive
            // equalities are names, the segments the name postings filtered
            // cannot miss in any dictionary and take the one-step probe;
            // every other segment, a recent one included, goes through its
            // plan's gate.
            accounting.dictionary_probe().arm(
                distinct_plans.iter().map(|plan| plan.matchers.as_slice()),
                concurrency,
                only_name_equalities(&distinct_plans),
            );
            // ADR-0103 eligibility gate, evaluated ONCE per query over the whole
            // resolved snapshot's segment set and the generation history THIS
            // resolve produced (never a per-matcher-set subset, never a
            // separately-read history). Passing a real federation reference
            // (not a hardcoded `None`) is load-bearing: `None` here would make
            // every federated query look eligible, the exact wrong-answer bug
            // decision 1(a) exists to prevent. The reference is filtered by the
            // remotes THIS tenant reaches, because that is the set `fetch`
            // dispatches to: a tenant with no mapped remote receives no remote
            // runs, so no local partial of its can be incomplete for one.
            let snapshot_eligible = crate::distrib::is_pushdown_eligible(
                self.federation
                    .as_deref()
                    .filter(|f| f.has_remotes_for(tenant_hash)),
                &snapshot.segments,
                &generations,
            );
            // The single matcher set (if any) that gets a `count_over_time`
            // partial-aggregate request, and the reduction window that request
            // carries. `None` unless exactly one plan is an eligible pushdown
            // candidate.
            let pushdown_target =
                count_over_time_pushdown_target(plans, eval_window, snapshot_eligible)?;
            // One scalar fold for the whole attempt: every selector's runs,
            // and the federation runs below, fold into it as each object's
            // fetch completes (issue #3747), so the caps and the budget charge
            // apply to the union and no object's decoded runs are held past
            // its own fold.
            let scalar_fold =
                std::sync::Mutex::new(ScalarFold::new(Arc::clone(&self.memory_budget), max_series));
            // ADR-3694 decision 3: before any segment is opened, each distinct
            // matcher set keeps only the segments none of its positive
            // equality values is routed away from. Every plan's segments come
            // from the one snapshot resolved over the padded union window.
            let leaf_requests_before = accounting
                .snapshot()
                .phase(QueryPhase::KeyIndex)
                .total_s3_requests();
            let mut routing = crate::timings::in_phase(
                accounting.timings(),
                QueryPhase::KeyIndex,
                self.route_metric_plans(
                    tenant_hash,
                    &snapshot,
                    parts.as_ref(),
                    &distinct_plans,
                    &accounting,
                ),
            )
            .await?;
            let plan_keeps = std::mem::take(&mut routing.plan_keeps);
            drop(parts);
            // The route's leaf GETs are charged before any segment fetch
            // runs, and a plan whose every segment was pruned runs no fetch
            // batch, so once the route has issued a leaf GET the budgets are
            // checked here as well as per batch. `estimate_cost` has no term
            // for those GETs, so a route that issued one also marks the
            // estimate as excluding spend.
            let routed = accounting.snapshot();
            let route_spent =
                routed.phase(QueryPhase::KeyIndex).total_s3_requests() > leaf_requests_before;
            if route_spent {
                if let Some(err) =
                    bytes_scanned_exceeded(routed.pooled().total_s3_bytes(), max_bytes_scanned)
                {
                    return Err(err);
                }
                if let Some(err) = segment_admission::request_budget_exceeded(
                    routed.pooled().total_s3_requests(),
                    RequestBudget::new(max_s3_requests, fold_lag),
                ) {
                    return Err(err);
                }
            }
            let plan_snapshots: Vec<Option<Snapshot>> = plan_keeps
                .iter()
                .map(|keep| {
                    keep.as_deref()
                        .filter(|keep| keep.iter().any(|kept| !kept))
                        .map(|keep| snapshot_subset(&snapshot, keep))
                })
                .collect();
            let results: Vec<Result<PerPlan, QueryError>> =
                stream::iter(distinct_plans.into_iter().zip(plan_snapshots))
                    .map(|(plan, routed)| {
                        let snapshot = &snapshot;
                        let accounting = &accounting;
                        let pushdown_target = &pushdown_target;
                        let scalar_fold = &scalar_fold;
                        async move {
                            let snapshot = routed.as_ref().unwrap_or(snapshot);
                            // ADR-0103 live: send the partial-aggregate request for
                            // the one eligible matcher set, `None` for every other
                            // plan. A worker that receives `Some(..)` returns ONLY
                            // the partial, no raw runs (`service.rs`'s
                            // `run_slice_metrics` pushdown branch).
                            // `MergedSource::query_precomputed_count` reads the
                            // partials back out, and a worker on another
                            // `PROTOCOL_VERSION` answers `Unsupported`, which
                            // degrades to a silent local fallback instead of a
                            // corrupt answer.
                            let partial_req: Option<pb::PartialAggregateRequest> =
                                pushdown_target.as_ref().and_then(|t| {
                                    (t.matchers == plan.matchers).then_some(
                                        pb::PartialAggregateRequest {
                                            want_count: true,
                                            want_min: false,
                                            want_max: false,
                                            reduce_start_ns: Some(t.reduce_start_ns),
                                            reduce_end_ns: Some(t.reduce_end_ns),
                                        },
                                    )
                                });
                            // A selector's segments carry scalar and/or
                            // native-histogram series; fetch both kinds (a series is
                            // one kind for its whole life, so the two sets never
                            // overlap). The two kinds come off each segment in one
                            // open+decode pass, not two independent
                            // segment opens.
                            // The bytes-scanned budget (ADR-0061 decision 1) is
                            // enforced inside `fetch_all_samples_and_histograms`
                            // itself, once per completed segment fetch, against the
                            // shared accounting handle every selector's concurrent
                            // fetch charges into -- so the budget bounds the whole
                            // query's scan and cancels it mid-fetch, not after the
                            // merge has already paid for every byte.
                            let mut histogram_fold =
                                HistogramFold::new(Arc::clone(&self.memory_budget), max_series);
                            let (page_stats, pushdown_partials, excludes_spend) = self
                                .fetch_samples_and_histograms_maybe_distributed(
                                    tenant_hash,
                                    snapshot,
                                    &plan.matchers,
                                    accounting,
                                    max_bytes_scanned,
                                    RequestBudget::new(max_s3_requests, fold_lag),
                                    wall_deadline,
                                    partial_req,
                                    scalar_fold,
                                    &mut histogram_fold,
                                )
                                .await?;
                            let mut histogram_held = histogram_fold.take_reservations();
                            let histograms =
                                histogram_fold.into_series(max_samples, &mut histogram_held)?;
                            Ok::<PerPlan, QueryError>((
                                histograms,
                                histogram_held,
                                page_stats,
                                pushdown_partials,
                                excludes_spend,
                            ))
                        }
                    })
                    .buffer_unordered(concurrency)
                    .collect()
                    .await;

            // Every distinct matcher set's scalar runs were folded into
            // `scalar_fold` as their objects completed; federation's runs join
            // it below, so the one fold unions across selectors, segments, AND
            // clusters under the one deterministic `is_greater` total order,
            // exactly as a single `merge_soa_runs` over the pooled runs would.
            // Two plans that select the same series decode byte-identical raw
            // runs (the decode is a pure function of segment bytes + series
            // id, no per-plan window trim; per-selector window clipping
            // happens downstream in `MergedSource::query`), so folding both is
            // loss-free -- documented in docs/query-engine.md. Each distinct
            // matcher set's histogram series go into one deduplicated map.
            //
            // Enforcement scope: because the runs share one fold, it enforces
            // `max_series` (as each new series arrives) and `max_samples` (when
            // the result is built) ONCE over the union of every selector's (and
            // every remote cluster's) runs. That makes the caps a query-wide
            // bound on the coordinator's peak memory, not a per-selector
            // budget: a multi-selector or federated query is bounded by the cap
            // as a whole rather than by cap-times-selectors. This is
            // intentional -- the caps exist to bound this process's memory for
            // the whole query -- and it is why the fold must be the one
            // reachable place the scalar caps are checked over raw runs
            // (histograms, folded per selector, check them per selector). A
            // pushed matcher set never enters the fold; its counts are added
            // to the fold's totals after `into_series`, below.
            let mut combined_histograms: HashMap<LabelSet, HistogramSeriesData> = HashMap::new();
            let mut page_stats = FetchStats::default();
            // At most one plan (the eligible pushdown target) yields honored
            // partials; every other yields `None`. Collect the one that did.
            let mut collected_pushdown: Option<crate::distrib::PushedPartials> = None;
            // Whether `accounting` now holds spend the snapshot's estimate does
            // not cover: the label-value route's leaf GETs, a distributed fetch
            // that fell back to a local re-fetch or folded a retried slice, or
            // a federated remote that answered (below).
            let mut excludes_spend = route_spent;
            let mut held: Vec<ravel_memory::Reservation> = Vec::new();
            for r in results {
                let (
                    histograms,
                    histogram_held,
                    per_plan_stats,
                    pushdown_partials,
                    plan_excludes_spend,
                ) = r?;
                held.extend(histogram_held);
                excludes_spend |= plan_excludes_spend;
                for series in histograms {
                    insert_or_union_histogram_series(&mut combined_histograms, series);
                }
                page_stats.raw_f64_pages += per_plan_stats.raw_f64_pages;
                page_stats.raw_f64_bytes += per_plan_stats.raw_f64_bytes;
                if let Some(partials) = pushdown_partials {
                    collected_pushdown = Some(partials);
                }
            }

            // Cross-cluster federation (ADR-0071): fan each
            // selector's matchers and window out to every configured remote
            // cluster and fold the returned runs into the same fold the local
            // fetch fed, so it unions across cluster boundaries exactly as it
            // unions across segments. Each remote
            // resolves its own snapshot and enforces its own
            // admission/limits/erasure, so the coordinator sends no erasure
            // predicates and no cluster-local commit tokens across the
            // boundary (the remote's tenant identity comes from its own auth
            // over the operator credential baked into the fetcher, never from
            // the wire and never a client credential). Run sequentially,
            // outside the `buffer_unordered` above: an `async_trait` fetch
            // future nested inside that combinator makes the whole query
            // future fail the higher-ranked `Send` bound axum's `Handler`
            // blanket impl requires.
            // Owned `(matchers, start, end)` tuples: the fan-out runs in a
            // named `async fn` (below), whose future is higher-ranked over its
            // input lifetimes; passing owned data avoids tying this query
            // future to the borrowed `plans` fn-param, which would fail axum's
            // `Handler` `Send` bound (the same reason the local fetch clones
            // each `SelectorPlan`).
            let fed_plans: Vec<(Vec<LabelMatcher>, i64, i64)> = plans
                .iter()
                .zip(windows_ref.iter())
                .map(|(plan, w)| (plan.matchers.clone(), w.start_ns, w.end_ns))
                .collect();
            // `federate_scalar` takes the whole `PhaseAccounting` (not just
            // `.scan()`): it folds the remote's spend into the `scan`
            // sub-handle (issue #796 finding: an opaque remote fetch has no
            // phase breakdown of its own), but its budget re-check needs
            // `pooled()` to see the local resolve/plan/probe spend too.
            let (fed_runs, fed_hist_runs, fed_stats, fed_warnings, fed_partial, fed_spend_folded) =
                self.federate_scalar(tenant_hash, fed_plans, &accounting, fold_lag, wall_deadline)
                    .await?;
            excludes_spend |= fed_spend_folded;
            // Bind the lock to its own statement so the guard is dropped
            // before the next await.
            let absorbed = {
                let mut fold = scalar_fold
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                fed_runs.into_iter().try_for_each(|runs| fold.absorb(runs))
            };
            absorbed?;
            // Merge every remote's native-histogram runs into the same
            // deduplicated pool the local per-selector histograms populated
            // (ADR-0096 decision 3 step 4): each remote resolved its own
            // snapshot and merged its own runs under the same provenance total
            // order, so per cluster we run the identical `merge_histogram_soa_runs`
            // and union by label set (issue #441: a same-label collision across
            // clusters now unions samples via `insert_or_union_histogram_series`,
            // matching the scalar pool's behavior -- scalars union samples under
            // a shared `SeriesId`, an unspecified per-timestamp winner but never
            // a dropped series -- instead of the previous `or_insert`, which kept
            // only the first cluster's series and dropped every other cluster's
            // samples for that label set whole).
            if !fed_hist_runs.is_empty() {
                let fed_histograms =
                    merge_histogram_soa_runs(fed_hist_runs, max_series, max_samples)?;
                for series in fed_histograms {
                    insert_or_union_histogram_series(&mut combined_histograms, series);
                }
            }
            // `fed_stats` is reported by a remote cluster over the wire, so a
            // buggy or hostile remote could report values that overflow a plain
            // `+=` (a debug-build panic, a release-build wrap). Saturate instead:
            // these are diagnostic page/byte counters, so pinning at u64::MAX is
            // correct and never affects query results.
            page_stats.raw_f64_pages = page_stats
                .raw_f64_pages
                .saturating_add(fed_stats.raw_f64_pages);
            page_stats.raw_f64_bytes = page_stats
                .raw_f64_bytes
                .saturating_add(fed_stats.raw_f64_bytes);

            self.enter_stage(QueryStage::Fold);
            let mut scalar_fold = scalar_fold
                .into_inner()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            held.extend(scalar_fold.take_reservations());
            let mut series = scalar_fold.into_series(max_samples, &mut held)?;
            // No other selector reads a series of the pushed matcher set
            // (`count_over_time_pushdown_target`), so its series and samples
            // never entered the fold, which the local route charges them to;
            // they are added to its totals here before the caps are checked
            // again.
            if let Some(pushed) = &collected_pushdown {
                if series.len().saturating_add(pushed.partials.len()) > max_series {
                    return Err(QueryError::TooManySeries {
                        count: max_series.saturating_add(1),
                        max: max_series,
                    });
                }
                let folded = series.iter().map(|s| s.samples.len() as u64).sum::<u64>();
                if folded.saturating_add(pushed.samples) > max_samples as u64 {
                    return Err(QueryError::TooManySamples {
                        count: max_samples.saturating_add(1),
                        max: max_samples,
                    });
                }
            }
            series.sort_by(|a, b| a.labels.iter().cmp(b.labels.iter()));
            let mut histogram_series: Vec<HistogramSeriesData> =
                combined_histograms.into_values().collect();
            histogram_series.sort_by(|a, b| a.labels.iter().cmp(b.labels.iter()));
            if let Some(timings) = &self.timings {
                let (pushed_series, pushed_samples) =
                    collected_pushdown.as_ref().map_or((0, 0), |pushed| {
                        (pushed.partials.len() as u64, pushed.samples)
                    });
                let scalar_samples = series.iter().map(|s| s.samples.len() as u64).sum::<u64>();
                let histogram_samples = histogram_series
                    .iter()
                    .map(|s| s.samples.len() as u64)
                    .sum::<u64>();
                timings.record_folded(
                    (series.len() as u64)
                        .saturating_add(pushed_series)
                        .saturating_add(histogram_series.len() as u64),
                    scalar_samples
                        .saturating_add(pushed_samples)
                        .saturating_add(histogram_samples),
                );
            }
            // Stash the collected pushdown count table iff a matcher set was
            // eligible AND its workers honored the request (`collected_pushdown`
            // is `Some`). An eligible query that fell back to raw fetch leaves
            // this `None`, so the raw `series` above are used instead. A
            // worker's `count: Some(0)` is a real, correctly-computed
            // zero-in-window count (`distrib/service.rs`'s reduction), not an
            // absent series -- `SeriesSource::query_precomputed_count`'s
            // contract (source.rs) requires the OPPOSITE of what this used to
            // do: a zero-count series must be DROPPED here so it never
            // becomes a phantom `0.0`-valued output row the raw path would
            // never have emitted (ADR-0103's amendment, "T4 must convert
            // `count: Some(0)` to 'no output sample for this series'").
            //
            // `MergedSource::query_precomputed_count` reads this field, so the
            // T4b fast path in `eval_call` fires for an eligible query.
            let precomputed_count = match (&pushdown_target, collected_pushdown) {
                (Some(target), Some(pushed)) => Some(PrecomputedCount {
                    matchers: target.matchers.clone(),
                    start_ns: target.reduce_start_ns,
                    end_ns: target.reduce_end_ns,
                    counts: sorted_pushdown_counts(pushed.partials),
                }),
                _ => None,
            };
            Ok((
                (
                    MergedSource {
                        series,
                        histogram_series,
                        // Task #6 (log-plan partitioning) fills this in from
                        // the log lane's own fetch, run outside this
                        // `attempt` closure.
                        log_series: Vec::new(),
                        precomputed_count,
                        _held: held,
                    },
                    fed_warnings,
                    fed_partial,
                    excludes_spend,
                    routing,
                ),
                page_stats,
            ))
        };

        let ((source, warnings, partial, excludes_spend, routing), mut stats) = self
            .resolve_snapshot_with_retry(
                tenant_hash,
                Signal::Metrics,
                padded,
                min_tokens,
                now_ns,
                name_filter.as_deref(),
                names_only,
                fetch_multiplier,
                service_fetch_multiplier,
                false, // metadata_only: this path fetches scalar/histogram pages.
                true,  // with_parts: the label-value route reads the parts.
                attempt,
            )
            .await?;
        stats.partial = partial;
        stats.warnings = warnings;
        stats.estimate_excludes_spend = excludes_spend;
        stats.asked_remotes = self.reaches_remotes(tenant_hash);
        stats.segments_pruned_by_label_index = routing.segments_pruned_by_label_index;
        stats.segments_pruned_by_series_index = routing.segments_pruned_by_series_index;
        stats.label_index_values = routing.values;
        stats.series_index = routing.series;
        stats.segments_fetched = stats
            .segments_fetched
            .saturating_sub(routing.segments_pruned_by_label_index)
            .saturating_sub(routing.segments_pruned_by_series_index);
        Ok((source, stats))
    }

    /// The label-value route (ADR-3694 decision 3, per-value routing
    /// amendment), [`route_values`](crate::key_index_route::route_values) on
    /// the metrics leaf field: for each of `plans`, `Some(keep)` parallel to
    /// `snapshot.segments` when the plan was routed, `None` when it reads the
    /// whole snapshot, and one entry per routing pass. Each distinct positive
    /// equality value, `__name__` included, is routed once as its own one-key
    /// set, and a plan drops a segment when any of its values routes it
    /// [`SegmentRoute::Pruned`](crate::key_index_route::SegmentRoute): the
    /// values are a conjunction, while one multi-key set prunes a part only
    /// when every key is absent. Blocks and Uncovered both keep the segment.
    /// Negative, regex and empty-value matchers route nothing, and a plan with
    /// no positive equality is not routed. Nothing is routed while the
    /// snapshot carries a pending erasure, when `parts` is `None`, or when no
    /// part a snapshot segment comes from carries a metrics leaf ref (a
    /// tenant folded without `metrics_label_index`), so such a query issues
    /// no leaf GET, settles no part and reports no pass. The value passes run
    /// at most `promql_fetch_fanout` at a time, the width the per-plan fetch
    /// passes that follow run at.
    ///
    /// The series route (ADR-4146 decision 3) runs first, through
    /// [`route_metric_statement`](crate::key_index_route::route_metric_statement):
    /// on a part carrying the series fields, a plan with two or more distinct
    /// positive equality pairs keeps the entries its series' classes name,
    /// and the label-value route runs only for the (plan, part) pairs the
    /// series route declined or did not route.
    async fn route_metric_plans(
        &self,
        tenant_hash: TenantHash,
        snapshot: &Snapshot,
        parts: Option<&SnapshotParts>,
        plans: &[SelectorPlan],
        accounting: &PhaseAccounting,
    ) -> Result<crate::key_index_route::MetricRouting, QueryError> {
        use crate::key_index_route::{
            MetricRouting, RouteError, ValueRouteInput, route_metric_statement,
        };
        let Some(parts) = parts else {
            return Ok(MetricRouting::unrouted(plans.len()));
        };
        // A `__name__` value is routed too, though the resolve's name
        // postings already pruned by it where they could: postings do not
        // cover every segment, and `shared_equality_name_filter` passes no
        // name at all when the selectors disagree on one, so a name pass can
        // prune segments the postings kept. It costs one pass of leaf GETs.
        let plan_values: Vec<Vec<(&str, &str)>> = plans
            .iter()
            .map(|plan| positive_equality_values(&plan.matchers))
            .collect();
        let reader = crate::fetcher::MetricLeafRangeReader::new(&self.fetcher, tenant_hash);
        let input = ValueRouteInput {
            catalog: &self.catalog,
            snapshot,
            parts,
            signal: Signal::Metrics,
            tenant_hash,
            field: ravel_catalog::METRICS_LABEL_VALUE_FIELD,
            accounting,
            reader: &reader,
            budget: &self.memory_budget,
            limits: ravel_catalog::KeyIndexLeafLimits::default(),
            concurrency: self.config.promql_fetch_fanout().max(1),
        };
        match route_metric_statement(input, &plan_values, self.series_route).await {
            Ok(routing) => Ok(routing),
            Err(RouteError::Isolation { source, .. }) => Err(source.into()),
            // The parts came from the same resolve as the snapshot, so a
            // mismatch is not expected; reading every segment stays exact.
            Err(RouteError::InvalidInput(reason)) => {
                tracing::warn!(%reason, "metrics key-index route skipped");
                Ok(MetricRouting::unrouted(plans.len()))
            }
        }
    }

    /// Whether a metrics read of `tenant_hash` fans out to a remote cluster.
    fn reaches_remotes(&self, tenant_hash: TenantHash) -> bool {
        self.federation
            .as_ref()
            .is_some_and(|federation| federation.has_remotes_for(tenant_hash))
    }

    /// A fresh accounting handle for one PromQL lane or attempt. Every PromQL
    /// read is [`AccessIntent::Interactive`]: a range query is a dashboard
    /// panel that will be asked for again, so its bytes belong in the
    /// protected region even when it reads a whole tenant. The handle carries
    /// this request's timings, so the fetches it is passed to charge their
    /// per-phase time there.
    fn promql_accounting(&self) -> PhaseAccounting {
        let accounting = PhaseAccounting::new().with_timings(self.timings.clone());
        accounting.set_access_intent(AccessIntent::Interactive);
        accounting
    }

    /// Register this lane's or attempt's accounting handle with the caller's
    /// live view, if it asked for one. The view sums every handle registered
    /// with it, so calling this once per handle is what makes the live figure
    /// the request's total rather than one lane's.
    fn install_live_usage(&self, accounting: &PhaseAccounting) {
        if let Some(live) = &self.live_usage {
            live.install(accounting);
        }
    }

    /// Resolves a snapshot, enforces `max_segments`, runs `attempt` once,
    /// and on a store `NotFound` (a pinned segment vanished under a
    /// concurrent GC/compaction) re-resolves and retries the whole query
    /// exactly once before giving up with `SnapshotInvalidated`
    /// (docs/catalog-and-mvcc.md).
    #[allow(clippy::too_many_arguments)]
    async fn resolve_snapshot_with_retry<T, F, Fut>(
        &self,
        tenant_hash: TenantHash,
        signal: Signal,
        window: TimeRange,
        min_tokens: &[CommitToken],
        now_ns: i64,
        name_filter: Option<&str>,
        // Whether every positive equality of the statement is a name
        // (`only_name_equalities`): only then does the resolve build the
        // postings-filtered set the dictionary probe's gate reads.
        names_only: bool,
        // Upper-envelope selector fan-out factor for `estimate_cost`
        // (`plans.len()`, undeduplicated -- see the comment above its
        // assignment in `prefetch_metric_plans`): legitimately over-counts
        // a query whose plans share a matcher set, since `estimate_cost` is
        // an upper bound by design.
        fetch_multiplier: u64,
        // The real per-distinct-matcher-set fan-out factor `io_shape`'s
        // `service_batches` scales by: the count of distinct matcher sets
        // the fetch fan-out actually issues one pass per
        // (`distinct_plans_by_matcher`), never larger than `fetch_multiplier`
        // and strictly smaller whenever two plans share a matcher set (`up +
        // up offset 5m`). `service_batches` documents itself as a lower
        // bound on the serial rounds the fan-out actually needed, so it must
        // use this deduplicated count rather than the upper-envelope one.
        service_fetch_multiplier: u64,
        // `QueryIoShape::plan_class` is decided before any segment is opened
        // (issue #1214): `true` for a discovery-only caller
        // (`resolve_series_inner`/`resolve_log_series_inner`, neither of
        // which reaches `fetch_pages`),
        // `false` for the metrics evaluation path, which then classifies by
        // the resolve's own pruning outcome below.
        metadata_only: bool,
        // Whether the resolve also returns the snapshot's parts (ADR-3692
        // decision 1), which the attempt then receives as `Some`.
        with_parts: bool,
        mut attempt: F,
    ) -> Result<(T, QueryStats), QueryError>
    where
        // The `FoldLag` is this attempt's own resolve verdict (ADR-1306
        // decision 6): a retry re-resolves, so the second attempt's fetches
        // are checked against the second resolve's tail, never the first's.
        // The parts, when asked for, come from the same resolve.
        F: FnMut(
            Snapshot,
            Vec<ShardGeneration>,
            PhaseAccounting,
            FoldLag,
            Option<SnapshotParts>,
        ) -> Fut,
        Fut: std::future::Future<Output = Result<(T, FetchStats), QueryError>>,
    {
        // The catalog term (ADR-0044 decision 3) is the same for both
        // attempts: `window` and `now_ns` do not change on retry, only the
        // snapshot resolve's outcome does.
        let catalog_requests = self.catalog.estimated_catalog_requests(window, now_ns);
        // The two bounds `io_shape`'s `service_batches` divides by: the
        // `buffer_unordered` width the fetch streams below are built with
        // (`promql_fetch_fanout`, ADR-1195) and the permit count of the one
        // `GetLimiter` every fetcher this engine owns draws from. Reading the
        // permits off the engine's own limiter rather than off a fetcher
        // keeps one source of truth for it under `with_get_limiter`.
        let concurrency = self.config.promql_fetch_fanout().max(1) as u64;
        let whole_object_threshold = self.fetcher.whole_object_threshold();
        let shared_get_permits = self.get_limiter.permits() as u64;
        // Fresh handle per attempt, created before `resolve_bounded` runs so
        // the same handle that goes on to fetch segments also receives
        // resolve's own catalog-side counters (ADR-0044 decision 1: "created
        // once per query" -- here, per the query attempt that wins). A
        // retried attempt re-resolves and re-fetches from scratch, so the
        // discarded first attempt's in-flight counts must not bleed into the
        // `QueryStats` the successful attempt reports. The live view is the
        // other side of that: it sums both attempts, because a caller that
        // cancelled after a retry started owes what both of them issued.
        let first_accounting = self.promql_accounting();
        // Before the resolve, not after it: a caller's future dropped during
        // the first catalog LIST must still find this attempt's counters
        // through the live view.
        self.install_live_usage(&first_accounting);
        self.enter_stage(QueryStage::Resolve);
        let ResolvedBounded {
            snapshot: first,
            generations: first_generations,
            unfolded_segments_resolved: first_unfolded,
            fold_lag: first_fold_lag,
            postings_filtered: first_postings_filtered,
            parts: first_parts,
            head: first_head,
        } = self
            .resolve_bounded(
                tenant_hash,
                signal,
                window,
                min_tokens,
                now_ns,
                name_filter,
                names_only,
                with_parts,
                first_accounting.resolve(),
            )
            .await?;
        // Checked here, right after the resolve returns, not only at the
        // segment-fetch boundaries below: a query whose snapshot resolves to
        // zero segments never reaches those checks, so a caller with a
        // lowered `max_s3_requests` (ADR-1374 decision 3) must still be
        // stopped from completing on the strength of the resolve's own
        // catalog requests alone.
        if let Some(err) = segment_admission::request_budget_exceeded(
            first_accounting.snapshot().pooled().total_s3_requests(),
            RequestBudget::new(self.config.max_s3_requests, first_fold_lag),
        ) {
            return Err(err);
        }
        let first_estimate = estimate_cost(&first, fetch_multiplier, catalog_requests);
        let first_segments = first.segments.len() as u64;
        let first_resolved = self.resolved_lane(signal, &first, first_head);
        let first_pruned = first.segments_pruned;
        let first_io_shape = io_shape_for_resolve(
            &first,
            metadata_only,
            whole_object_threshold,
            concurrency,
            service_fetch_multiplier,
            shared_get_permits,
            &first_accounting,
            first_unfolded,
        );
        first_accounting
            .dictionary_probe()
            .record_postings_filtered(first_postings_filtered);
        let first_levels = self.timings.as_ref().map(|_| snapshot_levels(&first));
        self.record_attempt_counts(first_levels, &first_estimate);
        let first_opened = OpenedSegmentsWriter::new(&first_accounting);
        self.enter_stage(QueryStage::Fetch);
        let first_outcome = attempt(
            first,
            first_generations,
            first_accounting.clone(),
            first_fold_lag,
            first_parts,
        )
        .await;
        drop(first_opened);
        match first_outcome {
            Err(QueryError::Fetch(FetchError::Store {
                source: StoreError::NotFound,
                ..
            })) => {
                let second_accounting = self.promql_accounting();
                self.install_live_usage(&second_accounting);
                self.enter_stage(QueryStage::Resolve);
                let ResolvedBounded {
                    snapshot: second,
                    generations: second_generations,
                    unfolded_segments_resolved: second_unfolded,
                    fold_lag: second_fold_lag,
                    postings_filtered: second_postings_filtered,
                    parts: second_parts,
                    head: second_head,
                } = self
                    .resolve_bounded(
                        tenant_hash,
                        signal,
                        window,
                        min_tokens,
                        now_ns,
                        name_filter,
                        names_only,
                        with_parts,
                        second_accounting.resolve(),
                    )
                    .await?;
                if let Some(err) = segment_admission::request_budget_exceeded(
                    second_accounting.snapshot().pooled().total_s3_requests(),
                    RequestBudget::new(self.config.max_s3_requests, second_fold_lag),
                ) {
                    return Err(err);
                }
                let second_estimate = estimate_cost(&second, fetch_multiplier, catalog_requests);
                let second_segments = second.segments.len() as u64;
                let second_resolved = self.resolved_lane(signal, &second, second_head);
                let second_pruned = second.segments_pruned;
                let second_io_shape = io_shape_for_resolve(
                    &second,
                    metadata_only,
                    whole_object_threshold,
                    concurrency,
                    service_fetch_multiplier,
                    shared_get_permits,
                    &second_accounting,
                    second_unfolded,
                );
                second_accounting
                    .dictionary_probe()
                    .record_postings_filtered(second_postings_filtered);
                let second_levels = self.timings.as_ref().map(|_| snapshot_levels(&second));
                self.record_attempt_counts(second_levels, &second_estimate);
                let second_opened = OpenedSegmentsWriter::new(&second_accounting);
                self.enter_stage(QueryStage::Fetch);
                let second_outcome = attempt(
                    second,
                    second_generations,
                    second_accounting.clone(),
                    second_fold_lag,
                    second_parts,
                )
                .await;
                drop(second_opened);
                match second_outcome {
                    Err(QueryError::Fetch(FetchError::Store {
                        source: StoreError::NotFound,
                        ..
                    })) => Err(QueryError::SnapshotInvalidated),
                    Ok((t, page_stats)) => Ok((
                        t,
                        QueryStats::new(
                            second_segments,
                            second_pruned,
                            page_stats,
                            &second_accounting,
                            second_estimate,
                            second_io_shape,
                            second_accounting.dictionary_probe().stats(),
                            second_resolved,
                        ),
                    )),
                    Err(other) => Err(other),
                }
            }
            Ok((t, page_stats)) => Ok((
                t,
                QueryStats::new(
                    first_segments,
                    first_pruned,
                    page_stats,
                    &first_accounting,
                    first_estimate,
                    first_io_shape,
                    first_accounting.dictionary_probe().stats(),
                    first_resolved,
                ),
            )),
            Err(other) => Err(other),
        }
    }

    /// A resolved attempt's snapshot levels and estimated segments, on this
    /// request's timings, before the attempt runs. The segments it opens are
    /// [`OpenedSegmentsWriter`]'s.
    fn record_attempt_counts(&self, levels: Option<(u64, u64)>, estimate: &CostEstimate) {
        if let (Some(timings), Some((l0_segments, l1_parts))) = (&self.timings, levels) {
            timings.record_snapshot_levels(l0_segments, l1_parts);
            timings.record_segments_predicted(estimate.segments);
        }
    }

    // The `catalog_resolve` span now lives on `Catalog::resolve_impl`
    // (crates/ravel-catalog/src/catalog.rs), so every caller of
    // `Catalog::resolve*` gets it, including ravel-sql's executor which calls
    // `resolve_pruned_with_accounting` directly and never reaches this wrapper
    // (ADR-0044 decision 5). Instrumenting here too would span a
    // resolve reached through ravel-query twice.
    #[allow(clippy::too_many_arguments)]
    async fn resolve_bounded(
        &self,
        tenant_hash: TenantHash,
        signal: Signal,
        window: TimeRange,
        min_tokens: &[CommitToken],
        now_ns: i64,
        name_filter: Option<&str>,
        names_only: bool,
        with_parts: bool,
        accounting: &QueryAccounting,
    ) -> Result<ResolvedBounded, QueryError> {
        // Both entry points return the shard-generation history THIS resolve
        // computed its scan set from (ADR-0103 decision 1(b)): the
        // pushdown eligibility gate reads exactly this copy, never a separately
        // re-read one, so a generation appended between two reads can never be
        // visible in the resolved segments while invisible to the gate.
        // With `with_parts`, the parts come from the same resolve as the
        // generations, so both read one scan set.
        let (snapshot, origins, generations, head, parts, resolve_parts) = if with_parts {
            let (snapshot, origins, generations, parts, resolve_parts) = self
                .catalog
                .resolve_pruned_with_parts_and_generations_timed(
                    &tenant_hash,
                    signal,
                    window,
                    min_tokens,
                    now_ns,
                    name_filter,
                    accounting,
                )
                .await?;
            let head = parts.head().copied();
            (
                snapshot,
                origins,
                generations,
                head,
                Some(parts),
                resolve_parts,
            )
        } else {
            let (snapshot, origins, generations, head, resolve_parts) = self
                .catalog
                .resolve_pruned_with_head_timed(
                    &tenant_hash,
                    signal,
                    window,
                    min_tokens,
                    now_ns,
                    name_filter,
                    accounting,
                )
                .await?;
            (snapshot, origins, generations, head, None, resolve_parts)
        };
        if let Some(timings) = &self.timings {
            timings.record_resolve_parts(resolve_parts);
        }
        // Sealed, below-watermark segments count against `max_segments`;
        // recent and token-resolved segments are exempt (ADR-0073 decision
        // 2). Their cost is bounded separately by the request budget
        // checked incrementally during fetch, below.
        segment_admission::admit(&snapshot, &origins, &self.config)?;
        // Exact count of segments this resolve took from the recent
        // (unfolded) listing path rather than a folded snapshot part
        // (`QueryIoShape::unfolded_segments_resolved`, issue #1214): gates a
        // downstream fold-benefit decision, so this must be the real count,
        // never an estimate.
        let unfolded_segments_resolved = crate::io_shape::count_unfolded_segments(&origins.origins);
        // Computed here, from the origins this resolve already produced and
        // the `now_ns` it resolved at, because this is the last point either
        // is in hand: a refusal downstream needs the tail to name fold lag
        // (ADR-1306 decision 6), and re-deriving it there would cost a store
        // request this seam already paid for.
        let fold_lag = segment_admission::resolved_fold_lag(
            &snapshot,
            &origins,
            now_ns,
            self.config.fold_lag_threshold(),
        );
        let postings_filtered = if names_only && snapshot.segments_pruned > 0 {
            snapshot
                .segments
                .iter()
                .zip(&origins.origins)
                .filter(|(_, origin)| **origin == SegmentOrigin::SealedBelowWatermark)
                .map(|(seg, _)| seg.data_object_key.clone())
                .collect()
        } else {
            std::collections::HashSet::new()
        };
        Ok(ResolvedBounded {
            snapshot,
            generations,
            unfolded_segments_resolved,
            fold_lag,
            postings_filtered,
            head: head.map_or(CatalogHead::None, CatalogHead::Read),
            parts,
        })
    }

    /// Maps a log lane failure onto the same [`QueryError`] variants the
    /// metrics fetch path returns, so the HTTP layer's status mapping and
    /// object-key redaction (`http/error.rs`) apply unchanged to a log
    /// selector. `Corrupt`/`Decode`/`UnknownStream` have no structurally
    /// matching `FetchError` variant available from this crate (adding one
    /// would touch `fetcher.rs`, out of this task's scope), so all three
    /// coarsen to `FetchError::Store` with a `StoreError::Corrupted` cause --
    /// the client-visible message becomes "unavailable" rather than
    /// "corrupt" for exactly those three cases, a deliberate scope trade-off
    /// flagged in the task report, not a silent behavior change.
    fn map_log_series_error(
        &self,
        err: log_series::LogSeriesError,
        // The log lane's own resolve verdict, so a request-budget trip inside
        // the log fetch names fold lag exactly as the metrics lane's does
        // (ADR-1306 decision 6). Every other variant ignores it.
        fold_lag: FoldLag,
    ) -> QueryError {
        match err {
            log_series::LogSeriesError::SamplesExceeded { count, max } => {
                QueryError::TooManySamples { count, max }
            }
            log_series::LogSeriesError::SeriesExceeded { count, max } => {
                QueryError::TooManySeries { count, max }
            }
            log_series::LogSeriesError::BytesScannedExceeded { scanned, max } => {
                QueryError::TooManyBytesScanned { scanned, max }
            }
            log_series::LogSeriesError::RequestsExceeded { requests, max } => {
                QueryError::RequestBudgetExceeded {
                    requests,
                    max,
                    fold_lag,
                }
            }
            log_series::LogSeriesError::DeadlineExceeded => QueryError::DeadlineExceeded {
                deadline: self.config.deadline,
            },
            log_series::LogSeriesError::Fetch(LogFetchError::Store { key, source }) => {
                QueryError::Fetch(FetchError::Store { key, source })
            }
            log_series::LogSeriesError::Fetch(LogFetchError::EtagChanged { key }) => {
                QueryError::Fetch(FetchError::EtagChanged { key })
            }
            log_series::LogSeriesError::Fetch(LogFetchError::Corrupt { key, source }) => {
                QueryError::Fetch(FetchError::Store {
                    key,
                    source: StoreError::Corrupted(source.to_string()),
                })
            }
            log_series::LogSeriesError::Fetch(LogFetchError::UnsupportedVersion {
                key,
                version,
            }) => QueryError::Fetch(FetchError::UnsupportedVersion { key, version }),
            log_series::LogSeriesError::Fetch(LogFetchError::FetchMemoryExhausted {
                requested,
                reserved,
                limit,
                cause,
            }) => QueryError::Fetch(FetchError::FetchMemoryExhausted {
                requested,
                reserved,
                limit,
                cause,
            }),
            // A carry paired with the wrong segment breaks the caller's
            // contract rather than the object: it surfaces as hard corruption
            // like `Corrupt`, never as a retryable store fault.
            log_series::LogSeriesError::Fetch(carry @ LogFetchError::CarryMismatch { .. }) => {
                let key = match &carry {
                    LogFetchError::CarryMismatch { key, .. } => key.clone(),
                    _ => String::new(),
                };
                QueryError::Fetch(FetchError::Store {
                    key,
                    source: StoreError::Corrupted(carry.to_string()),
                })
            }
            log_series::LogSeriesError::Decode(source) => QueryError::Fetch(FetchError::Store {
                key: String::new(),
                source: StoreError::Corrupted(source.to_string()),
            }),
            log_series::LogSeriesError::UnknownStream { stream_id } => {
                QueryError::Fetch(FetchError::Store {
                    key: format!("stream:{stream_id:?}"),
                    source: StoreError::Corrupted(format!(
                        "record's stream {stream_id:?} is not present in its segment's STREAM_DIR"
                    )),
                })
            }
        }
    }

    /// Fetches every matched series from each snapshot segment in a single
    /// open+decode pass per segment and folds its scalar runs into `scalar`
    /// and its native-histogram runs into `histograms` one page batch at a
    /// time, returning the per-segment `FetchStats` summed across the
    /// snapshot (ADR-0044). An L0 segment is one batch; an L1 part is one
    /// batch per group of whole series (ADR-3694, whole-series batch
    /// amendment), and each batch is folded before the next batch of that
    /// part reserves fetch memory. No batch's decoded runs outlive the fold
    /// that absorbs them, so the read holds one copy of each `(series, ts)`
    /// sample however many objects carry it, charged to the memory budget by
    /// the fold (issue #3747).
    #[allow(clippy::too_many_arguments)]
    async fn fetch_all_samples_and_histograms(
        &self,
        tenant_hash: TenantHash,
        snapshot: &Snapshot,
        matchers: &[LabelMatcher],
        accounting: &PhaseAccounting,
        max_bytes_scanned: ByteLimit,
        max_s3_requests: RequestBudget,
        scalar: &std::sync::Mutex<ScalarFold>,
        histograms: &mut HistogramFold,
    ) -> Result<FetchStats, QueryError> {
        let concurrency = self.config.promql_fetch_fanout().max(1);
        let matchers: Arc<Vec<LabelMatcher>> = Arc::new(matchers.to_vec());
        // Selective-erasure exclusion (ADR-0064 decision 2): drop erased
        // series/samples from each batch's decoded results, after the fetch
        // and after any cache tier the fetcher consulted, before they are
        // folded. A no-op when the snapshot carries no pending erasure
        // predicate.
        let erasure = snapshot_erasure_predicates(snapshot);
        let erasure = &erasure;
        let histograms = std::sync::Mutex::new(histograms);
        let histograms = &histograms;
        // The bytes-scanned (ADR-0061 decision 1) and request budgets are
        // checked after every batch, before it is folded, so a part that
        // overruns stops before its next batch's GET.
        let check_budgets = move || -> Result<(), QueryError> {
            if let Some(err) = bytes_scanned_exceeded(
                accounting.snapshot().pooled().total_s3_bytes(),
                max_bytes_scanned,
            ) {
                return Err(err);
            }
            if let Some(err) = segment_admission::request_budget_exceeded(
                accounting.snapshot().pooled().total_s3_requests(),
                max_s3_requests,
            ) {
                return Err(err);
            }
            Ok(())
        };
        let mut stream = stream::iter(snapshot.segments.iter().cloned())
            .map(|seg_ref| {
                let fetcher = self.fetcher.clone();
                let matchers = Arc::clone(&matchers);
                let accounting = accounting.clone();
                async move {
                    fetcher
                        .fetch_soa_and_histograms_into(
                            tenant_hash,
                            &seg_ref,
                            matchers.as_slice(),
                            &accounting,
                            |mut scalar_runs, mut histogram_runs| {
                                check_budgets()?;
                                if !erasure.is_empty() {
                                    crate::erasure::retain_series_soa(&mut scalar_runs, erasure);
                                    crate::erasure::retain_histogram_series(
                                        &mut histogram_runs,
                                        erasure,
                                    );
                                }
                                scalar
                                    .lock()
                                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                                    .absorb(scalar_runs)?;
                                histograms
                                    .lock()
                                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                                    .absorb(histogram_runs)?;
                                Ok::<(), QueryError>(())
                            },
                        )
                        .await
                }
            })
            .buffer_unordered(concurrency);
        let mut page_stats = FetchStats::default();
        // Consume the fetch fan-out one completed segment at a time so the
        // budgets can short-circuit here, at the stage that owns segment
        // concurrency, instead of after every segment has been drained (and
        // paid for). Returning early drops `stream`, which stops polling the
        // remaining segment fetch futures and cancels their in-flight GETs
        // cooperatively (proven by tests/bytes_scanned_budget.rs).
        while let Some(r) = stream.next().await {
            let stats = r?;
            page_stats.raw_f64_pages += stats.raw_f64_pages;
            page_stats.raw_f64_bytes += stats.raw_f64_bytes;
            check_budgets()?;
        }
        Ok(page_stats)
    }

    /// The distribution seam (ADR-0071). When this engine has a
    /// distributed context AND the pre-fetch cost estimate trips the gate, fan
    /// the snapshot out to slice workers; otherwise (the default, or a
    /// below-threshold query, or a worker that signalled a fall-back) run the
    /// byte-identical local [`Self::fetch_all_samples_and_histograms`].
    ///
    /// Both paths fold their runs into `scalar` and `histograms`. The
    /// distributed path's runs arrive with erasure already applied
    /// worker-side, so this method does not re-apply it. When
    /// `self.distributed` is `None` this is exactly a call to the local
    /// fetch, which is why an engine that never opts in behaves precisely as
    /// it did before this seam existed.
    #[allow(clippy::too_many_arguments)]
    async fn fetch_samples_and_histograms_maybe_distributed(
        &self,
        tenant_hash: TenantHash,
        snapshot: &Snapshot,
        matchers: &[LabelMatcher],
        accounting: &PhaseAccounting,
        max_bytes_scanned: ByteLimit,
        max_s3_requests: RequestBudget,
        wall_deadline: WallDeadline,
        partial_aggregate: Option<pb::PartialAggregateRequest>,
        scalar: &std::sync::Mutex<ScalarFold>,
        histograms: &mut HistogramFold,
    ) -> Result<
        (
            FetchStats,
            // `Some` only when a pushdown request was both sent AND honored by
            // the distributed workers (empty partials then mean a legitimate
            // zero-series answer, not a fallback). `None` whenever
            // the raw path ran -- no request, the cost gate declined to
            // distribute, or a worker forced a local fallback -- so the caller
            // never mistakes an eligible-but-fell-back query for a pushdown
            // result and must use the raw samples it also returned.
            Option<crate::distrib::PushedPartials>,
            // True when a distributed fetch folded worker spend and then fell
            // back to the local path, which fetches the same segments again,
            // or when a slice that answered carried the spend of its retried
            // or rerouted attempts: the snapshot's estimate counts each
            // segment fetch once.
            bool,
        ),
        QueryError,
    > {
        let want_pushdown = partial_aggregate.is_some();
        let mut fell_back = false;
        if let Some(distributed) = &self.distributed {
            // The cost gate reads the same estimate shape the engine already
            // computes (ADR-0044); a single per-segment pass (multiplier 1, no
            // catalog term) is the right coarse signal for "is this snapshot
            // big enough to distribute".
            let cost = estimate_cost(snapshot, 1, 0);
            if crate::distrib::partition::should_distribute(distributed.thresholds(), &cost) {
                // Noted before the slices are asked, so a slice fetch the
                // deadline cuts still reports its route; a fallback below
                // outranks it.
                self.note_route(if want_pushdown {
                    QueryRoute::Pushdown
                } else {
                    QueryRoute::Fanout
                });
                let erasure = snapshot_erasure_predicates(snapshot);
                if let Some((triple, pushed, carried_abandoned_spend)) = distributed
                    .fetch_reporting_carried_spend(
                        tenant_hash,
                        Signal::Metrics,
                        snapshot,
                        matchers,
                        &erasure,
                        accounting,
                        &self.config,
                        wall_deadline,
                        partial_aggregate,
                        self.timings.as_deref(),
                    )
                    .await?
                {
                    // Bytes-scanned enforcement is two-tiered (ADR-0071):
                    // slice-granularity short-circuit at the coordinator (it
                    // folds each slice's accounting as that slice completes and
                    // trips this budget before draining the rest) plus
                    // segment-granularity enforcement on each worker. This
                    // final re-check is a backstop against a worker that
                    // under-reports: it re-evaluates the same budget over the
                    // fully-folded accounting the distributed fetch returned.
                    if let Some(err) = bytes_scanned_exceeded(
                        accounting.snapshot().pooled().total_s3_bytes(),
                        max_bytes_scanned,
                    ) {
                        return Err(err);
                    }
                    if let Some(err) = segment_admission::request_budget_exceeded(
                        accounting.snapshot().pooled().total_s3_requests(),
                        max_s3_requests,
                    ) {
                        return Err(err);
                    }
                    let (scalar_runs, stats, histogram_runs) = triple;
                    // The coordinator returns every slice's runs at once
                    // (`distrib/mod.rs`), so this fold bounds what the merged
                    // result holds, not the slices' own peak.
                    for runs in scalar_runs {
                        scalar
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .absorb(runs)?;
                    }
                    for runs in histogram_runs {
                        histograms.absorb(runs)?;
                    }
                    // Distinguish "pushdown honored" (workers ran the partial
                    // request; `scalar` is empty and `pushed` is the answer,
                    // possibly zero series) from "no pushdown asked" (raw runs
                    // in `scalar`, `pushed` empty): only the former yields a
                    // pushdown result the caller may stash.
                    let pushdown = want_pushdown.then_some(pushed);
                    return Ok((stats, pushdown, carried_abandoned_spend));
                }
                // `None`: a worker asked for local fallback (version skew, a
                // histogram-bearing slice). Fall through to the local path.
                // The distributed attempt's real S3 spend was already folded
                // into `accounting` (ADR-0071: cost is exact and visible), so
                // the local path below re-enforces `max_bytes_scanned` against
                // a handle that carries the remote spend too. Consequence: a
                // fallback query can trip the byte budget with distribution
                // enabled where the identical query succeeds without it --
                // that is the true total cost, not a double-count.
                fell_back = true;
            }
        }
        self.note_route(if fell_back {
            QueryRoute::Fallback(FallbackReason::Unsupported)
        } else {
            QueryRoute::Local
        });
        let stats = self
            .fetch_all_samples_and_histograms(
                tenant_hash,
                snapshot,
                matchers,
                accounting,
                max_bytes_scanned,
                max_s3_requests,
                scalar,
                histograms,
            )
            .await?;
        // The local path has no worker to compute a partial: pushdown is a
        // distributed-only optimization, so an eligible query that does not trip
        // the cost gate (or a query with no distributed context at all) simply
        // fetches raw and returns no pushdown result.
        Ok((stats, None, fell_back))
    }

    /// Cross-cluster federation fan-out for the metrics path (ADR-0071, ADR-0096).
    ///
    /// Returns the remote scalar series runs (to be folded into the local
    /// sample fold, which keys by canonical `SeriesId` as [`merge_soa_runs`]
    /// does),
    /// the remote native-histogram series runs (merged per cluster and unioned
    /// into the local histogram pool, ADR-0096 decision 3 step 4), the folded
    /// remote `FetchStats`, the deduplicated `skip_unavailable` warnings,
    /// whether any cluster was skipped (partial coverage), and whether any
    /// remote's spend was folded into `accounting`
    /// ([`crate::distrib::FederationOutcome::spend_folded`]).
    ///
    /// This is a named `async fn` on purpose: its future is higher-ranked over
    /// its input lifetimes, so borrows taken across the inner `SliceFetcher`
    /// await stay encapsulated here instead of leaking into the generic
    /// snapshot-resolution future, which must satisfy axum's `Handler` `Send`
    /// bound. The `plan_matchers_windows` argument is owned for the same
    /// reason. No federation configured is a cheap empty result.
    #[allow(clippy::type_complexity)]
    async fn federate_scalar(
        &self,
        tenant_hash: TenantHash,
        plan_matchers_windows: Vec<(Vec<LabelMatcher>, i64, i64)>,
        accounting: &PhaseAccounting,
        fold_lag: FoldLag,
        wall_deadline: WallDeadline,
    ) -> Result<
        (
            Vec<Vec<FetchedSeriesSoa>>,
            Vec<Vec<FetchedHistogramSeries>>,
            FetchStats,
            Vec<String>,
            bool,
            bool,
        ),
        QueryError,
    > {
        let mut runs: Vec<Vec<FetchedSeriesSoa>> = Vec::new();
        let mut hist_runs: Vec<Vec<FetchedHistogramSeries>> = Vec::new();
        let mut stats = FetchStats::default();
        let mut warnings: Vec<String> = Vec::new();
        let mut partial = false;
        let mut spend_folded = false;
        let Some(federation) = &self.federation else {
            return Ok((runs, hist_runs, stats, warnings, partial, spend_folded));
        };
        for (matchers, start_ns, end_ns) in plan_matchers_windows {
            // `tenant_hash` selects which remotes this local tenant may use
            // before any is dialed, so a tenant with no mapped remote fans out
            // to nothing and receives nothing. Empty erasure and empty
            // min-commit-tokens cross the boundary: the remote resolves its own
            // snapshot and enforces its own erasure, and commit tokens are
            // cluster-local (also structurally prevents leaking this cluster's
            // tokens). The operator credential is baked into the fetcher, so no
            // client credential is threaded here.
            // Owned args (accounting is an `Arc` clone that folds into the same
            // handle) keep the fan-out future higher-ranked `Send`. The remote's
            // GETs land on the phases its slice report names.
            let outcome = federation
                .fetch(
                    tenant_hash,
                    Signal::Metrics,
                    matchers,
                    Vec::new(),
                    start_ns,
                    end_ns,
                    Vec::new(),
                    accounting.clone(),
                    self.config,
                    wall_deadline,
                )
                .await?;
            // Re-enforce the coordinator's bytes-scanned budget over the
            // combined local+remote spend now folded into `accounting`, so a
            // tight cap trips typed on the union of both clusters' frames AND
            // the local resolve/plan/probe/scan spend already recorded on the
            // phase handles this query attempt shares -- `pooled()` is required
            // here, not one phase's handle, or a local-heavy resolve/plan/probe
            // cost would be invisible to this check. A budget trip is never masked by
            // skip_unavailable.
            if let Some(err) = bytes_scanned_exceeded(
                accounting.snapshot().pooled().total_s3_bytes(),
                self.config.max_bytes_scanned,
            ) {
                return Err(err);
            }
            if let Some(err) = segment_admission::request_budget_exceeded(
                accounting.snapshot().pooled().total_s3_requests(),
                RequestBudget::new(self.config.max_s3_requests, fold_lag),
            ) {
                return Err(err);
            }
            // `outcome.stats` came back from a remote cluster over the wire;
            // saturate rather than `+=` so a remote reporting an overflowing
            // count cannot panic (debug) or wrap (release) this diagnostic
            // accumulator. Pinning at u64::MAX never affects query results.
            stats.raw_f64_pages = stats
                .raw_f64_pages
                .saturating_add(outcome.stats.raw_f64_pages);
            stats.raw_f64_bytes = stats
                .raw_f64_bytes
                .saturating_add(outcome.stats.raw_f64_bytes);
            partial |= outcome.partial;
            spend_folded |= outcome.spend_folded;
            for w in outcome.warnings {
                if !warnings.contains(&w) {
                    warnings.push(w);
                }
            }
            runs.extend(outcome.series);
            hist_runs.extend(outcome.histogram);
        }
        Ok((runs, hist_runs, stats, warnings, partial, spend_folded))
    }

    async fn fetch_all_series(
        &self,
        tenant_hash: TenantHash,
        snapshot: &Snapshot,
        matchers: &[LabelMatcher],
        accounting: &PhaseAccounting,
        max_bytes_scanned: ByteLimit,
        max_s3_requests: RequestBudget,
    ) -> Result<SeriesFold, QueryError> {
        let concurrency = self.config.promql_fetch_fanout().max(1);
        let matchers: Arc<Vec<LabelMatcher>> = Arc::new(matchers.to_vec());
        let mut fold = SeriesFold::new(Arc::clone(&self.memory_budget), self.config.max_series);
        let seen = fold.seen();
        let mut stream = stream::iter(snapshot.segments.iter().cloned())
            .map(|seg_ref| {
                let fetcher = self.fetcher.clone();
                let matchers = Arc::clone(&matchers);
                let accounting = accounting.clone();
                let seen = Arc::clone(&seen);
                async move {
                    let all_seen = move |ids: &[SeriesId]| {
                        let seen = seen
                            .read()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        ids.iter().all(|id| seen.contains(id))
                    };
                    fetcher
                        .list_series_phase_accounted(
                            tenant_hash,
                            &seg_ref,
                            matchers.as_slice(),
                            &accounting,
                            &all_seen,
                        )
                        .await
                }
            })
            .buffer_unordered(concurrency);
        // Selective-erasure exclusion for the labels/label-values/series
        // metadata path (ADR-0064 decision 2): a series erased by a
        // windowless predicate must not appear in label enumeration either. A
        // windowed predicate erases only some samples and leaves the series
        // enumerable (see `erasure::retain_series_entries`). No-op when empty.
        let erasure = snapshot_erasure_predicates(snapshot);
        // Short-circuit the same way as `fetch_all_samples_and_histograms`:
        // the bytes-scanned budget is checked once per completed segment
        // fetch, so a labels/series query whose matchers resolve to zero
        // series still evaluates the budget against every segment fetched here.
        // Returning early drops the stream and cancels the remaining in-flight
        // fetches.
        while let Some(r) = stream.next().await {
            let listed = r?;
            if let Some(err) = bytes_scanned_exceeded(
                accounting.snapshot().pooled().total_s3_bytes(),
                max_bytes_scanned,
            ) {
                return Err(err);
            }
            if let Some(err) = segment_admission::request_budget_exceeded(
                accounting.snapshot().pooled().total_s3_requests(),
                max_s3_requests,
            ) {
                return Err(err);
            }
            let crate::fetcher::ListedObject::Decoded { ids, mut entries } = listed else {
                continue;
            };
            fold.mark_seen(ids);
            crate::erasure::retain_series_entries(&mut entries, &erasure);
            fold.absorb(
                entries
                    .into_iter()
                    .map(|entry| (entry.series_id, entry.labels)),
            )?;
        }
        fold.drop_seen();
        Ok(fold)
    }
}

/// A metadata read's matched series, one copy per [`SeriesId`], folded in as
/// each segment's fetch completes. A series appears in every object it wrote
/// to, so holding each segment's entries until the last fetch would hold one
/// copy per object. The retained copies are charged to the memory budget as
/// they are added, so a listing the budget cannot hold is refused against the
/// budget instead of running the host down to its memory floor.
///
/// The fold also keeps every series id a decoded object held, matched or not.
/// A series id is canonical over its labels, so the matchers and a windowless
/// erasure predicate give it the same verdict in every object: an object whose
/// ids have all been seen adds nothing, and the fetch tasks read [`seen`]
/// to skip its catalog decode. The seen set only saves work, so a budget that
/// cannot hold it ends the skip instead of the listing, and it is released
/// once the local fetch ends.
///
/// [`seen`]: SeriesFold::seen
struct SeriesFold {
    by_id: HashMap<SeriesId, LabelSet>,
    seen: Arc<std::sync::RwLock<HashSet<SeriesId>>>,
    /// False once the seen set was dropped: ids are no longer recorded.
    tracking_seen: bool,
    max_series: usize,
    budget: Arc<ravel_memory::MemoryBudget>,
    reservations: Vec<ravel_memory::Reservation>,
    seen_reservations: Vec<ravel_memory::Reservation>,
}

/// The bytes one seen series id is charged: the id and the hash set's own
/// overhead for it, taken as the same again.
const SEEN_SERIES_LEN: u64 = 2 * std::mem::size_of::<SeriesId>() as u64;

impl SeriesFold {
    fn new(budget: Arc<ravel_memory::MemoryBudget>, max_series: usize) -> Self {
        Self {
            by_id: HashMap::new(),
            seen: Arc::new(std::sync::RwLock::new(HashSet::new())),
            tracking_seen: true,
            max_series,
            budget,
            reservations: Vec::new(),
            seen_reservations: Vec::new(),
        }
    }

    /// The series ids seen so far, shared with the fetch tasks.
    fn seen(&self) -> Arc<std::sync::RwLock<HashSet<SeriesId>>> {
        Arc::clone(&self.seen)
    }

    /// Records every id a decoded object held and reserves
    /// [`SEEN_SERIES_LEN`] for each one not seen before. The reservation is
    /// admitted only while the whole budget, every holder counted, stays at
    /// or under half its limit, so all seen sets together hold at most half
    /// the budget however many listings run. A refused reservation counts no
    /// refusal and evicts nothing; the set is dropped as by
    /// [`drop_seen`](Self::drop_seen), so every remaining object is decoded.
    fn mark_seen(&mut self, ids: Vec<SeriesId>) {
        if !self.tracking_seen {
            return;
        }
        let mut seen = self
            .seen
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let added = ids.into_iter().filter(|id| seen.insert(*id)).count() as u64;
        if added == 0 {
            return;
        }
        let charge = added.saturating_mul(SEEN_SERIES_LEN);
        let headroom = self.budget.limit() / 2;
        match self.budget.reserve_best_effort_keeping(charge, headroom) {
            Ok(reservation) => self.seen_reservations.push(reservation),
            Err(_) => {
                drop(seen);
                self.drop_seen();
            }
        }
    }

    /// Empties the seen set, releases its reservations, and stops recording
    /// ids.
    fn drop_seen(&mut self) {
        *self
            .seen
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = HashSet::new();
        self.seen_reservations.clear();
        self.tracking_seen = false;
    }

    fn reserve(&mut self, bytes: u64) -> Result<(), QueryError> {
        if bytes == 0 {
            return Ok(());
        }
        let reservation =
            self.budget
                .reserve(bytes)
                .map_err(|e| FetchError::FetchMemoryExhausted {
                    requested: e.requested,
                    reserved: e.reserved,
                    limit: e.limit,
                    cause: e.cause,
                })?;
        self.reservations.push(reservation);
        Ok(())
    }

    /// Adds every series not already held, refusing with
    /// [`QueryError::TooManySeries`] the moment a new one would pass
    /// `max_series` (ADR-0051 S7), then reserves [`retained_series_len`] for
    /// the series this batch added. A refused reservation is
    /// [`FetchError::FetchMemoryExhausted`], the error a fetch reservation
    /// returns.
    fn absorb(
        &mut self,
        series: impl IntoIterator<Item = (SeriesId, LabelSet)>,
    ) -> Result<(), QueryError> {
        let mut added = 0u64;
        for (series_id, labels) in series {
            if self.by_id.contains_key(&series_id) {
                continue;
            }
            if self.by_id.len() >= self.max_series {
                return Err(QueryError::TooManySeries {
                    count: self.by_id.len() + 1,
                    max: self.max_series,
                });
            }
            added = added.saturating_add(retained_series_len(&labels));
            self.by_id.insert(series_id, labels);
        }
        self.reserve(added)
    }

    /// The bytes this fold holds reserved.
    #[cfg(test)]
    fn charged(&self) -> u64 {
        self.reservations
            .iter()
            .chain(&self.seen_reservations)
            .map(ravel_memory::Reservation::size)
            .sum()
    }

    /// The held series. The reservations are released here: the caller owns
    /// the series from this point.
    fn into_series(self) -> Vec<(SeriesId, LabelSet)> {
        self.by_id.into_iter().collect()
    }
}

/// The bytes one held series is charged: its id and label set, plus each
/// label's two strings.
fn retained_series_len(labels: &LabelSet) -> u64 {
    let fixed = std::mem::size_of::<SeriesId>() + std::mem::size_of::<LabelSet>();
    labels.iter().fold(fixed as u64, |acc, label| {
        acc.saturating_add(std::mem::size_of::<ravel_types::Label>() as u64)
            .saturating_add(label.name.len() as u64)
            .saturating_add(label.value.len() as u64)
    })
}

/// The pending selective-erasure predicates attached to a resolved snapshot
/// (ADR-0064 decision 2). The scan layer excludes every
/// series/sample matching any of these after fetch and after cache.
///
/// The resolver task lists `t/<th>/<sig>/del/` per resolve
/// and attaches the decoded pending requests to [`Snapshot::pending_erasure`],
/// already scoped to this resolve's (tenant, signal). This is the single
/// connection point between that attachment and the filter machinery: each
/// `ErasureRequest` becomes one [`ErasurePredicate`], mapping its repeated
/// `predicate` matchers into `(key, value)` pairs and carrying the half-open
/// `[window_start_ns, window_end_ns)` event-time bounds through unchanged
/// (`0` on a bound is "unset" per `ErasurePredicate`). The request's other
/// fields (`format_version`, `tenant_hash`, `signal`, `request_id`,
/// `created_unix_ns`, `reason`) play no part in filtering.
///
/// Returns an empty vec when the snapshot carries no pending erasure, which is
/// the common case and makes every call site below a no-op.
///
/// Delegates to [`crate::erasure::snapshot_pending_erasure_predicates`], the
/// shared conversion `ravel-sql`'s SQL scan surfaces also call,
/// so the engine and every SQL table derive predicates from one mapping. Stays
/// `pub` because the cross-cluster federation resolve path
/// (`services/ravel-server/src/distrib.rs`) re-exports and calls it.
pub fn snapshot_erasure_predicates(snapshot: &Snapshot) -> Vec<ErasurePredicate> {
    crate::erasure::snapshot_pending_erasure_predicates(snapshot)
}

/// Field-wise sums two independently-tracked [`PhaseAccountingSnapshot`]s
/// (ADR-1103 decision 4 step 4): `prefetch`'s log lane runs its own
/// [`PhaseAccounting`] handle rather than sharing the metrics lane's live
/// handle, so the two lanes' costs are combined only once, at snapshot time,
/// for the query-wide total the caller reports.
pub(crate) fn combine_phase_accounting(
    a: &PhaseAccountingSnapshot,
    b: &PhaseAccountingSnapshot,
) -> PhaseAccountingSnapshot {
    PhaseAccountingSnapshot {
        resolve: a.resolve.saturating_add(&b.resolve),
        plan: a.plan.saturating_add(&b.plan),
        probe: a.probe.saturating_add(&b.probe),
        scan: a.scan.saturating_add(&b.scan),
        key_index: a.key_index.saturating_add(&b.key_index),
        fetch: a.fetch.saturating_add(&b.fetch),
        plan_wire: a.plan_wire.saturating_add(&b.plan_wire),
        probe_wire: a.probe_wire.saturating_add(&b.probe_wire),
        refetch: a.refetch.saturating_add(&b.refetch),
    }
}

/// Builds one resolve attempt's [`QueryIoShape`] (issue #1214) entirely from
/// values already produced by that attempt's resolve: the segment set's own
/// `object_size`s (structural `dependency_depth`, see
/// `io_shape::depth_for_object`), the resolved segment count against this
/// query's concurrency permit (`service_batches`), the resolve phase's own
/// LIST request count (`list_page_depth`, an upper-bound serial depth --
/// see `crate::io_shape` module docs for why this crate cannot see whether
/// two shards' LIST pages ran concurrently with each other), and the
/// already-computed exact unfolded-segment count and plan-class decision.
///
/// `service_fetch_multiplier` is the count of DISTINCT matcher sets the
/// metrics fetch fan-out actually issues one pass per
/// (`distinct_plans_by_matcher` in `prefetch_metric_plans`, e.g. `up + up
/// offset 5m` -- two plans, one distinct matcher set, one pass), not the raw
/// plan count `estimate_cost` scales by: that estimate is a deliberate
/// upper envelope, but `service_batches` is a LOWER bound on serial rounds
/// under a wave-synchronous model of the fan-out (see
/// `crate::io_shape::service_batches_over_plan_waves` and the module docs'
/// `service_batches` entry for why this is a lower, not an upper or exact,
/// bound), and must not carry the envelope's slop either.
///
/// The fan-out itself is a NESTED `buffer_unordered` (`futures::stream`):
/// one `buffer_unordered(promql_fetch_fanout)` over distinct plans
/// (`prefetch_metric_plans`'s `attempt` closure, `distinct_plans_by_matcher`
/// in `engine.rs`), each of which runs its own
/// `buffer_unordered(promql_fetch_fanout)` over that plan's segments
/// (`fetch_all_samples_and_histograms`). The OUTER `buffer_unordered` admits
/// at most `promql_fetch_fanout` plans at once, however many distinct
/// matcher sets the query has, and it is a SLIDING window, not a
/// wave-synchronous one: as soon as one admitted plan finishes, the next
/// plan is admitted, without waiting for its siblings. Modeling it as
/// wave-synchronous anyway -- computing one binding concurrency
/// (`min(promql_fetch_fanout * min(service_fetch_multiplier,
/// promql_fetch_fanout), shared_get_permits)`) and dividing the total work
/// (`segments * service_fetch_multiplier` GETs) by it in one division --
/// UNDERCOUNTS whenever the outer window is not full for the query's whole
/// duration: 3 distinct plans, 1 segment each, `promql_fetch_fanout` 2, and
/// `shared_get_permits` 1000 gives peak capacity `min(2 * 2, 1000) = 4`, so
/// that single division reports `ceil(3 / 4) = 1` round, but plans 1 and 2
/// admit together in the first round and plan 3 only after one of them
/// finishes, in a second round -- 2 rounds, not 1. Every GET from every
/// plan also passes through the one `GetLimiter` this engine wired to every
/// fetcher it owns (ADR-1195, `limiter.rs`), whose permit count is
/// `shared_get_permits` here (`GetLimiter::permits`, resolved from
/// `EngineConfig::store_get_concurrency`, which falls back to
/// `fetch_concurrency` when unset).
///
/// So this figure is computed per WAVE of the outer fan-out
/// (`crate::io_shape::service_batches_over_plan_waves`): `waves =
/// ceil(service_fetch_multiplier / promql_fetch_fanout)`; for 0-based wave
/// `w`, `active_w = min(promql_fetch_fanout, service_fetch_multiplier - w *
/// promql_fetch_fanout)` plans are admitted, `capacity_w =
/// min(promql_fetch_fanout * active_w, shared_get_permits)` is that wave's
/// binding concurrency, and `batches_w = service_batches(segments *
/// active_w, capacity_w)` is its own serial round count; `service_batches`
/// is the sum of `batches_w` over every wave. This is still a lower bound,
/// not an exact count: the sliding window can only pack work at least as
/// tightly as the wave-synchronous model assumes, never more loosely, so
/// the real scheduler takes at least this many rounds. 2 distinct matcher
/// sets, 64 segments, `promql_fetch_fanout` 8, `shared_get_permits` 16: one
/// wave, `active_0 = 2`, `capacity_0 = min(16, 16) = 16`, `batches_0 =
/// ceil(128 / 16) = 8`. `promql_fetch_fanout` 1, 3 distinct matcher sets, 20
/// segments, `shared_get_permits` 1000: three waves, each `active_w = 1`,
/// `capacity_w = min(1, 1000) = 1`, `batches_w = ceil(20 / 1) = 20`, summing
/// to 60 -- not the 20 a single `min(1 * 3, 1000) = 3`-capacity division
/// would report, which would silently assume all 3 plans ran at once when
/// the outer stream never admits more than 1.
///
/// A single-plan query (`service_fetch_multiplier == 1`) always has exactly
/// one wave with `active_0 = 1`, reducing to `service_batches(segments,
/// min(promql_fetch_fanout, shared_get_permits))`. An operator who sets
/// `--store-get-concurrency` below `--promql-fetch-fanout` makes the
/// limiter the binding bound even for one plan, and this figure follows
/// that.
///
/// Deliberately does NOT thread any new instrumentation into the per-segment
/// fetch loops (`fetch_all_samples_and_histograms`/`fetch_all_series`):
/// every figure here is a pure function of the resolved `Snapshot` and the
/// query's own configuration, computable before a single segment fetch
/// starts.
#[allow(clippy::too_many_arguments)]
fn io_shape_for_resolve(
    snapshot: &Snapshot,
    metadata_only: bool,
    whole_object_threshold: u64,
    concurrency: u64,
    service_fetch_multiplier: u64,
    shared_get_permits: u64,
    accounting: &PhaseAccounting,
    unfolded_segments_resolved: u64,
) -> QueryIoShape {
    let mut counts = IoShapeCounts::default();
    let depth = snapshot
        .segments
        .iter()
        .map(|seg| crate::io_shape::depth_for_object(seg.object_size, whole_object_threshold))
        .max()
        .unwrap_or(0);
    counts.record_dependency_chain(depth);
    counts.record_service_batches(crate::io_shape::service_batches_over_plan_waves(
        snapshot.segments.len() as u64,
        service_fetch_multiplier,
        concurrency,
        shared_get_permits,
    ));
    let resolve_snapshot = accounting.resolve().snapshot();
    let resolve_list_requests = resolve_snapshot.s3_requests(AccountedOp::List);
    counts.record_list_pages(resolve_list_requests.min(u64::from(u32::MAX)) as u32);
    let plan_class = if metadata_only {
        PlanClass::MetadataOnly
    } else if snapshot.segments_pruned > 0 {
        PlanClass::SelectiveIndexed
    } else {
        PlanClass::ExhaustiveScan
    };
    counts.into_shape(
        unfolded_segments_resolved,
        resolve_snapshot.commit_record_cache_hits,
        plan_class,
    )
}

/// A locally-scoped series identity for a log-derived series returned from
/// a discovery endpoint (`/api/v1/series`, `/api/v1/labels`,
/// `/api/v1/label/{name}/values`). Log series carry no persisted
/// `SeriesId` -- ADR-1103 derives them at query time, never at ingest --
/// and query-time code holds only a `TenantHash`, not the `TenantId`
/// `SeriesId::compute`'s canonical encoding requires. This hash is used
/// only to dedupe within one `resolve_log_series_inner` call (always
/// scoped to a single tenant) and is discarded before the label set
/// reaches the client (`series_to_json`), so it need not be canonical,
/// persistent, or stable across calls -- unlike `SeriesId::compute`, whose
/// doc comment marks its encoding a persistent contract.
fn log_series_discovery_id(labels: &LabelSet) -> SeriesId {
    let mut sorted: Vec<(&str, &str)> = labels
        .iter()
        .map(|l| (l.name.as_str(), l.value.as_str()))
        .collect();
    sorted.sort_unstable();
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"ravel-log-series-discovery-v1\0");
    for (name, value) in sorted {
        hasher.update(&(name.len() as u32).to_le_bytes());
        hasher.update(name.as_bytes());
        hasher.update(&(value.len() as u32).to_le_bytes());
        hasher.update(value.as_bytes());
    }
    let hash = hasher.finalize();
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&hash.as_bytes()[..16]);
    SeriesId(bytes)
}

/// Builds a `series_id -> labels` map incrementally, rejecting the moment a
/// new id would push it past `max_series` (ADR-0051 S7 / S4-07)
/// instead of finishing the build and checking the total afterward. Peak map
/// size is therefore bounded by `max_series`, so the cap protects the memory
/// the construction itself consumes, not just the size of the result it
/// would have returned.
fn build_series_by_id(
    entries: impl IntoIterator<Item = (SeriesId, LabelSet)>,
    max_series: usize,
) -> Result<HashMap<SeriesId, LabelSet>, SeriesBuildError> {
    let mut by_id: HashMap<SeriesId, LabelSet> = HashMap::new();
    for (series_id, series_labels) in entries {
        if !by_id.contains_key(&series_id) && by_id.len() >= max_series {
            return Err(SeriesBuildError::TooManySeries(SeriesCapExceeded {
                by_id,
                max: max_series,
            }));
        }
        by_id.entry(series_id).or_insert(series_labels);
    }
    Ok(by_id)
}

/// The partial map at the moment `max_series` was exceeded, kept around
/// (instead of dropped immediately) so a test can assert its length directly
/// rather than trusting only the `count` the resulting [`QueryError`] reports.
#[derive(Debug)]
struct SeriesCapExceeded {
    by_id: HashMap<SeriesId, LabelSet>,
    max: usize,
}

/// Why [`build_series_by_id`] stopped early: the incremental `max_series`
/// count cap. The per-tenant bytes-scanned budget (ADR-0061 decision 1) is no
/// longer enforced here; it moved up into `fetch_all_series`, which returns
/// [`QueryError::TooManyBytesScanned`] directly (via [`bytes_scanned_exceeded`])
/// before the labels/series map is even built, so this build step now has one
/// failure mode.
#[derive(Debug)]
enum SeriesBuildError {
    TooManySeries(SeriesCapExceeded),
}

impl From<SeriesCapExceeded> for QueryError {
    fn from(e: SeriesCapExceeded) -> Self {
        QueryError::TooManySeries {
            count: e.by_id.len() + 1,
            max: e.max,
        }
    }
}

impl From<SeriesBuildError> for QueryError {
    fn from(e: SeriesBuildError) -> Self {
        match e {
            SeriesBuildError::TooManySeries(inner) => inner.into(),
        }
    }
}

/// Returns the bytes-scanned budget error (ADR-0061 decision 1) when
/// `bytes_scanned` has passed a bounded `max_bytes_scanned`, else `None`.
/// Checked once per completed segment fetch inside the two fetch fan-outs
/// ([`QueryEngine::fetch_all_series`] and
/// [`QueryEngine::fetch_all_samples_and_histograms`]), the stage that owns
/// segment concurrency, so a tripped budget cancels the remaining in-flight
/// fetches instead of paying for them; [`ByteLimit::Unlimited`] never trips,
/// so a caller that does not opt in behaves exactly as before.
pub(crate) fn bytes_scanned_exceeded(
    bytes_scanned: u64,
    max_bytes_scanned: ByteLimit,
) -> Option<QueryError> {
    match max_bytes_scanned {
        ByteLimit::Bounded(max) if bytes_scanned > max => Some(QueryError::TooManyBytesScanned {
            scanned: bytes_scanned,
            max,
        }),
        _ => None,
    }
}

/// Project a histogram-aware [`RangeValue`] down to the float-only [`Value`]
/// the non-histogram range callers (`range`, `range_with_stats`) consume:
/// histogram elements are dropped rather than rendered as a `0.0` float
/// (ADR-0108's forbidden silent zeros), and a series left with no float
/// element is omitted entirely. Mirrors `RangeValue::into_value` in
/// `ravel-promql`, replicated here because that projection is crate-private.
fn range_value_into_value(value: RangeValue) -> Value {
    match value {
        RangeValue::Scalar(v) => Value::Scalar(v),
        RangeValue::String(s) => Value::String(s),
        RangeValue::Matrix(matrix) => Value::Matrix(
            matrix
                .into_iter()
                .filter_map(|(labels, samples)| {
                    let floats: Vec<Sample> = samples
                        .into_iter()
                        .filter(|s| s.histogram.is_none())
                        .map(|s| Sample {
                            ts_ns: s.ts_ns,
                            value: s.value,
                        })
                        .collect();
                    if floats.is_empty() {
                        None
                    } else {
                        Some((labels, floats))
                    }
                })
                .collect(),
        ),
    }
}

/// One query's deadline on both clocks it is read on, fixed once at request
/// entry from that request's own deadline (which a caller may have lowered
/// below [`EngineConfig::deadline`]).
#[derive(Debug, Clone, Copy)]
struct QueryDeadline {
    /// Monotonic: the engine timeout, the evaluator, and the log fetch.
    instant: Instant,
    /// Wall clock: the request's entry `now_ns` plus its deadline. The
    /// coordinator mints every fragment capability with this as its expiry
    /// (ADR-0071 amendment, decision 2), so a worker stops reading for the
    /// query when the query itself stops.
    wall: WallDeadline,
}

impl QueryDeadline {
    fn from_entry(now_ns: i64, deadline: Duration) -> Self {
        QueryDeadline::within(now_ns, deadline, deadline)
    }

    /// The deadline of one sub-query of a request that entered at `now_ns`
    /// with `deadline` and has `remaining` of it left. The wall clock instant
    /// stays the request's own, `now_ns + deadline`: counting it from the
    /// sub-query's start with only `remaining` would put it early by the time
    /// already spent.
    fn within(now_ns: i64, deadline: Duration, remaining: Duration) -> Self {
        QueryDeadline {
            instant: Instant::now() + remaining,
            wall: WallDeadline {
                unix_ns: now_ns
                    .saturating_add(i64::try_from(deadline.as_nanos()).unwrap_or(i64::MAX)),
                request: deadline,
                instant: tokio::time::Instant::now() + remaining,
            },
        }
    }
}

/// Collapses the three ways a deadline can surface into the one
/// `QueryError::DeadlineExceeded { deadline }` callers already match on,
/// always carrying this request's `deadline`.
///
/// - `tokio::time::timeout` elapsing (`Err(_)`, the `Elapsed` case).
/// - The evaluator's own check between subquery grid steps, which returns
///   `QueryError::Eval(ravel_promql::Error::DeadlineExceeded)` while still
///   inside the outer timeout's budget.
/// - A reader that checks the exact query deadline (the log selector fetch)
///   and trips before the timer fires; it reports the engine's configured
///   ceiling, not this request's deadline, so it is rewritten here.
fn unify_deadline<T>(
    outcome: Result<Result<T, QueryError>, tokio::time::error::Elapsed>,
    deadline: Duration,
) -> Result<T, QueryError> {
    match outcome {
        Err(_) => Err(QueryError::DeadlineExceeded { deadline }),
        Ok(Err(QueryError::Eval(ravel_promql::Error::DeadlineExceeded))) => {
            Err(QueryError::DeadlineExceeded { deadline })
        }
        Ok(Err(QueryError::DeadlineExceeded { .. })) => {
            Err(QueryError::DeadlineExceeded { deadline })
        }
        Ok(result) => result,
    }
}

/// The last evaluation-grid instant `<= end_ns`, starting at `start_ns` and
/// stepping by `step_ns`. Mirrors `ravel_promql::eval`'s own per-step range
/// grid (`while t <= end_ns { ...; t += step_ns }`) exactly, so the fetch
/// window computed from it lines up with what evaluation will request.
fn last_grid_ns(start_ns: i64, end_ns: i64, step_ns: i64) -> Result<i64, QueryError> {
    let span = end_ns
        .checked_sub(start_ns)
        .ok_or(QueryError::TimeOverflow)?;
    let num_steps = span / step_ns;
    let step_span = num_steps
        .checked_mul(step_ns)
        .ok_or(QueryError::TimeOverflow)?;
    start_ns
        .checked_add(step_span)
        .ok_or(QueryError::TimeOverflow)
}

/// The single matcher set the coordinator selected for ADR-0103
/// `count_over_time` pushdown, and the reduction window its
/// `PartialAggregateRequest` carries.
#[derive(Debug, Clone, PartialEq)]
struct PushdownTarget {
    matchers: Vec<LabelMatcher>,
    /// Exclusive lower bound of the reduction window (`sel_ts - range`).
    reduce_start_ns: i64,
    /// Inclusive upper bound of the reduction window (`sel_ts`).
    reduce_end_ns: i64,
}

/// Decide whether ADR-0103 `count_over_time` pushdown applies to this query,
/// and for which matcher set. Returns the single eligible matcher set's
/// reduction window, or `None` when no matcher set qualifies. The amendment's
/// four conditions and the disjointness rule are checked here:
///
/// - `EvalWindow::Instant`: a range window evaluates at N steps, each needing
///   its own sub-window; one whole-fetch partial per series cannot serve more
///   than one, so a `Range` window is excluded entirely (even a single
///   effective step -- not special-cased).
/// - Exactly one pushdown candidate in the whole query (the amendment's
///   "count_over_time exactly once"): two `count_over_time` occurrences, even
///   over disjoint matcher sets, disqualify the query, since the collected
///   result stashes a single table.
/// - That candidate's matcher set has exactly one consuming plan in the
///   PRE-DEDUP `plans` slice (the selector-plan-dedup consumer-agreement rule):
///   a second consumer -- a raw `a` in `count_over_time(a[5m]) + a`, or a
///   different window in `count_over_time(a[5m]) + count_over_time(a[10m])` --
///   forces the shared fetch to stay raw.
/// - Disjointness: every other plan carries an equality `__name__` matcher
///   naming a different metric from the one the candidate names by an
///   equality `__name__` matcher (the first such matcher of each). A series
///   has one metric name, so no other selector can read a series of the
///   pushed matcher set, which the pushed totals would otherwise charge a
///   second time. A plan with no such matcher on either side, such as
///   `count({id="s1"})` or `count({__name__=~"b"})`, disqualifies the query.
///   A query whose only plan is the candidate stays eligible.
/// - `snapshot_eligible`: the resolved-segment/generation gate
///   ([`crate::distrib::is_pushdown_eligible`]), computed ONCE per query by the
///   caller over the whole snapshot and passed in, never re-evaluated per plan.
///
/// The reduction window is the SAME resolution [`selector_fetch_window`]
/// performs for the candidate plan against the instant: exclusive start
/// `sel_ts - range_ns`, inclusive end `sel_ts`, with `sel_ts` the offset/`@`
/// -resolved instant per the plan's `PlanAnchor`.
fn count_over_time_pushdown_target(
    plans: &[SelectorPlan],
    eval_window: &EvalWindow,
    snapshot_eligible: bool,
) -> Result<Option<PushdownTarget>, QueryError> {
    // Range queries are conservatively excluded in this task.
    let EvalWindow::Instant { .. } = eval_window else {
        return Ok(None);
    };
    if !snapshot_eligible {
        return Ok(None);
    }
    // "count_over_time exactly once": exactly one candidate plan in the query.
    let mut candidates = plans
        .iter()
        .filter(|p| p.count_over_time_pushdown_candidate);
    let Some(candidate) = candidates.next() else {
        return Ok(None);
    };
    if candidates.next().is_some() {
        return Ok(None);
    }
    // Consumer agreement: the candidate's matcher set must have exactly one
    // consuming plan (itself). Matcher equality only, matching `distinct_plans`.
    let consumers = plans
        .iter()
        .filter(|p| p.matchers == candidate.matchers)
        .count();
    if consumers != 1 {
        return Ok(None);
    }
    // Disjointness: a series has one metric name, so a plan naming another
    // metric by equality cannot read a series of the candidate's set.
    fn equality_name(plan: &SelectorPlan) -> Option<&str> {
        plan.matchers
            .iter()
            .find(|m| m.name == METRIC_NAME_LABEL && m.op == MatchOp::Eq)
            .map(|m| m.value.as_str())
    }
    let candidate_name = equality_name(candidate);
    let disjoint = plans
        .iter()
        .filter(|p| p.matchers != candidate.matchers)
        .all(|p| match (candidate_name, equality_name(p)) {
            (Some(ours), Some(theirs)) => ours != theirs,
            _ => false,
        });
    if !disjoint {
        return Ok(None);
    }
    let window = selector_fetch_window(candidate, eval_window)?;
    Ok(Some(PushdownTarget {
        matchers: candidate.matchers.clone(),
        reduce_start_ns: window.start_ns,
        reduce_end_ns: window.end_ns,
    }))
}

/// Translates one selector's plan (`range_ns`/`offset_ns`/`anchor`) into the
/// concrete window to fetch for it, for either an instant or a range query.
/// `PlanAnchor::Pinned` is already offset-adjusted and constant regardless
/// of the grid; `PlanAnchor::Window` shifts by `offset_ns` off the ambient
/// evaluation instant(s) (docs/query-engine.md "padded_range").
fn selector_fetch_window(
    plan: &SelectorPlan,
    eval_window: &EvalWindow,
) -> Result<TimeRange, QueryError> {
    let (sel_start_ns, sel_end_ns) = match (&plan.anchor, eval_window) {
        (PlanAnchor::Pinned(ts), _) => (*ts, *ts),
        (PlanAnchor::Window, EvalWindow::Instant { t_ns }) => {
            let sel_ts = t_ns
                .checked_sub(plan.offset_ns)
                .ok_or(QueryError::TimeOverflow)?;
            (sel_ts, sel_ts)
        }
        (
            PlanAnchor::Window,
            EvalWindow::Range {
                start_ns,
                end_ns,
                step_ns,
            },
        ) => {
            let last_ns = last_grid_ns(*start_ns, *end_ns, *step_ns)?;
            let sel_start = start_ns
                .checked_sub(plan.offset_ns)
                .ok_or(QueryError::TimeOverflow)?;
            let sel_end = last_ns
                .checked_sub(plan.offset_ns)
                .ok_or(QueryError::TimeOverflow)?;
            (sel_start, sel_end)
        }
    };
    Ok(TimeRange {
        start_ns: sel_start_ns
            .checked_sub(plan.range_ns)
            .ok_or(QueryError::TimeOverflow)?,
        end_ns: sel_end_ns,
    })
}

/// The smallest window that holds `first` and every one of `rest`.
fn union_window(first: TimeRange, rest: &[TimeRange]) -> TimeRange {
    rest.iter().fold(first, |all, window| TimeRange {
        start_ns: all.start_ns.min(window.start_ns),
        end_ns: all.end_ns.max(window.end_ns),
    })
}

/// The event-time window an instant query reads: the union of the windows
/// `prefetch` fetches its selectors over, or `None` for a query with none.
pub(crate) fn instant_read_window(query: &str, t_ms: i64) -> Result<Option<TimeRange>, QueryError> {
    #[cfg(test)]
    receipt_work::window();
    let eval_window = EvalWindow::Instant {
        t_ns: ms_to_ns(t_ms)?,
    };
    read_window(&plan_selectors(query, t_ms, t_ms)?, &eval_window)
}

/// [`instant_read_window`] for a range query.
pub(crate) fn range_read_window(
    query: &str,
    start_ms: i64,
    end_ms: i64,
    step_ms: i64,
) -> Result<Option<TimeRange>, QueryError> {
    #[cfg(test)]
    receipt_work::window();
    let eval_window = EvalWindow::range(start_ms, end_ms, step_ms)?;
    read_window(&plan_selectors(query, start_ms, end_ms)?, &eval_window)
}

fn read_window(
    plans: &[SelectorPlan],
    eval_window: &EvalWindow,
) -> Result<Option<TimeRange>, QueryError> {
    let windows = plans
        .iter()
        .map(|plan| selector_fetch_window(plan, eval_window))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(windows
        .split_first()
        .map(|(first, rest)| union_window(*first, rest)))
}

/// Leading sentinel marking a `name_filter` as a literal-prefix range key
/// rather than an exact `__name__` value (ADR-0061 decision 3).
///
/// This MUST equal `ravel_catalog`'s
/// `snapshot_resolve::PREFIX_FILTER_SENTINEL`, the byte the catalog strips to
/// decide the prefix-vs-exact postings lookup. The value is duplicated inline
/// here (matching this codebase's language-specific-enforcement precedent for
/// name filters) rather than shared across the crate boundary; the
/// catalog pins the value with a test and the postings-pruning oracles in this
/// file round-trip it end to end, so a silent drift cannot pass.
const PREFIX_FILTER_SENTINEL: char = '\u{1}';

/// The literal prefix of a fully-anchored `__name__` regex of the exact shape
/// `^literal.*$`, or `None` for every other shape (ADR-0061 decision 3).
///
/// PromQL/SQL regex matchers store the raw pattern text in `LabelMatcher.value`
/// and are always evaluated fully anchored (Prometheus wraps every pattern as
/// `^(?:value)$`). A pattern whose value is `literal.*` therefore matches
/// exactly the names beginning with `literal`, which a sorted-name range scan
/// resolves precisely. This detector accepts ONLY that shape and rejects
/// everything else so a misclassification can never prune a segment a query
/// could match:
///
/// - one optional explicit leading `^` and trailing `$` (redundant with the
///   implicit anchoring) are tolerated;
/// - the remainder MUST end with an unanchored `.*` wildcard tail;
/// - the literal before that tail MUST be non-empty and consist solely of
///   plain metric-name bytes (`[A-Za-z0-9_:]`).
///
/// Anything else -- an infix wildcard (`foo.*bar`), an alternation
/// (`foo|bar`), a character class, `.+`/`foo*`/`.` in the prefix, a
/// non-`.*` tail, or ANY backslash escape (`^a\.b.*$`) -- is rejected and the
/// caller falls back to the pre-existing unpruned resolve. Escapes are
/// deliberately rejected wholesale rather than interpreted: parsing them is
/// where a mis-read prefix would hide, so the conservative choice is to decline
/// (ADR-0061 rejects general regex pruning outright; this stays strictly inside
/// the provably-cheap prefix case).
fn literal_prefix_from_anchored_regex(pattern: &str) -> Option<String> {
    let mut p = pattern;
    p = p.strip_prefix('^').unwrap_or(p);
    p = p.strip_suffix('$').unwrap_or(p);
    let literal = p.strip_suffix(".*")?;
    if literal.is_empty() {
        return None;
    }
    if literal.bytes().all(is_literal_prefix_byte) {
        Some(literal.to_string())
    } else {
        None
    }
}

/// A byte that is unambiguously a literal in a Prometheus-anchored regex and a
/// valid metric-name character. Conservative on purpose: any byte outside this
/// set (including every regex metacharacter and every escape) forces a bypass.
fn is_literal_prefix_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b':'
}

/// The postings pruning key a single `__name__` matcher yields, or `None` if
/// it cannot be soundly used to prune. An equality matcher yields its literal
/// value verbatim (the pre-existing exact case); a prefix-anchored regex
/// matcher (`^foo.*$`) yields the sentinel-encoded literal prefix (ADR-0061
/// decision 3); a negation, a non-prefix regex, or a non-prefix-shaped regex
/// yields `None` (the conservative bypass).
fn name_pruning_key(m: &LabelMatcher) -> Option<Cow<'_, str>> {
    match &m.op {
        MatchOp::Eq => Some(Cow::Borrowed(m.value.as_str())),
        MatchOp::Re(_) => literal_prefix_from_anchored_regex(&m.value)
            .map(|prefix| Cow::Owned(format!("{PREFIX_FILTER_SENTINEL}{prefix}"))),
        MatchOp::Ne | MatchOp::Nre(_) => None,
    }
}

/// The postings pruning key a single `__name__` matcher pins, or `None` if
/// postings pruning must bypass entirely (ADR-0061 decision 3): no `__name__` matcher at all, more than one
/// `__name__` matcher on the same selector, or a lone `__name__` matcher whose
/// shape is neither an exact `=` nor a literal-prefix-anchored regex (`^foo.*$`)
/// all take the conservative bypass path. The returned key is an exact value
/// as written, or a sentinel-encoded literal prefix ([`name_pruning_key`]).
fn equality_name_filter(matchers: &[LabelMatcher]) -> Option<Cow<'_, str>> {
    let mut found: Option<Cow<'_, str>> = None;
    for m in matchers {
        if m.name != METRIC_NAME_LABEL {
            continue;
        }
        // A second `__name__` matcher of any kind: the pruning key is no longer
        // well defined, so bypass (unchanged from the equality-only behaviour).
        if found.is_some() {
            return None;
        }
        found = Some(name_pruning_key(m)?);
    }
    found
}

/// The `__name__` pruning key shared by every selector in a multi-selector
/// query (ADR-0061 decision 3). `prefetch`
/// resolves one snapshot shared across all of a query's selectors (e.g.
/// `foo + bar`), so pruning only applies when every selector agrees on the
/// same key; otherwise a filter narrower than some other selector's own
/// matchers would silently drop segments that selector still needs, so this
/// bypasses (`None`) on any disagreement or on any selector with no usable key
/// of its own. Keys are compared post-encoding, so an exact `=foo` and a
/// prefix `^foo.*$` (different encoded strings) never masquerade as a match.
fn shared_equality_name_filter<'a>(plans: &'a [SelectorPlan]) -> Option<Cow<'a, str>> {
    let mut shared: Option<Cow<'a, str>> = None;
    for plan in plans {
        let key = equality_name_filter(&plan.matchers)?;
        match &shared {
            None => shared = Some(key),
            Some(s) if *s == key => {}
            Some(_) => return None,
        }
    }
    shared
}

/// The `(label, value)` pairs of `matchers`' positive equalities (`=` with a
/// non-empty value), `__name__` included: what the label-value route probes.
fn positive_equality_values(matchers: &[LabelMatcher]) -> Vec<(&str, &str)> {
    matchers
        .iter()
        .filter(|m| m.op == MatchOp::Eq && !m.value.is_empty())
        .map(|m| (m.name.as_str(), m.value.as_str()))
        .collect()
}

/// The segments of `snapshot` that `keep` marks, with its erasure and
/// postings figures.
fn snapshot_subset(snapshot: &Snapshot, keep: &[bool]) -> Snapshot {
    Snapshot {
        segments: snapshot
            .segments
            .iter()
            .zip(keep)
            .filter(|(_, kept)| **kept)
            .map(|(segment, _)| segment.clone())
            .collect(),
        segments_pruned: snapshot.segments_pruned,
        pending_erasure: snapshot.pending_erasure.clone(),
    }
}

/// Whether every non-empty positive equality across `plans` matches
/// `__name__`, the statement shape whose dictionary-first probe prunes
/// nothing once the name postings applied (issue #3862).
fn only_name_equalities(plans: &[SelectorPlan]) -> bool {
    plans
        .iter()
        .flat_map(|plan| &plan.matchers)
        .filter(|m| m.op == MatchOp::Eq && !m.value.is_empty())
        .all(|m| m.name == METRIC_NAME_LABEL)
}

/// Deduplicates `plans` by matcher equality, keeping the first plan seen for
/// each distinct matcher set. The single source of truth for what
/// `prefetch_metric_plans`'s per-attempt fetch fan-out (`engine.rs`, the
/// `distinct_plans` loop inside its `attempt` closure) actually fetches:
/// `LabelMatcher` has no `Hash`, only a structural `Eq`, hence a linear scan
/// rather than a set, which stays cheap for the small selector counts a
/// query carries. Called twice per query attempt against the same `plans`
/// slice (once here to size the metrics fetch fan-out's `service_batches`
/// contribution before any segment is opened, once inside the fetch closure
/// to build the actual per-matcher-set future list) rather than threaded
/// through as a value, so the two call sites can never drift onto two
/// different notions of "distinct".
fn distinct_plans_by_matcher(plans: &[SelectorPlan]) -> Vec<SelectorPlan> {
    let mut distinct: Vec<SelectorPlan> = Vec::with_capacity(plans.len());
    for plan in plans {
        if !distinct.iter().any(|p| p.matchers == plan.matchers) {
            distinct.push(plan.clone());
        }
    }
    distinct
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod name_filter_tests {
    use super::*;

    fn encoded(prefix: &str) -> String {
        format!("{PREFIX_FILTER_SENTINEL}{prefix}")
    }

    fn re(pattern: &str) -> LabelMatcher {
        LabelMatcher::regex(METRIC_NAME_LABEL, pattern).expect("compilable regex")
    }

    /// Every pattern the detector must ACCEPT as a literal-prefix-anchored
    /// regex, with the exact literal prefix it must extract.
    #[test]
    fn detector_accepts_literal_prefix_shapes() {
        let accept = [
            ("foo.*", "foo"),
            ("^foo.*$", "foo"),
            ("^foo.*", "foo"),
            ("foo.*$", "foo"),
            ("a1_b:c.*", "a1_b:c"),
            ("^A.*$", "A"),
            ("http_requests_total.*", "http_requests_total"),
        ];
        for (pattern, prefix) in accept {
            assert_eq!(
                literal_prefix_from_anchored_regex(pattern).as_deref(),
                Some(prefix),
                "pattern {pattern:?} must yield prefix {prefix:?}"
            );
        }
    }

    /// Every pattern the detector must REJECT (falling back to the unpruned
    /// path). Grouped by why each is unsafe to treat as a bare literal prefix.
    #[test]
    fn detector_rejects_every_non_prefix_shape() {
        let reject = [
            // Exact-equivalent (no wildcard tail): out of scope, bypass.
            "foo",
            "^foo$",
            // Empty prefix: `.*` matches everything, nothing to prune.
            ".*",
            "^.*$",
            "^$",
            // Infix / trailing-non-`.*` wildcards.
            ".*foo.*",
            "foo.*bar.*",
            "foo.*bar",
            "fo.o.*",
            // Non-`.*` quantifier tails.
            "foo*",
            "foo.+",
            "foo?.*", // '?' lands in the literal portion
            // Alternation and grouping.
            "foo|bar",
            "(foo).*",
            "foo(.*)",
            // Character classes.
            "[a-z].*",
            "foo[0-9].*",
            // Escapes are rejected wholesale rather than interpreted: a
            // detector that does not decode escapes must not mis-parse them
            // (ADR-0061 decision 3). `^a\.b.*$` means literal "a.b" as a
            // prefix, but we conservatively decline it.
            r"a\.b.*",
            r"^a\.b.*$",
            r"foo\d.*",
            // Redundant double anchor leaves a stray metacharacter.
            "^^foo.*$",
            // A metacharacter-only body.
            "^.*.*$",
        ];
        for pattern in reject {
            assert_eq!(
                literal_prefix_from_anchored_regex(pattern),
                None,
                "pattern {pattern:?} must be rejected (unpruned bypass)"
            );
        }
    }

    #[test]
    fn name_pruning_key_encodes_by_matcher_shape() {
        // Exact equality: verbatim value, borrowed.
        assert_eq!(
            name_pruning_key(&LabelMatcher::equal(METRIC_NAME_LABEL, "foo")).as_deref(),
            Some("foo")
        );
        // Prefix regex: sentinel-encoded literal prefix.
        assert_eq!(
            name_pruning_key(&re("^foo.*$")).map(|c| c.into_owned()),
            Some(encoded("foo"))
        );
        // Non-prefix regex, negation, negated regex: all bypass.
        assert!(name_pruning_key(&re("foo|bar")).is_none());
        assert!(name_pruning_key(&re(".*foo.*")).is_none());
        assert!(name_pruning_key(&LabelMatcher::not_equal(METRIC_NAME_LABEL, "foo")).is_none());
        assert!(
            name_pruning_key(&LabelMatcher::not_regex(METRIC_NAME_LABEL, "^foo.*$").unwrap())
                .is_none()
        );
    }

    #[test]
    fn equality_name_filter_extends_to_prefix_and_preserves_bypass() {
        // Exact case unchanged.
        assert_eq!(
            equality_name_filter(&[LabelMatcher::equal(METRIC_NAME_LABEL, "foo")]).as_deref(),
            Some("foo")
        );
        // Prefix regex now prunes.
        assert_eq!(
            equality_name_filter(&[re("^foo.*$")]).map(|c| c.into_owned()),
            Some(encoded("foo"))
        );
        // A non-`__name__` matcher alongside is ignored.
        let mixed = vec![LabelMatcher::equal("job", "api"), re("^foo.*$")];
        assert_eq!(
            equality_name_filter(&mixed).map(|c| c.into_owned()),
            Some(encoded("foo"))
        );
        // Two `__name__` matchers: bypass, even when each alone would prune.
        let two = vec![LabelMatcher::equal(METRIC_NAME_LABEL, "foo"), re("^foo.*$")];
        assert!(equality_name_filter(&two).is_none());
        // No `__name__` matcher: bypass.
        assert!(equality_name_filter(&[LabelMatcher::equal("job", "api")]).is_none());
        // Non-prefix `__name__` regex: bypass.
        assert!(equality_name_filter(&[re(".*foo.*")]).is_none());
    }

    #[test]
    fn shared_filter_agrees_only_on_identical_keys() {
        let plan = |m: LabelMatcher| SelectorPlan {
            matchers: vec![m],
            range_ns: 0,
            offset_ns: 0,
            anchor: PlanAnchor::Window,
            count_over_time_pushdown_candidate: false,
        };

        // Same prefix across selectors: shared prefix key.
        let same = vec![plan(re("^foo.*$")), plan(re("^foo.*$"))];
        assert_eq!(
            shared_equality_name_filter(&same).map(|c| c.into_owned()),
            Some(encoded("foo"))
        );

        // Exact `foo` vs prefix `^foo.*$`: different encoded keys, so bypass
        // (the prefix set is a superset of the exact one; pruning to the
        // narrower exact key would drop segments the prefix selector needs).
        let exact_vs_prefix = vec![
            plan(LabelMatcher::equal(METRIC_NAME_LABEL, "foo")),
            plan(re("^foo.*$")),
        ];
        assert!(shared_equality_name_filter(&exact_vs_prefix).is_none());

        // Two different prefixes: bypass.
        let diff = vec![plan(re("^foo.*$")), plan(re("^bar.*$"))];
        assert!(shared_equality_name_filter(&diff).is_none());

        // One selector with no usable key: bypass the whole query.
        let one_bypasses = vec![plan(re("^foo.*$")), plan(re("foo|bar"))];
        assert!(shared_equality_name_filter(&one_bypasses).is_none());
    }
}

/// ADR-1103 decision 5: a federated query answers a log selector locally
/// only, never fanning it to a remote cluster. Shared by both call sites so
/// the two `warnings` entries this produces cannot drift apart.
fn log_not_federated_warning(name: &str) -> String {
    format!("{name} is answered by this cluster only; log series are not federated")
}

/// Parses `query` as a bare vector selector (Phase 1 scope) and returns its
/// matchers plus signed offset in nanoseconds. Mirrors the rejection rules
/// of `ravel_promql::eval`'s private pre-parse (that logic isn't exported),
/// so the pre-fetch window this computes lines up with what the evaluator
/// itself will later select.
fn parse_selector(query: &str) -> Result<(Vec<LabelMatcher>, i64), QueryError> {
    let expr = ravel_promql::complexity_guard::parse_guarded(query)
        .map_err(|e| QueryError::Parse(e.to_string()))?;
    let vs = match expr {
        Expr::VectorSelector(vs) => vs,
        other => {
            return Err(QueryError::Unsupported {
                construct: describe_expr(&other),
            });
        }
    };
    if vs.at.is_some() {
        return Err(QueryError::Unsupported {
            construct: "@ modifier".to_string(),
        });
    }
    if has_or_group(&vs.matchers) {
        return Err(QueryError::Unsupported {
            construct: "or-grouped label matchers".to_string(),
        });
    }
    let mut matchers = from_ast_matchers(&vs.matchers);
    if let Some(name) = &vs.name {
        matchers.push(LabelMatcher::equal(METRIC_NAME_LABEL, name.clone()));
    }
    let offset_ns = signed_offset_ns(vs.offset.as_ref())?;
    Ok((matchers, offset_ns))
}

/// Parses a `match[]` selector for the labels/label-values/series HTTP
/// endpoints: same grammar as [`parse_selector`], but the offset (if any)
/// is meaningless for a point-in-time label lookup and is discarded.
pub(crate) fn parse_match_selector(selector: &str) -> Result<Vec<LabelMatcher>, QueryError> {
    let (matchers, _offset_ns) = parse_selector(selector)?;
    Ok(matchers)
}

fn signed_offset_ns(offset: Option<&Offset>) -> Result<i64, QueryError> {
    let Some(offset) = offset else {
        return Ok(0);
    };
    let (duration, sign) = match offset {
        Offset::Pos(d) => (d, 1i64),
        Offset::Neg(d) => (d, -1i64),
    };
    let ns = i64::try_from(duration.as_nanos()).map_err(|_| QueryError::TimeOverflow)?;
    ns.checked_mul(sign).ok_or(QueryError::TimeOverflow)
}

fn describe_expr(expr: &Expr) -> String {
    match expr {
        Expr::Aggregate(_) => "aggregation".to_string(),
        Expr::Unary(_) => "unary expression".to_string(),
        Expr::Binary(_) => "binary expression".to_string(),
        Expr::Paren(_) => "parenthesized expression".to_string(),
        Expr::Subquery(_) => "subquery".to_string(),
        Expr::NumberLiteral(_) => "number literal".to_string(),
        Expr::StringLiteral(_) => "string literal".to_string(),
        Expr::VectorSelector(_) => "vector selector".to_string(),
        Expr::MatrixSelector(_) => "matrix selector (range vector)".to_string(),
        Expr::Call(_) => "function call".to_string(),
        Expr::Extension(_) => "promql-parser extension".to_string(),
    }
}

/// One candidate sample for a (series, timestamp) slot, carrying the
/// ordering tuple from ADR-0010 §5 plus the raw value, for the
/// greatest-wins comparison in [`is_greater`]. The timestamp is the merge
/// key and lives outside the candidate; only the fields that break a
/// duplicate-timestamp tie are held here.
#[derive(Debug, Clone, Copy)]
struct Candidate {
    value: f64,
    priority: (i64, u64, u64, u32),
}

/// Cross-segment (and within-segment) duplicate-sample order: the shared
/// [`serves_over`](crate::serves_over) rule, which documents it.
///
/// When this merge pool is fed by cross-cluster federation
/// (`federate_scalar`) the winner for a mirrored `(series_id, ts)` is
/// deterministic but not meaningfully ordered (ADR-0071). The discovery union
/// (`federate_discovery`) does not reach this site: it enumerates series
/// identities with no per-sample tie-break.
#[inline]
fn is_greater(a: &Candidate, b: &Candidate) -> bool {
    crate::serves_over(
        &crate::DedupKey::new(a.priority, a.value),
        &crate::DedupKey::new(b.priority, b.value),
    )
}

/// Where one run's samples get their ADR-0010 §5 dedup priorities from. The
/// two shapes are exclusive by construction (an enum, not a prefix plus an
/// optional column): a run either shares one write's provenance or carries its
/// own per-sample column, and "both" or "neither" must not be
/// representable, since either would leave the winner at an overlapping
/// timestamp silently ambiguous.
///
/// [`RunWide`](Self::RunWide) is the common path and the only one any object
/// in existence produces: it holds three integers inline, allocates nothing,
/// and derives the fourth element of the key from array position exactly as
/// before. [`PerSample`](Self::PerSample) is for a run that merged several
/// writes' samples, where positions no longer reconstruct that fourth element
/// (ADR-0092 "Why 11.46 is not the target", decision 1).
#[derive(Debug, Clone)]
enum RunPriorities {
    /// `(created_unix_ns, writer_epoch, writer_seq)` shared by every sample in
    /// the run; the sample's position in `timestamps` is the fourth element.
    RunWide((i64, u64, u64)),
    /// One explicit four-element key per sample, positionally parallel to the
    /// run's `timestamps`/`values`.
    PerSample(Vec<SamplePriority>),
}

impl RunPriorities {
    /// The dedup priority of the sample at `pos`, or `None` if a per-sample
    /// column is too short to have one (impossible after
    /// [`check_len`](Self::check_len), and an error rather than an index panic
    /// if that ever regresses).
    #[inline]
    fn at(&self, pos: usize) -> Option<(i64, u64, u64, u32)> {
        match self {
            RunPriorities::RunWide((created, epoch, seq)) => Some((
                *created,
                *epoch,
                *seq,
                u32::try_from(pos).unwrap_or(u32::MAX),
            )),
            RunPriorities::PerSample(column) => column.get(pos).map(SamplePriority::as_tuple),
        }
    }

    /// Number of entries a per-sample column holds; `None` for the run-wide
    /// shape, which has no column to disagree with anything.
    fn column_len(&self) -> Option<usize> {
        match self {
            RunPriorities::RunWide(_) => None,
            RunPriorities::PerSample(column) => Some(column.len()),
        }
    }

    /// Rejects a per-sample column that is not parallel to a run of `samples`
    /// samples. A short column would leave later samples with no priority and a
    /// long one would carry priorities for samples that do not exist; both are
    /// a typed error, never a silent truncation of either side.
    fn check_len(&self, samples: usize) -> Result<(), QueryError> {
        match self.column_len() {
            None => Ok(()),
            Some(len) if len == samples => Ok(()),
            Some(len) => Err(QueryError::PrioritySampleCountMismatch {
                priorities: len,
                samples,
            }),
        }
    }
}

/// One decoded run of a single series, kept in on-disk order (ascending ts,
/// duplicate timestamps preserved; docs/segment-format.md "Sample order within
/// a page"). `priorities` says where each sample's ADR-0010 §5 dedup key comes
/// from: one run-wide prefix plus array position (every run any object holds
/// today), or an explicit per-sample column (a run-merged run, issue #315).
struct SeriesRun {
    timestamps: Vec<i64>,
    values: Vec<f64>,
    priorities: RunPriorities,
}

/// Counts samples as the k-way merge *yields* them (post-dedup), enforcing
/// the max-samples budget on the yielded stream rather than on a fully
/// materialized window. The budget trips at exactly `max + 1`, so peak work
/// is bounded by the budget itself, not by the query's full result size
/// (docs/query-engine.md "Budgets", count-yielded semantics).
struct YieldBudget {
    yielded: usize,
    max: usize,
}

impl YieldBudget {
    fn count_one(&mut self) -> Result<(), QueryError> {
        self.yielded += 1;
        if self.yielded > self.max {
            return Err(QueryError::TooManySamples {
                count: self.yielded,
                max: self.max,
            });
        }
        Ok(())
    }
}

/// Groups the per-segment SoA runs by series id, then lazily k-way merges
/// each series' runs into ascending, per-timestamp-deduplicated samples.
/// Replaces the old materialized per-timestamp map ("merged window"): no
/// `HashMap<ts, _>` is built and no final sort runs, because each run is
/// already sorted ascending by ts and the merge emits in ts order. The
/// max-samples budget is enforced by counting yielded samples
/// ([`YieldBudget`]); duplicate timestamps resolve under the full total
/// order in [`is_greater`]. `max_series` is enforced incrementally, the
/// moment a new series id would push the map past the cap
/// (ADR-0051 S7 / S4-07), so peak map size is bounded by the cap rather than
/// by however many distinct series the fetch actually returned.
// `pub(crate)` (not private) so the ADR-0071 distributed acceptance test
// (`distrib::tests`) merges a distributed fetch with the exact same total-order
// k-way merge the local path uses, proving byte-identical results rather than
// re-implementing the merge in the test.
pub(crate) fn merge_soa_runs(
    fetched: Vec<Vec<FetchedSeriesSoa>>,
    max_series: usize,
    max_samples: usize,
) -> Result<Vec<SeriesData>, QueryError> {
    let mut by_series: HashMap<SeriesId, (LabelSet, Vec<SeriesRun>)> = HashMap::new();
    for segment_series in fetched {
        for fs in segment_series {
            if !by_series.contains_key(&fs.series_id) && by_series.len() >= max_series {
                return Err(QueryError::TooManySeries {
                    count: by_series.len() + 1,
                    max: max_series,
                });
            }
            let entry = by_series
                .entry(fs.series_id)
                .or_insert_with(|| (fs.labels.clone(), Vec::new()));
            let priorities = match fs.per_sample_priorities {
                Some(column) => RunPriorities::PerSample(column),
                // The common path: run-wide provenance, fourth element from
                // array position.
                None => {
                    RunPriorities::RunWide((fs.created_unix_ns, fs.writer_epoch, fs.writer_seq))
                }
            };
            entry.1.push(SeriesRun {
                timestamps: fs.timestamps,
                values: fs.values,
                priorities,
            });
        }
    }

    let mut budget = YieldBudget {
        yielded: 0,
        max: max_samples,
    };
    let mut out = Vec::with_capacity(by_series.len());
    for (labels, runs) in by_series.into_values() {
        let mut samples = Vec::new();
        merge_series_runs(&runs, &mut budget, &mut samples)?;
        out.push(SeriesData { labels, samples });
    }
    Ok(out)
}

/// Lazily k-way merges one series' per-segment `runs` into `out`, ascending
/// by timestamp with one sample per timestamp. Each run is individually
/// sorted ascending by ts (RSEG page order), so a min-heap keyed by ts
/// suffices; there is no full sort. At each distinct timestamp every
/// candidate across all runs (including duplicate timestamps within a run)
/// is considered and the greatest under [`is_greater`] wins, never arrival
/// order. Every emitted sample is counted through `budget`.
///
/// A candidate's priority comes from its run's [`RunPriorities`], so a
/// run-merged run's explicit per-sample column is read per sample while a
/// run-wide run still derives the fourth element from position. The comparison
/// itself is unchanged: the same four-element tuple, same `f64::to_bits`
/// tie-break.
fn merge_series_runs(
    runs: &[SeriesRun],
    budget: &mut YieldBudget,
    out: &mut Vec<Sample>,
) -> Result<(), QueryError> {
    // Up front, before any sample is emitted: a per-sample column that is not
    // parallel to its run fails the whole merge rather than yielding a prefix
    // of the right answer.
    for run in runs {
        run.priorities.check_len(run.timestamps.len())?;
    }
    // Min-heap of each run's current head as (ts, run_idx); `Reverse` turns
    // the max-heap into a min-heap so the smallest pending ts pops first.
    let mut heap: BinaryHeap<Reverse<(i64, usize)>> = BinaryHeap::new();
    let mut cursors = vec![0usize; runs.len()];
    for (idx, run) in runs.iter().enumerate() {
        if let Some(&ts) = run.timestamps.first() {
            heap.push(Reverse((ts, idx)));
        }
    }

    while let Some(&Reverse((ts, _))) = heap.peek() {
        // Gather the winner across every run head equal to `ts`, draining
        // each run's consecutive equal-ts streak before advancing it.
        let mut best: Option<Candidate> = None;
        while let Some(Reverse((head_ts, idx))) = heap.pop() {
            if head_ts != ts {
                heap.push(Reverse((head_ts, idx)));
                break;
            }
            let run = &runs[idx];
            let mut pos = cursors[idx];
            while pos < run.timestamps.len() && run.timestamps[pos] == ts {
                let Some(priority) = run.priorities.at(pos) else {
                    return Err(QueryError::PrioritySampleCountMismatch {
                        priorities: run.priorities.column_len().unwrap_or(0),
                        samples: run.timestamps.len(),
                    });
                };
                let candidate = Candidate {
                    value: run.values[pos],
                    priority,
                };
                best = match best {
                    Some(current) if is_greater(&current, &candidate) => Some(current),
                    _ => Some(candidate),
                };
                pos += 1;
            }
            cursors[idx] = pos;
            if let Some(&next_ts) = run.timestamps.get(pos) {
                // A run is a decoded RSEG page and must be ascending
                // (docs/segment-format.md "Sample order within a page"). The
                // drain above stops only once `next_ts != ts`; if it fell
                // below `ts` the run itself is out of order, which would
                // otherwise re-enter the heap as a fresh, already-visited
                // minimum and double-emit or misorder output.
                if next_ts < ts {
                    return Err(QueryError::NonMonotonicSamples {
                        prev: ts,
                        next: next_ts,
                    });
                }
                heap.push(Reverse((next_ts, idx)));
            }
        }
        if let Some(candidate) = best {
            budget.count_one()?;
            out.push(Sample {
                ts_ns: ts,
                value: candidate.value,
            });
        }
    }
    Ok(())
}

// --- Native-histogram dedup total order ---
//
// Generalizes `is_greater`/`merge_series_runs` to histogram structural
// comparison by bit pattern. Wired into the live query path:
// `merge_histogram_soa_runs` groups the per-segment histogram runs
// `SegmentFetcher::fetch_histograms` decodes and drains them through
// `merge_histogram_series_runs` below, and `MergedSource::query_histograms`
// serves the converted result to the evaluator's native-histogram path. The
// tests below additionally prove the merge order directly, constructing
// `HistogramValue`s by hand rather than via OTLP/RW decode, mirroring how
// phase C7's ingest plumbing is proven.

/// Bit-pattern total order over one [`HistogramValue`]'s full structure:
/// every float field compared by its raw bit pattern (never `==`/`PartialOrd`
/// on `f64` itself), so NaN payloads and -0.0 are significant, matching
/// `f64::to_bits()`'s role in the scalar tiebreak ([`is_greater`]).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct HistogramSortKey {
    scale: i32,
    zero_threshold_bits: u64,
    sum_bits: Option<u64>,
    custom_values_bits: Option<Vec<u64>>,
    positive_spans: Vec<(i32, u32)>,
    negative_spans: Vec<(i32, u32)>,
    counts: CountsSortKey,
    reset_hint_rank: u8,
}

/// Bit-pattern projection of [`ravel_segment::HistogramCounts`]. Variant
/// order (`Int` before `Float`) gives the two kinds a stable, deterministic
/// relative rank; nothing in the format requires one kind to structurally
/// outrank the other, so any fixed order is correct as long as it never
/// changes (it decides duplicate-sample winners).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum CountsSortKey {
    Int {
        zero_count: u64,
        count: u64,
        positive: Vec<u64>,
        negative: Vec<u64>,
    },
    Float {
        zero_count_bits: u64,
        count_bits: u64,
        positive_bits: Vec<u64>,
        negative_bits: Vec<u64>,
    },
}

/// Stable, deterministic rank for [`ravel_segment::ResetHint`] (which has no
/// `Ord` of its own): only used to make [`HistogramSortKey`] total, not tied
/// to the format's wire encoding.
fn reset_hint_rank(hint: ravel_segment::ResetHint) -> u8 {
    use ravel_segment::ResetHint;
    match hint {
        ResetHint::Unknown => 0,
        ResetHint::Yes => 1,
        ResetHint::No => 2,
        ResetHint::Gauge => 3,
    }
}

fn spans_sort_key(spans: &[ravel_segment::HistogramSpan]) -> Vec<(i32, u32)> {
    spans.iter().map(|s| (s.offset, s.length)).collect()
}

fn histogram_sort_key(v: &ravel_segment::HistogramValue) -> HistogramSortKey {
    use ravel_segment::HistogramCounts;

    let counts = match &v.counts {
        HistogramCounts::Int {
            zero_count,
            count,
            positive,
            negative,
        } => CountsSortKey::Int {
            zero_count: *zero_count,
            count: *count,
            positive: positive.clone(),
            negative: negative.clone(),
        },
        HistogramCounts::Float {
            zero_count,
            count,
            positive,
            negative,
        } => CountsSortKey::Float {
            zero_count_bits: zero_count.to_bits(),
            count_bits: count.to_bits(),
            positive_bits: positive.iter().map(|f| f.to_bits()).collect(),
            negative_bits: negative.iter().map(|f| f.to_bits()).collect(),
        },
    };
    HistogramSortKey {
        scale: v.scale,
        zero_threshold_bits: v.zero_threshold.to_bits(),
        sum_bits: v.sum.map(f64::to_bits),
        custom_values_bits: v
            .custom_values
            .as_ref()
            .map(|cv| cv.iter().map(|f| f.to_bits()).collect()),
        positive_spans: spans_sort_key(&v.positive_spans),
        negative_spans: spans_sort_key(&v.negative_spans),
        counts,
        reset_hint_rank: reset_hint_rank(v.reset_hint),
    }
}

/// Histogram counterpart to [`Candidate`]: same provenance priority, paired
/// with a full [`HistogramValue`] instead of a plain `f64`.
struct HistogramCandidate {
    value: ravel_segment::HistogramValue,
    priority: (i64, u64, u64, u32),
}

/// Histogram counterpart to [`is_greater`]: same priority-prefix-first
/// total order, tie-broken by [`histogram_sort_key`] instead of a plain
/// `value.to_bits()`.
fn histogram_is_greater(a: &HistogramCandidate, b: &HistogramCandidate) -> bool {
    (a.priority, histogram_sort_key(&a.value)) > (b.priority, histogram_sort_key(&b.value))
}

/// Histogram counterpart to [`SeriesRun`]: one decoded run of a single
/// histogram-kind series, kept in on-disk order, carrying its dedup priorities
/// in either [`RunPriorities`] shape.
#[derive(Debug, Clone)]
struct HistogramSeriesRun {
    timestamps: Vec<i64>,
    values: Vec<ravel_segment::HistogramValue>,
    priorities: RunPriorities,
}

/// Histogram counterpart to [`merge_series_runs`]: identical k-way merge
/// shape (min-heap by ts, drain same-ts heads, [`histogram_is_greater`]
/// picks the winner), substituting [`HistogramCandidate`] for [`Candidate`]
/// and yielding [`ravel_segment::HistogramSample`]s. Priorities are read
/// through [`RunPriorities`] per sample, exactly as on the scalar path.
fn merge_histogram_series_runs(
    runs: &[HistogramSeriesRun],
    budget: &mut YieldBudget,
    out: &mut Vec<ravel_segment::HistogramSample>,
) -> Result<(), QueryError> {
    for run in runs {
        run.priorities.check_len(run.timestamps.len())?;
    }
    let mut heap: BinaryHeap<Reverse<(i64, usize)>> = BinaryHeap::new();
    let mut cursors = vec![0usize; runs.len()];
    for (idx, run) in runs.iter().enumerate() {
        if let Some(&ts) = run.timestamps.first() {
            heap.push(Reverse((ts, idx)));
        }
    }

    while let Some(&Reverse((ts, _))) = heap.peek() {
        let mut best: Option<HistogramCandidate> = None;
        while let Some(Reverse((head_ts, idx))) = heap.pop() {
            if head_ts != ts {
                heap.push(Reverse((head_ts, idx)));
                break;
            }
            let run = &runs[idx];
            let mut pos = cursors[idx];
            while pos < run.timestamps.len() && run.timestamps[pos] == ts {
                let Some(priority) = run.priorities.at(pos) else {
                    return Err(QueryError::PrioritySampleCountMismatch {
                        priorities: run.priorities.column_len().unwrap_or(0),
                        samples: run.timestamps.len(),
                    });
                };
                let candidate = HistogramCandidate {
                    value: run.values[pos].clone(),
                    priority,
                };
                best = match best {
                    Some(current) if histogram_is_greater(&current, &candidate) => Some(current),
                    _ => Some(candidate),
                };
                pos += 1;
            }
            cursors[idx] = pos;
            if let Some(&next_ts) = run.timestamps.get(pos) {
                if next_ts < ts {
                    return Err(QueryError::NonMonotonicSamples {
                        prev: ts,
                        next: next_ts,
                    });
                }
                heap.push(Reverse((next_ts, idx)));
            }
        }
        if let Some(candidate) = best {
            budget.count_one()?;
            out.push(ravel_segment::HistogramSample {
                ts_ns: ts,
                value: candidate.value,
            });
        }
    }
    Ok(())
}

/// Converts one storage-model [`ravel_segment::HistogramValue`] to the
/// evaluator's float working model [`FloatHistogram`]. Integer counts
/// are widened to `f64` exactly as Prometheus converts an integer histogram to
/// its `FloatHistogram` before evaluation (`ravel_promql::source::HistogramSample`
/// doc); span layouts and float fields carry over verbatim. A sample with no
/// stored `sum` maps to `NaN` (the honest "sum unknown" float value); every
/// native histogram Ravel ingests today carries a sum, so this is the
/// unreachable-in-practice edge, not the norm.
fn histogram_value_to_float(v: &ravel_segment::HistogramValue) -> FloatHistogram {
    use ravel_segment::HistogramCounts;

    let spans = |src: &[ravel_segment::HistogramSpan]| -> Vec<Span> {
        src.iter()
            .map(|s| Span {
                offset: s.offset,
                length: s.length,
            })
            .collect()
    };

    let (zero_count, count, positive_buckets, negative_buckets) = match &v.counts {
        HistogramCounts::Int {
            zero_count,
            count,
            positive,
            negative,
        } => (
            *zero_count as f64,
            *count as f64,
            positive.iter().map(|&c| c as f64).collect(),
            negative.iter().map(|&c| c as f64).collect(),
        ),
        HistogramCounts::Float {
            zero_count,
            count,
            positive,
            negative,
        } => (*zero_count, *count, positive.clone(), negative.clone()),
    };

    FloatHistogram {
        counter_reset_hint: reset_hint_to_float(v.reset_hint),
        scale: v.scale,
        zero_threshold: v.zero_threshold,
        zero_count,
        count,
        sum: v.sum.unwrap_or(f64::NAN),
        positive_spans: spans(&v.positive_spans),
        negative_spans: spans(&v.negative_spans),
        positive_buckets,
        negative_buckets,
        custom_values: v.custom_values.clone().unwrap_or_default(),
    }
}

/// Maps [`ravel_segment::ResetHint`] to the evaluator's own
/// [`ravel_promql::ResetHint`] (identical four states, distinct types across
/// the crate boundary).
fn reset_hint_to_float(hint: ravel_segment::ResetHint) -> ravel_promql::ResetHint {
    use ravel_promql::ResetHint as F;
    use ravel_segment::ResetHint as S;
    match hint {
        S::Unknown => F::Unknown,
        S::Yes => F::Yes,
        S::No => F::No,
        S::Gauge => F::Gauge,
    }
}

/// Histogram counterpart to [`merge_soa_runs`]: groups the per-segment
/// histogram runs by series id, lazily k-way merges each series' runs through
/// [`merge_histogram_series_runs`] (same ascending-ts, per-timestamp-dedup,
/// full-total-order winner selection as the scalar merge), then converts each
/// merged storage-model sample to the evaluator's float model for the built
/// [`HistogramSeriesData`]. `max_series`/`max_samples` are enforced exactly as
/// on the scalar path.
fn merge_histogram_soa_runs(
    fetched: Vec<Vec<FetchedHistogramSeries>>,
    max_series: usize,
    max_samples: usize,
) -> Result<Vec<HistogramSeriesData>, QueryError> {
    let mut by_series: HashMap<SeriesId, (LabelSet, Vec<HistogramSeriesRun>)> = HashMap::new();
    for segment_series in fetched {
        for fs in segment_series {
            if !by_series.contains_key(&fs.series_id) && by_series.len() >= max_series {
                return Err(QueryError::TooManySeries {
                    count: by_series.len() + 1,
                    max: max_series,
                });
            }
            let entry = by_series
                .entry(fs.series_id)
                .or_insert_with(|| (fs.labels.clone(), Vec::new()));
            let priorities = match fs.per_sample_priorities {
                Some(column) => RunPriorities::PerSample(column),
                None => {
                    RunPriorities::RunWide((fs.created_unix_ns, fs.writer_epoch, fs.writer_seq))
                }
            };
            entry.1.push(HistogramSeriesRun {
                timestamps: fs.timestamps,
                values: fs.values,
                priorities,
            });
        }
    }

    let mut budget = YieldBudget {
        yielded: 0,
        max: max_samples,
    };
    let mut out = Vec::with_capacity(by_series.len());
    for (labels, runs) in by_series.into_values() {
        let mut merged = Vec::new();
        merge_histogram_series_runs(&runs, &mut budget, &mut merged)?;
        let samples = merged
            .into_iter()
            .map(|s| ravel_promql::HistogramSample {
                ts_ns: s.ts_ns,
                value: histogram_value_to_float(&s.value),
            })
            .collect();
        out.push(HistogramSeriesData { labels, samples });
    }
    Ok(out)
}

// --- Cross-cluster histogram union (issue #441) ---
//
// Each cluster's own `merge_histogram_soa_runs` call already resolved every
// intra-cluster duplicate via provenance + `histogram_sort_key`, so by the
// time two `HistogramSeriesData` values reach the cross-cluster combine step
// there is no provenance left to compare (the type carries only `labels` and
// already-merged `samples`, ravel-promql's `source.rs` doc). A same-label
// collision across clusters is unspecified-by-design, exactly like the
// scalar merge's per-timestamp winner (`is_greater`'s bit-pattern tiebreak);
// the fix is to keep every sample from both clusters (this is a union, not a
// pick), breaking only an exact-timestamp overlap with the same
// deterministic-bit-pattern philosophy `histogram_is_greater` uses for the
// storage model, adapted to the evaluator's `FloatHistogram`.

/// Bit-pattern total order over one [`FloatHistogram`]'s structure, the
/// evaluator-float-model counterpart of [`HistogramSortKey`]/
/// [`histogram_sort_key`]: every float field compared by its raw bit
/// pattern, never `==`/`PartialOrd` on `f64` itself, so NaN payloads and
/// -0.0 are significant.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct FloatHistogramSortKey {
    scale: i32,
    zero_threshold_bits: u64,
    zero_count_bits: u64,
    count_bits: u64,
    sum_bits: u64,
    positive_spans: Vec<(i32, u32)>,
    negative_spans: Vec<(i32, u32)>,
    positive_bucket_bits: Vec<u64>,
    negative_bucket_bits: Vec<u64>,
    custom_values_bits: Vec<u64>,
    reset_hint_rank: u8,
}

/// Stable, deterministic rank for [`ravel_promql::ResetHint`] (which has no
/// `Ord` of its own), the `FloatHistogram` counterpart of
/// [`reset_hint_rank`]: only used to make [`FloatHistogramSortKey`] total.
fn float_reset_hint_rank(hint: ravel_promql::ResetHint) -> u8 {
    use ravel_promql::ResetHint;
    match hint {
        ResetHint::Unknown => 0,
        ResetHint::Yes => 1,
        ResetHint::No => 2,
        ResetHint::Gauge => 3,
    }
}

fn float_histogram_sort_key(v: &FloatHistogram) -> FloatHistogramSortKey {
    FloatHistogramSortKey {
        scale: v.scale,
        zero_threshold_bits: v.zero_threshold.to_bits(),
        zero_count_bits: v.zero_count.to_bits(),
        count_bits: v.count.to_bits(),
        sum_bits: v.sum.to_bits(),
        positive_spans: spans_sort_key_float(&v.positive_spans),
        negative_spans: spans_sort_key_float(&v.negative_spans),
        positive_bucket_bits: v.positive_buckets.iter().map(|f| f.to_bits()).collect(),
        negative_bucket_bits: v.negative_buckets.iter().map(|f| f.to_bits()).collect(),
        custom_values_bits: v.custom_values.iter().map(|f| f.to_bits()).collect(),
        reset_hint_rank: float_reset_hint_rank(v.counter_reset_hint),
    }
}

fn spans_sort_key_float(spans: &[ravel_promql::Span]) -> Vec<(i32, u32)> {
    spans.iter().map(|s| (s.offset, s.length)).collect()
}

/// Unions two ascending-`ts_ns` histogram sample lists for the same label
/// set (both already satisfy `HistogramSeriesData::samples`'s documented
/// ascending-sort contract, so this is a plain two-pointer merge, not a
/// k-way heap: each input is already one cluster's fully deduped result).
/// Every sample from both inputs survives; an exact-timestamp collision is
/// resolved by [`float_histogram_sort_key`]'s deterministic order rather
/// than one whole side winning.
fn union_histogram_samples(
    a: Vec<ravel_promql::HistogramSample>,
    b: Vec<ravel_promql::HistogramSample>,
) -> Vec<ravel_promql::HistogramSample> {
    let mut out = Vec::with_capacity(a.len() + b.len());
    let mut ai = 0usize;
    let mut bi = 0usize;
    while ai < a.len() && bi < b.len() {
        match a[ai].ts_ns.cmp(&b[bi].ts_ns) {
            std::cmp::Ordering::Less => {
                out.push(a[ai].clone());
                ai += 1;
            }
            std::cmp::Ordering::Greater => {
                out.push(b[bi].clone());
                bi += 1;
            }
            std::cmp::Ordering::Equal => {
                let winner = if float_histogram_sort_key(&b[bi].value)
                    > float_histogram_sort_key(&a[ai].value)
                {
                    b[bi].clone()
                } else {
                    a[ai].clone()
                };
                out.push(winner);
                ai += 1;
                bi += 1;
            }
        }
    }
    out.extend_from_slice(&a[ai..]);
    out.extend_from_slice(&b[bi..]);
    out
}

/// Inserts `series` into `combined_histograms`, unioning with any series
/// already present under the same label set instead of dropping one whole
/// side (issue #441: the previous `.entry(...).or_insert(...)` silently
/// discarded every sample from every cluster but the first to insert).
fn insert_or_union_histogram_series(
    combined_histograms: &mut HashMap<LabelSet, HistogramSeriesData>,
    series: HistogramSeriesData,
) {
    use std::collections::hash_map::Entry;
    match combined_histograms.entry(series.labels.clone()) {
        Entry::Occupied(mut e) => {
            let merged = union_histogram_samples(e.get().samples.clone(), series.samples);
            e.get_mut().samples = merged;
        }
        Entry::Vacant(e) => {
            e.insert(series);
        }
    }
}

/// A `SeriesSource` backed by the per-series output of the lazy k-way merge
/// ([`merge_soa_runs`] for scalar series, [`merge_histogram_soa_runs`] for
/// native-histogram series), not a materialized per-timestamp window
/// (docs/query-engine.md / `ravel_promql::source` module doc: by the time
/// the evaluator runs, everything is plain, synchronous, in-memory data).
/// The ADR-0103 pushdown result collected on the coordinator: the exact
/// matcher set and reduction window this count table answers for, plus one
/// `(labels, count)` per series a worker returned. Populated by
/// [`QueryEngine::prefetch`] only when a query had an eligible instant
/// `count_over_time` matcher set; `None` on every other query.
///
/// `MergedSource::query_precomputed_count` reads this table now: when a query
/// resolved an eligible instant `count_over_time` matcher set and its workers
/// honored the partial-aggregate request, that override returns these counts
/// for the exact `(matchers, start_ns, end_ns)`, so the T4b fast path in
/// `eval_call` fires instead of the raw fetch-and-reduce path.
#[derive(Debug, Clone)]
struct PrecomputedCount {
    /// The matcher set this table answers for (the one eligible
    /// `count_over_time` selector's resolved matchers).
    matchers: Vec<LabelMatcher>,
    /// Exclusive lower bound of the reduction window the workers counted over.
    start_ns: i64,
    /// Inclusive upper bound of the reduction window.
    end_ns: i64,
    /// One per-series count, ordered by label set (see `sorted_pushdown_counts`).
    counts: Vec<(LabelSet, u64)>,
}

/// Build the pushdown count table from the collected worker partials: drop a
/// zero-in-window count (a series with no output sample, per ADR-0103's
/// amendment) and order the survivors by label set.
///
/// The order is deliberate. The raw distributed path sorts its merged series
/// by this exact comparison before the evaluator sees them, but the collected
/// partials arrive in slice-completion order under the fan-out's
/// `buffer_unordered`, which varies from run to run. Sorting here gives the
/// pushdown path the same stable, backend-order-independent encounter order as
/// the raw path, so any consumer of `query_precomputed_count` sees one order
/// rather than the arrival order of whichever slice finished first.
pub(crate) fn sorted_pushdown_counts(
    partials: Vec<crate::distrib::codec::PartialAggregate>,
) -> Vec<(LabelSet, u64)> {
    let mut counts: Vec<(LabelSet, u64)> = partials
        .into_iter()
        .filter_map(|p| p.count.and_then(|c| (c != 0).then_some((p.labels, c))))
        .collect();
    counts.sort_by(|a, b| a.0.iter().cmp(b.0.iter()));
    counts
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod pushdown_count_sort_tests {
    use ravel_types::{Label, LabelSet, SeriesId};

    use super::sorted_pushdown_counts;
    use crate::distrib::codec::PartialAggregate;

    fn labels(id: u8) -> LabelSet {
        LabelSet::new(vec![
            Label {
                name: "__name__".to_string(),
                value: "http_requests_total".to_string(),
            },
            Label {
                name: "id".to_string(),
                value: format!("{id:02}"),
            },
        ])
        .expect("valid labels")
    }

    fn partial(id: u8, count: u64) -> PartialAggregate {
        PartialAggregate {
            series_id: SeriesId([id; 16]),
            labels: labels(id),
            count: Some(count),
            min: None,
            max: None,
        }
    }

    /// The collected partials arrive in slice-completion order, which varies
    /// run to run. `sorted_pushdown_counts` must produce the same label-set
    /// order the raw path uses, independent of that arrival order.
    ///
    /// Reverting the `counts.sort_by(...)` line in `sorted_pushdown_counts`
    /// makes this fail: the two orders come back different, and the equal-count
    /// tie means the divergence is not masked by any value difference.
    #[test]
    fn orders_by_label_set_independent_of_arrival_order() {
        // Ten series, every count tied at 5, so nothing but the label set can
        // break the order.
        let ascending: Vec<PartialAggregate> = (0..10).map(|id| partial(id, 5)).collect();
        let mut descending = ascending.clone();
        descending.reverse();
        let mut scrambled = ascending.clone();
        scrambled.swap(0, 7);
        scrambled.swap(2, 9);
        scrambled.swap(3, 5);

        let from_ascending = sorted_pushdown_counts(ascending);
        let from_descending = sorted_pushdown_counts(descending);
        let from_scrambled = sorted_pushdown_counts(scrambled);

        // All three arrival orders collapse to one deterministic table.
        assert_eq!(from_ascending, from_descending);
        assert_eq!(from_ascending, from_scrambled);

        // And that table is in ascending label-set order (the exact
        // comparison the raw path applies to its merged series), 00..09.
        let ids: Vec<String> = from_ascending
            .iter()
            .map(|(ls, _)| {
                ls.iter()
                    .find(|l| l.name == "id")
                    .map(|l| l.value.clone())
                    .expect("id label present")
            })
            .collect();
        let expected: Vec<String> = (0..10).map(|id| format!("{id:02}")).collect();
        assert_eq!(ids, expected, "count table is not in label-set order");
    }

    /// A zero-in-window count is dropped (ADR-0103 amendment: no output sample
    /// for an empty window), and an absent count is dropped too, while the
    /// nonzero survivors stay sorted.
    #[test]
    fn drops_zero_and_absent_counts_and_keeps_order() {
        let partials = vec![
            partial(3, 7),
            partial(1, 0),
            PartialAggregate {
                series_id: SeriesId([9; 16]),
                labels: labels(9),
                count: None,
                min: None,
                max: None,
            },
            partial(0, 2),
        ];
        let counts = sorted_pushdown_counts(partials);
        let ids: Vec<(String, u64)> = counts
            .iter()
            .map(|(ls, c)| {
                (
                    ls.iter()
                        .find(|l| l.name == "id")
                        .map(|l| l.value.clone())
                        .expect("id label present"),
                    *c,
                )
            })
            .collect();
        assert_eq!(
            ids,
            vec![("00".to_string(), 2), ("03".to_string(), 7)],
            "zero and absent counts must drop, survivors sorted by label set"
        );
    }
}

struct MergedSource {
    series: Vec<SeriesData>,
    histogram_series: Vec<HistogramSeriesData>,
    /// ADR-1103 log-derived series (`ravel_log_lines`/`ravel_log_bytes`),
    /// merged in by `prefetch`'s log lane. Consulted by `query` only when
    /// the matcher set names a log metric (`log_series::log_metric_of`);
    /// never by `query_histograms` or `query_precomputed_count`, which
    /// have no log-signal counterpart.
    log_series: Vec<SeriesData>,
    /// ADR-0103 collected pushdown count table. Written by `prefetch` and read
    /// by `query_precomputed_count` (this impl) on the T4b fast path.
    precomputed_count: Option<PrecomputedCount>,
    /// The sample folds' reservations for `series` and `histogram_series`,
    /// held for as long as the evaluation reads them (issue #4118). Never
    /// read: dropping the source releases them.
    _held: Vec<ravel_memory::Reservation>,
}

impl MergedSource {
    /// Every sample an evaluation over this source can read, the figure the
    /// read gate's evaluation floor is compared against (ADR-1702 decision 1).
    /// A pushdown count table contributes one per series count it carries.
    fn sample_count(&self) -> u64 {
        let float = self
            .series
            .iter()
            .chain(&self.log_series)
            .map(|s| s.samples.len())
            .sum::<usize>();
        let histogram = self
            .histogram_series
            .iter()
            .map(|s| s.samples.len())
            .sum::<usize>();
        let counted = self
            .precomputed_count
            .as_ref()
            .map_or(0, |c| c.counts.len());
        (float as u64)
            .saturating_add(histogram as u64)
            .saturating_add(counted as u64)
    }

    /// A matcher set fetched as a pushed operation holds counts and no raw
    /// samples, so a raw read of it is refused rather than answered empty.
    fn refuse_pushed_selector(&self, matchers: &[LabelMatcher]) -> Result<(), SourceError> {
        match &self.precomputed_count {
            Some(pc) if pc.matchers.as_slice() == matchers => {
                Err(SourceError::PushedSelectorHasNoRawSource)
            }
            _ => Ok(()),
        }
    }
}

/// Index range of the samples inside the inclusive `window`, found by two
/// binary searches. `samples` must be ascending by timestamp (the
/// `SeriesSource` contract); equal timestamps stay together because both
/// searches compare against the bound value. An inverted window yields an
/// empty range.
fn window_slice<T>(
    samples: &[T],
    ts_ns: impl Fn(&T) -> i64,
    window: TimeRange,
) -> std::ops::Range<usize> {
    let lo = samples.partition_point(|sm| ts_ns(sm) < window.start_ns);
    let hi = samples.partition_point(|sm| ts_ns(sm) <= window.end_ns);
    lo..hi.max(lo)
}

impl SeriesSource for MergedSource {
    fn query(
        &self,
        matchers: &[LabelMatcher],
        window: TimeRange,
    ) -> Result<Vec<SeriesData>, SourceError> {
        self.refuse_pushed_selector(matchers)?;
        let is_log_pool = log_series::log_metric_of(matchers).is_some();
        let pool = if is_log_pool {
            &self.log_series
        } else {
            &self.series
        };
        // `fetch_log_series` already applied every `__body__` matcher per
        // record (ADR-1103 decision 3: `__body__` is a per-record pseudo-label,
        // never a member of a log series' `LabelSet`). Re-checking it here
        // against `s.labels` would hit matchers.rs's absent-label-as-empty-
        // string rule and wrongly drop every series for a non-empty-matching
        // `__body__` matcher.
        let label_matchers: Vec<&LabelMatcher> = if is_log_pool {
            matchers
                .iter()
                .filter(|m| m.name != log_series::BODY_MATCHER_LABEL)
                .collect()
        } else {
            matchers.iter().collect()
        };
        Ok(pool
            .iter()
            .filter(|s| label_matchers.iter().all(|m| m.is_match(&s.labels)))
            .map(|s| SeriesData {
                labels: s.labels.clone(),
                samples: s.samples[window_slice(&s.samples, |sm| sm.ts_ns, window)].to_vec(),
            })
            .collect())
    }

    /// Native-histogram counterpart to [`query`](Self::query): the same
    /// matcher-filter-then-window-clip over the already-merged histogram
    /// series. A series is scalar or histogram in storage, never both, so this
    /// and `query` partition the merged source with no overlap.
    fn query_histograms(
        &self,
        matchers: &[LabelMatcher],
        window: TimeRange,
    ) -> Result<Vec<HistogramSeriesData>, SourceError> {
        self.refuse_pushed_selector(matchers)?;
        Ok(self
            .histogram_series
            .iter()
            .filter(|s| matches_series(matchers, &s.labels))
            .map(|s| HistogramSeriesData {
                labels: s.labels.clone(),
                samples: s.samples[window_slice(&s.samples, |sm| sm.ts_ns, window)].to_vec(),
            })
            .collect())
    }

    /// ADR-0103 pushdown fast path: when `prefetch` stashed a collected
    /// pushdown count table for exactly this `(matchers, start_ns, end_ns)`,
    /// hand it back so the evaluator skips fetching and reducing raw samples.
    /// The bounds must match verbatim: `start_ns`/`end_ns` are the range
    /// function's own exclusive-start/inclusive-end window (not a `TimeRange`),
    /// the same values `prefetch` derived for the eligible target.
    fn query_precomputed_count(
        &self,
        matchers: &[LabelMatcher],
        start_ns: i64,
        end_ns: i64,
    ) -> Result<Option<Vec<(LabelSet, u64)>>, SourceError> {
        match &self.precomputed_count {
            Some(pc)
                if pc.matchers.as_slice() == matchers
                    && pc.start_ns == start_ns
                    && pc.end_ns == end_ns =>
            {
                Ok(Some(pc.counts.clone()))
            }
            _ => Ok(None),
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod merge_tests {
    use ravel_types::{Label, LabelSet, SeriesId};

    use super::*;
    use crate::fetcher::FetchedSeriesSoa;

    fn labels(series: u8) -> LabelSet {
        LabelSet::new(vec![Label {
            name: "__name__".to_string(),
            value: format!("metric_{series}"),
        }])
        .expect("valid labels")
    }

    /// One decoded per-segment run of `series` at the given provenance.
    #[allow(clippy::too_many_arguments)]
    fn run(
        series: u8,
        ts: &[i64],
        vals: &[f64],
        created: i64,
        epoch: u64,
        seq: u64,
    ) -> FetchedSeriesSoa {
        assert_eq!(ts.len(), vals.len());
        FetchedSeriesSoa {
            series_id: SeriesId([series; 16]),
            labels: labels(series),
            timestamps: ts.to_vec(),
            values: vals.to_vec(),
            created_unix_ns: created,
            writer_epoch: epoch,
            writer_seq: seq,
            per_sample_priorities: None,
        }
    }

    /// Merges with generous budgets and returns the per-series output.
    fn merge(segments: Vec<Vec<FetchedSeriesSoa>>) -> Vec<SeriesData> {
        merge_soa_runs(segments, 10_000, usize::MAX).expect("merge")
    }

    /// Merges a single-series, single-timestamp scenario and returns the raw
    /// bits of the one winning sample's value, so bit-exact ties are checked
    /// without float `==`.
    fn winner_bits(segments: Vec<Vec<FetchedSeriesSoa>>) -> u64 {
        let mut out = merge(segments);
        assert_eq!(out.len(), 1, "exactly one series expected");
        let series = out.pop().expect("one series");
        assert_eq!(series.samples.len(), 1, "exactly one timestamp expected");
        series.samples[0].value.to_bits()
    }

    #[test]
    fn created_unix_ns_decides_winner() {
        // Two segments, same ts, differ only in created_unix_ns: greatest wins.
        let older = run(1, &[5], &[1.0], 10, 0, 0);
        let newer = run(1, &[5], &[2.0], 20, 0, 0);
        assert_eq!(
            winner_bits(vec![vec![older.clone()], vec![newer.clone()]]),
            2.0f64.to_bits()
        );
        // Order-independent: swap the two segments, same winner.
        assert_eq!(
            winner_bits(vec![vec![newer], vec![older]]),
            2.0f64.to_bits()
        );
    }

    #[test]
    fn writer_epoch_decides_when_created_ties() {
        let lo = run(1, &[5], &[1.0], 100, 1, 9);
        let hi = run(1, &[5], &[2.0], 100, 2, 0);
        assert_eq!(
            winner_bits(vec![vec![lo.clone()], vec![hi.clone()]]),
            2.0f64.to_bits()
        );
        assert_eq!(winner_bits(vec![vec![hi], vec![lo]]), 2.0f64.to_bits());
    }

    #[test]
    fn writer_seq_decides_when_created_and_epoch_tie() {
        let lo = run(1, &[5], &[1.0], 100, 3, 7);
        let hi = run(1, &[5], &[2.0], 100, 3, 8);
        assert_eq!(
            winner_bits(vec![vec![lo.clone()], vec![hi.clone()]]),
            2.0f64.to_bits()
        );
        assert_eq!(winner_bits(vec![vec![hi], vec![lo]]), 2.0f64.to_bits());
    }

    #[test]
    fn in_page_index_decides_within_one_segment() {
        // One run, duplicate ts: the later position (greater in-page index)
        // wins even though the whole provenance prefix is identical.
        let dup = run(1, &[5, 5], &[1.0, 2.0], 100, 3, 8);
        assert_eq!(winner_bits(vec![vec![dup]]), 2.0f64.to_bits());
    }

    #[test]
    fn in_page_index_decides_across_segments() {
        // Same provenance prefix in two segments, but one run carries the
        // sample at index 1 (a leading same-ts sample), the other at index 0.
        // Greater index wins regardless of value magnitude.
        let idx0 = run(1, &[5], &[100.0], 100, 3, 8);
        let idx1 = run(1, &[5, 5], &[1.0, 2.0], 100, 3, 8);
        // idx1's winning candidate is at position 1 (value 2.0); across the
        // two runs it beats idx0's position-0 candidate (value 100.0).
        assert_eq!(winner_bits(vec![vec![idx0], vec![idx1]]), 2.0f64.to_bits());
    }

    #[test]
    fn value_bits_break_full_priority_tie() {
        // Two segments, identical provenance, each a single index-0 sample:
        // the full priority tuple ties, so value.to_bits() (greatest) decides.
        // -1.0 has the sign bit set, so its bit pattern exceeds 1.0's despite
        // being numerically smaller: proves the tiebreak is on bits, not value.
        let pos = run(1, &[5], &[1.0], 100, 3, 8);
        let neg = run(1, &[5], &[-1.0], 100, 3, 8);
        assert_eq!(winner_bits(vec![vec![pos], vec![neg]]), (-1.0f64).to_bits());
    }

    #[test]
    fn k_way_merge_yields_sorted_deduped_stream() {
        // Interleaved timestamps across three runs, plus a cross-segment
        // duplicate at ts=3 (newer created wins) and a within-run duplicate
        // at ts=5 in run b.
        let a = run(1, &[1, 4], &[10.0, 40.0], 5, 0, 0);
        let b = run(1, &[3, 5, 5], &[3.1, 5.0, 5.9], 5, 0, 1);
        let c = run(1, &[2, 3], &[2.0, 3.2], 9, 0, 0); // ts=3 newer created
        let out = merge(vec![vec![a], vec![b], vec![c]]);
        assert_eq!(out.len(), 1);
        let s = &out[0];
        let got: Vec<(i64, u64)> = s
            .samples
            .iter()
            .map(|x| (x.ts_ns, x.value.to_bits()))
            .collect();
        let want: Vec<(i64, u64)> = vec![
            (1, 10.0f64.to_bits()),
            (2, 2.0f64.to_bits()),
            (3, 3.2f64.to_bits()), // c's created=9 beats b's created=5
            (4, 40.0f64.to_bits()),
            (5, 5.9f64.to_bits()), // within-run: index 2 beats index 1
        ];
        assert_eq!(got, want);
    }

    #[test]
    fn distinct_series_produce_distinct_output() {
        let s1 = run(1, &[1, 2], &[1.0, 2.0], 0, 0, 0);
        let s2 = run(2, &[3], &[3.0], 0, 0, 0);
        let out = merge(vec![vec![s1, s2]]);
        assert_eq!(out.len(), 2);
        let total: usize = out.iter().map(|s| s.samples.len()).sum();
        assert_eq!(total, 3);
    }

    #[test]
    fn budget_trips_at_max_plus_one_on_yield() {
        // Three distinct samples, budget of 2: the merge must error on the
        // third yielded sample, reporting count = max + 1 exactly.
        let seg = vec![vec![run(1, &[1, 2, 3], &[1.0, 2.0, 3.0], 0, 0, 0)]];
        let err = merge_soa_runs(seg, 10_000, 2).expect_err("over budget");
        match err {
            QueryError::TooManySamples { count, max } => {
                assert_eq!(count, 3);
                assert_eq!(max, 2);
            }
            other => panic!("expected TooManySamples, got {other:?}"),
        }
    }

    #[test]
    fn budget_counts_yielded_not_materialized() {
        // Duplicates collapse before counting: two segments each with the
        // same three timestamps yield only three samples, within a budget of
        // three. A count-materialized budget would have seen six.
        let a = run(1, &[1, 2, 3], &[1.0, 2.0, 3.0], 1, 0, 0);
        let b = run(1, &[1, 2, 3], &[9.0, 9.0, 9.0], 2, 0, 0);
        let out = merge_soa_runs(vec![vec![a], vec![b]], 10_000, 3).expect("within budget");
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].samples.len(), 3);
    }

    #[test]
    fn budget_error_is_order_independent() {
        // Same sample set, two segment orderings: the tripped count is
        // identical because it counts yielded, not iteration order.
        let a = run(1, &[1, 3], &[1.0, 3.0], 0, 0, 0);
        let b = run(1, &[2, 4], &[2.0, 4.0], 0, 0, 0);
        let e1 = merge_soa_runs(vec![vec![a.clone()], vec![b.clone()]], 10_000, 3)
            .expect_err("over budget");
        let e2 = merge_soa_runs(vec![vec![b], vec![a]], 10_000, 3).expect_err("over budget");
        let count = |e: &QueryError| match e {
            QueryError::TooManySamples { count, .. } => *count,
            other => panic!("expected TooManySamples, got {other:?}"),
        };
        assert_eq!(count(&e1), 4);
        assert_eq!(count(&e2), 4);
    }

    #[test]
    fn max_series_enforced() {
        let seg = vec![vec![
            run(1, &[1], &[1.0], 0, 0, 0),
            run(2, &[1], &[1.0], 0, 0, 0),
        ]];
        let err = merge_soa_runs(seg, 1, usize::MAX).expect_err("too many series");
        match err {
            QueryError::TooManySeries { count, max } => {
                assert_eq!(count, 2);
                assert_eq!(max, 1);
            }
            other => panic!("expected TooManySeries, got {other:?}"),
        }
    }

    // The bytes-scanned budget (ADR-0061 decision 1) is no longer
    // enforced inside `merge_soa_runs`; it moved into the two fetch fan-outs so
    // it can cancel a query mid-scan rather than after every byte is already
    // fetched. The end-to-end proof (real cancellation, GET-count short-circuit,
    // and the empty-input case) lives in tests/bytes_scanned_budget.rs; the
    // former synchronous merge-level unit tests could not prove cancellation
    // and were removed with the check they exercised.

    #[test]
    fn non_ascending_run_is_a_typed_error_not_wrong_data() {
        // Run A itself is not ascending (ts=[5,3]), violating the RSEG page
        // order precondition. Without a guard this reintroduces ts=5's
        // remainder as a fresh heap minimum after ts=3 has already been
        // processed, silently double-emitting and misordering output
        // instead of surfacing the corruption.
        let a = run(1, &[5, 3], &[50.0, 30.0], 100, 0, 0);
        let b = run(1, &[3], &[99.0], 1, 0, 0);
        let err = merge_soa_runs(vec![vec![a], vec![b]], 10_000, usize::MAX)
            .expect_err("non-ascending run must error, not emit reordered data");
        match err {
            QueryError::NonMonotonicSamples { prev, next } => {
                assert_eq!(prev, 5);
                assert_eq!(next, 3);
            }
            other => panic!("expected NonMonotonicSamples, got {other:?}"),
        }
    }

    #[test]
    fn empty_run_yields_empty_series() {
        let seg = vec![vec![run(1, &[], &[], 0, 0, 0)]];
        let out = merge(seg);
        assert_eq!(out.len(), 1);
        assert!(out[0].samples.is_empty());
    }

    // --- Randomized independent-oracle coverage ---
    //
    // The dedup total order (ADR-0010 §5; docs/catalog-and-mvcc.md
    // "Cross-segment duplicate samples") is the crown-jewel invariant: a
    // wrong per-(series, ts) winner is silent wrong data. The hand-picked
    // point tests above pin one tiebreak level each; the property tests
    // below drive the *production* merge on randomized multi-segment inputs
    // and compare it against a reference oracle written fresh here. The
    // oracle is an independent implementation of the order itself — not the
    // heap merge under test, not the standalone copies in
    // benches/merge_kway_vs_materialized.rs — so agreement is evidence, not
    // a tautology.

    use proptest::prelude::*;

    /// Full ADR-0010 §5 ordering prefix plus per-sample in-page index:
    /// `(created_unix_ns, writer_epoch, writer_seq, in_page_index)`.
    type PriorityKey = (i64, u64, u64, u32);
    /// Complete winner-comparison key: the priority tuple, tie-broken by
    /// `value.to_bits()`.
    type OrderKey = (PriorityKey, u64);

    /// Independent reference for the ADR-0010 §5 order. For every
    /// (series_id, ts) it gathers *every* candidate sample across all
    /// segments/runs, tags each with the full ordering key
    /// `(created_unix_ns, writer_epoch, writer_seq, in_page_index)` and the
    /// raw `value.to_bits()`, then keeps the single greatest key by plain
    /// tuple comparison and emits per series ascending by ts. No heap, no
    /// cursor drain, no `is_greater`, no `Candidate`: a straight
    /// sort-by-full-key-then-take-greatest. `in_page_index` is the sample's
    /// position within its run's `timestamps` (the field's definition), the
    /// same way production reads it; that is the meaning of the field, not a
    /// copy of the merge algorithm. Grouping is by `series_id` to mirror the
    /// production merge's real grouping key; output is re-keyed by labels
    /// because `merge_soa_runs` yields `SeriesData` carrying labels, not id.
    fn oracle(segments: &[Vec<FetchedSeriesSoa>]) -> HashMap<LabelSet, Vec<(i64, u64)>> {
        let mut labels_of: HashMap<SeriesId, LabelSet> = HashMap::new();
        let mut best: HashMap<(SeriesId, i64), OrderKey> = HashMap::new();
        for segment in segments {
            for r in segment {
                labels_of
                    .entry(r.series_id)
                    .or_insert_with(|| r.labels.clone());
                for (pos, (&ts, &val)) in r.timestamps.iter().zip(&r.values).enumerate() {
                    let in_page_index = u32::try_from(pos).unwrap_or(u32::MAX);
                    let key = (
                        (
                            r.created_unix_ns,
                            r.writer_epoch,
                            r.writer_seq,
                            in_page_index,
                        ),
                        val.to_bits(),
                    );
                    best.entry((r.series_id, ts))
                        .and_modify(|cur| {
                            if key > *cur {
                                *cur = key;
                            }
                        })
                        .or_insert(key);
                }
            }
        }
        // Seed every series that appeared in the input, including runs with
        // zero samples: production groups by series id before draining, so an
        // empty run still yields a `SeriesData` with an empty sample vec.
        let mut per_series: HashMap<SeriesId, Vec<(i64, u64)>> =
            labels_of.keys().map(|&id| (id, Vec::new())).collect();
        for ((series_id, ts), (_prio, bits)) in best {
            per_series.entry(series_id).or_default().push((ts, bits));
        }
        let mut out = HashMap::new();
        for (series_id, mut samples) in per_series {
            samples.sort_by_key(|&(ts, _)| ts);
            out.insert(labels_of[&series_id].clone(), samples);
        }
        out
    }

    /// Runs the production merge with unbounded budgets and projects the
    /// result to the same label-keyed `(ts, value.to_bits())` shape as
    /// [`oracle`], for a bit-exact, order-independent comparison.
    fn production_map(segments: &[Vec<FetchedSeriesSoa>]) -> HashMap<LabelSet, Vec<(i64, u64)>> {
        let out = merge_soa_runs(segments.to_vec(), usize::MAX, usize::MAX).expect("merge");
        out.into_iter()
            .map(|s| {
                let samples = s
                    .samples
                    .iter()
                    .map(|x| (x.ts_ns, x.value.to_bits()))
                    .collect();
                (s.labels, samples)
            })
            .collect()
    }

    /// Deterministic in-place Fisher-Yates over whole runs, driven by a
    /// proptest-supplied seed through a self-contained LCG. Shuffles runs
    /// only, never samples *within* a run: a run is one decoded RSEG page in
    /// ascending on-disk order and its in-page index is load-bearing, so its
    /// internal order is not a free permutation.
    fn shuffle_runs(mut v: Vec<FetchedSeriesSoa>, seed: u64) -> Vec<FetchedSeriesSoa> {
        let mut state = seed ^ 0x9E37_79B9_7F4A_7C15;
        for i in (1..v.len()).rev() {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let j = ((state >> 33) as usize) % (i + 1);
            v.swap(i, j);
        }
        v
    }

    /// A random value with frequent ties and every significant bit pattern
    /// the storage path treats as distinct: NaN payloads, -0.0, infinities,
    /// and a small integer band so duplicate `to_bits()` are common.
    fn value_strategy() -> impl Strategy<Value = f64> {
        prop_oneof![
            8 => (-3i8..=3).prop_map(f64::from),
            1 => Just(0.0f64),
            1 => Just(-0.0f64),
            1 => Just(f64::NAN),
            1 => Just(-f64::NAN),
            1 => Just(f64::INFINITY),
            1 => Just(f64::NEG_INFINITY),
        ]
    }

    /// One decoded per-segment run. Small domains for series id, provenance
    /// prefix, and timestamps force cross-run and within-run duplicate
    /// timestamps, shared provenance prefixes, and provenance ties — so the
    /// value tiebreak is exercised, not merely reachable. Timestamps are
    /// sorted ascending (RSEG page order; duplicates preserved) so the merge
    /// never trips its `NonMonotonicSamples` guard, which is not under test
    /// here.
    fn run_strategy() -> impl Strategy<Value = FetchedSeriesSoa> {
        (
            0u8..3,
            0i64..3,
            0u64..3,
            0u64..3,
            prop::collection::vec((0i64..4, value_strategy()), 0..6),
        )
            .prop_map(|(series, created, epoch, seq, mut pairs)| {
                pairs.sort_by_key(|&(ts, _)| ts);
                let ts: Vec<i64> = pairs.iter().map(|&(t, _)| t).collect();
                let vals: Vec<f64> = pairs.iter().map(|&(_, v)| v).collect();
                run(series, &ts, &vals, created, epoch, seq)
            })
    }

    fn segments_strategy() -> impl Strategy<Value = Vec<Vec<FetchedSeriesSoa>>> {
        prop::collection::vec(prop::collection::vec(run_strategy(), 0..4), 0..4)
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        /// The production merge equals the independent oracle on random
        /// multi-segment, multi-series inputs with duplicate (series, ts)
        /// samples of varied provenance and value bit patterns. Mutating any
        /// comparison in `is_greater` or the drain loop breaks this.
        #[test]
        fn merge_matches_independent_oracle(segments in segments_strategy()) {
            let want = oracle(&segments);
            let got = production_map(&segments);
            prop_assert_eq!(got, want);
        }

        /// The merge output (as an order-independent map) is identical
        /// whether the runs arrive in generated order or an arbitrary
        /// shuffle. Winner selection must depend on the total order alone,
        /// never on arrival/heap-insertion order.
        #[test]
        fn merge_is_order_independent(
            segments in segments_strategy(),
            seed in any::<u64>(),
        ) {
            let base = production_map(&segments);
            let runs: Vec<FetchedSeriesSoa> = segments.into_iter().flatten().collect();
            let shuffled = shuffle_runs(runs, seed);
            // Re-group into a different segment boundary as well, so both the
            // run order and the segment partition differ from the original.
            let mid = shuffled.len() / 2;
            let (a, b) = shuffled.split_at(mid);
            let regrouped = vec![a.to_vec(), b.to_vec()];
            prop_assert_eq!(production_map(&regrouped), base);
        }

        /// Each provenance field, in isolation, decides the winner. The
        /// candidate that should win by the field carries the *minimum*
        /// possible value bits (0.0) and the other the *maximum*
        /// (`from_bits(u64::MAX)`), so if the merge ignored the deciding
        /// field and fell through to the value tiebreak, the loser would
        /// win. A winning value of bits 0 proves the field alone decided.
        #[test]
        fn each_provenance_field_independently_decides(
            created in 0i64..5,
            epoch in 0u64..5,
            seq in 0u64..5,
            ts in 0i64..10,
        ) {
            let win = 0.0f64; // to_bits() == 0, the minimum
            let lose = f64::from_bits(u64::MAX); // to_bits() == u64::MAX, the maximum

            // created_unix_ns decides (epoch, seq, index all tie).
            let w = run(1, &[ts], &[win], created + 1, epoch, seq);
            let l = run(1, &[ts], &[lose], created, epoch, seq);
            prop_assert_eq!(winner_bits(vec![vec![l], vec![w]]), 0u64);

            // writer_epoch decides (created ties).
            let w = run(1, &[ts], &[win], created, epoch + 1, seq);
            let l = run(1, &[ts], &[lose], created, epoch, seq);
            prop_assert_eq!(winner_bits(vec![vec![l], vec![w]]), 0u64);

            // writer_seq decides (created + epoch tie).
            let w = run(1, &[ts], &[win], created, epoch, seq + 1);
            let l = run(1, &[ts], &[lose], created, epoch, seq);
            prop_assert_eq!(winner_bits(vec![vec![l], vec![w]]), 0u64);

            // in_page_index decides (full provenance prefix ties): one run,
            // two same-ts samples; the loser at index 0, the winner at
            // index 1. Greater index wins regardless of value magnitude.
            let r = run(1, &[ts, ts], &[lose, win], created, epoch, seq);
            prop_assert_eq!(winner_bits(vec![vec![r]]), 0u64);
        }

        /// When the full provenance tuple ties, `value.to_bits()` (greatest)
        /// breaks it. Every candidate shares one series, one ts, one
        /// provenance prefix, and in_page_index 0 (each in its own
        /// single-sample run), so the priority tuple is identical and only
        /// the value bits distinguish them. Expected winner is the plain max
        /// of the bit patterns.
        #[test]
        fn value_bits_break_full_provenance_tie(
            created in 0i64..5,
            epoch in 0u64..5,
            seq in 0u64..5,
            ts in 0i64..10,
            values in prop::collection::vec(value_strategy(), 1..6),
        ) {
            let segments: Vec<Vec<FetchedSeriesSoa>> = values
                .iter()
                .map(|&v| vec![run(1, &[ts], &[v], created, epoch, seq)])
                .collect();
            let want = values.iter().map(|v| v.to_bits()).max().expect("non-empty");
            prop_assert_eq!(winner_bits(segments), want);
        }
    }

    // --- Window clip (ADR-3072 decision 1a) ---
    //
    // `MergedSource::query` and `query_histograms` clip each series by binary
    // search; these compare that clip against the inclusive linear filter it
    // replaced, kept here as the reference.

    /// The reference clip: every sample with `start <= ts <= end`, in order.
    fn linear_clip<T: Clone>(samples: &[T], ts_ns: impl Fn(&T) -> i64, w: TimeRange) -> Vec<T> {
        samples
            .iter()
            .filter(|sm| ts_ns(sm) >= w.start_ns && ts_ns(sm) <= w.end_ns)
            .cloned()
            .collect()
    }

    fn clip_value_strategy() -> impl Strategy<Value = f64> {
        prop_oneof![
            6 => value_strategy(),
            1 => Just(f64::from_bits(0x7ff8_0000_0000_0001)),
        ]
    }

    /// Ascending samples with runs of equal timestamps (a zero gap repeats
    /// the previous timestamp, as a log-derived series may).
    fn sorted_samples_strategy() -> impl Strategy<Value = Vec<Sample>> {
        (
            -5i64..5,
            prop::collection::vec((0i64..3, clip_value_strategy()), 0..=200),
        )
            .prop_map(|(base, steps)| {
                let mut ts = base;
                steps
                    .into_iter()
                    .map(|(gap, value)| {
                        ts += gap;
                        Sample { ts_ns: ts, value }
                    })
                    .collect()
            })
    }

    /// Windows before, inside, on, and after the samples, including a
    /// single-instant window, an inverted one, and the `i64` extremes.
    fn clip_window_strategy() -> impl Strategy<Value = TimeRange> {
        let bound = || {
            prop_oneof![
                10 => -12i64..420,
                1 => Just(i64::MIN),
                1 => Just(i64::MAX),
            ]
        };
        prop_oneof![
            3 => (bound(), bound()).prop_map(|(a, b)| TimeRange {
                start_ns: a.min(b),
                end_ns: a.max(b),
            }),
            1 => bound().prop_map(|t| TimeRange { start_ns: t, end_ns: t }),
            1 => (bound(), bound()).prop_map(|(a, b)| TimeRange { start_ns: a, end_ns: b }),
        ]
    }

    fn sample_bits(samples: &[Sample]) -> Vec<(i64, u64)> {
        samples
            .iter()
            .map(|s| (s.ts_ns, s.value.to_bits()))
            .collect()
    }

    fn histogram_with_sum(sum: f64) -> FloatHistogram {
        FloatHistogram {
            counter_reset_hint: ravel_promql::ResetHint::Unknown,
            scale: 0,
            zero_threshold: 0.0,
            zero_count: 0.0,
            count: 1.0,
            sum,
            positive_spans: Vec::new(),
            negative_spans: Vec::new(),
            positive_buckets: Vec::new(),
            negative_buckets: Vec::new(),
            custom_values: Vec::new(),
        }
    }

    fn histogram_bits(samples: &[ravel_promql::HistogramSample]) -> Vec<(i64, u64)> {
        samples
            .iter()
            .map(|s| (s.ts_ns, s.value.sum.to_bits()))
            .collect()
    }

    /// An equal-timestamp run sitting on either bound comes back whole.
    #[test]
    fn query_keeps_equal_timestamp_runs_whole_at_both_bounds() {
        let samples: Vec<Sample> = [
            (1, 1.0),
            (2, 2.0),
            (2, 3.0),
            (3, 4.0),
            (4, 5.0),
            (4, 6.0),
            (5, 7.0),
        ]
        .into_iter()
        .map(|(ts_ns, value)| Sample { ts_ns, value })
        .collect();
        let source = MergedSource {
            series: vec![SeriesData {
                labels: labels(1),
                samples,
            }],
            histogram_series: Vec::new(),
            log_series: Vec::new(),
            precomputed_count: None,
            _held: Vec::new(),
        };
        let got = source
            .query(
                &[],
                TimeRange {
                    start_ns: 2,
                    end_ns: 4,
                },
            )
            .expect("query");
        let want: Vec<(i64, u64)> = [(2, 2.0), (2, 3.0), (3, 4.0), (4, 5.0), (4, 6.0)]
            .into_iter()
            .map(|(ts, v): (i64, f64)| (ts, v.to_bits()))
            .collect();
        assert_eq!(sample_bits(&got[0].samples), want);
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(512))]

        /// Two series in the pool, every one matched: each comes back in pool
        /// order with exactly the samples the linear filter keeps, bit for bit.
        #[test]
        fn query_clips_by_binary_search_like_the_linear_filter(
            a in sorted_samples_strategy(),
            b in sorted_samples_strategy(),
            window in clip_window_strategy(),
        ) {
            let source = MergedSource {
                series: vec![
                    SeriesData { labels: labels(1), samples: a.clone() },
                    SeriesData { labels: labels(2), samples: b.clone() },
                ],
                histogram_series: Vec::new(),
                log_series: Vec::new(),
                precomputed_count: None,
                _held: Vec::new(),
            };
            let got = source.query(&[], window).expect("query");
            prop_assert_eq!(got.len(), 2);
            for (out, (want_labels, input)) in got.iter().zip([(labels(1), &a), (labels(2), &b)]) {
                prop_assert_eq!(&out.labels, &want_labels);
                prop_assert_eq!(
                    sample_bits(&out.samples),
                    sample_bits(&linear_clip(input, |s| s.ts_ns, window))
                );
            }
        }

        /// The histogram channel clips through the same bounds.
        #[test]
        fn query_histograms_clips_the_same_way(
            a in sorted_samples_strategy(),
            b in sorted_samples_strategy(),
            window in clip_window_strategy(),
        ) {
            let to_histograms = |samples: &[Sample]| -> Vec<ravel_promql::HistogramSample> {
                samples
                    .iter()
                    .map(|s| ravel_promql::HistogramSample { ts_ns: s.ts_ns, value: histogram_with_sum(s.value) })
                    .collect()
            };
            let (ha, hb) = (to_histograms(&a), to_histograms(&b));
            let source = MergedSource {
                series: Vec::new(),
                histogram_series: vec![
                    HistogramSeriesData { labels: labels(1), samples: ha.clone() },
                    HistogramSeriesData { labels: labels(2), samples: hb.clone() },
                ],
                log_series: Vec::new(),
                precomputed_count: None,
                _held: Vec::new(),
            };
            let got = source.query_histograms(&[], window).expect("query");
            prop_assert_eq!(got.len(), 2);
            for (out, (want_labels, input)) in got.iter().zip([(labels(1), &ha), (labels(2), &hb)]) {
                prop_assert_eq!(&out.labels, &want_labels);
                prop_assert_eq!(
                    histogram_bits(&out.samples),
                    histogram_bits(&linear_clip(input, |s| s.ts_ns, window))
                );
            }
        }
    }
}

/// Covers `build_series_by_id` directly (ADR-0051 S7 / S4-07):
/// the `/series`, `/labels`, and `/label/{name}/values` endpoints' map
/// construction, distinct from the PromQL evaluation path's own series maps
/// exercised in `merge_tests`/`histogram_merge_tests`.
#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use ravel_types::{Label, LabelSet, SeriesId};

    use super::*;

    /// An engine over a fresh, never-published `MemoryStore`, so every
    /// snapshot it resolves is empty and its HEAD cache starts cold.
    fn empty_store_engine() -> QueryEngine {
        let store: Arc<dyn ObjectStoreBackend> =
            Arc::new(ravel_object_store::memory::MemoryStore::new());
        let catalog = ravel_catalog::Catalog::new(
            Arc::clone(&store),
            ravel_catalog::CatalogConfig::default(),
        )
        .expect("catalog");
        QueryEngine::new(Arc::new(catalog), store, EngineConfig::default())
    }

    /// A pending erasure's matchers name a person's data, and [`QueryStats`]
    /// is a value a log line may print whole.
    #[test]
    fn the_debug_of_query_stats_holds_no_erasure_matcher() {
        let stats = QueryStats {
            resolved: vec![ResolvedLane {
                signal: Signal::Metrics,
                data_object_keys: vec!["t/acme/m/l0/object".to_string()],
                pending_erasure: vec![ErasurePredicate::new(
                    vec![("user_email".to_string(), "alice@example.com".to_string())],
                    0,
                    0,
                )],
                head: CatalogHead::None,
            }],
            ..QueryStats::default()
        };
        for text in [format!("{stats:?}"), format!("{stats:#?}")] {
            assert!(text.contains("pending_erasure: <1 redacted>"), "{text}");
            assert!(text.contains("t/acme/m/l0/object"), "{text}");
            assert!(!text.contains("user_email"), "{text}");
            assert!(!text.contains("alice"), "{text}");
        }
    }

    /// The series route runs at the ADR's bounds unless a test overrides
    /// `S_max`, and the override survives the per-query clones the route
    /// runs on.
    #[test]
    fn the_series_route_s_max_override_reaches_every_query_clone() {
        use crate::key_index_route::{SERIES_ROUTE_S_MAX, SeriesRouteOptions};
        let engine = empty_store_engine();
        assert_eq!(engine.series_route, SeriesRouteOptions::default());
        assert_eq!(engine.series_route.s_max, SERIES_ROUTE_S_MAX);
        let engine = engine.with_series_route_s_max(3);
        let expected = SeriesRouteOptions {
            s_max: 3,
            ..SeriesRouteOptions::default()
        };
        assert_eq!(engine.series_route, expected);
        assert_eq!(
            engine.scoped_to(&RequestBudgets::default()).series_route,
            expected
        );
        assert_eq!(
            engine
                .with_live_usage(&LiveQueryAccounting::default())
                .series_route,
            expected
        );
    }

    /// A query whose snapshot resolves to zero segments never enters the
    /// segment-fetch loop, so the incremental `max_s3_requests` check there
    /// never runs. A caller-lowered budget of zero (ADR-1374 decision 3) must
    /// still be enforced on the strength of the resolve's own catalog
    /// requests, and the server default ceiling (far above any resolve cost)
    /// must not change behavior for the same fixture.
    #[tokio::test]
    async fn lowered_request_budget_is_enforced_after_resolve() {
        let engine = empty_store_engine();
        let tenant_hash = ravel_types::TenantId::new("acme").hash();
        // No segments are ever published to this store, so the window is
        // arbitrary: the snapshot resolves empty regardless of its bounds.
        let window = TimeRange {
            start_ns: 0,
            end_ns: 60 * 1_000_000_000,
        };
        let now_ns = window.end_ns;
        let deadline = Duration::from_secs(30);

        let budgets = RequestBudgets {
            max_store_requests: Some(RequestLimit::Bounded(0)),
            ..Default::default()
        };
        let err = engine
            .resolve_series_with_budgets(
                tenant_hash,
                &[],
                window,
                &[],
                now_ns,
                deadline,
                Some(&budgets),
            )
            .await
            .expect_err("a zero store-request budget must trip even on an empty snapshot");
        let QueryError::RequestBudgetExceeded {
            requests,
            max,
            fold_lag: _,
        } = err
        else {
            panic!("expected QueryError::RequestBudgetExceeded, got {err:?}");
        };
        assert_eq!(
            max, 0,
            "the caller's lowered ceiling must be reported exactly"
        );
        // Pinned: an empty-snapshot resolve against a fresh `MemoryStore`
        // issues exactly 3 catalog requests. A regression that changes the
        // resolve's own request count is exactly what this bound catches.
        assert_eq!(
            requests, 3,
            "the resolve's own catalog request count must be exact, not just nonzero"
        );

        // Control: the server's default ceiling is far above any resolve
        // cost, so the identical fixture succeeds under it, and the
        // accounted request count is the same exact number. It runs on a
        // fresh engine: the trip cached this tenant's NotFound HEAD
        // (ADR-2509 decision 3), so a second resolve on `engine` would skip
        // that GET and not be the identical fixture.
        let (_series, stats) = empty_store_engine()
            .resolve_series_with_budgets(tenant_hash, &[], window, &[], now_ns, deadline, None)
            .await
            .expect("the server default ceiling must not trip on the resolve's own cost");
        assert_eq!(
            stats.accounting.total_s3_requests(),
            requests,
            "the default-ceiling control must account the same resolve cost as the trip"
        );
    }

    /// The log lane's post-resolve budget check added in `prefetch` (see
    /// `lowered_request_budget_is_enforced_after_resolve` above) compared
    /// only the log lane's OWN resolve cost against the ceiling, ignoring
    /// whatever the metrics lane had already spent. A mixed metrics+logs
    /// query must be checked against the COMBINED total right after the log
    /// lane's resolve, the same way the log fetch loop's own incremental
    /// checks already account for the metrics lane's prior spend
    /// (`requests_remaining` below in `prefetch`).
    #[tokio::test]
    async fn mixed_metrics_and_log_lanes_share_the_request_budget_after_resolve() {
        let engine = empty_store_engine();
        let tenant_hash = ravel_types::TenantId::new("acme-mixed").hash();
        let now_ns = 60 * 1_000_000_000;
        let t_ms = now_ns / 1_000_000;
        let deadline = Duration::from_secs(30);
        // `or` is PromQL's set operator (tolerates label-set mismatch,
        // matching `two_log_selectors_share_one_request_budget` in
        // tests/log_series_engine.rs): the metrics lane ("m") and the log
        // lane (`ravel_log_lines`) both resolve empty snapshots against this
        // fresh, unpublished store.
        let query = r#"m or count_over_time(ravel_log_lines{job="x"}[1h])"#;

        // Pinned: the metrics lane alone spends exactly 3 catalog requests
        // resolving an empty snapshot (the same fixed cost
        // `lowered_request_budget_is_enforced_after_resolve` pins for a lone
        // empty-snapshot resolve), and the log lane spends exactly 3 more.
        const METRICS_LANE_REQUESTS: u64 = 3;
        const LOG_LANE_REQUESTS: u64 = 3;

        let budgets = RequestBudgets {
            max_store_requests: Some(RequestLimit::Bounded(METRICS_LANE_REQUESTS)),
            ..Default::default()
        };
        let err = engine
            .instant_with_budgets(
                tenant_hash,
                query,
                t_ms,
                &[],
                now_ns,
                deadline,
                Some(&budgets),
            )
            .await
            .expect_err(
                "a budget sized for the metrics lane alone must still trip once the log \
                 lane's own resolve is added",
            );
        let QueryError::RequestBudgetExceeded {
            requests,
            max,
            fold_lag: _,
        } = err
        else {
            panic!("expected QueryError::RequestBudgetExceeded, got {err:?}");
        };
        assert_eq!(
            max, METRICS_LANE_REQUESTS,
            "the caller's lowered ceiling must be reported exactly"
        );
        assert_eq!(
            requests,
            METRICS_LANE_REQUESTS + LOG_LANE_REQUESTS,
            "the trip must report the COMBINED total, not the log lane's total alone"
        );

        // Control: a budget sized for both lanes' combined resolve cost
        // succeeds, and accounts the same combined total the trip reported.
        // A fresh engine, because the trip cached both lanes' NotFound HEADs
        // (ADR-2509 decision 3) and a warm rerun would cost less than the
        // budget it is meant to prove sufficient.
        let combined_budgets = RequestBudgets {
            max_store_requests: Some(RequestLimit::Bounded(
                METRICS_LANE_REQUESTS + LOG_LANE_REQUESTS,
            )),
            ..Default::default()
        };
        let (_value, _annotations, stats) = empty_store_engine()
            .instant_with_budgets(
                tenant_hash,
                query,
                t_ms,
                &[],
                now_ns,
                deadline,
                Some(&combined_budgets),
            )
            .await
            .expect("a budget sized for the combined resolve cost must succeed");
        assert_eq!(
            stats.accounting.total_s3_requests(),
            METRICS_LANE_REQUESTS + LOG_LANE_REQUESTS,
            "the combined-budget control must account the same combined resolve cost as the trip"
        );
    }

    /// `QueryStats::estimate` is computed over the metrics lane's snapshot
    /// only, so a query that also reads the log lane must say its estimate
    /// excludes spend, and a metrics-only query on an engine without
    /// federation must not.
    ///
    /// FLIP: leaving the field false on the log lane in `prefetch` fails both
    /// log queries.
    #[tokio::test]
    async fn estimate_excludes_spend_only_when_the_log_lane_is_read() {
        let tenant_hash = ravel_types::TenantId::new("acme-log-lane-estimate").hash();
        let now_ns = 60 * 1_000_000_000;
        let t_ms = now_ns / 1_000_000;
        let deadline = Duration::from_secs(30);

        let (_value, _annotations, metrics_only) = empty_store_engine()
            .instant_with_budgets(tenant_hash, "m", t_ms, &[], now_ns, deadline, None)
            .await
            .expect("a metrics-only query over an empty store succeeds");
        assert!(
            !metrics_only.estimate_excludes_spend,
            "a metrics-only query reads no lane outside its estimate"
        );

        for query in [
            r#"count_over_time(ravel_log_lines{job="x"}[1h])"#,
            r#"m or count_over_time(ravel_log_lines{job="x"}[1h])"#,
        ] {
            let (_value, _annotations, stats) = empty_store_engine()
                .instant_with_budgets(tenant_hash, query, t_ms, &[], now_ns, deadline, None)
                .await
                .expect("a log-lane query over an empty store succeeds");
            assert!(
                stats.estimate_excludes_spend,
                "{query}: a query naming ravel_log_lines reads the log lane, which the \
                 estimate does not cover"
            );
        }
    }

    /// Issue #529: the labels/series HTTP endpoints
    /// (`http/handlers.rs`'s `match[]` parameter) reach `parse_selector`
    /// through this wrapper before the evaluator's own parse ever runs, so
    /// it needs the same pre-parse complexity guard.
    #[test]
    fn overly_complex_match_selector_is_rejected_not_parsed() {
        let mut selector = String::from("1");
        for _ in 0..300 {
            selector.push_str("+1");
        }
        let err = parse_match_selector(&selector).expect_err("must be rejected before parsing");
        assert!(
            matches!(err, QueryError::Parse(_)),
            "expected QueryError::Parse, got {err:?}"
        );
    }

    /// A cluster-local (or all-remotes-healthy) query is `Complete`: its stats
    /// carry `partial = false`, so no coverage gap is reported (ADR-0071
    /// amendment decision 4).
    #[test]
    fn coverage_from_complete_stats_is_complete() {
        let cov = Coverage::from_stats(&QueryStats::default());
        assert_eq!(cov, Coverage::Complete);
        assert!(!cov.is_partial());
        assert!(cov.skipped().is_empty());
    }

    /// A query whose stats mark it partial yields `Partial`, carrying the
    /// federation fan-out's already-redacted skipped-cluster warnings. Flip-line
    /// proof: sourcing `skipped` from anything but `stats.warnings`, or dropping
    /// the `stats.partial` branch, makes one of these assertions fail.
    #[test]
    fn coverage_from_partial_stats_carries_skipped_clusters() {
        let stats = QueryStats {
            partial: true,
            warnings: vec!["remote cluster eu-west unavailable; results are partial".to_string()],
            ..Default::default()
        };
        let cov = Coverage::from_stats(&stats);
        assert!(cov.is_partial());
        assert_eq!(
            cov.skipped(),
            ["remote cluster eu-west unavailable; results are partial"]
        );
    }

    fn label_set() -> LabelSet {
        LabelSet::new(vec![Label {
            name: "__name__".to_string(),
            value: "metric".to_string(),
        }])
        .expect("valid labels")
    }

    /// Distinct series ids `0..n`, each carrying an otherwise-irrelevant
    /// label set, for probing `build_series_by_id` at scale without
    /// constructing full `ravel_segment::SeriesEntry` values.
    fn series_ids(n: u32) -> Vec<(SeriesId, LabelSet)> {
        (0..n)
            .map(|i| {
                let mut id = [0u8; 16];
                id[..4].copy_from_slice(&i.to_le_bytes());
                (SeriesId(id), label_set())
            })
            .collect()
    }

    fn labels(pairs: &[(&str, &str)]) -> LabelSet {
        LabelSet::new(
            pairs
                .iter()
                .map(|(n, v)| Label {
                    name: n.to_string(),
                    value: v.to_string(),
                })
                .collect(),
        )
        .expect("valid labels")
    }

    fn soa(lbls: LabelSet, ts: &[i64]) -> FetchedSeriesSoa {
        FetchedSeriesSoa {
            series_id: SeriesId([0; 16]),
            labels: lbls,
            timestamps: ts.to_vec(),
            values: ts.iter().map(|_| 1.0).collect(),
            created_unix_ns: 0,
            writer_epoch: 0,
            writer_seq: 0,
            per_sample_priorities: None,
        }
    }

    /// A snapshot with no `pending_erasure` yields no predicates, so the scan
    /// filter stays a no-op (the baseline behavior).
    #[test]
    fn snapshot_erasure_predicates_empty_when_no_pending() {
        let snapshot = Snapshot::default();
        assert!(snapshot.pending_erasure.is_empty());
        assert!(snapshot_erasure_predicates(&snapshot).is_empty());
    }

    /// The real `snapshot_erasure_predicates` maps each `ErasureRequest` in a
    /// populated `Snapshot::pending_erasure` into an `ErasurePredicate` whose
    /// matchers and window bounds are carried through, and the resulting
    /// predicate excludes a matching series from a decoded SoA result via the
    /// same `retain_series_soa` pass the fetch call sites run. This proves the
    /// resolver-to-scan wire-up is live end to end, not merely compiling.
    #[test]
    fn snapshot_erasure_predicates_excludes_matching_series() {
        use ravel_proto::commit::v1::{ErasurePredicateMatcher, ErasureRequest};

        // A windowless request: the whole matching series must drop. Other
        // request fields (tenant_hash, signal, request_id, ...) are irrelevant
        // to filtering and left at their defaults.
        let request = ErasureRequest {
            predicate: vec![
                ErasurePredicateMatcher {
                    key: "user_id".to_string(),
                    value: "u1".to_string(),
                },
                ErasurePredicateMatcher {
                    key: "region".to_string(),
                    value: "eu".to_string(),
                },
            ],
            window_start_ns: 0,
            window_end_ns: 0,
            ..Default::default()
        };
        let snapshot = Snapshot {
            pending_erasure: vec![request],
            ..Default::default()
        };

        let predicates = snapshot_erasure_predicates(&snapshot);
        assert_eq!(predicates.len(), 1, "one predicate per pending request");

        // The mapped predicate excludes the matching series and leaves a
        // non-matching one untouched.
        let matching = labels(&[("__name__", "m"), ("user_id", "u1"), ("region", "eu")]);
        let other = labels(&[("__name__", "m"), ("user_id", "u2"), ("region", "eu")]);
        let mut series = vec![
            soa(matching, &[10, 20, 30]),
            soa(other.clone(), &[10, 20, 30]),
        ];
        crate::erasure::retain_series_soa(&mut series, &predicates);
        assert_eq!(series.len(), 1, "matching series excluded");
        assert_eq!(series[0].labels, other, "non-matching series survives");
    }

    /// A windowed request maps its `[window_start_ns, window_end_ns)` bounds
    /// through, so only in-window samples of a matching series drop.
    #[test]
    fn snapshot_erasure_predicates_maps_window_bounds() {
        use ravel_proto::commit::v1::{ErasurePredicateMatcher, ErasureRequest};

        let request = ErasureRequest {
            predicate: vec![ErasurePredicateMatcher {
                key: "user_id".to_string(),
                value: "u1".to_string(),
            }],
            window_start_ns: 15,
            window_end_ns: 25,
            ..Default::default()
        };
        let snapshot = Snapshot {
            pending_erasure: vec![request],
            ..Default::default()
        };

        let predicates = snapshot_erasure_predicates(&snapshot);
        assert_eq!(predicates.len(), 1);

        let mut series = vec![soa(labels(&[("user_id", "u1")]), &[10, 20, 30])];
        crate::erasure::retain_series_soa(&mut series, &predicates);
        // Only the in-window sample (ts=20) is dropped; 10 and 30 survive.
        assert_eq!(series.len(), 1, "windowed drop keeps out-of-window samples");
        assert_eq!(series[0].timestamps, vec![10, 30]);
    }

    #[test]
    fn max_series_bounds_peak_map_size() {
        // Far more distinct series than the cap: a build-then-check
        // implementation would grow the map to 10_000 entries before
        // rejecting. Asserting on the partial map itself (not just the
        // error's `count` field) proves construction actually stopped at
        // the cap instead of merely reporting a small number afterward.
        let err = build_series_by_id(series_ids(10_000), 3).expect_err("cap exceeded");
        let SeriesBuildError::TooManySeries(cap) = err;
        assert_eq!(
            cap.by_id.len(),
            3,
            "map must never grow past max_series before rejecting"
        );
        assert_eq!(cap.max, 3);

        let query_err: QueryError = SeriesBuildError::TooManySeries(cap).into();
        match query_err {
            QueryError::TooManySeries { count, max } => {
                assert_eq!(count, 4);
                assert_eq!(max, 3);
            }
            other => panic!("expected TooManySeries, got {other:?}"),
        }
    }

    #[test]
    fn max_series_exactly_at_cap_succeeds() {
        let by_id = build_series_by_id(series_ids(3), 3).expect("exactly at cap must succeed");
        assert_eq!(by_id.len(), 3);
    }

    // The bytes-scanned budget no longer lives in `build_series_by_id`
    // (ADR-0061 amendment): it moved into `fetch_all_series`, so a
    // labels/series query that matches zero series still evaluates the budget
    // against every segment fetched. That end-to-end behavior, which a
    // `build_series_by_id` unit test could not reach, is proven in
    // tests/bytes_scanned_budget.rs.

    // --- Per-sample dedup priorities (ADR-0092 decision 1, issue #313) ---
    //
    // The equivalence these tests pin: expressing one set of samples as N
    // run-wide runs, or as ONE run whose per-sample priority column repeats
    // each original run's triple plus that sample's original in-run index,
    // must merge to the identical output. That is what makes a future
    // run-merging L1 compaction (issue #315) query-equivalent to its inputs
    // (ADR-0018 "The correctness core", overlap harmlessness).

    /// A NaN with payload 1 and a NaN with a much greater payload: distinct bit
    /// patterns, so a merge that compared floats with `==`/`PartialOrd`
    /// instead of `to_bits` could not tell them apart.
    const NAN_A_BITS: u64 = 0x7ff8_0000_0000_0001;
    const NAN_B_BITS: u64 = 0x7ff8_0000_dead_beef;

    /// One input run of the fixture: a run-wide provenance triple plus that
    /// run's samples in on-disk (ascending-ts) order.
    pub(super) struct FixtureRun {
        prefix: (i64, u64, u64),
        samples: Vec<(i64, f64)>,
    }

    /// Overlapping samples across several runs with distinct provenance,
    /// covering every way the ADR-0010 §5 order can be decided: two runs
    /// disagreeing at one timestamp, a three-way tie broken by the fourth
    /// element, equal priorities falling through to the value tie-break, NaN
    /// payloads and negative zero as values, and duplicate timestamps inside a
    /// single run.
    pub(super) fn overlapping_fixture() -> Vec<FixtureRun> {
        let nan_a = f64::from_bits(NAN_A_BITS);
        let nan_b = f64::from_bits(NAN_B_BITS);
        vec![
            // Duplicate timestamps within one run (ts 20 twice), and the
            // sample that takes ts 30 on provenance while carrying -0.0.
            FixtureRun {
                prefix: (100, 1, 1),
                samples: vec![(10, 1.0), (20, 2.0), (20, nan_a), (30, -0.0)],
            },
            // Same prefix AND same in-run index 0 at ts 10 as the run above,
            // so the whole four-element key ties and the value bits decide:
            // -1.0's sign bit makes it the greater pattern.
            FixtureRun {
                prefix: (100, 1, 1),
                samples: vec![(10, -1.0)],
            },
            // Greater writer_seq, so it takes ts 20 whatever the indices are.
            FixtureRun {
                prefix: (100, 1, 2),
                samples: vec![(20, 7.0)],
            },
            // Three runs sharing one prefix at ts 40: the fourth element
            // (in-run index) breaks the three-way tie, and index 2 wins.
            FixtureRun {
                prefix: (200, 2, 3),
                samples: vec![(40, 4.0)],
            },
            FixtureRun {
                prefix: (200, 2, 3),
                samples: vec![(40, 5.0), (40, 6.0)],
            },
            FixtureRun {
                prefix: (200, 2, 3),
                samples: vec![(35, 0.5), (40, nan_b), (40, 8.0)],
            },
            // Loses ts 30 on created_unix_ns despite the greater value bits.
            FixtureRun {
                prefix: (50, 0, 0),
                samples: vec![(30, 0.0)],
            },
            // A NaN payload wins ts 50 on index inside one run.
            FixtureRun {
                prefix: (300, 5, 5),
                samples: vec![(50, nan_a), (50, nan_b)],
            },
            // Equal keys, -0.0 against 0.0: the sign bit makes -0.0 greater.
            FixtureRun {
                prefix: (400, 0, 0),
                samples: vec![(60, -0.0)],
            },
            FixtureRun {
                prefix: (400, 0, 0),
                samples: vec![(60, 0.0)],
            },
        ]
    }

    /// The winner at each timestamp under the ADR-0010 §5 order, written out by
    /// hand from `overlapping_fixture`'s comments. Pinned so the two
    /// representations cannot agree on a *wrong* answer.
    fn expected_winners() -> Vec<(i64, u64)> {
        vec![
            (10, (-1.0f64).to_bits()), // key ties, value bits decide
            (20, 7.0f64.to_bits()),    // writer_seq decides
            (30, (-0.0f64).to_bits()), // created_unix_ns decides
            (35, 0.5f64.to_bits()),    // sole candidate
            (40, 8.0f64.to_bits()),    // three-way tie, in-run index 2 wins
            (50, NAN_B_BITS),          // index decides between two NaNs
            (60, (-0.0f64).to_bits()), // key ties, -0.0's bits beat 0.0's
        ]
    }

    /// The fixture as N run-wide runs: what every object in existence produces.
    pub(super) fn run_wide_runs(fixture: &[FixtureRun]) -> Vec<SeriesRun> {
        fixture
            .iter()
            .map(|r| SeriesRun {
                timestamps: r.samples.iter().map(|(ts, _)| *ts).collect(),
                values: r.samples.iter().map(|(_, v)| *v).collect(),
                priorities: RunPriorities::RunWide(r.prefix),
            })
            .collect()
    }

    /// The same samples flattened into one run's three parallel columns, each
    /// sample keeping the provenance of the run it came from and its original
    /// in-run index. Sorted ascending by ts (stably, so same-ts samples keep
    /// their relative order) because a run is ascending by definition.
    fn merged_columns(fixture: &[FixtureRun]) -> (Vec<i64>, Vec<f64>, Vec<SamplePriority>) {
        let mut flat: Vec<(i64, f64, SamplePriority)> = Vec::new();
        for r in fixture {
            for (index, (ts, value)) in r.samples.iter().enumerate() {
                flat.push((
                    *ts,
                    *value,
                    SamplePriority {
                        created_unix_ns: r.prefix.0,
                        writer_epoch: r.prefix.1,
                        writer_seq: r.prefix.2,
                        in_page_index: u32::try_from(index).expect("small index"),
                    },
                ));
            }
        }
        flat.sort_by_key(|(ts, _, _)| *ts);
        (
            flat.iter().map(|(ts, _, _)| *ts).collect(),
            flat.iter().map(|(_, v, _)| *v).collect(),
            flat.iter().map(|(_, _, p)| *p).collect(),
        )
    }

    /// The fixture as ONE run carrying an explicit per-sample priority column.
    pub(super) fn merged_run(fixture: &[FixtureRun]) -> SeriesRun {
        let (timestamps, values, column) = merged_columns(fixture);
        SeriesRun {
            timestamps,
            values,
            priorities: RunPriorities::PerSample(column),
        }
    }

    /// Merges with a generous budget and projects to `(ts, value bits)`, so
    /// comparison is bit-exact and never a float `==`.
    fn drain_runs(runs: &[SeriesRun]) -> Vec<(i64, u64)> {
        let mut budget = YieldBudget {
            yielded: 0,
            max: usize::MAX,
        };
        let mut out = Vec::new();
        merge_series_runs(runs, &mut budget, &mut out).expect("merge succeeds");
        out.iter().map(|s| (s.ts_ns, s.value.to_bits())).collect()
    }

    /// The equivalence property: N run-wide runs and one run-merged run with a
    /// per-sample priority column produce identical merged output, and both
    /// produce the hand-computed winners.
    #[test]
    fn per_sample_priorities_reproduce_run_wide_merge() {
        let fixture = overlapping_fixture();
        let from_run_wide = drain_runs(&run_wide_runs(&fixture));
        let from_per_sample = drain_runs(&[merged_run(&fixture)]);
        assert_eq!(from_run_wide, expected_winners());
        assert_eq!(from_per_sample, expected_winners());
        assert_eq!(from_run_wide, from_per_sample);
    }

    /// The same equivalence through `merge_soa_runs`, the entry point the live
    /// query path uses, so `FetchedSeriesSoa::per_sample_priorities` is proven
    /// to reach the merge rather than only the hand-built `SeriesRun` shape.
    #[test]
    fn per_sample_priority_column_survives_the_soa_entry_point() {
        let fixture = overlapping_fixture();
        let series_id = SeriesId([7; 16]);
        let lbls = labels(&[("__name__", "merged")]);
        let run_wide: Vec<FetchedSeriesSoa> = fixture
            .iter()
            .map(|r| FetchedSeriesSoa {
                series_id,
                labels: lbls.clone(),
                timestamps: r.samples.iter().map(|(ts, _)| *ts).collect(),
                values: r.samples.iter().map(|(_, v)| *v).collect(),
                created_unix_ns: r.prefix.0,
                writer_epoch: r.prefix.1,
                writer_seq: r.prefix.2,
                per_sample_priorities: None,
            })
            .collect();
        let (timestamps, values, column) = merged_columns(&fixture);
        let merged = FetchedSeriesSoa {
            series_id,
            labels: lbls,
            timestamps,
            values,
            // Run-wide fields are ignored when a per-sample column is present;
            // deliberately set to values that would produce a different winner
            // at every timestamp if they were read instead.
            created_unix_ns: i64::MAX,
            writer_epoch: u64::MAX,
            writer_seq: u64::MAX,
            per_sample_priorities: Some(column),
        };

        let project = |series: Vec<SeriesData>| -> Vec<(i64, u64)> {
            assert_eq!(series.len(), 1, "one series expected");
            series[0]
                .samples
                .iter()
                .map(|s| (s.ts_ns, s.value.to_bits()))
                .collect()
        };
        let from_run_wide =
            project(merge_soa_runs(vec![run_wide], usize::MAX, usize::MAX).expect("merge"));
        let from_per_sample =
            project(merge_soa_runs(vec![vec![merged]], usize::MAX, usize::MAX).expect("merge"));
        assert_eq!(from_run_wide, expected_winners());
        assert_eq!(from_per_sample, expected_winners());
    }

    /// A per-sample column shorter than the run's samples is a typed error
    /// before any sample is emitted, never a panic and never a merge over the
    /// prefix that does line up.
    #[test]
    fn short_per_sample_priority_column_is_a_typed_error() {
        let runs = vec![SeriesRun {
            timestamps: vec![1, 2, 3],
            values: vec![1.0, 2.0, 3.0],
            priorities: RunPriorities::PerSample(vec![
                SamplePriority {
                    created_unix_ns: 1,
                    writer_epoch: 0,
                    writer_seq: 0,
                    in_page_index: 0,
                },
                SamplePriority {
                    created_unix_ns: 1,
                    writer_epoch: 0,
                    writer_seq: 0,
                    in_page_index: 1,
                },
            ]),
        }];
        let mut budget = YieldBudget {
            yielded: 0,
            max: usize::MAX,
        };
        let mut out = Vec::new();
        let err = merge_series_runs(&runs, &mut budget, &mut out).expect_err("length mismatch");
        match err {
            QueryError::PrioritySampleCountMismatch {
                priorities,
                samples,
            } => {
                assert_eq!(priorities, 2);
                assert_eq!(samples, 3);
            }
            other => panic!("expected PrioritySampleCountMismatch, got {other:?}"),
        }
        assert!(out.is_empty(), "no sample may be emitted before the error");
    }

    /// A column LONGER than the samples is rejected too: it carries priorities
    /// for samples that do not exist, so silently ignoring the tail would mean
    /// merging a run nobody wrote.
    #[test]
    fn long_per_sample_priority_column_is_a_typed_error() {
        let column: Vec<SamplePriority> = (0..3)
            .map(|i| SamplePriority {
                created_unix_ns: 1,
                writer_epoch: 0,
                writer_seq: 0,
                in_page_index: i,
            })
            .collect();
        let soa = FetchedSeriesSoa {
            series_id: SeriesId([3; 16]),
            labels: labels(&[("__name__", "mismatch")]),
            timestamps: vec![1, 2],
            values: vec![1.0, 2.0],
            created_unix_ns: 5,
            writer_epoch: 1,
            writer_seq: 1,
            per_sample_priorities: Some(column),
        };
        let err =
            merge_soa_runs(vec![vec![soa]], usize::MAX, usize::MAX).expect_err("length mismatch");
        assert!(matches!(
            err,
            QueryError::PrioritySampleCountMismatch {
                priorities: 3,
                samples: 2
            }
        ));
    }
}

/// Histogram counterpart to `merge_tests`: exercises `merge_histogram_series_runs`
/// / `histogram_is_greater` with the same
/// hand-picked-cases-plus-independent-oracle-proptest structure, substituting
/// directly-constructed `HistogramValue`s for plain `f64`s.
#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod histogram_merge_tests {
    use std::collections::HashMap;

    use proptest::prelude::*;
    use ravel_segment::{HistogramCounts, HistogramSpan, HistogramValue, ResetHint};

    use super::*;

    /// A fixed, simple single-bucket int-counts histogram shape, varied only
    /// by `sum`/`zero_threshold` (the two float fields exercised by the
    /// bit-pattern tests below).
    pub(super) fn histogram_value(sum: Option<f64>, zero_threshold: f64) -> HistogramValue {
        HistogramValue {
            scale: 0,
            zero_threshold,
            sum,
            custom_values: None,
            positive_spans: vec![HistogramSpan {
                offset: 0,
                length: 1,
            }],
            negative_spans: vec![],
            counts: HistogramCounts::Int {
                zero_count: 0,
                count: 1,
                positive: vec![1],
                negative: vec![],
            },
            reset_hint: ResetHint::Unknown,
        }
    }

    pub(super) fn run(
        ts: &[i64],
        values: Vec<HistogramValue>,
        created: i64,
        epoch: u64,
        seq: u64,
    ) -> HistogramSeriesRun {
        HistogramSeriesRun {
            timestamps: ts.to_vec(),
            values,
            priorities: RunPriorities::RunWide((created, epoch, seq)),
        }
    }

    fn winner(runs: Vec<HistogramSeriesRun>) -> HistogramValue {
        let mut budget = YieldBudget {
            yielded: 0,
            max: 10_000,
        };
        let mut out = Vec::new();
        merge_histogram_series_runs(&runs, &mut budget, &mut out).expect("merge succeeds");
        assert_eq!(out.len(), 1, "expected exactly one merged sample");
        out.into_iter().next().expect("checked len == 1").value
    }

    #[test]
    fn provenance_decides_winner() {
        let ts = 1_000;
        let older = histogram_value(Some(1.0), 0.0);
        let newer = histogram_value(Some(2.0), 0.0);
        let runs = vec![
            run(&[ts], vec![older], 100, 0, 0),
            run(&[ts], vec![newer.clone()], 200, 0, 0),
        ];
        let got = winner(runs);
        assert_eq!(got.sum, newer.sum);
    }

    #[test]
    fn bit_pattern_breaks_full_provenance_tie_with_nan_payloads() {
        let ts = 1_000;
        let nan_a = f64::from_bits(0x7ff8_0000_0000_0001);
        let nan_b = f64::from_bits(0x7ff8_0000_0000_0002);
        assert_ne!(nan_a.to_bits(), nan_b.to_bits());
        let want_bits = nan_a.to_bits().max(nan_b.to_bits());

        let a = histogram_value(Some(nan_a), 0.0);
        let b = histogram_value(Some(nan_b), 0.0);
        let runs = vec![
            run(&[ts], vec![a], 100, 0, 0),
            run(&[ts], vec![b], 100, 0, 0),
        ];
        let got = winner(runs);
        assert_eq!(got.sum.expect("has sum").to_bits(), want_bits);
    }

    #[test]
    fn bit_pattern_breaks_tie_with_negative_zero() {
        let ts = 1_000;
        let pos_zero = histogram_value(Some(1.0), 0.0);
        let neg_zero = histogram_value(Some(1.0), -0.0);
        assert_ne!(
            pos_zero.zero_threshold.to_bits(),
            neg_zero.zero_threshold.to_bits()
        );
        let want_bits = pos_zero
            .zero_threshold
            .to_bits()
            .max(neg_zero.zero_threshold.to_bits());

        let runs = vec![
            run(&[ts], vec![pos_zero], 100, 0, 0),
            run(&[ts], vec![neg_zero], 100, 0, 0),
        ];
        let got = winner(runs);
        assert_eq!(got.zero_threshold.to_bits(), want_bits);
    }

    #[test]
    fn provenance_wins_over_structural_bits() {
        let ts = 1_000;
        // Older/lower-priority side has the numerically "louder" bit
        // pattern; the newer/higher-priority side must still win, proving
        // the priority prefix dominates the structural tiebreak.
        let loud_but_old = histogram_value(Some(f64::from_bits(u64::MAX)), 0.0);
        let quiet_but_new = histogram_value(Some(0.0), 0.0);
        let runs = vec![
            run(&[ts], vec![loud_but_old], 100, 0, 0),
            run(&[ts], vec![quiet_but_new.clone()], 200, 0, 0),
        ];
        let got = winner(runs);
        assert_eq!(
            got.sum.expect("has sum").to_bits(),
            quiet_but_new.sum.expect("has sum").to_bits()
        );
    }

    #[test]
    fn non_monotonic_timestamps_within_a_run_error() {
        let a = histogram_value(Some(1.0), 0.0);
        let b = histogram_value(Some(2.0), 0.0);
        let runs = vec![run(&[1_000, 500], vec![a, b], 100, 0, 0)];
        let mut budget = YieldBudget {
            yielded: 0,
            max: 10_000,
        };
        let mut out = Vec::new();
        let err = merge_histogram_series_runs(&runs, &mut budget, &mut out).unwrap_err();
        assert!(matches!(err, QueryError::NonMonotonicSamples { .. }));
    }

    fn float_strategy() -> impl Strategy<Value = f64> {
        prop_oneof![
            Just(0.0_f64),
            Just(-0.0_f64),
            Just(f64::NAN),
            Just(-f64::NAN),
            Just(f64::INFINITY),
            Just(f64::NEG_INFINITY),
            any::<i16>().prop_map(f64::from),
        ]
    }

    fn histogram_strategy() -> impl Strategy<Value = HistogramValue> {
        (proptest::option::of(float_strategy()), float_strategy())
            .prop_map(|(sum, zero_threshold)| histogram_value(sum, zero_threshold))
    }

    fn run_strategy() -> impl Strategy<Value = HistogramSeriesRun> {
        (
            proptest::collection::vec(1_i64..20, 1..5),
            0_i64..5,
            0_u64..3,
            0_u64..3,
        )
            .prop_flat_map(|(mut raw_ts, created, epoch, seq)| {
                raw_ts.sort_unstable();
                raw_ts.dedup();
                let n = raw_ts.len();
                proptest::collection::vec(histogram_strategy(), n).prop_map(move |values| {
                    HistogramSeriesRun {
                        timestamps: raw_ts.clone(),
                        values,
                        priorities: RunPriorities::RunWide((created, epoch, seq)),
                    }
                })
            })
    }

    fn runs_strategy() -> impl Strategy<Value = Vec<HistogramSeriesRun>> {
        proptest::collection::vec(run_strategy(), 1..4)
    }

    /// Full ADR-0010 §5 ordering prefix plus per-sample in-page index,
    /// mirroring `merge_tests::PriorityKey`.
    type PriorityKey = (i64, u64, u64, u32);
    /// Complete winner-comparison key: the priority tuple, tie-broken by
    /// [`HistogramSortKey`].
    type OrderKey = (PriorityKey, HistogramSortKey);

    /// The dedup key of the sample at `pos`, restated independently of
    /// [`RunPriorities::at`] so the oracle below does not inherit a bug from
    /// the code it checks: a run-wide run's fourth element is array position,
    /// a per-sample column's is whatever the column says.
    fn oracle_priority(priorities: &RunPriorities, pos: usize) -> PriorityKey {
        match priorities {
            RunPriorities::RunWide((created, epoch, seq)) => (
                *created,
                *epoch,
                *seq,
                u32::try_from(pos).unwrap_or(u32::MAX),
            ),
            RunPriorities::PerSample(column) => column[pos].as_tuple(),
        }
    }

    /// Linear-scan reference: for each timestamp, keeps the greatest
    /// `(priority, HistogramSortKey)` tuple across every run, mirroring
    /// `merge_tests::oracle`'s differential-testing pattern.
    fn oracle(runs: &[HistogramSeriesRun]) -> HashMap<i64, OrderKey> {
        let mut best: HashMap<i64, OrderKey> = HashMap::new();
        for run in runs {
            for (pos, (&ts, value)) in run.timestamps.iter().zip(run.values.iter()).enumerate() {
                let priority = oracle_priority(&run.priorities, pos);
                let key = histogram_sort_key(value);
                match best.get(&ts) {
                    Some((cur_priority, cur_key))
                        if (*cur_priority, cur_key.clone()) >= (priority, key.clone()) => {}
                    _ => {
                        best.insert(ts, (priority, key));
                    }
                }
            }
        }
        best
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        #[test]
        fn merge_matches_independent_oracle(runs in runs_strategy()) {
            let want = oracle(&runs);
            let mut budget = YieldBudget { yielded: 0, max: 100_000 };
            let mut out = Vec::new();
            merge_histogram_series_runs(&runs, &mut budget, &mut out).expect("merge succeeds");

            let mut got: HashMap<i64, HistogramSortKey> = HashMap::new();
            for sample in &out {
                got.insert(sample.ts_ns, histogram_sort_key(&sample.value));
            }
            let want_keys: HashMap<i64, HistogramSortKey> =
                want.into_iter().map(|(ts, (_, key))| (ts, key)).collect();
            prop_assert_eq!(got, want_keys);
        }
    }

    // --- Per-sample dedup priorities (issue #313), histogram path ---

    /// One input run of the histogram fixture: a run-wide provenance triple
    /// plus that run's `(ts, sum, zero_threshold)` samples in on-disk order.
    /// `sum` and `zero_threshold` are the two float fields
    /// [`histogram_sort_key`] compares by bit pattern, so they carry the NaN
    /// payload and negative-zero cases.
    pub(super) struct HistFixtureRun {
        prefix: (i64, u64, u64),
        samples: Vec<(i64, Option<f64>, f64)>,
    }

    /// Histogram counterpart to `tests::overlapping_fixture`: the same
    /// decision cases (cross-run disagreement at one timestamp, a three-way
    /// tie broken by the fourth element, equal priorities falling through to
    /// the structural bit-pattern tie-break, NaN payloads and -0.0, duplicate
    /// timestamps inside one run).
    pub(super) fn hist_fixture() -> Vec<HistFixtureRun> {
        let nan_a = f64::from_bits(0x7ff8_0000_0000_0001);
        let nan_b = f64::from_bits(0x7ff8_0000_dead_beef);
        vec![
            HistFixtureRun {
                prefix: (100, 1, 1),
                samples: vec![
                    (10, Some(1.0), 0.0),
                    (20, Some(2.0), 0.0),
                    (20, Some(nan_a), 0.0),
                    (30, Some(1.0), -0.0),
                ],
            },
            // Same prefix and same in-run index 0 at ts 10: the key ties, so
            // the structural key decides, and `None` sorts below `Some`.
            HistFixtureRun {
                prefix: (100, 1, 1),
                samples: vec![(10, None, 0.0)],
            },
            HistFixtureRun {
                prefix: (100, 1, 2),
                samples: vec![(20, Some(7.0), 0.0)],
            },
            HistFixtureRun {
                prefix: (200, 2, 3),
                samples: vec![(40, Some(4.0), 0.0)],
            },
            HistFixtureRun {
                prefix: (200, 2, 3),
                samples: vec![(40, Some(5.0), 0.0), (40, Some(6.0), 0.0)],
            },
            HistFixtureRun {
                prefix: (200, 2, 3),
                samples: vec![
                    (35, Some(0.5), 0.0),
                    (40, Some(nan_b), 0.0),
                    (40, Some(8.0), 0.0),
                ],
            },
            HistFixtureRun {
                prefix: (50, 0, 0),
                samples: vec![(30, Some(f64::from_bits(u64::MAX)), 0.0)],
            },
            HistFixtureRun {
                prefix: (300, 5, 5),
                samples: vec![(50, Some(nan_a), 0.0), (50, Some(nan_b), 0.0)],
            },
        ]
    }

    pub(super) fn hist_run_wide_runs(fixture: &[HistFixtureRun]) -> Vec<HistogramSeriesRun> {
        fixture
            .iter()
            .map(|r| HistogramSeriesRun {
                timestamps: r.samples.iter().map(|(ts, _, _)| *ts).collect(),
                values: r
                    .samples
                    .iter()
                    .map(|(_, sum, zt)| histogram_value(*sum, *zt))
                    .collect(),
                priorities: RunPriorities::RunWide(r.prefix),
            })
            .collect()
    }

    /// The same samples as ONE run whose per-sample priority column repeats
    /// each original run's triple plus that sample's original in-run index.
    pub(super) fn hist_merged_run(fixture: &[HistFixtureRun]) -> HistogramSeriesRun {
        let mut flat: Vec<(i64, HistogramValue, SamplePriority)> = Vec::new();
        for r in fixture {
            for (index, (ts, sum, zt)) in r.samples.iter().enumerate() {
                flat.push((
                    *ts,
                    histogram_value(*sum, *zt),
                    SamplePriority {
                        created_unix_ns: r.prefix.0,
                        writer_epoch: r.prefix.1,
                        writer_seq: r.prefix.2,
                        in_page_index: u32::try_from(index).expect("small index"),
                    },
                ));
            }
        }
        flat.sort_by_key(|(ts, _, _)| *ts);
        HistogramSeriesRun {
            timestamps: flat.iter().map(|(ts, _, _)| *ts).collect(),
            values: flat.iter().map(|(_, v, _)| v.clone()).collect(),
            priorities: RunPriorities::PerSample(flat.iter().map(|(_, _, p)| *p).collect()),
        }
    }

    /// Merges and projects to `(ts, structural sort key)`: every float field
    /// compared by bit pattern, never by `==`.
    fn hist_drain(runs: &[HistogramSeriesRun]) -> Vec<(i64, HistogramSortKey)> {
        let mut budget = YieldBudget {
            yielded: 0,
            max: usize::MAX,
        };
        let mut out = Vec::new();
        merge_histogram_series_runs(runs, &mut budget, &mut out).expect("merge succeeds");
        out.iter()
            .map(|s| (s.ts_ns, histogram_sort_key(&s.value)))
            .collect()
    }

    /// Histogram counterpart to
    /// `tests::per_sample_priorities_reproduce_run_wide_merge`.
    #[test]
    fn per_sample_priorities_reproduce_run_wide_merge() {
        let fixture = hist_fixture();
        let from_run_wide = hist_drain(&hist_run_wide_runs(&fixture));
        let from_per_sample = hist_drain(&[hist_merged_run(&fixture)]);
        assert_eq!(from_run_wide, from_per_sample);
        // Pinned winners, so the two representations cannot agree on a wrong
        // answer: ts 10 (key ties, `Some` beats `None`), ts 20 (writer_seq),
        // ts 30 (created_unix_ns beats the louder bit pattern), ts 40
        // (three-way tie, in-run index 2), ts 50 (index picks the greater NaN
        // payload).
        let nan_b = f64::from_bits(0x7ff8_0000_dead_beef);
        let want = vec![
            (10, histogram_sort_key(&histogram_value(Some(1.0), 0.0))),
            (20, histogram_sort_key(&histogram_value(Some(7.0), 0.0))),
            (30, histogram_sort_key(&histogram_value(Some(1.0), -0.0))),
            (35, histogram_sort_key(&histogram_value(Some(0.5), 0.0))),
            (40, histogram_sort_key(&histogram_value(Some(8.0), 0.0))),
            (50, histogram_sort_key(&histogram_value(Some(nan_b), 0.0))),
        ];
        assert_eq!(from_run_wide, want);
    }

    /// Histogram counterpart to
    /// `tests::short_per_sample_priority_column_is_a_typed_error`.
    #[test]
    fn per_sample_priority_column_length_mismatch_is_a_typed_error() {
        let runs = vec![HistogramSeriesRun {
            timestamps: vec![1, 2],
            values: vec![
                histogram_value(Some(1.0), 0.0),
                histogram_value(Some(2.0), 0.0),
            ],
            priorities: RunPriorities::PerSample(vec![SamplePriority {
                created_unix_ns: 1,
                writer_epoch: 0,
                writer_seq: 0,
                in_page_index: 0,
            }]),
        }];
        let mut budget = YieldBudget {
            yielded: 0,
            max: usize::MAX,
        };
        let mut out = Vec::new();
        let err = merge_histogram_series_runs(&runs, &mut budget, &mut out).expect_err("mismatch");
        assert!(matches!(
            err,
            QueryError::PrioritySampleCountMismatch {
                priorities: 1,
                samples: 2
            }
        ));
        assert!(out.is_empty(), "no sample may be emitted before the error");
    }
}

/// Exercises `merge_histogram_soa_runs` + `MergedSource::query_histograms`
///: the fetch-side merge-and-convert path that feeds the evaluator's
/// native-histogram source, the histogram counterpart of the scalar
/// `prefetch`/`MergedSource::query` path. Builds `FetchedHistogramSeries` by
/// hand (as `merge_tests` builds `FetchedSeriesSoa`), so it is independent of
/// the object-store fetch proven in `fetcher::tests`.
#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod histogram_source_tests {
    use ravel_segment::{HistogramCounts, HistogramSpan, HistogramValue, ResetHint};
    use ravel_types::{Label, LabelSet};

    use super::*;
    use crate::fetcher::FetchedHistogramSeries;

    fn labels(series: u8) -> LabelSet {
        LabelSet::new(vec![Label {
            name: METRIC_NAME_LABEL.to_string(),
            value: format!("metric_{series}"),
        }])
        .expect("valid labels")
    }

    /// A single-bucket int histogram distinguished only by `sum`.
    fn hv(sum: f64) -> HistogramValue {
        HistogramValue {
            scale: 0,
            zero_threshold: 0.0,
            sum: Some(sum),
            custom_values: None,
            positive_spans: vec![HistogramSpan {
                offset: 0,
                length: 1,
            }],
            negative_spans: vec![],
            counts: HistogramCounts::Int {
                zero_count: 0,
                count: 1,
                positive: vec![1],
                negative: vec![],
            },
            reset_hint: ResetHint::Unknown,
        }
    }

    fn fhs(
        series: u8,
        ts: &[i64],
        vals: Vec<HistogramValue>,
        created: i64,
        epoch: u64,
        seq: u64,
    ) -> FetchedHistogramSeries {
        assert_eq!(ts.len(), vals.len());
        FetchedHistogramSeries {
            series_id: SeriesId([series; 16]),
            labels: labels(series),
            timestamps: ts.to_vec(),
            values: vals,
            created_unix_ns: created,
            writer_epoch: epoch,
            writer_seq: seq,
            per_sample_priorities: None,
        }
    }

    fn source(segments: Vec<Vec<FetchedHistogramSeries>>) -> MergedSource {
        let histogram_series =
            merge_histogram_soa_runs(segments, 10_000, usize::MAX).expect("merge");
        MergedSource {
            series: Vec::new(),
            histogram_series,
            log_series: Vec::new(),
            precomputed_count: None,
            _held: Vec::new(),
        }
    }

    #[test]
    fn duplicate_sample_across_segments_resolves_by_provenance() {
        // Two segments, same series, same ts: the greater created_unix_ns wins,
        // exactly as the scalar merge resolves a duplicate.
        let older = fhs(1, &[5], vec![hv(1.0)], 10, 0, 0);
        let newer = fhs(1, &[5], vec![hv(2.0)], 20, 0, 0);

        let src = source(vec![vec![older.clone()], vec![newer.clone()]]);
        let window = TimeRange {
            start_ns: 0,
            end_ns: 100,
        };
        let got = src.query_histograms(&[], window).expect("query_histograms");
        assert_eq!(got.len(), 1, "one merged series");
        assert_eq!(got[0].samples.len(), 1, "one deduped sample");
        assert_eq!(got[0].samples[0].value.sum, 2.0, "newer created wins");

        // Order-independent: swapping the two segments yields the same winner.
        let src = source(vec![vec![newer], vec![older]]);
        let got = src.query_histograms(&[], window).expect("query_histograms");
        assert_eq!(got[0].samples[0].value.sum, 2.0);
    }

    #[test]
    fn k_way_merge_and_window_clip_and_matcher_filter() {
        // Series 1 interleaved across two segments; series 2 disjoint. The
        // merge yields ascending deduped ts per series; query_histograms then
        // clips to the window and filters by matcher.
        let a = fhs(1, &[1, 5], vec![hv(1.0), hv(5.0)], 0, 0, 0);
        let b = fhs(1, &[3], vec![hv(3.0)], 0, 0, 0);
        let c = fhs(2, &[2, 4], vec![hv(20.0), hv(40.0)], 0, 0, 0);
        let src = source(vec![vec![a, c], vec![b]]);

        // Full window, series 1 only: ts 1,3,5 in order.
        let full = TimeRange {
            start_ns: 0,
            end_ns: 100,
        };
        let s1 = src
            .query_histograms(&[LabelMatcher::equal(METRIC_NAME_LABEL, "metric_1")], full)
            .expect("query");
        assert_eq!(s1.len(), 1, "matcher isolates series 1");
        let ts1: Vec<i64> = s1[0].samples.iter().map(|s| s.ts_ns).collect();
        assert_eq!(ts1, vec![1, 3, 5]);

        // Clipped window drops out-of-range samples (inclusive both ends).
        let clipped = TimeRange {
            start_ns: 2,
            end_ns: 4,
        };
        let s2 = src
            .query_histograms(
                &[LabelMatcher::equal(METRIC_NAME_LABEL, "metric_2")],
                clipped,
            )
            .expect("query");
        let ts2: Vec<i64> = s2[0].samples.iter().map(|s| s.ts_ns).collect();
        assert_eq!(ts2, vec![2, 4]);
    }

    #[test]
    fn int_counts_convert_to_float_model() {
        // The converted sample carries the float working model: int counts
        // widened to f64, spans preserved, sum carried through.
        let src = source(vec![vec![fhs(1, &[7], vec![hv(9.5)], 0, 0, 0)]]);
        let window = TimeRange {
            start_ns: 0,
            end_ns: 100,
        };
        let got = src.query_histograms(&[], window).expect("query");
        let h = &got[0].samples[0].value;
        assert_eq!(h.count, 1.0);
        assert_eq!(h.sum, 9.5);
        assert_eq!(h.positive_buckets, vec![1.0]);
        assert_eq!(h.positive_spans.len(), 1);
    }
}

/// Exercises `insert_or_union_histogram_series` (issue #441): the
/// cross-cluster combine step `execute_range`/`execute_instant` runs when
/// two clusters both report a histogram series for the same label set. The
/// pre-fix code silently dropped every sample from every cluster but the
/// first `or_insert` -- these tests prove the fix keeps every sample from
/// both, in ascending order, breaking only an exact-timestamp overlap
/// deterministically.
#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod histogram_cross_cluster_union_tests {
    use ravel_types::{Label, LabelSet};

    use super::*;

    fn labels() -> LabelSet {
        LabelSet::new(vec![Label {
            name: METRIC_NAME_LABEL.to_string(),
            value: "same_label_set".to_string(),
        }])
        .expect("valid labels")
    }

    /// A single-bucket int histogram, converted to the evaluator's float
    /// model, distinguished only by `sum`, mirroring `histogram_source_tests::hv`.
    fn sample(ts_ns: i64, sum: f64) -> ravel_promql::HistogramSample {
        let value = ravel_segment::HistogramValue {
            scale: 0,
            zero_threshold: 0.0,
            sum: Some(sum),
            custom_values: None,
            positive_spans: vec![ravel_segment::HistogramSpan {
                offset: 0,
                length: 1,
            }],
            negative_spans: vec![],
            counts: ravel_segment::HistogramCounts::Int {
                zero_count: 0,
                count: 1,
                positive: vec![1],
                negative: vec![],
            },
            reset_hint: ravel_segment::ResetHint::Unknown,
        };
        ravel_promql::HistogramSample {
            ts_ns,
            value: histogram_value_to_float(&value),
        }
    }

    fn series(samples: Vec<ravel_promql::HistogramSample>) -> HistogramSeriesData {
        HistogramSeriesData {
            labels: labels(),
            samples,
        }
    }

    #[test]
    fn disjoint_timestamps_from_two_clusters_are_all_kept() {
        // Cluster A reports ts 0 and 20; cluster B reports ts 10. Before the
        // fix, cluster B's insert into `combined_histograms` would have been
        // dropped whole by the first `or_insert` (or vice versa depending on
        // iteration order) -- only one cluster's samples would survive at
        // all, not just the colliding timestamp.
        let a = series(vec![sample(0, 1.0), sample(20, 3.0)]);
        let b = series(vec![sample(10, 2.0)]);

        let mut combined: HashMap<LabelSet, HistogramSeriesData> = HashMap::new();
        insert_or_union_histogram_series(&mut combined, a);
        insert_or_union_histogram_series(&mut combined, b);

        assert_eq!(combined.len(), 1, "still one series for the label set");
        let merged = &combined[&labels()];
        let ts: Vec<i64> = merged.samples.iter().map(|s| s.ts_ns).collect();
        assert_eq!(
            ts,
            vec![0, 10, 20],
            "every sample from both clusters survives, in ascending order"
        );
        let sums: Vec<f64> = merged.samples.iter().map(|s| s.value.sum).collect();
        assert_eq!(sums, vec![1.0, 2.0, 3.0]);

        // Order-independent: the second cluster inserted first yields the
        // same union.
        let mut combined_swapped: HashMap<LabelSet, HistogramSeriesData> = HashMap::new();
        insert_or_union_histogram_series(&mut combined_swapped, series(vec![sample(10, 2.0)]));
        insert_or_union_histogram_series(
            &mut combined_swapped,
            series(vec![sample(0, 1.0), sample(20, 3.0)]),
        );
        let ts_swapped: Vec<i64> = combined_swapped[&labels()]
            .samples
            .iter()
            .map(|s| s.ts_ns)
            .collect();
        assert_eq!(ts_swapped, vec![0, 10, 20]);
    }

    #[test]
    fn exact_timestamp_collision_keeps_the_series_and_picks_a_deterministic_winner() {
        // Both clusters report a sample at ts=5. The series must not be
        // dropped whole (the pre-fix bug); the collision at ts=5 is resolved
        // by `float_histogram_sort_key`'s bit-pattern order, matching the
        // scalar merge's `is_greater` philosophy for an unspecified winner.
        let a = series(vec![sample(0, 9.0), sample(5, 1.0)]);
        let b = series(vec![sample(5, 2.0), sample(10, 9.0)]);

        let mut combined: HashMap<LabelSet, HistogramSeriesData> = HashMap::new();
        insert_or_union_histogram_series(&mut combined, a);
        insert_or_union_histogram_series(&mut combined, b);

        let merged = &combined[&labels()];
        let ts: Vec<i64> = merged.samples.iter().map(|s| s.ts_ns).collect();
        assert_eq!(
            ts,
            vec![0, 5, 10],
            "the colliding series is not dropped; ts=5 is deduped to one sample, not two"
        );
        let at_five = merged
            .samples
            .iter()
            .find(|s| s.ts_ns == 5)
            .expect("ts=5 present");
        assert_eq!(
            at_five.value.sum, 2.0,
            "the larger bit-pattern sum wins the collision deterministically"
        );

        // Order-independent: swapping which cluster inserts first yields the
        // same winner.
        let mut combined_swapped: HashMap<LabelSet, HistogramSeriesData> = HashMap::new();
        insert_or_union_histogram_series(
            &mut combined_swapped,
            series(vec![sample(5, 2.0), sample(10, 9.0)]),
        );
        insert_or_union_histogram_series(
            &mut combined_swapped,
            series(vec![sample(0, 9.0), sample(5, 1.0)]),
        );
        let at_five_swapped = combined_swapped[&labels()]
            .samples
            .iter()
            .find(|s| s.ts_ns == 5)
            .expect("ts=5 present");
        assert_eq!(at_five_swapped.value.sum, 2.0);
    }
}

/// Exercises `QueryEngine::prefetch` directly with a hand-built, multi-entry
/// `SelectorPlan` list (ADR-0021 P2): the current evaluator grammar can only
/// ever produce 0 or 1 plans from real query text (`plan_selectors`'s doc
/// comment: it deliberately walks constructs the evaluator still rejects,
/// e.g. `Expr::Binary`, so a query like `a + b` already yields two plans
/// today even though evaluating it fails with `Unsupported`). These tests
/// go around `plan_selectors` and call `prefetch` with plans built by hand,
/// so the multi-selector fetch/merge path is verified independent of which
/// future phase grows the evaluator to actually emit such plans.
#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod prefetch_tests {
    use ravel_catalog::{Catalog, CatalogConfig};
    use ravel_commit::publish::RetryPolicy;
    use ravel_commit::record::NewCommitRecord;
    use ravel_commit::{keys, publish, record};
    use ravel_object_store::memory::MemoryStore;
    use ravel_promql::MatchOp;
    use ravel_segment::{
        HistogramCounts, HistogramSample, HistogramSpan, HistogramValue, IngestBounds, ResetHint,
        SegmentIdentity, SegmentWriter, SeriesInput, SeriesInputV3, SeriesValues, WrittenSegment,
    };
    use ravel_types::accounting::AccountedOp;
    use ravel_types::{Label, TenantId};
    use uuid::Uuid;

    use super::*;

    const NS_PER_SEC: i64 = 1_000_000_000;
    const NS_PER_MIN: i64 = 60 * NS_PER_SEC;
    const BASE_NS: i64 = 1_700_000_000_000_000_000;
    const BASE_MS: i64 = BASE_NS / 1_000_000;
    // Single source of truth for the lookback delta lives in ravel-promql
    // (the evaluator owns the semantic). A hand-built plan reuses it so the
    // test window can never drift from what the evaluator selects.
    const DEFAULT_LOOKBACK_NS: i64 = ravel_promql::DEFAULT_LOOKBACK_NS;

    /// A query deadline no prefetch test reaches.
    fn far_deadline() -> QueryDeadline {
        QueryDeadline::from_entry(BASE_NS, Duration::from_secs(3600))
    }

    fn labels(metric: &str) -> LabelSet {
        LabelSet::new(vec![Label {
            name: METRIC_NAME_LABEL.to_string(),
            value: metric.to_string(),
        }])
        .expect("valid labels")
    }

    fn name_matcher(metric: &str) -> LabelMatcher {
        LabelMatcher {
            name: METRIC_NAME_LABEL.to_string(),
            op: MatchOp::Eq,
            value: metric.to_string(),
        }
    }

    fn window_plan(metric: &str) -> SelectorPlan {
        SelectorPlan {
            matchers: vec![name_matcher(metric)],
            range_ns: DEFAULT_LOOKBACK_NS,
            offset_ns: 0,
            anchor: PlanAnchor::Window,
            count_over_time_pushdown_candidate: false,
        }
    }

    /// Same matcher set as `window_plan`, a different `offset_ns`: two plans
    /// built this way carry identical `matchers` (a query like `up + up
    /// offset 5m`) and so collapse to one distinct matcher set under
    /// `distinct_plans_by_matcher`, despite being two separate `SelectorPlan`
    /// entries.
    fn window_plan_with_offset(metric: &str, offset_ns: i64) -> SelectorPlan {
        SelectorPlan {
            offset_ns,
            ..window_plan(metric)
        }
    }

    /// Writes one real RSEG segment (one series per metric) and publishes
    /// its commit record, mirroring `tests/e2e.rs`'s own helper.
    async fn publish_metric(
        store: &MemoryStore,
        tenant_hash: TenantHash,
        writer_seq: u64,
        metric: &str,
        ts_ns: i64,
        value: f64,
    ) {
        let series_id =
            SeriesId::compute(&TenantId::new("acme"), metric, &labels(metric)).expect("series id");
        let series = vec![SeriesInput {
            series_id,
            labels: labels(metric),
            samples: vec![Sample { ts_ns, value }],
        }];
        let writer_id = Uuid::new_v4();
        let identity = SegmentIdentity {
            tenant_hash: tenant_hash.0,
            shard: 0,
            writer_id: writer_id.to_string(),
            writer_epoch: 1,
            writer_seq,
        };
        let bounds = IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
        };
        let written: WrittenSegment =
            SegmentWriter::write(series, identity, bounds).expect("write segment");
        let hour_bucket = u32::try_from(BASE_NS / (3_600 * NS_PER_SEC)).expect("hour bucket");
        let new_record = NewCommitRecord {
            tenant_hash,
            signal: Signal::Metrics,
            shard: 0,
            writer_id,
            writer_epoch: 1,
            writer_seq,
            object_size: written.bytes.len() as u64,
            content_hash: written.summary.blake3,
            sample_count: written.summary.sample_count,
            series_count: written.summary.series_count,
            min_event_ts_ns: written.summary.min_event_ts_ns,
            max_event_ts_ns: written.summary.max_event_ts_ns,
            min_ingest_ts_ns: written.summary.min_event_ts_ns,
            max_ingest_ts_ns: written.summary.max_event_ts_ns,
            segment_format_version: 1,
            created_unix_ns: BASE_NS,
            ingest_hour_bucket: hour_bucket,
        };
        let rec = record::build(new_record).expect("valid commit record");
        let data_key = keys::reconstruct_data_key(&rec).expect("data key");
        publish::put_data_object(store, &data_key, written.bytes)
            .await
            .expect("put data object");
        publish::publish(store, &rec, &RetryPolicy::default())
            .await
            .expect("publish");
    }

    /// Writes one real RSEG segment containing a single native-histogram
    /// series with `bucket_count` positive buckets, mirroring
    /// `publish_metric` but through `SegmentWriter::write_histograms`
    /// (ADR-0044 finding 2 test fixture: proves `estimate_cost`'s
    /// per-sample bound against a real wide-histogram footprint, not just
    /// scalar samples).
    async fn publish_histogram_metric(
        store: &MemoryStore,
        tenant_hash: TenantHash,
        writer_seq: u64,
        metric: &str,
        ts_ns: i64,
        bucket_count: usize,
    ) {
        let series_id =
            SeriesId::compute(&TenantId::new("acme"), metric, &labels(metric)).expect("series id");
        let value = HistogramValue {
            scale: 0,
            zero_threshold: 0.0,
            sum: Some(1.0),
            custom_values: None,
            positive_spans: vec![HistogramSpan {
                offset: 0,
                length: bucket_count as u32,
            }],
            negative_spans: Vec::new(),
            counts: HistogramCounts::Int {
                zero_count: 0,
                count: bucket_count as u64,
                positive: vec![1u64; bucket_count],
                negative: Vec::new(),
            },
            reset_hint: ResetHint::Unknown,
        };
        let series = vec![SeriesInputV3 {
            series_id,
            labels: labels(metric),
            value_kind: ravel_segment::ValueKind::Histogram,
            values: SeriesValues::Histogram(vec![HistogramSample { ts_ns, value }]),
        }];
        let writer_id = Uuid::new_v4();
        let identity = SegmentIdentity {
            tenant_hash: tenant_hash.0,
            shard: 0,
            writer_id: writer_id.to_string(),
            writer_epoch: 1,
            writer_seq,
        };
        let bounds = IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
        };
        let written: WrittenSegment = SegmentWriter::write_histograms(series, identity, bounds)
            .expect("write histogram segment");
        let hour_bucket = u32::try_from(BASE_NS / (3_600 * NS_PER_SEC)).expect("hour bucket");
        let new_record = NewCommitRecord {
            tenant_hash,
            signal: Signal::Metrics,
            shard: 0,
            writer_id,
            writer_epoch: 1,
            writer_seq,
            object_size: written.bytes.len() as u64,
            content_hash: written.summary.blake3,
            sample_count: written.summary.sample_count,
            series_count: written.summary.series_count,
            min_event_ts_ns: written.summary.min_event_ts_ns,
            max_event_ts_ns: written.summary.max_event_ts_ns,
            min_ingest_ts_ns: written.summary.min_event_ts_ns,
            max_ingest_ts_ns: written.summary.max_event_ts_ns,
            segment_format_version: 1,
            created_unix_ns: BASE_NS,
            ingest_hour_bucket: hour_bucket,
        };
        let rec = record::build(new_record).expect("valid commit record");
        let data_key = keys::reconstruct_data_key(&rec).expect("data key");
        publish::put_data_object(store, &data_key, written.bytes)
            .await
            .expect("put data object");
        publish::publish(store, &rec, &RetryPolicy::default())
            .await
            .expect("publish");
    }

    fn engine(store: Arc<MemoryStore>) -> QueryEngine {
        let backend: Arc<dyn ObjectStoreBackend> = store;
        let catalog =
            Catalog::new(Arc::clone(&backend), CatalogConfig::default()).expect("catalog");
        QueryEngine::new(Arc::new(catalog), backend, EngineConfig::default())
    }

    fn engine_with_config(store: Arc<MemoryStore>, config: EngineConfig) -> QueryEngine {
        let backend: Arc<dyn ObjectStoreBackend> = store;
        let catalog =
            Catalog::new(Arc::clone(&backend), CatalogConfig::default()).expect("catalog");
        QueryEngine::new(Arc::new(catalog), backend, config)
    }

    /// A slice fetcher double that reports `SnapshotInvalidated` for every
    /// slice and counts its dispatches, so the seam test can assert exactly
    /// one whole-query re-resolve (two dispatches for a one-slice snapshot).
    struct CountingInvalidated {
        calls: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl crate::distrib::client::SliceFetcher for CountingInvalidated {
        async fn fetch(
            &self,
            _request: ravel_proto::queryfrag::v1::FetchRequest,
        ) -> Result<crate::distrib::client::SliceResponse, crate::distrib::client::DistribError>
        {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(crate::distrib::client::SliceResponse {
                scalar: Vec::new(),
                histogram: Vec::new(),
                partials: Vec::new(),
                accounting: ravel_types::accounting::QueryAccountingSnapshot::default(),
                stats: crate::fetcher::FetchStats::default(),
                series_returned: 0,
                samples_returned: 0,
                status: ravel_proto::queryfrag::v1::status::Code::SnapshotInvalidated,
                status_message: "vanished".to_string(),
                carried_abandoned_spend: false,
                timing: crate::distrib::client::SliceTiming::default(),
            })
        }
    }

    /// A slice fetcher double that records each dispatched request's
    /// `deadline_unix_ns` and answers with an empty slice.
    struct RecordingDeadline {
        deadlines: Arc<std::sync::Mutex<Vec<i64>>>,
    }

    #[async_trait::async_trait]
    impl crate::distrib::client::SliceFetcher for RecordingDeadline {
        async fn fetch(
            &self,
            request: ravel_proto::queryfrag::v1::FetchRequest,
        ) -> Result<crate::distrib::client::SliceResponse, crate::distrib::client::DistribError>
        {
            self.deadlines
                .lock()
                .expect("deadlines lock")
                .push(request.deadline_unix_ns);
            Ok(crate::distrib::client::SliceResponse {
                scalar: Vec::new(),
                histogram: Vec::new(),
                partials: Vec::new(),
                accounting: ravel_types::accounting::QueryAccountingSnapshot::default(),
                stats: crate::fetcher::FetchStats::default(),
                series_returned: 0,
                samples_returned: 0,
                status: ravel_proto::queryfrag::v1::status::Code::Ok,
                status_message: String::new(),
                carried_abandoned_spend: false,
                timing: crate::distrib::client::SliceTiming::default(),
            })
        }
    }

    /// The deadline every distributed slice carries, and so every fragment
    /// capability's expiry, is request entry plus the request's own deadline
    /// when that is below the engine's configured deadline, for both the
    /// instant and the range entry points.
    #[tokio::test]
    async fn distributed_slices_carry_the_request_deadline_not_the_engine_ceiling() {
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        publish_metric(
            &store,
            tenant_hash,
            1,
            "metric_a",
            BASE_NS - NS_PER_MIN,
            1.0,
        )
        .await;
        let deadlines = Arc::new(std::sync::Mutex::new(Vec::new()));
        let distributed = Arc::new(crate::distrib::Distributed::new(
            Arc::new(RecordingDeadline {
                deadlines: Arc::clone(&deadlines),
            }),
            crate::distrib::partition::DistribThresholds {
                min_store_bytes: 0,
                min_segments: 0,
                max_parallel_slices: 1,
            },
        ));
        let eng = engine_with_config(
            Arc::clone(&store),
            EngineConfig {
                deadline: Duration::from_secs(60),
                ..EngineConfig::default()
            },
        )
        .with_distributed(distributed);
        let request_deadline = Duration::from_secs(5);

        eng.instant_with_stats(
            tenant_hash,
            "metric_a",
            BASE_MS,
            &[],
            BASE_NS,
            request_deadline,
        )
        .await
        .expect("instant");
        eng.range_with_stats(
            tenant_hash,
            "metric_a",
            BASE_MS - 60_000,
            BASE_MS,
            15_000,
            &[],
            BASE_NS,
            request_deadline,
        )
        .await
        .expect("range");

        assert_eq!(
            *deadlines.lock().expect("deadlines lock"),
            vec![BASE_NS + 5 * NS_PER_SEC, BASE_NS + 5 * NS_PER_SEC],
            "one slice per query, each carrying entry plus the 5 s request deadline"
        );
    }

    /// Every 15 s from an hour before `BASE_NS` to `BASE_NS`: 241 points.
    fn quarter_minute_samples() -> Vec<Sample> {
        (0..=240)
            .map(|k| Sample {
                ts_ns: BASE_NS - 3_600 * NS_PER_SEC + k * 15 * NS_PER_SEC,
                value: k as f64,
            })
            .collect()
    }

    const EIGHT_OFFSETS: &str = "m + m offset 1s + m offset 2s + m offset 3s \
                                 + m offset 4s + m offset 5s + m offset 6s + m offset 7s";

    async fn eight_offsets_range(
        config: EngineConfig,
        budget: Arc<ravel_memory::MemoryBudget>,
    ) -> Result<(RangeValue, Annotations, QueryStats), QueryError> {
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        let hour_bucket = u32::try_from(BASE_NS / (3_600 * NS_PER_SEC)).expect("hour bucket");
        publish_metric_segment(
            &store,
            tenant_hash,
            1,
            "m",
            quarter_minute_samples(),
            hour_bucket,
            BASE_NS,
        )
        .await;
        let eng = engine_with_config(store, config).with_memory_budget(budget);
        eng.range_hist_with_stats_annotated(
            tenant_hash,
            EIGHT_OFFSETS,
            BASE_MS - 30 * 60_000,
            BASE_MS,
            15_000,
            &[],
            BASE_NS,
            Duration::from_secs(60),
        )
        .await
    }

    const LISTING_BUDGET: u64 = 256 * 1024;
    const LISTING_SEGMENTS: u64 = 40;
    const LISTING_SERIES: usize = 50;

    /// `count` ids, each `prefix` then a number zero-padded to 200 bytes, so
    /// one copy of fifty series (about 17 KB) outweighs one object's own fetch
    /// and catalog decode reservations.
    fn padded_ids(prefix: &str, count: usize) -> Vec<String> {
        (0..count).map(|i| format!("{prefix}{i:0>200}")).collect()
    }

    /// The `(id, labels)` pairs `publish_metric_segment_multi` writes for
    /// `ids` under metric `m`.
    fn padded_batch(ids: &[String]) -> Vec<(SeriesId, LabelSet)> {
        ids.iter()
            .map(|id| {
                let labels = LabelSet::new(vec![
                    Label {
                        name: METRIC_NAME_LABEL.to_string(),
                        value: "m".to_string(),
                    },
                    Label {
                        name: "id".to_string(),
                        value: id.clone(),
                    },
                ])
                .expect("valid labels");
                let series_id =
                    SeriesId::compute(&TenantId::new("acme"), "m", &labels).expect("series id");
                (series_id, labels)
            })
            .collect()
    }

    /// Lists `{__name__="m"}` over `LISTING_SEGMENTS` objects of
    /// `LISTING_SERIES` padded series each, one object fetched at a time,
    /// against a `LISTING_BUDGET` memory budget. `distinct` gives every object
    /// its own series; otherwise every object repeats the same fifty.
    async fn list_padded_series(
        distinct: bool,
    ) -> (
        Result<Vec<(SeriesId, LabelSet)>, QueryError>,
        Arc<ravel_memory::MemoryBudget>,
    ) {
        let objects = (1..=LISTING_SEGMENTS)
            .map(|seq| {
                let prefix = if distinct {
                    format!("{seq}-")
                } else {
                    String::new()
                };
                padded_ids(&prefix, LISTING_SERIES)
            })
            .collect();
        let (listed, budget, _) = list_objects(objects, &[name_matcher("m")]).await;
        (listed, budget)
    }

    /// Lists `matchers` over one object per entry of `objects`, each holding
    /// the series `id` label values it names under metric `m`, published in
    /// order and fetched one at a time against a `LISTING_BUDGET` memory
    /// budget. Also returns how many label sets the fetcher materialized.
    async fn list_objects(
        objects: Vec<Vec<String>>,
        matchers: &[LabelMatcher],
    ) -> (
        Result<Vec<(SeriesId, LabelSet)>, QueryError>,
        Arc<ravel_memory::MemoryBudget>,
        u64,
    ) {
        list_objects_within(objects, matchers, LISTING_BUDGET).await
    }

    /// [`list_objects`] against a `budget_bytes` memory budget.
    async fn list_objects_within(
        objects: Vec<Vec<String>>,
        matchers: &[LabelMatcher],
        budget_bytes: u64,
    ) -> (
        Result<Vec<(SeriesId, LabelSet)>, QueryError>,
        Arc<ravel_memory::MemoryBudget>,
        u64,
    ) {
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        publish_listing_objects(&store, tenant_hash, &objects).await;
        let budget = Arc::new(ravel_memory::MemoryBudget::new(budget_bytes));
        let eng = listing_engine(store, &budget);
        let listed = eng
            .resolve_series(
                tenant_hash,
                matchers,
                TimeRange {
                    start_ns: BASE_NS - 60 * NS_PER_MIN,
                    end_ns: BASE_NS,
                },
                &[],
                BASE_NS,
                Duration::from_secs(60),
            )
            .await
            .map(|(series, _)| series);
        (listed, budget, eng.fetcher.label_sets_materialized())
    }

    /// An engine that fetches one object at a time against `budget`.
    fn listing_engine(
        store: Arc<MemoryStore>,
        budget: &Arc<ravel_memory::MemoryBudget>,
    ) -> QueryEngine {
        engine_with_config(
            store,
            EngineConfig {
                promql_fetch_fanout: Some(1),
                deadline: Duration::from_secs(60),
                ..EngineConfig::default()
            },
        )
        .with_memory_budget(Arc::clone(budget))
    }

    /// Publishes one metrics object per entry of `objects`, holding the series
    /// whose `id` label values it names under metric `m`, in order.
    async fn publish_listing_objects(
        store: &Arc<MemoryStore>,
        tenant_hash: TenantHash,
        objects: &[Vec<String>],
    ) {
        let hour_bucket = u32::try_from(BASE_NS / (3_600 * NS_PER_SEC)).expect("hour bucket");
        for (seq, ids) in (1u64..).zip(objects) {
            let series = ids
                .iter()
                .map(|id| {
                    (
                        id.as_str(),
                        vec![Sample {
                            ts_ns: BASE_NS - NS_PER_MIN,
                            value: 1.0,
                        }],
                    )
                })
                .collect();
            publish_metric_segment_multi(
                store,
                tenant_hash,
                seq,
                "m",
                series,
                hour_bucket,
                BASE_NS,
            )
            .await;
        }
    }

    /// Issue #3434: a series listing holds one copy of each series however
    /// many objects carry it. Forty objects repeat the same fifty series: one
    /// copy (about 17 KB) plus one object's own fetch fits the 256 KiB budget,
    /// and forty copies (about 690 KB) would not, so charging every object's
    /// entries instead of the series the fold added refuses this listing.
    #[tokio::test]
    async fn a_series_listing_holds_one_copy_of_each_series_across_objects() {
        let (listed, budget) = list_padded_series(false).await;
        let series = listed.expect("one copy of fifty series fits the budget");
        assert_eq!(series.len(), LISTING_SERIES);
        assert_eq!(budget.accounted_refusals(), 0);
        assert_eq!(
            budget.reserved(),
            0,
            "the listing releases its charge once answered"
        );
    }

    /// Issue #3434: a listing whose retained series outgrow the memory budget
    /// is refused against the budget's own limit, not the host-memory gate,
    /// and holds the series it retained up to the refusal. Forty objects of
    /// fifty distinct series each retain about 690 KB against a 256 KiB
    /// budget, while one object's own fetch and decode reserve far less than
    /// half of it. Without the fold's charge this listing answers all 2,000:
    /// nothing else holds a reservation once an object's fetch returns.
    #[tokio::test]
    async fn a_series_listing_that_outgrows_the_budget_is_refused_against_it() {
        let (listed, budget) = list_padded_series(true).await;
        let err = listed.expect_err("2,000 retained series outgrow a 256 KiB budget");
        match err {
            QueryError::Fetch(FetchError::FetchMemoryExhausted {
                reserved,
                limit,
                cause,
                ..
            }) => {
                assert_eq!(cause, ravel_memory::ExhaustionCause::Accounted);
                assert_eq!(limit, LISTING_BUDGET);
                assert!(
                    reserved > LISTING_BUDGET / 2,
                    "the retained series were held at the refusal: {reserved}"
                );
            }
            other => panic!("expected a budget refusal, got {other:?}"),
        }
        assert_eq!(
            budget.reserved(),
            0,
            "a refused listing releases what it held"
        );
    }

    /// Reads `max_over_time(m[1h])` at `BASE_NS` over `LISTING_SEGMENTS`
    /// objects of `LISTING_SERIES` padded series each, one object fetched at
    /// a time against a `LISTING_BUDGET` memory budget. Object `seq` writes
    /// one sample per series at `BASE_NS - seq` seconds. `distinct` gives
    /// every object its own series; otherwise every object repeats the same
    /// fifty, at its own timestamp.
    async fn read_padded_samples(
        distinct: bool,
    ) -> (
        Result<Vec<SeriesData>, QueryError>,
        Arc<ravel_memory::MemoryBudget>,
    ) {
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        let hour_bucket = u32::try_from(BASE_NS / (3_600 * NS_PER_SEC)).expect("hour bucket");
        for seq in 1..=LISTING_SEGMENTS {
            let prefix = if distinct {
                format!("{seq}-")
            } else {
                String::new()
            };
            let ids = padded_ids(&prefix, LISTING_SERIES);
            let ts_ns = BASE_NS - i64::try_from(seq).expect("seq") * NS_PER_SEC;
            let series = ids
                .iter()
                .map(|id| {
                    (
                        id.as_str(),
                        vec![Sample {
                            ts_ns,
                            value: seq as f64,
                        }],
                    )
                })
                .collect();
            publish_metric_segment_multi(
                &store,
                tenant_hash,
                seq,
                "m",
                series,
                hour_bucket,
                BASE_NS,
            )
            .await;
        }
        let budget = Arc::new(ravel_memory::MemoryBudget::new(LISTING_BUDGET));
        let eng = listing_engine(store, &budget);
        let plans = plan_selectors("max_over_time(m[1h])", BASE_MS, BASE_MS).expect("plans");
        let read = eng
            .prefetch(
                tenant_hash,
                &plans,
                &EvalWindow::Instant { t_ns: BASE_NS },
                &[],
                BASE_NS,
                far_deadline(),
            )
            .await
            .map(|(source, _)| source.series);
        (read, budget)
    }

    /// Issue #3747: a sample read holds one copy of each series however many
    /// objects carry it. Forty objects repeat the same fifty padded series,
    /// one sample each: the merged result (one copy of the labels, about
    /// 17 KB, plus 2,000 samples) fits the 256 KiB budget, and one copy of
    /// the labels per object (about 690 KB) would not, so holding or
    /// charging each object's runs until the last one arrives refuses it.
    #[tokio::test]
    async fn a_sample_read_holds_one_copy_of_each_series_across_objects() {
        let (read, budget) = read_padded_samples(false).await;
        let series = read.expect("one copy of fifty series fits the budget");
        assert_eq!(series.len(), LISTING_SERIES);
        for s in &series {
            assert_eq!(
                s.samples.len(),
                LISTING_SEGMENTS as usize,
                "every object's sample is kept"
            );
        }
        assert_eq!(budget.accounted_refusals(), 0);
        assert_eq!(budget.gate_refusals(), 0);
        assert_eq!(
            budget.reserved(),
            0,
            "the read releases its charge once handed off"
        );
    }

    /// Issue #3747: a sample read whose merged result outgrows the memory
    /// budget is refused against the budget's own limit, not the host-memory
    /// gate. Forty objects of fifty distinct padded series each retain about
    /// 690 KB against a 256 KiB budget; before the fold was charged, nothing
    /// held a reservation once an object's fetch returned and this read
    /// answered all 2,000 series.
    #[tokio::test]
    async fn a_sample_read_that_outgrows_the_budget_is_refused_against_it() {
        let (read, budget) = read_padded_samples(true).await;
        let err = read.expect_err("2,000 retained series outgrow a 256 KiB budget");
        match err {
            QueryError::Fetch(FetchError::FetchMemoryExhausted {
                reserved,
                limit,
                cause,
                ..
            }) => {
                assert_eq!(cause, ravel_memory::ExhaustionCause::Accounted);
                assert_eq!(limit, LISTING_BUDGET);
                assert!(
                    reserved > LISTING_BUDGET / 2,
                    "the retained series were held at the refusal: {reserved}"
                );
            }
            other => panic!("expected a budget refusal, got {other:?}"),
        }
        assert!(budget.accounted_refusals() > 0);
        assert_eq!(budget.gate_refusals(), 0, "no host-floor refusal");
        assert_eq!(budget.reserved(), 0, "a refused read releases what it held");
    }

    /// Issue #3481: once every series an object holds has been seen, the
    /// listing skips that object's catalog. Forty objects repeat the same
    /// fifty series and only the first one's labels are materialized; a
    /// listing that decodes every object materializes 2,000.
    #[tokio::test]
    async fn a_series_listing_skips_an_object_whose_series_it_has_seen() {
        let objects = vec![padded_ids("", LISTING_SERIES); LISTING_SEGMENTS as usize];
        let (listed, _, materialized) = list_objects(objects, &[name_matcher("m")]).await;
        assert_eq!(listed.expect("listing answers").len(), LISTING_SERIES);
        assert_eq!(materialized, LISTING_SERIES as u64);
    }

    /// Issue #3481: an object holding one series not yet seen is decoded,
    /// whatever else it holds. The second object repeats the first and is
    /// skipped; the third adds one series and is decoded, so the listing
    /// answers fifty-one series from 50 + 51 materialized label sets. Skipping
    /// an object because some of its series were seen would drop the new one.
    #[tokio::test]
    async fn a_series_listing_decodes_an_object_holding_one_unseen_series() {
        let base = padded_ids("", LISTING_SERIES);
        let mut grown = base.clone();
        grown.push("new".to_string());
        let (listed, _, materialized) =
            list_objects(vec![base.clone(), base, grown], &[name_matcher("m")]).await;
        let series = listed.expect("listing answers");
        assert_eq!(series.len(), LISTING_SERIES + 1);
        assert!(
            series
                .iter()
                .any(|(_, labels)| labels.get("id") == Some("new")),
            "the unseen series is listed"
        );
        assert_eq!(materialized, 2 * LISTING_SERIES as u64 + 1);
    }

    /// Issue #3481: the seen set holds the series a matcher rejected too, so
    /// an object of series that do not all match is still skipped once seen.
    /// Half of each object's fifty ids end in 0 to 4 and match; the regex
    /// matcher materializes all fifty of a decoded object, so the listing
    /// materializes fifty. Keying the skip on the matched series alone never
    /// skips these objects and materializes 2,000.
    #[tokio::test]
    async fn a_series_listing_skips_an_object_whose_unmatched_series_it_has_seen() {
        let objects = vec![padded_ids("", LISTING_SERIES); LISTING_SEGMENTS as usize];
        let matchers = [
            name_matcher("m"),
            LabelMatcher::regex("id", ".*[0-4]").expect("valid regex"),
        ];
        let (listed, _, materialized) = list_objects(objects, &matchers).await;
        assert_eq!(listed.expect("listing answers").len(), LISTING_SERIES / 2);
        assert_eq!(materialized, LISTING_SERIES as u64);
    }

    /// The seen set's charge: each id is reserved once, at `SEEN_SERIES_LEN`,
    /// however many objects carry it, and released with the fold.
    #[test]
    fn a_series_fold_charges_each_seen_id_once() {
        let ids: Vec<SeriesId> = padded_batch(&padded_ids("", LISTING_SERIES))
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        let budget = Arc::new(ravel_memory::MemoryBudget::new(LISTING_BUDGET));
        let mut fold = SeriesFold::new(Arc::clone(&budget), usize::MAX);
        for _ in 0..8 {
            fold.mark_seen(ids.clone());
        }
        let one_copy = LISTING_SERIES as u64 * SEEN_SERIES_LEN;
        assert_eq!(fold.charged(), one_copy);
        assert_eq!(budget.reserved(), one_copy);
        assert_eq!(
            fold.seen().read().expect("unpoisoned").len(),
            LISTING_SERIES
        );
        drop(fold);
        assert_eq!(budget.reserved(), 0);
    }

    /// The seen set ends the skip, not the listing, once it would take the
    /// budget past half its limit: the set is emptied, its charge released,
    /// and no later id is recorded, even one that would fit. The fold still
    /// absorbs series. Twenty-five ids (800 bytes) fit under a 1,599-byte
    /// half; fifty do not.
    #[test]
    fn a_series_fold_drops_its_seen_set_past_half_the_budget() {
        let batch = padded_batch(&padded_ids("", LISTING_SERIES));
        let ids: Vec<SeriesId> = batch.iter().map(|(id, _)| *id).collect();
        let half_of_ids = LISTING_SERIES as u64 / 2 * SEEN_SERIES_LEN;
        let budget = Arc::new(ravel_memory::MemoryBudget::new(
            2 * LISTING_SERIES as u64 * SEEN_SERIES_LEN - 2,
        ));
        let mut fold = SeriesFold::new(Arc::clone(&budget), usize::MAX);
        fold.mark_seen(ids[..LISTING_SERIES / 2].to_vec());
        assert_eq!(budget.reserved(), half_of_ids, "half the ids fit");
        fold.mark_seen(ids[LISTING_SERIES / 2..].to_vec());
        assert!(fold.seen().read().expect("unpoisoned").is_empty());
        assert_eq!(fold.charged(), 0);
        assert_eq!(budget.reserved(), 0);
        fold.mark_seen(ids[..1].to_vec());
        assert!(
            fold.seen().read().expect("unpoisoned").is_empty(),
            "no id is recorded once the set is dropped"
        );
        assert_eq!(budget.reserved(), 0);
        fold.absorb(batch[..1].to_vec())
            .expect("the fold still holds series");
        assert_eq!(fold.into_series().len(), 1);
    }

    /// A budget another holder already fills past half drops the seen set the
    /// same way, though the set's own 800 bytes are far under half: the
    /// half is of the whole budget, not of this set. The refused charge
    /// counts no refusal, since nothing failed.
    #[test]
    fn a_series_fold_drops_its_seen_set_when_the_budget_is_half_held() {
        let ids: Vec<SeriesId> = padded_batch(&padded_ids("", LISTING_SERIES))
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        let limit = 4 * LISTING_SERIES as u64 * SEEN_SERIES_LEN;
        let budget = Arc::new(ravel_memory::MemoryBudget::new(limit));
        let other = budget.reserve(limit / 2).expect("another holder");
        let mut fold = SeriesFold::new(Arc::clone(&budget), usize::MAX);
        fold.mark_seen(ids[..LISTING_SERIES / 2].to_vec());
        assert!(fold.seen().read().expect("unpoisoned").is_empty());
        assert_eq!(fold.charged(), 0);
        assert_eq!(budget.reserved(), limit / 2);
        assert_eq!(budget.accounted_refusals(), 0);
        assert_eq!(budget.gate_refusals(), 0);
        drop(other);
        fold.mark_seen(ids[..1].to_vec());
        assert!(
            fold.seen().read().expect("unpoisoned").is_empty(),
            "no id is recorded once the set is dropped"
        );
        assert_eq!(budget.reserved(), 0);
    }

    /// Two listings' seen sets share one half of the budget, not one half
    /// each: the second set's 1,600 bytes would take the 6,398-byte budget's
    /// 1,600 already held to 3,200, past its 3,199-byte half, so it is
    /// dropped while the first keeps its set.
    #[test]
    fn two_series_folds_share_half_the_budget() {
        let first_ids: Vec<SeriesId> = padded_batch(&padded_ids("a-", LISTING_SERIES))
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        let second_ids: Vec<SeriesId> = padded_batch(&padded_ids("b-", LISTING_SERIES))
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        let one_set = LISTING_SERIES as u64 * SEEN_SERIES_LEN;
        let budget = Arc::new(ravel_memory::MemoryBudget::new(4 * one_set - 2));
        let mut first = SeriesFold::new(Arc::clone(&budget), usize::MAX);
        let mut second = SeriesFold::new(Arc::clone(&budget), usize::MAX);
        first.mark_seen(first_ids);
        second.mark_seen(second_ids);
        assert_eq!(first.charged(), one_set);
        assert_eq!(
            first.seen().read().expect("unpoisoned").len(),
            LISTING_SERIES
        );
        assert_eq!(second.charged(), 0);
        assert!(second.seen().read().expect("unpoisoned").is_empty());
        assert_eq!(budget.reserved(), one_set);
        assert_eq!(budget.accounted_refusals(), 0);
    }

    /// A series fetch releases its seen set when it returns, so the charge
    /// is not held while federated series join the fold: the fold then
    /// holds the matched series' charge alone.
    #[tokio::test]
    async fn a_series_fetch_releases_its_seen_set_when_it_returns() {
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        let objects: Vec<Vec<String>> = (1..=4)
            .map(|seq| padded_ids(&format!("{seq}-"), LISTING_SERIES))
            .collect();
        let wanted = objects[0][0].clone();
        publish_listing_objects(&store, tenant_hash, &objects).await;
        let budget = Arc::new(ravel_memory::MemoryBudget::new(LISTING_BUDGET));
        let eng = listing_engine(Arc::clone(&store), &budget);
        let backend: Arc<dyn ObjectStoreBackend> = store;
        let catalog = Catalog::new(backend, CatalogConfig::default()).expect("catalog");
        let (snapshot, _origins, _generations) = catalog
            .resolve_pruned_with_generations(
                &tenant_hash,
                Signal::Metrics,
                TimeRange {
                    start_ns: BASE_NS - 60 * NS_PER_MIN,
                    end_ns: BASE_NS,
                },
                &[],
                BASE_NS,
                None,
                &QueryAccounting::new(),
            )
            .await
            .expect("resolve");
        assert_eq!(snapshot.segments.len(), objects.len());
        let matchers = [
            name_matcher("m"),
            LabelMatcher {
                name: "id".to_string(),
                op: MatchOp::Eq,
                value: wanted,
            },
        ];
        let fold = eng
            .fetch_all_series(
                tenant_hash,
                &snapshot,
                &matchers,
                &PhaseAccounting::new(),
                ByteLimit::Unlimited,
                RequestBudget::from(eng.config.max_s3_requests),
            )
            .await
            .expect("the listing answers");
        assert!(fold.seen().read().expect("unpoisoned").is_empty());
        assert_eq!(fold.by_id.len(), 1);
        let matched: u64 = fold.by_id.values().map(retained_series_len).sum();
        assert_eq!(fold.charged(), matched);
        assert_eq!(budget.reserved(), matched);
    }

    /// Issue #3481: a selective listing over a tenant whose distinct series
    /// outgrow the budget's room for their ids still answers. One hundred
    /// objects of fifty distinct series each hold 5,000 ids, 160,000 bytes of
    /// seen set against a 128 KiB budget, while the one matched series and
    /// one object's own fetch fit. A seen set charged without the half-limit
    /// drop starves the later fetches, and the listing fails with
    /// `FetchMemoryExhausted`.
    #[tokio::test]
    async fn a_selective_listing_answers_when_its_seen_set_outgrows_the_budget() {
        let objects: Vec<Vec<String>> = (1..=100)
            .map(|seq| padded_ids(&format!("{seq}-"), LISTING_SERIES))
            .collect();
        let wanted = objects[0][0].clone();
        let matchers = [
            name_matcher("m"),
            LabelMatcher {
                name: "id".to_string(),
                op: MatchOp::Eq,
                value: wanted.clone(),
            },
        ];
        let (listed, budget, _) = list_objects_within(objects, &matchers, 128 * 1024).await;
        let series = listed.expect("the matched series fits the budget");
        assert_eq!(series.len(), 1);
        assert_eq!(series[0].1.get("id"), Some(wanted.as_str()));
        assert_eq!(budget.accounted_refusals(), 0);
        assert_eq!(budget.gate_refusals(), 0);
        assert_eq!(budget.reserved(), 0);
    }

    /// The fold's exact charge: the same fifty series absorbed eight times
    /// hold fifty and reserve `retained_series_len` summed over fifty, not
    /// eight times that, and consuming the fold releases the charge.
    #[test]
    fn a_series_fold_charges_each_series_once() {
        let batch = padded_batch(&padded_ids("", LISTING_SERIES));
        let one_copy: u64 = batch
            .iter()
            .map(|(_, labels)| retained_series_len(labels))
            .sum();
        let budget = Arc::new(ravel_memory::MemoryBudget::new(LISTING_BUDGET));
        let mut fold = SeriesFold::new(Arc::clone(&budget), usize::MAX);
        for _ in 0..8 {
            fold.absorb(batch.clone()).expect("one copy fits");
        }
        assert_eq!(fold.charged(), one_copy);
        assert_eq!(budget.reserved(), one_copy);
        assert_eq!(fold.into_series().len(), LISTING_SERIES);
        assert_eq!(budget.reserved(), 0);
    }

    /// The fold refuses a series past `max_series` with `TooManySeries`, and a
    /// batch one byte over its budget with the fetch layer's budget refusal,
    /// reserving nothing in either case.
    #[test]
    fn a_series_fold_refuses_past_max_series_and_past_its_budget() {
        let batch = padded_batch(&padded_ids("", LISTING_SERIES));
        let one_copy: u64 = batch
            .iter()
            .map(|(_, labels)| retained_series_len(labels))
            .sum();

        let budget = Arc::new(ravel_memory::MemoryBudget::new(LISTING_BUDGET));
        let mut fold = SeriesFold::new(Arc::clone(&budget), LISTING_SERIES - 1);
        let err = fold
            .absorb(batch.clone())
            .expect_err("fifty series pass a cap of 49");
        assert!(
            matches!(err, QueryError::TooManySeries { count: 50, max: 49 }),
            "{err:?}"
        );
        assert_eq!(budget.reserved(), 0);

        let budget = Arc::new(ravel_memory::MemoryBudget::new(one_copy - 1));
        let mut fold = SeriesFold::new(Arc::clone(&budget), usize::MAX);
        let err = fold.absorb(batch).expect_err("one byte short of one copy");
        assert!(
            matches!(
                err,
                QueryError::Fetch(FetchError::FetchMemoryExhausted { requested, .. })
                    if requested == one_copy
            ),
            "{err:?}"
        );
        assert_eq!(budget.reserved(), 0);
    }

    /// Issue #3105: a range query's selector-cache entries are charged to the
    /// engine's memory budget. Eight keys of about 2.5 KB each against a
    /// 17715-byte budget, which also holds the fetch's sample fold and its
    /// result Vec, [`eight_offsets_fold_charge`] bytes (6505 where hashbrown's
    /// group width is 16, 6489 where it is 8; a series with one run keeps no
    /// merge headroom, issue #4530), held through evaluation, since the
    /// merged series the evaluator reads are the fold's (issue #4118). While
    /// the fold absorbs, the segment
    /// fetch also holds 4487 bytes (the open GET, the decoded catalog and the
    /// decoded batch), released before evaluation. With it the first four
    /// are cached, the other four are read at every step, the response
    /// carries one
    /// info naming them, the answer is the unconstrained one, and the budget
    /// is back to zero afterwards. The four fallbacks are not refusals the
    /// budget counts: the query succeeded, so
    /// `ravel_memory_budget_refusals_total` and
    /// `ravel_memory_gate_refusals_total` must not move.
    #[tokio::test]
    async fn a_range_query_over_its_memory_budget_reads_per_step_and_says_so() {
        let budget = Arc::new(ravel_memory::MemoryBudget::new(17715));
        let (value, annotations, _) =
            eight_offsets_range(EngineConfig::default(), Arc::clone(&budget))
                .await
                .expect("a selector the budget refuses does not fail the query");
        assert_eq!(
            budget.reserved(),
            0,
            "every entry is released with the query"
        );
        assert_eq!(
            budget.accounted_refusals(),
            0,
            "a selector-cache fallback is not a counted refusal"
        );
        assert_eq!(budget.gate_refusals(), 0);
        assert!(annotations.warnings().is_empty());
        assert_eq!(annotations.infos().len(), 1, "{:?}", annotations.infos());
        assert_eq!(
            annotations.infos()[0],
            eight_offsets_refusal_info(sample_fold::GROUP_WIDTH)
        );

        let unconstrained = Arc::new(ravel_memory::MemoryBudget::unlimited());
        let (reference, reference_annotations, _) =
            eight_offsets_range(EngineConfig::default(), unconstrained)
                .await
                .expect("query evaluates");
        assert!(reference_annotations.infos().is_empty());
        let RangeValue::Matrix(ref matrix) = reference else {
            panic!("expected a matrix");
        };
        assert_eq!(matrix.len(), 1);
        assert_eq!(format!("{value:?}"), format!("{reference:?}"));
    }

    /// The bytes the budget holds for the sample fold of
    /// [`eight_offsets_range`]'s one series once its result is built, where
    /// hashbrown's group width is `group_width` (the fold's
    /// `sample_fold::GROUP_WIDTH`): the 241-sample level of 24-byte held
    /// samples, a spine of 4 levels, the `by_series` table of 4 64-byte slots
    /// and the `prefix_ids` table of 4 32-byte slots (each plus a control byte
    /// per bucket and the group width), a prefix Vec of 4 24-byte prefixes,
    /// the label `__name__="m"` (48 bytes plus 9 of strings), and the result
    /// Vec of one 48-byte `SeriesData`.
    fn eight_offsets_fold_charge(group_width: u64) -> u64 {
        let tables = (4 * 64 + 4 + group_width) + (4 * 32 + 4 + group_width);
        241 * 24 + 4 * 24 + tables + 4 * 24 + (48 + 9) + 48
    }

    /// The info [`a_range_query_over_its_memory_budget_reads_per_step_and_says_so`]
    /// expects. The first refusal is the fifth key, against the fold and the
    /// four cached entries: `m` reads 141 points and each offset key 140, one
    /// 16-byte `Sample` less, so the fold's charge plus 2505 + 3 * 2489 bytes
    /// are held.
    fn eight_offsets_refusal_info(group_width: u64) -> String {
        let reserved = eight_offsets_fold_charge(group_width) + 2505 + 3 * 2489;
        format!(
            "4 selector(s) read at every step instead of once per query: \
             4 refused by the query memory budget (first refusal: memory exhausted: \
             requested 2489 bytes, {reserved} of 17715 byte limit already reserved)"
        )
    }

    /// The selector-cache test's expected figures at both of hashbrown's
    /// group widths: the fold's charge differs by the two tables' group
    /// bytes, and at either width the fourth key fits in the 17715-byte
    /// budget and the fifth does not, so four keys are cached and four read
    /// at every step on every architecture.
    #[test]
    fn the_selector_cache_test_expects_each_group_width_s_figures() {
        assert_eq!(eight_offsets_fold_charge(16), 6505);
        assert_eq!(eight_offsets_fold_charge(8), 6489);
        for (width, reserved) in [(16, 16477), (8, 16461)] {
            let info = eight_offsets_refusal_info(width);
            assert!(
                info.ends_with(&format!("{reserved} of 17715 byte limit already reserved)")),
                "{info}"
            );
            assert!(reserved <= 17715, "the fourth key fits");
            assert!(reserved + 2489 > 17715, "the fifth key is refused");
        }
    }

    /// Issue #3105: the engine caps a range query's selector cache at two float
    /// copies of its `max_samples` pool. With `max_samples` at the pool's own
    /// 241 points the cap is 7712 bytes: three of the eight 2.5 KB keys fit
    /// and five are read at every step, refused by the cap, not the budget.
    #[tokio::test]
    async fn a_range_query_over_its_selector_cache_cap_reads_per_step_and_says_so() {
        let config = EngineConfig {
            max_samples: 241,
            ..EngineConfig::default()
        };
        let cap = ravel_promql::selector_cache_cap_for_pool(241);
        assert_eq!(cap, 7712);
        let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
        let (value, annotations, _) = eight_offsets_range(config, Arc::clone(&budget))
            .await
            .expect("a selector over the cap does not fail the query");
        assert_eq!(budget.reserved(), 0);
        assert_eq!(annotations.infos().len(), 1, "{:?}", annotations.infos());
        assert_eq!(
            annotations.infos()[0],
            "5 selector(s) read at every step instead of once per query: \
             5 over the per-query selector cache cap of 7712 bytes"
        );
        let (reference, _, _) = eight_offsets_range(
            EngineConfig::default(),
            Arc::new(ravel_memory::MemoryBudget::unlimited()),
        )
        .await
        .expect("query evaluates");
        assert_eq!(format!("{value:?}"), format!("{reference:?}"));
    }

    /// Issue #2385: every federated Resolve request carries the query's own
    /// deadline, entry plus the request deadline, on the instant, range, and
    /// series-discovery paths, so a remote cluster stops reading for the query
    /// when the query stops.
    ///
    /// Mutation proof: putting `deadline_unix_ns: 0` back on the Resolve request
    /// in `Federation::fetch` records three zeros.
    #[tokio::test]
    async fn federated_requests_carry_the_request_deadline() {
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        publish_metric(
            &store,
            tenant_hash,
            1,
            "metric_a",
            BASE_NS - NS_PER_MIN,
            1.0,
        )
        .await;
        let deadlines = Arc::new(std::sync::Mutex::new(Vec::new()));
        let federation = Arc::new(crate::distrib::Federation::new(vec![
            crate::distrib::RemoteCluster {
                name: "eu-west".to_string(),
                fetcher: Arc::new(RecordingDeadline {
                    deadlines: Arc::clone(&deadlines),
                }),
                tenant: None,
                skip_unavailable: false,
                soft_timeout: Duration::from_secs(60),
            },
        ]));
        let eng = engine_with_config(
            Arc::clone(&store),
            EngineConfig {
                deadline: Duration::from_secs(60),
                ..EngineConfig::default()
            },
        )
        .with_federation(federation);
        let request_deadline = Duration::from_secs(5);

        eng.instant_with_stats(
            tenant_hash,
            "metric_a",
            BASE_MS,
            &[],
            BASE_NS,
            request_deadline,
        )
        .await
        .expect("instant");
        eng.range_with_stats(
            tenant_hash,
            "metric_a",
            BASE_MS - 60_000,
            BASE_MS,
            15_000,
            &[],
            BASE_NS,
            request_deadline,
        )
        .await
        .expect("range");
        let _discovered = eng
            .resolve_series(
                tenant_hash,
                &[name_matcher("metric_a")],
                TimeRange {
                    start_ns: BASE_NS - 60 * NS_PER_MIN,
                    end_ns: BASE_NS,
                },
                &[],
                BASE_NS,
                request_deadline,
            )
            .await
            .expect("series");

        assert_eq!(
            *deadlines.lock().expect("deadlines lock"),
            vec![BASE_NS + 5 * NS_PER_SEC; 3],
            "one Resolve request per query, each carrying entry plus the 5 s request deadline"
        );
    }

    /// A slice fetcher double whose every slice ended `TIMEOUT`: a worker or a
    /// remote cluster stopped it at the query's deadline after spending
    /// `spend_bytes`.
    struct StoppedAtDeadline {
        spend_bytes: u64,
    }

    #[async_trait::async_trait]
    impl crate::distrib::client::SliceFetcher for StoppedAtDeadline {
        async fn fetch(
            &self,
            _request: ravel_proto::queryfrag::v1::FetchRequest,
        ) -> Result<crate::distrib::client::SliceResponse, crate::distrib::client::DistribError>
        {
            let spent = QueryAccounting::new();
            spent.record_s3_request(ravel_types::accounting::AccountedOp::Get);
            spent.add_s3_bytes(ravel_types::accounting::AccountedOp::Get, self.spend_bytes);
            Ok(crate::distrib::client::SliceResponse {
                scalar: Vec::new(),
                histogram: Vec::new(),
                partials: Vec::new(),
                accounting: spent.snapshot(),
                stats: crate::fetcher::FetchStats::default(),
                series_returned: 0,
                samples_returned: 0,
                status: ravel_proto::queryfrag::v1::status::Code::Timeout,
                status_message: "stopped at the deadline".to_string(),
                carried_abandoned_spend: false,
                timing: crate::distrib::client::SliceTiming::default(),
            })
        }
    }

    /// Issue #2385: a slice stopped at the query's deadline fails the query
    /// with `DeadlineExceeded` carrying the request's own deadline, the error
    /// the engine's own timer raises, on the distributed instant path. On the
    /// federated discovery path the same `TIMEOUT` arrives while this
    /// coordinator's own deadline is 5 s away, so it is the remote's clock
    /// running ahead: under `skip_unavailable` discovery answers from the
    /// local cluster and reports the remote skipped.
    ///
    /// Mutation proof: deleting the `Timeout` arm from `Distributed::fetch`
    /// (`distrib/mod.rs`) fails the instant query with `Distrib`; making a
    /// remote `TIMEOUT` in `Federation::fetch` terminal whatever this
    /// coordinator's deadline says fails discovery with `DeadlineExceeded`.
    #[tokio::test]
    async fn a_stopped_slice_ends_the_query_and_an_early_remote_timeout_is_skipped() {
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        publish_metric(
            &store,
            tenant_hash,
            1,
            "metric_a",
            BASE_NS - NS_PER_MIN,
            1.0,
        )
        .await;
        let request_deadline = Duration::from_secs(5);

        let distributed = Arc::new(crate::distrib::Distributed::new(
            Arc::new(StoppedAtDeadline { spend_bytes: 4_096 }),
            crate::distrib::partition::DistribThresholds {
                min_store_bytes: 0,
                min_segments: 0,
                max_parallel_slices: 1,
            },
        ));
        let eng = engine_with_config(Arc::clone(&store), EngineConfig::default())
            .with_distributed(distributed);
        let err = eng
            .instant_with_stats(
                tenant_hash,
                "metric_a",
                BASE_MS,
                &[],
                BASE_NS,
                request_deadline,
            )
            .await
            .expect_err("a slice stopped at the deadline fails the query");
        assert!(
            matches!(err, QueryError::DeadlineExceeded { deadline } if deadline == request_deadline),
            "distributed: {err:?}"
        );

        let federation = Arc::new(crate::distrib::Federation::new(vec![
            crate::distrib::RemoteCluster {
                name: "eu-west".to_string(),
                fetcher: Arc::new(StoppedAtDeadline { spend_bytes: 4_096 }),
                tenant: None,
                skip_unavailable: true,
                soft_timeout: Duration::from_secs(60),
            },
        ]));
        let eng = engine_with_config(Arc::clone(&store), EngineConfig::default())
            .with_federation(federation);
        let outcome = eng
            .resolve_series(
                tenant_hash,
                &[name_matcher("metric_a")],
                TimeRange {
                    start_ns: BASE_NS - 60 * NS_PER_MIN,
                    end_ns: BASE_NS,
                },
                &[],
                BASE_NS,
                request_deadline,
            )
            .await;
        let (series, coverage) = outcome.unwrap_or_else(|err| {
            panic!("a remote TIMEOUT before this coordinator's deadline is skipped: {err:?}")
        });
        assert_eq!(series.len(), 1, "the local cluster's one series");
        assert_eq!(
            coverage,
            Coverage::Partial {
                skipped: vec![
                    "remote cluster eu-west unavailable; results are partial".to_string()
                ]
            }
        );
    }

    /// ADR-0071 failure semantics: a slice reporting `SNAPSHOT_INVALIDATED`
    /// makes the coordinator re-resolve and re-dispatch the *whole* query
    /// exactly once, then give up with `SnapshotInvalidated` -- it does not
    /// retry per slice or loop. The dispatch counter proves "exactly once":
    /// one segment resolves to one slice, so two dispatches total means the
    /// initial attempt plus a single re-resolve.
    #[tokio::test]
    async fn distributed_snapshot_invalidation_reresolves_once() {
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        publish_metric(
            &store,
            tenant_hash,
            1,
            "metric_a",
            BASE_NS - NS_PER_MIN,
            1.0,
        )
        .await;

        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let distributed = Arc::new(crate::distrib::Distributed::new(
            Arc::new(CountingInvalidated {
                calls: Arc::clone(&calls),
            }),
            // Thresholds of 0 force the cost gate on for even this one-segment
            // snapshot, so the seam takes the distributed path.
            crate::distrib::partition::DistribThresholds {
                min_store_bytes: 0,
                min_segments: 0,
                max_parallel_slices: 1,
            },
        ));
        let eng = engine(Arc::clone(&store)).with_distributed(distributed);

        let plans = vec![window_plan("metric_a")];
        let eval_window = EvalWindow::Instant { t_ns: BASE_NS };
        let err = match eng
            .prefetch(
                tenant_hash,
                &plans,
                &eval_window,
                &[],
                BASE_NS,
                far_deadline(),
            )
            .await
        {
            Ok(_) => panic!("an always-invalidated worker must fail the query"),
            Err(e) => e,
        };
        assert!(
            matches!(err, QueryError::SnapshotInvalidated),
            "expected SnapshotInvalidated after the single retry, got {err:?}"
        );
        assert_eq!(
            calls.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "one slice dispatched on the initial attempt and once more after \
             exactly one re-resolve"
        );
    }

    /// A worker that answers every slice with one fixed status and no data.
    struct FixedStatus(ravel_proto::queryfrag::v1::status::Code);

    #[async_trait::async_trait]
    impl crate::distrib::client::SliceFetcher for FixedStatus {
        async fn fetch(
            &self,
            _request: ravel_proto::queryfrag::v1::FetchRequest,
        ) -> Result<crate::distrib::client::SliceResponse, crate::distrib::client::DistribError>
        {
            Ok(crate::distrib::client::SliceResponse {
                scalar: Vec::new(),
                histogram: Vec::new(),
                partials: Vec::new(),
                accounting: ravel_types::accounting::QueryAccountingSnapshot::default(),
                stats: crate::fetcher::FetchStats::default(),
                series_returned: 0,
                samples_returned: 0,
                status: self.0,
                status_message: String::new(),
                carried_abandoned_spend: false,
                timing: crate::distrib::client::SliceTiming::default(),
            })
        }
    }

    /// A distributed fetch the workers served fetches each segment once, which
    /// the estimate covers. One a worker answered `Unsupported` folds that
    /// worker's spend and then fetches the same segments again locally, which
    /// the estimate counts once, so only the fallback says it excludes spend.
    ///
    /// FLIP: leaving `fell_back` false in
    /// `fetch_samples_and_histograms_maybe_distributed` fails the fallback case.
    #[tokio::test]
    async fn estimate_excludes_spend_only_when_a_distributed_fetch_fell_back() {
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        publish_metric(
            &store,
            tenant_hash,
            1,
            "metric_a",
            BASE_NS - NS_PER_MIN,
            1.0,
        )
        .await;
        for (code, fell_back) in [
            (ravel_proto::queryfrag::v1::status::Code::Ok, false),
            (ravel_proto::queryfrag::v1::status::Code::Unsupported, true),
        ] {
            let distributed = Arc::new(crate::distrib::Distributed::new(
                Arc::new(FixedStatus(code)),
                crate::distrib::partition::DistribThresholds {
                    min_store_bytes: 0,
                    min_segments: 0,
                    max_parallel_slices: 1,
                },
            ));
            let eng = engine(Arc::clone(&store)).with_distributed(distributed);
            let (_value, stats) = eng
                .instant_with_stats(
                    tenant_hash,
                    "metric_a",
                    BASE_MS,
                    &[],
                    BASE_NS,
                    Duration::from_secs(30),
                )
                .await
                .expect("instant");
            assert_eq!(stats.estimate_excludes_spend, fell_back, "{code:?}");
        }
    }

    /// A worker that answers every slice `Ok`, with no data, and a fixed
    /// `carried_abandoned_spend`.
    struct CarriedSpend(bool);

    #[async_trait::async_trait]
    impl crate::distrib::client::SliceFetcher for CarriedSpend {
        async fn fetch(
            &self,
            _request: ravel_proto::queryfrag::v1::FetchRequest,
        ) -> Result<crate::distrib::client::SliceResponse, crate::distrib::client::DistribError>
        {
            Ok(crate::distrib::client::SliceResponse {
                scalar: Vec::new(),
                histogram: Vec::new(),
                partials: Vec::new(),
                accounting: ravel_types::accounting::QueryAccountingSnapshot::default(),
                stats: crate::fetcher::FetchStats::default(),
                series_returned: 0,
                samples_returned: 0,
                status: ravel_proto::queryfrag::v1::status::Code::Ok,
                status_message: String::new(),
                carried_abandoned_spend: self.0,
                timing: crate::distrib::client::SliceTiming::default(),
            })
        }
    }

    /// Issue #3789: an `Ok` slice whose accounting carries the spend of
    /// abandoned attempts makes the estimate exclude spend; one that answered
    /// on its first attempt does not.
    ///
    /// FLIP: returning `false` in place of `carried_abandoned_spend` from the
    /// distributed arm of `fetch_samples_and_histograms_maybe_distributed`
    /// fails the carried case.
    #[tokio::test]
    async fn estimate_excludes_spend_when_an_ok_slice_carried_abandoned_spend() {
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        publish_metric(
            &store,
            tenant_hash,
            1,
            "metric_a",
            BASE_NS - NS_PER_MIN,
            1.0,
        )
        .await;
        for carried in [false, true] {
            let distributed = Arc::new(crate::distrib::Distributed::new(
                Arc::new(CarriedSpend(carried)),
                crate::distrib::partition::DistribThresholds {
                    min_store_bytes: 0,
                    min_segments: 0,
                    max_parallel_slices: 1,
                },
            ));
            let eng = engine(Arc::clone(&store)).with_distributed(distributed);
            let (_value, stats) = eng
                .instant_with_stats(
                    tenant_hash,
                    "metric_a",
                    BASE_MS,
                    &[],
                    BASE_NS,
                    Duration::from_secs(30),
                )
                .await
                .expect("instant");
            assert_eq!(stats.estimate_excludes_spend, carried, "carried={carried}");
        }
    }

    /// Publishes one real RSEG segment holding a single series (`metric`) with
    /// all of `samples`, at a chosen ingest hour and creation time. The
    /// multi-sample and explicit-ingest-hour flexibility `publish_metric` lacks:
    /// deliverable 6 needs a known >1 count in one segment, and deliverable 7's
    /// ineligible arm needs two segments in two different shard generations.
    #[allow(clippy::too_many_arguments)]
    async fn publish_metric_segment(
        store: &MemoryStore,
        tenant_hash: TenantHash,
        writer_seq: u64,
        metric: &str,
        samples: Vec<Sample>,
        ingest_hour_bucket: u32,
        created_unix_ns: i64,
    ) {
        let series_id =
            SeriesId::compute(&TenantId::new("acme"), metric, &labels(metric)).expect("series id");
        let series = vec![SeriesInput {
            series_id,
            labels: labels(metric),
            samples,
        }];
        let writer_id = Uuid::new_v4();
        let identity = SegmentIdentity {
            tenant_hash: tenant_hash.0,
            shard: 0,
            writer_id: writer_id.to_string(),
            writer_epoch: 1,
            writer_seq,
        };
        let bounds = IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
        };
        let written: WrittenSegment =
            SegmentWriter::write(series, identity, bounds).expect("write segment");
        let new_record = NewCommitRecord {
            tenant_hash,
            signal: Signal::Metrics,
            shard: 0,
            writer_id,
            writer_epoch: 1,
            writer_seq,
            object_size: written.bytes.len() as u64,
            content_hash: written.summary.blake3,
            sample_count: written.summary.sample_count,
            series_count: written.summary.series_count,
            min_event_ts_ns: written.summary.min_event_ts_ns,
            max_event_ts_ns: written.summary.max_event_ts_ns,
            min_ingest_ts_ns: written.summary.min_event_ts_ns,
            max_ingest_ts_ns: written.summary.max_event_ts_ns,
            segment_format_version: 1,
            created_unix_ns,
            ingest_hour_bucket,
        };
        let rec = record::build(new_record).expect("valid commit record");
        let data_key = keys::reconstruct_data_key(&rec).expect("data key");
        publish::put_data_object(store, &data_key, written.bytes)
            .await
            .expect("put data object");
        publish::publish(store, &rec, &RetryPolicy::default())
            .await
            .expect("publish");
    }

    /// Like [`publish_metric_segment`], but one segment carries several
    /// series under the same `metric` name (distinguished by an `id` label,
    /// so all of them match a `{__name__="<metric>"}` selector). Each entry
    /// in `series` is `(id, samples)`.
    async fn publish_metric_segment_multi(
        store: &MemoryStore,
        tenant_hash: TenantHash,
        writer_seq: u64,
        metric: &str,
        series: Vec<(&str, Vec<Sample>)>,
        ingest_hour_bucket: u32,
        created_unix_ns: i64,
    ) {
        let inputs: Vec<SeriesInput> = series
            .into_iter()
            .map(|(id, samples)| {
                let labels = LabelSet::new(vec![
                    Label {
                        name: METRIC_NAME_LABEL.to_string(),
                        value: metric.to_string(),
                    },
                    Label {
                        name: "id".to_string(),
                        value: id.to_string(),
                    },
                ])
                .expect("valid labels");
                let series_id =
                    SeriesId::compute(&TenantId::new("acme"), metric, &labels).expect("series id");
                SeriesInput {
                    series_id,
                    labels,
                    samples,
                }
            })
            .collect();
        let writer_id = Uuid::new_v4();
        let identity = SegmentIdentity {
            tenant_hash: tenant_hash.0,
            shard: 0,
            writer_id: writer_id.to_string(),
            writer_epoch: 1,
            writer_seq,
        };
        let bounds = IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
        };
        let written: WrittenSegment =
            SegmentWriter::write(inputs, identity, bounds).expect("write segment");
        let new_record = NewCommitRecord {
            tenant_hash,
            signal: Signal::Metrics,
            shard: 0,
            writer_id,
            writer_epoch: 1,
            writer_seq,
            object_size: written.bytes.len() as u64,
            content_hash: written.summary.blake3,
            sample_count: written.summary.sample_count,
            series_count: written.summary.series_count,
            min_event_ts_ns: written.summary.min_event_ts_ns,
            max_event_ts_ns: written.summary.max_event_ts_ns,
            min_ingest_ts_ns: written.summary.min_event_ts_ns,
            max_ingest_ts_ns: written.summary.max_event_ts_ns,
            segment_format_version: 1,
            created_unix_ns,
            ingest_hour_bucket,
        };
        let rec = record::build(new_record).expect("valid commit record");
        let data_key = keys::reconstruct_data_key(&rec).expect("data key");
        publish::put_data_object(store, &data_key, written.bytes)
            .await
            .expect("put data object");
        publish::publish(store, &rec, &RetryPolicy::default())
            .await
            .expect("publish");
    }

    /// Resolve every metrics segment currently published for `tenant_hash` over
    /// a window around `BASE_NS`, so the `SnapshotSegmentResolver` this test
    /// builds holds exactly the refs the coordinator will pin. Reads the same
    /// provisioning record the coordinator reads (generations included), so an ineligible
    /// two-generation setup still resolves both segments for the raw path.
    async fn resolve_metric_segments(
        store: Arc<MemoryStore>,
        tenant_hash: TenantHash,
        now_ns: i64,
    ) -> Vec<ravel_catalog::SegmentRef> {
        let backend: Arc<dyn ObjectStoreBackend> = store;
        let catalog =
            Catalog::new(Arc::clone(&backend), CatalogConfig::default()).expect("catalog");
        let (snapshot, _origins, _generations) = catalog
            .resolve_pruned_with_generations(
                &tenant_hash,
                Signal::Metrics,
                TimeRange {
                    start_ns: BASE_NS - 3_600 * NS_PER_SEC,
                    end_ns: now_ns,
                },
                &[],
                now_ns,
                None,
                &QueryAccounting::new(),
            )
            .await
            .expect("resolve segments for worker");
        snapshot.segments
    }

    /// Starts a real in-process `tonic` metrics worker over `store`/`segments`
    /// (the same construction `distrib/tests.rs` uses) and returns a
    /// `RemoteSliceFetcher` wired to it plus the server task handle. Using the
    /// real `SeriesFetchService` means the pushdown path exercises the actual
    /// `run_slice_metrics` partial-aggregate branch, not a hand-rolled double.
    async fn spawn_metric_worker(
        store: Arc<MemoryStore>,
        segments: Vec<ravel_catalog::SegmentRef>,
    ) -> (
        crate::distrib::client::RemoteSliceFetcher,
        tokio::task::JoinHandle<()>,
    ) {
        let metrics_store: Arc<dyn ObjectStoreBackend> = store;
        let fetcher = crate::fetcher::SegmentFetcher::new(metrics_store);
        let resolver = Arc::new(crate::distrib::service::SnapshotSegmentResolver::new(
            segments,
        ));
        let service =
            crate::distrib::service::SeriesFetchService::new(fetcher, resolver).into_server();
        let incoming =
            tonic::transport::server::TcpIncoming::bind("127.0.0.1:0".parse().expect("addr"))
                .expect("bind");
        let addr = incoming.local_addr().expect("local addr");
        let handle = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(service)
                .serve_with_incoming(incoming)
                .await
                .expect("serve");
        });
        let channel = tonic::transport::Channel::from_shared(format!("http://{addr}"))
            .expect("endpoint")
            .connect_lazy();
        (
            crate::distrib::client::RemoteSliceFetcher::new(channel),
            handle,
        )
    }

    fn zero_thresholds() -> crate::distrib::partition::DistribThresholds {
        crate::distrib::partition::DistribThresholds {
            min_store_bytes: 0,
            min_segments: 0,
            max_parallel_slices: 1,
        }
    }

    /// ADR-0103 (epic #64) reachability proof: a fully eligible instant
    /// `count_over_time` query, run end to end through `prefetch` + a REAL
    /// loopback worker + the `ravel-promql` evaluator, actually takes the
    /// pushdown fast path. The count comes back correct AND the raw
    /// `MergedSource.series` is empty, which can only happen if the answer came
    /// from the worker's partial (the pushdown branch returns the partial
    /// INSTEAD OF raw runs) and `MergedSource::query_precomputed_count` fed it
    /// to the evaluator. A sample outside the `(t-5m, t]` reduction window is
    /// published too, so the asserted count also proves the worker honored the
    /// reduction bounds rather than counting the whole segment.
    #[tokio::test]
    async fn eligible_count_over_time_takes_the_pushdown_path() {
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        // Three samples inside (BASE-5m, BASE], one outside it: eligible count 3.
        publish_metric_segment(
            &store,
            tenant_hash,
            1,
            "m",
            vec![
                Sample {
                    ts_ns: BASE_NS - NS_PER_MIN,
                    value: 1.0,
                },
                Sample {
                    ts_ns: BASE_NS - 2 * NS_PER_MIN,
                    value: 2.0,
                },
                Sample {
                    ts_ns: BASE_NS - 3 * NS_PER_MIN,
                    value: 3.0,
                },
                Sample {
                    ts_ns: BASE_NS - 10 * NS_PER_MIN,
                    value: 9.0,
                },
            ],
            u32::try_from(BASE_NS / (3_600 * NS_PER_SEC)).expect("hour bucket"),
            BASE_NS,
        )
        .await;

        let segments = resolve_metric_segments(Arc::clone(&store), tenant_hash, BASE_NS).await;
        assert_eq!(segments.len(), 1, "one published segment resolves");
        let (worker, handle) = spawn_metric_worker(Arc::clone(&store), segments).await;
        let distributed = Arc::new(crate::distrib::Distributed::new(
            Arc::new(worker),
            zero_thresholds(),
        ));
        let eng = engine(Arc::clone(&store)).with_distributed(distributed);

        let plans = plan_selectors("count_over_time(m[5m])", BASE_MS, BASE_MS).expect("plans");
        assert!(
            plans[0].count_over_time_pushdown_candidate,
            "count_over_time over a literal selector is a pushdown candidate"
        );
        let eval_window = EvalWindow::Instant { t_ns: BASE_NS };
        let (source, _stats) = eng
            .prefetch(
                tenant_hash,
                &plans,
                &eval_window,
                &[],
                BASE_NS,
                far_deadline(),
            )
            .await
            .expect("prefetch succeeds");

        let got = Evaluator::new()
            .instant(&source, "count_over_time(m[5m])", BASE_MS)
            .expect("evaluate");
        assert_eq!(got.len(), 1, "one series");
        assert_eq!(
            got[0].value, 3.0,
            "count of the three in-window samples, excluding the out-of-window one"
        );
        assert!(
            source.series.is_empty(),
            "the answer came from the pushed-down partial: the worker returned no raw series"
        );

        handle.abort();
    }

    /// A healthy remote that contributes nothing and counts its dispatches, so
    /// a test can assert which tenant actually fanned out.
    #[derive(Default)]
    struct CountingEmptyFetcher {
        calls: std::sync::atomic::AtomicUsize,
    }

    #[async_trait::async_trait]
    impl crate::distrib::client::SliceFetcher for CountingEmptyFetcher {
        async fn fetch(
            &self,
            _request: ravel_proto::queryfrag::v1::FetchRequest,
        ) -> Result<crate::distrib::client::SliceResponse, crate::distrib::client::DistribError>
        {
            self.calls
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok(crate::distrib::client::SliceResponse {
                scalar: Vec::new(),
                histogram: Vec::new(),
                partials: Vec::new(),
                accounting: ravel_types::accounting::QueryAccountingSnapshot::default(),
                stats: FetchStats::default(),
                series_returned: 0,
                samples_returned: 0,
                status: ravel_proto::queryfrag::v1::status::Code::Ok,
                status_message: String::new(),
                carried_abandoned_spend: false,
                timing: crate::distrib::client::SliceTiming::default(),
            })
        }
    }

    /// ADR-0103 decision 1(a) is keyed on the remotes THIS tenant reaches, not
    /// on a federation context existing in the process. Both arms run the same
    /// eligible `count_over_time` query on the same fixture, and differ only in
    /// which local tenant the one remote is keyed to.
    ///
    /// The unmapped arm is what ADR-1295 makes reachable: a multi-tenant
    /// coordinator with one keyed remote leaves every other local tenant
    /// federating nothing, and declaring those tenants ineligible costs them
    /// pushdown for a remote they never dispatch to. The mapped arm is the
    /// control, and it is what keeps this from passing by simply disabling the
    /// federation exclusion. The dispatch count is asserted in both arms, so
    /// "reaches the remote" is proven rather than assumed.
    #[tokio::test]
    async fn pushdown_eligibility_follows_this_tenant_s_remotes() {
        /// Returns (pushdown taken, remote dispatch count).
        async fn run(remote_tenant: TenantHash, querying: TenantHash) -> (bool, usize) {
            let store = Arc::new(MemoryStore::new());
            publish_metric_segment(
                &store,
                querying,
                1,
                "m",
                vec![
                    Sample {
                        ts_ns: BASE_NS - NS_PER_MIN,
                        value: 1.0,
                    },
                    Sample {
                        ts_ns: BASE_NS - 2 * NS_PER_MIN,
                        value: 2.0,
                    },
                ],
                u32::try_from(BASE_NS / (3_600 * NS_PER_SEC)).expect("hour bucket"),
                BASE_NS,
            )
            .await;
            let segments = resolve_metric_segments(Arc::clone(&store), querying, BASE_NS).await;
            let (worker, handle) = spawn_metric_worker(Arc::clone(&store), segments).await;
            let distributed = Arc::new(crate::distrib::Distributed::new(
                Arc::new(worker),
                zero_thresholds(),
            ));
            let fetcher = Arc::new(CountingEmptyFetcher::default());
            let federation = Arc::new(crate::distrib::Federation::new(vec![
                crate::distrib::RemoteCluster {
                    name: "eu-west".to_string(),
                    fetcher: Arc::clone(&fetcher) as Arc<dyn crate::distrib::client::SliceFetcher>,
                    tenant: Some(remote_tenant),
                    skip_unavailable: false,
                    soft_timeout: Duration::from_secs(5),
                },
            ]));
            let eng = engine(Arc::clone(&store))
                .with_distributed(distributed)
                .with_federation(federation);

            let plans = plan_selectors("count_over_time(m[5m])", BASE_MS, BASE_MS).expect("plans");
            let (source, _stats) = eng
                .prefetch(
                    querying,
                    &plans,
                    &EvalWindow::Instant { t_ns: BASE_NS },
                    &[],
                    BASE_NS,
                    far_deadline(),
                )
                .await
                .expect("prefetch succeeds");
            let got = Evaluator::new()
                .instant(&source, "count_over_time(m[5m])", BASE_MS)
                .expect("evaluate");
            assert_eq!(got.len(), 1, "one series");
            assert_eq!(
                got[0].value, 2.0,
                "both in-window samples counted either way"
            );
            handle.abort();
            // The pushdown branch returns the partial INSTEAD OF raw runs, so
            // an empty raw series list is the observable signal that the gate
            // admitted this query.
            (
                source.series.is_empty(),
                fetcher.calls.load(std::sync::atomic::Ordering::Relaxed),
            )
        }

        let acme = TenantId::new("acme").hash();
        let beta = TenantId::new("beta").hash();

        let (unmapped_pushdown, unmapped_calls) = run(beta, acme).await;
        assert_eq!(
            unmapped_calls, 0,
            "acme is not the remote's local tenant, so nothing is dispatched to it"
        );
        assert!(
            unmapped_pushdown,
            "acme reaches no remote, so its local partial cannot be incomplete for one"
        );

        let (mapped_pushdown, mapped_calls) = run(beta, beta).await;
        assert_eq!(
            mapped_calls, 1,
            "beta is the remote's local tenant, so the fan-out really happens"
        );
        assert!(
            !mapped_pushdown,
            "beta reaches the remote, so decision 1(a) still excludes it"
        );
    }

    /// A worker that honors a partial-aggregate request with an empty answer
    /// and answers every raw request `Unsupported`.
    struct PushdownOnly;

    #[async_trait::async_trait]
    impl crate::distrib::client::SliceFetcher for PushdownOnly {
        async fn fetch(
            &self,
            request: ravel_proto::queryfrag::v1::FetchRequest,
        ) -> Result<crate::distrib::client::SliceResponse, crate::distrib::client::DistribError>
        {
            let status = if request.partial_aggregate.is_some() {
                ravel_proto::queryfrag::v1::status::Code::Ok
            } else {
                ravel_proto::queryfrag::v1::status::Code::Unsupported
            };
            Ok(crate::distrib::client::SliceResponse {
                scalar: Vec::new(),
                histogram: Vec::new(),
                partials: Vec::new(),
                accounting: ravel_types::accounting::QueryAccountingSnapshot::default(),
                stats: crate::fetcher::FetchStats::default(),
                series_returned: 0,
                samples_returned: 0,
                status,
                status_message: String::new(),
                carried_abandoned_spend: false,
                timing: crate::distrib::client::SliceTiming::default(),
            })
        }
    }

    /// The route an instant `query` at `BASE_MS` reports on the timings
    /// handed to `engine` with `with_timings`.
    async fn route_of(engine: &QueryEngine, tenant_hash: TenantHash, query: &str) -> QueryRoute {
        let timings = QueryTimings::start(
            Arc::new(InstantClock::new()),
            Arc::new(ravel_memory::MemoryBudget::unlimited()),
        );
        engine
            .with_timings(&timings)
            .instant_with_stats(
                tenant_hash,
                query,
                BASE_MS,
                &[],
                BASE_NS,
                Duration::from_secs(30),
            )
            .await
            .expect("instant");
        timings.seal().route
    }

    /// Issue #4818: the route the metrics fetch took, read from the request's
    /// timings. No distributed context is `Local`; zero thresholds and a raw
    /// selector are `Fanout`; an eligible instant `count_over_time` is
    /// `Pushdown`; a worker answering `Unsupported` is `Fallback`. A request
    /// whose one matcher set was pushed down and whose other fell back reports
    /// `Fallback`, which outranks `Pushdown`.
    #[tokio::test]
    async fn route_names_local_fanout_pushdown_and_fallback() {
        let base_hour = u32::try_from(BASE_NS / (3_600 * NS_PER_SEC)).expect("hour bucket");
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        publish_metric_segment(
            &store,
            tenant_hash,
            1,
            "m",
            vec![
                Sample {
                    ts_ns: BASE_NS - NS_PER_MIN,
                    value: 1.0,
                },
                Sample {
                    ts_ns: BASE_NS - 2 * NS_PER_MIN,
                    value: 2.0,
                },
            ],
            base_hour,
            BASE_NS,
        )
        .await;

        let local = engine(Arc::clone(&store));
        assert_eq!(route_of(&local, tenant_hash, "m").await, QueryRoute::Local);

        let segments = resolve_metric_segments(Arc::clone(&store), tenant_hash, BASE_NS).await;
        let (worker, handle) = spawn_metric_worker(Arc::clone(&store), segments).await;
        let distributed = engine(Arc::clone(&store)).with_distributed(Arc::new(
            crate::distrib::Distributed::new(Arc::new(worker), zero_thresholds()),
        ));
        assert_eq!(
            route_of(&distributed, tenant_hash, "m").await,
            QueryRoute::Fanout
        );
        assert_eq!(
            route_of(&distributed, tenant_hash, "count_over_time(m[5m])").await,
            QueryRoute::Pushdown
        );
        handle.abort();

        let unsupported = engine(Arc::clone(&store)).with_distributed(Arc::new(
            crate::distrib::Distributed::new(
                Arc::new(FixedStatus(
                    ravel_proto::queryfrag::v1::status::Code::Unsupported,
                )),
                zero_thresholds(),
            ),
        ));
        assert_eq!(
            route_of(&unsupported, tenant_hash, "m").await,
            QueryRoute::Fallback(FallbackReason::Unsupported)
        );

        let mixed = engine(Arc::clone(&store)).with_distributed(Arc::new(
            crate::distrib::Distributed::new(Arc::new(PushdownOnly), zero_thresholds()),
        ));
        assert_eq!(
            route_of(&mixed, tenant_hash, "count_over_time(m[5m]) + n").await,
            QueryRoute::Fallback(FallbackReason::Unsupported)
        );
    }

    /// Issue #4818: a request's timings survive the budget scoping every HTTP
    /// request goes through, so the scoped engine records resolve, fetch and
    /// evaluate on the handle the caller passed to `with_timings`.
    #[tokio::test]
    async fn scoped_engine_keeps_the_request_timings() {
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        publish_metric(
            &store,
            tenant_hash,
            1,
            "metric_a",
            BASE_NS - NS_PER_MIN,
            1.0,
        )
        .await;
        let clock = Arc::new(crate::timings::TestClock::default());
        let eng = engine(Arc::clone(&store));
        let timings = QueryTimings::start(clock, eng.memory_budget());
        eng.with_timings(&timings)
            .instant_with_budgets(
                tenant_hash,
                "metric_a",
                BASE_MS,
                &[],
                BASE_NS,
                Duration::from_secs(30),
                Some(&RequestBudgets::default()),
            )
            .await
            .expect("instant");
        let sealed = timings.seal();
        for stage in [QueryStage::Resolve, QueryStage::Fetch, QueryStage::Evaluate] {
            assert!(sealed.stage_ns(stage) > 0, "{stage:?}: {sealed:?}");
        }
    }

    /// ADR-0103 (epic #64) differential: the pushed-down result is identical to
    /// the non-pushdown result for the same samples. The eligible arm (single
    /// stable generation) takes the pushdown path; the ineligible arm (segments
    /// spanning two shard generations, so `is_pushdown_eligible` is false) falls
    /// back to raw fetch and coordinator merge. Both must report the same count.
    #[tokio::test]
    async fn count_over_time_pushdown_on_and_off_agree() {
        const NS_PER_HOUR: i64 = 3_600 * NS_PER_SEC;
        let base_hour = u32::try_from(BASE_NS / NS_PER_HOUR).expect("hour bucket");
        let in_window = vec![
            Sample {
                ts_ns: BASE_NS - NS_PER_MIN,
                value: 1.0,
            },
            Sample {
                ts_ns: BASE_NS - 2 * NS_PER_MIN,
                value: 2.0,
            },
        ];

        // --- Eligible arm: one segment, default (implicit gen 0) catalog. ---
        let store_a = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        publish_metric_segment(
            &store_a,
            tenant_hash,
            1,
            "m",
            in_window.clone(),
            base_hour,
            BASE_NS,
        )
        .await;
        let segments_a = resolve_metric_segments(Arc::clone(&store_a), tenant_hash, BASE_NS).await;
        let (worker_a, handle_a) = spawn_metric_worker(Arc::clone(&store_a), segments_a).await;
        let eng_a = engine(Arc::clone(&store_a)).with_distributed(Arc::new(
            crate::distrib::Distributed::new(Arc::new(worker_a), zero_thresholds()),
        ));
        let plans = plan_selectors("count_over_time(m[5m])", BASE_MS, BASE_MS).expect("plans");
        let eval_window = EvalWindow::Instant { t_ns: BASE_NS };
        let (source_a, _stats) = eng_a
            .prefetch(
                tenant_hash,
                &plans,
                &eval_window,
                &[],
                BASE_NS,
                far_deadline(),
            )
            .await
            .expect("eligible prefetch succeeds");
        let count_a = Evaluator::new()
            .instant(&source_a, "count_over_time(m[5m])", BASE_MS)
            .expect("eligible evaluate");
        assert!(
            source_a.series.is_empty(),
            "eligible arm took the pushdown path (no raw series)"
        );
        handle_a.abort();

        // --- Ineligible arm: two segments in two distinct shard generations. ---
        // gen 1 activates at base_hour + 8, so gen 0's stable interval covers
        // base_hour and gen 1's stable interval covers base_hour + 11; the two
        // segments land in different generations, disqualifying pushdown.
        let store_b = Arc::new(MemoryStore::new());
        let activation = base_hour + 8;
        ravel_catalog::validate_or_adopt(
            store_b.as_ref(),
            &tenant_hash,
            Signal::Metrics,
            1,
            0,
            ravel_catalog::AbsentPolicy::CreateFromConfig,
        )
        .await
        .expect("create generation 0");
        ravel_catalog::append_generation(
            store_b.as_ref(),
            &tenant_hash,
            Signal::Metrics,
            2,
            activation,
            i64::from(activation - 1) * NS_PER_HOUR,
        )
        .await
        .expect("append generation 1");
        // Same two samples, split across two segments at two ingest hours.
        publish_metric_segment(
            &store_b,
            tenant_hash,
            1,
            "m",
            vec![in_window[0]],
            base_hour,
            BASE_NS,
        )
        .await;
        publish_metric_segment(
            &store_b,
            tenant_hash,
            2,
            "m",
            vec![in_window[1]],
            base_hour + 11,
            i64::from(base_hour + 11) * NS_PER_HOUR,
        )
        .await;
        let now_ns_b = i64::from(base_hour + 20) * NS_PER_HOUR;
        let segments_b = resolve_metric_segments(Arc::clone(&store_b), tenant_hash, now_ns_b).await;
        assert_eq!(
            segments_b.len(),
            2,
            "both segments resolve for the ineligible arm"
        );
        let (worker_b, handle_b) = spawn_metric_worker(Arc::clone(&store_b), segments_b).await;
        // The eligibility gate reads the shard-generation history only under
        // provisioning enforcement; the coordinator's catalog must enforce so
        // the two-generation record (not the implicit gen 0) drives the gate.
        let backend_b: Arc<dyn ObjectStoreBackend> =
            Arc::clone(&store_b) as Arc<dyn ObjectStoreBackend>;
        let catalog_b = Catalog::new(
            Arc::clone(&backend_b),
            CatalogConfig {
                shard_count: 1,
                ..CatalogConfig::default()
            },
        )
        .expect("catalog")
        .with_provisioning_enforcement();
        let eng_b = QueryEngine::new(Arc::new(catalog_b), backend_b, EngineConfig::default())
            .with_distributed(Arc::new(crate::distrib::Distributed::new(
                Arc::new(worker_b),
                zero_thresholds(),
            )));
        let (source_b, _stats) = eng_b
            .prefetch(
                tenant_hash,
                &plans,
                &eval_window,
                &[],
                now_ns_b,
                far_deadline(),
            )
            .await
            .expect("ineligible prefetch succeeds");
        let count_b = Evaluator::new()
            .instant(&source_b, "count_over_time(m[5m])", BASE_MS)
            .expect("ineligible evaluate");
        assert!(
            !source_b.series.is_empty(),
            "ineligible arm took the raw path (raw series present)"
        );
        handle_b.abort();

        assert_eq!(count_a.len(), 1);
        assert_eq!(count_b.len(), 1);
        assert_eq!(
            count_a[0].value, count_b[0].value,
            "pushed-down count must equal the raw-path count"
        );
        assert_eq!(count_a[0].value, 2.0, "two in-window samples");
    }

    /// Issue #4803: a `count_over_time` under a subquery is evaluated at every
    /// subquery step with its own window, so a precomputed count for the
    /// instant's one window cannot answer it. The engine with a distributed
    /// context (pushdown possible) and the one without it (local fetch) must
    /// answer the instant query identically: labels, timestamps and value bits.
    #[tokio::test]
    async fn count_over_time_under_a_subquery_pushdown_on_and_off_agree() {
        const QUERY: &str = "max_over_time(count_over_time(m[5m])[1h:1m])";
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        let samples: Vec<Sample> = (1..=70)
            .map(|k| Sample {
                ts_ns: BASE_NS - k * NS_PER_MIN,
                value: k as f64,
            })
            .collect();
        publish_metric_segment(
            &store,
            tenant_hash,
            1,
            "m",
            samples,
            u32::try_from(BASE_NS / (3_600 * NS_PER_SEC)).expect("hour bucket"),
            BASE_NS,
        )
        .await;
        let segments = resolve_metric_segments(Arc::clone(&store), tenant_hash, BASE_NS).await;
        assert_eq!(segments.len(), 1, "one published segment resolves");
        let (worker, handle) = spawn_metric_worker(Arc::clone(&store), segments).await;
        let eng_a = engine(Arc::clone(&store)).with_distributed(Arc::new(
            crate::distrib::Distributed::new(Arc::new(worker), zero_thresholds()),
        ));
        let eng_b = engine(Arc::clone(&store));

        // The fixture trips the cost gate: the control query takes the
        // pushdown on engine A, so the subquery shape is the only reason the
        // subquery query does not.
        for (query, pushed) in [("count_over_time(m[5m])", true), (QUERY, false)] {
            let plans = plan_selectors(query, BASE_MS, BASE_MS).expect("plans");
            let (source, _stats) = eng_a
                .prefetch(
                    tenant_hash,
                    &plans,
                    &EvalWindow::Instant { t_ns: BASE_NS },
                    &[],
                    BASE_NS,
                    far_deadline(),
                )
                .await
                .expect("prefetch succeeds");
            assert_eq!(
                source.precomputed_count.is_some(),
                pushed,
                "{query}: expected the pushdown taken: {pushed}"
            );
        }

        let vector = |value: Value| -> Vec<(LabelSet, i64, u64)> {
            let Value::Vector(v) = value else {
                panic!("expected an instant vector, got {value:?}");
            };
            v.into_iter()
                .map(|s| (s.labels, s.ts_ns, s.value.to_bits()))
                .collect()
        };
        let (value_a, _coverage) = eng_a
            .instant(
                tenant_hash,
                QUERY,
                BASE_MS,
                &[],
                BASE_NS,
                Duration::from_secs(60),
            )
            .await
            .expect("distributed engine answers");
        let (value_b, _coverage) = eng_b
            .instant(
                tenant_hash,
                QUERY,
                BASE_MS,
                &[],
                BASE_NS,
                Duration::from_secs(60),
            )
            .await
            .expect("local engine answers");
        handle.abort();
        let got_a = vector(value_a);
        let got_b = vector(value_b);
        // A 5m window that ends on a sample holds five of the one-minute
        // samples, so the maximum count over the subquery steps is 5.
        let expected = vec![(LabelSet::default(), BASE_NS, 5.0_f64.to_bits())];
        assert_eq!(got_a, expected, "the distributed engine's answer");
        assert_eq!(got_b, expected, "the local engine's answer");
        assert_eq!(got_a, got_b, "distributed and local answers agree");
    }

    /// Issue #4804: the count pushdown refuses at the same series and sample
    /// caps as the local fold. Metric `a` has 4 series and 9 merged slots: one
    /// staleness marker inside the 5m window and four samples older than it,
    /// so only 4 slots are counted, while the local fold charges all 9. Series
    /// `s4` has no sample inside the window, so its worker count is zero and
    /// it still counts as a series on both routes. Metric `b` has 2 series of
    /// one sample each. `OVERLAP` reads series `s1` of `a` from a second
    /// selector, so it is not a pushdown target and both routes fold `s1` once.
    #[tokio::test]
    async fn pushed_and_local_refuse_at_the_same_series_and_sample_caps() {
        const STALE_NAN_BITS: u64 = 0x7ff0_0000_0000_0002;
        const N: usize = 4;
        const M: usize = 9;
        const K: usize = 2;
        const MB: usize = 2;
        const COUNT: &str = "count_over_time(a[5m])";
        const JOINED: &str = "count_over_time(a[5m]) + on() group_left() count(b)";
        const OVERLAP: &str = "count_over_time(a[5m]) + on() group_left() count(a{id=\"s1\"})";
        let sample = |minutes_before: i64, value: f64| Sample {
            ts_ns: BASE_NS - minutes_before * NS_PER_MIN,
            value,
        };
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        let hour = u32::try_from(BASE_NS / (3_600 * NS_PER_SEC)).expect("hour bucket");
        publish_metric_segment_multi(
            &store,
            tenant_hash,
            1,
            "a",
            vec![
                (
                    "s1",
                    vec![
                        sample(3, f64::from_bits(STALE_NAN_BITS)),
                        sample(2, 1.0),
                        sample(1, 2.0),
                    ],
                ),
                ("s2", vec![sample(10, 3.0), sample(1, 4.0)]),
                ("s3", vec![sample(20, 5.0), sample(1, 6.0)]),
                ("s4", vec![sample(15, 7.0), sample(20, 8.0)]),
            ],
            hour,
            BASE_NS,
        )
        .await;
        publish_metric_segment_multi(
            &store,
            tenant_hash,
            2,
            "b",
            vec![("b1", vec![sample(1, 1.0)]), ("b2", vec![sample(1, 1.0)])],
            hour,
            BASE_NS,
        )
        .await;
        let segments = resolve_metric_segments(Arc::clone(&store), tenant_hash, BASE_NS).await;
        assert_eq!(segments.len(), 2, "both published segments resolve");
        let (worker, handle) = spawn_metric_worker(Arc::clone(&store), segments).await;
        let worker = Arc::new(worker);

        let config = |max_series: usize, max_samples: usize| EngineConfig {
            max_series,
            max_samples,
            ..EngineConfig::default()
        };
        let pushed = |config: EngineConfig| {
            engine_with_config(Arc::clone(&store), config).with_distributed(Arc::new(
                crate::distrib::Distributed::new(
                    Arc::clone(&worker) as Arc<dyn crate::distrib::client::SliceFetcher>,
                    zero_thresholds(),
                ),
            ))
        };
        let local = |config: EngineConfig| engine_with_config(Arc::clone(&store), config);
        type Answer = Result<Vec<(LabelSet, i64, u64)>, (&'static str, usize, usize)>;
        async fn run(eng: QueryEngine, tenant_hash: TenantHash, query: &str) -> Answer {
            match eng
                .instant_with_stats(
                    tenant_hash,
                    query,
                    BASE_MS,
                    &[],
                    BASE_NS,
                    Duration::from_secs(60),
                )
                .await
            {
                Ok((Value::Vector(v), _stats)) => Ok(v
                    .into_iter()
                    .map(|s| (s.labels, s.ts_ns, s.value.to_bits()))
                    .collect()),
                Ok((other, _stats)) => panic!("expected an instant vector, got {other:?}"),
                Err(QueryError::TooManySeries { count, max }) => Err(("series", count, max)),
                Err(QueryError::TooManySamples { count, max }) => Err(("samples", count, max)),
                Err(other) => panic!("expected a series or sample cap refusal, got {other:?}"),
            }
        }

        // The pushed engine really takes the pushdown for both queries at the
        // caps that answer: the count table is set and `a` has no raw series.
        for (query, max_series, max_samples) in [(COUNT, N, M), (JOINED, N + K, M + MB)] {
            let plans = plan_selectors(query, BASE_MS, BASE_MS).expect("plans");
            let (source, _stats) = pushed(config(max_series, max_samples))
                .prefetch(
                    tenant_hash,
                    &plans,
                    &EvalWindow::Instant { t_ns: BASE_NS },
                    &[],
                    BASE_NS,
                    far_deadline(),
                )
                .await
                .expect("prefetch succeeds");
            assert!(source.precomputed_count.is_some(), "{query}: pushed");
            assert!(
                source
                    .series
                    .iter()
                    .all(|s| !name_matcher("a").is_match(&s.labels)),
                "{query}: no raw series of a"
            );
        }
        // A second selector reads a series of `a`, so the pushed engine does
        // not take the pushdown for `OVERLAP` even at the caps that answer.
        let plans = plan_selectors(OVERLAP, BASE_MS, BASE_MS).expect("plans");
        let (source, _stats) = pushed(config(N, M))
            .prefetch(
                tenant_hash,
                &plans,
                &EvalWindow::Instant { t_ns: BASE_NS },
                &[],
                BASE_NS,
                far_deadline(),
            )
            .await
            .expect("prefetch succeeds");
        assert!(
            source.precomputed_count.is_none(),
            "{OVERLAP}: not pushed, a second selector reads series s1 of a"
        );

        /// (leg, query, max_series, max_samples, the local refusal's kind and max)
        type Leg = (
            &'static str,
            &'static str,
            usize,
            usize,
            Option<(&'static str, usize)>,
        );
        let legs: [Leg; 9] = [
            ("(i)", COUNT, N - 1, M, Some(("series", N - 1))),
            ("(ii)", COUNT, N, M - 1, Some(("samples", M - 1))),
            ("(iii)", COUNT, N, M, None),
            (
                "(iv) series",
                JOINED,
                N + K - 1,
                M + MB,
                Some(("series", N + K - 1)),
            ),
            (
                "(iv) samples",
                JOINED,
                N + K,
                M + MB - 1,
                Some(("samples", M + MB - 1)),
            ),
            ("(iv) answers", JOINED, N + K, M + MB, None),
            ("(v) answers", OVERLAP, N, M, None),
            ("(v) series", OVERLAP, N - 1, M, Some(("series", N - 1))),
            ("(v) samples", OVERLAP, N, M - 1, Some(("samples", M - 1))),
        ];
        // Every leg runs before the verdict, so a failure names each leg whose
        // pushed answer differs from the local one.
        let mut mismatches = Vec::new();
        for (leg, query, max_series, max_samples, refusal) in legs {
            let got_pushed = run(pushed(config(max_series, max_samples)), tenant_hash, query).await;
            let got_local = run(local(config(max_series, max_samples)), tenant_hash, query).await;
            match refusal {
                Some((kind, max)) => {
                    let Err((local_kind, _, local_max)) = got_local else {
                        panic!("{leg}: the local route refuses, got {got_local:?}");
                    };
                    assert_eq!((local_kind, local_max), (kind, max), "{leg}: local refusal");
                }
                None => {
                    let Ok(answer) = &got_local else {
                        panic!("{leg}: the local route answers, got {got_local:?}");
                    };
                    assert!(!answer.is_empty(), "{leg}: the local route answers a point");
                }
            }
            if got_pushed != got_local {
                mismatches.push(format!("{leg}: pushed {got_pushed:?}, local {got_local:?}"));
            }
        }
        handle.abort();
        assert!(
            mismatches.is_empty(),
            "the pushed route must answer or refuse exactly as the local one:\n{}",
            mismatches.join("\n")
        );
    }

    /// ADR-0103 (epic #64) regression: a worker's `count: Some(0)` for a
    /// series with no samples in the reduction window must never surface as
    /// a phantom `0.0`-valued output row -- `SeriesSource::query_precomputed_count`'s
    /// contract (source.rs) requires an in-window-zero series to be ABSENT,
    /// exactly like the raw path. One segment carries two series under the
    /// same selector: `id="has_samples"` has three in-window samples,
    /// `id="all_outside"` has only out-of-window samples, so the worker
    /// legitimately reports `count: Some(0)` for it.
    #[tokio::test]
    async fn pushdown_drops_in_window_zero_count_never_emits_phantom_zero() {
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        publish_metric_segment_multi(
            &store,
            tenant_hash,
            1,
            "m",
            vec![
                (
                    "has_samples",
                    vec![
                        Sample {
                            ts_ns: BASE_NS - NS_PER_MIN,
                            value: 1.0,
                        },
                        Sample {
                            ts_ns: BASE_NS - 2 * NS_PER_MIN,
                            value: 2.0,
                        },
                        Sample {
                            ts_ns: BASE_NS - 3 * NS_PER_MIN,
                            value: 3.0,
                        },
                    ],
                ),
                (
                    "all_outside",
                    vec![Sample {
                        ts_ns: BASE_NS - 10 * NS_PER_MIN,
                        value: 9.0,
                    }],
                ),
            ],
            u32::try_from(BASE_NS / (3_600 * NS_PER_SEC)).expect("hour bucket"),
            BASE_NS,
        )
        .await;

        let segments = resolve_metric_segments(Arc::clone(&store), tenant_hash, BASE_NS).await;
        assert_eq!(segments.len(), 1, "one published segment resolves");
        let (worker, handle) = spawn_metric_worker(Arc::clone(&store), segments).await;
        let distributed = Arc::new(crate::distrib::Distributed::new(
            Arc::new(worker),
            zero_thresholds(),
        ));
        let eng = engine(Arc::clone(&store)).with_distributed(distributed);

        let plans = plan_selectors("count_over_time(m[5m])", BASE_MS, BASE_MS).expect("plans");
        let eval_window = EvalWindow::Instant { t_ns: BASE_NS };
        let (source, _stats) = eng
            .prefetch(
                tenant_hash,
                &plans,
                &eval_window,
                &[],
                BASE_NS,
                far_deadline(),
            )
            .await
            .expect("prefetch succeeds");
        assert!(
            source.series.is_empty(),
            "pushdown path taken: no raw series"
        );

        let got = Evaluator::new()
            .instant(&source, "count_over_time(m[5m])", BASE_MS)
            .expect("evaluate");
        assert_eq!(
            got.len(),
            1,
            "only the in-window series is present, no phantom zero for the \
             all-outside-window series: got {got:?}"
        );
        assert_eq!(got[0].value, 3.0, "the one in-window series' real count");

        handle.abort();
    }

    /// ADR-0103 (epic #64): `MergedSource::query_precomputed_count` must
    /// only serve its cached table for the EXACT `(matchers, start_ns,
    /// end_ns)` it was collected for -- a mismatched window or matcher set
    /// must fall back to `Ok(None)` (raw fetch), never serve a stale count
    /// for the wrong query.
    #[test]
    fn query_precomputed_count_requires_exact_window_and_matcher_match() {
        let matchers = vec![name_matcher("m")];
        let other_matchers = vec![name_matcher("other")];
        let source = MergedSource {
            series: Vec::new(),
            histogram_series: Vec::new(),
            log_series: Vec::new(),
            precomputed_count: Some(PrecomputedCount {
                matchers: matchers.clone(),
                start_ns: 100,
                end_ns: 200,
                counts: vec![(labels("m"), 5)],
            }),
            _held: Vec::new(),
        };

        assert_eq!(
            source
                .query_precomputed_count(&matchers, 100, 200)
                .expect("no fault"),
            Some(vec![(labels("m"), 5)]),
            "exact match serves the cached table"
        );
        assert_eq!(
            source
                .query_precomputed_count(&matchers, 100, 201)
                .expect("no fault"),
            None,
            "a different end_ns must not serve the stale table"
        );
        assert_eq!(
            source
                .query_precomputed_count(&matchers, 99, 200)
                .expect("no fault"),
            None,
            "a different start_ns must not serve the stale table"
        );
        assert_eq!(
            source
                .query_precomputed_count(&other_matchers, 100, 200)
                .expect("no fault"),
            None,
            "a different matcher set must not serve the stale table"
        );
    }

    /// Issue #4803: the pushed matcher set has counts and no raw samples, so a
    /// raw read of it is the typed error for every window, never an empty
    /// answer. Another matcher set reads its raw samples as before.
    #[test]
    fn pushed_selector_read_is_a_typed_error() {
        let matchers = vec![name_matcher("m")];
        let other_matchers = vec![name_matcher("other")];
        let other_sample = Sample {
            ts_ns: 150,
            value: 7.0,
        };
        let source = MergedSource {
            series: vec![SeriesData {
                labels: labels("other"),
                samples: vec![other_sample],
            }],
            histogram_series: Vec::new(),
            log_series: Vec::new(),
            precomputed_count: Some(PrecomputedCount {
                matchers: matchers.clone(),
                start_ns: 100,
                end_ns: 200,
                counts: vec![(labels("m"), 5)],
            }),
            _held: Vec::new(),
        };

        for window in [
            TimeRange {
                start_ns: 101,
                end_ns: 200,
            },
            TimeRange {
                start_ns: 0,
                end_ns: i64::MAX,
            },
        ] {
            assert!(
                matches!(
                    source.query(&matchers, window),
                    Err(SourceError::PushedSelectorHasNoRawSource)
                ),
                "query over the pushed matchers is refused for {window:?}"
            );
            assert!(
                matches!(
                    source.query_histograms(&matchers, window),
                    Err(SourceError::PushedSelectorHasNoRawSource)
                ),
                "query_histograms over the pushed matchers is refused for {window:?}"
            );
        }

        let window = TimeRange {
            start_ns: 0,
            end_ns: 200,
        };
        let other = source.query(&other_matchers, window).expect("other reads");
        assert_eq!(other.len(), 1);
        assert_eq!(other[0].labels, labels("other"));
        assert_eq!(other[0].samples.len(), 1);
        assert_eq!(other[0].samples[0].ts_ns, 150);
        assert_eq!(other[0].samples[0].value.to_bits(), 7.0_f64.to_bits());
        assert!(
            source
                .query_histograms(&other_matchers, window)
                .expect("other reads")
                .is_empty(),
            "no histogram series for the other matchers"
        );
        assert_eq!(
            source
                .query_precomputed_count(&matchers, 100, 200)
                .expect("no fault"),
            Some(vec![(labels("m"), 5)]),
            "the count lookup itself is unchanged"
        );
    }

    /// ADR-1702 follow-up task 7, PromQL site: with the evaluation floor at 2
    /// samples, a range evaluation over 3 samples (one over the floor) runs as
    /// exactly one read gate job and an instant evaluation over 1 sample (one
    /// under it) runs inline and counts exactly once as inline. Both values
    /// equal the ungated engine's. The same 3-sample range evaluation is a
    /// gate job at a floor of exactly 3 and inline at 4.
    ///
    /// FLIP, the boundary: running a sample count equal to the floor inline
    /// (`<=` for `<` in `ravel-cpu-gate`'s `runs_inline`) reads
    /// `left: (0, 1), right: (1, 0)` on the `evaluation floor 3` assertion.
    ///
    /// FLIP, one call site at a time (call the closure on `&source` directly
    /// instead of through `self.evaluate(...)`, which is the pre-change code):
    /// - `range_hist_inner`: the first `PromqlEval` assertion reads
    ///   `left: (0, 0), right: (1, 0)`;
    /// - `instant_inner`: the second reads `left: (1, 0), right: (1, 1)`.
    #[tokio::test]
    async fn promql_evaluation_over_the_floor_runs_through_the_read_gate() {
        use crate::read_gate_test_support::{gate_with_eval_floor, site_counts};
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        for (seq, minutes) in [(1, 1), (2, 2), (3, 3)] {
            publish_metric(
                &store,
                tenant_hash,
                seq,
                "metric_big",
                BASE_NS - minutes * NS_PER_MIN,
                minutes as f64,
            )
            .await;
        }
        publish_metric(
            &store,
            tenant_hash,
            4,
            "metric_small",
            BASE_NS - NS_PER_MIN,
            7.0,
        )
        .await;
        let deadline = Duration::from_secs(30);
        let big = "count_over_time(metric_big[5m])";
        let small = "metric_small";

        let ungated = engine(Arc::clone(&store));
        let (want_big, _) = ungated
            .range(
                tenant_hash,
                big,
                BASE_MS,
                BASE_MS,
                60_000,
                &[],
                BASE_NS,
                deadline,
            )
            .await
            .expect("ungated range");
        let (want_small, _) = ungated
            .instant(tenant_hash, small, BASE_MS, &[], BASE_NS, deadline)
            .await
            .expect("ungated instant");

        let gate = gate_with_eval_floor(2);
        let gated = engine(Arc::clone(&store)).with_read_gate(Arc::clone(&gate));
        let (got_big, _) = gated
            .range(
                tenant_hash,
                big,
                BASE_MS,
                BASE_MS,
                60_000,
                &[],
                BASE_NS,
                deadline,
            )
            .await
            .expect("gated range");
        assert_eq!(site_counts(&gate, ReadSite::PromqlEval), (1, 0));
        let (got_small, _) = gated
            .instant(tenant_hash, small, BASE_MS, &[], BASE_NS, deadline)
            .await
            .expect("gated instant");
        assert_eq!(site_counts(&gate, ReadSite::PromqlEval), (1, 1));

        assert_eq!(format!("{got_big:?}"), format!("{want_big:?}"));
        assert_eq!(format!("{got_small:?}"), format!("{want_small:?}"));
        assert!(
            format!("{got_big:?}").contains("3.0"),
            "the range evaluation counted all three samples: {got_big:?}"
        );
        // The engine's fetcher decodes on the same gate, under its own site:
        // each of the two queries decodes all four segments' catalogs.
        assert_eq!(site_counts(&gate, ReadSite::SegmentSection), (8, 0));

        // Exactly at the floor goes to the gate; one sample short of it runs
        // inline, which also pins the range evaluation's count at 3.
        for (floor, want) in [(3, (1, 0)), (4, (0, 1))] {
            let gate = gate_with_eval_floor(floor);
            let (got, _) = engine(Arc::clone(&store))
                .with_read_gate(Arc::clone(&gate))
                .range(
                    tenant_hash,
                    big,
                    BASE_MS,
                    BASE_MS,
                    60_000,
                    &[],
                    BASE_NS,
                    deadline,
                )
                .await
                .expect("gated range");
            assert_eq!(format!("{got:?}"), format!("{want_big:?}"));
            assert_eq!(
                site_counts(&gate, ReadSite::PromqlEval),
                want,
                "evaluation floor {floor}"
            );
        }
    }

    /// Two selectors for two disjoint metrics: the merged source must
    /// contain both series with their own correct samples, proving
    /// `prefetch` resolves one shared snapshot and fetches+merges each
    /// selector's own matchers into a single combined result rather than
    /// only covering the first plan.
    #[tokio::test]
    async fn multi_selector_prefetch_combines_both_selectors_series() {
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();

        let ts_a = BASE_NS - NS_PER_MIN;
        let ts_b = BASE_NS - 2 * NS_PER_MIN;
        publish_metric(&store, tenant_hash, 1, "metric_a", ts_a, 10.0).await;
        publish_metric(&store, tenant_hash, 2, "metric_b", ts_b, 20.0).await;

        let eng = engine(Arc::clone(&store));
        let plans = vec![window_plan("metric_a"), window_plan("metric_b")];
        let eval_window = EvalWindow::Instant { t_ns: BASE_NS };
        let (source, _stats) = eng
            .prefetch(
                tenant_hash,
                &plans,
                &eval_window,
                &[],
                BASE_NS,
                far_deadline(),
            )
            .await
            .expect("prefetch must succeed across both selectors");

        let window = TimeRange {
            start_ns: BASE_NS - NS_PER_MIN * 10,
            end_ns: BASE_NS,
        };
        let a = source
            .query(&[name_matcher("metric_a")], window)
            .expect("query metric_a");
        assert_eq!(a.len(), 1, "metric_a's series must have been prefetched");
        assert_eq!(
            a[0].samples,
            vec![Sample {
                ts_ns: ts_a,
                value: 10.0
            }]
        );

        let b = source
            .query(&[name_matcher("metric_b")], window)
            .expect("query metric_b");
        assert_eq!(b.len(), 1, "metric_b's series must have been prefetched");
        assert_eq!(
            b[0].samples,
            vec![Sample {
                ts_ns: ts_b,
                value: 20.0
            }]
        );
    }

    /// A selector's own matcher isolates its fetch: querying the merged
    /// source with only `metric_a`'s matcher must never return `metric_b`'s
    /// series, even though `prefetch` resolved one shared snapshot covering
    /// both.
    #[tokio::test]
    async fn multi_selector_prefetch_keeps_each_selectors_series_isolated_by_matcher() {
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        let ts = BASE_NS - NS_PER_MIN;
        publish_metric(&store, tenant_hash, 1, "metric_a", ts, 1.0).await;
        publish_metric(&store, tenant_hash, 2, "metric_b", ts, 2.0).await;

        let eng = engine(Arc::clone(&store));
        let plans = vec![window_plan("metric_a"), window_plan("metric_b")];
        let eval_window = EvalWindow::Instant { t_ns: BASE_NS };
        let (source, _stats) = eng
            .prefetch(
                tenant_hash,
                &plans,
                &eval_window,
                &[],
                BASE_NS,
                far_deadline(),
            )
            .await
            .expect("prefetch");

        let window = TimeRange {
            start_ns: BASE_NS - NS_PER_MIN * 10,
            end_ns: BASE_NS,
        };
        let only_a = source
            .query(&[name_matcher("metric_a")], window)
            .expect("query metric_a");
        assert_eq!(only_a.len(), 1);
        assert_eq!(only_a[0].labels, labels("metric_a"));
    }

    /// The combine stage's output order must not depend on
    /// `HashMap` `RandomState` iteration order or on which selector's fetch
    /// future happened to finish first (`buffer_unordered`). 40 distinct
    /// series makes an accidental match between two independently-seeded
    /// `HashMap`s astronomically unlikely, so two `prefetch` calls landing on
    /// the same order, run after run, is real evidence the stage sorts its
    /// output rather than leaving it at arbitrary hash order.
    #[tokio::test]
    async fn multi_selector_prefetch_output_order_is_deterministic_across_runs() {
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        let ts = BASE_NS - NS_PER_MIN;

        let metrics: Vec<String> = (0..40).map(|i| format!("metric_{i:02}")).collect();
        for (i, metric) in metrics.iter().enumerate() {
            publish_metric(&store, tenant_hash, i as u64 + 1, metric, ts, i as f64).await;
        }

        let eng = engine(Arc::clone(&store));
        let plans: Vec<SelectorPlan> = metrics.iter().map(|m| window_plan(m)).collect();
        let eval_window = EvalWindow::Instant { t_ns: BASE_NS };
        let window = TimeRange {
            start_ns: BASE_NS - NS_PER_MIN * 10,
            end_ns: BASE_NS,
        };

        let (source_a, _) = eng
            .prefetch(
                tenant_hash,
                &plans,
                &eval_window,
                &[],
                BASE_NS,
                far_deadline(),
            )
            .await
            .expect("prefetch 1");
        let (source_b, _) = eng
            .prefetch(
                tenant_hash,
                &plans,
                &eval_window,
                &[],
                BASE_NS,
                far_deadline(),
            )
            .await
            .expect("prefetch 2");

        let order_a: Vec<LabelSet> = source_a
            .query(&[], window)
            .expect("query all")
            .into_iter()
            .map(|s| s.labels)
            .collect();
        let order_b: Vec<LabelSet> = source_b
            .query(&[], window)
            .expect("query all")
            .into_iter()
            .map(|s| s.labels)
            .collect();
        assert_eq!(order_a.len(), metrics.len());

        assert_eq!(
            order_a, order_b,
            "combine stage output order must not depend on HashMap iteration order \
             or fetch completion order"
        );

        let mut sorted = order_a.clone();
        sorted.sort_by(|a, b| a.iter().cmp(b.iter()));
        assert_eq!(
            order_a, sorted,
            "combine stage output must be sorted by label set, not left at \
             arbitrary HashMap order"
        );
    }

    /// An empty plan list (a query with no selectors, e.g. a bare scalar
    /// literal) must skip storage entirely rather than resolve a snapshot
    /// or fetch anything.
    #[tokio::test]
    async fn empty_plan_list_skips_storage_and_returns_an_empty_source() {
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        let eng = engine(store);
        let eval_window = EvalWindow::Instant { t_ns: BASE_NS };
        let (source, _stats) = eng
            .prefetch(tenant_hash, &[], &eval_window, &[], BASE_NS, far_deadline())
            .await
            .expect("empty plan list must not error");
        let window = TimeRange {
            start_ns: BASE_NS - NS_PER_MIN,
            end_ns: BASE_NS,
        };
        assert!(
            source
                .query(&[], window)
                .expect("query empty source")
                .is_empty(),
            "no plans means no series, regardless of matchers"
        );
    }

    /// The pre-fetch padding (`padded_range`) and the evaluator's
    /// lookback window must be one and the same value. Both now derive from
    /// the single `ravel_promql::DEFAULT_LOOKBACK_NS` constant; this pins the
    /// link so a future change to that constant moves the engine's fetch
    /// window with it instead of silently under- or over-fetching the left
    /// edge of the lookback window.
    #[test]
    fn prefetch_padding_matches_evaluator_lookback_delta() {
        // `plan_selectors` builds the same plan the engine feeds to
        // `selector_fetch_window` in production; a bare selector's own range
        // is exactly the evaluator's lookback delta.
        let plans = plan_selectors("http_requests_total", 0, 0).expect("plan bare selector");
        assert_eq!(plans.len(), 1, "one selector, one plan");
        assert_eq!(
            plans[0].range_ns,
            ravel_promql::DEFAULT_LOOKBACK_NS,
            "the selector's fetch range must be the evaluator's lookback delta"
        );

        // The padded fetch window an instant query resolves extends left by
        // exactly that delta off the evaluation instant, so the evaluator can
        // never select a sample the source did not fetch.
        let sel_ts = BASE_NS;
        let window = selector_fetch_window(&plans[0], &EvalWindow::Instant { t_ns: sel_ts })
            .expect("instant fetch window");
        assert_eq!(
            window.end_ns, sel_ts,
            "instant window ends at the eval instant"
        );
        assert_eq!(
            window.start_ns,
            sel_ts - ravel_promql::DEFAULT_LOOKBACK_NS,
            "the fetch window's left extent is the shared lookback delta"
        );
    }

    /// ADR-0103 byte-exact reduction window: the `(reduce_start_ns,
    /// reduce_end_ns)` this task derives for an eligible `count_over_time` must
    /// equal, to the nanosecond, what the evaluator's own `range_window`
    /// resolves for the SAME query text and instant. A silent drift here is a
    /// permanent, gate-undetectable wrong-answer fallback, so this calls the
    /// real `range_window` (not a hand-computed literal) and covers a nonzero
    /// `offset`, which gives a different answer if computed from the eval
    /// instant instead of the offset-resolved selector timestamp.
    #[test]
    fn pushdown_reduction_window_is_byte_exact_with_range_window() {
        for query in [
            "count_over_time(m[5m])",
            "count_over_time(m[5m] offset 1h)",
            "count_over_time(m[10m] offset 30m)",
        ] {
            let t_ns = BASE_NS;
            let t_ms = t_ns / 1_000_000;
            let plans = plan_selectors(query, t_ms, t_ms).expect("plan");
            let target =
                count_over_time_pushdown_target(&plans, &EvalWindow::Instant { t_ns }, true)
                    .expect("no time overflow")
                    .expect("an eligible single count_over_time is a target");

            // The real evaluator resolution for the identical query and instant.
            let expr = ravel_promql::complexity_guard::parse_guarded(query).expect("parse");
            let promql_parser::parser::Expr::Call(call) = &expr else {
                panic!("count_over_time is a call");
            };
            let arg = ravel_promql::matrix_arg(&call.args.args[0]).expect("matrix arg");
            let ctx = ravel_promql::QueryWindow::bare(t_ns, t_ns);
            let rw = ravel_promql::range_window(arg, t_ns, &ctx).expect("range window");

            assert_eq!(
                target.reduce_start_ns, rw.start_ns,
                "{query}: exclusive start must match range_window's"
            );
            assert_eq!(
                target.reduce_end_ns, rw.end_ns,
                "{query}: inclusive end must match range_window's"
            );
        }
    }

    /// ADR-0103 consumer-agreement rule: a matcher set consumed by both a
    /// pushdown candidate and another plan (`count_over_time(a[5m]) + a`, two
    /// `SelectorPlan`s sharing one matcher set, only one a candidate) is NOT a
    /// pushdown target, so it fetches raw exactly as today.
    #[test]
    fn shared_matcher_set_with_a_raw_consumer_is_not_a_pushdown_target() {
        let plans = plan_selectors("count_over_time(a[5m]) + a", 0, 0).expect("plan");
        // Two plans, both matcher set {a}: one the count_over_time candidate,
        // one the bare `a`.
        assert_eq!(plans.len(), 2);
        let target =
            count_over_time_pushdown_target(&plans, &EvalWindow::Instant { t_ns: BASE_NS }, true)
                .expect("no overflow");
        assert!(
            target.is_none(),
            "a matcher set with a second raw consumer stays raw"
        );
    }

    /// ADR-0103: a single eligible `count_over_time` over a literal selector IS
    /// a target, and the four disqualifiers each independently defeat it.
    #[test]
    fn pushdown_target_gates() {
        let single = plan_selectors("count_over_time(m[5m])", 0, 0).expect("plan");
        let instant = EvalWindow::Instant { t_ns: BASE_NS };

        // The happy path: eligible + instant + single candidate + sole consumer.
        assert!(
            count_over_time_pushdown_target(&single, &instant, true)
                .expect("no overflow")
                .is_some(),
            "a lone eligible count_over_time is a target"
        );

        // Gate 1: the resolved-segment/generation eligibility is false.
        assert!(
            count_over_time_pushdown_target(&single, &instant, false)
                .expect("no overflow")
                .is_none(),
            "an ineligible snapshot is never a target"
        );

        // Gate 2: a range window is excluded entirely.
        let range = EvalWindow::Range {
            start_ns: BASE_NS,
            end_ns: BASE_NS + 60_000_000_000,
            step_ns: 60_000_000_000,
        };
        assert!(
            count_over_time_pushdown_target(&single, &range, true)
                .expect("no overflow")
                .is_none(),
            "a range query is excluded"
        );

        // Gate 3: count_over_time appearing more than once (even over disjoint
        // matcher sets) disqualifies the whole query.
        let twice =
            plan_selectors("count_over_time(a[5m]) + count_over_time(b[5m])", 0, 0).expect("plan");
        assert!(
            count_over_time_pushdown_target(&twice, &instant, true)
                .expect("no overflow")
                .is_none(),
            "count_over_time must appear exactly once"
        );

        // Gate 4: a non-candidate call (different function) is never a target.
        let other = plan_selectors("sum_over_time(m[5m])", 0, 0).expect("plan");
        assert!(
            count_over_time_pushdown_target(&other, &instant, true)
                .expect("no overflow")
                .is_none(),
            "sum_over_time is not a candidate"
        );
    }

    /// Issue #4804: the pushdown is taken only when every other plan names a
    /// metric different from the candidate's by an equality `__name__`
    /// matcher, so that no other selector can read a series of the pushed
    /// matcher set.
    #[test]
    fn pushdown_target_requires_every_other_selector_to_name_another_metric() {
        let instant = EvalWindow::Instant { t_ns: BASE_NS };
        let cases = [
            ("count_over_time(a[5m]) + on() group_left() count(b)", true),
            ("count_over_time(a[5m])", true),
            ("count_over_time({id=\"s1\"}[5m])", true),
            (
                "count_over_time(a[5m]) + on() group_left() count(a{id=\"s1\"})",
                false,
            ),
            (
                "count_over_time(a[5m]) + on() group_left() count({id=\"s1\"})",
                false,
            ),
            (
                "count_over_time(a[5m]) + on() group_left() count({__name__=~\"b\"})",
                false,
            ),
            (
                "count_over_time({id=\"s1\"}[5m]) + on() group_left() count(b)",
                false,
            ),
        ];
        // Every case runs before the verdict, so a failure names each query.
        let mut wrong = Vec::new();
        for (query, eligible) in cases {
            let plans = plan_selectors(query, 0, 0).expect("plan");
            let target =
                count_over_time_pushdown_target(&plans, &instant, true).expect("no overflow");
            if target.is_some() != eligible {
                wrong.push(format!("{query}: expected a pushdown target: {eligible}"));
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    /// ADR-0044: `estimate_cost`'s output must be a genuine upper envelope,
    /// never a prediction -- the actual accounting snapshot recorded by the
    /// same query attempt must never exceed it in any dimension. `divergence`
    /// is actual/estimated, so a value above 1.0 would mean the estimate
    /// under-shot.
    fn assert_estimate_covers_actual(shape: &str, stats: &QueryStats) {
        let divergence = stats.estimate.divergence(&stats.accounting);
        assert!(
            divergence.requests <= 1.0,
            "{shape}: requests diverged {divergence:?}, estimate {:?}, actual {:?}",
            stats.estimate,
            stats.accounting
        );
        assert!(
            divergence.store_bytes <= 1.0,
            "{shape}: store_bytes diverged {divergence:?}, estimate {:?}, actual {:?}",
            stats.estimate,
            stats.accounting
        );
        assert!(
            divergence.decompressed_bytes <= 1.0,
            "{shape}: decompressed_bytes diverged {divergence:?}, estimate {:?}, actual {:?}",
            stats.estimate,
            stats.accounting
        );
    }

    /// Point lookup: one segment, one selector, one series.
    #[tokio::test]
    async fn cost_estimate_is_upper_bound_for_point_lookup() {
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        let ts = BASE_NS - NS_PER_MIN;
        publish_metric(&store, tenant_hash, 1, "point_metric", ts, 1.0).await;

        let eng = engine(store);
        let plans = vec![window_plan("point_metric")];
        let eval_window = EvalWindow::Instant { t_ns: BASE_NS };
        let (_source, stats) = eng
            .prefetch(
                tenant_hash,
                &plans,
                &eval_window,
                &[],
                BASE_NS,
                far_deadline(),
            )
            .await
            .expect("prefetch point lookup");

        assert_estimate_covers_actual("point lookup", &stats);
    }

    /// Wide scan: several selectors fanned out against one shared snapshot
    /// (`fetch_multiplier > 1`), so the estimate's per-selector scaling must
    /// hold, not just its per-segment terms.
    #[tokio::test]
    async fn cost_estimate_is_upper_bound_for_wide_multi_selector_scan() {
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        let ts = BASE_NS - NS_PER_MIN;
        for (i, metric) in ["wide_a", "wide_b", "wide_c", "wide_d"]
            .into_iter()
            .enumerate()
        {
            publish_metric(&store, tenant_hash, i as u64 + 1, metric, ts, i as f64).await;
        }

        let eng = engine(store);
        let plans = vec![
            window_plan("wide_a"),
            window_plan("wide_b"),
            window_plan("wide_c"),
            window_plan("wide_d"),
        ];
        let eval_window = EvalWindow::Instant { t_ns: BASE_NS };
        let (_source, stats) = eng
            .prefetch(
                tenant_hash,
                &plans,
                &eval_window,
                &[],
                BASE_NS,
                far_deadline(),
            )
            .await
            .expect("prefetch wide scan");

        assert_estimate_covers_actual("wide multi-selector scan", &stats);
    }

    /// Multi-segment: one selector whose matcher spans several independently
    /// published segments for the same metric, so `estimate_cost`'s
    /// per-segment sum (not just its per-selector multiplier) must cover the
    /// real per-segment fetch cost.
    #[tokio::test]
    async fn cost_estimate_is_upper_bound_for_multi_segment_query() {
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        for seq in 1..=5u64 {
            let ts = BASE_NS - (6 - seq as i64) * NS_PER_MIN;
            publish_metric(&store, tenant_hash, seq, "multi_seg_metric", ts, seq as f64).await;
        }

        let eng = engine(store);
        let plans = vec![window_plan("multi_seg_metric")];
        let eval_window = EvalWindow::Instant { t_ns: BASE_NS };
        let (_source, stats) = eng
            .prefetch(
                tenant_hash,
                &plans,
                &eval_window,
                &[],
                BASE_NS,
                far_deadline(),
            )
            .await
            .expect("prefetch multi-segment");

        assert!(
            stats.estimate.segments >= 5,
            "expected the snapshot to span at least the 5 published segments, got {}",
            stats.estimate.segments
        );
        assert_estimate_covers_actual("multi-segment query", &stats);
    }

    /// Regression for issue #1214's second review round, Finding 1: a real
    /// `up + up offset 5m`-shaped query (two `SelectorPlan`s sharing one
    /// matcher set, `window_plan` plus `window_plan_with_offset`) run through
    /// a real `QueryEngine` must report `service_batches` from the
    /// DEDUPLICATED matcher-set count, not the raw plan count. 5 segments
    /// under the default `fetch_concurrency` of 8: the fixed
    /// `service_fetch_multiplier` (1 distinct matcher set) gives
    /// `ceil(5 * 1 / 8) == 1`; the pre-fix `fetch_multiplier` (2, the raw
    /// plan count) would have given `ceil(5 * 2 / 8) == 2`. Flip
    /// `service_fetch_multiplier` back to `fetch_multiplier` at its
    /// `resolve_snapshot_with_retry` call site (`prefetch_metric_plans`) to
    /// watch the `service_batches` assertion below fail: it would then read
    /// 2, not 1.
    #[tokio::test]
    async fn real_query_with_shared_matcher_plans_reports_deduplicated_service_batches() {
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        for seq in 1..=5u64 {
            let ts = BASE_NS - (6 - seq as i64) * NS_PER_MIN;
            publish_metric(&store, tenant_hash, seq, "dedup_metric", ts, seq as f64).await;
        }

        let eng = engine(store);
        let plans = vec![
            window_plan("dedup_metric"),
            window_plan_with_offset("dedup_metric", 5 * 60 * NS_PER_SEC),
        ];
        let eval_window = EvalWindow::Instant { t_ns: BASE_NS };
        let (_source, stats) = eng
            .prefetch(
                tenant_hash,
                &plans,
                &eval_window,
                &[],
                BASE_NS,
                far_deadline(),
            )
            .await
            .expect("prefetch shared-matcher query");

        assert!(
            stats.estimate.segments >= 5,
            "expected the snapshot to span at least the 5 published segments, got {}",
            stats.estimate.segments
        );
        assert_eq!(
            stats.io_shape.service_batches, 1,
            "two plans sharing one matcher set must fetch as one distinct pass: \
             ceil(5 segments * 1 distinct matcher set / 8 concurrency) == 1"
        );
        assert_eq!(
            stats.io_shape.list_page_depth, 2,
            "every resolve issues one bounded shard LIST plus one \
             unconditional pending-erasure `del/` LIST (ravel-catalog, \
             ADR-0064 decision 2), regardless of plan count: 2 total"
        );
    }

    /// Regression for issue #1214's worked acceptance case: a multi-selector
    /// metrics query's `service_batches` must divide by the BINDING
    /// concurrency (`min(distinct_matcher_sets * promql_fetch_fanout,
    /// shared_get_permits)`), not by the fan-out width alone. Two distinct
    /// matcher sets (`binding_metric_a`, `binding_metric_b`, no shared
    /// `__name__` filter so the resolve prunes nothing and the padded window
    /// resolves all 64 published segments), the default `promql_fetch_fanout`
    /// (8, resolving to `fetch_concurrency`), and a shared `GetLimiter`
    /// (ADR-1195) built with exactly 16 permits: 128 GETs (64 segments * 2
    /// distinct matcher sets) at binding concurrency `min(2 * 8, 16) == 16`
    /// is 8 batches. The limiter is wired explicitly rather than left at the
    /// resolved default so the expectation is pinned by the test, not by
    /// whatever `store_get_concurrency` resolves to on the host. Before the
    /// fix, `io_shape_for_resolve` divided the plan-multiplied numerator by
    /// the fan-out width alone -- `ceil(64 * 2 / 8) == 16`, double the real
    /// figure. Flip `binding_concurrency` in `io_shape_for_resolve` back to
    /// plain `concurrency` to watch the assertion below fail: it would then
    /// read 16, not 8.
    #[tokio::test]
    async fn service_batches_divides_by_binding_concurrency_not_fetch_concurrency_alone() {
        const WIDE_RANGE_NS: i64 = 70 * NS_PER_MIN;
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        for seq in 1..=64u64 {
            let ts = BASE_NS - (65 - seq as i64) * NS_PER_MIN;
            let metric = if seq % 2 == 0 {
                "binding_metric_a"
            } else {
                "binding_metric_b"
            };
            publish_metric(&store, tenant_hash, seq, metric, ts, seq as f64).await;
        }

        let eng = engine(store).with_get_limiter(Arc::new(
            crate::GetLimiter::new(16).expect("16 permits is valid"),
        ));
        let plans = vec![
            SelectorPlan {
                range_ns: WIDE_RANGE_NS,
                ..window_plan("binding_metric_a")
            },
            SelectorPlan {
                range_ns: WIDE_RANGE_NS,
                ..window_plan("binding_metric_b")
            },
        ];
        let eval_window = EvalWindow::Instant { t_ns: BASE_NS };
        let (_source, stats) = eng
            .prefetch(
                tenant_hash,
                &plans,
                &eval_window,
                &[],
                BASE_NS,
                far_deadline(),
            )
            .await
            .expect("prefetch two-distinct-matcher-set query");

        assert_eq!(
            stats.estimate.segments, 64,
            "expected the padded window to resolve exactly the 64 published \
             segments (no shared name filter to prune by), got {}",
            stats.estimate.segments
        );
        assert_eq!(
            stats.io_shape.service_batches, 8,
            "64 segments * 2 distinct matcher sets = 128 GETs at binding \
             concurrency min(2 * 8, 16) == 16 is 8 batches, not \
             ceil(64 * 2 / 8) == 16"
        );
    }

    /// Regression for issue #1214: exercises `min()` in the OTHER direction
    /// from the worked acceptance case above -- here the outer plan fan-out
    /// (`distinct_matcher_sets * promql_fetch_fanout`), not the shared
    /// limiter, is the binding constraint, so the pre-fix and post-fix
    /// formulas disagree on a case where the limiter was never close to
    /// full. `fetch_concurrency` is lowered to 4 (`EngineConfig`, and
    /// `promql_fetch_fanout` resolves to it), so 2 distinct matcher sets give
    /// a plan fan-out bound of `2 * 4 == 8`, strictly under the 16 permits
    /// the shared `GetLimiter` is built with here: `min(8, 16) == 8` is bound
    /// by the plan fan-out, not the limiter. 20 segments * 2 matcher sets =
    /// 40 GETs at that binding concurrency is `ceil(40 / 8) == 5`. The
    /// limiter is wired explicitly (rather than left at the resolved
    /// `store_get_concurrency`, which would follow `fetch_concurrency` down
    /// to 4 and make the limiter bind after all) so this case keeps testing
    /// the direction it names. The pre-fix formula (dividing by the fan-out
    /// width alone, ignoring the multiplier entirely) would have read
    /// `ceil(20 * 2 / 4) == 10`, twice the correct figure -- a different
    /// wrong answer than the worked acceptance case's, because here the
    /// multiplier's own contribution to the divisor was never capped by the
    /// limiter.
    #[tokio::test]
    async fn service_batches_binds_on_plan_fanout_when_semaphore_has_headroom() {
        const WIDE_RANGE_NS: i64 = 25 * NS_PER_MIN;
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        for seq in 1..=20u64 {
            let ts = BASE_NS - (21 - seq as i64) * NS_PER_MIN;
            let metric = if seq % 2 == 0 {
                "fanout_metric_a"
            } else {
                "fanout_metric_b"
            };
            publish_metric(&store, tenant_hash, seq, metric, ts, seq as f64).await;
        }

        let config = EngineConfig {
            fetch_concurrency: 4,
            ..EngineConfig::default()
        };
        let eng = engine_with_config(store, config).with_get_limiter(Arc::new(
            crate::GetLimiter::new(16).expect("16 permits is valid"),
        ));
        let plans = vec![
            SelectorPlan {
                range_ns: WIDE_RANGE_NS,
                ..window_plan("fanout_metric_a")
            },
            SelectorPlan {
                range_ns: WIDE_RANGE_NS,
                ..window_plan("fanout_metric_b")
            },
        ];
        let eval_window = EvalWindow::Instant { t_ns: BASE_NS };
        let (_source, stats) = eng
            .prefetch(
                tenant_hash,
                &plans,
                &eval_window,
                &[],
                BASE_NS,
                far_deadline(),
            )
            .await
            .expect("prefetch plan-fanout-bound query");

        assert_eq!(
            stats.estimate.segments, 20,
            "expected the padded window to resolve exactly the 20 published \
             segments (no shared name filter to prune by), got {}",
            stats.estimate.segments
        );
        assert_eq!(
            stats.io_shape.service_batches, 5,
            "plan fan-out binds here, not the shared limiter: min(2 distinct \
             matcher sets * 4 promql_fetch_fanout, 16 shared permits) == 8, \
             so 20 segments * 2 matcher sets = 40 GETs is ceil(40 / 8) == 5"
        );
    }

    /// Pins WHERE the shared permit count comes from after ADR-1195: the
    /// `GetLimiter` this engine wired to the fetchers it owns, not a
    /// fetcher-local default. Same shape as the two cases above (2 distinct
    /// matcher sets, default `promql_fetch_fanout` of 8), but the engine's
    /// limiter is replaced with a 4-permit one, well under the plan fan-out
    /// bound of `2 * 8 == 16`: `min(16, 4) == 4`, so 20 segments * 2 matcher
    /// sets = 40 GETs is `ceil(40 / 4) == 10`. Reading the permit count from
    /// the fetcher module's `DEFAULT_MAX_CONCURRENT_GETS` (16) instead --
    /// which is what the pre-ADR-1195 `SegmentFetcher::max_concurrent_gets`
    /// accessor reported for a fetcher nobody had overridden -- would give
    /// `min(16, 16) == 16` and report `ceil(40 / 16) == 3`.
    #[tokio::test]
    async fn service_batches_reads_permits_from_the_engines_shared_limiter() {
        const WIDE_RANGE_NS: i64 = 25 * NS_PER_MIN;
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        for seq in 1..=20u64 {
            let ts = BASE_NS - (21 - seq as i64) * NS_PER_MIN;
            let metric = if seq % 2 == 0 {
                "limiter_metric_a"
            } else {
                "limiter_metric_b"
            };
            publish_metric(&store, tenant_hash, seq, metric, ts, seq as f64).await;
        }

        let eng = engine(store).with_get_limiter(Arc::new(
            crate::GetLimiter::new(4).expect("4 permits is valid"),
        ));
        let plans = vec![
            SelectorPlan {
                range_ns: WIDE_RANGE_NS,
                ..window_plan("limiter_metric_a")
            },
            SelectorPlan {
                range_ns: WIDE_RANGE_NS,
                ..window_plan("limiter_metric_b")
            },
        ];
        let eval_window = EvalWindow::Instant { t_ns: BASE_NS };
        let (_source, stats) = eng
            .prefetch(
                tenant_hash,
                &plans,
                &eval_window,
                &[],
                BASE_NS,
                far_deadline(),
            )
            .await
            .expect("prefetch limiter-bound query");

        assert_eq!(
            stats.estimate.segments, 20,
            "expected the padded window to resolve exactly the 20 published \
             segments (no shared name filter to prune by), got {}",
            stats.estimate.segments
        );
        assert_eq!(
            stats.io_shape.service_batches, 10,
            "the shared limiter binds here: min(2 distinct matcher sets * 8 \
             promql_fetch_fanout, 4 shared permits) == 4, so 20 segments * 2 \
             matcher sets = 40 GETs is ceil(40 / 4) == 10, not the 3 a \
             16-permit fetcher default would report"
        );
    }

    /// Regression for issue #1214's second review round, Finding 2: the
    /// OUTER `buffer_unordered(promql_fetch_fanout)` over distinct plans
    /// admits at most `promql_fetch_fanout` plans at once, so plan capacity
    /// is `promql_fetch_fanout * min(distinct_plans, promql_fetch_fanout)`,
    /// not `promql_fetch_fanout * distinct_plans` -- that formula assumes
    /// every distinct plan runs concurrently, which is only true when
    /// `distinct_plans <= promql_fetch_fanout`. Here `promql_fetch_fanout`
    /// is 1 (`fetch_concurrency` lowered to 1) with THREE distinct matcher
    /// sets, so only one plan's segments are ever in flight: plan capacity
    /// is `1 * min(3, 1) == 1`. The shared `GetLimiter` is built with a
    /// large permit count so the semaphore never binds and the plan-capacity
    /// term is what's under test. 20 segments * 3 distinct matcher sets = 60
    /// GETs at binding concurrency `min(1, 1000) == 1` is 60 batches. The
    /// pre-fix formula (`concurrency * distinct_plans`, uncapped by
    /// `concurrency` itself) would have computed binding concurrency
    /// `min(1 * 3, 1000) == 3` and reported `ceil(60 / 3) == 20`, the raw
    /// segment count, silently dropping the fact that only one plan's
    /// segments ever fetch at a time. Flip `service_fetch_multiplier.min(concurrency)`
    /// in `io_shape_for_resolve` back to plain `service_fetch_multiplier` to
    /// watch the assertion below fail: it would then read 20, not 60.
    #[tokio::test]
    async fn service_batches_caps_plan_capacity_at_outer_fanout_width() {
        const WIDE_RANGE_NS: i64 = 25 * NS_PER_MIN;
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        for seq in 1..=20u64 {
            let ts = BASE_NS - (21 - seq as i64) * NS_PER_MIN;
            let metric = match seq % 3 {
                0 => "capacity_metric_a",
                1 => "capacity_metric_b",
                _ => "capacity_metric_c",
            };
            publish_metric(&store, tenant_hash, seq, metric, ts, seq as f64).await;
        }

        let config = EngineConfig {
            fetch_concurrency: 1,
            ..EngineConfig::default()
        };
        let eng = engine_with_config(store, config).with_get_limiter(Arc::new(
            crate::GetLimiter::new(1000).expect("1000 permits is valid"),
        ));
        let plans = vec![
            SelectorPlan {
                range_ns: WIDE_RANGE_NS,
                ..window_plan("capacity_metric_a")
            },
            SelectorPlan {
                range_ns: WIDE_RANGE_NS,
                ..window_plan("capacity_metric_b")
            },
            SelectorPlan {
                range_ns: WIDE_RANGE_NS,
                ..window_plan("capacity_metric_c")
            },
        ];
        let eval_window = EvalWindow::Instant { t_ns: BASE_NS };
        let (_source, stats) = eng
            .prefetch(
                tenant_hash,
                &plans,
                &eval_window,
                &[],
                BASE_NS,
                far_deadline(),
            )
            .await
            .expect("prefetch three-distinct-matcher-set query");

        assert_eq!(
            stats.estimate.segments, 20,
            "expected the padded window to resolve exactly the 20 published \
             segments (no shared name filter to prune by), got {}",
            stats.estimate.segments
        );
        assert_eq!(
            stats.io_shape.service_batches, 60,
            "outer plan admission binds here, not the shared limiter: \
             min(1 promql_fetch_fanout * min(3 distinct matcher sets, 1 \
             promql_fetch_fanout), 1000 shared permits) == 1, so 20 \
             segments * 3 matcher sets = 60 GETs is ceil(60 / 1) == 60, \
             not the 20 an uncapped plan-capacity term would report"
        );
    }

    /// Regression for issue #1214 (defect found in review of this PR):
    /// dividing TOTAL work by PEAK capacity in one division undercounts
    /// whenever the outer plan fan-out window is not full for the query's
    /// whole duration. Reviewer's case: 3 distinct matcher plans, 1
    /// resolved segment, `promql_fetch_fanout` 2, and a 1000-permit shared
    /// limiter (`GetLimiter::new(1000)`, wired explicitly so the expectation
    /// does not depend on whatever `store_get_concurrency` resolves to on
    /// the host). The pre-fix formula computed one binding concurrency
    /// `min(2 * min(3, 2), 1000) = min(4, 1000) = 4` and divided the total
    /// work (`1 segment * 3 distinct matcher sets = 3` GETs) by it in one
    /// shot: `ceil(3 / 4) == 1`. The real outer `buffer_unordered(2)` admits
    /// only 2 of the 3 plans in its first wave; the third plan is admitted
    /// only after one of the first two finishes, in a second wave -- 2
    /// serial rounds, not 1. The wave-accounted fix computes 2 waves: wave 0
    /// (`active_0 = min(2, 3) = 2`, `capacity_0 = min(2 * 2, 1000) = 4`,
    /// `batches_0 = ceil(1 * 2 / 4) = 1`) and wave 1 (`active_1 = min(2, 1)
    /// = 1`, `capacity_1 = min(2 * 1, 1000) = 2`, `batches_1 = ceil(1 * 1 /
    /// 2) = 1`), summing to 2. Flip `io_shape_for_resolve`'s call site back
    /// to a single `service_batches(segments * service_fetch_multiplier,
    /// min(concurrency * service_fetch_multiplier.min(concurrency),
    /// shared_get_permits))` division to watch the assertion below fail: it
    /// would then read 1, not 2.
    #[tokio::test]
    async fn service_batches_accounts_for_outer_fanout_waves_not_peak_capacity() {
        const WIDE_RANGE_NS: i64 = 25 * NS_PER_MIN;
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        publish_metric(
            &store,
            tenant_hash,
            1,
            "wave_metric_a",
            BASE_NS - NS_PER_MIN,
            1.0,
        )
        .await;

        let config = EngineConfig {
            promql_fetch_fanout: Some(2),
            ..EngineConfig::default()
        };
        let eng = engine_with_config(store, config).with_get_limiter(Arc::new(
            crate::GetLimiter::new(1000).expect("1000 permits is valid"),
        ));
        let plans = vec![
            SelectorPlan {
                range_ns: WIDE_RANGE_NS,
                ..window_plan("wave_metric_a")
            },
            SelectorPlan {
                range_ns: WIDE_RANGE_NS,
                ..window_plan("wave_metric_b")
            },
            SelectorPlan {
                range_ns: WIDE_RANGE_NS,
                ..window_plan("wave_metric_c")
            },
        ];
        let eval_window = EvalWindow::Instant { t_ns: BASE_NS };
        let (_source, stats) = eng
            .prefetch(
                tenant_hash,
                &plans,
                &eval_window,
                &[],
                BASE_NS,
                far_deadline(),
            )
            .await
            .expect("prefetch three-distinct-matcher-set single-segment query");

        assert_eq!(
            stats.estimate.segments, 1,
            "expected the padded window to resolve exactly the 1 published \
             segment (no shared name filter to prune by, since the 3 plans \
             name 3 different metrics), got {}",
            stats.estimate.segments
        );
        assert_eq!(
            stats.io_shape.service_batches, 2,
            "3 distinct matcher plans over a promql_fetch_fanout of 2 admit \
             in 2 waves (2 plans, then 1); wave 0 is ceil(1 * 2 / min(4, \
             1000)) == 1 batch and wave 1 is ceil(1 * 1 / min(2, 1000)) == \
             1 batch, summing to 2 -- not the 1 a single peak-capacity \
             division (ceil(3 / min(4, 1000)) == ceil(3 / 4) == 1) would \
             report"
        );
    }

    /// Issue #1219: `QueryIoShape::unfolded_records_served_from_cache` must be
    /// the EXACT count of commit records a resolve served from the catalog's
    /// local decoded-record cache, read straight from accounting -- never a
    /// `> 0` check, which the deleted `(cache_hits - (cache_misses - 1)) / 2`
    /// pooled-counter inference also passed while reading one too high
    /// whenever a snapshot HEAD exists. Same `QueryEngine` (so the same
    /// `Catalog` and its decoded-record cache persist across both calls),
    /// same window, `record_count` commit records both times: the first
    /// resolve is cold, so its own delta is 0; the second serves every one of
    /// the `record_count` commit records from cache, so its delta is exactly
    /// `record_count`.
    ///
    /// FLIP: change `record_count` from 3 to 4 (one more `publish_metric`
    /// call) to watch the second assertion read 4, not 3 -- the figure
    /// tracks the exact number of commit records the window holds, not a
    /// fixed constant.
    #[tokio::test]
    async fn unfolded_records_served_from_cache_reports_exact_commit_record_serves() {
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        let record_count = 3u64;
        for seq in 1..=record_count {
            let ts = BASE_NS - (record_count as i64 + 1 - seq as i64) * NS_PER_MIN;
            publish_metric(
                &store,
                tenant_hash,
                seq,
                "cache_serve_metric",
                ts,
                seq as f64,
            )
            .await;
        }

        let eng = engine(store);
        let plans = vec![window_plan("cache_serve_metric")];
        let eval_window = EvalWindow::Instant { t_ns: BASE_NS };

        let (_source, cold_stats) = eng
            .prefetch(
                tenant_hash,
                &plans,
                &eval_window,
                &[],
                BASE_NS,
                far_deadline(),
            )
            .await
            .expect("cold prefetch");
        assert_eq!(
            cold_stats.io_shape.unfolded_records_served_from_cache, 0,
            "a cold resolve fetches every commit record it touches, so none is \
             served from cache"
        );

        let (_source, warm_stats) = eng
            .prefetch(
                tenant_hash,
                &plans,
                &eval_window,
                &[],
                BASE_NS,
                far_deadline(),
            )
            .await
            .expect("warm prefetch");
        assert_eq!(
            warm_stats.io_shape.unfolded_records_served_from_cache, record_count,
            "the second resolve over the same window serves every commit \
             record the first one warmed"
        );
    }

    /// Issue #1219, the case the deleted pooled-counter inference got wrong
    /// by one: a tenant WITH a folded snapshot HEAD must not have its decoded
    /// snapshot-HEAD probe inflate `unfolded_records_served_from_cache`. One
    /// sealed hour folds into a snapshot; `record_count` commit records are
    /// published above the watermark in later hours, the only commit records
    /// a resolve of this window ever lists. A first resolve (cold) warms them
    /// and admits the HEAD to the head cache, its own delta 0; a second
    /// resolve at the same `now_ns` (so the HEAD probe is itself a cache hit)
    /// serves all `record_count` recent records from the decoded-record
    /// cache. The figure must read exactly `record_count`, not
    /// `record_count + 1` with the HEAD probe folded in.
    ///
    /// FLIP: add a `record_commit_record_cache_hit()` call to the head-cache
    /// hit branch of `ravel-catalog`'s `read_head` (`snapshot_resolve.rs`,
    /// mirroring the same regression the sibling `ravel-catalog` test
    /// `commit_record_cache_serves_are_counted_exactly_with_a_folded_snapshot_head`
    /// pins directly) to watch the assertion below fail: it would then read
    /// `record_count + 1`.
    #[tokio::test]
    async fn unfolded_records_served_from_cache_excludes_the_folded_head_probe() {
        const NS_PER_HOUR: i64 = 3_600 * NS_PER_SEC;
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        let fold_margin = ravel_catalog::DEFAULT_MAX_FLUSH_LIFETIME_NS
            + ravel_catalog::DEFAULT_CLOCK_SKEW_ALLOWANCE_NS
            + ravel_catalog::DEFAULT_FOLD_SAFETY_MARGIN_NS;

        // One sealed hour, folded into a snapshot (HEAD + one part).
        let sealed_hour = 500_000u32;
        let sealed_created = (i64::from(sealed_hour) + 1) * NS_PER_HOUR - 1_000;
        publish_metric_segment(
            &store,
            tenant_hash,
            1,
            "folded_cache_metric",
            vec![Sample {
                ts_ns: sealed_created - 1_000,
                value: 1.0,
            }],
            sealed_hour,
            sealed_created,
        )
        .await;
        let fold_now = (i64::from(sealed_hour) + 1) * NS_PER_HOUR + fold_margin;
        let fold_backend: Arc<dyn ObjectStoreBackend> = Arc::clone(&store) as Arc<_>;
        let fold_catalog =
            Catalog::new(Arc::clone(&fold_backend), CatalogConfig::default()).expect("catalog");
        fold_catalog
            .fold(
                &tenant_hash,
                Signal::Metrics,
                Uuid::new_v4(),
                fold_now,
                &[],
                None,
            )
            .await
            .expect("fold produces a snapshot HEAD");

        // `record_count` commit records above the watermark, published in
        // later hours: the only listed commit records a resolve of this
        // window ever touches.
        let record_count = 2u32;
        for i in 0..record_count {
            let hour = sealed_hour + 10 + i;
            let created = i64::from(hour) * NS_PER_HOUR + 60 * NS_PER_SEC;
            publish_metric_segment(
                &store,
                tenant_hash,
                2 + u64::from(i),
                "folded_cache_metric",
                vec![Sample {
                    ts_ns: created - 1_000,
                    value: 1.0,
                }],
                hour,
                created,
            )
            .await;
        }
        let now_ns = i64::from(sealed_hour + 10 + record_count) * NS_PER_HOUR + fold_margin;

        // A fresh engine/catalog so both the head cache and the record cache
        // start empty; the same instance across both prefetches so they
        // persist.
        let backend: Arc<dyn ObjectStoreBackend> = Arc::clone(&store) as Arc<_>;
        let catalog =
            Catalog::new(Arc::clone(&backend), CatalogConfig::default()).expect("catalog");
        let eng = QueryEngine::new(Arc::new(catalog), backend, EngineConfig::default());
        let plans = vec![SelectorPlan {
            range_ns: NS_PER_HOUR * i64::from(record_count + 11),
            ..window_plan("folded_cache_metric")
        }];
        let eval_window = EvalWindow::Instant { t_ns: now_ns };

        let (_source, cold_stats) = eng
            .prefetch(
                tenant_hash,
                &plans,
                &eval_window,
                &[],
                now_ns,
                far_deadline(),
            )
            .await
            .expect("cold prefetch over folded tenant");
        assert_eq!(
            cold_stats.io_shape.unfolded_records_served_from_cache, 0,
            "a cold resolve serves no commit record from cache"
        );

        let (_source, warm_stats) = eng
            .prefetch(
                tenant_hash,
                &plans,
                &eval_window,
                &[],
                now_ns,
                far_deadline(),
            )
            .await
            .expect("warm prefetch over folded tenant");
        assert_eq!(
            warm_stats.io_shape.unfolded_records_served_from_cache,
            u64::from(record_count),
            "the two recent commit records are counted; the folded HEAD cache \
             hit must not inflate the figure"
        );
    }

    /// Native-histogram fixture (ADR-0044 finding 2): a 200-bucket sample's
    /// real decompressed footprint (`histogram_value_footprint`, fetcher.rs:
    /// `16 + 200*8` = 1616 bytes of counts alone, before spans/scale/sum)
    /// is already more than 3x the old flat `BYTES_PER_SAMPLE_UPPER_BOUND =
    /// 512` constant. This test fails against that constant and passes only
    /// once the bound is derived from the segment's own value kinds
    /// (`segment_decompressed_bytes_upper_bound`).
    #[tokio::test]
    async fn cost_estimate_is_upper_bound_for_wide_histogram_segment() {
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        let ts = BASE_NS - NS_PER_MIN;
        publish_histogram_metric(&store, tenant_hash, 1, "wide_hist_metric", ts, 200).await;

        let eng = engine(store);
        let plans = vec![window_plan("wide_hist_metric")];
        let eval_window = EvalWindow::Instant { t_ns: BASE_NS };
        let (_source, stats) = eng
            .prefetch(
                tenant_hash,
                &plans,
                &eval_window,
                &[],
                BASE_NS,
                far_deadline(),
            )
            .await
            .expect("prefetch wide histogram");

        assert_estimate_covers_actual("wide histogram segment", &stats);
    }

    /// Catalog-term fixture (ADR-0044 finding 3): a wide window with no
    /// segment published for the queried metric still makes `resolve`
    /// LIST every `(shard, hour)` pair the padded window spans, plus attempt
    /// one snapshot-window HEAD GET before any LIST runs (the window is
    /// non-empty, so `resolve_impl` always tries it first). Pre-fix,
    /// `estimate_cost` had no catalog term at all, so a zero-segment
    /// snapshot always estimated zero requests against this nonzero request
    /// count -- `CostEstimate::divergence`'s `f64::INFINITY` case. A second
    /// gap surfaced once the LIST-only catalog term was added: it missed the
    /// snapshot-window HEAD GET, under-estimating by exactly one request.
    /// This test fails against either gap and passes once
    /// `Catalog::estimated_catalog_requests` (LISTs plus
    /// `SNAPSHOT_WINDOW_REQUESTS_UPPER_BOUND`) is folded into the estimate.
    #[tokio::test]
    async fn cost_estimate_is_upper_bound_for_wide_window_multi_shard_query() {
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        let backend: Arc<dyn ObjectStoreBackend> = store;
        let catalog = Catalog::new(
            Arc::clone(&backend),
            CatalogConfig {
                shard_count: 16,
                ..CatalogConfig::default()
            },
        )
        .expect("catalog");
        let eng = QueryEngine::new(Arc::new(catalog), backend, EngineConfig::default());

        let plans = vec![SelectorPlan {
            matchers: vec![name_matcher("nonexistent_metric")],
            range_ns: 24 * 60 * NS_PER_MIN,
            offset_ns: 0,
            anchor: PlanAnchor::Window,
            count_over_time_pushdown_candidate: false,
        }];
        let eval_window = EvalWindow::Instant { t_ns: BASE_NS };
        let (_source, stats) = eng
            .prefetch(
                tenant_hash,
                &plans,
                &eval_window,
                &[],
                BASE_NS,
                far_deadline(),
            )
            .await
            .expect("prefetch wide window");

        assert_eq!(
            stats.estimate.segments, 0,
            "no segment published for this metric"
        );
        assert_estimate_covers_actual("wide window multi-shard query", &stats);
    }

    /// Two plans that share the same matcher set (`up + up
    /// offset 5m` is exactly this shape -- one selector, two `SelectorPlan`s
    /// that differ only in `offset_ns`) fetch byte-identical results off the
    /// shared snapshot: `fetch_all_samples_and_histograms`'s own doc comment
    /// says the fetch is matchers-only, with no per-plan window trim. Before
    /// the fix, `prefetch`'s per-plan loop called
    /// `fetch_samples_and_histograms_maybe_distributed` once per plan
    /// unconditionally and summed every plan's own `FetchStats` into
    /// `QueryStats.page_stats`, so the second, matcher-identical plan added a
    /// second copy of the same page counts. This test proves the two-plan
    /// case reports the same `page_stats` as the one-plan case, not double.
    #[tokio::test]
    async fn shared_matcher_plans_do_not_double_count_page_stats() {
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        // An incompressible value so the single-sample VAL page falls back to
        // raw f64. Under v7's per-page codec selection (ADR-0092 decision 6) a
        // round value like 1.0 now encodes as a smaller ALP page, which
        // `FetchStats` does not count -- leaving `raw_f64_bytes` zero and the
        // double-count property below vacuous. The only page-kind counter the
        // stats expose is the raw-f64 one, so the fixture must genuinely emit a
        // raw page for "shared plans don't double-count" to have something
        // non-zero to double.
        let incompressible = f64::from_bits(0x4008_9abc_def0_1234);
        publish_metric(
            &store,
            tenant_hash,
            1,
            "metric_a",
            BASE_NS - NS_PER_MIN,
            incompressible,
        )
        .await;

        let eng = engine(Arc::clone(&store));
        let eval_window = EvalWindow::Instant { t_ns: BASE_NS };

        let single_plan = vec![window_plan("metric_a")];
        let (_source, single_stats) = eng
            .prefetch(
                tenant_hash,
                &single_plan,
                &eval_window,
                &[],
                BASE_NS,
                far_deadline(),
            )
            .await
            .expect("single-plan prefetch");
        assert!(
            single_stats.page_stats.raw_f64_bytes > 0,
            "the fixture must actually decode a raw f64 page"
        );

        // Two plans, one matcher set: mirrors `up + up offset 5m`. Real
        // query text can only ever plan 0 or 1 selectors today (see this
        // module's doc comment), so the second plan is built by hand with a
        // distinct `offset_ns`, exactly as a future multi-selector planner
        // would for two references to the same selector.
        let mut plan_b = window_plan("metric_a");
        plan_b.offset_ns = NS_PER_MIN * 5;
        let shared_plans = vec![window_plan("metric_a"), plan_b];
        let (_source, shared_stats) = eng
            .prefetch(
                tenant_hash,
                &shared_plans,
                &eval_window,
                &[],
                BASE_NS,
                far_deadline(),
            )
            .await
            .expect("shared-matcher prefetch");

        assert_eq!(
            shared_stats.page_stats.raw_f64_bytes, single_stats.page_stats.raw_f64_bytes,
            "two plans sharing a matcher set must report the same raw_f64_bytes as one \
             plan, not the per-plan sum"
        );
        assert_eq!(
            shared_stats.page_stats.raw_f64_pages, single_stats.page_stats.raw_f64_pages,
            "two plans sharing a matcher set must report the same raw_f64_pages as one \
             plan, not the per-plan sum"
        );
    }

    /// The ADR-0061 bytes-scanned budget
    /// (`bytes_scanned_exceeded`) is checked against the same shared
    /// `QueryAccounting` handle every plan's fetch charges into
    /// (`fetch_all_samples_and_histograms`). Before the fix, a second plan
    /// with the same matchers as an earlier plan issued its own independent
    /// fetch of the same segments, adding a second real charge against that
    /// handle for bytes the query never scans twice -- so a shared-matcher
    /// query could trip the budget at roughly half the real threshold. This
    /// test sets the budget to exactly the real single-fetch cost and proves
    /// a two-plan, one-matcher query still succeeds under it.
    #[tokio::test]
    async fn shared_matcher_query_does_not_double_charge_bytes_scanned_budget() {
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        publish_metric(
            &store,
            tenant_hash,
            1,
            "metric_a",
            BASE_NS - NS_PER_MIN,
            1.0,
        )
        .await;

        let eval_window = EvalWindow::Instant { t_ns: BASE_NS };

        // Learn the real cost of fetching "metric_a" once, under an
        // unbounded budget.
        let unbounded = engine(Arc::clone(&store));
        let single_plan = vec![window_plan("metric_a")];
        let (_source, single_stats) = unbounded
            .prefetch(
                tenant_hash,
                &single_plan,
                &eval_window,
                &[],
                BASE_NS,
                far_deadline(),
            )
            .await
            .expect("single-plan prefetch");
        let real_bytes = single_stats.accounting.total_s3_bytes();
        assert!(
            real_bytes > 0,
            "the fetch must have scanned some real bytes"
        );

        // A budget bounded at exactly the real single-fetch cost, run
        // against two plans that share "metric_a"'s matcher set.
        let bounded = engine_with_config(
            Arc::clone(&store),
            EngineConfig {
                max_bytes_scanned: ByteLimit::Bounded(real_bytes),
                ..EngineConfig::default()
            },
        );
        let mut plan_b = window_plan("metric_a");
        plan_b.offset_ns = NS_PER_MIN * 5;
        let shared_plans = vec![window_plan("metric_a"), plan_b];
        let result = bounded
            .prefetch(
                tenant_hash,
                &shared_plans,
                &eval_window,
                &[],
                BASE_NS,
                far_deadline(),
            )
            .await;

        assert!(
            result.is_ok(),
            "a shared-matcher query scans exactly the real single-fetch bytes, so it must \
             not trip a budget set at that exact real cost: {:?}",
            result.err()
        );
    }

    /// A segment big enough (above [`crate::fetcher::DEFAULT_WHOLE_OBJECT_THRESHOLD`])
    /// that `open_segment` takes the footer-suffix probe path instead of
    /// folding the whole object into one read: this is the shape where
    /// `plan`, `probe`, and `scan` are three genuinely distinct GETs rather
    /// than the below-threshold case where `probe`/`scan` reuse `plan`'s
    /// already-resident bytes. Values are bit-scrambled (not sequential) so
    /// ALP/delta encoding cannot shrink the object back under threshold.
    async fn publish_wide_metric_segment(
        store: &MemoryStore,
        tenant_hash: TenantHash,
        writer_seq: u64,
        metric: &str,
        series_count: u64,
        samples_per_series: u64,
    ) {
        let hour_bucket = u32::try_from(BASE_NS / (3_600 * NS_PER_SEC)).expect("hour bucket");
        let series: Vec<(&str, Vec<Sample>)> = (0..series_count)
            .map(|i| {
                let id: &'static str = Box::leak(format!("s{i}").into_boxed_str());
                let samples: Vec<Sample> = (0..samples_per_series)
                    .map(|j| {
                        let scramble = i
                            .wrapping_mul(0x9E37_79B9_7F4A_7C15)
                            .wrapping_add(j.wrapping_mul(0xBF58_476D_1CE4_E5B9));
                        Sample {
                            ts_ns: BASE_NS - NS_PER_MIN + j as i64,
                            value: f64::from_bits(
                                0x3FF0_0000_0000_0000 | (scramble & 0x000F_FFFF_FFFF_FFFF),
                            ),
                        }
                    })
                    .collect();
                (id, samples)
            })
            .collect();
        publish_metric_segment_multi(
            store,
            tenant_hash,
            writer_seq,
            metric,
            series,
            hour_bucket,
            BASE_NS,
        )
        .await;
    }

    /// Issue #796, shape 1 (below [`crate::fetcher::DEFAULT_WHOLE_OBJECT_THRESHOLD`]):
    /// one hot commit record, one small segment. `open_segment` folds the
    /// entire object into its one `plan`-phase GET, so `decode_selected`
    /// (`probe`) and the page fetch (`scan`) that follow both run entirely
    /// against bytes already resident in the fetch cache -- zero additional
    /// GETs for either. This is a legitimate, exact shape in its own right
    /// (not every phase issues a request on every query), and it is the
    /// shape that exercises summing phases where two of the four are
    /// all-zero.
    ///
    /// Every number below was captured from a real run against
    /// [`MemoryStore`], not assumed: this is the exact cost of resolving one
    /// hot commit record and opening one below-threshold segment on this
    /// store implementation, pinned so a regression in either the catalog's
    /// resolve path or `open_segment`'s threshold check is caught here
    /// rather than only downstream in #835-style diagnosis.
    #[tokio::test]
    async fn phase_split_below_threshold_segment_pins_exact_per_phase_figures() {
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        publish_metric(
            &store,
            tenant_hash,
            1,
            "metric_a",
            BASE_NS - NS_PER_MIN,
            1.0,
        )
        .await;

        let eng = engine(Arc::clone(&store));
        let eval_window = EvalWindow::Instant { t_ns: BASE_NS };
        let plan = vec![window_plan("metric_a")];
        let (_source, stats) = eng
            .prefetch(
                tenant_hash,
                &plan,
                &eval_window,
                &[],
                BASE_NS,
                far_deadline(),
            )
            .await
            .expect("prefetch");
        let pa = &stats.phase_accounting;

        // resolve: one hot commit record costs exactly 2 GETs + 2 LISTs on
        // `MemoryStore` (`Catalog::resolve_pruned_with_generations`, out of
        // this crate's scope) -- not the naive 1:1 a single record might
        // suggest.
        assert_eq!(pa.resolve.s3_requests(AccountedOp::Get), 2);
        assert_eq!(pa.resolve.s3_requests(AccountedOp::List), 2);
        assert_eq!(pa.resolve.s3_bytes(AccountedOp::Get), 288);

        // plan: exactly one whole-object GET (below threshold), one segment
        // opened.
        assert_eq!(pa.plan.s3_requests(AccountedOp::Get), 1);
        assert_eq!(pa.plan.s3_bytes(AccountedOp::Get), 316);
        assert_eq!(pa.plan.segments_opened, 1);

        // probe and scan: zero further GETs, entirely served from `plan`'s
        // resident bytes.
        assert_eq!(pa.probe.s3_requests(AccountedOp::Get), 0);
        assert_eq!(pa.probe.series_matched, 1);
        assert_eq!(pa.scan.s3_requests(AccountedOp::Get), 0);
        assert_eq!(pa.scan.decompressed_bytes, 16);

        // Sum of phases equals the pooled figure exactly, for requests and
        // bytes, including phases whose counters are all zero.
        let pooled = pa.pooled();
        assert_eq!(pooled.total_s3_requests(), 5, "3 GETs + 2 LISTs");
        assert_eq!(pooled.total_s3_bytes(), 604);
        assert_eq!(
            pooled, stats.accounting,
            "phase_accounting.pooled() must equal the existing pooled QueryStats.accounting field exactly"
        );
    }

    /// Issue #796, shape 2 (above [`crate::fetcher::DEFAULT_WHOLE_OBJECT_THRESHOLD`]):
    /// one hot commit record, one wide segment (150 series x 3000 samples,
    /// bit-scrambled so it cannot compress back under threshold). Here
    /// `plan`, `probe`, and `scan` are three genuinely distinct real GETs --
    /// the footer-suffix probe, the segment catalog fetch, and the page data
    /// read -- so this is the "phases are NOT all equal" shape the resolve
    /// phase's cost does not scale with (a query against a bigger segment
    /// still resolves the same one hot commit record) while plan/probe/scan
    /// do. `scan`'s single GET matches the object count exactly (one
    /// segment, one scan-phase GET), directly exercising the #835 scenario
    /// this split exists to diagnose (attributing per-object scan cost
    /// distinctly from resolve/plan/probe cost).
    #[tokio::test]
    async fn phase_split_above_threshold_segment_has_unequal_phases_and_pins_exact_figures() {
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("acme").hash();
        publish_wide_metric_segment(&store, tenant_hash, 1, "metric_a", 150, 3000).await;

        let eng = engine(Arc::clone(&store));
        let eval_window = EvalWindow::Instant { t_ns: BASE_NS };
        let plan = vec![window_plan("metric_a")];
        let (_source, stats) = eng
            .prefetch(
                tenant_hash,
                &plan,
                &eval_window,
                &[],
                BASE_NS,
                far_deadline(),
            )
            .await
            .expect("prefetch");
        let pa = &stats.phase_accounting;

        assert_eq!(pa.resolve.s3_requests(AccountedOp::Get), 2);
        assert_eq!(pa.resolve.s3_requests(AccountedOp::List), 2);
        assert_eq!(pa.resolve.s3_bytes(AccountedOp::Get), 293);

        assert_eq!(pa.plan.s3_requests(AccountedOp::Get), 1);
        assert_eq!(pa.plan.s3_bytes(AccountedOp::Get), 65536);
        assert_eq!(pa.plan.segments_opened, 1);

        // The whole test rests on this segment taking the ranged path. If a
        // codec change ever shrinks it below the whole-object threshold,
        // `open_segment` reads it in one GET, probe and scan go to zero, and
        // the failure surfaces as four unrelated mismatches instead of one
        // cause. Pin the precondition so it fails as itself.
        let scan_bytes = pa.scan.s3_bytes(AccountedOp::Get);
        assert!(
            scan_bytes > crate::fetcher::DEFAULT_WHOLE_OBJECT_THRESHOLD,
            "fixture must exceed the whole-object threshold or the phase split \
             under test does not happen: scan read {scan_bytes} bytes, threshold {}",
            crate::fetcher::DEFAULT_WHOLE_OBJECT_THRESHOLD
        );

        assert_eq!(pa.probe.s3_requests(AccountedOp::Get), 1);
        assert_eq!(pa.probe.series_matched, 150);

        // The scenario #796 exists for: this segment is one object, and the
        // scan phase issues exactly one GET for it. On a tenant with N
        // objects a predicate-free full scan issues exactly N scan-phase
        // GETs -- this is that claim pinned at N=1.
        assert_eq!(pa.scan.s3_requests(AccountedOp::Get), 1);
        assert_eq!(pa.scan.decompressed_bytes, 7_200_000);

        // Byte figures are bounded proportionally rather than pinned exactly.
        // The property this test exists for is request attribution per phase,
        // and an exact compressed total would report an unrelated encoder
        // change as an accounting regression. A flat floor would be the wrong
        // fix -- one low enough to be safe also passes when a figure counts a
        // fraction of the truth -- so each bound is tied to a known quantity:
        // the scan reads one whole segment, so its wire bytes must be a real
        // fraction of what it decoded, and the probe reads a bounded slice of
        // that same object.
        let decoded = pa.scan.decompressed_bytes;
        assert!(
            scan_bytes > decoded / 8 && scan_bytes < decoded,
            "scan wire bytes {scan_bytes} must be a compressed fraction of the \
             {decoded} bytes decoded, not a fraction of one object's worth"
        );
        let probe_bytes = pa.probe.s3_bytes(AccountedOp::Get);
        assert!(
            probe_bytes > 0 && probe_bytes < scan_bytes / 100,
            "probe reads a small slice of the object the scan reads whole: \
             probe {probe_bytes} vs scan {scan_bytes}"
        );

        assert!(
            pa.plan.s3_requests(AccountedOp::Get) != pa.resolve.s3_requests(AccountedOp::Get)
                || probe_bytes != scan_bytes,
            "this shape must have at least one pair of unequal phases"
        );

        let pooled = pa.pooled();
        assert_eq!(pooled.total_s3_requests(), 5 + 2, "5 GETs + 2 LISTs");
        assert_eq!(
            pooled.total_s3_bytes(),
            293 + 65536 + probe_bytes + scan_bytes,
            "pooled bytes must equal the phase-wise sum exactly, whatever the encoder produced"
        );
        assert_eq!(
            pooled, stats.accounting,
            "phase_accounting.pooled() must equal the existing pooled QueryStats.accounting field exactly"
        );
    }
}

/// The bare convenience wrappers ([`QueryEngine::instant`],
/// [`QueryEngine::range`], [`QueryEngine::resolve_series`]) hand back the same
/// [`Coverage`] their `_with_stats` sibling's [`QueryStats`] yields, for the
/// identical inputs (ADR-0071 "partial results are consent-gated and
/// envelope-visible" amendment, decision 4).
///
/// Flip-line proof: replace any wrapper's `Coverage::from_stats(&stats)` with a
/// hardcoded `Coverage::Complete` and the partial case below fails; drop the
/// pairing entirely and the module does not compile.
#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod coverage_wrapper_tests {
    use std::sync::Arc;

    use async_trait::async_trait;
    use ravel_catalog::{Catalog, CatalogConfig};
    use ravel_object_store::memory::MemoryStore;
    use ravel_promql::MatchOp;
    use ravel_proto::queryfrag::v1 as pb;
    use ravel_types::TenantId;
    use ravel_types::accounting::QueryAccountingSnapshot;

    use super::*;
    use crate::distrib::client::{DistribError, SliceFetcher, SliceResponse};
    use crate::distrib::{Federation, RemoteCluster};

    const REMOTE: &str = "eu-west";
    const WINDOW_END_NS: i64 = 1_000_000_000_000;
    const DEADLINE: Duration = Duration::from_secs(30);

    /// A remote whose every fetch fails at the transport. With
    /// `skip_unavailable = true` the coordinator skips it, so the query
    /// succeeds with `stats.partial = true` and one redacted warning.
    struct UnavailableFetcher;

    #[async_trait]
    impl SliceFetcher for UnavailableFetcher {
        async fn fetch(&self, _request: pb::FetchRequest) -> Result<SliceResponse, DistribError> {
            Err(DistribError::Transport("connection refused".to_string()))
        }
    }

    /// A healthy remote that contributes nothing: the query stays complete.
    struct EmptyFetcher;

    #[async_trait]
    impl SliceFetcher for EmptyFetcher {
        async fn fetch(&self, _request: pb::FetchRequest) -> Result<SliceResponse, DistribError> {
            Ok(SliceResponse {
                scalar: Vec::new(),
                histogram: Vec::new(),
                partials: Vec::new(),
                accounting: QueryAccountingSnapshot::default(),
                stats: FetchStats::default(),
                series_returned: 0,
                samples_returned: 0,
                status: pb::status::Code::Ok,
                status_message: String::new(),
                carried_abandoned_spend: false,
                timing: crate::distrib::client::SliceTiming::default(),
            })
        }
    }

    /// An engine over an empty local tenant plus one `skip_unavailable` remote,
    /// either healthy (`available = true`, coverage complete) or dead
    /// (`available = false`, coverage partial). The local side carries no data,
    /// so the coverage under test comes only from the federation fan-out.
    fn engine(available: bool) -> QueryEngine {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let catalog =
            Arc::new(Catalog::new(store.clone(), CatalogConfig::default()).expect("catalog"));
        let fetcher: Arc<dyn SliceFetcher> = if available {
            Arc::new(EmptyFetcher)
        } else {
            Arc::new(UnavailableFetcher)
        };
        let federation = Federation::new(vec![RemoteCluster {
            name: REMOTE.to_string(),
            fetcher,
            tenant: None,
            skip_unavailable: true,
            soft_timeout: Duration::from_secs(5),
        }]);
        QueryEngine::new(catalog, store, EngineConfig::default())
            .with_federation(Arc::new(federation))
    }

    fn tenant() -> TenantHash {
        TenantId::new("tenant-260".to_string()).hash()
    }

    fn matchers() -> Vec<LabelMatcher> {
        vec![LabelMatcher {
            name: METRIC_NAME_LABEL.to_string(),
            op: MatchOp::Eq,
            value: "m".to_string(),
        }]
    }

    /// Coverage the fan-out reports for `available`, read off the stats-carrying
    /// wrapper. The bare wrappers are asserted equal to this, so the assertion
    /// is a parity check against the existing source of truth rather than a
    /// restatement of `Coverage::from_stats`.
    fn expected(available: bool) -> Coverage {
        if available {
            Coverage::Complete
        } else {
            Coverage::Partial {
                skipped: vec![format!(
                    "remote cluster {REMOTE} unavailable; results are partial"
                )],
            }
        }
    }

    async fn assert_instant_parity(available: bool) {
        let engine = engine(available);
        let t_ms = WINDOW_END_NS / 1_000_000;
        let (_value, stats) = engine
            .instant_with_stats(tenant(), "m", t_ms, &[], WINDOW_END_NS, DEADLINE)
            .await
            .expect("instant_with_stats");
        let (_value, coverage) = engine
            .instant(tenant(), "m", t_ms, &[], WINDOW_END_NS, DEADLINE)
            .await
            .expect("instant");
        assert_eq!(coverage, Coverage::from_stats(&stats));
        assert_eq!(coverage, expected(available));
    }

    async fn assert_range_parity(available: bool) {
        let engine = engine(available);
        let end_ms = WINDOW_END_NS / 1_000_000;
        let start_ms = end_ms - 60_000;
        let (_value, stats) = engine
            .range_with_stats(
                tenant(),
                "m",
                start_ms,
                end_ms,
                15_000,
                &[],
                WINDOW_END_NS,
                DEADLINE,
            )
            .await
            .expect("range_with_stats");
        let (_value, coverage) = engine
            .range(
                tenant(),
                "m",
                start_ms,
                end_ms,
                15_000,
                &[],
                WINDOW_END_NS,
                DEADLINE,
            )
            .await
            .expect("range");
        assert_eq!(coverage, Coverage::from_stats(&stats));
        assert_eq!(coverage, expected(available));
    }

    async fn assert_resolve_series_parity(available: bool) {
        let engine = engine(available);
        let window = TimeRange {
            start_ns: 0,
            end_ns: WINDOW_END_NS,
        };
        let (_series, stats) = engine
            .resolve_series_with_stats(tenant(), &matchers(), window, &[], WINDOW_END_NS, DEADLINE)
            .await
            .expect("resolve_series_with_stats");
        let (_series, coverage) = engine
            .resolve_series(tenant(), &matchers(), window, &[], WINDOW_END_NS, DEADLINE)
            .await
            .expect("resolve_series");
        assert_eq!(coverage, Coverage::from_stats(&stats));
        assert_eq!(coverage, expected(available));
    }

    #[tokio::test]
    async fn instant_reports_complete_coverage_matching_its_stats() {
        assert_instant_parity(true).await;
    }

    #[tokio::test]
    async fn instant_reports_partial_coverage_matching_its_stats() {
        assert_instant_parity(false).await;
    }

    #[tokio::test]
    async fn range_reports_complete_coverage_matching_its_stats() {
        assert_range_parity(true).await;
    }

    #[tokio::test]
    async fn range_reports_partial_coverage_matching_its_stats() {
        assert_range_parity(false).await;
    }

    #[tokio::test]
    async fn resolve_series_reports_complete_coverage_matching_its_stats() {
        assert_resolve_series_parity(true).await;
    }

    #[tokio::test]
    async fn resolve_series_reports_partial_coverage_matching_its_stats() {
        assert_resolve_series_parity(false).await;
    }

    /// A remote that answered folds its spend into the query's accounting,
    /// which the coordinator's estimate over its own snapshot does not cover,
    /// so the instant, range and discovery paths all say the estimate excludes
    /// spend. A remote skipped without answering folds nothing, so the same
    /// three report false.
    ///
    /// FLIP: dropping `spend_folded |= outcome.spend_folded` in
    /// `federate_scalar` fails the instant and range assertions.
    #[tokio::test]
    async fn estimate_excludes_spend_only_when_a_remote_answered() {
        for available in [true, false] {
            let engine = engine(available);
            let end_ms = WINDOW_END_NS / 1_000_000;
            let (_value, instant) = engine
                .instant_with_stats(tenant(), "m", end_ms, &[], WINDOW_END_NS, DEADLINE)
                .await
                .expect("instant_with_stats");
            let (_value, range) = engine
                .range_with_stats(
                    tenant(),
                    "m",
                    end_ms - 60_000,
                    end_ms,
                    15_000,
                    &[],
                    WINDOW_END_NS,
                    DEADLINE,
                )
                .await
                .expect("range_with_stats");
            let window = TimeRange {
                start_ns: 0,
                end_ns: WINDOW_END_NS,
            };
            let (_series, discovery) = engine
                .resolve_series_with_stats(
                    tenant(),
                    &matchers(),
                    window,
                    &[],
                    WINDOW_END_NS,
                    DEADLINE,
                )
                .await
                .expect("resolve_series_with_stats");
            for (path, stats) in [
                ("instant", &instant),
                ("range", &range),
                ("discovery", &discovery),
            ] {
                assert_eq!(
                    stats.estimate_excludes_spend, available,
                    "{path}, remote available = {available}"
                );
            }
        }
    }
}

/// ADR-1195: `QueryEngine::new` builds one process-shareable `GetLimiter` and
/// wires it to every fetcher it owns; `with_get_limiter` replaces it on all of
/// them at once, for a process sharing one limiter across engines.
#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod get_limiter_tests {
    use ravel_catalog::{Catalog, CatalogConfig};
    use ravel_object_store::memory::MemoryStore;

    use super::*;

    fn engine(store: Arc<MemoryStore>) -> QueryEngine {
        let backend: Arc<dyn ObjectStoreBackend> = store;
        let catalog =
            Catalog::new(Arc::clone(&backend), CatalogConfig::default()).expect("catalog");
        QueryEngine::new(Arc::new(catalog), backend, EngineConfig::default())
    }

    /// `QueryEngine::new` must wire the SAME limiter `Arc` to both fetchers it
    /// owns, not two equal-but-distinct ones: two independent limiters would
    /// let each fetcher exhaust its own pool while the other sits idle, which
    /// is exactly the multiplication ADR-1195 exists to close.
    #[test]
    fn new_wires_one_shared_limiter_to_both_owned_fetchers() {
        let engine = engine(Arc::new(MemoryStore::new()));
        assert!(Arc::ptr_eq(
            engine.fetcher.get_limiter_for_test(),
            engine.log_fetcher.get_limiter_for_test()
        ));
        assert!(Arc::ptr_eq(
            engine.fetcher.get_limiter_for_test(),
            engine.get_limiter_for_test()
        ));
    }

    /// `with_get_limiter` must replace the limiter on every fetcher the engine
    /// owns, and record the new `Arc` as the engine's own, so a later
    /// `with_get_limiter` call (or another engine sharing this one) still sees
    /// the current limiter rather than the one `new` built privately.
    ///
    /// Three fetchers reach here, not two: RSEG's `fetcher`, RLOG's OWN
    /// whole-object limiter, and RLOG's block-range limiter. Before the
    /// ADR-1195 gap this closes, `log_fetcher`'s own whole-object GETs (the
    /// funnel every RLOG object at or below `block_range_threshold` routes
    /// through, which is the stock `cost-based`-policy ClickBench path) had no
    /// limiter of their own to replace, so a test asserting only the
    /// block-range side could not see that gap.
    #[test]
    fn with_get_limiter_replaces_every_owned_fetcher() {
        let engine = engine(Arc::new(MemoryStore::new()));
        let original = engine.get_limiter_for_test().clone();
        let replacement = Arc::new(GetLimiter::new(4).expect("4 permits is valid"));
        let engine = engine.with_get_limiter(replacement.clone());

        assert!(Arc::ptr_eq(engine.get_limiter_for_test(), &replacement));
        assert!(Arc::ptr_eq(
            engine.fetcher.get_limiter_for_test(),
            &replacement
        ));
        assert!(Arc::ptr_eq(
            engine.log_fetcher.get_limiter_for_test(),
            &replacement
        ));
        assert!(Arc::ptr_eq(
            engine.log_fetcher.block_range_get_limiter_for_test(),
            &replacement
        ));
        assert!(!Arc::ptr_eq(
            engine.fetcher.get_limiter_for_test(),
            &original
        ));
    }

    /// Deliverable 1: `QueryEngine::new` wires the SAME `MemoryBudget` `Arc` to
    /// every fetcher it owns, exactly as it does the `GetLimiter`. One shared
    /// budget is what makes the process-wide fetch-byte ceiling real: two
    /// independent budgets would each admit up to the limit, doubling peak
    /// resident fetch bytes.
    #[test]
    fn new_wires_one_shared_memory_budget_to_both_owned_fetchers() {
        let engine = engine(Arc::new(MemoryStore::new()));
        assert!(Arc::ptr_eq(
            engine.fetcher.memory_budget_for_test(),
            engine.log_fetcher.memory_budget_for_test()
        ));
        assert!(Arc::ptr_eq(
            engine.fetcher.memory_budget_for_test(),
            engine.log_fetcher.block_range_memory_budget_for_test()
        ));
        assert!(Arc::ptr_eq(
            engine.fetcher.memory_budget_for_test(),
            engine.memory_budget_for_test()
        ));
    }

    /// Deliverable 1: `with_memory_budget` replaces the budget on every fetcher
    /// the engine owns (RSEG `fetcher`, RLOG whole-object, RLOG block-range) and
    /// records the new `Arc` as the engine's own, mirroring `with_get_limiter`.
    #[test]
    fn with_memory_budget_replaces_every_owned_fetcher() {
        let engine = engine(Arc::new(MemoryStore::new()));
        let original = engine.memory_budget_for_test().clone();
        let replacement = Arc::new(ravel_memory::MemoryBudget::new(1 << 20));
        let engine = engine.with_memory_budget(replacement.clone());

        assert!(Arc::ptr_eq(engine.memory_budget_for_test(), &replacement));
        assert!(Arc::ptr_eq(
            engine.fetcher.memory_budget_for_test(),
            &replacement
        ));
        assert!(Arc::ptr_eq(
            engine.log_fetcher.memory_budget_for_test(),
            &replacement
        ));
        assert!(Arc::ptr_eq(
            engine.log_fetcher.block_range_memory_budget_for_test(),
            &replacement
        ));
        assert!(!Arc::ptr_eq(
            engine.fetcher.memory_budget_for_test(),
            &original
        ));
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod log_prefetch_deadline_tests {
    use ravel_catalog::{Catalog, CatalogConfig};
    use ravel_commit::publish::RetryPolicy;
    use ravel_commit::record::NewCommitRecord;
    use ravel_commit::{keys, publish, record};
    use ravel_logseg::writer::ObjectIdentity;
    use ravel_logseg::{AttrValue, LogRecord, RlogConfig, RlogWriter, stream_attrs_bytes};
    use ravel_object_store::memory::MemoryStore;
    use ravel_types::TenantId;
    use uuid::Uuid;

    use super::*;

    const NS: i64 = 1_000_000_000;
    const NS_PER_HOUR: i64 = 3_600 * NS;
    const BASE_NS: i64 = 1_700_000_000 * NS;
    const NOW_NS: i64 = BASE_NS + NS_PER_HOUR;
    const QUERY: &str = "count_over_time(ravel_log_lines[1h])";

    /// A reader that trips the exact query deadline before the timer fires
    /// reports the request's deadline, not the engine's configured ceiling.
    #[test]
    fn a_reader_deadline_error_reports_the_request_deadline() {
        let request = Duration::from_secs(5);
        let outcome: Result<Result<(), QueryError>, tokio::time::error::Elapsed> =
            Ok(Err(QueryError::DeadlineExceeded {
                deadline: Duration::from_secs(60),
            }));
        match unify_deadline(outcome, request) {
            Err(QueryError::DeadlineExceeded { deadline }) => assert_eq!(deadline, request),
            other => panic!("expected DeadlineExceeded with the request deadline, got {other:?}"),
        }
    }

    /// Publishes one RLOG object holding three records on one stream, with
    /// its `Signal::Logs` commit record.
    async fn publish_log_segment(store: &MemoryStore, tenant_hash: TenantHash) {
        let resource = vec![(
            "service.name".to_string(),
            AttrValue::Str("api".to_string()),
        )];
        let mut writer = RlogWriter::new(
            RlogConfig::default(),
            ObjectIdentity {
                tenant_hash: tenant_hash.0,
                shard: 0,
                writer_id: [3u8; 16],
                writer_epoch: 1,
                writer_seq: 1,
            },
        );
        for i in 0..3 {
            writer
                .push(LogRecord {
                    stream_id: ravel_types::logstream::log_stream_id(
                        &resource,
                        "scope",
                        "1.0",
                        &[],
                    ),
                    stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
                    ts_ns: BASE_NS + i * NS,
                    observed_ts_ns: BASE_NS + i * NS,
                    severity_num: 9,
                    severity_text: "INFO".into(),
                    body: "x".into(),
                    trace_id: None,
                    span_id: None,
                    flags: 0,
                    attrs: Vec::new(),
                })
                .expect("push log record");
        }
        let object = bytes::Bytes::from(writer.finish().expect("finish rlog"));
        let max_ts = BASE_NS + 2 * NS;
        let commit = record::build(NewCommitRecord {
            tenant_hash,
            signal: Signal::Logs,
            shard: 0,
            writer_id: Uuid::from_bytes([3u8; 16]),
            writer_epoch: 1,
            writer_seq: 1,
            object_size: object.len() as u64,
            content_hash: *blake3::hash(&object).as_bytes(),
            sample_count: 3,
            series_count: 1,
            min_event_ts_ns: BASE_NS,
            max_event_ts_ns: max_ts,
            min_ingest_ts_ns: BASE_NS,
            max_ingest_ts_ns: max_ts,
            segment_format_version: u32::from(ravel_logseg::footer::VERSION),
            created_unix_ns: max_ts,
            ingest_hour_bucket: u32::try_from(max_ts / NS_PER_HOUR).expect("fits u32"),
        })
        .expect("valid logs commit record");
        let data_key = keys::reconstruct_data_key(&commit).expect("data key");
        publish::put_data_object(store, &data_key, object)
            .await
            .expect("put rlog data object");
        publish::publish(store, &commit, &RetryPolicy::default())
            .await
            .expect("publish logs commit record");
    }

    async fn engine_with_one_log_segment() -> (QueryEngine, TenantHash) {
        let store = Arc::new(MemoryStore::new());
        let tenant_hash = TenantId::new("tenant-a".to_string()).hash();
        publish_log_segment(&store, tenant_hash).await;
        let backend: Arc<dyn ObjectStoreBackend> = store;
        let catalog =
            Catalog::new(Arc::clone(&backend), CatalogConfig::default()).expect("catalog");
        let config = EngineConfig {
            deadline: Duration::from_secs(60),
            ..EngineConfig::default()
        };
        (
            QueryEngine::new(Arc::new(catalog), backend, config),
            tenant_hash,
        )
    }

    async fn prefetch_log_selector(
        engine: &QueryEngine,
        tenant_hash: TenantHash,
        eval_deadline: Instant,
    ) -> Result<(MergedSource, QueryStats), QueryError> {
        let t_ms = (BASE_NS + 20 * NS) / 1_000_000;
        let plans = plan_selectors(QUERY, t_ms, t_ms).expect("plans");
        engine
            .prefetch(
                tenant_hash,
                &plans,
                &EvalWindow::Instant {
                    t_ns: BASE_NS + 20 * NS,
                },
                &[],
                NOW_NS,
                QueryDeadline {
                    instant: eval_deadline,
                    wall: WallDeadline {
                        unix_ns: i64::MAX,
                        request: Duration::MAX,
                        instant: tokio::time::Instant::from_std(eval_deadline),
                    },
                },
            )
            .await
    }

    /// The query's deadline is already reached when its log selector fetch
    /// starts, while the fetch's own start plus the engine's 60 s deadline is
    /// still ahead. The fetch must stop at the query's deadline.
    #[tokio::test]
    async fn a_log_fetch_started_late_stops_at_the_query_deadline() {
        let (engine, tenant_hash) = engine_with_one_log_segment().await;
        let query_deadline = Instant::now();
        let Err(err) = prefetch_log_selector(&engine, tenant_hash, query_deadline).await else {
            panic!("the query's deadline is reached before the log fetch starts");
        };
        assert!(
            matches!(err, QueryError::DeadlineExceeded { .. }),
            "expected DeadlineExceeded, got {err:?}"
        );
    }

    /// Control for the test above: the same fixture and selector with a
    /// deadline still ahead fetches the segment and returns its series, so
    /// the refusal above comes from the deadline and nothing else.
    #[tokio::test]
    async fn the_same_log_fetch_succeeds_before_the_query_deadline() {
        let (engine, tenant_hash) = engine_with_one_log_segment().await;
        let (source, _stats) = prefetch_log_selector(
            &engine,
            tenant_hash,
            Instant::now() + Duration::from_secs(3600),
        )
        .await
        .expect("the log fetch runs inside the query's deadline");
        assert_eq!(source.log_series.len(), 1, "one stream, one series");
    }
}

/// ADR-3694 decision 4, whole-series batch amendment, end to end: a PromQL
/// range query over one compacted L1 part whose selected pages exceed the
/// fetch memory limit answers exactly as an unlimited engine does, because the
/// part is fetched one batch of whole series at a time.
#[cfg(test)]
#[allow(clippy::expect_used)]
mod l1_batch_tests {
    use ravel_catalog::{Catalog, CatalogConfig};
    use ravel_commit::keys::commit_key_for_record;
    use ravel_commit::record::{self, NewCommitRecord};
    use ravel_maintain::{
        Bucket, CompactionOutcome, CompactorConfig, FixedClock, PublishOutcome, compact_bucket,
    };
    use ravel_object_store::PutOptions;
    use ravel_object_store::memory::MemoryStore;
    use ravel_segment::{IngestBounds, SegmentIdentity, SegmentWriter, SeriesInput, VERSION_V7};
    use ravel_types::{Label, TenantId};
    use uuid::Uuid;

    use super::*;
    use crate::fetcher::BatchObservation;

    const NS_PER_SEC: i64 = 1_000_000_000;
    const NS_PER_HOUR: i64 = 3_600 * NS_PER_SEC;
    const HOUR: u32 = 472_222;
    const SERIES: usize = 400;
    const SAMPLES: i64 = 360;
    const PERMITS: usize = 16;
    const TENANT: TenantHash = TenantHash([0x3b; 16]);

    fn hour_start() -> i64 {
        i64::from(HOUR) * NS_PER_HOUR
    }

    /// Series `i` is `m{id="i", pick=...}`, picked on every tenth series.
    fn series(i: usize, seed: &mut u64) -> SeriesInput {
        let labels = LabelSet::new(vec![
            Label {
                name: "__name__".to_string(),
                value: "m".to_string(),
            },
            Label {
                name: "id".to_string(),
                value: format!("{i:04}"),
            },
            Label {
                name: "pick".to_string(),
                value: if i.is_multiple_of(10) { "yes" } else { "no" }.to_string(),
            },
        ])
        .expect("labels");
        let series_id = SeriesId::compute(&TenantId::new("t"), "m", &labels).expect("series id");
        let samples = (0..SAMPLES)
            .map(|k| {
                *seed ^= *seed << 13;
                *seed ^= *seed >> 7;
                *seed ^= *seed << 17;
                Sample {
                    ts_ns: hour_start() + k * 10 * NS_PER_SEC,
                    value: (*seed % 1_000_000) as f64 / 3.0,
                }
            })
            .collect();
        SeriesInput {
            series_id,
            labels,
            samples,
        }
    }

    async fn put_l0(store: &MemoryStore, seq: u64, series: Vec<SeriesInput>) {
        let writer_id = Uuid::from_u128(u128::from(seq));
        let identity = SegmentIdentity {
            tenant_hash: TENANT.0,
            shard: 0,
            writer_id: writer_id.to_string(),
            writer_epoch: 1,
            writer_seq: seq,
        };
        let bounds = IngestBounds {
            min_ingest_ts_ns: hour_start(),
            max_ingest_ts_ns: hour_start() + 10,
        };
        let written = SegmentWriter::write(series, identity, bounds).expect("write L0");
        let rec = record::build(NewCommitRecord {
            tenant_hash: TENANT,
            signal: Signal::Metrics,
            shard: 0,
            writer_id,
            writer_epoch: 1,
            writer_seq: seq,
            object_size: written.bytes.len() as u64,
            content_hash: written.summary.blake3,
            sample_count: written.summary.sample_count,
            series_count: written.summary.series_count,
            min_event_ts_ns: written.summary.min_event_ts_ns,
            max_event_ts_ns: written.summary.max_event_ts_ns,
            min_ingest_ts_ns: hour_start(),
            max_ingest_ts_ns: hour_start() + 10,
            segment_format_version: u32::from(VERSION_V7),
            created_unix_ns: hour_start() + i64::try_from(seq).expect("seq"),
            ingest_hour_bucket: HOUR,
        })
        .expect("commit record");
        store
            .put(
                &rec.object_key,
                written.bytes,
                PutOptions::create_if_absent(),
            )
            .await
            .expect("put data object");
        let commit_key = commit_key_for_record(&rec).expect("commit key");
        store
            .put(
                &commit_key,
                record::encode(&rec),
                PutOptions::create_if_absent(),
            )
            .await
            .expect("put commit record");
    }

    /// Two L0 flushes of disjoint halves of the series, compacted into one L1
    /// part.
    async fn l1_tenant() -> Arc<MemoryStore> {
        let store = Arc::new(MemoryStore::new());
        let mut seed = 0x2545_f491_4f6c_dd1du64;
        let mut first: Vec<SeriesInput> = (0..SERIES).map(|i| series(i, &mut seed)).collect();
        let second = first.split_off(SERIES / 2);
        put_l0(&store, 1, first).await;
        put_l0(&store, 2, second).await;
        let outcome = compact_bucket(
            store.as_ref(),
            &FixedClock::new(hour_start() + 3 * NS_PER_HOUR),
            &CompactorConfig::default(),
            &Bucket::new(TENANT, Signal::Metrics, 0, HOUR),
        )
        .await
        .expect("compact_bucket");
        match outcome {
            CompactionOutcome::Compacted { parts, publish } => {
                assert_eq!(parts, 1, "one L1 part");
                assert_eq!(publish, PublishOutcome::Published);
            }
            other => panic!("expected the hour to compact, got {other:?}"),
        }
        store
    }

    /// An engine with the query fan-out above one, `PERMITS` GET permits and,
    /// when `limit` is set, a fetch memory budget of that many bytes. The
    /// fetcher knobs are applied last, since the engine's budget and limiter
    /// setters rebuild its fetcher.
    fn engine(
        store: Arc<MemoryStore>,
        limit: Option<u64>,
        batch_floor: u64,
        probe: Arc<std::sync::Mutex<Vec<BatchObservation>>>,
    ) -> QueryEngine {
        let backend: Arc<dyn ObjectStoreBackend> = store;
        let catalog =
            Catalog::new(Arc::clone(&backend), CatalogConfig::default()).expect("catalog");
        let config = EngineConfig {
            promql_fetch_fanout: Some(4),
            ..EngineConfig::default()
        };
        let mut eng = QueryEngine::new(Arc::new(catalog), backend, config)
            .with_get_limiter(Arc::new(GetLimiter::new(PERMITS).expect("limiter")));
        if let Some(limit) = limit {
            eng = eng.with_memory_budget(Arc::new(ravel_memory::MemoryBudget::new(limit)));
        }
        eng.fetcher = eng
            .fetcher
            .clone()
            .with_whole_object_threshold(0)
            .with_fetch_batch_floor(batch_floor)
            .with_batch_probe(probe);
        eng
    }

    async fn query(eng: &QueryEngine) -> Result<Value, QueryError> {
        let start_ms = hour_start() / 1_000_000;
        eng.range_with_stats(
            TENANT,
            r#"m{pick="yes"}"#,
            start_ms,
            start_ms + 3_600_000,
            60_000,
            &[],
            hour_start() + 3 * NS_PER_HOUR,
            Duration::from_secs(120),
        )
        .await
        .map(|(value, _stats)| value)
    }

    /// One series in ten is selected at the default coalesce gap, and the
    /// part's timestamp section is shorter than the gap, so every batch's
    /// timestamp pages are bridged into one run and the first series' run
    /// bridges into the value section too. Every batch of more than one
    /// series reserves at most `fetch_batch_bytes`; a series over it is a
    /// batch alone.
    #[tokio::test]
    async fn an_l1_part_over_the_fetch_limit_answers_in_batches() {
        let store = l1_tenant().await;
        let reference = query(&engine(Arc::clone(&store), None, 1, Arc::default()))
            .await
            .expect("an unlimited engine answers");
        let reference = format!("{reference:?}");

        // One whole-call reservation, as before the amendment: its peak.
        let probe = Arc::default();
        let whole = engine(Arc::clone(&store), None, u64::MAX, Arc::clone(&probe));
        assert_eq!(
            format!("{:?}", query(&whole).await.expect("answers")),
            reference
        );
        let observed: Vec<BatchObservation> = probe.lock().expect("probe").clone();
        assert_eq!(observed.len(), 1, "one L1 part, fetched as one batch");
        let whole_pages = observed[0].batch_reserved;
        let whole_peak = observed[0].budget_reserved;

        // One byte below that peak: the whole-call reservation refuses.
        let limit = whole_peak - 1;
        let refused = query(&engine(
            Arc::clone(&store),
            Some(limit),
            u64::MAX,
            Arc::default(),
        ))
        .await
        .expect_err("a whole-call reservation over the limit refuses");
        let message = refused.to_string();
        assert!(
            message.contains("fetch memory exhausted"),
            "unbatched at {limit} B: {message}"
        );
        assert!(
            message.contains(&format!("requested {whole_pages} bytes")),
            "the refusal names the whole call's pages: {message}"
        );

        // The same limit, batched: the same answer.
        let probe = Arc::default();
        let batched = engine(Arc::clone(&store), Some(limit), 1, Arc::clone(&probe));
        let answer = query(&batched).await.unwrap_or_else(|e| {
            panic!("a batched fetch at {limit} B answers, got: {e}");
        });
        assert_eq!(
            format!("{answer:?}"),
            reference,
            "the same answer as unlimited"
        );
        let observed: Vec<BatchObservation> = probe.lock().expect("probe").clone();
        let batch_bytes = batched.fetcher.fetch_batch_bytes();
        let sizes: Vec<(usize, u64)> = observed
            .iter()
            .map(|b| (b.series, b.batch_reserved))
            .collect();
        for (i, b) in observed.iter().enumerate() {
            assert!(
                b.series == 1 || b.batch_reserved <= batch_bytes,
                "batch {i}: {} series reserve {} B, over fetch_batch_bytes ({batch_bytes} B)",
                b.series,
                b.batch_reserved
            );
        }
        assert_eq!(
            observed.len(),
            21,
            "(series, reserved B) per batch against {batch_bytes} B: {sizes:?}"
        );
        let batched_pages: u64 = observed.iter().map(|b| b.batch_reserved).sum();
        assert!(
            batched_pages <= whole_pages,
            "the batches reserve {batched_pages} B, the whole call {whole_pages} B"
        );
    }

    /// A batch after the first that the fetch limit refuses fails the whole
    /// statement with `FetchMemoryExhausted`: the batch before it was fetched
    /// and folded, and the query still returns no samples, so batches already
    /// folded never become a partial answer. The batches are sized by the
    /// floor alone, since every limit here sits below `2 * PERMITS` floors;
    /// the limit fits batch 0 with its fold and is one byte short of batch
    /// 1's decoded runs.
    #[tokio::test]
    async fn a_later_batch_over_the_limit_fails_the_statement_with_no_samples() {
        let store = l1_tenant().await;
        let probe = Arc::default();
        let whole = engine(Arc::clone(&store), None, u64::MAX, Arc::clone(&probe));
        query(&whole).await.expect("answers");
        let whole_pages = probe.lock().expect("probe")[0].batch_reserved;
        let floor = whole_pages / 4;

        let probe = Arc::default();
        let fits = engine(
            Arc::clone(&store),
            Some(2 * PERMITS as u64 * floor),
            floor,
            Arc::clone(&probe),
        );
        assert_eq!(fits.fetcher.fetch_batch_bytes(), floor);
        query(&fits).await.expect("a limit of every batch answers");
        let observed: Vec<BatchObservation> = probe.lock().expect("probe").clone();
        let sizes: Vec<u64> = observed.iter().map(|b| b.batch_reserved).collect();
        assert_eq!(observed.len(), 5, "batches: {sizes:?}");
        assert!(
            observed[1].batch_reserved > observed[0].batch_reserved,
            "batch 1 is larger than batch 0: {sizes:?}"
        );
        // A batch reserves its pages, then its decoded runs, then the fold's
        // growth. When batch 1 has its pages, the budget holds the catalog,
        // batch 0's fold and batch 1's pages; one byte short of adding batch
        // 1's decoded runs refuses batch 1 after its GET and before its
        // decode. Batch 0 held the same with its own pages and decoded runs in
        // place of batch 1's, and those are smaller, so it fits.
        let batch_peak = |b: &BatchObservation| b.batch_reserved + b.decoded_len;
        assert!(
            batch_peak(&observed[1]) > batch_peak(&observed[0]),
            "batch 1 holds more than batch 0: {sizes:?}"
        );
        let limit = observed[1].budget_reserved + observed[1].decoded_len - 1;

        let probe = Arc::default();
        let refusing = engine(Arc::clone(&store), Some(limit), floor, Arc::clone(&probe));
        assert_eq!(refusing.fetcher.fetch_batch_bytes(), floor);
        let refused = query(&refusing)
            .await
            .expect_err("batch 1 over the limit fails the statement");
        match refused {
            QueryError::Fetch(FetchError::FetchMemoryExhausted {
                requested,
                limit: refused_limit,
                ..
            }) => {
                assert_eq!(requested, observed[1].decoded_len, "batch 1's decoded runs");
                assert_eq!(refused_limit, limit);
            }
            other => panic!("expected FetchMemoryExhausted, got {other:?}"),
        }
        let seen: Vec<BatchObservation> = probe.lock().expect("probe").clone();
        assert_eq!(
            seen.len(),
            2,
            "batch 0 was fetched and folded, batch 1 fetched and refused"
        );
        assert_eq!(seen[0].batch_reserved, observed[0].batch_reserved);
        assert_eq!(seen[1].batch_reserved, observed[1].batch_reserved);
    }
}
