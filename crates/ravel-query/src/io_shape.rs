//! Per-query I/O shape (issue #1214): the dependency structure between a
//! query's object-store stages, kept separate from `phase_accounting`'s cost
//! split. `phase_accounting` answers "how many requests and bytes did each
//! phase spend"; this module answers "how many of those requests had to run
//! one after another because a later stage needed an earlier stage's bytes
//! to know its own keys." A query can be cheap by [`crate::phase_accounting`]
//! (few requests, few bytes) and still be slow because its requests chain,
//! or expensive by request count and still be fast because every request
//! runs in one parallel round. Neither dimension predicts the other, which is
//! exactly why both are reported.
//!
//! # What is knowable from `ravel-query`, and what is not
//!
//! The per-segment fetch pipeline this crate owns
//! (`SegmentFetcher::open_segment` -> `decode_selected` -> `fetch_pages`,
//! `crate::fetcher`) is visible here, so
//! [`dependency_depth`](QueryIoShape::dependency_depth) reflects it: whether a
//! segment resolves in one whole-object GET (depth 1) or needs a
//! footer-tail-then-dependent-fetch sequence, reported as an upper bound of
//! depth 4 to cover a possible footer-range chase plus the catalog and page
//! fetch stages (`depth_for_object` below),
//! classified structurally from `SegmentRef::object_size` against
//! `SegmentFetcher::whole_object_threshold`, the same size test `open_segment`
//! itself branches on. This mirrors `CostEstimate`'s existing convention: an
//! upper envelope, not a per-request trace, because tracing the real request
//! graph would require instrumenting every private call inside the fetch
//! pipeline for a benefit this structural classification already gets from a
//! field the snapshot already carries.
//!
//! What is NOT knowable from this crate: the catalog snapshot resolve's own
//! internal dependency chain (`Catalog::resolve_pruned_with_generations` and
//! the snapshot-window HEAD-then-part-GET sequence it can take) lives
//! entirely inside `ravel-catalog`, which this task's scope excludes editing.
//! [`dependency_depth`] therefore reports only the segment-fetch chain's
//! depth; the true end-to-end depth (resolve's own chain, however deep,
//! prefixed to the segment-fetch chain) can only be equal to or greater than
//! what is reported here. Likewise LIST pagination is entirely internal to
//! `ravel-catalog`'s per-shard bounded listing (`Catalog::list_shard_hours`):
//! [`list_page_depth`](QueryIoShape::list_page_depth) reports the resolve
//! phase's total LIST request count as an upper-bound serial depth, because
//! this crate cannot see whether two shards' LIST pages actually ran
//! concurrently with each other or serially -- only that they happened.
//!
//! # Fields
//!
//! - [`dependency_depth`](QueryIoShape::dependency_depth): the longest chain
//!   of object-store stages, across every segment this query opened, where a
//!   stage needs a previous stage's bytes to know its own keys. Four
//!   independent segment GETs report depth 1 (they run concurrently, none
//!   depends on another); a segment whose footer read is followed by a
//!   dependent catalog fetch and a dependent page fetch reports depth 4, an
//!   upper bound covering a possible footer-range chase this crate cannot
//!   rule out from `object_size` alone (see `depth_for_object`).
//! - [`list_page_depth`](QueryIoShape::list_page_depth): serial LIST pages,
//!   recorded separately from `dependency_depth` because pagination
//!   (`Catalog::list_shard_hours`) and the GET dependency chain are different
//!   object-store mechanisms with different causes.
//! - [`service_batches`](QueryIoShape::service_batches): a deterministic
//!   model figure for the serial service rounds this query's per-segment
//!   fan-out needs, under a wave-synchronous model of the nested fan-out
//!   (`crates/ravel-query/src/engine.rs`) with three levels of admission,
//!   all of which bound the round count:
//!   1. the OUTER `buffer_unordered(promql_fetch_fanout)` over distinct
//!      matcher plans (`distinct_plans_by_matcher`), which admits at most
//!      `promql_fetch_fanout` plans at once -- never
//!      `service_fetch_multiplier` plans, however many distinct matcher sets
//!      the query has;
//!   2. each admitted plan's own INNER
//!      `buffer_unordered(promql_fetch_fanout)` over that plan's segments;
//!   3. the one [`crate::GetLimiter`] the engine shares across every fetcher
//!      it owns (ADR-1195), sized by the resolved
//!      `EngineConfig::store_get_concurrency` (see "GET concurrency" in
//!      docs/query-engine.md), which every GET from every plan passes
//!      through regardless of which plan or segment issued it.
//!
//!   Within a single wave, `batches_w` (defined below) is a lower bound on
//!   that wave's own serial rounds: the OUTER `buffer_unordered`'s binding
//!   capacity for that wave is `capacity_w`, and a wave cannot service more
//!   than `capacity_w` requests per round, so it cannot finish in fewer than
//!   `batches_w` rounds. But `service_batches` sums `batches_w` across
//!   waves, and that sum is a model figure, not a bound in either direction,
//!   because the OUTER `buffer_unordered` is a SLIDING window, not a
//!   wave-synchronous one: as soon as one admitted plan finishes, the next
//!   plan is admitted immediately, without waiting for its siblings, so a
//!   later wave's work can start -- and finish -- before an earlier wave's
//!   is done. Concretely, in this function's own inputs: 18 distinct matcher
//!   plans of one segment each, an outer fan-out width of 17, and 16 shared
//!   permits. Wave 0 admits 17 plans, 17 requests against a capacity of
//!   `min(17 * 17, 16) = 16`, so `ceil(17 / 16) = 2` batches; wave 1 admits
//!   the last plan, 1 request, 1 batch; the summed model reports 3. The real
//!   scheduler drains all 18 requests through the 16 permits in two rounds,
//!   because the last plan's request is admitted into the round that clears
//!   wave 0's one leftover request, so the model is one round too many. The same sliding window can also undercount: a model that
//!   assumed the whole outer window empties and refills together
//!   (`ceil(segment_count * service_fetch_multiplier /
//!   min(promql_fetch_fanout * min(service_fetch_multiplier,
//!   promql_fetch_fanout), shared_get_permits))`, dividing TOTAL work by
//!   PEAK capacity) reports `ceil(3 / 4) = 1` round for 3 distinct plans, 1
//!   segment each, `promql_fetch_fanout` 2, and a 1000-permit limiter
//!   (peak capacity `min(2 * 2, 1000) = 4`), but plans 1 and 2 admit
//!   together in the first round and plan 3 only after one of them
//!   finishes, in a second round -- the real scheduler needs at least 2.
//!   `service_batches` is therefore a deterministic model figure: identical
//!   work always produces the same number, which makes it comparable across
//!   queries and useful for spotting a regression in fan-out width or
//!   permit sizing, but the cross-wave sum is neither an upper nor a lower
//!   bound on the rounds the real scheduler takes.
//!
//!   So this figure is computed per WAVE of the outer fan-out instead of
//!   once over the total: `waves = ceil(service_fetch_multiplier /
//!   promql_fetch_fanout)`. For 0-based wave `w`, `active_w =
//!   min(promql_fetch_fanout, service_fetch_multiplier - w *
//!   promql_fetch_fanout)` is the count of distinct plans admitted in that
//!   wave, `capacity_w = min(promql_fetch_fanout * active_w,
//!   shared_get_permits)` is that wave's binding concurrency, and `batches_w
//!   = ceil(segment_count * active_w / capacity_w)` is the serial rounds
//!   that wave alone needs (a true lower bound on that wave in isolation).
//!   `service_batches` sums `batches_w` over every wave: the outer stream
//!   never admits a plan from wave `w + 1` until wave `w`'s plans have all
//!   been admitted (though not necessarily finished -- see the
//!   counterexample above), so the sum is a deterministic model of the
//!   nested fan-out, not a bound on the true round count in either
//!   direction once more than one wave is involved.
//!
//!   Reviewer's case above: 2 waves. Wave 0: `active_0 = min(2, 3) = 2`,
//!   `capacity_0 = min(2 * 2, 1000) = 4`, `batches_0 = ceil(1 * 2 / 4) = 1`.
//!   Wave 1: `active_1 = min(2, 1) = 1`, `capacity_1 = min(2 * 1, 1000) =
//!   2`, `batches_1 = ceil(1 * 1 / 2) = 1`. Sum: 2, matching the real
//!   schedule. 64 segments, `promql_fetch_fanout` 8, 2 distinct matcher
//!   sets, and 16 shared permits: one wave (`ceil(2 / 8) = 1`), `active_0 =
//!   2`, `capacity_0 = min(16, 16) = 16`, `batches_0 = ceil(128 / 16) = 8`.
//!   `promql_fetch_fanout` 1 with 3 distinct matcher sets, 20 segments, and
//!   1000 permits: three waves (`ceil(3 / 1) = 3`), each `active_w = 1`,
//!   `capacity_w = min(1, 1000) = 1`, `batches_w = ceil(20 / 1) = 20`, sum
//!   60. A single-plan query (`service_fetch_multiplier == 1`) always has
//!   exactly one wave with `active_0 = 1`, so it reduces to
//!   `ceil(segment_count / min(promql_fetch_fanout, shared_get_permits))`,
//!   the same figure the un-waved formula already gave for that case.
//! - [`unfolded_segments_resolved`](QueryIoShape::unfolded_segments_resolved):
//!   the EXACT count of segments this query's resolve took from the recent
//!   (unfolded) listing path (`SegmentOrigin::Recent`) rather than a folded
//!   snapshot part. Exact, not estimated, because it gates a downstream
//!   fold-benefit decision that an approximation would silently corrupt. A
//!   SEGMENT count, not a commit-record count: `SegmentOrigin` is parallel to
//!   `Snapshot::segments` (one entry per resolved `SegmentRef`), and one L1
//!   compaction record can produce several `SegmentRef` parts
//!   (`SegmentLevel::L1`'s `part_index`s) that all inherit that record's
//!   `Recent` origin. The two counts coincide for L0 (one commit record names
//!   one segment) and diverge for a multi-part L1 compaction, where this
//!   figure counts every part. `ravel-query` cannot recover the underlying
//!   record count from `SegmentOrigin` alone -- the field is named, and
//!   documented, for the quantity it actually counts.
//! - [`plan_class`](QueryIoShape::plan_class): decided before any segment is
//!   opened, from the query's shape and the resolve's own pruning outcome.
//! - [`unfolded_records_served_from_cache`](QueryIoShape::unfolded_records_served_from_cache):
//!   the EXACT count of COMMIT RECORDS this query's resolve found already
//!   resident in its resolve-wide cache lookup before any record GET
//!   (`QueryAccountingSnapshot::commit_record_cache_hits`), read straight
//!   from accounting, never inferred from the pooled cache counters. That
//!   lookup is the whole of it: a record served afterwards through
//!   `resolve_min_token`'s own cache lookup is not counted, nor are the
//!   records an attempt abandoned to `SnapshotInvalidated` had warmed. The
//!   counter's contract in `ravel-types` states both exclusions and is the
//!   normative description.
//!   A RECORD count, not a segment count, diverging from
//!   `unfolded_segments_resolved` by its own mechanism rather than by the L1
//!   part expansion described above, and in the opposite direction: the
//!   listing window is padded by `max_ingest_lag_ns` and runs to the current
//!   hour regardless of the query's end, so a resolve prewarms buckets its
//!   range never touches and `include_l0_if_overlaps` drops those records
//!   afterwards -- on a live tenant a narrow range counts records from hours
//!   that contribute no segment at all. The figure exists to be the
//!   numerator of a cold-resolve fraction (records served from cache over
//!   records the resolve touched), not a segment total.
//!
//! # Measured shape and report-only budgets (ADR-5060 decision 7)
//!
//! [`statement_io_shape`] builds a second, measured view from a statement's
//! per-phase accounting over every attempt it ran: requests by kind, wire
//! bytes, retried and fallback requests, dependency depth, serial LIST pages
//! and service batches, per phase and in total ([`StatementIoShape`]).
//! [`IoShapeReport`] compares the totals with [`IoBudgets`] and lists every
//! budget passed. Nothing refuses or truncates a statement on it.
//! docs/query-engine.md, "Report-only I/O budgets", defines each figure.
//!
//! # Tests
//!
//! Unit tests live in this module (`tests` submodule below) and exercise
//! [`IoShapeCounts`] directly: they construct chained versus parallel
//! recording sequences and assert on the resulting [`IoShapeCounts`], with no
//! dependency on a live catalog or object store.

use ravel_catalog::SegmentOrigin;
use ravel_types::accounting::AccountedOp;

use crate::config::{IoBudgetConfig, RequestLimit};
use crate::phase_accounting::{PhaseAccountingSnapshot, QueryPhase};

/// Coarse pre-execution classification of a query's expected access pattern,
/// decided once, before any segment is opened.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlanClass {
    /// No page fetch: a labels/label-values/series discovery query, which
    /// opens and catalog-decodes segments but never reaches
    /// `fetch_pages`.
    MetadataOnly,
    /// The resolve's postings-based pruning excluded at least one
    /// snapshot-sourced segment (`Snapshot::segments_pruned > 0`): the fetch
    /// touches a strict subset of the window's listed segments.
    SelectiveIndexed,
    /// Every listed segment in the resolved window is opened: no pruning
    /// narrowed the set (or none was possible for this query shape).
    ExhaustiveScan,
    /// The lane's own resolve carries no signal this crate can use to tell
    /// a pruned fetch from a full scan (the log lane's `resolve_unadmitted`
    /// call always passes `name_filter: None`, so `Snapshot::segments_pruned`
    /// is structurally always 0 for it, regardless of whether the resolved
    /// window is actually narrow). Reporting `ExhaustiveScan` here would be
    /// fabricated: this lane genuinely does not know, and the honest
    /// classification says so rather than defaulting to the most severe
    /// value. See [`merge_plan_class`] for how this ranks against a lane
    /// that DOES know.
    Unclassified,
}

impl PlanClass {
    /// Stable lowercase-snake-case name, matching `QueryPhase::name`'s
    /// rendering convention for the JSON surface.
    pub fn name(self) -> &'static str {
        match self {
            PlanClass::MetadataOnly => "metadata_only",
            PlanClass::SelectiveIndexed => "selective_indexed",
            PlanClass::ExhaustiveScan => "exhaustive_scan",
            PlanClass::Unclassified => "unclassified",
        }
    }
}

/// Recorded per query: the dependency shape of its object-store I/O,
/// alongside (never instead of) `phase_accounting`'s request/byte cost split.
/// See the module docs above for what each field means and its known
/// limitations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueryIoShape {
    pub dependency_depth: u32,
    pub list_page_depth: u32,
    pub service_batches: u32,
    pub unfolded_segments_resolved: u64,
    /// EXACT count of commit records this query's resolve found already
    /// resident in its resolve-wide cache lookup before any record GET
    /// (`QueryAccountingSnapshot::commit_record_cache_hits`), read straight
    /// from accounting for the resolve(s) this query ran. A RECORD count,
    /// not a segment count -- see the module docs' entry of the same name
    /// for why a padded listing window makes the two diverge on a live
    /// tenant, and the counter's own contract in `ravel-types` for the two
    /// serves it leaves out. Meant as the numerator of a cold-resolve
    /// fraction, not a segment total.
    pub unfolded_records_served_from_cache: u64,
    pub plan_class: PlanClass,
}

impl Default for QueryIoShape {
    /// `PlanClass` has no natural zero value, but `Default` is also what a
    /// lane that never ran (no metric selector in a log-only query, or vice
    /// versa) contributes before [`merge_plan_class`] combines it with the
    /// lane that did run. `MetadataOnly` is the correct identity for that
    /// merge -- it never outranks a real lane's classification -- whereas
    /// `ExhaustiveScan` would wrongly force every literal-only query (no
    /// storage touched at all) to report the plan class of a full scan.
    fn default() -> Self {
        QueryIoShape {
            dependency_depth: 0,
            list_page_depth: 0,
            service_batches: 0,
            unfolded_segments_resolved: 0,
            unfolded_records_served_from_cache: 0,
            plan_class: PlanClass::MetadataOnly,
        }
    }
}

/// Combines two lanes' plan classes (a federated query can run a metrics
/// lane and a log lane, each independently classified) into the single
/// value `QueryIoShape` reports. Ranked: `MetadataOnly` (0) < `Unclassified`
/// (1) < `SelectiveIndexed` (2) < `ExhaustiveScan` (3), most severe wins.
/// `Unclassified` sits strictly between the never-ran identity and either
/// real scan classification: a lane that genuinely resolved segments but
/// cannot say whether pruning narrowed them is worse than a lane that never
/// touched storage, but merging it against a lane that DID classify itself
/// must never silently promote a real `SelectiveIndexed` result up to
/// `ExhaustiveScan` -- that would be exactly the fabrication this value
/// exists to avoid. This is the same conservative direction as
/// `CostEstimate`'s upper-envelope convention otherwise: if either lane
/// touched an unpruned full window, the combined figure says so rather than
/// averaging it away against a lane that pruned well.
pub fn merge_plan_class(a: PlanClass, b: PlanClass) -> PlanClass {
    fn rank(c: PlanClass) -> u8 {
        match c {
            PlanClass::MetadataOnly => 0,
            PlanClass::Unclassified => 1,
            PlanClass::SelectiveIndexed => 2,
            PlanClass::ExhaustiveScan => 3,
        }
    }
    if rank(a) >= rank(b) { a } else { b }
}

/// Structural `dependency_depth` classification for one segment's fetch
/// pipeline, from the same size test `SegmentFetcher::open_segment` branches
/// on. A segment strictly between 0 and the whole-object threshold resolves
/// everything (footer, catalog, pages) from its first GET: depth 1, no later
/// stage depends on this one's output to name its own keys.
///
/// Every other case reports depth 4, as an upper bound rather than a single
/// true value, because this function only has `(object_size,
/// whole_object_threshold)` to go on and `open_segment`'s real chain past
/// the whole-object branch can stack up to four dependent stages, each
/// needing the previous stage's bytes to know its own keys
/// (`crate::fetcher`):
/// 1. **Footer tail**: a `GetRange::Suffix` (size unknown) or a tail
///    `GetRange::Range` (size known but over threshold) guess at the
///    footer (`SegmentFetcher::open_segment`).
/// 2. **`FooterOutcome::NeedRange` chase**: only when the tail guess didn't
///    reach far enough back to cover the real footer, a second dependent
///    GET at the exact offset the first GET's bytes revealed
///    (`open_segment`).
/// 3. **Catalog `ensure_ranges`**: `decode_selected` fetches LABEL_DICT /
///    SERIES_IDS / SERIES_META (or the sparse SERIES_IDX / chunked variant)
///    from the offsets the footer named; these sections sit at the object
///    front, never inside the footer-tail bytes already in hand, so this is
///    a separate dependent GET whenever the footer stage's regions don't
///    already cover them.
/// 4. **Page `ensure_ranges`**: `fetch_pages` fetches the run page ranges the
///    catalog decode just named; same reasoning, a separate dependent GET
///    unless already covered.
///
/// Stage 1 always runs; stages 2-4 are each conditional on whether an
/// earlier GET's bytes happen to already cover the next stage's ranges
/// (`FetchedRegions::covers`), which this function cannot observe from
/// `object_size` alone. Reporting the upper bound (4) rather than an
/// optimistic count matches the module's existing "never underestimate"
/// convention (see `CostEstimate`'s upper envelope): a chain this function
/// undercounts would silently understate how serial a query's fetch plan
/// is, which is the failure mode this field exists to surface.
///
/// This also ignores in-memory region reuse and cache warmth by design: a
/// fully-cached large segment still reports its structural depth, because
/// the *plan* has that many dependent stages even when a cache absorbs one.
pub fn depth_for_object(object_size: u64, whole_object_threshold: u64) -> u32 {
    if object_size != 0 && object_size <= whole_object_threshold {
        1
    } else {
        4
    }
}

/// Counts `SegmentOrigin::Recent` entries: segments this resolve took from
/// the recent (unfolded) listing path rather than a folded snapshot part.
/// `origins` is parallel to `Snapshot::segments` (one entry per resolved
/// `SegmentRef`), so this counts SEGMENTS, not commit records -- see the
/// module docs' `unfolded_segments_resolved` entry for when a segment and its
/// underlying record diverge (a multi-part L1 compaction).
///
/// Deliberately excludes `SegmentOrigin::SealedBelowWatermark` (already
/// folded: the quantity this figure gates is unfolded exposure, and a sealed
/// segment carries none) and `SegmentOrigin::TokenResolved`. The
/// `TokenResolved` exclusion is a deliberate cost-shape decision, not merely
/// "not a listing outcome": a token-resolved segment costs exactly one GET by
/// its explicit `min_commit_token` key (`Catalog::resolve_min_token`)
/// regardless of whether a fold has run, so folding can never remove that
/// GET. Counting it here would overstate the fold-benefit figure with a cost
/// no fold could ever recover. A `Recent` segment's cost is different: it is
/// discovered by the listing path specifically because no fold covers it
/// yet, so folding it into a snapshot part is exactly the benefit this
/// figure gates. An exact count over the full `origins` slice, never an
/// estimate.
pub fn count_unfolded_segments(origins: &[SegmentOrigin]) -> u64 {
    origins
        .iter()
        .filter(|o| matches!(o, SegmentOrigin::Recent))
        .count() as u64
}

/// Batches one concurrency-bounded fan-out over `item_count` items is forced
/// into under `concurrency` simultaneous permits: `ceil(item_count /
/// concurrency)`. The PromQL log lane passes `promql_fetch_fanout().max(1)`,
/// the metrics lane each wave's capacity derived from that fan-out
/// ([`service_batches_over_plan_waves`]), and ravel-sql the smaller of its
/// partition count and the shared GET permits. `concurrency` is clamped to at
/// least 1, so this never divides by zero.
pub fn service_batches(item_count: u64, concurrency: u64) -> u32 {
    let concurrency = concurrency.max(1);
    item_count.div_ceil(concurrency).min(u64::from(u32::MAX)) as u32
}

/// For a query the label-value route does not prune: a LOWER bound on the
/// serial service rounds a nested plan/segment fan-out
/// needs, computed per wave of the OUTER `buffer_unordered(fanout)` over
/// `distinct_plans` distinct matcher plans rather than once over the total
/// work -- see the module docs' `service_batches` entry for why a single
/// total-work-over-peak-capacity division undercounts, and for the worked
/// examples this function's wave loop reproduces exactly.
///
/// `waves = ceil(distinct_plans / fanout)`. For 0-based wave `w`, `active_w
/// = min(fanout, distinct_plans - w * fanout)` distinct plans are admitted,
/// `capacity_w = min(fanout * active_w, shared_permits)` is that wave's
/// binding concurrency, and `batches_w = service_batches(segments *
/// active_w, capacity_w)` is the wave's own serial round count. The result
/// is the sum of `batches_w` across every wave, saturating throughout and
/// clamped to `u32::MAX` like [`service_batches`]. `fanout` and
/// `distinct_plans` are each clamped to at least 1, matching
/// [`service_batches`]'s own concurrency clamp, so this never divides by
/// zero and never iterates zero waves.
pub fn service_batches_over_plan_waves(
    segments: u64,
    distinct_plans: u64,
    fanout: u64,
    shared_permits: u64,
) -> u32 {
    let fanout = fanout.max(1);
    let distinct_plans = distinct_plans.max(1);
    let waves = distinct_plans.div_ceil(fanout);
    let mut total: u64 = 0;
    for w in 0..waves {
        let admitted_before = w.saturating_mul(fanout);
        let active = fanout.min(distinct_plans.saturating_sub(admitted_before));
        let capacity = fanout.saturating_mul(active).min(shared_permits);
        let batches = service_batches(segments.saturating_mul(active), capacity);
        total = total.saturating_add(u64::from(batches));
    }
    total.min(u64::from(u32::MAX)) as u32
}

/// Accumulates the three fan-out-shaped `QueryIoShape` fields
/// (`dependency_depth`, `list_page_depth`, `service_batches`) across however
/// many independent stage chains and fan-out rounds one query's resolve and
/// fetch produce. Each field takes the MAXIMUM ever recorded, never a sum: a
/// query's `dependency_depth` is the length of its single longest chain, not
/// the total number of stages across every chain that ran (most of which ran
/// concurrently with each other, not after each other).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct IoShapeCounts {
    pub dependency_depth: u32,
    pub list_page_depth: u32,
    pub service_batches: u32,
}

impl IoShapeCounts {
    /// Folds in one independent stage chain's depth: keeps the larger of the
    /// current recorded depth and `depth`.
    pub fn record_dependency_chain(&mut self, depth: u32) {
        self.dependency_depth = self.dependency_depth.max(depth);
    }

    /// Folds in one LIST call's serial page count, independently of
    /// `dependency_depth`.
    pub fn record_list_pages(&mut self, pages: u32) {
        self.list_page_depth = self.list_page_depth.max(pages);
    }

    /// Folds in one concurrency-bounded fan-out's forced batch count.
    pub fn record_service_batches(&mut self, batches: u32) {
        self.service_batches = self.service_batches.max(batches);
    }

    /// Combines these fan-out-shaped counts with the two values only
    /// knowable directly at the resolve call site into a complete
    /// [`QueryIoShape`].
    pub fn into_shape(
        self,
        unfolded_segments_resolved: u64,
        unfolded_records_served_from_cache: u64,
        plan_class: PlanClass,
    ) -> QueryIoShape {
        QueryIoShape {
            dependency_depth: self.dependency_depth,
            list_page_depth: self.list_page_depth,
            service_batches: self.service_batches,
            unfolded_segments_resolved,
            unfolded_records_served_from_cache,
            plan_class,
        }
    }
}

/// One phase's measured object-store I/O for the report-only budgets of
/// ADR-5060 decision 7, rendered as an entry of `stats.ioShape.phases`.
///
/// Every request and byte figure covers every attempt the statement ran: a
/// request a discarded attempt issued (a snapshot or spill retry) is counted
/// in its phase's figures and again in `retried_*`. A plan read the
/// whole-object fallback made is counted in the plan phase's figures and
/// again in `fallback_*`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PhaseIoFigures {
    /// GET requests, as the statement's accounting handles counted them.
    pub get_requests: u64,
    /// LIST requests, one per page.
    pub list_requests: u64,
    /// HEAD requests.
    pub head_requests: u64,
    /// GET response body bytes as transferred, range reads included.
    pub wire_bytes: u64,
    /// The requests of every discarded attempt, all kinds.
    pub retried_requests: u64,
    /// The GET wire bytes of every discarded attempt.
    pub retried_wire_bytes: u64,
    /// The plan's whole-object fallback GETs
    /// ([`crate::PlanWireSplit::whole_object_gets`]); zero outside the plan.
    pub fallback_requests: u64,
    /// The plan's whole-object fallback wire bytes.
    pub fallback_wire_bytes: u64,
    /// Longest chain of dependent object-store stages in this phase. Resolve:
    /// its LIST pages plus one stage for the GETs and HEADs the listing
    /// names. Any other phase: one stage when it issued a request.
    pub dependency_depth: u64,
    /// LIST pages, counted as if every LIST of the phase ran one after
    /// another: an upper bound on one listing's serial pages, exact when the
    /// phase ran one listing.
    pub serial_list_pages: u64,
    /// Serial service rounds: each LIST page is one, and the phase's GETs and
    /// HEADs take `ceil(count / permits)` more.
    pub service_batches: u64,
}

impl PhaseIoFigures {
    /// Every request the phase issued, all kinds.
    pub fn requests(&self) -> u64 {
        self.get_requests
            .saturating_add(self.list_requests)
            .saturating_add(self.head_requests)
    }
}

/// The permit counts [`statement_io_shape`] divides by: the catalog's
/// resolve-path concurrency for the resolve phase, and the statement's
/// segment fetch concurrency for every other phase. Each is read as at least
/// one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IoShapePermits {
    pub resolve: u64,
    pub fetch: u64,
}

/// A statement's I/O shape per phase, in [`QueryPhase::ALL`] order, and its
/// statement totals.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StatementIoShape {
    pub phases: [PhaseIoFigures; QueryPhase::ALL.len()],
    /// Requests, bytes, retried, fallback and batch figures summed over the
    /// phases; `dependency_depth` summed too, because a phase's stages wait
    /// on the earlier phase's bytes; `serial_list_pages` the largest phase's.
    pub totals: PhaseIoFigures,
}

/// Builds a [`StatementIoShape`] from the succeeding attempt's per-phase
/// accounting and the sum of every discarded attempt's.
pub fn statement_io_shape(
    attempt: &PhaseAccountingSnapshot,
    retried: &PhaseAccountingSnapshot,
    permits: IoShapePermits,
) -> StatementIoShape {
    let mut shape = StatementIoShape::default();
    for (slot, phase) in QueryPhase::ALL.iter().enumerate() {
        let all = attempt.phase(*phase).saturating_add(retried.phase(*phase));
        let discarded = retried.phase(*phase);
        let gets = all.s3_requests(AccountedOp::Get);
        let lists = all.s3_requests(AccountedOp::List);
        let heads = all.s3_requests(AccountedOp::Head);
        let point_requests = gets.saturating_add(heads);
        let (fallback_requests, fallback_wire_bytes) = if *phase == QueryPhase::Plan {
            let split = attempt.plan_wire.saturating_add(&retried.plan_wire);
            (split.whole_object_gets, split.whole_object_bytes)
        } else {
            (0, 0)
        };
        let (dependency_depth, permits) = if *phase == QueryPhase::Resolve {
            (
                lists.saturating_add(u64::from(point_requests > 0)),
                permits.resolve,
            )
        } else {
            (
                u64::from(point_requests.saturating_add(lists) > 0),
                permits.fetch,
            )
        };
        shape.phases[slot] = PhaseIoFigures {
            get_requests: gets,
            list_requests: lists,
            head_requests: heads,
            wire_bytes: all.s3_bytes(AccountedOp::Get),
            retried_requests: discarded.total_s3_requests(),
            retried_wire_bytes: discarded.s3_bytes(AccountedOp::Get),
            fallback_requests,
            fallback_wire_bytes,
            dependency_depth,
            serial_list_pages: lists,
            service_batches: lists.saturating_add(point_requests.div_ceil(permits.max(1))),
        };
    }
    let mut totals = PhaseIoFigures::default();
    for figures in &shape.phases {
        totals.get_requests = totals.get_requests.saturating_add(figures.get_requests);
        totals.list_requests = totals.list_requests.saturating_add(figures.list_requests);
        totals.head_requests = totals.head_requests.saturating_add(figures.head_requests);
        totals.wire_bytes = totals.wire_bytes.saturating_add(figures.wire_bytes);
        totals.retried_requests = totals
            .retried_requests
            .saturating_add(figures.retried_requests);
        totals.retried_wire_bytes = totals
            .retried_wire_bytes
            .saturating_add(figures.retried_wire_bytes);
        totals.fallback_requests = totals
            .fallback_requests
            .saturating_add(figures.fallback_requests);
        totals.fallback_wire_bytes = totals
            .fallback_wire_bytes
            .saturating_add(figures.fallback_wire_bytes);
        totals.dependency_depth = totals
            .dependency_depth
            .saturating_add(figures.dependency_depth);
        totals.serial_list_pages = totals.serial_list_pages.max(figures.serial_list_pages);
        totals.service_batches = totals
            .service_batches
            .saturating_add(figures.service_batches);
    }
    shape.totals = totals;
    shape
}

/// Which request derivation is the smaller.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TighterRequestBudget {
    Cadence,
    CommitRate,
    Equal,
}

impl TighterRequestBudget {
    /// The `stats.ioShape.budgets.requests.tighter` spelling.
    pub fn name(self) -> &'static str {
        match self {
            TighterRequestBudget::Cadence => "cadence",
            TighterRequestBudget::CommitRate => "commitRate",
            TighterRequestBudget::Equal => "equal",
        }
    }
}

/// The two request budget derivations side by side (ADR-5060 decision 7).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RequestBudgetDerivations {
    /// The statement's configured per-query request budget, which the server
    /// derives from the flush cadence (`derive_max_s3_requests_for`) unless
    /// an operator sets it; `None` when it is unlimited.
    pub cadence: Option<u64>,
    /// The segments the resolve took from the commit listing rather than a
    /// folded part (`stats.io.unfoldedSegmentsResolved`), the proxy for the
    /// commit records it listed. A multi-part L1 compaction record counts
    /// once per part, which raises the commit-rate budget; a record listed
    /// but dropped by the resolve costs a request and counts nothing, which
    /// lowers it.
    pub unfolded_segments: u64,
    /// [`IoBudgetConfig::requests_per_commit`].
    pub requests_per_commit: u64,
    /// [`IoBudgetConfig::commit_rate_request_budget`] of `unfolded_segments`.
    pub commit_rate: u64,
}

impl RequestBudgetDerivations {
    /// Which derivation is smaller; an unlimited cadence budget is never the
    /// tighter one.
    pub fn tighter(&self) -> TighterRequestBudget {
        match self.cadence {
            Some(cadence) if cadence < self.commit_rate => TighterRequestBudget::Cadence,
            Some(cadence) if cadence == self.commit_rate => TighterRequestBudget::Equal,
            _ => TighterRequestBudget::CommitRate,
        }
    }
}

/// Every budget a statement's I/O shape is compared with.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IoBudgets {
    pub requests: RequestBudgetDerivations,
    pub dependency_depth: Option<u64>,
    pub serial_list_pages: Option<u64>,
    pub service_batches: Option<u64>,
    pub wire_bytes: Option<u64>,
}

impl IoBudgets {
    /// The budgets for a statement whose resolve took `unfolded_segments`
    /// segments from the commit listing, under the configured per-query budget.
    pub fn derive(config: &IoBudgetConfig, cadence: RequestLimit, unfolded_segments: u64) -> Self {
        IoBudgets {
            requests: RequestBudgetDerivations {
                cadence: match cadence {
                    RequestLimit::Bounded(max) => Some(max),
                    RequestLimit::Unlimited => None,
                },
                unfolded_segments,
                requests_per_commit: config.requests_per_commit,
                commit_rate: config.commit_rate_request_budget(unfolded_segments),
            },
            dependency_depth: config.dependency_depth,
            serial_list_pages: config.serial_list_pages,
            service_batches: config.service_batches,
            wire_bytes: config.wire_bytes,
        }
    }
}

/// A budget `wouldExceed` can name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IoBudget {
    RequestsCadence,
    RequestsCommitRate,
    DependencyDepth,
    SerialListPages,
    ServiceBatches,
    WireBytes,
}

impl IoBudget {
    /// Every budget, in the order `wouldExceed` lists them.
    pub const ALL: [IoBudget; 6] = [
        IoBudget::RequestsCadence,
        IoBudget::RequestsCommitRate,
        IoBudget::DependencyDepth,
        IoBudget::SerialListPages,
        IoBudget::ServiceBatches,
        IoBudget::WireBytes,
    ];

    /// The `wouldExceed[].budget` spelling.
    pub fn name(self) -> &'static str {
        match self {
            IoBudget::RequestsCadence => "requestsCadence",
            IoBudget::RequestsCommitRate => "requestsCommitRate",
            IoBudget::DependencyDepth => "dependencyDepth",
            IoBudget::SerialListPages => "serialListPages",
            IoBudget::ServiceBatches => "serviceBatches",
            IoBudget::WireBytes => "wireBytes",
        }
    }

    /// The statement figure this budget bounds.
    pub fn figure(self, totals: &PhaseIoFigures) -> u64 {
        match self {
            IoBudget::RequestsCadence | IoBudget::RequestsCommitRate => totals.requests(),
            IoBudget::DependencyDepth => totals.dependency_depth,
            IoBudget::SerialListPages => totals.serial_list_pages,
            IoBudget::ServiceBatches => totals.service_batches,
            IoBudget::WireBytes => totals.wire_bytes,
        }
    }

    /// This budget's limit, `None` when it has no value.
    pub fn limit(self, budgets: &IoBudgets) -> Option<u64> {
        match self {
            IoBudget::RequestsCadence => budgets.requests.cadence,
            IoBudget::RequestsCommitRate => Some(budgets.requests.commit_rate),
            IoBudget::DependencyDepth => budgets.dependency_depth,
            IoBudget::SerialListPages => budgets.serial_list_pages,
            IoBudget::ServiceBatches => budgets.service_batches,
            IoBudget::WireBytes => budgets.wire_bytes,
        }
    }
}

/// One budget the statement went past, and by how much.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BudgetExcess {
    pub budget: IoBudget,
    pub figure: u64,
    pub limit: u64,
    /// `figure - limit`, at least 1.
    pub excess: u64,
}

/// A statement's I/O shape, its budgets and every budget it went past. Report
/// only: nothing refuses or truncates a statement on it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IoShapeReport {
    pub shape: StatementIoShape,
    pub budgets: IoBudgets,
    pub would_exceed: Vec<BudgetExcess>,
}

impl IoShapeReport {
    pub fn new(shape: StatementIoShape, budgets: IoBudgets) -> Self {
        let would_exceed = would_exceed(&shape.totals, &budgets);
        IoShapeReport {
            shape,
            budgets,
            would_exceed,
        }
    }
}

/// Every budget with a value whose figure is strictly greater than it, in
/// [`IoBudget::ALL`] order. A figure equal to its budget is within it.
pub fn would_exceed(totals: &PhaseIoFigures, budgets: &IoBudgets) -> Vec<BudgetExcess> {
    IoBudget::ALL
        .iter()
        .filter_map(|budget| {
            let limit = budget.limit(budgets)?;
            let figure = budget.figure(totals);
            (figure > limit).then(|| BudgetExcess {
                budget: *budget,
                figure,
                limit,
                excess: figure.saturating_sub(limit),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use ravel_catalog::{DeclaredColumnStats, SegmentLevel, SegmentOrigins, SegmentRef, Snapshot};
    use uuid::Uuid;

    /// A chained stage sequence (a HEAD-shaped stage whose bytes name the
    /// next stage's keys, repeated) must report a strictly greater
    /// `dependency_depth` than a parallel fan-out issuing the same total
    /// request count, because `IoShapeCounts` takes the max of recorded
    /// chain depths, never a sum. Flip `.max(depth)` in
    /// `record_dependency_chain` to `+= depth` to watch this fail: both
    /// counts land in the same bucket and the assertion that chained must
    /// exceed parallel breaks (parallel: 1+1+1+1=4, chained: 1+2+3+4=10, so a
    /// summing bug would even invert which one this test expects to be
    /// larger were the chain shorter than the fan-out -- the `assert_eq!`
    /// pins on the exact depth, not just an inequality, so a `+=` bug is
    /// caught either way).
    #[test]
    fn depth_counts_chained_stages_not_parallel_batches() {
        let mut parallel = IoShapeCounts::default();
        // Four independent segment GETs: none depends on another, so each
        // chain recorded is depth 1.
        for _ in 0..4 {
            parallel.record_dependency_chain(1);
        }

        let mut chained = IoShapeCounts::default();
        // One chain of four dependent stages (e.g. a footer read, then three
        // successively-dependent page fetches): depths 1, 2, 3, 4 recorded
        // as the chain grows, same total request count as `parallel`.
        for depth in 1..=4 {
            chained.record_dependency_chain(depth);
        }

        assert_eq!(parallel.dependency_depth, 1, "independent GETs never chain");
        assert_eq!(
            chained.dependency_depth, 4,
            "the chain's own longest depth survives"
        );
        assert!(
            chained.dependency_depth > parallel.dependency_depth,
            "a chained stage sequence must report strictly greater dependency_depth \
             than a parallel fan-out issuing the same number of requests"
        );
    }

    /// `list_page_depth` must be reported independently of
    /// `dependency_depth`: a query with several serial LIST pages and a flat
    /// (unchained) GET fan-out reports high `list_page_depth` and low
    /// `dependency_depth`. Flip `record_list_pages` to update
    /// `self.dependency_depth` instead of `self.list_page_depth` to watch
    /// this fail: `dependency_depth` would then read 13, not 1.
    #[test]
    fn list_page_depth_reported_independently_of_dependency_depth() {
        let mut counts = IoShapeCounts::default();
        // 13 serial LIST pages (the reference S3 run this task investigates:
        // 4 shards paginated at 1000 records/page plus one pending-erasure
        // LIST), against a flat 4-way parallel GET fan-out.
        counts.record_list_pages(13);
        for _ in 0..4 {
            counts.record_dependency_chain(1);
        }

        assert_eq!(counts.list_page_depth, 13);
        assert_eq!(counts.dependency_depth, 1);
        assert!(counts.list_page_depth > counts.dependency_depth);
    }

    /// `depth_for_object` classifies structurally from the same size test
    /// `SegmentFetcher::open_segment` branches on: strictly between 0 and
    /// the threshold is a whole-object read (depth 1); every other case --
    /// including `object_size == 0`, which `open_segment` sends down the
    /// `GetRange::Suffix` footer-tail path, not the whole-object path --
    /// reports the upper bound 4, because a `FooterOutcome::NeedRange` chase
    /// on the tail guess, plus the catalog and page fetch stages, are real
    /// further stages this function cannot rule out from `object_size`
    /// alone. Flip the `object_size != 0 &&` guard off (restoring the old
    /// `object_size <= threshold` test alone) to watch the `object_size ==
    /// 0` case fail: it would wrongly report 1 instead of 4.
    #[test]
    fn depth_for_object_matches_whole_object_threshold_branch() {
        assert_eq!(
            depth_for_object(1_000, 2_000),
            1,
            "strictly between 0 and threshold: whole object"
        );
        assert_eq!(
            depth_for_object(2_000, 2_000),
            1,
            "exactly at threshold: whole object"
        );
        assert_eq!(
            depth_for_object(2_001, 2_000),
            4,
            "above threshold: footer tail, upper-bounded for a possible NeedRange \
             chase plus the catalog and page fetch stages"
        );
        assert_eq!(
            depth_for_object(0, 2_000),
            4,
            "unknown size takes the suffix footer-tail path, not whole-object, \
             even though 0 <= threshold"
        );
    }

    /// `count_unfolded_segments` counts `Recent` origins EXACTLY, excluding
    /// both `SealedBelowWatermark` (already folded) and `TokenResolved` (its
    /// GET cost survives a fold, so it is not fold-benefit exposure). Pinned
    /// to an exact figure, not `> 0`: this count gates a downstream
    /// fold-benefit decision that a merely-nonzero check would not catch an
    /// under-count on.
    #[test]
    fn unfolded_segments_resolved_counts_recent_origins_exactly() {
        let origins = vec![
            SegmentOrigin::SealedBelowWatermark,
            SegmentOrigin::Recent,
            SegmentOrigin::Recent,
            SegmentOrigin::TokenResolved,
            SegmentOrigin::Recent,
            SegmentOrigin::SealedBelowWatermark,
        ];
        assert_eq!(count_unfolded_segments(&origins), 3);
    }

    /// A deliberate under-count: folding `TokenResolved` into the `Recent`
    /// tally too (as if the filter were `!= SealedBelowWatermark` instead of
    /// `== Recent`) would report 4, not 3, on the same fixture -- this test
    /// pins the exact figure so that regression is visible, not just "some
    /// segments counted."
    #[test]
    fn unfolded_segments_resolved_excludes_token_resolved() {
        let origins = vec![SegmentOrigin::TokenResolved, SegmentOrigin::Recent];
        assert_eq!(count_unfolded_segments(&origins), 1);
    }

    /// Pins `count_unfolded_segments`'s arithmetic against a realistic
    /// segment shape: a `Snapshot` holding one L0 `SegmentRef` plus a 3-part
    /// L1 compaction (`SegmentLevel::L1` at `part_index` 0, 1, 2, sharing one
    /// `input_set_hash` -- the real shape one compaction record fans out
    /// into) has 4 `segments` entries. This test builds `origins` itself
    /// (one `SegmentOrigin::Recent` per `snapshot.segments` entry, by
    /// construction), so it does NOT demonstrate that a real resolve
    /// actually produces one `Recent` origin per L1 part rather than one per
    /// compaction record -- that invariant is `ravel-catalog`'s own, made in
    /// its per-listed-key insert (`origin_by_key.insert(key.clone(),
    /// SegmentOrigin::Recent)` inside the listing loop,
    /// `crates/ravel-catalog/src/catalog.rs:1687`, where `key` is one listed
    /// segment object -- one entry per L1 part, not per compaction record),
    /// which is out of this crate's scope to prove. What this test DOES pin
    /// is that `count_unfolded_segments` counts every `Recent` entry in a
    /// same-length `origins` slice exactly, including when that slice came
    /// from a 4-segment/2-record snapshot shape rather than a flatter one.
    /// The parallelism assertion below (`origins.origins.len() ==
    /// snapshot.segments.len()`) checks the fixture is well-formed before
    /// the count assertion runs, so a fixture bug would fail there first.
    /// Flip the L1 fixture down to 1 part (drop two of the three
    /// `part_index` entries and their origins) to watch the count assertion
    /// fail: it would then read 2, not 4.
    #[test]
    fn count_unfolded_segments_counts_recent_origins_over_an_l0_plus_l1_parts_snapshot() {
        fn segment_ref(level: SegmentLevel) -> SegmentRef {
            SegmentRef {
                data_object_key: "irrelevant".to_string(),
                object_size: 4_096,
                min_event_ts_ns: 0,
                max_event_ts_ns: 1,
                ingest_hour_bucket: 0,
                sample_count: 1,
                series_count: 1,
                shard: 0,
                content_hash: [0u8; 32],
                writer_id: Uuid::nil(),
                writer_epoch: 0,
                writer_seq: 0,
                created_unix_ns: 0,
                level,
                segment_format_version: 1,
                declared_column_stats: DeclaredColumnStats::default(),
            }
        }

        let input_set_hash = [7u8; 32];
        let snapshot = Snapshot {
            segments: vec![
                // 1 underlying L0 commit record -> 1 segment.
                segment_ref(SegmentLevel::L0),
                // 1 underlying L1 compaction record, fanned out into 3
                // parts -> 3 segments.
                segment_ref(SegmentLevel::L1 {
                    input_set_hash,
                    part_index: 0,
                }),
                segment_ref(SegmentLevel::L1 {
                    input_set_hash,
                    part_index: 1,
                }),
                segment_ref(SegmentLevel::L1 {
                    input_set_hash,
                    part_index: 2,
                }),
            ],
            segments_pruned: 0,
            pending_erasure: Vec::new(),
        };

        let mut origins = SegmentOrigins::default();
        for _ in &snapshot.segments {
            origins.push(SegmentOrigin::Recent);
        }

        assert_eq!(
            origins.origins.len(),
            snapshot.segments.len(),
            "origins must stay parallel to snapshot.segments"
        );
        assert_eq!(
            count_unfolded_segments(&origins.origins),
            4,
            "4 segments (1 L0 + 3 L1 parts) from only 2 underlying commit/compaction records"
        );
    }

    #[test]
    fn service_batches_rounds_up_and_clamps_concurrency() {
        assert_eq!(service_batches(64, 16), 4);
        assert_eq!(
            service_batches(65, 16),
            5,
            "one leftover item forces another batch"
        );
        assert_eq!(
            service_batches(4, 0),
            4,
            "zero concurrency clamps to 1 permit"
        );
    }

    /// `merge_plan_class` picks the more severe scan class, in either
    /// argument order, and a lane that never ran (`MetadataOnly`, the
    /// `Default`) never outranks a lane that actually scanned.
    #[test]
    fn merge_plan_class_picks_more_severe_scan() {
        assert_eq!(
            merge_plan_class(PlanClass::MetadataOnly, PlanClass::SelectiveIndexed),
            PlanClass::SelectiveIndexed
        );
        assert_eq!(
            merge_plan_class(PlanClass::ExhaustiveScan, PlanClass::SelectiveIndexed),
            PlanClass::ExhaustiveScan
        );
        assert_eq!(
            merge_plan_class(PlanClass::SelectiveIndexed, PlanClass::ExhaustiveScan),
            PlanClass::ExhaustiveScan
        );
        assert_eq!(
            merge_plan_class(PlanClass::MetadataOnly, PlanClass::MetadataOnly),
            PlanClass::MetadataOnly
        );
    }

    /// Budgets whose commit-rate request budget is `commit_rate` (one commit
    /// record at `commit_rate` requests, no headroom, no overhead) and whose
    /// other budgets are the given values.
    fn budgets(cadence: RequestLimit, commit_rate: u64, other: Option<u64>) -> IoBudgets {
        let config = IoBudgetConfig {
            requests_per_commit: commit_rate,
            headroom_num: 1,
            headroom_den: 1,
            fixed_overhead: 0,
            dependency_depth: other,
            serial_list_pages: other,
            service_batches: other,
            wire_bytes: other,
        };
        IoBudgets::derive(&config, cadence, 1)
    }

    /// Totals whose `budget` figure is `figure` and whose every other figure
    /// is zero.
    fn totals_with(budget: IoBudget, figure: u64) -> PhaseIoFigures {
        let mut totals = PhaseIoFigures::default();
        match budget {
            IoBudget::RequestsCadence | IoBudget::RequestsCommitRate => {
                totals.get_requests = figure;
            }
            IoBudget::DependencyDepth => totals.dependency_depth = figure,
            IoBudget::SerialListPages => totals.serial_list_pages = figure,
            IoBudget::ServiceBatches => totals.service_batches = figure,
            IoBudget::WireBytes => totals.wire_bytes = figure,
        }
        totals
    }

    /// The acceptance test of #5068: for each budget, a figure exactly at the
    /// budget reports nothing, and one over by one reports exactly that budget
    /// with an excess of 1. Fails against a `>=` comparison (the at-budget
    /// case reports the budget) and against an excess computed as the figure.
    #[test]
    fn would_exceed_reported_one_over_each_budget() {
        const LIMIT: u64 = 7;
        const UNREACHED: u64 = 1_000;
        for budget in IoBudget::ALL {
            let budgets = match budget {
                IoBudget::RequestsCadence => budgets(RequestLimit::Bounded(LIMIT), UNREACHED, None),
                IoBudget::RequestsCommitRate => budgets(RequestLimit::Unlimited, LIMIT, None),
                _ => {
                    let mut b = budgets(RequestLimit::Unlimited, UNREACHED, None);
                    match budget {
                        IoBudget::DependencyDepth => b.dependency_depth = Some(LIMIT),
                        IoBudget::SerialListPages => b.serial_list_pages = Some(LIMIT),
                        IoBudget::ServiceBatches => b.service_batches = Some(LIMIT),
                        IoBudget::WireBytes => b.wire_bytes = Some(LIMIT),
                        IoBudget::RequestsCadence | IoBudget::RequestsCommitRate => {}
                    }
                    b
                }
            };
            assert_eq!(budget.limit(&budgets), Some(LIMIT), "{}", budget.name());
            assert_eq!(
                would_exceed(&totals_with(budget, LIMIT), &budgets),
                Vec::new(),
                "{} at its budget is within it",
                budget.name()
            );
            assert_eq!(
                would_exceed(&totals_with(budget, LIMIT + 1), &budgets),
                vec![BudgetExcess {
                    budget,
                    figure: LIMIT + 1,
                    limit: LIMIT,
                    excess: 1,
                }],
                "{} one over",
                budget.name()
            );
        }
    }

    /// A budget with no value is never named, however large the figure.
    #[test]
    fn a_null_budget_is_never_exceeded() {
        let budgets = budgets(RequestLimit::Unlimited, u64::MAX, None);
        let totals = PhaseIoFigures {
            dependency_depth: u64::MAX,
            serial_list_pages: u64::MAX,
            service_batches: u64::MAX,
            wire_bytes: u64::MAX,
            ..PhaseIoFigures::default()
        };
        assert_eq!(would_exceed(&totals, &budgets), Vec::new());
    }

    /// The commit-rate budget is `records x requests_per_commit x 3/2 +
    /// 5,000` under the default config, and the tighter derivation is named:
    /// 10 records give 10 x 9 x 3/2 + 5,000 = 5,135.
    #[test]
    fn commit_rate_budget_and_the_tighter_derivation() {
        let config = IoBudgetConfig::default();
        assert_eq!(config.requests_per_commit, 9);
        let derived = IoBudgets::derive(&config, RequestLimit::Bounded(385_700), 10);
        assert_eq!(derived.requests.commit_rate, 5_135);
        assert_eq!(derived.requests.unfolded_segments, 10);
        assert_eq!(derived.requests.tighter(), TighterRequestBudget::CommitRate);
        let cadence_tighter = IoBudgets::derive(&config, RequestLimit::Bounded(5_000), 10);
        assert_eq!(
            cadence_tighter.requests.tighter(),
            TighterRequestBudget::Cadence
        );
        let equal = IoBudgets::derive(&config, RequestLimit::Bounded(5_135), 10);
        assert_eq!(equal.requests.tighter(), TighterRequestBudget::Equal);
        let unlimited = IoBudgets::derive(&config, RequestLimit::Unlimited, 10);
        assert_eq!(unlimited.requests.cadence, None);
        assert_eq!(
            unlimited.requests.tighter(),
            TighterRequestBudget::CommitRate
        );
        assert_eq!(derived.dependency_depth, None);
        assert_eq!(derived.serial_list_pages, None);
        assert_eq!(derived.service_batches, None);
        assert_eq!(derived.wire_bytes, None);
    }

    const PERMITS: IoShapePermits = IoShapePermits {
        resolve: 4,
        fetch: 2,
    };

    /// One LIST page naming ten records, all fetched in parallel: the resolve
    /// chain is the page and then one GET stage, depth 2, not one per call
    /// (11). The GETs take `ceil(10 / 4) = 3` batches after the page's one.
    #[test]
    fn parallel_gets_under_one_list_are_depth_two() {
        let attempt = crate::PhaseAccounting::new();
        attempt.resolve().record_s3_request(AccountedOp::List);
        for _ in 0..10 {
            attempt.resolve().record_s3_request(AccountedOp::Get);
            attempt.resolve().add_s3_bytes(AccountedOp::Get, 100);
        }
        let shape = statement_io_shape(
            &attempt.snapshot(),
            &PhaseAccountingSnapshot::default(),
            PERMITS,
        );
        let resolve = shape.phases[QueryPhase::Resolve.index()];
        assert_eq!(resolve.dependency_depth, 2);
        assert_eq!(resolve.serial_list_pages, 1);
        assert_eq!(resolve.service_batches, 1 + 3);
        assert_eq!(resolve.get_requests, 10);
        assert_eq!(resolve.wire_bytes, 1_000);
        assert_eq!(shape.totals.dependency_depth, 2);
        assert_eq!(shape.totals.requests(), 11);
    }

    /// Three LIST pages, then GETs: three serial pages and depth 4. A plan
    /// GET and a scan GET each add one stage, so the statement depth is 6,
    /// and the batches sum to (3 + 1) + 1 + 1.
    #[test]
    fn list_pages_and_later_phases_chain() {
        let attempt = crate::PhaseAccounting::new();
        for _ in 0..3 {
            attempt.resolve().record_s3_request(AccountedOp::List);
        }
        attempt.resolve().record_s3_request(AccountedOp::Get);
        attempt.plan().record_s3_request(AccountedOp::Get);
        attempt.scan().record_s3_request(AccountedOp::Get);
        attempt.scan().record_s3_request(AccountedOp::Head);
        let shape = statement_io_shape(
            &attempt.snapshot(),
            &PhaseAccountingSnapshot::default(),
            PERMITS,
        );
        assert_eq!(
            shape.phases[QueryPhase::Resolve.index()].dependency_depth,
            4
        );
        assert_eq!(shape.totals.serial_list_pages, 3);
        assert_eq!(shape.totals.dependency_depth, 6);
        assert_eq!(shape.totals.service_batches, 4 + 1 + 1);
        assert_eq!(shape.totals.head_requests, 1);
        assert_eq!(shape.phases[QueryPhase::Probe.index()].dependency_depth, 0);
    }

    /// A discarded attempt's requests count in the phase they ran in and in
    /// the retried figure. Fails against counting a retry only in the retried
    /// figure (the scan's GETs read 1) and against counting it only in its
    /// phase (the retried figure reads 0).
    #[test]
    fn a_retry_counts_in_its_phase_and_in_the_retried_figure() {
        let attempt = crate::PhaseAccounting::new();
        attempt.scan().record_s3_request(AccountedOp::Get);
        attempt.scan().add_s3_bytes(AccountedOp::Get, 40);
        let discarded = crate::PhaseAccounting::new();
        discarded.resolve().record_s3_request(AccountedOp::List);
        discarded.scan().record_s3_request(AccountedOp::Get);
        let shape = statement_io_shape(&attempt.snapshot(), &discarded.snapshot(), PERMITS);
        let scan = shape.phases[QueryPhase::Scan.index()];
        assert_eq!(scan.get_requests, 2);
        assert_eq!(scan.retried_requests, 1);
        assert_eq!(scan.wire_bytes, 40);
        assert_eq!(scan.retried_wire_bytes, 0);
        assert_eq!(
            shape.phases[QueryPhase::Resolve.index()].retried_requests,
            1
        );
        assert_eq!(shape.totals.retried_requests, 2);
        assert_eq!(shape.totals.requests(), 3);
    }

    /// The plan's whole-object fallback GETs count in the plan phase and in
    /// the fallback figure.
    #[test]
    fn a_whole_object_fallback_counts_in_the_plan_and_the_fallback_figure() {
        let attempt = crate::PhaseAccounting::new();
        attempt.plan().record_s3_request(AccountedOp::Get);
        attempt.plan().add_s3_bytes(AccountedOp::Get, 900);
        attempt.add_plan_wire(&crate::PlanWireSplit {
            whole_object_bytes: 900,
            whole_object_gets: 1,
            ..crate::PlanWireSplit::default()
        });
        let shape = statement_io_shape(
            &attempt.snapshot(),
            &PhaseAccountingSnapshot::default(),
            PERMITS,
        );
        let plan = shape.phases[QueryPhase::Plan.index()];
        assert_eq!(plan.get_requests, 1);
        assert_eq!(plan.fallback_requests, 1);
        assert_eq!(plan.fallback_wire_bytes, 900);
        assert_eq!(shape.totals.fallback_requests, 1);
    }
}
