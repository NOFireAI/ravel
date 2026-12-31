use super::*;

use std::collections::BTreeMap;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::{Mutex, OnceLock, PoisonError};

use datafusion::common::runtime::SpawnedTask;
use tracing::Instrument;

/// The shared per-segment block plan (ADR-0102): for each segment, in snapshot
/// order, its [`PlannedUnit`], or `None` for a ts-irrelevant segment (no GET,
/// no blocks) and for an unplanned one. Computed once; [`Self::publish`] turns
/// it into the units partitions take from a [`UnitQueue`].
pub(super) struct PlanCounts {
    pub(super) segs: Vec<Option<PlannedUnit>>,
    /// Per segment, in snapshot order: relevant and accepted by
    /// [`may_skip_plan`] in a scan that [`skips_sub_bound_plans`], so not
    /// planned (ADR-2677 decision 2), and not dropped by a KEY_IDX probe
    /// ([`LogSegmentFetcher::probe_segment_keyed`]). All
    /// false otherwise. Its owner opens it whole, once, and prunes its
    /// blocks from that read ([`open_segment_whole`]); its `segs` entry is
    /// `None`.
    unplanned: Vec<bool>,
    /// Per segment, in snapshot order: the plan pass decoded its footer
    /// without planning it (the KEY_IDX probe, or the fast-path verdict's
    /// directory read) and recorded that open under the plan phase (issue
    /// #3745), so the scan's open of it does not record a second one
    /// ([`Self::footer_opened`]).
    probed: Vec<bool>,
    /// Relevant segments the plan phase read whole instead of counting from the
    /// skip index (#761). A segment planned from footer alone or from the skip
    /// index carries its plan footer forward (`PlannedUnit::footer` is `Some`); the
    /// whole-object fallback carries none, so this is the count of relevant
    /// segments with no footer, published as the `plan_full_reads` metric (see
    /// [`BlockMetrics::plan_full_reads`] for the two causes).
    pub(super) full_reads: usize,
    /// The global time-ordered publication order ([`global_order`]) when the
    /// scan feeds a confirmed `ts` TopK and stripes blocks; `None`
    /// otherwise, with the TopK's direction. [`Self::publish`] follows it
    /// instead of the visit order.
    global: Option<(TopKDirection, Vec<GlobalUnit>)>,
    /// What the tier-1 KEY_IDX probe pruned over every planned segment
    /// (ADR-2707 decision 5), published once by partition 0.
    pub(super) key_index: KeyIndexPruning,
    /// The decoded-set verdict for a scan with a `Contains` arm and a decoded
    /// cache ([`deferred_verdict`]); `None` otherwise.
    deferred: Option<DeferredVerdict>,
    /// The tier-2 router's figures (ADR-3692 decision 4), published once by
    /// partition 0; `None` for a scan that did not route.
    pub(super) route_figures: Option<RoutedFigures>,
    /// What [`skips_sub_bound_plans`] compared for this plan and what it
    /// answered.
    sub_bound: SubBoundPlans,
}

/// The comparison behind [`skips_sub_bound_plans`] and its answer, reported
/// in [`crate::executor::LogsPlanRoute`] (ADR-5480 decision 7).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct SubBoundPlans {
    /// The scan's sub-bound segments.
    segments: usize,
    /// How many of them the scan needs to open them unplanned.
    needed: usize,
    /// Whether it opens them unplanned.
    skipped: bool,
}

impl SubBoundPlans {
    /// Add this scan's comparison to `metrics`. A scan with no sub-bound
    /// segment had nothing to route and adds nothing.
    fn record(self, metrics: &ExecutionPlanMetricsSet) {
        if self.segments == 0 {
            return;
        }
        let add = |name: &'static str, n: usize| {
            MetricBuilder::new(metrics).global_counter(name).add(n);
        };
        add(METRIC_SUB_BOUND_SEGMENTS, self.segments);
        add(METRIC_SUB_BOUND_NEEDED, self.needed);
        if self.skipped {
            add(METRIC_SUB_BOUND_PLANS_SKIPPED, 1);
        } else {
            add(METRIC_SUB_BOUND_PLANS_KEPT, 1);
        }
    }
}

/// What a routed logs scan reports in `stats.keyIndex`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct RoutedFigures {
    pub(super) route: RouteFigures,
    /// Planned segments whose skip index dropped every block KEY_IDX or the
    /// leaves named for the key.
    pub(super) skip_idx_dropped: u64,
}

/// Whether a scan's Contains-deferred columns are served from the decoded
/// cache, made once per scan by the plan pass (ADR-3326, serve-if-fits
/// amendment).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct DeferredVerdict {
    /// What the cache would charge to hold every projected column over every
    /// block the plan publishes, summed over the planned segments
    /// ([`SegmentDirectories::decoded_set_estimate`]).
    pub(super) estimate_bytes: u64,
    /// The estimate is at most 0.95 of the cap and every segment is planned.
    pub(super) serve: bool,
}

/// The serve-if-fits rule (ADR-3326, serve-if-fits amendment, decision 2): a
/// scan fits when every segment it opens was planned (`unplanned` is
/// [`skips_sub_bound_plans`]) and `estimate_bytes` is at most 0.95 of
/// `cap_bytes`, `--decoded-cache-max-bytes`.
pub(super) fn deferred_verdict(
    estimate_bytes: u64,
    cap_bytes: u64,
    unplanned: bool,
) -> DeferredVerdict {
    let fits = u128::from(estimate_bytes) * 20 <= u128::from(cap_bytes) * 19;
    DeferredVerdict {
        estimate_bytes,
        serve: fits && !unplanned,
    }
}

/// `--decoded-cache-max-bytes` when the scan needs a decoded-set estimate:
/// it has a `Contains` arm and a decoded cache (ADR-3326, serve-if-fits
/// amendment). `None` otherwise, and then no estimate is computed.
fn deferred_cap(ctx: &PartitionCtx) -> Option<u64> {
    ctx.fetcher
        .decoded_cache()
        .filter(|_| has_contains_arm(&ctx.query.content))
        .map(|cache| cache.max_bytes())
}

/// `query` without its [`Predicate::BodyMatch`] arms, at any depth of `And`,
/// for the plan pass (ADR-5086 decision 4). The arm prunes no block and reads
/// no filter section, so the survivors the plan names are the ones the scan's
/// open, which keeps the arm and evaluates it per row, finds. Left in, an arm
/// the plan cannot decide from the directories would send every segment to
/// the whole-object plan read.
pub(super) fn plan_pass_query(query: &LogQuery) -> LogQuery {
    fn strip(arms: &[Predicate]) -> Vec<Predicate> {
        arms.iter()
            .filter_map(|p| match p {
                Predicate::BodyMatch(_) => None,
                // An `And` the arm alone filled goes with it.
                Predicate::And(inner) if !inner.is_empty() => {
                    let kept = strip(inner);
                    (!kept.is_empty()).then_some(Predicate::And(kept))
                }
                other => Some(other.clone()),
            })
            .collect()
    }
    let mut out = query.clone();
    out.content = strip(&query.content);
    out
}

/// Whether `content` holds a `Contains` arm, at any depth of `And`.
fn has_contains_arm(content: &[Predicate]) -> bool {
    content.iter().any(|p| match p {
        Predicate::Contains { .. } => true,
        Predicate::And(inner) => has_contains_arm(inner),
        _ => false,
    })
}

/// What the plan phase learned about a segment with at least one surviving
/// block (ADR-2414 decision A1).
struct PlannedBlocks {
    /// Whole-object block indices surviving this query's pruning, ascending:
    /// the list every per-partition open's own pruning must reproduce.
    indices: Arc<Vec<usize>>,
    /// The blocks [`PlanCounts::publish`] publishes, grouped into whole row
    /// groups ([`row_groups`]): every survivor, or the ones the KEY_IDX probe
    /// left (ADR-2707 decision 5). Computed here so publication does not need
    /// the directories, which the segment's last owner may already have
    /// released.
    groups: Vec<Vec<usize>>,
    /// Per entry of `groups`, its [`group_key`]: the order [`global_order`]
    /// sorts the group in under an ascending TopK.
    group_min_ts: Vec<i64>,
    /// Per entry of `groups`, its [`group_max_key`]: the order
    /// [`global_order`] sorts the group in under a descending TopK.
    group_max_ts: Vec<i64>,
    /// Per entry of `groups`, its [`group_pair`]: what a confirmed TopK's
    /// bound is tested against before a unit holding the group is opened
    /// ([`OwnedSeg::pair`]). Not the sort keys above, whose sentinels order a
    /// group and bound nothing.
    group_pairs: Vec<Option<(i64, i64)>>,
    /// Per entry of `groups`, the sum of its blocks' skip-index
    /// `record_count`: the rows a unit holding that group stands for
    /// ([`OwnedSeg::rows`]).
    group_rows: Vec<u64>,
    /// This segment's directories and carried whole object, one handle per
    /// published [`OwnedSeg`] of it.
    carried: CarrySlot,
}

impl PlannedBlocks {
    #[cfg(test)]
    fn new(
        indices: Vec<usize>,
        dirs: Arc<SegmentDirectories>,
        reservation: ravel_memory::Reservation,
    ) -> Self {
        Self::restricted(indices, None, dirs, reservation, None, None)
    }

    /// A segment's plan with no owners counted yet: until
    /// [`CarrySlot::set_owners`] runs, the directories and the whole object
    /// stay held for as long as the plan counts live. Only `dealt` (a
    /// subsequence of `indices`) is published to partitions when it is
    /// `Some`.
    fn restricted(
        indices: Vec<usize>,
        dealt: Option<&[usize]>,
        dirs: Arc<SegmentDirectories>,
        reservation: ravel_memory::Reservation,
        whole_object: Option<CarriedWholeObject>,
        sections: Option<ravel_query::CarriedPlanSections>,
    ) -> Self {
        let groups = row_groups(dealt.unwrap_or(&indices), dirs.page_dir());
        let l0 = &dirs.skip_index().l0;
        let bounds = |block: usize| l0.get(block).map(|e| (e.min_ts, e.max_ts));
        let GroupBounds {
            min_keys: group_min_ts,
            max_keys: group_max_ts,
            pairs: group_pairs,
        } = GroupBounds::of(&groups, bounds);
        let group_rows = groups
            .iter()
            .map(|group| {
                group
                    .iter()
                    .filter_map(|&block| l0.get(block))
                    .map(|e| u64::from(e.record_count))
                    .sum()
            })
            .collect();
        PlannedBlocks {
            indices: Arc::new(indices),
            groups,
            group_min_ts,
            group_max_ts,
            group_pairs,
            group_rows,
            carried: CarrySlot::new(
                CarriedDirs {
                    dirs,
                    sections,
                    _reservation: reservation,
                },
                whole_object,
            ),
        }
    }
}

/// What a segment's per-block `ts` bounds say about each of its row groups:
/// the two sort keys and the pair, each one entry per group.
struct GroupBounds {
    min_keys: Vec<i64>,
    max_keys: Vec<i64>,
    pairs: Vec<Option<(i64, i64)>>,
}

impl GroupBounds {
    /// The keys and pairs of `groups` (whole-object block indices), read
    /// through `bounds`, a block's skip-index level-0 `(min_ts, max_ts)`.
    fn of(groups: &[Vec<usize>], bounds: impl Fn(usize) -> Option<(i64, i64)> + Copy) -> Self {
        GroupBounds {
            min_keys: groups.iter().map(|g| group_key(g, bounds)).collect(),
            max_keys: groups.iter().map(|g| group_max_key(g, bounds)).collect(),
            pairs: groups.iter().map(|g| group_pair(g, bounds)).collect(),
        }
    }
}

/// A segment's directories, decoded once by the plan phase
/// ([`LogSegmentFetcher::plan_segment`]) and carried to every subset open
/// through [`OwnedSeg`] so the open reuses them via
/// `RlogReader::from_decoded` instead of decoding them again, together with
/// the fetch memory budget's reservation for them
/// ([`LogSegmentFetcher::reserve_carried_directories`]). Both are released
/// when the last handle drops.
pub(super) struct CarriedDirs {
    pub(super) dirs: Arc<SegmentDirectories>,
    /// The tail regions a tail-section plan read holds (ADR-5009 decision
    /// 1), placed by every subset open of the segment so none reads them
    /// again. `None` on every other plan route.
    pub(super) sections: Option<ravel_query::CarriedPlanSections>,
    _reservation: ravel_memory::Reservation,
}

/// What one owner of a segment takes from its [`CarrySlot`].
struct Carry {
    dirs: Option<Arc<CarriedDirs>>,
    whole_object: Option<CarriedWholeObject>,
}

/// Hands one handle on a segment's [`CarriedDirs`] and carried whole object to
/// each [`OwnedSeg`] published for it, and keeps its own until the last of
/// them has taken one. Each partition drops its handles when it finishes that
/// [`OwnedSeg`], so both reservations are released once every owner has
/// finished the segment rather than when the statement ends.
struct CarrySlot {
    state: std::sync::Mutex<CarrySlotState>,
}

struct CarrySlotState {
    dirs: Option<Arc<CarriedDirs>>,
    whole_object: Option<CarriedWholeObject>,
    /// Owners that have not taken their handles yet. `usize::MAX` until
    /// publication counts them.
    takers_left: usize,
}

impl CarrySlot {
    fn new(dirs: CarriedDirs, whole_object: Option<CarriedWholeObject>) -> Self {
        CarrySlot {
            state: std::sync::Mutex::new(CarrySlotState {
                dirs: Some(Arc::new(dirs)),
                whole_object,
                takers_left: usize::MAX,
            }),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, CarrySlotState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// How many [`OwnedSeg`]s are published for this segment: each calls
    /// [`Self::take`] once.
    fn set_owners(&self, owners: usize) {
        let mut state = self.lock();
        state.takers_left = owners;
        if owners == 0 {
            state.dirs = None;
            state.whole_object = None;
        }
    }

    /// One owner's handles. The slot lets its own go once every owner has
    /// taken one.
    fn take(&self) -> Carry {
        let mut state = self.lock();
        let carry = Carry {
            dirs: state.dirs.clone(),
            whole_object: state.whole_object.clone(),
        };
        state.takers_left = state.takers_left.saturating_sub(1);
        if state.takers_left == 0 {
            state.dirs = None;
            state.whole_object = None;
        }
        carry
    }
}

/// One relevant segment's contribution to [`PlanCounts`].
pub(super) struct PlannedUnit {
    /// The surviving blocks, grouped by row group, with the carried
    /// directories and whole object, or `None` when no block of this segment
    /// survives: no partition opens such a segment, so it keeps nothing
    /// resident and reserves nothing.
    planned: Option<PlannedBlocks>,
    /// The whole-segment prune stats ([`BlockMetrics::record_segment_totals`]
    /// consumes `blocks_total` and the postings drop). `blocks_scanned`/`pages`
    /// are zero here -- planning decodes nothing.
    pub(super) stats: ScanStats,
    /// The footer the plan fast path read for this segment (#693 part 3,
    /// deliverable 2), or `None` when the plan slow branch opened the scan
    /// instead. Carried to each subset open through [`OwnedSeg`] so the open
    /// reuses it and skips its own suffix probe.
    footer: Option<LogFooter>,
}

/// A [`PlannedUnit`] while the plan pass runs: its sections carry is decided
/// only once the pass is over, since a later segment's directories can take
/// it back ([`compute_plan_counts`]).
struct PendingUnit {
    planned: Option<PendingPlanned>,
    stats: ScanStats,
    footer: Option<LogFooter>,
}

/// The parts of a [`PlannedBlocks`] the plan pass has settled.
struct PendingPlanned {
    indices: Vec<usize>,
    dealt: Option<Vec<usize>>,
    dirs: Arc<SegmentDirectories>,
    reservation: ravel_memory::Reservation,
    whole_object: Option<CarriedWholeObject>,
}

impl PendingUnit {
    fn seal(self, sections: Option<ravel_query::CarriedPlanSections>) -> PlannedUnit {
        PlannedUnit {
            planned: self.planned.map(|p| {
                PlannedBlocks::restricted(
                    p.indices,
                    p.dealt.as_deref(),
                    p.dirs,
                    p.reservation,
                    p.whole_object,
                    sections,
                )
            }),
            stats: self.stats,
            footer: self.footer,
        }
    }
}

pub(super) type CountsFuture = Pin<Box<dyn Future<Output = DFResult<Arc<PlanCounts>>> + Send>>;

/// A future resolving the shared [`PlanCounts`] through `cell`: the first
/// partition to poll computes it (pruning every segment once), the rest await
/// that one computation. Errors are not cached, so a transient fetch failure
/// can be retried by a later poll. The tier-2 router's answer is resolved
/// through `routes` and kept whatever it was, so a retried plan pass does not
/// route again and the statement's routing figures and process totals move
/// once. `topk` is the direction of the confirmed `ts` TopK the scan feeds
/// ([`LogsScanExec::active_topk`]), if any; with `stripe_blocks` it selects
/// [`global_order`] in that direction. `limit` is the scan's
/// [`LogsScanExec::row_limit`], read by [`skips_sub_bound_plans`]. The pass
/// that fills `cell` records its [`SubBoundPlans`] in `metrics`; a failed or
/// cancelled one records nothing.
#[allow(clippy::too_many_arguments)]
pub(super) fn plan_counts_future(
    cell: Arc<OnceCell<Arc<PlanCounts>>>,
    routes: Arc<RoutesCell>,
    ctx: Arc<PartitionCtx>,
    segments: Arc<Vec<SegmentRef>>,
    plan_concurrency: usize,
    stripe_blocks: bool,
    topk: Option<TopKDirection>,
    limit: Option<usize>,
    plan_init_elapsed: Time,
    metrics: ExecutionPlanMetricsSet,
) -> CountsFuture {
    Box::pin(async move {
        let counts = cell
            .get_or_try_init(|| async {
                // Only the initializing partition runs this closure, so the
                // metric it records is the barrier's cost counted once.
                let started = Instant::now();
                let counts = compute_plan_counts(
                    &ctx,
                    &routes,
                    &segments,
                    plan_concurrency,
                    stripe_blocks,
                    topk,
                    limit,
                )
                .await;
                plan_init_elapsed.add_elapsed(started);
                if let Ok(counts) = &counts {
                    counts.sub_bound.record(&metrics);
                }
                counts
            })
            .await?;
        Ok(Arc::clone(counts))
    })
}

/// The whole-segment fast path's serve-if-fits verdict, resolved through
/// `cell` as [`plan_counts_future`] resolves the plan: the first partition to
/// poll computes it ([`compute_fast_path_verdict`]) and every partition awaits
/// that one result before its first open. `None`, and no I/O, unless the scan
/// has a `Contains` arm and a decoded cache ([`deferred_cap`]), and `None`
/// when `limited`: the scan carries a limit hint and no confirmed TopK, so the
/// query may stop after its first rows and its partitions go straight to their
/// opens without the verdict's directory reads.
pub(super) fn fast_path_verdict_future(
    limited: bool,
    cell: Arc<OnceCell<Arc<PlanCounts>>>,
    ctx: Arc<PartitionCtx>,
    segments: Arc<Vec<SegmentRef>>,
    concurrency: usize,
    plan_init_elapsed: Time,
) -> Option<CountsFuture> {
    if limited {
        return None;
    }
    let cap = deferred_cap(&ctx)?;
    Some(Box::pin(async move {
        let counts = cell
            .get_or_try_init(|| async {
                let started = Instant::now();
                let counts = compute_fast_path_verdict(&ctx, &segments, concurrency, cap).await;
                plan_init_elapsed.add_elapsed(started);
                counts
            })
            .await?;
        Ok(Arc::clone(counts))
    }))
}

/// Runs `read`, one segment's read and decode, in a task of its own, so the
/// decodes of the reads in flight can run on several runtime threads. The task
/// is spawned when the returned future is first polled, and its spans stay
/// children of the span current then. Dropping the returned future aborts the
/// task, which stops when it next yields to the runtime. A panic in `read`
/// resumes in the caller; a task the runtime cancelled is
/// [`DataFusionError::ExecutionJoin`].
async fn in_own_task<T: Send + 'static>(
    read: impl Future<Output = T> + Send + 'static,
) -> DFResult<T> {
    SpawnedTask::spawn(read.in_current_span())
        .join_unwind()
        .await
        .map_err(|e| DataFusionError::ExecutionJoin(Box::new(e)))
}

/// The per-segment figures behind [`DeferredVerdict::estimate_bytes`]: how
/// both passes compute one, and the decoded cache's memo of whole-object ones
/// ([`DecodedColumnCache::memoised_estimate`]). Owned so a read can carry it
/// into its task ([`in_own_task`]).
///
/// [`DecodedColumnCache::memoised_estimate`]: ravel_logseg::decoded_cache::DecodedColumnCache::memoised_estimate
struct SegmentEstimates {
    cache: Option<Arc<ravel_logseg::decoded_cache::DecodedColumnCache>>,
    tenant_hash: TenantHash,
    columns: ColumnSelection,
}

impl SegmentEstimates {
    fn new(ctx: &PartitionCtx) -> Self {
        SegmentEstimates {
            cache: ctx.fetcher.decoded_cache().map(Arc::clone),
            tenant_hash: ctx.tenant_hash,
            columns: ctx.columns.clone(),
        }
    }

    /// The memo's figure for all of `seg`'s blocks.
    fn memoised(&self, seg: &SegmentRef) -> Option<u64> {
        self.cache
            .as_ref()?
            .memoised_estimate(self.tenant_hash.0, seg.content_hash, &self.columns)
    }

    /// Memoises `bytes`, the figure for all of `seg`'s blocks.
    fn memoise(&self, seg: &SegmentRef, bytes: u64) {
        if let Some(cache) = &self.cache {
            cache.memoise_estimate(self.tenant_hash.0, seg.content_hash, &self.columns, bytes);
        }
    }

    /// The figure for `blocks` of `seg`, whose directories are `dirs`.
    fn compute(
        &self,
        seg: &SegmentRef,
        dirs: &SegmentDirectories,
        blocks: &[usize],
    ) -> Result<u64, LogFetchError> {
        dirs.decoded_set_estimate(&self.columns, blocks)
            .map_err(|source| LogFetchError::Corrupt {
                key: seg.data_object_key.clone(),
                source,
            })
    }

    /// The figure for the blocks some partition reads of the planned `seg`:
    /// the KEY_IDX probe's subset of the survivors when it named one, else
    /// the survivors. 0 when there is none. It goes through the memo only
    /// when those are all the blocks the object's skip index frames.
    fn of_plan(
        &self,
        seg: &SegmentRef,
        keyed: &ravel_query::KeyedSegmentPlan,
    ) -> Result<u64, LogFetchError> {
        let Some((indices, dirs, ..)) = &keyed.plan else {
            return Ok(0);
        };
        let read = keyed.key_blocks.as_deref().unwrap_or(indices);
        if read.is_empty() {
            return Ok(0);
        }
        let whole = read.iter().copied().eq(0..dirs.skip_index().l0.len());
        if !whole {
            return self.compute(seg, dirs, read);
        }
        if let Some(bytes) = self.memoised(seg) {
            return Ok(bytes);
        }
        let bytes = self.compute(seg, dirs, read)?;
        self.memoise(seg, bytes);
        Ok(bytes)
    }
}

/// What a read of [`compute_fast_path_verdict`] takes from its scan, owned so
/// the read can run [`in_own_task`].
struct VerdictReads {
    fetcher: LogSegmentFetcher,
    tenant_hash: TenantHash,
    estimates: SegmentEstimates,
    phase_accounting: PhaseAccounting,
}

impl VerdictReads {
    /// Reads `seg`'s directories and estimates the decoded bytes of all its
    /// blocks.
    async fn estimate(self: Arc<Self>, seg: SegmentRef) -> Result<u64, SqlError> {
        let plan = self.phase_accounting.plan();
        // A child of the plan entry's handle: the read charges the plan
        // entry as it happens, and the child keeps this read's own
        // figures for the wire split below.
        let reads = plan.child();
        let read = self
            .fetcher
            .block_range_fetcher()
            .fetch_plan_directories(&seg, self.tenant_hash, &reads)
            .await;
        let charged = reads.snapshot();
        let (footer, dirs, fetch) = read.map_err(SqlError::from)?;
        self.phase_accounting
            .add_plan_wire(&fetch.plan_wire_split(&charged));
        plan.add_decompressed_bytes(dirs.open_decompressed_bytes());
        let blocks = usize::try_from(footer.block_count).map_err(|_| {
            SqlError::LogFetch(LogFetchError::Corrupt {
                key: seg.data_object_key.clone(),
                source: LogSegError::Corrupted("footer block_count out of range".into()),
            })
        })?;
        let all: Vec<usize> = (0..blocks).collect();
        Ok(self.estimates.compute(&seg, &dirs, &all)?)
    }
}

/// The decoded-set estimate and [`deferred_verdict`] of a scan on the
/// whole-segment fast path, which runs no plan pass (ADR-3326, serve-if-fits
/// amendment, implementation note). A relevant segment's estimate comes from
/// the decoded cache's memo ([`DecodedColumnCache::memoised_estimate`]) when
/// it holds one for the tenant, object and projection; otherwise its
/// directories are read once through
/// [`fetch_plan_directories`](ravel_query::BlockRangeFetcher::fetch_plan_directories), the
/// plan pass's own directory read: its extents go through the fetcher's read
/// cache, and its requests are charged to the plan phase. The fast path keeps
/// every block of a relevant segment, so the estimate covers all of them and
/// is memoised on a miss.
///
/// At most `concurrency` reads are in flight, each read and its decode in a
/// task of its own ([`in_own_task`]); a segment whose estimate is memoised
/// spawns none. The estimates are summed, and memoised, here, as each read
/// completes.
///
/// [`DecodedColumnCache::memoised_estimate`]: ravel_logseg::decoded_cache::DecodedColumnCache::memoised_estimate
///
/// The reads stop as soon as the running sum fails [`deferred_verdict`]: the
/// verdict is then not-served whatever the remaining segments hold, so the
/// reads in flight are aborted, the remaining segments are not memoised, and
/// the estimate recorded is the sum read so far, flagged partial (ADR-3326,
/// serve-if-fits amendment, implementation note). An aborted read that had
/// already decoded has charged its bytes to the plan entry.
///
/// The result is a [`PlanCounts`] carrying only the verdict: no segment is
/// planned and nothing is published, so the fast path's routing and opens are
/// unchanged.
async fn compute_fast_path_verdict(
    ctx: &PartitionCtx,
    segments: &[SegmentRef],
    concurrency: usize,
    cap: u64,
) -> DFResult<Arc<PlanCounts>> {
    let verdict_reads = &Arc::new(VerdictReads {
        fetcher: ctx.plan_fetcher(),
        tenant_hash: ctx.tenant_hash,
        estimates: SegmentEstimates::new(ctx),
        phase_accounting: ctx.phase_accounting.clone(),
    });
    let mut reads = Vec::new();
    for (idx, seg) in segments.iter().enumerate() {
        if !LogSegmentFetcher::ts_range_relevant(seg, ctx.query.ts_min_ns, ctx.query.ts_max_ns) {
            continue;
        }
        refuse_unreadable_version(seg)?;
        reads.push(async move {
            if let Some(bytes) = verdict_reads.estimates.memoised(seg) {
                return Ok((idx, bytes, false));
            }
            let bytes = in_own_task(Arc::clone(verdict_reads).estimate(seg.clone())).await??;
            verdict_reads.estimates.memoise(seg, bytes);
            Ok::<(usize, u64, bool), DataFusionError>((idx, bytes, true))
        });
    }
    let relevant = reads.len();
    let mut stream = futures::stream::iter(reads).buffer_unordered(concurrency.max(1));
    let mut summed = 0usize;
    let mut verdict = deferred_verdict(0, cap, false);
    let mut footer_opened = vec![false; segments.len()];
    while let Some(read) = stream.next().await {
        let (idx, bytes, decoded) = read?;
        // Recorded where the read is consumed, not inside it: a read dropped
        // with the stream below leaves its object to the scan's open to
        // record, so each object is recorded once either way (issue #3745).
        if decoded {
            ctx.phase_accounting.plan().add_segments_opened(1);
            if let Some(flag) = footer_opened.get_mut(idx) {
                *flag = true;
            }
        }
        ctx.budget.check()?;
        summed += 1;
        verdict = deferred_verdict(verdict.estimate_bytes.saturating_add(bytes), cap, false);
        // The sum only grows, so once it is past the fit threshold the
        // verdict is final; dropping the stream aborts the reads in flight
        // and the estimate stays a lower bound.
        if !verdict.serve {
            break;
        }
    }
    drop(stream);
    let partial = summed < relevant;
    ctx.phase_accounting
        .decoded_cache()
        .record_deferred_verdict(verdict.estimate_bytes, verdict.serve, partial);
    let mut counts = PlanCounts::assemble(
        std::iter::repeat_with(|| None)
            .take(segments.len())
            .collect(),
        vec![false; segments.len()],
        0,
        KeyIndexPruning::default(),
        segments,
        false,
        None,
    );
    counts.deferred = Some(verdict);
    counts.probed = footer_opened;
    Ok(Arc::new(counts))
}

/// One segment's [`LogSegmentFetcher::plan_segment`] result: the surviving
/// whole-object block indices and this segment's decoded directories
/// (ADR-2414 decision A1), stats, a carried footer (skip-decidable
/// branches), and a carried whole-object body (the fallback branch, issue
/// #835). `None` when the segment was pruned by ts bounds alone and never
/// reached the fetcher.
type PlanSegmentResult = Option<(
    Vec<usize>,
    Arc<SegmentDirectories>,
    ScanStats,
    Option<LogFooter>,
    Option<CarriedWholeObject>,
)>;

/// The direction of the scan's confirmed `ts` TopK when the scan is on the
/// threshold route of ADR-5173: `topk` is that direction
/// ([`LogsScanExec::topk_direction`]) and a read cache is wired
/// (`stripe_blocks`). `None` off the route. It is the one test of the route
/// in the plan: [`PlanCounts::assemble`] publishes in [`global_order`]
/// exactly when it is `Some`, and [`skips_sub_bound_plans`] reads the same
/// answer. [`LogsScanExec::whole_segment_fast_path`] reads it too, so the
/// refusal that sends a scan to the plan and the plan agree on the route.
pub(super) fn threshold_route(
    stripe_blocks: bool,
    topk: Option<TopKDirection>,
) -> Option<TopKDirection> {
    topk.filter(|_| stripe_blocks)
}

/// Whether this scan opens its segments at or under
/// [`LogSegmentFetcher::plan_whole_object_bound`] unplanned (ADR-2677
/// decision 2). `sub_bound` is the count of them that are relevant to the
/// query window ([`may_skip_plan`]). A keyed query
/// counts the ones above the block-range threshold too: the plan pass probes
/// their KEY_IDX instead of planning them, and leaves unplanned every one the
/// probe does not drop. Counted over the whole segment list
/// once, inside the shared plan pass, so every partition routes every segment
/// the same way.
///
/// Off the threshold route (`threshold_route` false) the answer is yes when
/// `sub_bound` is at least `target_partitions`. An unplanned segment has one
/// owner, so with fewer such segments than partitions the unplanned route
/// would leave partitions idle that the planned route stripes blocks over
/// when a read cache is wired (ADR-0102). Those scans keep planning every
/// segment, unless their limit is under the segments' rows.
///
/// `limit` is the scan's pushed fetch or limit hint
/// ([`LogsScanExec::row_limit`]). One below the summed
/// [`SegmentRef::sample_count`] of the counted segments makes one segment
/// enough (ADR-2677, limited-scan amendment): the scan may end before it
/// reads them all, and a plan would read each of them first. A limit at or
/// above that sum cannot end a scan made only of such segments early, so it
/// keeps the partition count. A count of 0 adds nothing to the sum. The cost
/// is the striping: when few rows match, the scan still reads every such
/// segment, and one partition decodes each.
///
/// On the threshold route ([`threshold_route`]) the answer is yes whenever the
/// scan holds one such segment, whatever `target_partitions` is (ADR-5173
/// decision 1): a plan of such a segment would read it whole before the TopK
/// has a bound that could exclude its catalog span. The unit still has one
/// owner, so a queue of fewer units than partitions leaves the other
/// partitions without one. With no such segment there is nothing to leave
/// unplanned and the answer is no, as off the route.
///
/// A segment the tier-2 router pruned is never opened, and one it answered
/// with a block set above the whole-object bound is planned, so neither
/// counts.
fn skips_sub_bound_plans(
    ctx: &PartitionCtx,
    segments: &[SegmentRef],
    routes: &[Option<SegmentRoute>],
    target_partitions: usize,
    threshold_route: bool,
    limit: Option<usize>,
) -> SubBoundPlans {
    let (sub_bound, rows) = segments
        .iter()
        .zip(routes)
        .filter(|(seg, route)| {
            !routed_past_the_plan_skip(ctx, seg, route.as_ref())
                && may_skip_plan(ctx, seg)
                && LogSegmentFetcher::ts_range_relevant(
                    seg,
                    ctx.query.ts_min_ns,
                    ctx.query.ts_max_ns,
                )
        })
        .fold((0usize, 0u64), |(count, rows), (seg, _)| {
            (count + 1, rows.saturating_add(seg.sample_count))
        });
    let may_end_early = limit.is_some_and(|n| u64::try_from(n).is_ok_and(|n| n < rows));
    let needed = if threshold_route || may_end_early {
        1
    } else {
        target_partitions.max(1)
    };
    SubBoundPlans {
        segments: sub_bound,
        needed,
        skipped: sub_bound >= needed,
    }
}

/// Whether the tier-2 router's answer for `seg` takes it off the unplanned
/// route: pruned, or a block set over an object above
/// [`LogSegmentFetcher::plan_whole_object_bound`], which is planned
/// restricted to the set.
fn routed_past_the_plan_skip(
    ctx: &PartitionCtx,
    seg: &SegmentRef,
    route: Option<&SegmentRoute>,
) -> bool {
    match route {
        Some(SegmentRoute::Pruned) => true,
        Some(SegmentRoute::Blocks(_)) => seg.object_size > ctx.fetcher.plan_whole_object_bound(),
        Some(SegmentRoute::Uncovered) | None => false,
    }
}

/// What the tier-2 router answered for one scan: per segment, in scan order,
/// its route (`None` for a ts-irrelevant segment, and for every segment of a
/// scan that does not route), and the figures for `stats.keyIndex`.
pub(super) struct ScanRoutes {
    routes: Vec<Option<SegmentRoute>>,
    figures: Option<RouteFigures>,
}

/// The router's answer for one scan, or its error, resolved once by the first
/// plan pass and reused by every retry ([`plan_counts_future`]).
pub(super) type RoutesCell = OnceCell<Result<Arc<ScanRoutes>, Arc<DataFusionError>>>;

/// [`route_segments`] through `cell`: the first call routes, every later one
/// reads its answer or its error.
async fn routes_once(
    ctx: &PartitionCtx,
    cell: &RoutesCell,
    segments: &[SegmentRef],
) -> DFResult<Arc<ScanRoutes>> {
    cell.get_or_init(|| async {
        route_segments(ctx, segments)
            .await
            .map(Arc::new)
            .map_err(Arc::new)
    })
    .await
    .clone()
    .map_err(DataFusionError::Shared)
}

/// Run the tier-2 router once over the ts-relevant segments, before the plan
/// pass's per-segment loop (ADR-3692 decision 4). A scan with no
/// declared-key equality, or one resolved without parts, routes nothing and
/// reports no figures.
async fn route_segments(ctx: &PartitionCtx, segments: &[SegmentRef]) -> DFResult<ScanRoutes> {
    let mut routed = ScanRoutes {
        routes: vec![None; segments.len()],
        figures: None,
    };
    let Some((route_ctx, pool)) = &ctx.key_index_route else {
        return Ok(routed);
    };
    // One key arm, an equality or an `IN` set; the provider routes nothing
    // else (`LogsTableProvider::scan_key_index_route`).
    let key_set = match (ctx.query.key_equals.as_slice(), &ctx.query.key_in) {
        ([arm], None) => log_key_set(arm),
        ([], Some(set)) => log_key_in_set(set),
        _ => return Ok(routed),
    }
    .map_err(|e| DataFusionError::External(e.into()))?;
    if route_ctx.parts.origin.len() != segments.len() {
        tracing::warn!(
            origins = route_ctx.parts.origin.len(),
            segments = segments.len(),
            "logs key-index route: part origins do not match the scan's segments; \
             every segment is left to tier 1"
        );
        return Ok(routed);
    }
    let (ts_min, ts_max) = (ctx.query.ts_min_ns, ctx.query.ts_max_ns);
    let mut positions = Vec::new();
    let mut kept = Vec::new();
    let mut origin = Vec::new();
    for (idx, (seg, o)) in segments.iter().zip(&route_ctx.parts.origin).enumerate() {
        if LogSegmentFetcher::ts_range_relevant(seg, ts_min, ts_max) {
            positions.push(idx);
            kept.push(seg.clone());
            origin.push(*o);
        }
    }
    let snapshot = Snapshot {
        segments: kept,
        ..Snapshot::default()
    };
    let parts = SnapshotParts::new(route_ctx.parts.parts.clone(), origin);
    let reader = LogLeafRangeReader::new(&ctx.fetcher, ctx.tenant_hash);
    let budget = PoolLeafBudget(Arc::clone(pool));
    let input = RouteInput {
        catalog: &route_ctx.catalog,
        snapshot: &snapshot,
        parts: &parts,
        signal: ravel_types::Signal::Logs,
        tenant_hash: ctx.tenant_hash,
        key_set: &key_set,
        accounting: &ctx.phase_accounting,
        reader: &reader,
        budget: &budget,
        limits: KeyIndexLeafLimits::default(),
        tier_one: ravel_query::key_index_route::TierOneCost::for_logs(&ctx.fetcher),
    };
    let (routes, figures) = match route_ctx.max_probed_parts {
        Some(max_parts) => route_with_max_parts(input, max_parts).await,
        None => route(input).await,
    }
    .map_err(|e| DataFusionError::External(e.into()))?;
    for (idx, segment_route) in positions.into_iter().zip(routes) {
        routed.routes[idx] = Some(segment_route);
    }
    routed.figures = Some(figures);
    Ok(routed)
}

/// Whether `seg` is one [`skips_sub_bound_plans`] may open unplanned: at or
/// under [`LogSegmentFetcher::plan_whole_object_bound`]. For a query with
/// KEY_IDX equalities one above [`LogSegmentFetcher::block_range_threshold`]
/// is probed first ([`LogSegmentFetcher::probe_segment_keyed`]) and opened
/// only when no key is absent.
fn may_skip_plan(ctx: &PartitionCtx, seg: &SegmentRef) -> bool {
    !ctx.fetcher.plans_segment(seg)
}

/// One plan-pass read: the plan of a planned segment, or the KEY_IDX probe of
/// a keyed segment the scan opens unplanned.
enum PlanPassRead {
    Planned {
        keyed: Box<ravel_query::KeyedSegmentPlan>,
        /// [`SegmentEstimates::of_plan`]; 0 in a scan that needs no estimate.
        estimate: u64,
    },
    Probed(KeyIndexPruning),
}

/// What a read of [`compute_plan_counts`] takes from its scan, owned so the
/// read can run [`in_own_task`].
struct PlanReads {
    fetcher: LogSegmentFetcher,
    tenant_hash: TenantHash,
    /// [`plan_pass_query`] of the scan's query.
    query: LogQuery,
    phase_accounting: PhaseAccounting,
    /// `Some` when the scan needs a decoded-set estimate ([`deferred_cap`]).
    estimates: Option<SegmentEstimates>,
}

impl PlanReads {
    /// Probes `seg` when `probe_only`, else plans it, from the router's
    /// `blocks` when it named some, and takes its decoded-set estimate when
    /// the scan needs one.
    async fn read(
        self: Arc<Self>,
        seg: SegmentRef,
        probe_only: bool,
        blocks: Option<Vec<u32>>,
    ) -> Result<PlanPassRead, LogFetchError> {
        let (seg, query, tenant_hash) = (&seg, &self.query, self.tenant_hash);
        let (plan, key_index) = (
            self.phase_accounting.plan(),
            self.phase_accounting.key_index(),
        );
        if probe_only {
            // The probe reads the footer and nothing else on the plan
            // handle, so every plan byte it moves is a tail-section byte.
            // It charges a child of that handle: the plan entry holds
            // each read as it happens, and the child this probe's own
            // figures for the wire split.
            let probe = plan.child();
            let read = self
                .fetcher
                .probe_segment_keyed(seg, tenant_hash, query, &probe, key_index)
                .await;
            let probed = probe.snapshot();
            self.phase_accounting
                .add_plan_wire(&BlockRangeStats::default().plan_wire_split(&probed));
            return read.map(PlanPassRead::Probed);
        }
        let keyed = if let Some(blocks) = blocks {
            self.fetcher
                .plan_segment_routed(seg, tenant_hash, query, &blocks, plan, key_index)
                .await?
        } else {
            self.fetcher
                .plan_segment_keyed(seg, tenant_hash, query, plan, key_index)
                .await?
        };
        let estimate = match &self.estimates {
            Some(estimates) => estimates.of_plan(seg, &keyed)?,
            None => 0,
        };
        Ok(PlanPassRead::Planned {
            keyed: Box::new(keyed),
            estimate,
        })
    }
}

/// The directories reservation `reserve` takes, with the sections carries
/// already kept giving way to it: while it is refused, the latest position in
/// `kept` releases its carry from `sections` and leaves `carried_bytes`, and
/// `reserve` is asked again, so only as many carries are released as the
/// directories need. Any refusal sets `closed`. The refusal is returned once
/// no kept carry is left.
fn reserve_giving_way<R, C, E>(
    kept: &mut Vec<usize>,
    sections: &mut [Option<C>],
    carried_bytes: &mut u64,
    closed: &mut bool,
    byte_len: impl Fn(&C) -> u64,
    mut reserve: impl FnMut() -> Result<R, E>,
) -> Result<R, E> {
    loop {
        match reserve() {
            Ok(reservation) => return Ok(reservation),
            Err(refused) => {
                *closed = true;
                let Some(released) = kept.pop() else {
                    return Err(refused);
                };
                if let Some(carry) = sections.get_mut(released).and_then(Option::take) {
                    *carried_bytes -= byte_len(&carry);
                }
            }
        }
    }
}

/// Prune every segment once (no block decode) to build the shared block plan.
///
/// The prunes run `plan_concurrency` at a time (`buffer_unordered`, consumed
/// as each completes rather than after the whole pass). Each segment's read
/// and decode runs in a task of its own ([`in_own_task`]), spawned when the
/// segment enters that window, so the decodes can use several runtime threads;
/// the loop that reserves, counts and orders their results stays in the
/// calling task, and dropping the pass aborts the tasks in flight. When the
/// scan needs a decoded-set estimate ([`deferred_cap`]) the task computes its
/// segment's too, or takes it from the memo ([`SegmentEstimates::of_plan`]),
/// after the directory read, which the scan needs either way; the loop only
/// sums them. Results are written into a position-indexed `Vec` so `segs`
/// keeps snapshot order and [`PlanCounts::publish`] can still index it by
/// segment position even though completion order does not match it. Every
/// partition awaits this whole pass
/// before it drains anything, so the plan phase sits alone on the query's
/// critical path: run serially it costs one object-store round trip per
/// segment in sequence (issue #691 measured about 20 minutes per statement on
/// 8424 objects, one GET in flight for the whole time). Concurrency here
/// changes only how many of those reads are in flight, never their count
/// (still one plan read sequence per segment) or their semantics (the first
/// error aborts the plan, and `get_or_try_init` does not cache it). Which
/// error that is became scheduling-dependent when the pass moved to
/// completion order: a query whose segments fail differently can surface
/// either one. The
/// fetcher's own in-flight GET semaphore remains the global bound, so an
/// oversized `plan_concurrency` is safe.
///
/// `plan_concurrency` here is `self.target_partitions`, the query's SQL
/// partition count -- not `--store-get-concurrency`'s object-store GET
/// limiter (ADR-1195), which bounds in-flight wire requests process-wide
/// and, since ADR-1195 T2, is a separate knob from this one.
///
/// `plan_concurrency` also bounds how many carried whole objects (issue #835)
/// this pass retains at once (issue #835 follow-up): the first
/// `plan_concurrency` segments to COMPLETE with a carried whole object (not
/// the first `plan_concurrency` by segment position -- completion order under
/// `buffer_unordered` is scheduling-dependent) keep their bytes; every later
/// one has its `whole_object` forced to `None` before it is stored, so its
/// subset open pays a real re-fetch in the scan phase instead of holding
/// bytes the rest of the pass has not yet caught up to consuming. See this
/// module's doc, "Whole-object fallback carry, and its memory bound".
///
/// Decoded directories are reserved when this loop takes a result, after the
/// decode. Up to `plan_concurrency` finished results can wait for that at once,
/// outside the fetch memory budget.
///
/// The tail bytes a tail-section plan read offers (ADR-5009 decision 1,
/// [`ravel_query::PlanSections`]) are bounded the same way, by a count of
/// their own: the first `plan_concurrency` segments with a surviving block to
/// complete with them keep them, reserved here only after the segment's
/// directories are, and every later one carries its footer and directories
/// alone, so its scan reads its own tail. A refused reservation drops them
/// the same way. Sections give way to directories: when a segment's
/// directories reservation is refused, the sections already kept are
/// released, latest first, until it fits, and no later segment keeps any;
/// the statement fails only when the directories do not fit with no sections
/// held.
// Issue #693 part 3: the predicate-free full-window fast path in `execute`
// skips this whole pass; see `owned_whole_segments` and `plan_segment_fast`.
async fn compute_plan_counts(
    ctx: &PartitionCtx,
    routes: &RoutesCell,
    segments: &[SegmentRef],
    plan_concurrency: usize,
    stripe_blocks: bool,
    topk: Option<TopKDirection>,
    limit: Option<usize>,
) -> DFResult<Arc<PlanCounts>> {
    // Not-yet-polled futures, one per segment tagged with its snapshot
    // position, so `buffer_unordered` decides how many run at once and the
    // consumer loop below can still store each result at its original index.
    // Built with a loop rather than a `map` closure: a closure returning a
    // future that borrows its argument cannot satisfy the higher-ranked bound
    // this `Send` boxed future needs.
    let routed = routes_once(ctx, routes, segments).await?;
    let (routes, figures) = (&routed.routes, routed.figures);
    let deferred_cap = deferred_cap(ctx);
    let reads = &Arc::new(PlanReads {
        fetcher: ctx.plan_fetcher(),
        tenant_hash: ctx.tenant_hash,
        query: plan_pass_query(&ctx.query),
        phase_accounting: ctx.phase_accounting.clone(),
        estimates: deferred_cap.map(|_| SegmentEstimates::new(ctx)),
    });
    let mut prunes = Vec::with_capacity(segments.len());
    let mut unplanned = vec![false; segments.len()];
    let mut probed = vec![false; segments.len()];
    let mut key_index = KeyIndexPruning::default();
    let sub_bound = skips_sub_bound_plans(
        ctx,
        segments,
        routes,
        plan_concurrency,
        threshold_route(stripe_blocks, topk).is_some(),
        limit,
    );
    let skip_sub_bound = sub_bound.skipped;
    for (idx, seg) in segments.iter().enumerate() {
        // Refuse an unreadable version BEFORE the plan probe, not after. This
        // is a second entry point into the fetch layer alongside the three
        // route choices below, and `plan_segment` issues its footer probe
        // before the open phase can reject the version -- so without this the
        // ordering guarantee holds on the scan path and quietly fails here.
        refuse_unreadable_version(seg)?;
        // ADR-3692 decision 4: a segment the leaves prune is never opened,
        // whatever its size, and one they answer with a block set needs no
        // KEY_IDX read. Only an uncovered segment, and every segment of a
        // scan built without parts (Flight SQL's pinned path, a worker slice,
        // EXPLAIN, a refused parts charge), takes the tier-1 routes below.
        let blocks = match &routes[idx] {
            Some(SegmentRoute::Pruned) => {
                key_index.segments_pruned += 1;
                continue;
            }
            Some(SegmentRoute::Blocks(set)) => Some(set.as_slice()),
            Some(SegmentRoute::Uncovered) | None => None,
        };
        if blocks.is_some()
            && skip_sub_bound
            && !routed_past_the_plan_skip(ctx, seg, routes[idx].as_ref())
        {
            unplanned[idx] = true;
            continue;
        }
        // ADR-2677 decision 2: at or under the bound the plan would read the
        // object whole only to count its survivors, so the scan reads it once
        // instead, when the scan has enough such segments to fill its
        // partitions, has a limit below their rows, or is on the threshold
        // route (see `skips_sub_bound_plans`).
        // ADR-2707 decision 5: a keyed one above the block-range threshold is
        // probed here instead, and left unplanned unless a key is absent.
        let probe_only = blocks.is_none() && skip_sub_bound && may_skip_plan(ctx, seg);
        if probe_only {
            if !LogSegmentFetcher::ts_range_relevant(seg, ctx.query.ts_min_ns, ctx.query.ts_max_ns)
            {
                continue;
            }
            // The probe is issued only where it reads, so a `Probed` result
            // below always stands for a decoded footer (`probed`).
            if !ctx.fetcher.key_probe_reads(seg, &reads.query) {
                unplanned[idx] = true;
                continue;
            }
        }
        prunes.push(async move {
            let blocks = blocks.map(<[u32]>::to_vec);
            let read = Arc::clone(reads).read(seg.clone(), probe_only, blocks);
            (idx, in_own_task(read).await)
        });
    }
    let budget = plan_concurrency.max(1);
    let mut stream = futures::stream::iter(prunes).buffer_unordered(budget);
    let mut pending: Vec<Option<PendingUnit>> = std::iter::repeat_with(|| None)
        .take(segments.len())
        .collect();
    let mut sections: Vec<Option<ravel_query::CarriedPlanSections>> =
        std::iter::repeat_with(|| None)
            .take(segments.len())
            .collect();
    // Positions holding a sections carry, in the order they were kept: the
    // order a refused directories reservation releases them in, latest first.
    let mut sections_kept: Vec<usize> = Vec::new();
    let mut sections_seen = 0usize;
    let mut sections_closed = false;
    let mut full_reads = 0usize;
    // Only the RETAINED carried bytes -- the first `budget` segments to
    // complete with a whole object, and the first `budget` with tail sections
    // -- are summed here, so `carried_peak` is the true peak
    // `compute_plan_counts` holds at once, not the whole corpus. A dropped
    // carry never reaches this sum; a released sections carry leaves it.
    let mut carried_bytes = 0u64;
    let mut carried_peak = 0u64;
    let mut carried_seen = 0usize;
    let mut skip_idx_dropped = 0u64;
    let mut deferred_estimate = 0u64;
    while let Some((idx, read)) = stream.next().await {
        let entry = read?.map_err(SqlError::from)?;
        ctx.budget.check()?;
        let (keyed, estimate) = match entry {
            PlanPassRead::Planned { keyed, estimate } => (*keyed, estimate),
            PlanPassRead::Probed(probe) => {
                key_index.segments_pruned += probe.segments_pruned;
                unplanned[idx] = probe.segments_pruned == 0;
                probed[idx] = true;
                continue;
            }
        };
        deferred_estimate = deferred_estimate.saturating_add(estimate);
        ctx.phase_accounting.add_plan_wire(&keyed.plan_wire);
        key_index.segments_pruned += keyed.key_index.segments_pruned;
        key_index.blocks_pruned += keyed.key_index.blocks_pruned;
        if keyed.key_blocks.as_ref().is_some_and(Vec::is_empty) {
            skip_idx_dropped += 1;
        }
        let entry: PlanSegmentResult = keyed.plan;
        if let Some((indices, dirs, stats, footer, whole_object)) = entry {
            // The blocks some partition reads: the KEY_IDX probe's subset of
            // the survivors when it named one.
            let survivors = keyed.key_blocks.as_ref().map_or(indices.len(), Vec::len);
            // A relevant segment planned from the skip index, or from its
            // directories and BLOOM (ADR-5009 decision 1), carries its footer
            // forward; the whole-object fallback (#761) carries none.
            if footer.is_none() {
                full_reads += 1;
            }
            let whole_object = match whole_object {
                // `survivors > 0` mirrors the condition `PlanCounts::publish`
                // uses to decide whether any partition ever opens this
                // segment: a zero-survivor segment is dropped there, so
                // spending the budget on its carry here would retain bytes
                // no partition ever reuses and starve a segment that would
                // have.
                Some(w) if survivors > 0 && carried_seen < budget => {
                    carried_seen += 1;
                    carried_bytes += w.byte_len();
                    carried_peak = carried_peak.max(carried_bytes);
                    Some(w)
                }
                // Either no whole object to begin with, no surviving block to
                // spend it on, or one arrived after the budget was already
                // spent by earlier completions: drop it before it is ever
                // stored, so it is never retained and never charged as
                // reused.
                _ => None,
            };
            // Only a segment some partition will open keeps its directories,
            // and only then are they reserved: `PlanCounts::publish` skips a
            // zero-survivor segment, so carrying them would hold decoded
            // bytes nothing reuses.
            let planned = if survivors > 0 {
                // The directories first: a sections carry is an optimisation
                // and gives way, latest first, before a refusal here can fail
                // the statement.
                let reservation = match reserve_giving_way(
                    &mut sections_kept,
                    &mut sections,
                    &mut carried_bytes,
                    &mut sections_closed,
                    ravel_query::CarriedPlanSections::byte_len,
                    || ctx.fetcher.reserve_carried_directories(&dirs),
                ) {
                    Ok(reservation) => reservation,
                    Err(refused) => return Err(SqlError::from(refused).into()),
                };
                // Then the tail bytes, never reserved for a segment past the
                // cap or after a release: such a segment carries its footer
                // and directories alone. A refusal drops them the same way.
                if let Some(offered) = keyed.sections
                    && !sections_closed
                    && sections_seen < budget
                    && let Ok(carry) = ctx.fetcher.reserve_carried_sections(offered)
                {
                    sections_seen += 1;
                    carried_bytes += carry.byte_len();
                    carried_peak = carried_peak.max(carried_bytes);
                    sections[idx] = Some(carry);
                    sections_kept.push(idx);
                }
                Some(PendingPlanned {
                    indices,
                    dealt: keyed.key_blocks,
                    dirs,
                    reservation,
                    whole_object,
                })
            } else {
                None
            };
            pending[idx] = Some(PendingUnit {
                planned,
                stats,
                footer,
            });
        }
    }
    let segs: Vec<Option<PlannedUnit>> = pending
        .into_iter()
        .zip(sections)
        .map(|(unit, sections)| unit.map(|unit| unit.seal(sections)))
        .collect();
    // `carried_bytes` can shrink inside the loop (a sections carry released
    // for a directories reservation), so the peak is tracked at every growth.
    ctx.phase_accounting
        .plan()
        .observe_intermediate_bytes(carried_peak);
    let deferred = deferred_cap.map(|cap| {
        let verdict = deferred_verdict(deferred_estimate, cap, skip_sub_bound);
        ctx.phase_accounting
            .decoded_cache()
            .record_deferred_verdict(verdict.estimate_bytes, verdict.serve, false);
        verdict
    });
    let mut counts = PlanCounts::assemble(
        segs,
        unplanned,
        full_reads,
        key_index,
        segments,
        stripe_blocks,
        topk,
    );
    counts.sub_bound = sub_bound;
    counts.deferred = deferred;
    counts.probed = probed;
    counts.route_figures = figures.map(|route| RoutedFigures {
        route,
        skip_idx_dropped,
    });
    Ok(Arc::new(counts))
}

/// Which of a segment's blocks one published unit carries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum UnitBlocks {
    /// An unplanned segment ([`PlanCounts::unplanned`]), opened whole.
    Unplanned,
    /// A run of whole row groups, opened once: positions into the segment's
    /// [`PlannedBlocks::groups`], ascending.
    Groups(Vec<usize>),
    /// Every block the plan publishes for the segment.
    All,
}

/// How many row groups one run of a segment with `groups` surviving row
/// groups holds when the scan has `partitions` partitions: `ceil(groups /
/// partitions)`, so the segment splits into at most `min(groups, partitions)`
/// runs and is opened at most that many times.
fn run_len(groups: usize, partitions: usize) -> usize {
    groups.div_ceil(partitions.max(1)).max(1)
}

impl PlanCounts {
    /// The plan of `segments`, publishing in [`global_order`] when the scan
    /// stripes blocks (`stripe_blocks`, a read cache is wired) and feeds a
    /// confirmed `ts` TopK (`topk`, in its direction), and in visit order
    /// otherwise.
    fn assemble(
        segs: Vec<Option<PlannedUnit>>,
        unplanned: Vec<bool>,
        full_reads: usize,
        key_index: KeyIndexPruning,
        segments: &[SegmentRef],
        stripe_blocks: bool,
        topk: Option<TopKDirection>,
    ) -> Self {
        let global = threshold_route(stripe_blocks, topk).map(|direction| {
            (
                direction,
                global_order(&segs, &unplanned, segments, direction),
            )
        });
        PlanCounts {
            segs,
            unplanned,
            probed: Vec::new(),
            full_reads,
            global,
            key_index,
            deferred: None,
            route_figures: None,
            sub_bound: SubBoundPlans::default(),
        }
    }

    /// Whether the scan serves its Contains-deferred columns from the decoded
    /// cache: the plan pass's [`DeferredVerdict`], false when it made none.
    pub(super) fn serves_deferred(&self) -> bool {
        self.deferred.is_some_and(|v| v.serve)
    }

    /// Whether the plan pass decoded segment `seg_idx`'s footer without
    /// planning it and recorded that open under the plan phase: the scan's
    /// open of it records none (issue #3745).
    pub(super) fn footer_opened(&self, seg_idx: usize) -> bool {
        self.probed.get(seg_idx).copied().unwrap_or(false)
    }

    /// The plan pass's decoded-set verdict, when it made one.
    #[cfg(test)]
    pub(super) fn deferred_verdict(&self) -> Option<DeferredVerdict> {
        self.deferred
    }

    fn planned(&self, seg_idx: usize) -> Option<&PlannedBlocks> {
        self.segs
            .get(seg_idx)
            .and_then(Option::as_ref)
            .and_then(|unit| unit.planned.as_ref())
    }

    fn is_unplanned(&self, seg_idx: usize) -> bool {
        self.unplanned.get(seg_idx).copied().unwrap_or(false)
    }

    /// The rows of `segments` no published unit stands for: every segment the
    /// plan left neither planned nor unplanned (out of the ts range, pruned by
    /// a KEY_IDX route or probe, no surviving block) and every block of a
    /// planned segment it did not publish (the skip index's prune, the KEY_IDX
    /// block prune). The scan's rows-consumed counter
    /// ([`super::METRIC_ROWS_CONSUMED`]) takes these once, from partition 0,
    /// and each unit's own [`OwnedSeg::rows`] when its partition finishes it.
    /// Sums are checked and saturate at `u64::MAX`.
    pub(super) fn unpublished_rows(&self, segments: &[SegmentRef]) -> u64 {
        segments
            .iter()
            .enumerate()
            .map(|(seg_idx, seg)| {
                let published = if self.is_unplanned(seg_idx) {
                    seg.sample_count
                } else {
                    self.planned(seg_idx).map_or(0, |planned| {
                        planned
                            .group_rows
                            .iter()
                            .try_fold(0u64, |acc, rows| acc.checked_add(*rows))
                            .unwrap_or(u64::MAX)
                    })
                };
                seg.sample_count.saturating_sub(published)
            })
            .try_fold(0u64, |acc, rows| acc.checked_add(rows))
            .unwrap_or(u64::MAX)
    }

    /// The units this plan publishes for `partitions` partitions, in
    /// publication order, as `(snapshot segment index, blocks)` (ADR-0102
    /// decision 1):
    ///
    /// - Under [`global_order`] (a read cache with a confirmed `ts` TopK, at
    ///   any partition count), the dealt runs of [`global_runs`].
    /// - With `stripe_blocks` otherwise (a read cache and more than one
    ///   partition), segments in `order` (see [`visit_order`]), each planned
    ///   one of `G` surviving row groups as runs of [`run_len`]`(G,
    ///   partitions)` consecutive row groups in group order, so it is opened
    ///   at most `min(G, partitions)` times, and each unplanned one as one
    ///   unit.
    /// - Without `stripe_blocks`, one unit per segment in `order` that has a
    ///   surviving block or is unplanned.
    ///
    /// A segment with no surviving block publishes nothing.
    pub(super) fn units(
        &self,
        order: &[usize],
        stripe_blocks: bool,
        partitions: usize,
    ) -> Vec<(usize, UnitBlocks)> {
        if let Some((direction, global)) = &self.global {
            return global_runs(global, partitions, *direction);
        }
        let mut units = Vec::new();
        for &seg_idx in order {
            if self.is_unplanned(seg_idx) {
                units.push((seg_idx, UnitBlocks::Unplanned));
                continue;
            }
            let Some(planned) = self.planned(seg_idx) else {
                continue;
            };
            if stripe_blocks {
                let positions: Vec<usize> = (0..planned.groups.len()).collect();
                let len = run_len(positions.len(), partitions);
                units.extend(
                    positions
                        .chunks(len)
                        .map(|run| (seg_idx, UnitBlocks::Groups(run.to_vec()))),
                );
            } else {
                units.push((seg_idx, UnitBlocks::All));
            }
        }
        units
    }

    /// [`Self::units`] as the [`OwnedSeg`]s a [`UnitQueue`] hands out. Each
    /// segment's owners are counted first, so its [`CarrySlot`] lets its own
    /// handles go as the last unit takes one and the carry is then released
    /// when the last owner finishes its unit. A second publication from the
    /// same plan finds the slots empty and carries nothing.
    pub(super) fn publish(
        &self,
        segments: &[SegmentRef],
        order: &[usize],
        stripe_blocks: bool,
        partitions: usize,
    ) -> VecDeque<OwnedSeg> {
        let units = self.units(order, stripe_blocks, partitions);
        let mut owners = vec![0usize; self.segs.len()];
        for &(seg_idx, _) in &units {
            if let Some(count) = owners.get_mut(seg_idx) {
                *count += 1;
            }
        }
        for (seg_idx, &count) in owners.iter().enumerate() {
            if let Some(planned) = self.planned(seg_idx) {
                planned.carried.set_owners(count);
            }
        }
        units
            .into_iter()
            .filter_map(|(seg_idx, blocks)| {
                let seg = segments.get(seg_idx)?.clone();
                if blocks == UnitBlocks::Unplanned {
                    return Some(OwnedSeg {
                        rows: seg.sample_count,
                        pair: Some(catalog_span(&seg)),
                        seg,
                        ordinal: seg_idx,
                        indices: Vec::new(),
                        survivors: None,
                        footer: None,
                        whole_object: None,
                        dirs: None,
                        unplanned: true,
                        footer_counted: self.footer_opened(seg_idx),
                        hold: None,
                    });
                }
                let unit = self.segs.get(seg_idx)?.as_ref()?;
                let planned = unit.planned.as_ref()?;
                let (indices, rows, pair) = match blocks {
                    UnitBlocks::Groups(run) => (
                        run.iter()
                            .filter_map(|&pos| planned.groups.get(pos))
                            .flatten()
                            .copied()
                            .collect(),
                        run.iter()
                            .filter_map(|&pos| planned.group_rows.get(pos))
                            .sum(),
                        union_pairs(
                            run.iter()
                                .map(|&pos| planned.group_pairs.get(pos).copied().flatten()),
                        ),
                    ),
                    // The segment-granular unit of a scan with no read cache
                    // is tested on its catalog span, as a whole segment is.
                    UnitBlocks::Unplanned | UnitBlocks::All => (
                        planned.groups.concat(),
                        planned.group_rows.iter().sum(),
                        Some(catalog_span(&seg)),
                    ),
                };
                let Carry { dirs, whole_object } = planned.carried.take();
                Some(OwnedSeg {
                    seg,
                    ordinal: seg_idx,
                    rows,
                    pair,
                    indices,
                    survivors: Some(Arc::clone(&planned.indices)),
                    footer: unit.footer.clone(),
                    whole_object,
                    dirs,
                    unplanned: false,
                    footer_counted: true,
                    hold: None,
                })
            })
            .collect()
    }
}

/// The published units of one execution of a scan's partitions. Each
/// partition takes the next unit when it finishes its current one, so a
/// unit, and with it a row group, has exactly one owner, and each partition
/// opens its units in publication order. The queue's length is fixed when it
/// is published and only shrinks; a partition that finds it empty is done.
pub(super) struct UnitQueue {
    units: std::sync::Mutex<VecDeque<OwnedSeg>>,
    route: Option<Arc<DrainRoute>>,
}

impl UnitQueue {
    pub(super) fn new(units: VecDeque<OwnedSeg>) -> Self {
        UnitQueue {
            units: std::sync::Mutex::new(units),
            route: None,
        }
    }

    /// [`Self::new`] for a full drain that decides its route from `route`'s
    /// sample (ADR-2414's coverage-verdict amendment).
    pub(super) fn with_route(units: VecDeque<OwnedSeg>, route: Arc<DrainRoute>) -> Self {
        UnitQueue {
            route: Some(route),
            ..UnitQueue::new(units)
        }
    }

    /// The drain's shared route decision; `None` for every queue whose
    /// segments each keep their own route.
    pub(super) fn route(&self) -> Option<&Arc<DrainRoute>> {
        self.route.as_ref()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, VecDeque<OwnedSeg>> {
        self.units
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The next unit in publication order, or `None` once every unit is
    /// taken.
    pub(super) fn take_next(&self) -> Option<OwnedSeg> {
        self.lock().pop_front()
    }

    /// The next unit in publication order when the queue holds more than
    /// `more_than` units and `wanted` accepts the head, tested and taken under
    /// one lock, so no other partition can take a unit or shrink the queue
    /// between the test and the take. A refused unit stays at the head for
    /// the next taker.
    pub(super) fn take_next_if(
        &self,
        more_than: usize,
        wanted: impl FnOnce(&OwnedSeg) -> bool,
    ) -> Option<OwnedSeg> {
        let mut units = self.lock();
        if units.len() > more_than && units.front().is_some_and(wanted) {
            units.pop_front()
        } else {
            None
        }
    }

    /// Whether every unit has been taken.
    pub(super) fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }

    /// Drops every unit nobody took, releasing their carries.
    fn close(&self) {
        let left = std::mem::take(&mut *self.lock());
        drop(left);
    }
}

/// Which [`UnitQueue`] each execution of a partition takes from. Every
/// partition's first execution joins round 0; a partition executed again
/// joins the next round, whose queue is published afresh from the same plan,
/// so a re-executed scan reads every unit again instead of finding round 0's
/// queue empty. Once every declared partition has left a round, the units
/// left in its queue are dropped.
pub(super) struct UnitRounds {
    members: usize,
    state: std::sync::Mutex<RoundsState>,
}

#[derive(Default)]
struct RoundsState {
    /// Per partition, how many times it has joined.
    executions: Vec<usize>,
    rounds: Vec<Round>,
}

#[derive(Default)]
struct Round {
    queue: Option<Arc<UnitQueue>>,
    left: usize,
}

impl UnitRounds {
    pub(super) fn new(partitions: usize) -> Self {
        UnitRounds {
            members: partitions.max(1),
            state: std::sync::Mutex::new(RoundsState::default()),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, RoundsState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// `partition`'s place in its next round.
    pub(super) fn join(self: &Arc<Self>, partition: usize) -> RoundTicket {
        let mut state = self.lock();
        if state.executions.len() <= partition {
            state.executions.resize(partition + 1, 0);
        }
        let round = state.executions.get(partition).copied().unwrap_or(0);
        if let Some(count) = state.executions.get_mut(partition) {
            *count += 1;
        }
        if state.rounds.len() <= round {
            state.rounds.resize_with(round + 1, Round::default);
        }
        RoundTicket {
            rounds: Arc::clone(self),
            round,
        }
    }
}

/// One partition execution's membership of a [`UnitRounds`] round; dropping
/// it leaves the round.
pub(super) struct RoundTicket {
    rounds: Arc<UnitRounds>,
    round: usize,
}

impl RoundTicket {
    /// The scan's declared partition count, which sizes the runs the round's
    /// queue publishes ([`PlanCounts::units`]).
    pub(super) fn partitions(&self) -> usize {
        self.rounds.members
    }

    /// The round's queue of the units `publish` returns on the round's first
    /// call.
    pub(super) fn queue(&self, publish: impl FnOnce() -> VecDeque<OwnedSeg>) -> Arc<UnitQueue> {
        self.queue_with(|| UnitQueue::new(publish()))
    }

    /// The round's queue, built by `publish` on the round's first call.
    pub(super) fn queue_with(&self, publish: impl FnOnce() -> UnitQueue) -> Arc<UnitQueue> {
        let mut state = self.rounds.lock();
        match state.rounds.get_mut(self.round) {
            Some(round) => Arc::clone(round.queue.get_or_insert_with(|| Arc::new(publish()))),
            None => Arc::new(UnitQueue::new(VecDeque::new())),
        }
    }
}

impl Drop for RoundTicket {
    fn drop(&mut self) {
        let closed = {
            let mut state = self.rounds.lock();
            let members = self.rounds.members;
            state.rounds.get_mut(self.round).and_then(|round| {
                round.left += 1;
                if round.left >= members {
                    round.queue.take()
                } else {
                    None
                }
            })
        };
        if let Some(queue) = closed {
            queue.close();
        }
    }
}

/// The order key of a row group whose blocks are `group` (whole-object block
/// indices): the smallest stored minimum `ts` of its blocks, read through
/// `bounds` (a block's skip-index `(min_ts, max_ts)`). A block with no bounds
/// or with inverted ones (`min > max`) proves nothing about where its rows
/// sit, so it keys the group `i64::MIN` and the group sorts ahead of every
/// group it might precede.
fn group_key(group: &[usize], bounds: impl Fn(usize) -> Option<(i64, i64)>) -> i64 {
    group
        .iter()
        .map(|&block| match bounds(block) {
            Some((min, max)) if min <= max => min,
            _ => i64::MIN,
        })
        .min()
        .unwrap_or(i64::MIN)
}

/// The order key of a row group whose blocks are `group` under a descending
/// TopK: the largest stored maximum `ts` of its blocks, the mirror of
/// [`group_key`]. A block with no bounds or with inverted ones keys the group
/// `i64::MAX`, so the group sorts ahead of every group it might follow.
fn group_max_key(group: &[usize], bounds: impl Fn(usize) -> Option<(i64, i64)>) -> i64 {
    group
        .iter()
        .map(|&block| match bounds(block) {
            Some((min, max)) if min <= max => max,
            _ => i64::MAX,
        })
        .max()
        .unwrap_or(i64::MAX)
}

/// The pair of a row group whose blocks are `group` (ADR-5173 decision 1):
/// the least stored minimum and the greatest stored maximum `ts` of its
/// blocks, read through `bounds` as [`group_key`] reads them. `None` when any
/// block has no bounds or inverted ones, and for an empty group: the bounded
/// blocks alone say nothing about the rows of the others, so such a group
/// carries no pair.
fn group_pair(group: &[usize], bounds: impl Fn(usize) -> Option<(i64, i64)>) -> Option<(i64, i64)> {
    union_pairs(
        group
            .iter()
            .map(|&block| bounds(block).filter(|(min, max)| min <= max)),
    )
}

/// The least minimum and the greatest maximum over `pairs`, or `None` when
/// there are none or any of them is `None`.
fn union_pairs(pairs: impl IntoIterator<Item = Option<(i64, i64)>>) -> Option<(i64, i64)> {
    let mut union: Option<(i64, i64)> = None;
    for pair in pairs {
        let (min, max) = pair?;
        union = Some(union.map_or((min, max), |(lo, hi)| (lo.min(min), hi.max(max))));
    }
    union
}

/// A segment's catalog `ts` span, the pair of a unit that is the whole
/// segment.
fn catalog_span(seg: &SegmentRef) -> (i64, i64) {
    (seg.min_event_ts_ns, seg.max_event_ts_ns)
}

/// One unit of [`global_order`]: a row group of a planned segment (`group` is
/// its position into the segment's [`PlannedBlocks::groups`]), or an unplanned
/// segment (`group` is `None`). Fields are in ascending sort order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct GlobalUnit {
    key: i64,
    pub(super) seg: usize,
    pub(super) group: Option<usize>,
}

/// The publication order under a confirmed `ts` TopK on the striped path
/// (ADR-2677 decision 6, issue #2694): every surviving row group of every
/// planned segment, and every unplanned segment as one unit.
///
/// - Ascending: sorted ascending by `(key, snapshot segment index, group
///   position)`, where a row group's key is its [`group_key`] and an
///   unplanned segment's its `min_event_ts_ns`. Partitions take the units
///   with the smallest minimum `ts` first.
/// - Descending (issue #5067): sorted by descending key, then ascending
///   snapshot segment index and group position, where a row group's key is
///   its [`group_max_key`] and an unplanned segment's its `max_event_ts_ns`.
///   Partitions take the units with the largest maximum `ts` first.
///
/// Either way the TopK heap fills from the blocks most likely to stay in it,
/// across all segments, and the threshold skip passes over the rest, which
/// ordering whole segments cannot do when every segment spans most of the
/// time range.
pub(super) fn global_order(
    segs: &[Option<PlannedUnit>],
    unplanned: &[bool],
    segments: &[SegmentRef],
    direction: TopKDirection,
) -> Vec<GlobalUnit> {
    let descending = direction == TopKDirection::Descending;
    let mut units = Vec::new();
    for (seg_idx, plan) in segs.iter().enumerate() {
        if unplanned.get(seg_idx).copied().unwrap_or(false) {
            if let Some(seg) = segments.get(seg_idx) {
                units.push(GlobalUnit {
                    key: if descending {
                        seg.max_event_ts_ns
                    } else {
                        seg.min_event_ts_ns
                    },
                    seg: seg_idx,
                    group: None,
                });
            }
            continue;
        }
        let Some(planned) = plan.as_ref().and_then(|p| p.planned.as_ref()) else {
            continue;
        };
        let keys = if descending {
            &planned.group_max_ts
        } else {
            &planned.group_min_ts
        };
        for (pos, &key) in keys.iter().enumerate() {
            units.push(GlobalUnit {
                key,
                seg: seg_idx,
                group: Some(pos),
            });
        }
    }
    if descending {
        units.sort_unstable_by_key(|u| (std::cmp::Reverse(u.key), u.seg, u.group));
    } else {
        units.sort_unstable();
    }
    units
}

/// [`global_order`] dealt as runs, as the per-partition deal of ADR-2677
/// decision 6 dealt it: unit `i` goes to queue `i % partitions`.
///
/// - Ascending: a unit extends the last run of its queue when that run holds
///   row groups of the same segment ending at a smaller group position; any
///   other unit starts a new run.
/// - Descending (issue #5067): every unit is its own run. An open drains its
///   blocks in ascending block order, which the ranged read's binary search
///   requires, so a merged run of a time-ordered segment would drain its
///   oldest row group first and fill the heap from rows the newer groups
///   displace, leaving a floor too low to skip anything in that segment.
///   Publishing each row group newest first lets the floor rise inside the
///   newest segment, at the cost of one segment open per surviving row group.
///
/// Runs are published in the global order of their first unit, which keeps
/// every queue's runs in that queue's order.
pub(super) fn global_runs(
    global: &[GlobalUnit],
    partitions: usize,
    direction: TopKDirection,
) -> Vec<(usize, UnitBlocks)> {
    let descending = direction == TopKDirection::Descending;
    let n = partitions.max(1);
    // Per queue, the index into `units` of its last run.
    let mut last: Vec<Option<usize>> = vec![None; n];
    let mut units: Vec<(usize, UnitBlocks)> = Vec::new();
    for (i, unit) in global.iter().enumerate() {
        let Some(tail) = last.get_mut(i % n) else {
            continue;
        };
        let extended = match (unit.group, tail.and_then(|at| units.get_mut(at))) {
            (Some(pos), Some((seg, UnitBlocks::Groups(positions))))
                if !descending
                    && *seg == unit.seg
                    && positions.last().is_some_and(|&p| p < pos) =>
            {
                positions.push(pos);
                true
            }
            _ => false,
        };
        if !extended {
            *tail = Some(units.len());
            units.push((
                unit.seg,
                match unit.group {
                    Some(pos) => UnitBlocks::Groups(vec![pos]),
                    None => UnitBlocks::Unplanned,
                },
            ));
        }
    }
    units
}

/// One unit of work: a segment, and the block indices of it the partition
/// that takes this unit drains.
pub(super) struct OwnedSeg {
    pub(super) seg: SegmentRef,
    /// This segment's position in the snapshot's segment list, i.e. the
    /// segment field of every row-ref built from it (ADR-0774).
    pub(super) ordinal: usize,
    /// The rows this unit stands for: the segment's `sample_count` for a
    /// whole-segment unit, the skip-index `record_count` of `indices`
    /// otherwise. Its partition counts them as consumed once it finishes the
    /// unit, however many of them it decoded.
    pub(super) rows: u64,
    /// The `ts` values a confirmed TopK's bound is tested against before this
    /// unit is opened (ADR-5173 decision 1, [`Self::excluded_by`]). For a run
    /// of row groups, the least stored minimum and the greatest stored
    /// maximum of the blocks in `indices`, and `None` when one of them has no
    /// stored bounds or inverted ones. For a unit that is a whole segment
    /// (unplanned, the fast path's, or the planned route's without a read
    /// cache), the segment's catalog span.
    pub(super) pair: Option<(i64, i64)>,
    pub(super) indices: Vec<usize>,
    /// The segment's whole surviving-block list this query's plan produced
    /// (ascending whole-object block indices), of which `indices` is this
    /// unit's share. A row-ref addresses a block by its position in this
    /// list ([`RowRefRange`]), not by its whole-object index, so the scan
    /// resolves each block's row-ref through it. `None` on the whole-segment
    /// fast path, where every block survives and a block's whole-object index
    /// already is its surviving-block position.
    pub(super) survivors: Option<Arc<Vec<usize>>>,
    /// The plan-phase footer for this segment (#693 part 3, deliverable 2),
    /// carried to the subset open so it skips its own suffix probe. `None` on the
    /// whole-segment fast path (no plan phase) and when the plan slow branch ran.
    pub(super) footer: Option<LogFooter>,
    /// The plan fallback's whole-object bytes for this segment (issue #835),
    /// carried to the subset open so it does not pay a second wire GET: this
    /// unit's handle from the segment's [`CarrySlot`]. `None` when the plan
    /// pass did not retain one, and always `None` on the whole-segment fast
    /// path (no plan phase).
    pub(super) whole_object: Option<CarriedWholeObject>,
    /// This unit's handle on the segment's directories, decoded once by
    /// the plan phase (ADR-2414 decision A1), carried to the subset open so it
    /// reuses them instead of decoding them again. `None` on the whole-segment
    /// fast path (no plan phase ever runs there).
    pub(super) dirs: Option<Arc<CarriedDirs>>,
    /// Never planned ([`PlanCounts::unplanned`]): opened whole through
    /// [`open_segment_whole`], or as the wanted-bytes rule decides
    /// ([`open_segment_by_wanted_bytes`]), with `indices`, `survivors`, `footer`,
    /// `whole_object` and `dirs` all empty. The open's own pruning supplies
    /// the survivor list a row-ref resolves against.
    pub(super) unplanned: bool,
    /// The plan pass already recorded this object's footer open (a planned
    /// segment, or an unplanned one the KEY_IDX probe read), so the scan's
    /// open of this unit records none (issue #3745).
    pub(super) footer_counted: bool,
    /// The reads this unit promises against the statement's budgets until it
    /// is dropped or finished ([`WantedRule::hold_units`]). `None` for a scan
    /// the wanted-bytes rule does not cover, and when neither the request nor
    /// the byte budget is bounded.
    pub(super) hold: Option<Arc<ReadHold>>,
}

impl OwnedSeg {
    /// Whether `bound` proves that no row of this unit can still enter the
    /// TopK, so the unit need not be opened: [`TsBound::excludes`] on
    /// [`Self::pair`]. A unit with no pair is not excluded, and neither is
    /// one whose pair is inverted or touches the bound.
    pub(super) fn excluded_by(&self, bound: TsBound) -> bool {
        self.pair.is_some_and(|(min, max)| bound.excludes(min, max))
    }
}

/// Groups `indices` (a segment's surviving whole-object block indices,
/// ascending) into whole row groups by `page_dir`'s own group boundaries, so
/// [`PlanCounts::publish`] can publish a row group's blocks as one unit
/// (ADR-2414 decision A1) instead of splitting them across partitions. Indices
/// are ascending and row groups are contiguous ranges of block numbers, so
/// consecutive indices mapping to the same group's `first_block` are always
/// one unbroken run. A block [`PageDir::locate_block`] cannot place keeps its
/// own singleton group rather than joining one it does not belong to.
fn row_groups(indices: &[usize], page_dir: &PageDir) -> Vec<Vec<usize>> {
    let mut groups: Vec<(Option<u32>, Vec<usize>)> = Vec::new();
    for &idx in indices {
        let block = u32::try_from(idx).unwrap_or(u32::MAX);
        let first_block = page_dir.locate_block(block).map(|(g, _)| g.first_block);
        match groups.last_mut() {
            Some((cur, items)) if cur.is_some() && *cur == first_block => items.push(idx),
            _ => groups.push((first_block, vec![idx])),
        }
    }
    groups.into_iter().map(|(_, items)| items).collect()
}

/// The predicate-free full-window whole-segment assignment (#693 part 3,
/// deliverable 1), computed with NO plan phase at all. Relevant (ts-overlapping) segments
/// are numbered `0..` in `order`, and segment `j` goes to partition `j % n`,
/// which then drains the whole segment through [`open_segment_whole`]. `n` is the
/// same `min(target_partitions, relevant)` the caller derives, so every
/// partition gets whole segments and none is split.
///
/// Each relevant segment is proved fully contained in the query window and
/// predicate-free before this runs (see [`LogsScanExec::whole_segment_fast_path`]),
/// so every block survives and the block-index list is unused here.
///
/// `order` holds snapshot indices, from [`topk_visit_order`]. A unit's ordinal
/// is its snapshot index, not its place in `order`.
///
/// Only a fast-path scan with a pushed fetch, a limit hint or a confirmed
/// TopK is dealt this way, since each needs a fixed per-partition order or
/// must not open a segment early; a full-drain scan takes
/// [`full_drain_units`] from a shared queue instead (issue #5335). A scan a
/// limit can end early opens its [`first_wave`] ahead of this deal
/// ([`wave_then_share`]).
pub(super) fn owned_whole_segments(
    segments: &[SegmentRef],
    order: &[usize],
    ts_min: i64,
    ts_max: i64,
    partition: usize,
    n: usize,
) -> VecDeque<OwnedSeg> {
    let mut work = VecDeque::new();
    let mut ordinal = 0usize;
    for &seg_idx in order {
        let Some(seg) = segments.get(seg_idx) else {
            continue;
        };
        if !LogSegmentFetcher::ts_range_relevant(seg, ts_min, ts_max) {
            continue;
        }
        if ordinal % n == partition {
            work.push_back(whole_segment_unit(seg, seg_idx));
        }
        ordinal += 1;
    }
    work
}

/// The most bytes an object of the [`first_wave`] may hold (ADR-5480, first
/// wave amendment).
pub(super) const FIRST_WAVE_MAX_OBJECT_BYTES: u64 = 4 * 1024 * 1024;

/// The first wave of a fast-path scan that a limit can end early (ADR-5480,
/// first wave amendment): the `k` relevant segments with the smallest
/// `object_size`, ties by snapshot index, as snapshot indices in that order.
/// Empty when one of them is larger than `max_object_bytes`. A larger segment
/// outside those `k` changes nothing.
pub(super) fn first_wave(
    segments: &[SegmentRef],
    ts_min: i64,
    ts_max: i64,
    k: usize,
    max_object_bytes: u64,
) -> Vec<usize> {
    let mut smallest: Vec<(u64, usize)> = segments
        .iter()
        .enumerate()
        .filter(|(_, seg)| LogSegmentFetcher::ts_range_relevant(seg, ts_min, ts_max))
        .map(|(idx, seg)| (seg.object_size, idx))
        .collect();
    if k < smallest.len() {
        smallest.select_nth_unstable(k);
        smallest.truncate(k);
    }
    if smallest.iter().any(|&(size, _)| size > max_object_bytes) {
        return Vec::new();
    }
    smallest.sort_unstable();
    smallest.into_iter().map(|(_, idx)| idx).collect()
}

/// `partition`'s queue under `wave` ([`first_wave`]): the wave's segment of
/// size rank `partition`, when it has one, and then the partition's share of
/// the snapshot order ([`owned_whole_segments`]) without the wave's segments.
/// An empty wave leaves that share as it is. A partition past the wave whose
/// whole share is in it owns nothing.
pub(super) fn wave_then_share(
    segments: &[SegmentRef],
    wave: &[usize],
    ts_min: i64,
    ts_max: i64,
    partition: usize,
    n: usize,
) -> VecDeque<OwnedSeg> {
    let order = topk_visit_order(segments, None);
    let mut work = owned_whole_segments(segments, &order, ts_min, ts_max, partition, n);
    work.retain(|unit| !wave.contains(&unit.ordinal));
    if let Some(&seg_idx) = wave.get(partition)
        && let Some(seg) = segments.get(seg_idx)
    {
        work.push_front(whole_segment_unit(seg, seg_idx));
    }
    work
}

/// The full-drain fast path's units (issue #5335): every ts-relevant segment
/// once, as one whole-segment unit, largest `object_size` first, ties by
/// snapshot index ascending. Published once per round into the shared
/// [`UnitQueue`], from which every partition takes the next unit when it
/// finishes its current one, so the scan ends on the smallest objects rather
/// than on the partition a static deal gave the most bytes.
///
/// Only a fast-path scan with no pushed fetch, no limit hint and no
/// confirmed TopK publishes these; every other fast-path scan keeps the
/// static deal of [`owned_whole_segments`], behind a [`first_wave`] when a
/// limit can end it early.
pub(super) fn full_drain_units(
    segments: &[SegmentRef],
    ts_min: i64,
    ts_max: i64,
) -> VecDeque<OwnedSeg> {
    let mut relevant: Vec<usize> = segments
        .iter()
        .enumerate()
        .filter(|(_, seg)| LogSegmentFetcher::ts_range_relevant(seg, ts_min, ts_max))
        .map(|(idx, _)| idx)
        .collect();
    relevant.sort_by_key(|&idx| {
        (
            std::cmp::Reverse(segments.get(idx).map_or(0, |seg| seg.object_size)),
            idx,
        )
    });
    relevant
        .into_iter()
        .filter_map(|idx| segments.get(idx).map(|seg| whole_segment_unit(seg, idx)))
        .collect()
}

/// The fast path's unit for the whole of `seg`, at snapshot index `seg_idx`:
/// no plan phase ran, so nothing is carried and every block survives.
pub(super) fn whole_segment_unit(seg: &SegmentRef, seg_idx: usize) -> OwnedSeg {
    OwnedSeg {
        seg: seg.clone(),
        ordinal: seg_idx,
        rows: seg.sample_count,
        pair: Some(catalog_span(seg)),
        indices: Vec::new(),
        survivors: None,
        footer: None,
        whole_object: None,
        dirs: None,
        unplanned: false,
        footer_counted: false,
        hold: None,
    }
}

/// The order a scan deals its segments to partitions in, as snapshot indices.
///
/// Snapshot order without a confirmed TopK threshold; on the fast path a scan
/// a limit can end early opens its [`first_wave`] ahead of it. With an
/// ascending one
/// (ADR-2677 decision 6, [`LogsScanExec::active_topk`]; a descending one is
/// ordered by [`topk_visit_order`]),
/// ascending `min_event_ts_ns`, ties broken by snapshot index: each partition
/// then opens its smallest-minimum segment first, so the TopK heap fills from
/// the rows most likely to stay in it and the threshold tightens before the
/// later segments are reached. A segment's minimum covers every row it holds,
/// a late-arriving row included, so a segment written last that holds the
/// smallest `ts` is visited first.
///
/// With a confirmed threshold this order deals the whole-segment fast path
/// ([`owned_whole_segments`]) and orders the units the planned path without a
/// read cache publishes ([`PlanCounts::units`]); the planned path with one
/// publishes row groups in [`global_order`] instead and does not read it.
pub(super) fn visit_order(segments: &[SegmentRef], by_min_ts: bool) -> Vec<usize> {
    let mut order: Vec<usize> = (0..segments.len()).collect();
    if by_min_ts {
        order.sort_by_key(|&i| (segments[i].min_event_ts_ns, i));
    }
    order
}

/// The publication order of the planned route: [`topk_visit_order`] in the
/// direction of the confirmed TopK `topk`, reversed when `alternation` says
/// this execution of the scan runs backwards (issue #3192). Each segment's
/// runs stay contiguous and in group order, since [`PlanCounts::units`] cuts
/// them per segment in whatever order it is handed.
pub(super) fn publication_order(
    segments: &[SegmentRef],
    topk: Option<TopKDirection>,
    alternation: Option<&Alternation>,
) -> Vec<usize> {
    let mut order = topk_visit_order(segments, topk);
    if alternation.is_some_and(Alternation::reversed) {
        order.reverse();
    }
    order
}

/// The most scans [`ScanExecutions`] remembers.
pub(crate) const SCAN_EXECUTIONS_CAPACITY: usize = 4096;

/// How many times each logs scan has published its units, keyed by
/// [`ScanExecutions::key`] (issue #3192). Owned by
/// [`crate::executor::SqlExecutor`] and handed to every logs scan it plans,
/// held in process memory, bounded at [`SCAN_EXECUTIONS_CAPACITY`] entries
/// with the least recently counted dropped first, and charged to no cache. A
/// restart or a dropped entry starts that scan's count again at zero.
pub(crate) struct ScanExecutions {
    inner: Mutex<ExecutionEntries>,
}

#[derive(Default)]
struct ExecutionEntries {
    /// Key to (executions counted, counting sequence).
    by_key: HashMap<u64, (u64, u64)>,
    /// Counting sequence to key, oldest first.
    by_age: BTreeMap<u64, u64>,
    next_seq: u64,
}

impl ScanExecutions {
    pub(crate) fn new() -> Self {
        ScanExecutions {
            inner: Mutex::new(ExecutionEntries::default()),
        }
    }

    /// The record key of a scan: the tenant, the projection (with its
    /// per-key attribute columns and row refs) and the pushed filters, the
    /// key equalities and the `IN` key set included.
    /// Neither the time bounds nor the resolved segment set are in it, so a
    /// relative window re-sent with fresh bounds keeps its count, and so
    /// does a scan whose tenant published another object since its last
    /// execution. Two scans whose keys collide share a count, which only
    /// moves a publication direction.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn key(
        tenant_hash: TenantHash,
        projection: &[usize],
        attr_keys: &[String],
        row_refs: bool,
        content: &[Predicate],
        prune: &[Predicate],
        key_equals: &[KeyEquals],
        key_in: Option<&KeyIn>,
    ) -> u64 {
        let mut hasher = DefaultHasher::new();
        tenant_hash.0.hash(&mut hasher);
        projection.hash(&mut hasher);
        attr_keys.hash(&mut hasher);
        row_refs.hash(&mut hasher);
        // `Predicate` has no `Hash`: its `Equals` arm holds an `AttrValue`,
        // which can be an `f64`. Its `Debug` text stands in for one.
        format!("{content:?}").hash(&mut hasher);
        format!("{prune:?}").hash(&mut hasher);
        key_equals.len().hash(&mut hasher);
        for key in key_equals {
            key.field.hash(&mut hasher);
            key.key_type.hash(&mut hasher);
            key.key8.hash(&mut hasher);
        }
        key_in.is_some().hash(&mut hasher);
        if let Some(set) = key_in {
            set.field().hash(&mut hasher);
            set.key_type().hash(&mut hasher);
            set.keys().hash(&mut hasher);
        }
        hasher.finish()
    }

    /// Count one more execution of the scan under `key` and return how many
    /// were counted before it, refreshing its age and dropping the least
    /// recently counted scan when the record is full.
    pub(super) fn next(&self, key: u64) -> u64 {
        let mut entries = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let seq = entries.next_seq;
        entries.next_seq += 1;
        let prior = match entries.by_key.get(&key) {
            Some(&(count, old_seq)) => {
                entries.by_age.remove(&old_seq);
                count
            }
            None => 0,
        };
        entries.by_key.insert(key, (prior + 1, seq));
        entries.by_age.insert(seq, key);
        while entries.by_key.len() > SCAN_EXECUTIONS_CAPACITY {
            let Some((_, oldest)) = entries.by_age.pop_first() else {
                break;
            };
            entries.by_key.remove(&oldest);
        }
        prior
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        let entries = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        entries.by_key.len()
    }

    /// Every scan's count, ascending, without counting one.
    #[cfg(test)]
    pub(crate) fn counts(&self) -> Vec<u64> {
        let entries = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let mut counts: Vec<u64> = entries.by_key.values().map(|&(count, _)| count).collect();
        counts.sort_unstable();
        counts
    }

    /// The executions counted under `key`, without counting one.
    #[cfg(test)]
    pub(super) fn count(&self, key: u64) -> Option<u64> {
        let entries = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        entries.by_key.get(&key).map(|&(count, _)| count)
    }
}

impl Default for ScanExecutions {
    fn default() -> Self {
        Self::new()
    }
}

/// One execution's publication direction on the planned route (issue
/// #3192): its scan's count in [`ScanExecutions`] is taken and incremented
/// at first publication, and an odd prior count publishes in reverse. The
/// decision is shared by every partition and every re-execution round of
/// one plan node, so a re-publication within one execution takes the same
/// direction and is not counted again.
#[derive(Clone)]
pub(super) struct Alternation {
    executions: Arc<ScanExecutions>,
    key: u64,
    reversed: Arc<OnceLock<bool>>,
}

impl Alternation {
    /// The alternation of a scan under `key`, or `None` where the order is
    /// left as it was: no record wired, no read cache (an un-cached repeat
    /// reads the store whatever its order), a confirmed TopK (whose order
    /// is chosen to tighten its threshold), or a pushed fetch limit (which
    /// stops at the first rows it finds, so its rows would change with the
    /// direction).
    pub(super) fn for_scan(
        executions: Option<&Arc<ScanExecutions>>,
        has_cache: bool,
        topk: bool,
        fetch: Option<usize>,
        key: impl FnOnce() -> u64,
        reversed: &Arc<OnceLock<bool>>,
    ) -> Option<Self> {
        let executions = executions?;
        if !has_cache || topk || fetch.is_some() {
            return None;
        }
        Some(Alternation {
            executions: Arc::clone(executions),
            key: key(),
            reversed: Arc::clone(reversed),
        })
    }

    /// Whether this execution publishes in reverse, counting the execution
    /// on the first call only.
    pub(super) fn reversed(&self) -> bool {
        *self
            .reversed
            .get_or_init(|| self.executions.next(self.key) % 2 == 1)
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::panic, clippy::unreachable)]
mod read_task_tests;

#[cfg(test)]
#[allow(clippy::expect_used)]
mod unit_queue_tests {
    //! ADR-0102 decision 1 and ADR-2414 decision A1: [`PlanCounts::publish`]
    //! publishes runs of whole row groups (whole segments without a read
    //! cache) and partitions take them one at a time from a [`UnitQueue`], so
    //! a row group's blocks never split across partitions. Fixtures are
    //! writer-produced objects of one block per record, `GROUP_BLOCKS` blocks
    //! per row group.

    use super::*;
    use proptest::prelude::*;
    use ravel_catalog::SegmentLevel;
    use ravel_logseg::record::stream_attrs_bytes;
    use ravel_logseg::{ObjectIdentity, RlogConfig, RlogReader, RlogWriter};
    use ravel_types::logstream::log_stream_id;
    use uuid::Uuid;

    const GROUP_BLOCKS: usize = 4;
    const GROUPS: usize = 3;
    const BLOCKS: usize = GROUPS * GROUP_BLOCKS;

    fn object(group_blocks: usize) -> Vec<u8> {
        let cfg = RlogConfig {
            block_target_records: 1,
            group_target_blocks: group_blocks,
            ..RlogConfig::default()
        };
        let identity = ObjectIdentity {
            tenant_hash: [7u8; 16],
            shard: 0,
            writer_id: [2u8; 16],
            writer_epoch: 1,
            writer_seq: 1,
        };
        let resource = vec![("service.name".to_string(), AttrValue::Str("svc".into()))];
        let mut writer = RlogWriter::new(cfg, identity);
        for ts in 0..BLOCKS as i64 {
            writer
                .push(ravel_logseg::LogRecord {
                    stream_id: log_stream_id(&resource, "scope", "1.0", &[]),
                    stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
                    ts_ns: ts,
                    observed_ts_ns: ts,
                    severity_num: 9,
                    severity_text: "INFO".into(),
                    body: format!("row {ts}"),
                    trace_id: None,
                    span_id: None,
                    flags: 0,
                    attrs: Vec::new(),
                })
                .expect("push");
        }
        writer.finish().expect("finish")
    }

    fn dirs() -> Arc<SegmentDirectories> {
        dirs_grouped(GROUP_BLOCKS)
    }

    /// The directories of the fixture object written with `group_blocks`
    /// blocks per row group.
    fn dirs_grouped(group_blocks: usize) -> Arc<SegmentDirectories> {
        let obj = object(group_blocks);
        Arc::new(
            RlogReader::decode_directories(&obj[..], &RlogConfig::default()).expect("directories"),
        )
    }

    fn seg_ref(key: &str) -> SegmentRef {
        SegmentRef {
            data_object_key: key.to_string(),
            object_size: 0,
            min_event_ts_ns: 0,
            max_event_ts_ns: BLOCKS as i64,
            ingest_hour_bucket: 0,
            sample_count: BLOCKS as u64,
            series_count: 0,
            shard: 0,
            content_hash: [0u8; 32],
            writer_id: Uuid::from_u128(1),
            writer_epoch: 1,
            writer_seq: 1,
            created_unix_ns: 0,
            level: SegmentLevel::L0,
            segment_format_version: u32::from(ravel_logseg::footer::VERSION),
            declared_column_stats: Default::default(),
        }
    }

    fn seg_ref_at(key: &str, min_event_ts_ns: i64) -> SegmentRef {
        SegmentRef {
            min_event_ts_ns,
            ..seg_ref(key)
        }
    }

    /// A planned segment surviving `indices` of the fixture object, with its
    /// group keys replaced by `keys` when given, reserving `bytes`.
    fn planned_seg(
        indices: Vec<usize>,
        keys: Option<Vec<i64>>,
        budget: &Arc<ravel_memory::MemoryBudget>,
        bytes: u64,
    ) -> Option<PlannedUnit> {
        planned_seg_in(dirs(), indices, keys, None, budget, bytes)
    }

    /// [`planned_seg`] over the object whose directories are `dirs`, with its
    /// descending group keys ([`PlannedBlocks::group_max_ts`]) replaced by
    /// `max_keys` when given.
    fn planned_seg_in(
        dirs: Arc<SegmentDirectories>,
        indices: Vec<usize>,
        keys: Option<Vec<i64>>,
        max_keys: Option<Vec<i64>>,
        budget: &Arc<ravel_memory::MemoryBudget>,
        bytes: u64,
    ) -> Option<PlannedUnit> {
        let mut planned =
            PlannedBlocks::new(indices, dirs, budget.reserve(bytes).expect("reserve"));
        if let Some(keys) = keys {
            assert_eq!(keys.len(), planned.groups.len());
            planned.group_min_ts = keys;
        }
        if let Some(max_keys) = max_keys {
            assert_eq!(max_keys.len(), planned.groups.len());
            planned.group_max_ts = max_keys;
        }
        Some(PlannedUnit {
            planned: Some(planned),
            stats: ScanStats::default(),
            footer: None,
        })
    }

    fn assemble(
        segs: Vec<Option<PlannedUnit>>,
        unplanned: Vec<bool>,
        refs: &[SegmentRef],
        stripe: bool,
        by_min_ts: bool,
    ) -> PlanCounts {
        PlanCounts::assemble(
            segs,
            unplanned,
            0,
            KeyIndexPruning::default(),
            refs,
            stripe,
            by_min_ts.then_some(TopKDirection::Ascending),
        )
    }

    /// `segments` identical objects, each with every block surviving, in a
    /// scan with no TopK.
    fn plan(segments: usize, stripe: bool) -> (PlanCounts, Vec<SegmentRef>) {
        let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
        let segs = (0..segments)
            .map(|_| planned_seg((0..BLOCKS).collect(), None, &budget, 0))
            .collect();
        let refs: Vec<SegmentRef> = (0..segments).map(|s| seg_ref(&format!("seg{s}"))).collect();
        let counts = assemble(segs, vec![false; segments], &refs, stripe, false);
        (counts, refs)
    }

    /// A unit as `(segment ordinal, indices, unplanned)`.
    type Unit = (usize, Vec<usize>, bool);

    fn unit(owned: &OwnedSeg) -> Unit {
        (owned.ordinal, owned.indices.clone(), owned.unplanned)
    }

    /// The units `counts` publishes for `n` partitions, in publication order.
    fn published(
        counts: &PlanCounts,
        refs: &[SegmentRef],
        stripe: bool,
        by_min_ts: bool,
        n: usize,
    ) -> Vec<Unit> {
        counts
            .publish(refs, &visit_order(refs, by_min_ts), stripe, n)
            .iter()
            .map(unit)
            .collect()
    }

    /// Partitions `0..n` taking from `queue` until each has found it empty,
    /// the partition that takes next chosen by `schedule` (cycled, or round
    /// robin when empty; a partition already done passes to the next one).
    /// Returns each partition's units in the order it took them, and every
    /// take in the order it happened with its taker.
    fn take_all(
        queue: &UnitQueue,
        n: usize,
        schedule: &[usize],
    ) -> (Vec<Vec<OwnedSeg>>, Vec<(usize, Unit)>) {
        let mut owned: Vec<Vec<OwnedSeg>> = (0..n).map(|_| Vec::new()).collect();
        let mut log = Vec::new();
        let mut done = vec![false; n];
        let mut step = 0usize;
        while let Some(p) = {
            let pick = schedule
                .get(step % schedule.len().max(1))
                .copied()
                .unwrap_or(step);
            (0..n).map(|k| (pick + k) % n).find(|&p| !done[p])
        } {
            step += 1;
            match queue.take_next() {
                Some(taken) => {
                    log.push((p, unit(&taken)));
                    owned[p].push(taken);
                }
                None => done[p] = true,
            }
        }
        (owned, log)
    }

    fn blocks(owned: &[OwnedSeg]) -> Vec<Vec<usize>> {
        owned.iter().map(|o| o.indices.clone()).collect()
    }

    /// One object with more blocks (12) than partitions (3), striped: with as
    /// many partitions as row groups each run is one row group, so three
    /// partitions taking in turn own one whole group each, and one partition
    /// taking every unit owns the three groups as three whole units while the
    /// other two run empty.
    ///
    /// Fails against publishing one unit per block (twelve single-block units,
    /// so partition 0 owns blocks 0, 3, 6 and 9 of three different groups) and
    /// against publishing the segment as one unit (partition 0 owns all twelve
    /// blocks in one unit and partitions 1 and 2 nothing).
    #[test]
    fn a_row_group_stays_with_one_owner() {
        let groups = vec![vec![0, 1, 2, 3], vec![4, 5, 6, 7], vec![8, 9, 10, 11]];
        let (counts, refs) = plan(1, true);
        let queue = UnitQueue::new(counts.publish(&refs, &[0], true, 3));
        let (owned, _) = take_all(&queue, 3, &[0, 1, 2]);
        assert_eq!(
            owned.iter().map(|o| blocks(o)).collect::<Vec<_>>(),
            vec![
                vec![groups[0].clone()],
                vec![groups[1].clone()],
                vec![groups[2].clone()],
            ],
            "each partition owns exactly one whole row group"
        );

        let (counts, refs) = plan(1, true);
        let queue = UnitQueue::new(counts.publish(&refs, &[0], true, 3));
        let (owned, _) = take_all(&queue, 3, &[0]);
        assert_eq!(blocks(&owned[0]), groups);
        assert!(owned[1].is_empty() && owned[2].is_empty());
    }

    /// Without a TopK the striped plan publishes segments in snapshot order,
    /// each as its runs of consecutive row groups in sequence, and two
    /// partitions taking in turn alternate through that one sequence across
    /// the segment boundary. With two partitions a segment's three row groups
    /// make runs of `ceil(3 / 2) = 2` and 1, so each segment is opened twice,
    /// not three times.
    ///
    /// Fails against publishing in [`global_order`] without a TopK (segment
    /// 1's first run, key 0, would precede segment 0's second, key 8),
    /// against one unit per row group (six units), and against publishing
    /// each segment as one unit.
    #[test]
    fn striped_units_follow_visit_order_with_groups_in_sequence() {
        let (counts, refs) = plan(2, true);
        let order: Vec<Unit> = (0..2)
            .flat_map(|s| {
                [
                    (s, (0..2 * GROUP_BLOCKS).collect(), false),
                    (s, group(2), false),
                ]
            })
            .collect();
        assert_eq!(published(&counts, &refs, true, false, 2), order);

        let (counts, refs) = plan(2, true);
        let queue = UnitQueue::new(counts.publish(&refs, &[0, 1], true, 2));
        let (owned, _) = take_all(&queue, 2, &[]);
        let units = |p: usize| owned[p].iter().map(unit).collect::<Vec<_>>();
        assert_eq!(units(0), vec![order[0].clone(), order[2].clone()]);
        assert_eq!(units(1), vec![order[1].clone(), order[3].clone()]);
    }

    /// A pruned survivor list is grouped by the object's own row-group
    /// boundaries, not by runs of consecutive survivors or by a fixed survivor
    /// count: blocks 3 and 4 are consecutive survivors but sit in different
    /// groups, and 4 and 5 share one.
    ///
    /// Fails against grouping consecutive survivor runs (`[[3,4,5],[9]]`) and
    /// against chunking survivors by `GROUP_BLOCKS` (`[[3,4,5,9]]`).
    #[test]
    fn survivors_group_by_page_dir_boundaries() {
        let dirs = dirs();
        assert_eq!(
            row_groups(&[3, 4, 5, 9], dirs.page_dir()),
            vec![vec![3], vec![4, 5], vec![9]]
        );
        assert_eq!(
            row_groups(&[], dirs.page_dir()),
            Vec::<Vec<usize>>::new(),
            "no survivors, no groups"
        );
    }

    /// Blocks PAGE_DIR cannot place each keep a singleton group, adjacent ones
    /// included: they share no group, so nothing makes them one unit.
    ///
    /// Fails against matching on the `Option` key alone, which merges 100 and
    /// 101 into one group keyed `None`.
    #[test]
    fn unplaceable_blocks_keep_singleton_groups() {
        let dirs = dirs();
        assert!(dirs.page_dir().locate_block(100).is_none());
        assert_eq!(
            row_groups(&[9, 100, 101], dirs.page_dir()),
            vec![vec![9], vec![100], vec![101]]
        );
    }

    /// Without a read cache the units stay segment-granular: each segment is
    /// one unit of every surviving block, and two partitions taking in turn
    /// own segments 0 and 2, and 1.
    #[test]
    fn the_uncached_units_are_whole_segments() {
        let (counts, refs) = plan(3, false);
        let queue = UnitQueue::new(counts.publish(&refs, &[0, 1, 2], false, 2));
        let (owned, _) = take_all(&queue, 2, &[]);
        let all: Vec<usize> = (0..BLOCKS).collect();
        let units: Vec<Vec<Unit>> = owned.iter().map(|o| o.iter().map(unit).collect()).collect();
        assert_eq!(
            units,
            vec![
                vec![(0, all.clone(), false), (2, all.clone(), false)],
                vec![(1, all, false)],
            ]
        );
    }

    // ---- the global order (issue #2694) ----------------------------------

    /// The fixture object's `ts` is its block index, so a group's key is its
    /// first surviving block. A block PAGE_DIR cannot place is also past the
    /// skip index, so it has no bounds and keys its singleton group
    /// `i64::MIN`. Through [`group_key`] directly: a group's key is the least
    /// minimum of its blocks, not its first block's; inverted bounds key a
    /// group `i64::MIN` whatever its other blocks' minima are; an empty group
    /// (never built) keys the same.
    ///
    /// Fails against keying a group by its first block (`[1, 3]` would key
    /// 5), against taking an inverted block's `min` at face value (`[1, 7]`
    /// would key 5), and against leaving bound-less blocks out of the minimum
    /// (`[9, 100]` would key 9).
    ///
    /// The planned segment's pairs come from the plan's own read of level 0
    /// ([`PlannedBlocks::restricted`]), by each block's number in the object:
    /// the survivors 1, 2, 3, 4, 9 and 100 sit at positions 0 to 5 of the
    /// survivor list, so a read by position gives `(0, 2)`, `(3, 3)`,
    /// `(4, 4)` and `(5, 5)`, and fails the pairs and the published units'
    /// pairs below.
    #[test]
    fn group_keys_are_the_least_block_minimum_and_boundless_blocks_lead() {
        let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
        let dirs = dirs();
        let stored: Vec<(i64, i64)> = dirs
            .skip_index()
            .l0
            .iter()
            .map(|e| (e.min_ts, e.max_ts))
            .collect();
        assert_eq!(
            stored,
            (0..BLOCKS as i64).map(|ts| (ts, ts)).collect::<Vec<_>>(),
            "block b of the fixture object holds the one row at ts b"
        );
        let planned = PlannedBlocks::new(
            vec![1, 2, 3, 4, 9, 100],
            dirs,
            budget.reserve(0).expect("reserve"),
        );
        assert_eq!(
            planned.groups,
            vec![vec![1, 2, 3], vec![4], vec![9], vec![100]]
        );
        assert_eq!(planned.group_min_ts, vec![1, 4, 9, i64::MIN]);
        let pairs = vec![Some((1, 3)), Some((4, 4)), Some((9, 9)), None];
        assert_eq!(
            planned.group_pairs, pairs,
            "each group's pair is read at its blocks' numbers in the object"
        );

        // The pair each published unit carries to the take, under a
        // descending TopK, which publishes every row group alone.
        let refs = vec![seg_ref("a")];
        let counts = PlanCounts::assemble(
            vec![Some(PlannedUnit {
                planned: Some(planned),
                stats: ScanStats::default(),
                footer: None,
            })],
            vec![false],
            0,
            KeyIndexPruning::default(),
            &refs,
            true,
            Some(TopKDirection::Descending),
        );
        let mut published: Vec<_> = counts
            .publish(&refs, &[0], true, 1)
            .iter()
            .map(|owned| (owned.indices.clone(), owned.pair))
            .collect();
        published.sort();
        assert_eq!(
            published,
            vec![
                (vec![1, 2, 3], Some((1, 3))),
                (vec![4], Some((4, 4))),
                (vec![9], Some((9, 9))),
                (vec![100], None),
            ],
            "a unit's pair is its own blocks' bounds"
        );

        let bounds = |block: usize| match block {
            1 => Some((5, 6)),
            3 => Some((2, 4)),
            7 => Some((8, 2)),
            9 => Some((9, 9)),
            _ => None,
        };
        assert_eq!(group_key(&[1, 3], bounds), 2, "the least minimum");
        assert_eq!(group_key(&[1, 7], bounds), i64::MIN, "inverted bounds");
        assert_eq!(group_key(&[9, 100], bounds), i64::MIN, "absent bounds");
        assert_eq!(group_key(&[], bounds), i64::MIN, "no blocks");
    }

    /// The descending mirror of
    /// [`group_keys_are_the_least_block_minimum_and_boundless_blocks_lead`]:
    /// a group's [`group_max_key`] is the greatest maximum of its blocks, not
    /// its last block's; inverted bounds, absent bounds and an empty group key
    /// it `i64::MAX`, so it is published ahead of every other unit under a
    /// descending TopK.
    ///
    /// Fails against keying a group by its last block (`[1, 3]` would key 4),
    /// against taking an inverted block's `max` at face value (`[1, 7]` would
    /// key 6), against leaving bound-less blocks out of the maximum
    /// (`[9, 100]` would key 9), and against an empty group keying
    /// `i64::MIN`.
    #[test]
    fn group_max_keys_are_the_greatest_block_maximum_and_boundless_blocks_lead() {
        let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
        let planned = PlannedBlocks::new(
            vec![1, 2, 3, 4, 9, 100],
            dirs(),
            budget.reserve(0).expect("reserve"),
        );
        assert_eq!(
            planned.groups,
            vec![vec![1, 2, 3], vec![4], vec![9], vec![100]]
        );
        assert_eq!(planned.group_max_ts, vec![3, 4, 9, i64::MAX]);

        let bounds = |block: usize| match block {
            1 => Some((5, 6)),
            3 => Some((2, 4)),
            7 => Some((8, 2)),
            9 => Some((9, 9)),
            _ => None,
        };
        assert_eq!(group_max_key(&[1, 3], bounds), 6, "the greatest maximum");
        assert_eq!(group_max_key(&[1, 7], bounds), i64::MAX, "inverted bounds");
        assert_eq!(group_max_key(&[9, 100], bounds), i64::MAX, "absent bounds");
        assert_eq!(group_max_key(&[], bounds), i64::MAX, "no blocks");
    }

    /// An unplanned segment is one unit keyed by its `min_event_ts_ns`, so it
    /// is published between the groups whose keys bracket it; a group keyed
    /// `i64::MIN` is published ahead of every other unit. Over one partition
    /// a segment's units that are not consecutive in the sorted sequence are
    /// separate runs.
    ///
    /// Fails against keying an unplanned segment by snapshot position (it
    /// would sort first or last), against keying it at `i64::MIN`, and
    /// against merging segment 0's units into one run.
    #[test]
    fn unplanned_segments_sort_by_their_minimum_and_boundless_groups_first() {
        let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
        let segs = vec![
            planned_seg((0..BLOCKS).collect(), None, &budget, 0),
            None,
            planned_seg(vec![0, 1, 2, 3], Some(vec![i64::MIN]), &budget, 0),
        ];
        let refs = vec![seg_ref_at("a", 0), seg_ref_at("u", 5), seg_ref_at("b", 0)];
        let counts = assemble(segs, vec![false, true, false], &refs, true, true);
        assert_eq!(
            published(&counts, &refs, true, true, 1),
            vec![
                (2, vec![0, 1, 2, 3], false),
                (0, (0..8).collect(), false),
                (1, vec![], true),
                (0, vec![8, 9, 10, 11], false),
            ],
            "keys: segment 2 at i64::MIN, segment 0 at 0, 4, 8, the unplanned one at 5"
        );
    }

    /// A queue's consecutive units of one segment share a run only when their
    /// group positions ascend: the open path drains a segment's blocks in
    /// ascending order and binary-searches [`OwnedSeg::indices`] on that
    /// assumption (`ravel-query/src/log_fetcher.rs`). One segment with group
    /// keys `[5, 1]` sorts group 1 (key 1) ahead of group 0 (key 5), so both
    /// for two partitions and for one, where the two units land in the same
    /// queue, they are published as two units, group 1 first.
    ///
    /// Fails against merging a queue's consecutive units of one segment on
    /// the segment alone, which for one partition publishes one unit of both
    /// groups, read with group 0 first.
    #[test]
    fn descending_group_positions_publish_separate_units() {
        let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
        let counts = |budget: &Arc<ravel_memory::MemoryBudget>| {
            let segs = vec![planned_seg((0..8).collect(), Some(vec![5, 1]), budget, 0)];
            assemble(segs, vec![false], &[seg_ref_at("a", 0)], true, true)
        };
        let refs = vec![seg_ref_at("a", 0)];
        assert_eq!(
            published(&counts(&budget), &refs, true, true, 2),
            vec![(0, vec![4, 5, 6, 7], false), (0, vec![0, 1, 2, 3], false)],
        );
        assert_eq!(
            published(&counts(&budget), &refs, true, true, 1),
            vec![(0, vec![4, 5, 6, 7], false), (0, vec![0, 1, 2, 3], false)],
        );
    }

    /// Segment 0 keyed 0, 2, 4; segment 1 keyed 1, 10, 11; segment 2 keyed
    /// 20, 22; segment 3 keyed 21; segment 4 unplanned with minimum 2;
    /// segment 5 one group with no bounds.
    fn global_fixture(
        budget: &Arc<ravel_memory::MemoryBudget>,
        bytes: [u64; 4],
    ) -> (Vec<Option<PlannedUnit>>, Vec<bool>, Vec<SegmentRef>) {
        let segs = vec![
            planned_seg((0..BLOCKS).collect(), Some(vec![0, 2, 4]), budget, bytes[0]),
            planned_seg(
                (0..BLOCKS).collect(),
                Some(vec![1, 10, 11]),
                budget,
                bytes[1],
            ),
            planned_seg((0..8).collect(), Some(vec![20, 22]), budget, bytes[2]),
            planned_seg((0..4).collect(), Some(vec![21]), budget, bytes[3]),
            None,
            planned_seg((0..4).collect(), Some(vec![i64::MIN]), budget, 0),
        ];
        let mins = [0, 1, 20, 21, 2, -1];
        let refs = mins
            .iter()
            .enumerate()
            .map(|(s, &min)| seg_ref_at(&format!("seg{s}"), min))
            .collect();
        (segs, vec![false, false, false, false, true, false], refs)
    }

    fn group(g: usize) -> Vec<usize> {
        (g * GROUP_BLOCKS..(g + 1) * GROUP_BLOCKS).collect()
    }

    /// With a read cache (`stripe`) and a confirmed ascending `ts` TopK
    /// (`by_min_ts`) the queue's publication order is the group-key order the
    /// global deal sorted by, across segments: ascending `(key, snapshot
    /// segment index, group position)`, an unplanned segment keyed by its
    /// minimum and sorting ahead of a group of its own segment, with the
    /// groups the deal gave one partition consecutively from one segment
    /// merged into one run. Partitions take units in that order, so the
    /// earliest row groups are taken first whichever partition asks. Without
    /// either half of the precondition the plan publishes in visit order
    /// instead.
    ///
    /// Fails against publishing in visit order under the TopK (segment 0's
    /// three groups would come first), against selecting the global order on
    /// the TopK alone (the unstriped expectation below would sort row groups),
    /// against sorting by segment before key, and against leaving the dealt
    /// runs unmerged (two partitions would publish segment 0's groups apart).
    #[test]
    fn topk_units_are_published_in_global_deal_order() {
        let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
        let (segs, unplanned, refs) = global_fixture(&budget, [0; 4]);
        let counts = assemble(segs, unplanned, &refs, true, true);
        let global = vec![
            (5, group(0), false),
            (0, group(0), false),
            (1, group(0), false),
            (0, group(1), false),
            (4, vec![], true),
            (0, group(2), false),
            (1, group(1), false),
            (1, group(2), false),
            (2, group(0), false),
            (3, group(0), false),
            (2, group(1), false),
        ];
        assert_eq!(
            published(&counts, &refs, true, true, 3),
            global,
            "three partitions: no queue holds two consecutive units of one segment"
        );

        // Two partitions: queue 1 is dealt segment 0's three groups in a row
        // and queue 0 segment 2's two, so each is one run, published where its
        // first group sits in the global order.
        let runs = vec![
            (5, group(0), false),
            (0, (0..3 * GROUP_BLOCKS).collect(), false),
            (1, group(0), false),
            (4, vec![], true),
            (1, group(1), false),
            (1, group(2), false),
            (2, (0..2 * GROUP_BLOCKS).collect(), false),
            (3, group(0), false),
        ];
        let (segs, unplanned, refs) = global_fixture(&budget, [0; 4]);
        let counts = assemble(segs, unplanned, &refs, true, true);
        assert_eq!(published(&counts, &refs, true, true, 2), runs);

        let (segs, unplanned, refs) = global_fixture(&budget, [0; 4]);
        let counts = assemble(segs, unplanned, &refs, true, true);
        let queue = UnitQueue::new(counts.publish(&refs, &visit_order(&refs, true), true, 2));
        let (owned, _) = take_all(&queue, 2, &[]);
        for (p, units) in owned.iter().enumerate() {
            let expected: Vec<Unit> = runs.iter().skip(p).step_by(2).cloned().collect();
            assert_eq!(units.iter().map(unit).collect::<Vec<_>>(), expected);
        }

        let (segs, unplanned, refs) = global_fixture(&budget, [0; 4]);
        let counts = assemble(segs, unplanned, &refs, false, true);
        let all = |n: usize| (0..n * GROUP_BLOCKS).collect::<Vec<usize>>();
        assert_eq!(
            published(&counts, &refs, false, true, 2),
            vec![
                (5, all(1), false),
                (0, all(3), false),
                (1, all(3), false),
                (4, vec![], true),
                (2, all(2), false),
                (3, all(1), false),
            ],
            "no read cache: whole segments in ascending minimum order"
        );

        let (segs, unplanned, refs) = global_fixture(&budget, [0; 4]);
        let counts = assemble(segs, unplanned, &refs, true, false);
        let snapshot: Vec<Unit> = [(0, 3), (1, 3), (2, 2), (3, 1)]
            .into_iter()
            .flat_map(|(s, n)| (0..n).map(move |g| (s, group(g), false)))
            .chain([(4, vec![], true), (5, group(0), false)])
            .collect();
        assert_eq!(
            published(&counts, &refs, true, false, 3),
            snapshot,
            "no TopK: snapshot order, each segment's groups in sequence"
        );
        let (segs, unplanned, refs) = global_fixture(&budget, [0; 4]);
        let counts = assemble(segs, unplanned, &refs, true, false);
        let pair: Vec<usize> = (0..2 * GROUP_BLOCKS).collect();
        assert_eq!(
            published(&counts, &refs, true, false, 2),
            vec![
                (0, pair.clone(), false),
                (0, group(2), false),
                (1, pair, false),
                (1, group(2), false),
                (2, group(0), false),
                (2, group(1), false),
                (3, group(0), false),
                (4, vec![], true),
                (5, group(0), false),
            ],
            "no TopK, two partitions: runs of ceil(G/2) groups in group order"
        );
    }

    /// One partition's run of consecutive units of one segment in
    /// [`main_global_deal`]; `groups` is empty for an unplanned segment.
    #[derive(Clone, Debug, PartialEq, Eq)]
    struct DealtRun {
        seg: usize,
        groups: Vec<usize>,
    }

    /// The per-partition TopK deal as it stood before the shared queue
    /// (ADR-2677 decision 6, issue #2694), kept verbatim as the oracle for
    /// [`global_runs`]: every unit sorted by `(key, segment, position)`, unit
    /// `i` dealt to partition `i % n`, and a partition's consecutive units of
    /// one segment merged into one run while their positions ascend.
    fn main_global_deal(
        segs: &[Option<PlannedUnit>],
        unplanned: &[bool],
        segments: &[SegmentRef],
        n: usize,
    ) -> Vec<Vec<DealtRun>> {
        let mut units: Vec<(i64, usize, Option<usize>)> = Vec::new();
        for (seg_idx, plan) in segs.iter().enumerate() {
            if unplanned.get(seg_idx).copied().unwrap_or(false) {
                if let Some(seg) = segments.get(seg_idx) {
                    units.push((seg.min_event_ts_ns, seg_idx, None));
                }
                continue;
            }
            let Some(planned) = plan.as_ref().and_then(|p| p.planned.as_ref()) else {
                continue;
            };
            for (pos, &key) in planned.group_min_ts.iter().enumerate() {
                units.push((key, seg_idx, Some(pos)));
            }
        }
        units.sort_unstable();
        let n = n.max(1);
        let mut deal: Vec<Vec<DealtRun>> = vec![Vec::new(); n];
        for (i, (_, seg, pos)) in units.into_iter().enumerate() {
            let queue = &mut deal[i % n];
            match (queue.last_mut(), pos) {
                (Some(run), Some(pos))
                    if run.seg == seg && run.groups.last().is_some_and(|&last| last < pos) =>
                {
                    run.groups.push(pos);
                }
                _ => queue.push(DealtRun {
                    seg,
                    groups: pos.into_iter().collect(),
                }),
            }
        }
        deal
    }

    /// `deal`'s runs as one sequence ordered by the global position of each
    /// run's first unit, which for the `k`-th unit of partition `q`'s queue is
    /// `q + k * n`.
    fn main_publication(deal: &[Vec<DealtRun>]) -> Vec<(usize, UnitBlocks)> {
        let n = deal.len();
        let mut runs: Vec<(usize, &DealtRun)> = Vec::new();
        for (q, queue) in deal.iter().enumerate() {
            let mut dealt = 0usize;
            for run in queue {
                runs.push((q + dealt * n, run));
                dealt += run.groups.len().max(1);
            }
        }
        runs.sort_by_key(|&(first, _)| first);
        runs.into_iter()
            .map(|(_, run)| {
                let blocks = if run.groups.is_empty() {
                    UnitBlocks::Unplanned
                } else {
                    UnitBlocks::Groups(run.groups.clone())
                };
                (run.seg, blocks)
            })
            .collect()
    }

    /// Three time-disjoint segments: segment 0 keyed 0, 1, 2; segment 1 keyed
    /// 10, 11, 12; segment 2 keyed 20, 21.
    fn disjoint_fixture(
        budget: &Arc<ravel_memory::MemoryBudget>,
    ) -> (Vec<Option<PlannedUnit>>, Vec<bool>, Vec<SegmentRef>) {
        let segs = vec![
            planned_seg((0..BLOCKS).collect(), Some(vec![0, 1, 2]), budget, 0),
            planned_seg((0..BLOCKS).collect(), Some(vec![10, 11, 12]), budget, 0),
            planned_seg((0..8).collect(), Some(vec![20, 21]), budget, 0),
        ];
        let refs = [0, 10, 20]
            .iter()
            .enumerate()
            .map(|(s, &min)| seg_ref_at(&format!("seg{s}"), min))
            .collect();
        (segs, vec![false; 3], refs)
    }

    /// Under a read cache and a confirmed ascending `ts` TopK the published
    /// units are the per-partition deal's runs exactly, at every partition
    /// count, one partition included: on time-disjoint and on overlapping
    /// segments, for one, two and four partitions, against the ported
    /// [`main_global_deal`] and against sequences derived by hand. Every
    /// segment is opened once per dealt run of it.
    ///
    /// Fails against cutting a segment's groups into `ceil(G / n)` runs (the
    /// time-disjoint segments over two partitions would publish runs of two
    /// consecutive groups, and one partition would publish each overlapping
    /// segment as one unit where its first group sits), and against merging
    /// on the global sequence instead of per queue (over two partitions
    /// segment 1's groups 1 and 2 would merge and segment 0's would not).
    #[test]
    fn topk_units_match_main_global_deal_with_dealt_run_merge() {
        let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
        let g = |positions: &[usize]| UnitBlocks::Groups(positions.to_vec());
        let disjoint = [
            (
                1,
                vec![(0, g(&[0, 1, 2])), (1, g(&[0, 1, 2])), (2, g(&[0, 1]))],
            ),
            (
                2,
                vec![
                    (0, g(&[0, 2])),
                    (0, g(&[1])),
                    (1, g(&[0, 2])),
                    (1, g(&[1])),
                    (2, g(&[0])),
                    (2, g(&[1])),
                ],
            ),
            (
                4,
                vec![
                    (0, g(&[0])),
                    (0, g(&[1])),
                    (0, g(&[2])),
                    (1, g(&[0])),
                    (1, g(&[1])),
                    (1, g(&[2])),
                    (2, g(&[0])),
                    (2, g(&[1])),
                ],
            ),
        ];
        let unplanned = (4, UnitBlocks::Unplanned);
        let overlapping = [
            (
                1,
                vec![
                    (5, g(&[0])),
                    (0, g(&[0])),
                    (1, g(&[0])),
                    (0, g(&[1])),
                    unplanned.clone(),
                    (0, g(&[2])),
                    (1, g(&[1, 2])),
                    (2, g(&[0])),
                    (3, g(&[0])),
                    (2, g(&[1])),
                ],
            ),
            (
                2,
                vec![
                    (5, g(&[0])),
                    (0, g(&[0, 1, 2])),
                    (1, g(&[0])),
                    unplanned.clone(),
                    (1, g(&[1])),
                    (1, g(&[2])),
                    (2, g(&[0, 1])),
                    (3, g(&[0])),
                ],
            ),
            (
                4,
                vec![
                    (5, g(&[0])),
                    (0, g(&[0, 2])),
                    (1, g(&[0, 1])),
                    (0, g(&[1])),
                    unplanned.clone(),
                    (1, g(&[2])),
                    (2, g(&[0])),
                    (3, g(&[0])),
                    (2, g(&[1])),
                ],
            ),
        ];
        for (name, cases) in [("disjoint", &disjoint), ("overlapping", &overlapping)] {
            for (n, expected) in cases {
                let (segs, unplanned, refs) = if name == "disjoint" {
                    disjoint_fixture(&budget)
                } else {
                    global_fixture(&budget, [0; 4])
                };
                let deal = main_global_deal(&segs, &unplanned, &refs, *n);
                let counts = assemble(segs, unplanned, &refs, true, true);
                let units = counts.units(&[], true, *n);
                assert_eq!(&units, expected, "{name}, {n} partitions, by hand");
                assert_eq!(
                    units,
                    main_publication(&deal),
                    "{name}, {n} partitions, the ported deal"
                );
                let published = counts.publish(&refs, &visit_order(&refs, true), true, *n);
                for (seg, _) in refs.iter().enumerate() {
                    assert_eq!(
                        published.iter().filter(|o| o.ordinal == seg).count(),
                        deal.iter().flatten().filter(|r| r.seg == seg).count(),
                        "{name}, {n} partitions: segment {seg} opens once per dealt run"
                    );
                }
            }
        }
    }

    /// Under a read cache and a confirmed descending `ts` TopK no dealt run
    /// merges: three time-disjoint segments whose groups' maxima rise with
    /// their position (segment 0 at 0, 1, 2; segment 1 at 10, 11, 12;
    /// segment 2 at 20, 21) publish every row group as its own unit, newest
    /// first, at 1, 2 and 4 partitions alike, so each segment is opened once
    /// per surviving row group (3, 3 and 2 times).
    ///
    /// Fails against the merged-and-reversed run (one partition would publish
    /// `[0, 1]`, `[0, 1, 2]`, `[0, 1, 2]` and open each segment once, its
    /// oldest row group first), and against the ascending merge condition
    /// applied to descending order (the same list, unreversed).
    #[test]
    fn descending_topk_units_publish_every_row_group_alone() {
        let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
        let g = |positions: &[usize]| UnitBlocks::Groups(positions.to_vec());
        let alone = || {
            vec![
                (2, g(&[1])),
                (2, g(&[0])),
                (1, g(&[2])),
                (1, g(&[1])),
                (1, g(&[0])),
                (0, g(&[2])),
                (0, g(&[1])),
                (0, g(&[0])),
            ]
        };
        let cases = [
            (1, alone(), [3, 3, 2]),
            (2, alone(), [3, 3, 2]),
            (4, alone(), [3, 3, 2]),
        ];
        for (n, expected, opens) in cases {
            let segs = vec![
                planned_seg_in(
                    dirs(),
                    (0..BLOCKS).collect(),
                    Some(vec![0, 1, 2]),
                    Some(vec![0, 1, 2]),
                    &budget,
                    0,
                ),
                planned_seg_in(
                    dirs(),
                    (0..BLOCKS).collect(),
                    Some(vec![10, 11, 12]),
                    Some(vec![10, 11, 12]),
                    &budget,
                    0,
                ),
                planned_seg_in(
                    dirs(),
                    (0..8).collect(),
                    Some(vec![20, 21]),
                    Some(vec![20, 21]),
                    &budget,
                    0,
                ),
            ];
            let refs: Vec<SegmentRef> = [0, 10, 20]
                .iter()
                .enumerate()
                .map(|(s, &min)| seg_ref_at(&format!("seg{s}"), min))
                .collect();
            let counts = PlanCounts::assemble(
                segs,
                vec![false; 3],
                0,
                KeyIndexPruning::default(),
                &refs,
                true,
                Some(TopKDirection::Descending),
            );
            let units = counts.units(&[], true, n);
            assert_eq!(units, expected, "{n} partitions");
            let published = counts.publish(&refs, &visit_order(&refs, true), true, n);
            for (seg, &want) in opens.iter().enumerate() {
                assert_eq!(
                    published.iter().filter(|o| o.ordinal == seg).count(),
                    want,
                    "{n} partitions: segment {seg} opens once per surviving row group"
                );
            }
            for o in &published {
                assert!(
                    o.indices.windows(2).all(|w| w[0] < w[1]),
                    "{n} partitions: segment {} unit indices {:?} ascend",
                    o.ordinal,
                    o.indices
                );
            }
        }
    }

    /// Every published unit of a planned segment carries a handle on its
    /// directories and its whole survivor list, the slot itself keeps none
    /// once publication has handed them out, and a segment's reservation is
    /// released exactly when the last of its units drops, not before: units
    /// are dropped one at a time in take order and the budget is checked
    /// after each against the segments with a unit still alive.
    ///
    /// Fails against a slot that keeps its own handle (nothing is released
    /// while the plan counts live), against a slot that hands its handle out
    /// to the first unit only (`take` instead of `clone`, so the segment is
    /// released while later owners still read it, and they carry nothing),
    /// and against an owner count of one per segment (the same).
    #[test]
    fn every_unit_carries_the_directories_until_its_segment_s_last_owner_finishes() {
        let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
        let bytes = [100, 1_000, 10_000, 100_000];
        let (segs, unplanned, refs) = global_fixture(&budget, bytes);
        let counts = assemble(segs, unplanned, &refs, true, true);
        assert_eq!(budget.reserved(), 111_100);

        let queue = UnitQueue::new(counts.publish(&refs, &visit_order(&refs, true), true, 2));
        for planned in counts
            .segs
            .iter()
            .flatten()
            .filter_map(|s| s.planned.as_ref())
        {
            let slot = planned.carried.lock();
            assert!(slot.dirs.is_none() && slot.takers_left == 0);
        }
        let (owned, log) = take_all(&queue, 2, &[]);
        let mut alive: Vec<OwnedSeg> = Vec::new();
        let mut owned: Vec<std::collections::VecDeque<OwnedSeg>> =
            owned.into_iter().map(Into::into).collect();
        for (p, _) in &log {
            alive.extend(owned[*p].pop_front());
        }
        for o in &alive {
            assert_eq!(o.dirs.is_some(), !o.unplanned, "segment {}", o.ordinal);
            assert_eq!(
                o.survivors.as_ref().map(|s| s.len()),
                counts.planned(o.ordinal).map(|p| p.indices.len()),
                "every unit carries the segment's whole survivor list"
            );
        }
        assert_eq!(budget.reserved(), 111_100, "every owner holds its handle");
        while !alive.is_empty() {
            drop(alive.remove(0));
            let held: u64 = (0..4)
                .filter(|&s| alive.iter().any(|o| o.ordinal == s))
                .map(|s| bytes[s])
                .sum();
            assert_eq!(budget.reserved(), held, "{} units left", alive.len());
        }
        assert_eq!(budget.reserved(), 0, "with the plan counts alive");
        drop(counts);
    }

    /// A partition executed again joins a new round with a queue published
    /// afresh from the same plan, so it reads every unit again. Once every
    /// declared partition has left a round, the units left in its queue are
    /// dropped and their carries released.
    ///
    /// Fails against one queue for every execution (the re-executed partition
    /// finds it drained) and against a round that closes on its first leaver
    /// (partition 1 would find the queue empty) or never (the untaken units'
    /// reservation outlives the round).
    #[test]
    fn each_round_publishes_afresh_and_closes_when_every_partition_leaves() {
        let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
        let segs = vec![
            planned_seg((0..BLOCKS).collect(), None, &budget, 10),
            planned_seg((0..BLOCKS).collect(), None, &budget, 100),
        ];
        let refs = vec![seg_ref("a"), seg_ref("b")];
        let counts = assemble(segs, vec![false, false], &refs, true, false);
        let rounds = Arc::new(UnitRounds::new(2));
        let publish = || counts.publish(&refs, &[0, 1], true, 2);
        let run = GROUPS.div_ceil(2);

        let first = rounds.join(0);
        assert_eq!(first.partitions(), 2);
        let queue = first.queue(publish);
        let taken = queue.take_next().expect("a unit");
        let first_run: Vec<usize> = (0..run).flat_map(group).collect();
        assert_eq!((taken.ordinal, taken.indices.clone()), (0, first_run));
        drop(first);
        let second = rounds.join(1);
        let shared = second.queue(|| unreachable!("round 0 is published"));
        assert!(Arc::ptr_eq(&queue, &shared));

        let again = rounds.join(0);
        let fresh = again.queue(publish);
        assert!(!Arc::ptr_eq(&queue, &fresh));
        let mut reread = 0;
        while fresh.take_next().is_some() {
            reread += 1;
        }
        assert_eq!(
            reread,
            2 * 2,
            "the re-execution reads every run, two per segment"
        );

        assert_eq!(budget.reserved(), 110);
        drop(second);
        assert!(queue.take_next().is_none(), "round 0 closed");
        assert_eq!(
            budget.reserved(),
            10,
            "only the unit partition 0 took still holds segment 0"
        );
        drop(taken);
        assert_eq!(budget.reserved(), 0);
        drop(again);
    }

    /// Six segments in snapshot order: planned with every block (minimum 50),
    /// unplanned (10), irrelevant (0), relevant with no survivor (20), planned
    /// with survivors `[3, 4, 5, 9]` in three row groups (0), planned with two
    /// groups (30).
    fn mixed_plan(
        budget: &Arc<ravel_memory::MemoryBudget>,
        stripe: bool,
        by_min_ts: bool,
    ) -> (PlanCounts, Vec<SegmentRef>) {
        let segs = vec![
            planned_seg((0..BLOCKS).collect(), None, budget, 0),
            None,
            None,
            Some(PlannedUnit {
                planned: None,
                stats: ScanStats::default(),
                footer: None,
            }),
            planned_seg(vec![3, 4, 5, 9], None, budget, 0),
            planned_seg((0..8).collect(), None, budget, 0),
        ];
        let refs = [
            ("a", 50),
            ("u", 10),
            ("x", 0),
            ("e", 20),
            ("p", 0),
            ("t", 30),
        ]
        .into_iter()
        .map(|(key, min)| seg_ref_at(key, min))
        .collect::<Vec<_>>();
        let unplanned = vec![false, true, false, false, false, false];
        (assemble(segs, unplanned, &refs, stripe, by_min_ts), refs)
    }

    /// Without both halves of the global precondition the plan publishes in
    /// visit order: striped, each planned segment's surviving row groups in
    /// sequence (three partitions, so every run here is one group); unstriped, each planned segment as one unit of its survivors;
    /// an unplanned segment as one unit either way, and nothing for an
    /// irrelevant segment or one with no survivor. Under a TopK without a read
    /// cache the visit order is ascending segment minimum.
    ///
    /// Fails against building the global order on either half alone, and
    /// against publishing a segment that has no surviving block.
    #[test]
    fn publication_without_the_global_mode_follows_visit_order() {
        let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
        let unplanned = (1, vec![], true);
        let striped: Vec<Unit> = (0..GROUPS)
            .map(|g| (0, group(g), false))
            .chain([
                unplanned.clone(),
                (4, vec![3], false),
                (4, vec![4, 5], false),
                (4, vec![9], false),
                (5, group(0), false),
                (5, group(1), false),
            ])
            .collect();
        let whole = |s: usize, indices: Vec<usize>| (s, indices, false);
        let cases = [
            (true, false, striped),
            (
                false,
                false,
                vec![
                    whole(0, (0..BLOCKS).collect()),
                    unplanned.clone(),
                    whole(4, vec![3, 4, 5, 9]),
                    whole(5, (0..8).collect()),
                ],
            ),
            (
                false,
                true,
                vec![
                    whole(4, vec![3, 4, 5, 9]),
                    unplanned.clone(),
                    whole(5, (0..8).collect()),
                    whole(0, (0..BLOCKS).collect()),
                ],
            ),
        ];
        for (stripe, by_min_ts, expected) in cases {
            let (counts, refs) = mixed_plan(&budget, stripe, by_min_ts);
            assert!(
                counts.global.is_none(),
                "stripe {stripe} by_min_ts {by_min_ts}"
            );
            let units = counts.publish(&refs, &visit_order(&refs, by_min_ts), stripe, GROUPS);
            assert_eq!(
                units.iter().map(unit).collect::<Vec<_>>(),
                expected,
                "stripe {stripe} by_min_ts {by_min_ts}"
            );
            for o in &units {
                assert_eq!(o.dirs.is_some(), !o.unplanned);
            }
        }
    }

    /// The record key of a scan with `content` pushed and every other
    /// identity field fixed.
    fn scan_key(content: &[Predicate]) -> u64 {
        ScanExecutions::key(
            TenantHash([7u8; 16]),
            &[0, 1, 2],
            &[],
            false,
            content,
            &[],
            &[],
            None,
        )
    }

    /// Issue #3192: one execution of a scan with a read cache, no confirmed
    /// TopK and no pushed fetch. Each call is a new plan node, as each
    /// statement is, sharing `executions`; the publication is made twice, as
    /// a re-executed partition round makes it again.
    fn execution(
        executions: &Arc<ScanExecutions>,
        counts: &PlanCounts,
        refs: &[SegmentRef],
        stripe: bool,
        key: u64,
        n: usize,
    ) -> (Vec<Unit>, Vec<Unit>) {
        let cell = Arc::new(OnceLock::new());
        let alternation = Alternation::for_scan(Some(executions), true, false, None, || key, &cell);
        assert!(
            alternation.is_some(),
            "a cached scan with no TopK or fetch alternates"
        );
        let publish = || -> Vec<Unit> {
            let order = publication_order(refs, None, alternation.as_ref());
            counts
                .publish(refs, &order, stripe, n)
                .iter()
                .map(unit)
                .collect()
        };
        (publish(), publish())
    }

    /// A repeated scan with a read cache and no TopK publishes its segments
    /// in snapshot order, then in reverse, then forward again; each segment's
    /// runs stay contiguous and in group order; and a re-publication within
    /// one execution takes that execution's direction and is not counted
    /// again. Striped over two partitions (runs of two groups and one) and
    /// with one partition, where each segment is one unit.
    ///
    /// Fails against `publication_order` ignoring the alternation (every
    /// execution forward) and against counting each publication (the second
    /// publication of an execution reversed).
    #[test]
    fn a_repeated_cached_scan_alternates_its_publication_direction() {
        let (counts, refs) = plan(3, true);
        let runs = |s: usize| {
            [
                (s, [group(0), group(1)].concat(), false),
                (s, group(2), false),
            ]
        };
        let forward: Vec<Unit> = (0..3).flat_map(runs).collect();
        let backward: Vec<Unit> = (0..3).rev().flat_map(runs).collect();
        let executions = Arc::new(ScanExecutions::new());
        let key = scan_key(&[]);
        for e in 0..4 {
            let (first, again) = execution(&executions, &counts, &refs, true, key, 2);
            let expected = if e % 2 == 0 { &forward } else { &backward };
            assert_eq!(&first, expected, "execution {e}");
            assert_eq!(first, again, "execution {e} published again");
        }
        assert_eq!(executions.count(key), Some(4), "one count per execution");

        let (counts, refs) = plan(3, false);
        let whole = |s: usize| (s, (0..BLOCKS).collect::<Vec<_>>(), false);
        let executions = Arc::new(ScanExecutions::new());
        let (first, _) = execution(&executions, &counts, &refs, false, key, 1);
        let (second, _) = execution(&executions, &counts, &refs, false, key, 1);
        assert_eq!(first, (0..3).map(whole).collect::<Vec<_>>());
        assert_eq!(second, (0..3).rev().map(whole).collect::<Vec<_>>());
    }

    /// The same segments under another pushed filter are another scan, with
    /// a count of its own: its first execution runs forward whatever the
    /// first scan's count is, and does not move the first scan's count.
    ///
    /// Fails against a key that leaves the pushed content predicates out (the
    /// two scans' keys collide).
    #[test]
    fn a_scan_under_another_pushed_filter_has_its_own_count() {
        let (counts, refs) = plan(3, true);
        let unfiltered = scan_key(&[]);
        let filtered = scan_key(&[Predicate::HasWord {
            field: FieldSel::Body,
            word: "timeout".into(),
        }]);
        assert_ne!(unfiltered, filtered);
        let executions = Arc::new(ScanExecutions::new());
        let (a1, _) = execution(&executions, &counts, &refs, true, unfiltered, 2);
        let (b1, _) = execution(&executions, &counts, &refs, true, filtered, 2);
        let (a2, _) = execution(&executions, &counts, &refs, true, unfiltered, 2);
        let (b2, _) = execution(&executions, &counts, &refs, true, filtered, 2);
        assert_eq!(b1, a1, "the filtered scan's first execution runs forward");
        assert_ne!(a2, a1, "the unfiltered scan's second runs backwards");
        assert_eq!(b2, a2, "and so does the filtered scan's");
        assert_eq!(executions.count(unfiltered), Some(2));
        assert_eq!(executions.count(filtered), Some(2));
    }

    /// Scans under different pushed key equalities, or under one equality on
    /// a different field, key type or key, are different scans.
    ///
    /// Fails against a key that leaves any of the equality's three fields out.
    #[test]
    fn a_scan_under_another_key_equality_has_its_own_key() {
        use ravel_logseg::key_index::{KeyType, key8_i64, key8_str};
        let key = |key_equals: &[KeyEquals]| {
            ScanExecutions::key(
                TenantHash([7u8; 16]),
                &[0, 1, 2],
                &[],
                false,
                &[],
                &[],
                key_equals,
                None,
            )
        };
        let base = KeyEquals::new("service", KeyType::Str, key8_str("checkout"));
        let keys = [
            key(&[]),
            key(std::slice::from_ref(&base)),
            key(&[KeyEquals::new("region", KeyType::Str, key8_str("checkout"))]),
            key(&[KeyEquals::new("service", KeyType::I64, base.key8)]),
            key(&[KeyEquals::new("service", KeyType::Str, key8_str("cart"))]),
            key(&[base.clone(), base.clone()]),
            key(&[KeyEquals::new("service", KeyType::I64, key8_i64(-3))]),
        ];
        let distinct: std::collections::HashSet<u64> = keys.iter().copied().collect();
        assert_eq!(distinct.len(), keys.len(), "{keys:?}");
    }

    /// Scans differing only in their `IN` key set (none, another field, key
    /// type, or set of keys) are different scans. A collision would only
    /// move a publication order, never a row.
    ///
    /// Fails against a key that leaves the set, or any of its three fields,
    /// out.
    #[test]
    fn a_scan_under_another_key_set_has_its_own_key() {
        use ravel_logseg::key_index::{KeyType, key8_i64, key8_str};
        let key = |key_in: Option<&KeyIn>| {
            ScanExecutions::key(
                TenantHash([7u8; 16]),
                &[0, 1, 2],
                &[],
                false,
                &[],
                &[],
                &[],
                key_in,
            )
        };
        let set = |field: &str, key_type: KeyType, keys: Vec<[u8; 8]>| {
            KeyIn::new(field, key_type, keys).expect("key set")
        };
        let base = set("user_id", KeyType::I64, vec![key8_i64(1), key8_i64(2)]);
        let sets = [
            set("account", KeyType::I64, base.keys().to_vec()),
            set("user_id", KeyType::Str, base.keys().to_vec()),
            set("user_id", KeyType::I64, vec![key8_i64(1)]),
            set("user_id", KeyType::I64, vec![key8_i64(1), key8_i64(3)]),
            set("user_id", KeyType::Str, vec![key8_str("1")]),
        ];
        let mut keys = vec![key(None), key(Some(&base))];
        keys.extend(sets.iter().map(|s| key(Some(s))));
        let distinct: std::collections::HashSet<u64> = keys.iter().copied().collect();
        assert_eq!(distinct.len(), keys.len(), "{keys:?}");
    }

    /// With no read cache, under a confirmed TopK, under a pushed fetch
    /// limit, or with no record wired, a scan does not alternate: every
    /// execution publishes the same units in the same order as before issue
    /// #3192, and nothing is counted.
    ///
    /// Fails against alternating in any of the four cases (the second
    /// execution's publication differs, or a count is recorded).
    #[test]
    fn uncached_topk_and_fetch_publications_are_identical_across_executions() {
        let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
        // (record wired, read cache, confirmed TopK, pushed fetch)
        let cases = [
            (true, false, false, None),
            (true, true, true, None),
            (true, false, true, None),
            (true, true, false, Some(10)),
            (false, true, false, None),
        ];
        for (wired, cache, topk, fetch) in cases {
            let executions = Arc::new(ScanExecutions::new());
            let record = wired.then_some(&executions);
            let (counts, refs) = mixed_plan(&budget, cache, topk);
            let before = counts
                .publish(&refs, &visit_order(&refs, topk), cache, GROUPS)
                .iter()
                .map(unit)
                .collect::<Vec<_>>();
            for e in 0..3 {
                let cell = Arc::new(OnceLock::new());
                let alternation = Alternation::for_scan(record, cache, topk, fetch, || 1, &cell);
                assert!(
                    alternation.is_none(),
                    "wired {wired} cache {cache} topk {topk} fetch {fetch:?}"
                );
                let order = publication_order(
                    &refs,
                    topk.then_some(TopKDirection::Ascending),
                    alternation.as_ref(),
                );
                let units: Vec<Unit> = counts
                    .publish(&refs, &order, cache, GROUPS)
                    .iter()
                    .map(unit)
                    .collect();
                assert_eq!(
                    units, before,
                    "execution {e}: wired {wired} cache {cache} topk {topk} fetch {fetch:?}"
                );
            }
            assert_eq!(executions.len(), 0, "nothing counted");
        }
    }

    /// The record holds at most 4,096 scans and drops the least recently
    /// counted first; counting a scan again refreshes it.
    ///
    /// Fails against an unbounded record, and against dropping by first
    /// count rather than last.
    #[test]
    fn the_execution_record_drops_the_oldest_scan_past_its_bound() {
        let key = |i: usize| {
            ScanExecutions::key(TenantHash([7u8; 16]), &[i], &[], false, &[], &[], &[], None)
        };
        let record = ScanExecutions::new();
        for i in 0..SCAN_EXECUTIONS_CAPACITY {
            assert_eq!(record.next(key(i)), 0);
        }
        assert_eq!(record.len(), 4_096);
        assert_eq!(record.count(key(0)), Some(1));

        assert_eq!(record.next(key(4_096)), 0);
        assert_eq!(record.len(), 4_096, "the 4,097th scan");
        assert_eq!(record.count(key(0)), None, "the oldest is dropped");
        assert_eq!(record.count(key(1)), Some(1));

        assert_eq!(record.next(key(1)), 1);
        assert_eq!(record.next(key(4_097)), 0);
        assert_eq!(record.len(), 4_096);
        assert_eq!(record.count(key(1)), Some(2), "counted again, so kept");
        assert_eq!(record.count(key(2)), None, "now the oldest, so dropped");
        assert_eq!(record.next(key(0)), 0, "a dropped scan counts from zero");
    }

    // ---- the unit's pair (ADR-5173 decision 1) ---------------------------

    /// `planned` with its keys and pairs read through `bounds` instead of
    /// the fixture object's skip index, by the function the plan reads them
    /// with ([`GroupBounds::of`]). Every block of the fixture object carries
    /// ordered bounds, so an absent or inverted level-0 entry is injected
    /// here.
    fn rebound(planned: &mut PlannedBlocks, bounds: impl Fn(usize) -> Option<(i64, i64)> + Copy) {
        let GroupBounds {
            min_keys,
            max_keys,
            pairs,
        } = GroupBounds::of(&planned.groups, bounds);
        planned.group_min_ts = min_keys;
        planned.group_max_ts = max_keys;
        planned.group_pairs = pairs;
    }

    /// A planned segment surviving `indices` of the fixture object whose
    /// blocks carry the synthetic `bounds`.
    fn planned_seg_bounded(
        indices: Vec<usize>,
        bounds: impl Fn(usize) -> Option<(i64, i64)> + Copy,
        budget: &Arc<ravel_memory::MemoryBudget>,
    ) -> Option<PlannedUnit> {
        let mut planned = PlannedBlocks::new(indices, dirs(), budget.reserve(0).expect("reserve"));
        rebound(&mut planned, bounds);
        Some(PlannedUnit {
            planned: Some(planned),
            stats: ScanStats::default(),
            footer: None,
        })
    }

    /// Every bound a TopK can publish at the values where an exclusion could
    /// flip: both ends of `i64` and each of `around` with its neighbours.
    fn every_bound(around: &[i64]) -> Vec<TsBound> {
        let mut ts = vec![i64::MIN, i64::MIN + 1, i64::MAX - 1, i64::MAX];
        for &t in around {
            ts.extend([t.saturating_sub(1), t, t.saturating_add(1)]);
        }
        ts.into_iter()
            .flat_map(|t| [TsBound::Ceiling(t), TsBound::Floor(t)])
            .collect()
    }

    /// Segment 0 is planned with all twelve blocks surviving, three row
    /// groups of four, over synthetic level-0 entries: group 0's blocks are
    /// bounded `10..=19`, `20..=29`, `12..=13`, `5..=6`; group 1's block 5
    /// has no entry; group 2's block 9 has an inverted one. Segment 1 is
    /// unplanned with an inverted catalog span, segment 2 unplanned with an
    /// ordered one.
    ///
    /// Group 0's unit carries `(5, 29)` and is excluded exactly by a floor
    /// above 29 or a ceiling below 5. Group 1's and group 2's units carry no
    /// pair, the inverted segment carries its inverted span, and none of the
    /// three is excluded under any bound in either direction, at one
    /// partition (where an ascending deal merges segment 0's groups into
    /// runs) and at three.
    ///
    /// Fails against a pair folded over the bounded blocks only (group 1
    /// carries `(30, 60)` and a floor of 61 excludes it) and against a sort
    /// key's sentinel handed over as the pair's other end (group 1 carries
    /// `(30, i64::MAX)` and every ceiling below 30 excludes it).
    #[test]
    fn a_unit_with_an_unbounded_block_is_never_excluded() {
        let bounds = |block: usize| match block {
            0 => Some((10, 19)),
            1 => Some((20, 29)),
            2 => Some((12, 13)),
            3 => Some((5, 6)),
            4 => Some((30, 39)),
            5 => None,
            6 => Some((40, 49)),
            7 => Some((50, 60)),
            8 => Some((70, 79)),
            9 => Some((95, 85)),
            10 => Some((80, 89)),
            11 => Some((90, 99)),
            _ => None,
        };
        let bounds_to_try = every_bound(&[5, 29, 30, 39, 40, 60, 70, 79, 85, 95, 99, 200, 300]);
        for (ascending, n) in [(false, 1), (false, 3), (true, 1), (true, 3)] {
            let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
            let refs = vec![
                seg_ref("planned"),
                SegmentRef {
                    min_event_ts_ns: 300,
                    max_event_ts_ns: 200,
                    ..seg_ref("inverted")
                },
                SegmentRef {
                    min_event_ts_ns: 200,
                    max_event_ts_ns: 300,
                    ..seg_ref("ordered")
                },
            ];
            let segs = vec![
                planned_seg_bounded((0..BLOCKS).collect(), bounds, &budget),
                None,
                None,
            ];
            let direction = if ascending {
                TopKDirection::Ascending
            } else {
                TopKDirection::Descending
            };
            let counts = PlanCounts::assemble(
                segs,
                vec![false, true, true],
                0,
                KeyIndexPruning::default(),
                &refs,
                true,
                Some(direction),
            );
            let units = counts.publish(&refs, &[0, 1, 2], true, n);
            let case = format!("ascending={ascending} partitions={n}");
            let mut seen_groups = Vec::new();
            for owned in &units {
                let never = |why: &str| {
                    for &bound in &bounds_to_try {
                        assert!(
                            !owned.excluded_by(bound),
                            "{case}: {why} must be fetched under {bound:?}, pair {:?}",
                            owned.pair
                        );
                    }
                };
                match (owned.ordinal, owned.unplanned) {
                    (1, true) => {
                        assert_eq!(owned.pair, Some((300, 200)), "{case}: the span as stored");
                        never("an unplanned unit with an inverted span");
                    }
                    (2, true) => {
                        assert_eq!(owned.pair, Some((200, 300)), "{case}");
                        assert!(owned.excluded_by(TsBound::Floor(301)), "{case}");
                        assert!(!owned.excluded_by(TsBound::Floor(300)), "{case}: a tie");
                        assert!(owned.excluded_by(TsBound::Ceiling(199)), "{case}");
                        assert!(!owned.excluded_by(TsBound::Ceiling(200)), "{case}: a tie");
                    }
                    (0, false) => {
                        seen_groups.push(owned.indices.clone());
                        if owned.indices == group(0) {
                            assert_eq!(
                                owned.pair,
                                Some((5, 29)),
                                "{case}: least min, greatest max"
                            );
                            assert!(owned.excluded_by(TsBound::Floor(30)), "{case}");
                            assert!(!owned.excluded_by(TsBound::Floor(29)), "{case}: a tie");
                            assert!(owned.excluded_by(TsBound::Ceiling(4)), "{case}");
                            assert!(!owned.excluded_by(TsBound::Ceiling(5)), "{case}: a tie");
                        } else {
                            assert_eq!(
                                owned.pair, None,
                                "{case}: a unit owning block 5 or block 9 has no pair: {:?}",
                                owned.indices
                            );
                            never("a unit with an absent or inverted block");
                        }
                    }
                    other => panic!("{case}: unexpected unit {other:?}"),
                }
            }
            // The cases cover a unit of group 0 alone and units holding the
            // unbounded groups, alone and merged.
            let expected = match (ascending, n) {
                // Keys: group 0 at 5, groups 1 and 2 at `i64::MIN`, so the
                // two lead, and one partition's deal merges all three in
                // position order only where positions ascend.
                (true, 1) => vec![[group(1), group(2)].concat(), group(0)],
                (true, _) => vec![group(1), group(2), group(0)],
                (false, _) => vec![group(1), group(2), group(0)],
            };
            assert_eq!(seen_groups, expected, "{case}: segment 0's units");
        }
    }

    #[derive(Clone, Debug)]
    enum Shape {
        Irrelevant,
        Unplanned,
        NoSurvivor,
        /// Surviving blocks (ascending), and a key per row group (only the
        /// first as many as there are groups are used).
        Planned(Vec<usize>, Vec<i64>),
    }

    fn shape() -> impl Strategy<Value = Shape> {
        prop_oneof![
            Just(Shape::Irrelevant),
            Just(Shape::Unplanned),
            Just(Shape::NoSurvivor),
            (
                proptest::collection::btree_set(0..BLOCKS, 1..=BLOCKS),
                proptest::collection::vec(-4i64..16, GROUPS),
            )
                .prop_map(|(blocks, keys)| Shape::Planned(blocks.into_iter().collect(), keys)),
        ]
    }

    /// What a plan of `shapes` must publish for `n` partitions, derived
    /// without [`PlanCounts`]: per segment its expected row groups, and the
    /// units in publication order. In visit order a striped segment of `G`
    /// groups is cut into runs of `ceil(G / n)` groups. In the global order
    /// the units sorted by key are dealt round robin to `n` queues, a queue's
    /// consecutive groups of one segment in ascending position form one run,
    /// and each run is published where its first unit sits in the sort.
    fn model(
        shapes: &[Shape],
        mins: &[i64],
        stripe: bool,
        by_min_ts: bool,
        reversed: bool,
        n: usize,
    ) -> (Vec<Vec<Vec<usize>>>, Vec<Unit>) {
        let groups: Vec<Vec<Vec<usize>>> = shapes
            .iter()
            .map(|shape| {
                let mut groups: Vec<Vec<usize>> = Vec::new();
                if let Shape::Planned(blocks, _) = shape {
                    for &b in blocks {
                        match groups.last_mut() {
                            Some(g) if g[0] / GROUP_BLOCKS == b / GROUP_BLOCKS => g.push(b),
                            _ => groups.push(vec![b]),
                        }
                    }
                }
                groups
            })
            .collect();
        let is_unplanned = |s: usize| matches!(shapes[s], Shape::Unplanned);
        let run = |s: usize| groups[s].len().div_ceil(n);
        let units = if stripe && by_min_ts {
            let mut sorted: Vec<(i64, usize, Option<usize>)> = Vec::new();
            for (s, shape) in shapes.iter().enumerate() {
                match shape {
                    Shape::Unplanned => sorted.push((mins[s], s, None)),
                    Shape::Planned(_, keys) => {
                        sorted.extend((0..groups[s].len()).map(|g| (keys[g], s, Some(g))))
                    }
                    Shape::Irrelevant | Shape::NoSurvivor => {}
                }
            }
            sorted.sort();
            // Per partition, its runs as (global index of the first unit,
            // segment, group positions).
            let mut queues: Vec<Vec<(usize, usize, Vec<usize>)>> = vec![Vec::new(); n];
            for (i, (_, s, g)) in sorted.into_iter().enumerate() {
                let queue = &mut queues[i % n];
                match (queue.last_mut(), g) {
                    (Some((_, rs, gs)), Some(g))
                        if *rs == s && gs.last().is_some_and(|&last| last < g) =>
                    {
                        gs.push(g)
                    }
                    _ => queue.push((i, s, g.into_iter().collect())),
                }
            }
            let mut runs: Vec<(usize, usize, Vec<usize>)> = queues.into_iter().flatten().collect();
            runs.sort_by_key(|run| run.0);
            runs.into_iter()
                .map(|(_, s, gs)| {
                    let blocks: Vec<usize> =
                        gs.iter().flat_map(|&g| groups[s][g].clone()).collect();
                    (s, blocks, gs.is_empty())
                })
                .collect()
        } else {
            let mut order: Vec<usize> = (0..shapes.len()).collect();
            if by_min_ts {
                order.sort_by_key(|&s| (mins[s], s));
            }
            if reversed {
                order.reverse();
            }
            order
                .into_iter()
                .flat_map(|s| {
                    if is_unplanned(s) {
                        vec![(s, vec![], true)]
                    } else if groups[s].is_empty() {
                        vec![]
                    } else if stripe {
                        groups[s]
                            .chunks(run(s))
                            .map(|chunk| (s, chunk.concat(), false))
                            .collect()
                    } else {
                        vec![(s, groups[s].concat(), false)]
                    }
                })
                .collect()
        };
        (groups, units)
    }

    /// What a block's level-0 entry stores about its rows.
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Stored {
        Ordered,
        Absent,
        Inverted,
    }

    /// One block: two rows, at `lo` and `lo + width`, and its level-0 entry.
    #[derive(Clone, Copy, Debug)]
    struct BlockSpec {
        lo: i64,
        width: i64,
        stored: Stored,
    }

    impl BlockSpec {
        fn hi(self) -> i64 {
            self.lo + self.width
        }

        fn entry(self) -> Option<(i64, i64)> {
            match self.stored {
                Stored::Ordered => Some((self.lo, self.hi())),
                Stored::Absent => None,
                Stored::Inverted => Some((self.hi() + 1, self.lo)),
            }
        }
    }

    /// One segment of twelve blocks: planned with `survivors`, or unplanned.
    /// Its catalog span covers every block's rows unless `inverted_span`.
    #[derive(Clone, Debug)]
    struct SegSpec {
        blocks: Vec<BlockSpec>,
        survivors: Option<Vec<usize>>,
        inverted_span: bool,
    }

    impl SegSpec {
        fn span(&self) -> (i64, i64) {
            let min = self.blocks.iter().map(|b| b.lo).min().unwrap_or(0);
            let max = self.blocks.iter().map(|b| b.hi()).max().unwrap_or(0);
            if self.inverted_span {
                (max + 1, min)
            } else {
                (min, max)
            }
        }

        fn rows(&self, blocks: &[usize]) -> Vec<i64> {
            blocks
                .iter()
                .flat_map(|&b| [self.blocks[b].lo, self.blocks[b].hi()])
                .collect()
        }
    }

    fn seg_spec() -> impl Strategy<Value = SegSpec> {
        let block = (
            -20i64..60,
            0i64..6,
            prop_oneof![
                6 => Just(Stored::Ordered),
                1 => Just(Stored::Absent),
                1 => Just(Stored::Inverted),
            ],
        )
            .prop_map(|(lo, width, stored)| BlockSpec { lo, width, stored });
        (
            proptest::collection::vec(block, BLOCKS),
            proptest::option::weighted(0.7, proptest::collection::btree_set(0..BLOCKS, 1..=BLOCKS)),
            proptest::bool::weighted(0.15),
        )
            .prop_map(|(blocks, survivors, inverted_span)| SegSpec {
                blocks,
                survivors: survivors.map(|s| s.into_iter().collect()),
                inverted_span,
            })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        /// A take under a TopK bound, as the scan makes it
        /// ([`OwnedSeg::excluded_by`] on the bound current at the take),
        /// over segments whose blocks carry any level-0 entries, absent and
        /// inverted ones included, in any group size, survivor set, partition
        /// count and mode, with the queue ordered in one direction and the
        /// bound in either. The bound at each take is absent or any value no
        /// tighter than the `k`-th best row fetched so far, so it can loosen
        /// from one take to the next.
        ///
        /// Every surviving block is in exactly one taken unit, and so is
        /// every unplanned segment: a unit is fetched once or excluded once.
        /// A unit's pair is the least minimum and greatest maximum of its
        /// own blocks' entries, absent when one of them is absent or
        /// inverted, or the stored catalog span for an unplanned segment and
        /// on the route that publishes a segment whole. A unit is excluded
        /// exactly when its pair is ordered and strictly beyond the bound,
        /// and no excluded unit holds one of the best `k` rows of the scan.
        ///
        /// Fails against a floor tested against the pair's minimum (a unit
        /// that straddles the floor is excluded while it holds a row of the
        /// answer) and against an exclusion decided from the unit's sort key
        /// (in a queue ordered ascending the key is the unit's minimum, and
        /// a floor above it excludes a unit whose maximum is in the answer).
        #[test]
        fn every_unit_is_fetched_once_or_excluded_once(
            specs in proptest::collection::vec(seg_spec(), 1..5),
            group_blocks in prop_oneof![Just(1usize), Just(2), Just(3), Just(4), Just(6)],
            stripe in any::<bool>(),
            order_ascending in any::<bool>(),
            bound_ascending in any::<bool>(),
            reversed in any::<bool>(),
            n in 1usize..6,
            k in 1usize..12,
            slack in proptest::collection::vec(proptest::option::weighted(0.85, 0i64..4), 1..8),
        ) {
            let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
            let dirs = dirs_grouped(group_blocks);
            let refs: Vec<SegmentRef> = specs
                .iter()
                .enumerate()
                .map(|(s, spec)| {
                    let (min, max) = spec.span();
                    SegmentRef {
                        min_event_ts_ns: min,
                        max_event_ts_ns: max,
                        ..seg_ref(&format!("seg{s}"))
                    }
                })
                .collect();
            let segs: Vec<Option<PlannedUnit>> = specs
                .iter()
                .map(|spec| {
                    spec.survivors.clone().map(|indices| {
                        let mut planned = PlannedBlocks::new(
                            indices,
                            Arc::clone(&dirs),
                            budget.reserve(0).expect("reserve"),
                        );
                        rebound(&mut planned, |b| spec.blocks.get(b).and_then(|block| block.entry()));
                        PlannedUnit {
                            planned: Some(planned),
                            stats: ScanStats::default(),
                            footer: None,
                        }
                    })
                })
                .collect();
            let unplanned = specs.iter().map(|spec| spec.survivors.is_none()).collect();
            let direction = if order_ascending {
                TopKDirection::Ascending
            } else {
                TopKDirection::Descending
            };
            let counts = PlanCounts::assemble(
                segs,
                unplanned,
                0,
                KeyIndexPruning::default(),
                &refs,
                stripe,
                Some(direction),
            );
            let mut order: Vec<usize> = (0..specs.len()).collect();
            if reversed {
                order.reverse();
            }
            let queue = UnitQueue::new(counts.publish(&refs, &order, stripe, n));

            // (segment, blocks, excluded) per take.
            let mut decisions: Vec<(usize, Vec<usize>, bool)> = Vec::new();
            let mut fetched: Vec<i64> = Vec::new();
            while let Some(owned) = queue.take_next() {
                let spec = &specs[owned.ordinal];
                let blocks: Vec<usize> = if owned.unplanned {
                    (0..BLOCKS).collect()
                } else {
                    owned.indices.clone()
                };
                let pair = if owned.unplanned || !stripe {
                    Some(spec.span())
                } else {
                    blocks
                        .iter()
                        .map(|&b| spec.blocks[b])
                        .try_fold(None, |acc: Option<(i64, i64)>, block| {
                            (block.stored == Stored::Ordered).then(|| {
                                let (min, max) = acc.unwrap_or((block.lo, block.hi()));
                                Some((min.min(block.lo), max.max(block.hi())))
                            })
                        })
                        .flatten()
                };
                prop_assert_eq!(owned.pair, pair, "segment {} blocks {:?}", owned.ordinal, blocks);

                let bound = slack[decisions.len() % slack.len()].and_then(|slack| {
                    let mut best = fetched.clone();
                    best.sort_unstable();
                    if bound_ascending {
                        best.get(k - 1).map(|&t| TsBound::Ceiling(t + slack))
                    } else {
                        best.reverse();
                        best.get(k - 1).map(|&t| TsBound::Floor(t - slack))
                    }
                });
                let excluded = bound.is_some_and(|bound| owned.excluded_by(bound));
                let beyond = match (bound, pair) {
                    (Some(TsBound::Floor(t)), Some((min, max))) => min <= max && max < t,
                    (Some(TsBound::Ceiling(t)), Some((min, max))) => min <= max && min > t,
                    _ => false,
                };
                prop_assert_eq!(
                    excluded,
                    beyond,
                    "segment {} blocks {:?} pair {:?} under {:?}",
                    owned.ordinal,
                    blocks,
                    pair,
                    bound
                );
                if !excluded {
                    fetched.extend(spec.rows(&blocks));
                }
                decisions.push((owned.ordinal, blocks, excluded));
            }
            prop_assert!(queue.take_next().is_none());

            for (s, spec) in specs.iter().enumerate() {
                let mine: Vec<&Vec<usize>> =
                    decisions.iter().filter(|d| d.0 == s).map(|d| &d.1).collect();
                match &spec.survivors {
                    None => prop_assert_eq!(mine.len(), 1, "unplanned segment {}", s),
                    Some(survivors) => {
                        for b in 0..BLOCKS {
                            let holders = mine.iter().filter(|blocks| blocks.contains(&b)).count();
                            prop_assert_eq!(
                                holders,
                                usize::from(survivors.contains(&b)),
                                "segment {} block {}",
                                s,
                                b
                            );
                        }
                        prop_assert!(mine.iter().all(|blocks| !blocks.is_empty()));
                    }
                }
            }

            let mut all: Vec<i64> = decisions
                .iter()
                .flat_map(|d| specs[d.0].rows(&d.1))
                .collect();
            all.sort_unstable();
            if !bound_ascending {
                all.reverse();
            }
            match all.get(k - 1) {
                None => prop_assert!(
                    decisions.iter().all(|d| !d.2),
                    "fewer than {} rows, nothing is excluded",
                    k
                ),
                Some(&cut) => {
                    for (s, blocks, _) in decisions.iter().filter(|d| d.2) {
                        for row in specs[*s].rows(blocks) {
                            prop_assert!(
                                if bound_ascending { row > cut } else { row < cut },
                                "segment {} blocks {:?} is excluded and holds {}, the cut is {}",
                                s,
                                blocks,
                                row,
                                cut
                            );
                        }
                    }
                }
            }
        }

        /// Whatever the plan's shape, mode, partition count, publication
        /// direction (issue #3192) and the order partitions happen to take
        /// in: the takes, in the order they happen,
        /// are the published units in publication order; every unit is taken
        /// exactly once, by one partition; each partition's units keep
        /// publication order; every surviving row group lies whole inside
        /// exactly one taken unit; the queue is empty once every partition has
        /// found it so; every planned unit carries the directories; and once
        /// every taken unit has dropped, nothing stays reserved while the plan
        /// counts are alive.
        ///
        /// Fails against a queue that hands one unit to two takers (the take
        /// log is longer than the publication), against one that splits a row
        /// group (a group's blocks lie in two units), and against one that
        /// hands units out of publication order.
        #[test]
        fn every_surviving_row_group_is_consumed_exactly_once_by_one_partition(
            shapes in proptest::collection::vec(shape(), 0..7),
            mins in proptest::collection::vec(-4i64..16, 7),
            stripe in any::<bool>(),
            by_min_ts in any::<bool>(),
            reversed in any::<bool>(),
            n in 1usize..6,
            schedule in proptest::collection::vec(0usize..6, 0..48),
        ) {
            let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
            let (groups, expected) = model(&shapes, &mins, stripe, by_min_ts, reversed, n);
            let refs: Vec<SegmentRef> = (0..shapes.len())
                .map(|s| seg_ref_at(&format!("seg{s}"), mins[s]))
                .collect();
            let segs = shapes
                .iter()
                .zip(&groups)
                .map(|(shape, groups)| match shape {
                    Shape::Irrelevant | Shape::Unplanned => None,
                    Shape::NoSurvivor => Some(PlannedUnit {
                        planned: None,
                        stats: ScanStats::default(),
                        footer: None,
                    }),
                    Shape::Planned(blocks, keys) => planned_seg(
                        blocks.clone(),
                        Some(keys[..groups.len()].to_vec()),
                        &budget,
                        1,
                    ),
                })
                .collect();
            let unplanned = shapes.iter().map(|s| matches!(s, Shape::Unplanned)).collect();
            let counts = assemble(segs, unplanned, &refs, stripe, by_min_ts);

            let mut order = visit_order(&refs, by_min_ts);
            if reversed {
                order.reverse();
            }
            let queue = UnitQueue::new(counts.publish(&refs, &order, stripe, n));
            let (owned, log) = take_all(&queue, n, &schedule);
            let taken: Vec<Unit> = log.iter().map(|(_, u)| u.clone()).collect();
            prop_assert_eq!(&taken, &expected);

            let mut seen = vec![0usize; expected.len()];
            for (p, units) in owned.iter().enumerate() {
                let positions: Vec<usize> = units
                    .iter()
                    .map(|o| expected.iter().position(|e| *e == unit(o)).expect("published"))
                    .collect();
                prop_assert!(
                    positions.windows(2).all(|w| w[0] < w[1]),
                    "partition {} took {:?}",
                    p,
                    positions
                );
                for pos in positions {
                    seen[pos] += 1;
                }
                for o in units {
                    prop_assert_eq!(o.dirs.is_some(), !o.unplanned);
                }
            }
            prop_assert!(seen.iter().all(|&c| c == 1), "takes per unit {:?}", seen);

            for (s, segment_groups) in groups.iter().enumerate() {
                for group in segment_groups {
                    let holders: Vec<&OwnedSeg> = owned
                        .iter()
                        .flatten()
                        .filter(|o| o.ordinal == s && group.iter().any(|b| o.indices.contains(b)))
                        .collect();
                    prop_assert_eq!(holders.len(), 1, "segment {} group {:?}", s, group);
                    prop_assert!(group.iter().all(|b| holders[0].indices.contains(b)));
                }
            }
            prop_assert!(queue.take_next().is_none());
            drop(owned);
            prop_assert_eq!(budget.reserved(), 0);
            drop(counts);
        }

        /// Over an object of one-block row groups, so a segment's `G` is its
        /// survivor count (1 to 12), in either publication direction (issue
        /// #3192, which the global order ignores), with a read cache and no TopK, with a
        /// read cache and the global order, and without a read cache: with a
        /// read cache and no TopK `n` partitions open each segment at most
        /// `min(G, n)` times, without a read cache exactly once, and in the
        /// global order exactly as many times as [`main_global_deal`] deals
        /// it runs; every surviving row group is read by exactly one owner,
        /// each partition's units keep publication order, and every unit's
        /// indices ascend.
        ///
        /// Fails against one unit per row group (a segment of `G > n` groups
        /// opens `G` times), against runs cut to `floor(G / n)` (`n + 1` runs
        /// when `n` does not divide `G`), and, in the global mode, against
        /// cutting runs to `ceil(G / n)` groups (a segment whose groups the
        /// deal gives one partition in a row opens more than once).
        #[test]
        fn runs_open_each_segment_at_most_min_groups_partitions_times(
            survivors in proptest::collection::vec(
                proptest::collection::btree_set(0..BLOCKS, 1..=BLOCKS),
                1..4,
            ),
            keys in proptest::collection::vec(proptest::collection::vec(-4i64..16, BLOCKS), 3),
            mode in 0usize..3,
            reversed in any::<bool>(),
            n in 1usize..8,
            schedule in proptest::collection::vec(0usize..8, 0..48),
        ) {
            let (stripe, by_min_ts) = [(true, false), (true, true), (false, false)][mode];
            let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
            let dirs = dirs_grouped(1);
            let refs: Vec<SegmentRef> = (0..survivors.len())
                .map(|s| seg_ref(&format!("seg{s}")))
                .collect();
            let segs: Vec<Option<PlannedUnit>> = survivors
                .iter()
                .zip(&keys)
                .map(|(blocks, keys)| {
                    planned_seg_in(
                        dirs.clone(),
                        blocks.iter().copied().collect(),
                        Some(keys[..blocks.len()].to_vec()),
                        None,
                        &budget,
                        1,
                    )
                })
                .collect();
            let dealt = main_global_deal(&segs, &vec![false; survivors.len()], &refs, n);
            let counts = assemble(segs, vec![false; survivors.len()], &refs, stripe, by_min_ts);
            prop_assert_eq!(counts.global.is_some(), stripe && by_min_ts);

            let mut visit = visit_order(&refs, by_min_ts);
            if reversed {
                visit.reverse();
            }
            let units = counts.publish(&refs, &visit, stripe, n);
            let order: Vec<Unit> = units.iter().map(unit).collect();
            let queue = UnitQueue::new(units);
            let (owned, _) = take_all(&queue, n, &schedule);

            for (s, blocks) in survivors.iter().enumerate() {
                let opens = owned.iter().flatten().filter(|o| o.ordinal == s).count();
                if by_min_ts {
                    prop_assert_eq!(
                        opens,
                        dealt.iter().flatten().filter(|run| run.seg == s).count(),
                        "segment {} of {} groups by {} partitions",
                        s,
                        blocks.len(),
                        n
                    );
                } else {
                    let bound = if stripe { blocks.len().min(n) } else { 1 };
                    prop_assert!(
                        (1..=bound).contains(&opens),
                        "segment {} of {} groups opened {} times by {} partitions",
                        s,
                        blocks.len(),
                        opens,
                        n
                    );
                }
                for b in blocks {
                    let owners = owned
                        .iter()
                        .flatten()
                        .filter(|o| o.ordinal == s && o.indices.contains(b))
                        .count();
                    prop_assert_eq!(owners, 1, "segment {} block {}", s, b);
                }
            }
            let read: usize = owned.iter().flatten().map(|o| o.indices.len()).sum();
            prop_assert_eq!(read, survivors.iter().map(|b| b.len()).sum::<usize>());
            for (p, units) in owned.iter().enumerate() {
                let positions: Vec<usize> = units
                    .iter()
                    .map(|o| order.iter().position(|e| *e == unit(o)).expect("published"))
                    .collect();
                prop_assert!(
                    positions.windows(2).all(|w| w[0] < w[1]),
                    "partition {} took {:?}",
                    p,
                    positions
                );
                for o in units {
                    prop_assert!(o.indices.windows(2).all(|w| w[0] < w[1]));
                }
            }
            drop(owned);
            prop_assert_eq!(budget.reserved(), 0);
            drop(counts);
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod carried_directory_reservation_tests {
    //! ADR-2414 decision A1: the plan phase's carried directories are charged to
    //! the fetch memory budget a carried whole object is charged to, for the
    //! segments a partition will open and no others, until every partition
    //! owning one of the segment's row groups has finished it; and an open whose
    //! own pruning disagrees with the plan's survivor list fails closed.

    use super::*;
    use ravel_catalog::SegmentLevel;
    use ravel_logseg::footer::kind;
    use ravel_logseg::record::stream_attrs_bytes;
    use ravel_logseg::{ObjectIdentity, RlogConfig, RlogReader, RlogWriter};
    use ravel_object_store::memory::MemoryStore;
    use ravel_object_store::{ObjectStoreBackend, PutOptions};
    use ravel_query::BlockRangeFetcher;
    use ravel_types::logstream::log_stream_id;
    use uuid::Uuid;

    const TENANT: TenantHash = TenantHash([7u8; 16]);
    const BLOCKS: usize = 12;
    /// Spacing of the timestamps of the sparse object, wider than the query
    /// window below, so no block of it can hold a row in the window.
    const SPARSE_STEP: i64 = 10;

    /// One-record blocks with timestamps `ts_step * i`.
    fn object(seq: u64, ts_step: i64) -> Vec<u8> {
        object_from(seq, ts_step, 0)
    }

    /// One-record blocks with timestamps `base + ts_step * i`.
    fn object_from(seq: u64, ts_step: i64, base: i64) -> Vec<u8> {
        let cfg = RlogConfig {
            block_target_records: 1,
            group_target_blocks: 4,
            ..RlogConfig::default()
        };
        let identity = ObjectIdentity {
            tenant_hash: [7u8; 16],
            shard: 0,
            writer_id: [2u8; 16],
            writer_epoch: 1,
            writer_seq: seq,
        };
        let resource = vec![("service.name".to_string(), AttrValue::Str("svc".into()))];
        let mut writer = RlogWriter::new(cfg, identity);
        for i in 0..BLOCKS as i64 {
            let ts = base + ts_step * i;
            writer
                .push(ravel_logseg::LogRecord {
                    stream_id: log_stream_id(&resource, "scope", "1.0", &[]),
                    stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
                    ts_ns: ts,
                    observed_ts_ns: ts,
                    severity_num: 9,
                    severity_text: "INFO".into(),
                    body: format!("row {ts} {}", "payload ".repeat(32)),
                    trace_id: None,
                    span_id: None,
                    flags: 0,
                    attrs: Vec::new(),
                })
                .expect("push");
        }
        writer.finish().expect("finish")
    }

    /// `(stored, decoded)` bytes of the four directory sections of `obj`.
    fn directory_bytes(obj: &[u8]) -> (u64, u64) {
        let footer = ravel_logseg::footer::open(obj).expect("footer");
        [
            kind::STREAM_DIR,
            kind::FIELD_DIR,
            kind::SKIP_IDX,
            kind::PAGE_DIR,
        ]
        .iter()
        .map(|k| footer.section(*k).expect("section"))
        .fold((0, 0), |(stored, decoded), d| {
            (stored + d.len, decoded + d.uncomp_len)
        })
    }

    fn seg_ref(key: &str, obj: &[u8], ts_step: i64, seq: u64) -> SegmentRef {
        SegmentRef {
            data_object_key: key.to_string(),
            object_size: obj.len() as u64,
            min_event_ts_ns: 0,
            max_event_ts_ns: ts_step * (BLOCKS as i64 - 1),
            ingest_hour_bucket: 0,
            sample_count: BLOCKS as u64,
            series_count: 0,
            shard: 0,
            content_hash: [seq as u8; 32],
            writer_id: Uuid::from_u128(1),
            writer_epoch: 1,
            writer_seq: seq,
            created_unix_ns: 0,
            level: SegmentLevel::L0,
            segment_format_version: u32::from(ravel_logseg::footer::VERSION),
            declared_column_stats: Default::default(),
        }
    }

    /// ADR-3326, serve-if-fits amendment, decision 2: the verdict is "fits"
    /// exactly when the estimate is at most 0.95 of the cap and every segment
    /// is planned.
    #[test]
    fn the_deferred_verdict_fits_at_most_0_95_of_the_cap() {
        assert!(deferred_verdict(95, 100, false).serve);
        assert!(deferred_verdict(0, 0, false).serve);
        assert!(!deferred_verdict(96, 100, false).serve);
        assert!(!deferred_verdict(100, 100, false).serve);
        assert!(!deferred_verdict(0, 100, true).serve);
        assert!(deferred_verdict(u64::MAX / 20 * 19, u64::MAX / 20 * 20, false).serve);
        assert_eq!(deferred_verdict(96, 100, false).estimate_bytes, 96);
    }

    /// ADR-3326, serve-if-fits amendment: two sub-bound segments under a scan
    /// with a `Contains` arm. At a plan concurrency of 2 the scan holds as many
    /// sub-bound segments as partitions, so [`skips_sub_bound_plans`] leaves
    /// both unplanned and the scan is withheld, with an estimate of 0 since no
    /// segment's directories were read. At 3 both are planned, the estimate is
    /// the sum of each segment's [`SegmentDirectories::decoded_set_estimate`]
    /// over the blocks the plan publishes, and the scan is served. Both
    /// verdicts reach the statement's decoded-cache counters.
    #[tokio::test]
    async fn a_scan_that_skips_sub_bound_plans_is_withheld() {
        use ravel_logseg::decoded_cache::DecodedColumnCache;

        let store = Arc::new(MemoryStore::new());
        let objects = [object(1, 1), object(2, 1)];
        let mut segments = Vec::new();
        for (i, obj) in objects.iter().enumerate() {
            let key = format!("t/small{i}.rlog");
            store
                .put(&key, bytes::Bytes::from(obj.clone()), PutOptions::default())
                .await
                .expect("put");
            segments.push(seg_ref(&key, obj, 1, i as u64 + 1));
        }
        let cache = Arc::new(DecodedColumnCache::new(1 << 30, None));
        let ctx = || PartitionCtx {
            fetcher: LogSegmentFetcher::new(store.clone()).with_decoded_cache(Arc::clone(&cache)),
            tenant_hash: TENANT,
            query: LogQuery::new(0, 100).with_content(Predicate::Contains {
                key: "k".into(),
                needle: "row".into(),
                negated: false,
            }),
            columns: ColumnSelection::all(),
            projected_fraction: 1.0,
            phase_accounting: PhaseAccounting::new(),
            budget: ScanBudget::unlimited(&PhaseAccounting::new()),
            serve_deferred: Default::default(),
            key_index_route: None,
            wanted: None,
        };
        assert!(
            segments.iter().all(|seg| !ctx().fetcher.plans_segment(seg)),
            "both segments are sub-bound"
        );

        let skipping = ctx();
        let counts = compute_plan_counts(
            &skipping,
            &RoutesCell::new(),
            &segments,
            2,
            true,
            None,
            None,
        )
        .await
        .expect("plan counts");
        assert!(counts.is_unplanned(0) && counts.is_unplanned(1));
        assert_eq!(
            counts.deferred_verdict(),
            Some(DeferredVerdict {
                estimate_bytes: 0,
                serve: false
            })
        );
        assert!(!counts.serves_deferred());
        let s = skipping.phase_accounting.decoded_cache().snapshot();
        assert_eq!(
            (s.deferred_set_estimate_bytes, s.deferred_served),
            (Some(0), false)
        );

        let planning = ctx();
        let counts = compute_plan_counts(
            &planning,
            &RoutesCell::new(),
            &segments,
            3,
            true,
            None,
            None,
        )
        .await
        .expect("plan counts");
        let mut expected = 0u64;
        for (i, obj) in objects.iter().enumerate() {
            assert!(!counts.is_unplanned(i));
            let published: Vec<usize> = counts
                .planned(i)
                .expect("planned with survivors")
                .groups
                .iter()
                .flatten()
                .copied()
                .collect();
            assert_eq!(published.len(), BLOCKS);
            let dirs = RlogReader::new(obj, &RlogConfig::default())
                .expect("reader")
                .directories();
            expected += dirs
                .decoded_set_estimate(&ColumnSelection::all(), &published)
                .expect("estimate");
        }
        assert!(expected > 0);
        assert_eq!(
            counts.deferred_verdict(),
            Some(DeferredVerdict {
                estimate_bytes: expected,
                serve: true
            })
        );
        let s = planning.phase_accounting.decoded_cache().snapshot();
        assert_eq!(
            (s.deferred_set_estimate_bytes, s.deferred_served),
            (Some(expected), true)
        );
    }

    /// ADR-2677, limited-scan amendment, and ADR-3326: the scan of
    /// `a_scan_that_skips_sub_bound_plans_is_withheld` at a plan concurrency
    /// of 3, over two sub-bound segments of 12 rows each. A limit of 23, one
    /// below their rows, leaves both unplanned and withholds the scan from the
    /// decoded cache; a limit of 24 plans both and serves it, as no limit
    /// does. With the first segment's count at 0 the sum is 12, so 11 skips
    /// and 12 plans.
    ///
    /// FLIP: `deferred_verdict` keyed on the partition count instead of the
    /// skip serves the scan at 23; `n <= rows` skips the plans at 24.
    #[tokio::test]
    async fn a_limited_scan_that_skips_sub_bound_plans_is_withheld() {
        use ravel_logseg::decoded_cache::DecodedColumnCache;

        let store = Arc::new(MemoryStore::new());
        let mut segments = Vec::new();
        for seq in [41u64, 42] {
            let obj = object(seq, 1);
            let key = format!("t/limited{seq}.rlog");
            store
                .put(&key, bytes::Bytes::from(obj.clone()), PutOptions::default())
                .await
                .expect("put");
            segments.push(seg_ref(&key, &obj, 1, seq));
        }
        assert_eq!(segments.iter().map(|s| s.sample_count).sum::<u64>(), 24);
        let mut uncounted = segments.clone();
        uncounted[0].sample_count = 0;
        let cache = Arc::new(DecodedColumnCache::new(1 << 30, None));
        for (segments, limit, needed) in [
            (&segments, Some(23), 1),
            (&segments, Some(24), 3),
            (&segments, None, 3),
            (&uncounted, Some(11), 1),
            (&uncounted, Some(12), 3),
        ] {
            let ctx = PartitionCtx {
                fetcher: LogSegmentFetcher::new(store.clone())
                    .with_decoded_cache(Arc::clone(&cache)),
                tenant_hash: TENANT,
                query: LogQuery::new(0, 100).with_content(Predicate::Contains {
                    key: "k".into(),
                    needle: "row".into(),
                    negated: false,
                }),
                columns: ColumnSelection::all(),
                projected_fraction: 1.0,
                phase_accounting: PhaseAccounting::new(),
                budget: ScanBudget::unlimited(&PhaseAccounting::new()),
                serve_deferred: Default::default(),
                key_index_route: None,
                wanted: None,
            };
            let counts =
                compute_plan_counts(&ctx, &RoutesCell::new(), segments, 3, true, None, limit)
                    .await
                    .expect("plan counts");
            let skipped = needed == 1;
            assert_eq!(
                counts.sub_bound,
                SubBoundPlans {
                    segments: 2,
                    needed,
                    skipped
                },
                "limit {limit:?}"
            );
            assert_eq!(
                [counts.is_unplanned(0), counts.is_unplanned(1)],
                [skipped; 2]
            );
            assert_eq!(counts.serves_deferred(), !skipped, "limit {limit:?}");
        }
    }

    /// ADR-5173 decision 1: two sub-bound segments at a plan concurrency of 3,
    /// fewer than partitions. On the threshold route (a confirmed `ts` TopK in
    /// either direction and a read cache) both are left unplanned and the
    /// plan pass issues no GET. With no TopK, or with a TopK and no read
    /// cache, the partition-count rule stands and both are planned. A scan on
    /// the route with no sub-bound segment plans every segment, and its
    /// serve-if-fits verdict is the one it has off the route.
    ///
    /// FLIP: keying the rule on `stripe_blocks` alone leaves both unplanned
    /// with no TopK; keying it on `topk` alone leaves both unplanned with no
    /// read cache; answering yes at a count of 0 withholds the last scan.
    #[tokio::test]
    async fn sub_bound_segments_are_unplanned_at_every_count_on_the_threshold_route() {
        use ravel_logseg::decoded_cache::DecodedColumnCache;

        let store = Arc::new(MemoryStore::new());
        let mut segments = Vec::new();
        for seq in [31u64, 32] {
            let obj = object(seq, 1);
            let key = format!("t/route{seq}.rlog");
            store
                .put(&key, bytes::Bytes::from(obj.clone()), PutOptions::default())
                .await
                .expect("put");
            segments.push(seg_ref(&key, &obj, 1, seq));
        }
        let cache = Arc::new(DecodedColumnCache::new(1 << 30, None));
        let ctx = |fetcher: LogSegmentFetcher| PartitionCtx {
            fetcher: fetcher.with_decoded_cache(Arc::clone(&cache)),
            tenant_hash: TENANT,
            query: LogQuery::new(0, 100).with_content(Predicate::Contains {
                key: "k".into(),
                needle: "row".into(),
                negated: false,
            }),
            columns: ColumnSelection::all(),
            projected_fraction: 1.0,
            phase_accounting: PhaseAccounting::new(),
            budget: ScanBudget::unlimited(&PhaseAccounting::new()),
            serve_deferred: Default::default(),
            key_index_route: None,
            wanted: None,
        };
        let sub_bound = || ctx(LogSegmentFetcher::new(store.clone()));
        assert!(
            segments
                .iter()
                .all(|seg| !sub_bound().fetcher.plans_segment(seg)),
            "both segments are sub-bound"
        );
        let plan_gets = |ctx: &PartitionCtx| {
            ctx.phase_accounting
                .snapshot()
                .phase(ravel_query::QueryPhase::Plan)
                .s3_requests(ravel_types::accounting::AccountedOp::Get)
        };

        for direction in [TopKDirection::Ascending, TopKDirection::Descending] {
            let on_route = sub_bound();
            let counts = compute_plan_counts(
                &on_route,
                &RoutesCell::new(),
                &segments,
                3,
                true,
                Some(direction),
                None,
            )
            .await
            .expect("plan counts");
            assert!(
                counts.is_unplanned(0) && counts.is_unplanned(1),
                "{direction:?}: unplanned on the route"
            );
            assert!(counts.segs[0].is_none() && counts.segs[1].is_none());
            assert_eq!((counts.full_reads, plan_gets(&on_route)), (0, 0));
            let units = counts.publish(&segments, &[0, 1], true, 3);
            assert_eq!(units.len(), 2, "{direction:?}: one unit per segment");
            for unit in &units {
                assert!(unit.unplanned);
                assert_eq!(unit.pair, Some(catalog_span(&unit.seg)));
            }
            assert!(!counts.serves_deferred(), "an unplanned scan is withheld");
        }

        // Off the route, by either condition, the count rule stands: 2 < 3.
        for (stripe_blocks, topk) in [
            (true, None),
            (false, Some(TopKDirection::Descending)),
            (false, Some(TopKDirection::Ascending)),
            (false, None),
        ] {
            let off_route = sub_bound();
            let counts = compute_plan_counts(
                &off_route,
                &RoutesCell::new(),
                &segments,
                3,
                stripe_blocks,
                topk,
                None,
            )
            .await
            .expect("plan counts");
            let case = format!("stripe_blocks {stripe_blocks}, topk {topk:?}");
            assert!(
                !counts.is_unplanned(0) && !counts.is_unplanned(1),
                "{case}: planned off the route"
            );
            assert_eq!(counts.full_reads, 2, "{case}: each read whole in the plan");
            assert!(counts.serves_deferred(), "{case}");
        }

        // On the route with no sub-bound segment the answer is no.
        let above = ctx(LogSegmentFetcher::new(store.clone())
            .with_block_range_threshold(1)
            .with_projection_break_even_bytes(Some(1)));
        assert!(segments.iter().all(|seg| above.fetcher.plans_segment(seg)));
        let counts = compute_plan_counts(
            &above,
            &RoutesCell::new(),
            &segments,
            3,
            true,
            Some(TopKDirection::Descending),
            None,
        )
        .await
        .expect("plan counts");
        assert!(!counts.is_unplanned(0) && !counts.is_unplanned(1));
        assert!(
            counts.serves_deferred(),
            "a scan that plans every segment is served"
        );
    }

    /// A [`RoutesCell`] already holding `routes` and no figures, so the plan
    /// pass reads them without routing.
    fn routed(routes: Vec<Option<SegmentRoute>>) -> RoutesCell {
        RoutesCell::new_with(Some(Ok(Arc::new(ScanRoutes {
            routes,
            figures: None,
        }))))
    }

    /// The whole-object block indices `counts` publishes for `seg`.
    fn published_blocks(counts: &PlanCounts, seg: usize) -> Vec<usize> {
        counts
            .planned(seg)
            .expect("planned with survivors")
            .groups
            .iter()
            .flatten()
            .copied()
            .collect()
    }

    /// One route of each kind over three segments. Segment 0 is `Pruned` and
    /// is not in the store, so any read of it fails the pass. Above the
    /// whole-object bound, segment 1's `Blocks([2, 5])` plans it restricted
    /// to those two blocks and segment 2, `Uncovered`, is planned whole. At or
    /// under the bound, with as many such segments as partitions, both are
    /// left unplanned for their owners to read whole.
    ///
    /// FLIP: treating `Pruned` as `Uncovered` reads segment 0 and the pass
    /// fails `NotFound`; treating `Blocks` as `Uncovered` publishes all 12 of
    /// segment 1's blocks; dropping the sub-bound `unplanned[idx] = true`
    /// leaves segment 1 neither planned nor unplanned.
    #[tokio::test]
    async fn each_route_kind_takes_its_plan_route() {
        let store = Arc::new(MemoryStore::new());
        let mut segments = vec![seg_ref("t/pruned.rlog", &object(10, 1), 1, 10)];
        for seq in [11u64, 12] {
            let obj = object(seq, 1);
            let key = format!("t/routed{seq}.rlog");
            store
                .put(&key, bytes::Bytes::from(obj.clone()), PutOptions::default())
                .await
                .expect("put");
            segments.push(seg_ref(&key, &obj, 1, seq));
        }
        let routes = || {
            vec![
                Some(SegmentRoute::Pruned),
                Some(SegmentRoute::Blocks(vec![2, 5])),
                Some(SegmentRoute::Uncovered),
            ]
        };
        let ctx = |fetcher: LogSegmentFetcher| PartitionCtx {
            fetcher,
            tenant_hash: TENANT,
            query: LogQuery::new(0, 100),
            columns: ColumnSelection::all(),
            projected_fraction: 1.0,
            phase_accounting: PhaseAccounting::new(),
            budget: ScanBudget::unlimited(&PhaseAccounting::new()),
            serve_deferred: Default::default(),
            key_index_route: None,
            wanted: None,
        };

        let above = ctx(LogSegmentFetcher::new(store.clone())
            .with_block_range_threshold(1)
            .with_projection_break_even_bytes(Some(1)));
        assert_eq!(above.fetcher.plan_whole_object_bound(), 1);
        let counts = compute_plan_counts(&above, &routed(routes()), &segments, 2, true, None, None)
            .await
            .expect("plan counts");
        assert!(counts.segs[0].is_none() && !counts.is_unplanned(0));
        assert_eq!(counts.key_index.segments_pruned, 1);
        assert_eq!(published_blocks(&counts, 1), [2, 5]);
        assert_eq!(
            published_blocks(&counts, 2),
            (0..BLOCKS).collect::<Vec<_>>()
        );
        assert!(!counts.is_unplanned(1) && !counts.is_unplanned(2));
        // Rows consumed: the KEY_IDX-pruned segment's 12 rows and the 10
        // blocks segment 1's route dropped count up front; the published
        // units stand for the other 14, so the two sum to the scan's input.
        assert_eq!(counts.unpublished_rows(&segments), 12 + 10);
        let unit_rows = |counts: &PlanCounts| -> u64 {
            counts
                .publish(&segments, &[0, 1, 2], true, 2)
                .iter()
                .map(|unit| unit.rows)
                .sum()
        };
        assert_eq!(unit_rows(&counts), 2 + 12);

        let sub_bound = ctx(LogSegmentFetcher::new(store.clone()));
        assert!(segments.iter().all(|s| !sub_bound.fetcher.plans_segment(s)));
        let counts = compute_plan_counts(
            &sub_bound,
            &routed(routes()),
            &segments,
            2,
            true,
            None,
            None,
        )
        .await
        .expect("plan counts");
        assert!(counts.segs[0].is_none() && !counts.is_unplanned(0));
        assert_eq!(counts.key_index.segments_pruned, 1);
        assert!(counts.is_unplanned(1) && counts.is_unplanned(2));
        assert!(counts.segs[1].is_none() && counts.segs[2].is_none());
        assert_eq!(counts.unpublished_rows(&segments), 12);
        assert_eq!(unit_rows(&counts), 12 + 12);
    }

    /// A plan pass that fails after routing, then succeeds on the retry a
    /// later partition's poll makes, routes once: the part's rejected leaf
    /// ref moves `ravel_query_key_index_parts_total{signal="logs",
    /// outcome="rejected"}` by exactly 1 for the statement, and both passes
    /// see the same figures. The first pass fails because segment 1 is not in
    /// the store yet.
    ///
    /// FLIP: routing on every plan pass (`routes_once` calling
    /// `route_segments` without the cell) moves the total by 2.
    #[tokio::test]
    async fn a_retried_plan_pass_routes_once() {
        use datafusion::execution::memory_pool::UnboundedMemoryPool;
        use ravel_catalog::{Catalog, CatalogConfig, SegmentPartOrigin, SnapshotPartHandle};
        use ravel_logseg::key_index::{KeyType, key8_i64};
        use ravel_proto::catalog::v1::SnapshotKeyIndexLeafRef;
        use ravel_query::key_index_route::{KeyIndexPartOutcome, key_index_parts_total};

        let store = Arc::new(MemoryStore::new());
        let objects = [object(21, 1), object(22, 1)];
        let mut segments = Vec::new();
        for (i, obj) in objects.iter().enumerate() {
            segments.push(seg_ref(&format!("t/retry{i}.rlog"), obj, 1, 21 + i as u64));
        }
        store
            .put(
                &segments[0].data_object_key,
                bytes::Bytes::from(objects[0].clone()),
                PutOptions::default(),
            )
            .await
            .expect("put");
        // One slice that does not tile the key space: the router rejects the
        // part's refs without a GET.
        let handle = SnapshotPartHandle {
            blake3: vec![9u8; 32],
            entry_count: 2,
            watermark_hour: 0,
            key_index: vec![SnapshotKeyIndexLeafRef {
                field: "user_id".to_string(),
                key8_lo: 1,
                key8_hi: 0,
                ..SnapshotKeyIndexLeafRef::default()
            }],
        };
        let origin = (0..2)
            .map(|ordinal| Some(SegmentPartOrigin { part: 0, ordinal }))
            .collect();
        let route = LogsKeyIndexRoute {
            catalog: Arc::new(
                Catalog::new(store.clone(), CatalogConfig::default()).expect("catalog"),
            ),
            parts: SnapshotParts::new(vec![handle], origin),
            max_probed_parts: None,
        };
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        let ctx = Arc::new(PartitionCtx {
            fetcher: LogSegmentFetcher::new(store.clone()),
            tenant_hash: TENANT,
            query: LogQuery::new(0, 100).with_key_equals(KeyEquals::new(
                "user_id",
                KeyType::I64,
                key8_i64(7),
            )),
            columns: ColumnSelection::all(),
            projected_fraction: 1.0,
            phase_accounting: PhaseAccounting::new(),
            budget: ScanBudget::unlimited(&PhaseAccounting::new()),
            serve_deferred: Default::default(),
            key_index_route: Some((Arc::new(route), pool)),
            wanted: None,
        });
        let (cell, routes) = (Arc::new(OnceCell::new()), Arc::new(RoutesCell::new()));
        let pass = || {
            plan_counts_future(
                Arc::clone(&cell),
                Arc::clone(&routes),
                Arc::clone(&ctx),
                Arc::new(segments.clone()),
                4,
                true,
                None,
                None,
                Time::new(),
                ExecutionPlanMetricsSet::new(),
            )
        };

        let before =
            key_index_parts_total(ravel_types::Signal::Logs, KeyIndexPartOutcome::Rejected);
        assert!(pass().await.is_err(), "segment 1 is missing");
        store
            .put(
                &segments[1].data_object_key,
                bytes::Bytes::from(objects[1].clone()),
                PutOptions::default(),
            )
            .await
            .expect("put");
        let counts = pass().await.expect("the retry plans");
        let moved = key_index_parts_total(ravel_types::Signal::Logs, KeyIndexPartOutcome::Rejected)
            - before;
        assert_eq!(moved, 1, "one routing pass for the statement");
        let figures = counts.route_figures.expect("routed").route;
        assert_eq!(figures.leaves_rejected, 1);
        assert_eq!(figures.parts_covered, 0);
        assert_eq!(published_blocks(&counts, 1).len(), BLOCKS);
    }

    /// Two segments with a surviving block and one that overlaps the query
    /// window but has none: the budget holds exactly the first two segments'
    /// decoded directory bytes while the plan counts live, and nothing once
    /// they drop.
    ///
    /// Fails against no reservation (`reserved` is 0), against reserving for
    /// every relevant segment (the zero-survivor segment's bytes are added),
    /// and against reserving the stored section lengths (the fixture's
    /// sections compress, so stored and decoded totals differ).
    #[tokio::test]
    async fn carried_directories_reserve_decoded_bytes_for_segments_with_survivors() {
        let store = Arc::new(MemoryStore::new());
        let dense = [object(1, 1), object(2, 1)];
        let sparse = object(3, SPARSE_STEP);
        let mut segments = Vec::new();
        for (i, obj) in dense.iter().enumerate() {
            let key = format!("t/dense{i}.rlog");
            store
                .put(&key, bytes::Bytes::from(obj.clone()), PutOptions::default())
                .await
                .expect("put");
            segments.push(seg_ref(&key, obj, 1, i as u64 + 1));
        }
        store
            .put(
                "t/sparse.rlog",
                bytes::Bytes::from(sparse.clone()),
                PutOptions::default(),
            )
            .await
            .expect("put");
        segments.push(seg_ref("t/sparse.rlog", &sparse, SPARSE_STEP, 3));

        let with_survivors: (u64, u64) = dense
            .iter()
            .map(|o| directory_bytes(o))
            .fold((0, 0), |a, d| (a.0 + d.0, a.1 + d.1));
        let sparse_decoded = directory_bytes(&sparse).1;
        assert_ne!(
            with_survivors.0, with_survivors.1,
            "the fixture's sections compress, so stored and decoded totals differ"
        );
        assert!(sparse_decoded > 0);

        // The window is inside every segment's catalog range and inside a gap
        // of the sparse object's timestamps: it keeps block 11 of each dense
        // object (ts 11) and no block of the sparse one.
        let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
        let fetcher = LogSegmentFetcher::new(store.clone())
            .with_memory_budget(Arc::clone(&budget))
            .with_block_range(
                BlockRangeFetcher::new(store)
                    .with_suffix_len(256)
                    .with_whole_object_threshold(0),
            )
            .with_block_range_threshold(0);
        let ctx = PartitionCtx {
            fetcher,
            tenant_hash: TENANT,
            query: LogQuery::new(11, 19),
            columns: ColumnSelection::all(),
            projected_fraction: 1.0,
            phase_accounting: PhaseAccounting::new(),
            budget: ScanBudget::unlimited(&PhaseAccounting::new()),
            serve_deferred: Default::default(),
            key_index_route: None,
            wanted: None,
        };
        assert_eq!(budget.reserved(), 0);
        let counts = compute_plan_counts(&ctx, &RoutesCell::new(), &segments, 4, true, None, None)
            .await
            .expect("plan counts");
        assert_eq!(
            counts.segs[0].as_ref().map(|s| s.planned.is_some()),
            Some(true)
        );
        assert_eq!(
            counts.segs[2].as_ref().map(|s| s.planned.is_some()),
            Some(false),
            "the zero-survivor segment carries no directories"
        );
        assert_eq!(
            budget.reserved(),
            with_survivors.1,
            "the decoded directory bytes of the segments with survivors, nothing for the other"
        );
        drop(counts);
        assert_eq!(budget.reserved(), 0, "released when the plan counts drop");

        // The refusal, on objects whose directories are much larger than what a
        // plan read buffers (a long repetitive attribute value decodes to far
        // more than its compressed section): a budget of exactly the two
        // segments' decoded directories admits their plan, and one byte less
        // refuses it with the typed fetch memory error a refused whole-object
        // reservation reports, on the reservation that completes the
        // directories. The reads run one at a time, so each reads with only the
        // earlier segments' directories held. On the fixture above a plan
        // read's buffers outweigh a segment's directories, so any limit that
        // refuses there refuses a read's buffer first, with the same error, and
        // a smaller limit here does the same: neither shows that the
        // directories are what trips.
        let store = Arc::new(MemoryStore::new());
        let objects = [overflow_object(1), overflow_object(2)];
        let mut segments = Vec::new();
        for (i, obj) in objects.iter().enumerate() {
            let key = format!("t/large{i}.rlog");
            store
                .put(&key, bytes::Bytes::from(obj.clone()), PutOptions::default())
                .await
                .expect("put");
            segments.push(seg_ref(&key, obj, 1, i as u64 + 1));
        }
        let per_segment: Vec<u64> = objects.iter().map(|o| directory_bytes(o).1).collect();
        let total: u64 = per_segment.iter().sum();
        let with_limit = |limit: u64| PartitionCtx {
            fetcher: LogSegmentFetcher::new(store.clone())
                .with_memory_budget(Arc::new(ravel_memory::MemoryBudget::new(limit)))
                .with_block_range(
                    BlockRangeFetcher::new(store.clone())
                        .with_suffix_len(256)
                        .with_whole_object_threshold(0),
                )
                .with_block_range_threshold(0),
            tenant_hash: TENANT,
            query: LogQuery::new(11, 19),
            columns: ColumnSelection::all(),
            projected_fraction: 1.0,
            phase_accounting: PhaseAccounting::new(),
            budget: ScanBudget::unlimited(&PhaseAccounting::new()),
            serve_deferred: Default::default(),
            key_index_route: None,
            wanted: None,
        };
        let exact = compute_plan_counts(
            &with_limit(total),
            &RoutesCell::new(),
            &segments,
            1,
            true,
            None,
            None,
        )
        .await;
        assert!(
            exact.is_ok(),
            "the directories fit a budget of exactly their size: {:?}",
            exact.as_ref().err()
        );
        drop(exact);
        let err = compute_plan_counts(
            &with_limit(total - 1),
            &RoutesCell::new(),
            &segments,
            1,
            true,
            None,
            None,
        )
        .await
        .err()
        .expect("a budget one byte short of the directories refuses");
        let typed = match &err {
            DataFusionError::External(e) => e.downcast_ref::<SqlError>(),
            _ => None,
        };
        let Some(SqlError::LogFetch(LogFetchError::FetchMemoryExhausted {
            requested,
            reserved,
            limit,
            ..
        })) = typed
        else {
            panic!("expected the typed fetch memory error, got: {err:?}");
        };
        assert_eq!(
            (*requested, *reserved, *limit),
            (per_segment[1], per_segment[0], total - 1),
            "the second segment's directories are refused with the first's held"
        );
    }

    /// A sub-bound segment the plan reads whole (fewer such segments than
    /// partitions, so it is planned) carries the whole object to every one of
    /// its three row-group units. The whole object and the directories stay
    /// reserved while any owner holds a unit of the segment, through owner A
    /// finishing one unit and taking another and finishing that too, and are
    /// released exactly when owner B, the last, finishes, with the plan counts
    /// still alive.
    ///
    /// Fails against a slot that hands the whole object to its first taker
    /// only (`take()` instead of `clone()`: units 1 and 2 carry none), against
    /// a slot that keeps its own handle (the reservation outlives every owner),
    /// and against releasing on the first owner's finish.
    #[tokio::test]
    async fn carried_whole_objects_are_released_when_every_owner_finishes_the_segment() {
        let store = Arc::new(MemoryStore::new());
        let obj = object(1, 1);
        store
            .put(
                "t/whole.rlog",
                bytes::Bytes::from(obj.clone()),
                PutOptions::default(),
            )
            .await
            .expect("put");
        let segments = vec![seg_ref("t/whole.rlog", &obj, 1, 1)];
        let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
        let ctx = PartitionCtx {
            fetcher: LogSegmentFetcher::new(store)
                .with_memory_budget(Arc::clone(&budget))
                .with_block_range_threshold(u64::MAX),
            tenant_hash: TENANT,
            query: LogQuery::new(1, 12),
            columns: ColumnSelection::all(),
            projected_fraction: 1.0,
            phase_accounting: PhaseAccounting::new(),
            budget: ScanBudget::unlimited(&PhaseAccounting::new()),
            serve_deferred: Default::default(),
            key_index_route: None,
            wanted: None,
        };
        let counts = compute_plan_counts(&ctx, &RoutesCell::new(), &segments, 2, true, None, None)
            .await
            .expect("plan counts");
        let planned = counts.planned(0).expect("planned");
        assert_eq!(
            planned
                .carried
                .lock()
                .whole_object
                .as_ref()
                .map(CarriedWholeObject::byte_len),
            Some(obj.len() as u64),
            "the plan read the object whole and carries it"
        );
        let held = budget.reserved();
        assert!(
            held >= directory_bytes(&obj).1 + obj.len() as u64,
            "the directories and the whole object are both reserved: {held}"
        );

        // Published for three partitions, so each of the three runs is one
        // row group and owner A can take a second run of the same segment.
        let queue = UnitQueue::new(counts.publish(&segments, &[0], true, 3));
        {
            let slot = planned.carried.lock();
            assert!(slot.whole_object.is_none() && slot.dirs.is_none());
        }
        let a0 = queue.take_next().expect("unit 0");
        let b1 = queue.take_next().expect("unit 1");
        let carries = |unit: &OwnedSeg| {
            assert_eq!(
                unit.whole_object.as_ref().map(CarriedWholeObject::byte_len),
                Some(obj.len() as u64),
                "unit {:?} carries the whole object",
                unit.indices
            );
            assert!(unit.dirs.is_some());
        };
        carries(&a0);
        carries(&b1);
        assert_eq!(budget.reserved(), held);
        drop(a0);
        assert_eq!(budget.reserved(), held, "owner B still holds unit 1");
        let a2 = queue.take_next().expect("unit 2");
        assert!(queue.take_next().is_none());
        carries(&a2);
        assert_eq!(budget.reserved(), held);
        drop(a2);
        assert_eq!(budget.reserved(), held, "owner B still holds unit 1");
        drop(b1);
        assert_eq!(
            budget.reserved(),
            0,
            "released when the last owner finishes, with the plan counts alive"
        );
        drop(counts);
    }

    /// A segment's rows through a scan whose plan counts are seeded with
    /// `plan_indices` as the survivor list, over a ts window that keeps blocks
    /// 6..12 of the object. Returns the rows' timestamps, or the stream's error.
    async fn scan_with_plan(plan_indices: Vec<usize>) -> Result<Vec<i64>, String> {
        use datafusion::arrow::array::Array;
        let store = Arc::new(MemoryStore::new());
        let obj = object(1, 1);
        store
            .put(
                "t/dense0.rlog",
                bytes::Bytes::from(obj.clone()),
                PutOptions::default(),
            )
            .await
            .expect("put");
        let seg = seg_ref("t/dense0.rlog", &obj, 1, 1);
        let dirs = Arc::new(
            RlogReader::decode_directories(&obj[..], &RlogConfig::default()).expect("directories"),
        );
        let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
        let schema = crate::logs_schema::logs_schema_with_declared(&[]);
        let exec = LogsScanExec::new(
            TENANT,
            LogSegmentFetcher::new(store),
            std::slice::from_ref(&seg),
            1,
            6,
            i64::MAX,
            Arc::new(Vec::new()),
            Arc::new(Vec::new()),
            Arc::new(Vec::new()),
            None,
            PhaseAccounting::new(),
            schema,
            Arc::new(Vec::new()),
        )
        .expect("scan");
        let counts = PlanCounts {
            segs: vec![Some(PlannedUnit {
                planned: Some(PlannedBlocks::new(
                    plan_indices,
                    dirs,
                    budget.reserve(0).expect("reserve"),
                )),
                stats: ScanStats::default(),
                footer: None,
            })],
            unplanned: vec![false],
            probed: vec![false],
            full_reads: 1,
            global: None,
            key_index: KeyIndexPruning::default(),
            route_figures: None,
            sub_bound: SubBoundPlans::default(),
            deferred: None,
        };
        assert!(exec.counts.set(Arc::new(counts)).is_ok());
        let mut stream = exec
            .execute(0, Arc::new(TaskContext::default()))
            .expect("execute");
        let mut ts = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch.map_err(|e| e.to_string())?;
            let col = batch
                .column(crate::logs_schema::LOG_COL_TS)
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .expect("ts type")
                .clone();
            ts.extend((0..col.len()).map(|i| col.value(i)));
        }
        Ok(ts)
    }

    /// A plan whose survivor list is the blocks this open's own pruning keeps
    /// reads them all; a plan listing a block the open pruned (or missing one it
    /// kept) is refused with the typed mismatch error instead of reading the
    /// intersection.
    ///
    /// Fails against an open that intersects the dealt blocks with its own
    /// survivors (it returns rows for the plan that lists blocks 0..12, here 6
    /// of them, with no error), and against an open that only compares the two
    /// lists' lengths (the plan below that lists 5..11 has the same length as
    /// the truth and must still be refused).
    #[tokio::test]
    async fn an_open_that_prunes_differently_from_the_plan_fails_closed() {
        assert_eq!(
            scan_with_plan((6..12).collect()).await,
            Ok((6..12).collect::<Vec<i64>>()),
            "a plan that matches the open reads every surviving block"
        );
        for wrong in [(0..12).collect::<Vec<usize>>(), (5..11).collect()] {
            let err = scan_with_plan(wrong.clone())
                .await
                .expect_err("a plan that differs from the open must refuse");
            assert!(
                err.contains("segment survivor mismatch"),
                "plan {wrong:?} refused with the typed error, got: {err}"
            );
        }
    }

    /// One stream whose resource attribute is this long, so each object's
    /// STREAM_DIR, and with it the carried directories, dwarfs the few page
    /// bytes an open holds for a timestamp projection.
    const RESOURCE_VALUE_LEN: usize = 64 * 1024;

    /// One-record blocks, `ts` 0..12, in groups of four, whose two attributes
    /// overflow a one-column dynamic budget: every block carries an `attrs_raw`
    /// page, so the columnar drain falls back to a row-path reopen.
    fn overflow_object(seq: u64) -> Vec<u8> {
        overflow_object_grouped(seq, 4)
    }

    /// [`overflow_object`] in row groups of `group_blocks` blocks.
    fn overflow_object_grouped(seq: u64, group_blocks: usize) -> Vec<u8> {
        let cfg = RlogConfig {
            block_target_records: 1,
            group_target_blocks: group_blocks,
            max_dynamic_columns: 1,
            ..RlogConfig::default()
        };
        let identity = ObjectIdentity {
            tenant_hash: [7u8; 16],
            shard: 0,
            writer_id: [2u8; 16],
            writer_epoch: 1,
            writer_seq: seq,
        };
        let resource = vec![(
            "service.name".to_string(),
            AttrValue::Str(format!("{seq}-{}", "r".repeat(RESOURCE_VALUE_LEN))),
        )];
        let mut writer = RlogWriter::new(cfg, identity);
        for ts in 0..BLOCKS as i64 {
            writer
                .push(ravel_logseg::LogRecord {
                    stream_id: log_stream_id(&resource, "scope", "1.0", &[]),
                    stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
                    ts_ns: ts,
                    observed_ts_ns: ts,
                    severity_num: 9,
                    severity_text: "INFO".into(),
                    body: format!("row {ts}"),
                    trace_id: None,
                    span_id: None,
                    flags: 0,
                    attrs: vec![
                        ("a".to_string(), AttrValue::Str(format!("a{ts}"))),
                        ("b".to_string(), AttrValue::Str(format!("b{ts}"))),
                    ],
                })
                .expect("push");
        }
        writer.finish().expect("finish")
    }

    fn rows(batches: &[RecordBatch]) -> usize {
        batches.iter().map(RecordBatch::num_rows).sum()
    }

    fn metric_total(exec: &LogsScanExec, name: &str) -> usize {
        exec.metrics()
            .expect("metrics")
            .iter()
            .filter(|m| m.value().name() == name)
            .map(|m| m.value().as_usize())
            .sum()
    }

    /// Three segments of three row groups, striped over two partitions, so
    /// each segment is two runs: groups 0 and 1, then group 2. A segment's
    /// directories stay reserved while any owner is still on one of its runs
    /// and are released once every owner has finished it, not when the
    /// statement ends.
    ///
    /// Partition 0 takes segment 0's first run and yields a batch; partition 1
    /// then takes segment 0's second run and yields a batch, and stays on it.
    /// Partition 0 drains every other unit: segments 1 and 2, which it alone
    /// owned, are released, and segment 0 is still reserved for partition 1,
    /// whose `attrs_raw` row-path reopens of it come after partition 0
    /// finished it. Once partition 1 drains, nothing is reserved while the exec
    /// is still alive.
    ///
    /// Fails against releasing on the first owner's finish (segment 0 is gone
    /// while partition 1 is still on it), against never releasing (segments
    /// 1 and 2 are still reserved once their only owner has finished them),
    /// and against one unit per row group (nine units, 18 reopens).
    #[tokio::test]
    async fn carried_directories_are_released_when_every_owner_finishes_the_segment() {
        use futures::StreamExt;

        let store = Arc::new(MemoryStore::new());
        let objects: Vec<Vec<u8>> = (1..=3).map(overflow_object).collect();
        let mut segments = Vec::new();
        for (i, obj) in objects.iter().enumerate() {
            let key = format!("t/held{i}.rlog");
            store
                .put(&key, bytes::Bytes::from(obj.clone()), PutOptions::default())
                .await
                .expect("put");
            segments.push(seg_ref(&key, obj, 1, i as u64 + 1));
        }
        let dirs: Vec<u64> = objects.iter().map(|o| directory_bytes(o).1).collect();
        let all: u64 = dirs.iter().sum();
        // What an open holds besides the directories (a timestamp projection's
        // pages and the tail sections) is far below this.
        let slack = dirs.iter().min().copied().unwrap_or(0) / 2;
        assert!(slack as usize > RESOURCE_VALUE_LEN / 4);

        let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
        let cache_bytes = 64u64 << 20;
        let cache: Arc<ravel_cache::Cache<ravel_query::CacheFetchError>> =
            Arc::new(ravel_cache::Cache::new(ravel_cache::CacheLimits::new(
                cache_bytes,
                4096,
                cache_bytes,
            )));
        let fetcher = LogSegmentFetcher::new(Arc::clone(&store) as Arc<dyn ObjectStoreBackend>)
            .with_memory_budget(Arc::clone(&budget))
            .with_cache(cache)
            .with_block_range(
                BlockRangeFetcher::new(Arc::clone(&store) as Arc<dyn ObjectStoreBackend>)
                    .with_suffix_len(256)
                    .with_whole_object_threshold(0),
            )
            .with_block_range_threshold(0);
        let schema = crate::logs_schema::logs_schema_with_declared(&[]);
        // The window starts after each segment's first block, so no segment is
        // contained in it and the striped route runs.
        let exec = LogsScanExec::new(
            TENANT,
            fetcher,
            &segments,
            2,
            1,
            BLOCKS as i64,
            Arc::new(Vec::new()),
            Arc::new(Vec::new()),
            Arc::new(Vec::new()),
            Some(&vec![crate::logs_schema::LOG_COL_TS]),
            PhaseAccounting::new(),
            schema,
            Arc::new(Vec::new()),
        )
        .expect("scan");
        let task_ctx = Arc::new(TaskContext::default());
        let mut first = exec.execute(0, Arc::clone(&task_ctx)).expect("execute");
        let mut second = exec.execute(1, task_ctx).expect("execute");

        let head = first
            .next()
            .await
            .expect("a batch")
            .expect("partition 0 batch");
        let mid = second
            .next()
            .await
            .expect("a batch")
            .expect("partition 1 batch");
        assert!(
            budget.reserved() >= all && budget.reserved() < all + slack,
            "both partitions are on segment 0 and nobody has finished a segment: {} of {all}",
            budget.reserved()
        );

        let drained: Vec<RecordBatch> =
            first.map(|b| b.expect("partition 0 batch")).collect().await;
        // Every unit but segment 0's second run (group 2, four blocks); every
        // segment's first run is short of block 0.
        assert_eq!(
            rows(std::slice::from_ref(&head)) + rows(&drained),
            3 * (BLOCKS - 1) - 4
        );
        assert!(
            budget.reserved() >= dirs[0] && budget.reserved() < dirs[0] + slack,
            "partition 1 is still on segment 0, so only segment 0 stays reserved: {} of {}",
            budget.reserved(),
            dirs[0]
        );

        let rest: Vec<RecordBatch> = second
            .map(|b| b.expect("partition 1 batch"))
            .collect()
            .await;
        assert_eq!(rows(std::slice::from_ref(&mid)) + rows(&rest), 4);
        // The read cache keeps what it admitted, with that read's reservation,
        // until it drops with the exec.
        assert!(
            budget.reserved() < slack,
            "every segment's directories released while the exec is alive: {}",
            budget.reserved()
        );
        // Every block overflows, so each unit's open falls back twice in a row
        // and commits the rest of its blocks to the row path: two reopens per
        // unit, and three segments of two runs each.
        assert_eq!(
            metric_total(&exec, "reopens"),
            12,
            "two `attrs_raw` reopens per unit, six units"
        );
        drop(exec);
        assert_eq!(budget.reserved(), 0);
    }

    /// The same release in the global order (issue #2694): a confirmed
    /// ascending `ts` TopK whose filter never publishes, so the scan publishes
    /// row groups in [`global_order`] and skips nothing. Three identical
    /// segments whose groups key 1, 4 and 8 sort every segment's group 0,
    /// then every group 1, then every group 2; dealt over two partitions no
    /// partition is dealt two groups of one segment in a row, so the queue
    /// publishes the nine row groups as nine units in that order. The read
    /// cache admits nothing (no entry fits in one byte).
    ///
    /// Partition 0 takes segment 0's group 0 and partition 1 segment 1's;
    /// partition 0 drains the other seven units. Every slot handed its
    /// handles out at publication, so only segment 1, which partition 1 is
    /// still on, stays reserved; once partition 1 drains too, exactly segment
    /// 1's directories are released while the exec is still alive.
    ///
    /// Fails against an owner count above the number of published units (a
    /// segment stays reserved after both partitions drain), against
    /// publishing in visit order (partition 1 would be on segment 0's group
    /// 1), and against cutting each segment into `ceil(3 / 2)`-group runs (six
    /// units: 12 reopens and 51 block decodes).
    #[tokio::test]
    async fn carried_directories_are_released_in_the_global_order() {
        use futures::StreamExt;

        let store = Arc::new(MemoryStore::new());
        let objects: Vec<Vec<u8>> = (1..=3).map(overflow_object).collect();
        let mut segments = Vec::new();
        for (i, obj) in objects.iter().enumerate() {
            let key = format!("t/global{i}.rlog");
            store
                .put(&key, bytes::Bytes::from(obj.clone()), PutOptions::default())
                .await
                .expect("put");
            segments.push(seg_ref(&key, obj, 1, i as u64 + 1));
        }
        let dirs: Vec<u64> = objects.iter().map(|o| directory_bytes(o).1).collect();
        // What an open holds besides the directories is far below this.
        let slack = dirs.iter().min().copied().unwrap_or(0) / 2;
        assert!(slack as usize > RESOURCE_VALUE_LEN / 4);

        let budget = Arc::new(ravel_memory::MemoryBudget::unlimited());
        let cache: Arc<ravel_cache::Cache<ravel_query::CacheFetchError>> = Arc::new(
            ravel_cache::Cache::new(ravel_cache::CacheLimits::new(64 << 20, 4096, 1)),
        );
        let fetcher = LogSegmentFetcher::new(Arc::clone(&store) as Arc<dyn ObjectStoreBackend>)
            .with_memory_budget(Arc::clone(&budget))
            .with_cache(cache)
            .with_block_range(
                BlockRangeFetcher::new(Arc::clone(&store) as Arc<dyn ObjectStoreBackend>)
                    .with_suffix_len(256)
                    .with_whole_object_threshold(0),
            )
            .with_block_range_threshold(0);
        let schema = crate::logs_schema::logs_schema_with_declared(&[]);
        let ts: Arc<dyn PhysicalExpr> = Arc::new(Column::new("ts", crate::logs_schema::LOG_COL_TS));
        let filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![ts],
            datafusion::physical_expr::expressions::lit(true),
        ));
        // The window starts after each segment's first block, so no segment is
        // contained in it and the striped route runs.
        let exec = LogsScanExec::new(
            TENANT,
            fetcher,
            &segments,
            2,
            1,
            BLOCKS as i64,
            Arc::new(Vec::new()),
            Arc::new(Vec::new()),
            Arc::new(Vec::new()),
            Some(&vec![crate::logs_schema::LOG_COL_TS]),
            PhaseAccounting::new(),
            schema,
            Arc::new(Vec::new()),
        )
        .expect("scan")
        .with_topk(Some(TopKThreshold {
            filter,
            confirmed: Some(TopKDirection::Ascending),
        }));
        let task_ctx = Arc::new(TaskContext::default());
        let mut first = exec.execute(0, Arc::clone(&task_ctx)).expect("execute");
        let mut second = exec.execute(1, task_ctx).expect("execute");

        let head = first
            .next()
            .await
            .expect("a batch")
            .expect("partition 0 batch");
        let mid = second
            .next()
            .await
            .expect("a batch")
            .expect("partition 1 batch");
        let counts = exec.counts.get().expect("planned");
        let groups = |pos: usize| (0..3).map(move |seg| (seg, UnitBlocks::Groups(vec![pos])));
        assert_eq!(
            counts.units(&[], true, 2),
            (0..3).flat_map(groups).collect::<Vec<_>>(),
            "every segment's group 0, then every group 1, then every group 2"
        );
        let slots: Vec<(bool, bool, usize)> = counts
            .segs
            .iter()
            .flatten()
            .filter_map(|s| s.planned.as_ref())
            .map(|p| {
                let state = p.carried.lock();
                (
                    state.dirs.is_some(),
                    state.whole_object.is_some(),
                    state.takers_left,
                )
            })
            .collect();
        assert_eq!(
            slots,
            vec![(false, false, 0); 3],
            "publication handed every handle out"
        );

        let drained: Vec<RecordBatch> =
            first.map(|b| b.expect("partition 0 batch")).collect().await;
        // Every unit but segment 1's group 0, blocks 1..4.
        assert_eq!(
            rows(std::slice::from_ref(&head)) + rows(&drained),
            3 * (BLOCKS - 1) - 3
        );
        let after_first = budget.reserved();
        assert!(
            after_first >= dirs[1] && after_first < dirs[1] + slack,
            "only segment 1 stays reserved: {after_first} of {}",
            dirs[1]
        );

        let rest: Vec<RecordBatch> = second
            .map(|b| b.expect("partition 1 batch"))
            .collect()
            .await;
        assert_eq!(rows(std::slice::from_ref(&mid)) + rows(&rest), 3);
        assert!(
            budget.reserved() < slack,
            "segment 1's directories released while the exec is alive: {}",
            budget.reserved()
        );
        // Every block overflows, so each unit's open goes columnar on its
        // first block, falls back (reopen, row-path block), goes columnar on
        // its second block, falls back again (reopen, skipping the first block
        // and row-pathing the second) and then commits the rest to the row
        // path: two reopens and three decodes on top of its blocks' own, for
        // every unit, each of which here has at least two blocks. Each segment
        // is three units and decodes its 11 surviving blocks once each, so
        // reopens are 3 * 3 * 2 = 18 and decodes 3 * (11 + 3 * 3) = 60.
        assert_eq!(metric_total(&exec, "reopens"), 18);
        assert_eq!(metric_total(&exec, "blocks_scanned"), 60);
        drop(exec);
        assert_eq!(budget.reserved(), 0);
    }

    /// A cache-wired scan of `segments` with one partition under a confirmed
    /// ascending `ts` TopK whose filter never publishes, over the window
    /// `[ts_min, ts_max]`, run to the end: the exec and the rows it read.
    async fn sole_partition_topk_scan(
        store: &Arc<MemoryStore>,
        segments: &[SegmentRef],
        ts_min: i64,
        ts_max: i64,
    ) -> (LogsScanExec, usize) {
        use futures::StreamExt;

        let cache: Arc<ravel_cache::Cache<ravel_query::CacheFetchError>> = Arc::new(
            ravel_cache::Cache::new(ravel_cache::CacheLimits::new(64 << 20, 4096, 1)),
        );
        let fetcher = LogSegmentFetcher::new(Arc::clone(store) as Arc<dyn ObjectStoreBackend>)
            .with_cache(cache)
            .with_block_range(
                BlockRangeFetcher::new(Arc::clone(store) as Arc<dyn ObjectStoreBackend>)
                    .with_suffix_len(256)
                    .with_whole_object_threshold(0),
            )
            .with_block_range_threshold(0);
        let schema = crate::logs_schema::logs_schema_with_declared(&[]);
        let ts: Arc<dyn PhysicalExpr> = Arc::new(Column::new("ts", crate::logs_schema::LOG_COL_TS));
        let filter = Arc::new(DynamicFilterPhysicalExpr::new(
            vec![ts],
            datafusion::physical_expr::expressions::lit(true),
        ));
        let exec = LogsScanExec::new(
            TENANT,
            fetcher,
            segments,
            1,
            ts_min,
            ts_max,
            Arc::new(Vec::new()),
            Arc::new(Vec::new()),
            Arc::new(Vec::new()),
            Some(&vec![crate::logs_schema::LOG_COL_TS]),
            PhaseAccounting::new(),
            schema,
            Arc::new(Vec::new()),
        )
        .expect("scan")
        .with_topk(Some(TopKThreshold {
            filter,
            confirmed: Some(TopKDirection::Ascending),
        }));
        let batches: Vec<RecordBatch> = exec
            .execute(0, Arc::new(TaskContext::default()))
            .expect("execute")
            .map(|b| b.expect("batch"))
            .collect()
            .await;
        let read = rows(&batches);
        (exec, read)
    }

    /// Puts `obj` under `key` and returns its reference, its timestamps
    /// starting at `base`.
    async fn put_segment(
        store: &Arc<MemoryStore>,
        key: &str,
        obj: &[u8],
        seq: u64,
        base: i64,
    ) -> SegmentRef {
        store
            .put(key, bytes::Bytes::from(obj.to_vec()), PutOptions::default())
            .await
            .expect("put");
        let seg = seg_ref(key, obj, 1, seq);
        SegmentRef {
            min_event_ts_ns: base + seg.min_event_ts_ns,
            max_event_ts_ns: base + seg.max_event_ts_ns,
            ..seg
        }
    }

    /// A cache-wired scan with one partition under a confirmed ascending `ts`
    /// TopK builds the global order, as the per-partition deal did at one
    /// partition: two identical segments of three row groups keyed 0, 4 and
    /// 8 alternate in it, so its sole partition opens each segment once per
    /// row group and reads every surviving block.
    ///
    /// Fails against building no global order for one partition (the plan
    /// carries none, and each segment is one unit opened once).
    #[tokio::test]
    async fn topk_with_one_partition_follows_the_global_deal() {
        let store = Arc::new(MemoryStore::new());
        let mut segments = Vec::new();
        for seq in 1..=2u64 {
            let key = format!("t/sole{seq}.rlog");
            segments.push(put_segment(&store, &key, &object(seq, 1), seq, 0).await);
        }
        // The window starts after each segment's first block, so no segment is
        // contained in it and the planned route runs.
        let (exec, read) = sole_partition_topk_scan(&store, &segments, 1, BLOCKS as i64).await;
        assert_eq!(read, 2 * (BLOCKS - 1));
        let counts = exec.counts.get().expect("planned");
        assert!(counts.planned(0).is_some() && counts.planned(1).is_some());
        assert!(
            counts.global.is_some(),
            "one partition builds the global order"
        );
        assert_eq!(
            counts.units(&[], true, 1),
            (0..3)
                .flat_map(|pos| (0..2).map(move |seg| (seg, UnitBlocks::Groups(vec![pos]))))
                .collect::<Vec<_>>(),
            "the segments' row groups alternate"
        );
        assert_eq!(
            metric_total(&exec, "segments_opened"),
            6,
            "each segment opened once per row group"
        );
    }

    /// A unit whose only decode is the row-path fallback block counts as
    /// decoded (ADR-5173 decision 6). Two identical segments of one-block row
    /// groups whose every block carries an `attrs_raw` page, one partition
    /// under a confirmed ascending `ts` TopK whose filter never publishes:
    /// the segments' row groups alternate in the global order, so each of
    /// the 22 surviving blocks is a unit of its own. Its columnar attempt
    /// falls back, the reopened scan takes the block on the row path
    /// (`LogScanState::RowFallbackBlock`) and the unit ends there, so no
    /// unit has a block decoded on the columnar path or by the `Rows` state.
    ///
    /// Fails against counting a unit as decoded on the columnar and `Rows`
    /// states only (22 units fetched, none decoded).
    #[tokio::test]
    async fn a_unit_decoded_only_by_the_row_fallback_block_counts_as_decoded() {
        let store = Arc::new(MemoryStore::new());
        let mut segments = Vec::new();
        for seq in 1..=2u64 {
            let key = format!("t/fallback{seq}.rlog");
            let obj = overflow_object_grouped(seq, 1);
            segments.push(put_segment(&store, &key, &obj, seq, 0).await);
        }
        // The window starts after each segment's first block, so no segment is
        // contained in it and the planned route runs.
        let (exec, read) = sole_partition_topk_scan(&store, &segments, 1, BLOCKS as i64).await;
        let units = 2 * (BLOCKS - 1);
        assert_eq!(read, units);
        let counts = exec.counts.get().expect("planned");
        assert_eq!(
            counts.units(&[], true, 1),
            (1..BLOCKS)
                .flat_map(|block| {
                    (0..2).map(move |seg| (seg, UnitBlocks::Groups(vec![block - 1])))
                })
                .collect::<Vec<_>>(),
            "every surviving block is a unit of its own"
        );
        assert_eq!(metric_total(&exec, "segments_opened"), units);
        assert_eq!(
            metric_total(&exec, "reopens"),
            units,
            "every unit's one block fell back to the row path"
        );
        assert_eq!(
            (
                metric_total(&exec, "threshold_units_fetched"),
                metric_total(&exec, "threshold_units_decoded"),
            ),
            (units, units),
            "each unit is fetched once and its fallback block counts it as decoded"
        );
    }

    /// One partition, a read cache and a confirmed ascending `ts` TopK over
    /// two time-disjoint segments, the later one first in the snapshot: the
    /// global order holds each segment's row groups consecutively, so each
    /// segment is one unit, opened once, the earlier segment first.
    ///
    /// Fails against building no global order for one partition (the plan
    /// carries none) and against one unit per row group (six opens).
    #[tokio::test]
    async fn topk_one_partition_time_disjoint_segments_open_once() {
        let store = Arc::new(MemoryStore::new());
        let segments = vec![
            put_segment(&store, "t/late.rlog", &object_from(1, 1, 100), 1, 100).await,
            put_segment(&store, "t/early.rlog", &object(2, 1), 2, 0).await,
        ];
        // The window excludes the early segment's first block and the late
        // segment's last, so neither is contained in it and the planned route
        // runs.
        let (exec, read) = sole_partition_topk_scan(&store, &segments, 1, 110).await;
        assert_eq!(read, 2 * (BLOCKS - 1));
        let counts = exec.counts.get().expect("planned");
        assert!(counts.planned(0).is_some() && counts.planned(1).is_some());
        assert!(
            counts.global.is_some(),
            "one partition builds the global order"
        );
        assert_eq!(
            counts.units(&[], true, 1),
            vec![
                (1, UnitBlocks::Groups(vec![0, 1, 2])),
                (0, UnitBlocks::Groups(vec![0, 1, 2])),
            ],
            "each segment one unit, the earlier first"
        );
        assert_eq!(
            metric_total(&exec, "segments_opened"),
            2,
            "each segment opened once"
        );
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod give_way_tests {
    //! The order kept sections carries give way to a refused directories
    //! reservation in `compute_plan_counts`: latest kept first, and only as
    //! many as the directories need.

    use super::*;
    use ravel_memory::{MemoryBudget, Reservation};

    /// Three segments keep their tails, in the order 1, 3, 0, under a budget
    /// of 1000 bytes: 300, 200 and 250 bytes, leaving 250 free. A 400-byte
    /// directories reservation fits after any one release, so exactly one
    /// gives way, and it is segment 0, the latest kept. Segments 1 and 3 keep
    /// theirs, the carried bytes drop by 250, the budget holds the two kept
    /// tails and the directories, and later segments keep no tail.
    ///
    /// Fails against an earliest-first release (segment 1 gives way and
    /// segment 0 keeps its tail) and against releasing every kept tail
    /// (segments 1 and 3 lose theirs too).
    #[test]
    fn a_refused_directories_reservation_releases_the_latest_kept_tail_alone() {
        let budget = Arc::new(MemoryBudget::new(1000));
        let mut sections: Vec<Option<Reservation>> =
            std::iter::repeat_with(|| None).take(4).collect();
        let mut kept = Vec::new();
        let mut carried_bytes = 0u64;
        for (idx, len) in [(1usize, 300u64), (3, 200), (0, 250)] {
            sections[idx] = Some(budget.reserve(len).expect("a tail fits"));
            kept.push(idx);
            carried_bytes += len;
        }
        let mut closed = false;

        let mut asks = 0;
        let dirs = reserve_giving_way(
            &mut kept,
            &mut sections,
            &mut carried_bytes,
            &mut closed,
            Reservation::size,
            || {
                asks += 1;
                budget.reserve(400)
            },
        )
        .expect("the directories fit after one release");

        assert_eq!(dirs.size(), 400);
        assert_eq!(asks, 2, "refused once, then fits");
        assert!(
            sections[0].is_none(),
            "segment 0, the latest kept, gave way"
        );
        assert_eq!(
            [1, 3].map(|i| sections[i].as_ref().map(Reservation::size)),
            [Some(300), Some(200)],
            "segments 1 and 3 keep their tails"
        );
        assert_eq!(kept, vec![1, 3]);
        assert_eq!(carried_bytes, 500);
        assert!(closed, "no later segment keeps a tail");
        assert_eq!(budget.reserved(), 900);
    }

    /// A refusal with no kept tail left is the statement's: every kept tail
    /// is released first, and the refusal is returned.
    #[test]
    fn a_refusal_with_no_kept_tail_left_is_returned() {
        let budget = Arc::new(MemoryBudget::new(1000));
        let mut sections: Vec<Option<Reservation>> =
            vec![Some(budget.reserve(300).expect("a tail fits"))];
        let mut kept = vec![0];
        let mut carried_bytes = 300u64;
        let mut closed = false;
        let refused = reserve_giving_way(
            &mut kept,
            &mut sections,
            &mut carried_bytes,
            &mut closed,
            Reservation::size,
            || budget.reserve(1001),
        );
        assert!(refused.is_err());
        assert!(kept.is_empty() && sections[0].is_none());
        assert_eq!((carried_bytes, budget.reserved()), (0, 0));
        assert!(closed);
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod full_drain_units_tests {
    //! Issue #5335: [`full_drain_units`] publishes every ts-relevant segment
    //! once, largest `object_size` first, ties by snapshot index, and the
    //! shared [`UnitQueue`] hands them out in that order.

    use super::*;
    use proptest::prelude::*;
    use ravel_catalog::SegmentLevel;
    use uuid::Uuid;

    pub(super) fn seg(i: usize, object_size: u64, min: i64, max: i64) -> SegmentRef {
        SegmentRef {
            data_object_key: format!("t/drain{i}.rlog"),
            object_size,
            min_event_ts_ns: min,
            max_event_ts_ns: max,
            ingest_hour_bucket: 0,
            sample_count: 1,
            series_count: 0,
            shard: 0,
            content_hash: [i as u8; 32],
            writer_id: Uuid::from_u128(1),
            writer_epoch: 1,
            writer_seq: i as u64 + 1,
            created_unix_ns: 0,
            level: SegmentLevel::L0,
            segment_format_version: 0,
            declared_column_stats: Default::default(),
        }
    }

    pub(super) fn ordinals(units: &VecDeque<OwnedSeg>) -> Vec<usize> {
        units.iter().map(|unit| unit.ordinal).collect()
    }

    /// The queue hands units out in publication order: descending size, the
    /// two equal sizes in snapshot order, the irrelevant segment never.
    ///
    /// Fails against publishing in snapshot order (`[0, 1, 2, 3, 4]`) and
    /// against breaking ties by descending index (4 before 1).
    #[test]
    fn units_leave_the_queue_largest_first_ties_by_snapshot_index() {
        let segments = vec![
            seg(0, 10, 0, 9),
            seg(1, 40, 10, 19),
            seg(2, 70, 1_000, 1_009),
            seg(3, 20, 20, 29),
            seg(4, 40, 30, 39),
            seg(5, 5, 40, 49),
        ];
        let queue = UnitQueue::new(full_drain_units(&segments, 0, 100));
        let mut taken = Vec::new();
        while let Some(unit) = queue.take_next() {
            assert!(unit.whole_object.is_none() && unit.footer.is_none());
            assert_eq!(
                unit.pair,
                Some((unit.seg.min_event_ts_ns, unit.seg.max_event_ts_ns))
            );
            taken.push(unit.ordinal);
        }
        assert_eq!(taken, [1, 4, 3, 0, 5], "segment 2 is outside the window");
        assert!(queue.is_empty());
    }

    /// `take_next_if` takes the head only when the test accepts it, and a
    /// refused head stays for the next taker.
    #[test]
    fn take_next_if_leaves_a_refused_head_in_place() {
        let segments = vec![seg(0, 30, 0, 1), seg(1, 20, 2, 3)];
        let queue = UnitQueue::new(full_drain_units(&segments, 0, 10));
        assert!(queue.take_next_if(0, |unit| unit.ordinal == 1).is_none());
        assert!(!queue.is_empty());
        let head = queue
            .take_next_if(0, |unit| unit.ordinal == 0)
            .expect("the head");
        assert_eq!(head.ordinal, 0);
        assert_eq!(queue.take_next().map(|unit| unit.ordinal), Some(1));
        assert!(queue.take_next_if(0, |_| true).is_none());
        assert!(queue.is_empty());
    }

    /// `take_next_if(k, ..)` takes the head only while the queue holds
    /// strictly more than `k` units: at `k + 1` units it takes, at exactly
    /// `k` it refuses, and the refused head stays.
    ///
    /// Fails against no length test (the take at 2 of 2 succeeds) and against
    /// `>=` (the same take succeeds).
    #[test]
    fn take_next_if_takes_only_while_the_queue_holds_more_than_k() {
        let segments = vec![seg(0, 30, 0, 1), seg(1, 20, 2, 3), seg(2, 10, 4, 5)];
        let queue = UnitQueue::new(full_drain_units(&segments, 0, 10));
        let head = queue
            .take_next_if(2, |_| true)
            .expect("3 units, more than 2");
        assert_eq!(head.ordinal, 0);
        assert!(
            queue.take_next_if(2, |_| true).is_none(),
            "2 units are not more than 2"
        );
        assert_eq!(
            queue.take_next_if(1, |_| true).map(|unit| unit.ordinal),
            Some(1),
            "2 units are more than 1"
        );
        assert!(queue.take_next_if(1, |_| true).is_none());
        assert_eq!(queue.take_next().map(|unit| unit.ordinal), Some(2));
    }

    proptest! {
        /// Every relevant segment is published exactly once, in descending
        /// size with ties by snapshot index, and none outside the window,
        /// whatever the sizes; and every partition count's static deal
        /// covers the same segments, so the two assignments own the same set
        /// of segments.
        #[test]
        fn every_relevant_segment_once_in_descending_size(
            spec in prop::collection::vec((0u64..8, 0i64..40, 0i64..8), 0..40),
            window in (0i64..40, 0i64..48),
            n in 1usize..6,
        ) {
            let segments: Vec<SegmentRef> = spec
                .iter()
                .enumerate()
                .map(|(i, &(size, min, len))| seg(i, size, min, min + len))
                .collect();
            let (ts_min, ts_max) = (window.0, window.0 + window.1);
            let units = full_drain_units(&segments, ts_min, ts_max);
            let published = ordinals(&units);
            let relevant: Vec<usize> = (0..segments.len())
                .filter(|&i| LogSegmentFetcher::ts_range_relevant(&segments[i], ts_min, ts_max))
                .collect();
            let mut sorted = published.clone();
            sorted.sort_unstable();
            prop_assert_eq!(&sorted, &relevant, "exactly the relevant segments, once");
            for pair in published.windows(2) {
                let (a, b) = (&segments[pair[0]], &segments[pair[1]]);
                prop_assert!(
                    a.object_size > b.object_size
                        || (a.object_size == b.object_size && pair[0] < pair[1]),
                    "{:?} before {:?}", pair[0], pair[1]
                );
            }
            let snapshot: Vec<usize> = (0..segments.len()).collect();
            let mut dealt: Vec<usize> = (0..n)
                .flat_map(|p| {
                    ordinals(&owned_whole_segments(&segments, &snapshot, ts_min, ts_max, p, n))
                })
                .collect();
            dealt.sort_unstable();
            prop_assert_eq!(&dealt, &relevant, "the static deal owns the same set");
        }
    }
}

#[cfg(test)]
mod first_wave_tests {
    //! ADR-5480, first wave amendment: [`first_wave`] picks the wave of a scan
    //! that a limit can end early, and [`wave_then_share`] deals it.

    use super::full_drain_units_tests::{ordinals, seg};
    use super::*;
    use proptest::prelude::*;

    const WINDOW: (i64, i64) = (0, 999);

    /// Partitions, a wave, and the queue each partition gets.
    type Deal<'a> = (usize, &'a [usize], Vec<Vec<usize>>);

    /// 13 segments, the last and smallest outside [`WINDOW`]. Segments 4 and 9
    /// tie, and the largest objects hold the fewest rows.
    fn fixture_a() -> Vec<SegmentRef> {
        let sizes = [20, 90, 80, 70, 40, 30, 60, 95, 10, 40, 85, 75, 5];
        let mut segments: Vec<SegmentRef> = sizes
            .iter()
            .enumerate()
            .map(|(i, &size)| {
                let min = i as i64 * 10;
                let mut segment = seg(i, size, min, min + 9);
                segment.sample_count = 1_000 - 10 * size;
                segment
            })
            .collect();
        (segments[12].min_event_ts_ns, segments[12].max_event_ts_ns) = (1_000, 1_009);
        segments
    }

    /// Every partition's queue at `n`, as snapshot indices.
    fn queues(segments: &[SegmentRef], wave: &[usize], n: usize) -> Vec<Vec<usize>> {
        (0..n)
            .map(|p| {
                let units = wave_then_share(segments, wave, WINDOW.0, WINDOW.1, p, n);
                for unit in &units {
                    assert_eq!(
                        unit.seg.data_object_key, segments[unit.ordinal].data_object_key,
                        "the ordinal is the snapshot index"
                    );
                }
                ordinals(&units)
            })
            .collect()
    }

    /// The `k` smallest relevant segments in size rank order, or nothing when
    /// one of those `k` is over the cap.
    ///
    /// Fails against ties by descending index (segment 9 before 4), against a
    /// rank by `sample_count`, against a wave cut at `k` before the window is
    /// applied (segment 12), against no cap, against a wave cut at the first
    /// object over it, against a cap on the wave's summed bytes (100 at `k` 4,
    /// above the cap of 45), and against a cap that also tests the next
    /// smallest (`k` 2 at cap 25).
    #[test]
    fn the_first_wave_is_the_k_smallest_each_under_the_cap_or_none() {
        let segments = fixture_a();
        let cases: [(usize, u64, &[usize]); 8] = [
            (4, 45, &[8, 0, 5, 4]),
            (5, 45, &[8, 0, 5, 4, 9]),
            (2, 45, &[8, 0]),
            (1, 45, &[8]),
            (4, 39, &[]),
            (2, 25, &[8, 0]),
            (4, 25, &[]),
            (12, 95, &[8, 0, 5, 4, 9, 6, 3, 11, 2, 10, 1, 7]),
        ];
        for (k, cap, expected) in cases {
            let wave = first_wave(&segments, WINDOW.0, WINDOW.1, k, cap);
            assert_eq!(wave, expected, "k {k}, cap {cap}");
            assert!(!wave.contains(&12), "segment 12 is outside the window");
        }
    }

    /// A partition opens the wave segment of its rank and then its snapshot
    /// share without the wave.
    ///
    /// Fails against the wave at the front of one order dealt `j % n`, against
    /// a wave segment left in its snapshot share, and against a unit named by
    /// its place in the wave.
    #[test]
    fn a_partition_opens_its_wave_segment_then_its_snapshot_share() {
        let segments = fixture_a();
        let every = [8, 0, 5, 4, 9, 6, 3, 11, 2, 10, 1, 7];
        let cases: [Deal; 7] = [
            (
                4,
                &[8, 0, 5, 4],
                vec![vec![8], vec![0, 1, 9], vec![5, 2, 6, 10], vec![4, 3, 7, 11]],
            ),
            (
                4,
                &[8, 0],
                vec![vec![8, 4], vec![0, 1, 5, 9], vec![2, 6, 10], vec![3, 7, 11]],
            ),
            (
                4,
                &[],
                vec![vec![0, 4, 8], vec![1, 5, 9], vec![2, 6, 10], vec![3, 7, 11]],
            ),
            (1, &[8], vec![vec![8, 0, 1, 2, 3, 4, 5, 6, 7, 9, 10, 11]]),
            (
                2,
                &[8, 0],
                vec![vec![8, 2, 4, 6, 10], vec![0, 1, 3, 5, 7, 9, 11]],
            ),
            (
                3,
                &[8, 0, 5],
                vec![vec![8, 3, 6, 9], vec![0, 1, 4, 7, 10], vec![5, 2, 11]],
            ),
            (12, &every, every.iter().map(|&idx| vec![idx]).collect()),
        ];
        for (n, wave, expected) in cases {
            assert_eq!(
                first_wave(&segments, WINDOW.0, WINDOW.1, wave.len(), u64::MAX),
                wave,
                "the wave of {} at {n}",
                wave.len()
            );
            assert_eq!(queues(&segments, wave, n), expected, "{wave:?} at {n}");
        }
        let snapshot = topk_visit_order(&segments, None);
        for (p, queue) in queues(&segments, &[], 4).iter().enumerate() {
            let share = owned_whole_segments(&segments, &snapshot, WINDOW.0, WINDOW.1, p, 4);
            assert_eq!(*queue, ordinals(&share), "partition {p} with no wave");
        }

        // As many segments as partitions and a narrower wave: the partitions
        // whose share is in the wave and that get none of it own nothing.
        let segments: Vec<SegmentRef> = [30, 40, 10, 20]
            .iter()
            .enumerate()
            .map(|(i, &size)| seg(i, size, 0, 9))
            .collect();
        let wave = first_wave(&segments, WINDOW.0, WINDOW.1, 2, 45);
        assert_eq!(wave, [2, 3]);
        assert_eq!(
            queues(&segments, &wave, 4),
            [vec![2, 0], vec![3, 1], vec![], vec![]]
        );
    }

    proptest! {
        /// Whatever the sizes, the window, the partitions, the wave's width
        /// and the cap: every relevant segment is in one queue and no other
        /// segment is in any, a partition below the wave's length starts with
        /// the wave's segment of its rank, and what follows is its share of
        /// the snapshot order without the wave.
        #[test]
        fn the_wave_deal_owns_every_relevant_segment_once(
            spec in prop::collection::vec((0u64..8, 0i64..40, 0i64..8), 0..40),
            window in (0i64..40, 0i64..48),
            (n, k) in (1usize..=8).prop_flat_map(|n| (Just(n), 1..=n)),
            cap in 0u64..9,
        ) {
            let segments: Vec<SegmentRef> = spec
                .iter()
                .enumerate()
                .map(|(i, &(size, min, len))| seg(i, size, min, min + len))
                .collect();
            let (ts_min, ts_max) = (window.0, window.0 + window.1);
            let relevant: Vec<usize> = (0..segments.len())
                .filter(|&i| LogSegmentFetcher::ts_range_relevant(&segments[i], ts_min, ts_max))
                .collect();
            let mut ranked = relevant.clone();
            ranked.sort_by_key(|&i| (segments[i].object_size, i));
            ranked.truncate(k);
            if ranked.iter().any(|&i| segments[i].object_size > cap) {
                ranked.clear();
            }
            let wave = first_wave(&segments, ts_min, ts_max, k, cap);
            prop_assert_eq!(&wave, &ranked);

            let snapshot: Vec<usize> = (0..segments.len()).collect();
            let mut dealt = Vec::new();
            for p in 0..n {
                let queue = ordinals(&wave_then_share(&segments, &wave, ts_min, ts_max, p, n));
                let first = wave.get(p).copied();
                if first.is_some() {
                    prop_assert_eq!(queue.first().copied(), first);
                }
                let share =
                    owned_whole_segments(&segments, &snapshot, ts_min, ts_max, p, n);
                let share: Vec<usize> = ordinals(&share)
                    .into_iter()
                    .filter(|idx| !wave.contains(idx))
                    .collect();
                prop_assert_eq!(&queue[usize::from(first.is_some())..], &share[..]);
                dealt.extend(queue);
            }
            dealt.sort_unstable();
            prop_assert_eq!(dealt, relevant, "each relevant segment in one queue");
        }
    }
}
