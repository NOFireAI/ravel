use super::*;

/// Everything one partition's fetches need, shared by every per-segment open
/// future so each can be `'static` without cloning the query per segment.
pub(super) struct PartitionCtx {
    pub(super) fetcher: LogSegmentFetcher,
    /// The wanted-bytes rule, when it decides this scan's unplanned opens
    /// ([`WantedRule::covers`]).
    pub(super) wanted: Option<Arc<WantedRule>>,
    pub(super) tenant_hash: TenantHash,
    pub(super) query: LogQuery,
    pub(super) columns: ColumnSelection,
    /// [`LogsScanExec::projected_fraction`], carried so the whole-segment fast
    /// path can route each segment as it opens it (issue #862).
    pub(super) projected_fraction: f64,
    pub(super) phase_accounting: PhaseAccounting,
    /// The statement's byte and request budgets, checked after each plan read
    /// and each segment open completes, before any of its blocks is decoded.
    pub(super) budget: ScanBudget,
    /// The plan pass's verdict on whether this scan serves its
    /// Contains-deferred columns from the decoded cache
    /// ([`PlanCounts::serves_deferred`]), copied in when the partition leaves
    /// `Planning` and read by every open after it. False until then. On the
    /// whole-segment fast path the verdict comes from
    /// [`fast_path_verdict_future`], awaited in the same `Planning` state.
    pub(super) serve_deferred: std::sync::atomic::AtomicBool,
    /// The tier-2 router's inputs and the statement's memory pool its leaf
    /// decode reservations draw from; `None` leaves every segment to tier 1.
    pub(super) key_index_route: Option<(Arc<LogsKeyIndexRoute>, Arc<dyn MemoryPool>)>,
}

impl PartitionCtx {
    /// [`Self::fetcher`] for the plan pass's reads, whose GETs are counted on
    /// the plan handle: its re-fetch scope charges the plan entry, where
    /// [`Self::fetcher`]'s charges the scan entry its opens' scan handle
    /// counts (issue #5093). A KEY_IDX read is charged to the key-index entry
    /// through either.
    pub(super) fn plan_fetcher(&self) -> LogSegmentFetcher {
        self.fetcher
            .clone()
            .with_refetch_entry(ravel_query::QueryPhase::Plan)
    }

    /// Attaches the process decoded-column cache, when the fetcher has one, to
    /// a scan this partition opened (ADR-3326). The scan's columnar exit then
    /// reads and fills it under the statement's access intent, and serves its
    /// Contains-deferred columns only under the plan pass's verdict.
    pub(super) fn attach_decoded_cache(&self, scan: &mut LogSegmentScan, seg: &SegmentRef) {
        if let Some(cache) = self.fetcher.decoded_cache() {
            scan.attach_decoded_cache(ravel_logseg::decoded_cache::DecodedCacheAttach {
                cache: Arc::clone(cache),
                tenant: self.tenant_hash.0,
                object: seg.content_hash,
                intent: self.phase_accounting.scan().access_intent(),
                counters: Arc::clone(self.phase_accounting.decoded_cache()),
                serve_deferred: self
                    .serve_deferred
                    .load(std::sync::atomic::Ordering::Relaxed),
            });
        }
    }

    /// Whether the projection estimate or a `trace_id IS NOT NULL` conjunct
    /// ([`Self::page_dir_decides_blocks`]) routes `seg` by column chunk rather
    /// than with one whole-object GET on the whole-segment fast path (issue
    /// #862). A full drain can still open such a segment whole, on its own
    /// sample's decision ([`LogScanStream::routes_ranged`]).
    ///
    /// The fast path's own conjuncts ([`LogsScanExec::whole_segment_fast_path`])
    /// prove every block of `seg` survives. That does not make the whole-object
    /// read optimal: every block surviving says nothing about how many COLUMNS
    /// the projection wants, and the ranged entry point ([`open_segment_ranged`])
    /// already fetches one coalesced range per surviving `(row group, projected
    /// column)` from the very same [`ColumnSelection`] (ADR-0699 decision 5), so
    /// a narrow projection can leave most of the object unread.
    ///
    /// The arbiter is the fetch layer's request-cost model, not a threshold
    /// invented here: the ranged path pays only when the bytes the projection
    /// skips outweigh the round trips the protocol adds. That keeps a wide
    /// projection (`SELECT *`, or any reference to the merged `attrs` map) on
    /// the unchanged whole-object read, where it belongs -- the ranged path
    /// would fetch the same bytes and pay a probe on top.
    ///
    /// The route is unconditional in the format version (ADR-0892 decision 3):
    /// every readable RLOG object stores pages column-major with a PAGE_DIR, so
    /// the `ColumnSelection` always selects which chunks are FETCHED. An object
    /// whose declared version this build cannot read never reaches here at all;
    /// [`refuse_unreadable_version`] turns it away before any route is chosen.
    ///
    /// A segment [`Self::page_dir_decides_blocks`] names is routed by column
    /// chunk whatever the projection's width, so it can be in a full drain's
    /// sample under a projection the estimate alone would read whole.
    fn open_by_column_chunk(&self, seg: &SegmentRef) -> bool {
        self.page_dir_decides_blocks(seg)
            || self
                .fetcher
                .ranged_projection_pays(seg.object_size, self.projected_fraction)
    }

    /// Whether PAGE_DIR can leave `seg` with no block to read: the query
    /// carries a `TraceIdPresent` prune arm and `seg` is above
    /// [`LogSegmentFetcher::plan_whole_object_bound`]. The ranged open reads
    /// the directories first and moves no block byte of a segment with no
    /// `trace_id` page; the whole-object open would read all of it. At or
    /// under the bound the fetch layer reads the object whole on either route.
    fn page_dir_decides_blocks(&self, seg: &SegmentRef) -> bool {
        self.query
            .prune
            .iter()
            .any(|p| matches!(p, Predicate::TraceIdPresent))
            && self.fetcher.plans_segment(seg)
    }

    /// Record the read shape of one whole-segment fast-path open, on the route
    /// [`LogScanStream::routes_ranged`] just chose, or of one unplanned
    /// segment's open, on this query's accounting handle (ADR-0904 decision
    /// 5). An unplanned open is a whole-object read (issue #2826) unless the
    /// wanted-bytes rule decides it: [`open_segment_by_wanted_bytes`] then
    /// records what the open did, a probe followed by a whole read as whole.
    ///
    /// The plan metrics carry the fast path's split per partition
    /// ([`BlockMetrics::record_fast_path_route`]), but only for a statement whose
    /// `EXPLAIN ANALYZE` output someone reads. The accounting handle is the
    /// per-query figure a caller can assert on, which is what makes the
    /// request-cost knob's effect on the route provable rather than inferred
    /// from the configured value.
    ///
    /// Called once per segment, under the metric's rule: an
    /// `attrs_raw` fallback re-opens the same segment the same way and does not
    /// re-count, so the two counters sum to the fast-path segments opened plus
    /// the unplanned segments opened. The open of a planned segment's subset
    /// is in neither.
    pub(super) fn record_open_shape(&self, by_column_chunk: bool) {
        if by_column_chunk {
            self.phase_accounting.scan().add_logs_ranged_opens(1);
        } else {
            self.phase_accounting.scan().add_logs_whole_object_opens(1);
        }
    }

    /// Record this query's one touch of the data object the caller is about to
    /// open, for the whole-segment fast path (ADR-0996 decision 3, issue
    /// #1006).
    ///
    /// # Why this site is the fast path's single recorder
    ///
    /// The counter is the denominator of `range_amplification =
    /// data_GET_requests / data_objects_touched`, so it must count each data
    /// object once per query however many GETs are issued against it. That
    /// makes it a designated-recorder question rather than a
    /// record-where-you-fetch one: the striped path splits one segment's blocks
    /// across partitions, so a per-partition site would multiply the count by
    /// the partition count, the same way per-partition
    /// [`BlockMetrics::record_segment_totals`] would (ADR-0102's
    /// partition-0-at-planning rule).
    ///
    /// Here the owning partition is the recorder. [`owned_whole_segments`]
    /// assigns relevant segment `j` whole to partition `j % n`,
    /// [`wave_then_share`] moves each segment of a first wave from that share
    /// to the one partition that opens it first, and a full drain's queue
    /// ([`full_drain_units`]) hands each relevant segment to exactly one
    /// taker, so the caller below runs exactly once per relevant segment across the whole query, not
    /// once per partition. Both routes it guards fetch blocks bytes (whole
    /// object or coalesced column-chunk ranges), so the object is touched in the
    /// counter's sense and not merely probed; and both are reached only after
    /// [`LogsScanExec::whole_segment_fast_path`] proved the segment relevant on
    /// the same ts bounds the fetch re-checks, so neither can decline the fetch
    /// underneath a recorded touch. An `attrs_raw` fallback re-opens the same
    /// segment without coming back through here, which is what keeps several
    /// opens of one object at one touch, exactly as it does for
    /// [`record_open_shape`](Self::record_open_shape).
    ///
    /// # Route exclusivity: no object can be recorded twice
    ///
    /// The planned route records the same counter in the fetch layer, at
    /// `ravel_query::LogSegmentFetcher::plan_segment`, and no statement reaches
    /// both recorders. [`LogsScanExec::execute`] decides from
    /// [`LogsScanExec::whole_segment_fast_path`]: on `Ok` the partition drains
    /// whole segments through the caller of this method and never builds a
    /// [`plan_counts_future`], and on `Err` it plans and never sets
    /// `fast_whole_segment`, so this method is unreachable. That decision reads
    /// only the resolved snapshot and the query, both fixed for the statement
    /// and neither dependent on the partition, so every partition of one
    /// statement takes the same route and exactly one of the two recorders can
    /// fire for a given object.
    ///
    /// On the planned route a segment [`may_skip_plan`] accepts in a scan
    /// that [`skips_sub_bound_plans`] is not planned (ADR-2677 decision 2):
    /// [`compute_plan_counts`] never calls `plan_segment` for it,
    /// so the fetch-layer recorder cannot fire, and [`PlanCounts::publish`]
    /// publishes it as one unit, whose one owner records the touch here
    /// instead.
    fn record_data_object_touched(&self) {
        self.phase_accounting.scan().add_data_objects_touched(1);
    }

    /// Record the footer open of the segment a fast-path or unplanned open
    /// just returned (issue #3745), under the scan phase its reads were
    /// charged to. The scan opens through the fetcher's uncounted entry
    /// points and calls this once per segment, on the first open that
    /// succeeds, so a retried open, a row-path reopen and a revoked prefetch
    /// add nothing. A segment the plan pass opened (planned, or probed for
    /// its KEY_IDX) was recorded there under the plan phase and is not
    /// recorded here ([`OwnedSeg::footer_counted`]).
    fn record_segment_opened(&self) {
        self.phase_accounting.scan().add_segments_opened(1);
    }
}

/// Refuse a segment whose declared RLOG format version this build cannot read,
/// BEFORE any request is issued for it (ADR-0892 decision 4).
///
/// Every open path below calls this first. Without it an unreadable object is
/// found out by `ravel_logseg::footer::open_from_suffix`, which runs on bytes
/// the ranged path has already paid a suffix probe (and possibly a footer-range
/// GET) to fetch, or that the whole-object path has fetched entirely. The
/// snapshot already carries the version in
/// [`SegmentRef::segment_format_version`], so the round trips buy nothing.
///
/// This is a pre-filter, not the gate: the object's own trailer is still
/// checked on open, so a catalog entry that disagrees with the bytes is caught
/// there. The error it produces is the one that check produces for an object
/// whose bytes match their recorded content hash (ADR-2708 D5a). No content
/// hash is read here: the version is the commit record's, not a trailer byte
/// that could have been damaged.
pub(super) fn refuse_unreadable_version(seg: &SegmentRef) -> Result<(), SqlError> {
    // The catalog carries the version as u32 and an RLOG trailer is u16, so a
    // value that does not fit is one no build could read; it is refused and
    // reported as recorded, never truncated into the supported window.
    let declared = seg.segment_format_version;
    if u16::try_from(declared).is_ok_and(|v| ravel_logseg::footer::SUPPORTED_VERSIONS.contains(v)) {
        return Ok(());
    }
    Err(SqlError::LogFetch(LogFetchError::UnsupportedVersion {
        key: seg.data_object_key.clone(),
        version: declared,
    }))
}

/// The kind of open a unit's reads are reported under on the scan entry
/// (ADR-5173 decision 6).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum UnitKind {
    /// A planned unit opened under a confirmed TopK: the units
    /// [`BlockMetrics::threshold_units_fetched`] counts.
    ThresholdUnit,
    /// An unplanned unit ([`OwnedSeg::unplanned`]), with or without a TopK.
    Unplanned,
    /// Every other open: a fast-path segment, a prefetch, and a planned unit
    /// of a scan with no confirmed TopK. Its bytes are in no split figure.
    Other,
}

/// One partition's tallies of what its unit opens read, by kind (ADR-5173
/// decision 6): two children of the scan entry's handle
/// ([`QueryAccounting::child`]).
///
/// An open of a [`UnitKind::ThresholdUnit`] or [`UnitKind::Unplanned`] unit,
/// a row-path reopen and a retried open included, is called with its kind's
/// child, so each of its charges lands on the child and on the scan entry in
/// the same call. The scan entry is therefore charged as it was before the
/// tallies existed, and no charge waits for an open to return or for a unit
/// to end. An open of [`UnitKind::Other`] is called with the scan entry's
/// handle itself.
///
/// The four split figures are each child's GET wire bytes and GET calls,
/// which [`LogsScanExec`]'s `metrics()` reads from the children when it is
/// asked ([`UnitTallies::publish`]): wire bytes as transferred, the bytes a
/// coalesced range bridged included and cache-served bytes excluded, and
/// store GET calls, each counted as the scan entry's `s3GetWireBytes` and
/// `s3GetRequests` count it. Both are inside those two figures. The scan
/// entry's GET bytes in neither child are those of its other opens: a
/// fast-path segment, and a planned unit of a scan with no confirmed TopK.
#[derive(Clone, Debug)]
pub(super) struct UnitTallies {
    partition: usize,
    /// The opens of the units [`BlockMetrics::threshold_units_fetched`]
    /// counts.
    threshold_units: QueryAccounting,
    /// The opens of the units [`BlockMetrics::unplanned_segments`] counts.
    unplanned: QueryAccounting,
}

impl UnitTallies {
    /// Tallies for `partition`, forwarding to `scan`, the scan entry's handle
    /// ([`PhaseAccounting::scan`]).
    pub(super) fn new(scan: &QueryAccounting, partition: usize) -> Self {
        UnitTallies {
            partition,
            threshold_units: scan.child(),
            unplanned: scan.child(),
        }
    }

    /// The handle an open of a unit of `kind` is called with; `scan` is the
    /// handle these tallies forward to.
    fn handle(&self, kind: UnitKind, scan: &QueryAccounting) -> QueryAccounting {
        match kind {
            UnitKind::ThresholdUnit => self.threshold_units.clone(),
            UnitKind::Unplanned => self.unplanned.clone(),
            UnitKind::Other => scan.clone(),
        }
    }

    /// Adds the four split figures to `set` as this partition's counters,
    /// each read from its child as it stands now.
    pub(super) fn publish(&self, set: &mut MetricsSet) {
        let get = AccountedOp::Get;
        let (units, unplanned) = (self.threshold_units.snapshot(), self.unplanned.snapshot());
        for (name, value) in [
            (METRIC_THRESHOLD_UNIT_WIRE_BYTES, units.s3_bytes(get)),
            (METRIC_THRESHOLD_UNIT_GET_REQUESTS, units.s3_requests(get)),
            (METRIC_UNPLANNED_WIRE_BYTES, unplanned.s3_bytes(get)),
            (METRIC_UNPLANNED_GET_REQUESTS, unplanned.s3_requests(get)),
        ] {
            let count = Count::new();
            count.add(usize::try_from(value).unwrap_or(usize::MAX));
            set.push(Arc::new(Metric::new(
                MetricValue::Count {
                    name: name.into(),
                    count,
                },
                Some(self.partition),
            )));
        }
    }
}

pub(super) type OpenFuture = Pin<Box<dyn Future<Output = DFResult<Option<LogSegmentScan>>> + Send>>;

/// Fetch one segment's bytes and open its pruned, column-projected scan
/// restricted to the whole-object block indices in `indices` (ADR-2414
/// decision A1: `PlanCounts::publish` publishes whole row groups, so these are raw block
/// indices, not ordinal survivor positions).
/// `Ok(None)` means the catalog summary proved the segment irrelevant, with no
/// GET issued -- which cannot happen for a segment that was already counted
/// with survivors, but is handled as end-of-segment rather than panicking.
///
/// `survivors` is the segment's whole surviving-block list the plan phase
/// produced ([`OwnedSeg::survivors`]), of which `indices` is this unit's
/// share. Every caller of this function reaches it only through `PlanCounts::publish`
/// (never `owned_whole_segments`, which never calls this function), so
/// `survivors` is architecturally always `Some`; `None` is refused with a
/// typed error rather than silently scanning without the cross-check (issue
/// #2417), since a caller that could reach this function without it is a bug
/// in this module, not a runtime condition to tolerate.
#[allow(clippy::too_many_arguments)]
fn open_segment_subset(
    ctx: Arc<PartitionCtx>,
    seg: SegmentRef,
    indices: Vec<usize>,
    survivors: Option<Arc<Vec<usize>>>,
    footer: Option<LogFooter>,
    whole_object: Option<CarriedWholeObject>,
    dirs: Option<Arc<CarriedDirs>>,
    reads: QueryAccounting,
) -> OpenFuture {
    Box::pin(async move {
        refuse_unreadable_version(&seg)?;
        let survivors = survivors.ok_or_else(|| {
            SqlError::Internal("striped segment open with no plan-phase survivor list".into())
        })?;
        let mut scan = ctx
            .fetcher
            .scan_accounted_with_tenant_subset_carried(
                &seg,
                ctx.tenant_hash,
                &ctx.query,
                &ctx.columns,
                &indices,
                &survivors,
                footer.as_ref(),
                dirs.as_ref().and_then(|c| c.sections.as_ref()),
                whole_object,
                dirs.as_ref().map(|c| &c.dirs),
                &reads,
            )
            .await
            .map_err(SqlError::from)?;
        ctx.budget.check()?;
        if let Some(s) = scan.as_mut() {
            ctx.attach_decoded_cache(s, &seg);
        }
        Ok(scan)
    })
}

/// Fetch one whole segment's object in a single GET and open its pruned,
/// column-projected scan over all of its blocks (#693 part 3, deliverable 1).
/// Used on the predicate-free full-window whole-segment path, where the segment
/// is assigned to exactly one partition and the plan phase prunes no block, so
/// a whole-object read is optimal for a projection wide enough to want most of
/// the object's bytes ([`PartitionCtx::open_by_column_chunk`]) and no plan
/// phase or suffix probe is needed. A prune list holding only `NumNotEq` and
/// `TraceIdPresent` arms also takes this path; the open then drops the blocks
/// whose skip-index stats or missing `trace_id` page rule an arm out, and the
/// caller takes the survivor list from
/// [`LogSegmentScan::survivor_block_indices`]. So does a content list holding
/// only `Contains` and `BodyMatch` arms: `ctx.query` carries it into the open,
/// the reader evaluates it per row of every block, and the caller takes the
/// survivor list the same way. Also used for a segment at or under the plan
/// bound (ADR-2677 decision 2), which has one owner and no plan: the open
/// prunes blocks from the directory the whole read holds, and the caller takes
/// the survivor list from [`LogSegmentScan::survivor_block_indices`].
fn open_segment_whole(
    ctx: Arc<PartitionCtx>,
    seg: SegmentRef,
    reads: QueryAccounting,
) -> OpenFuture {
    Box::pin(async move {
        refuse_unreadable_version(&seg)?;
        let mut scan = ctx
            .fetcher
            .scan_whole_accounted_with_tenant_uncounted(
                &seg,
                ctx.tenant_hash,
                &ctx.query,
                &ctx.columns,
                &reads,
            )
            .await
            .map_err(SqlError::from)?;
        ctx.budget.check()?;
        if let Some(s) = scan.as_mut() {
            ctx.attach_decoded_cache(s, &seg);
        }
        Ok(scan)
    })
}

/// The whole-segment fast path's other entry point (issue #862): open the same
/// whole segment through the probe-and-range protocol, which brings one
/// coalesced range per surviving `(row group, projected column)` instead of
/// every byte of the object.
///
/// Taken when [`LogScanStream::routes_ranged`] judges the skipped bytes worth
/// the extra round trips. It passes the SAME [`ColumnSelection`] the decode
/// uses, which is what ADR-0699 decision 5 requires of a version-4 fetch, and
/// no block-index subset: the plan phase pruned no block of this segment, so
/// the ranged read's candidate set is the whole segment and the rows it yields
/// are the rows [`open_segment_whole`] would have yielded. Under a prune list
/// of only `NumNotEq` and `TraceIdPresent` arms the open itself drops the
/// blocks an arm rules out, in both entry points alike, and records the
/// survivor list; a content list of only `Contains` and `BodyMatch` arms is
/// evaluated per row by the reader in both alike.
///
/// `verdict` is where the open reports its coverage verdict, for a segment in
/// its full drain's sample ([`DrainRoute`]).
fn open_segment_ranged(
    ctx: Arc<PartitionCtx>,
    seg: SegmentRef,
    verdict: Option<CoverageVerdictSink>,
    reads: QueryAccounting,
) -> OpenFuture {
    Box::pin(async move {
        refuse_unreadable_version(&seg)?;
        let sampled = verdict.map(|sink| ctx.fetcher.clone().with_coverage_verdict_sink(sink));
        let mut scan = sampled
            .as_ref()
            .unwrap_or(&ctx.fetcher)
            .scan_accounted_with_tenant_uncounted(
                &seg,
                ctx.tenant_hash,
                &ctx.query,
                &ctx.columns,
                &reads,
            )
            .await
            .map_err(SqlError::from)?;
        ctx.budget.check()?;
        if let Some(s) = scan.as_mut() {
            ctx.attach_decoded_cache(s, &seg);
        }
        Ok(scan)
    })
}

/// One segment's open on the whole-segment fast path, on the route
/// [`LogScanStream::routes_ranged`] chose. `verdict` is
/// [`open_segment_ranged`]'s; a whole-object open has none to report.
fn open_segment_fast(
    ctx: Arc<PartitionCtx>,
    seg: SegmentRef,
    by_column_chunk: bool,
    verdict: Option<CoverageVerdictSink>,
    reads: QueryAccounting,
) -> OpenFuture {
    if by_column_chunk {
        open_segment_ranged(ctx, seg, verdict, reads)
    } else {
        open_segment_whole(ctx, seg, reads)
    }
}

/// How many of one partition's ranged fast-path segment opens may be held at
/// once, counting the segment being drained (ADR-2414 decision A2): the
/// partition's share of the process's GET permits, `store_get_concurrency /
/// partitions`, and at least 2 so the next segment's round trips always
/// overlap the current one's decode.
pub(super) fn fast_path_prefetch_share(store_get_concurrency: usize, partitions: usize) -> usize {
    (store_get_concurrency / partitions.max(1)).max(2)
}

/// Whether `e` is the fetcher's memory budget refusing a reservation
/// ([`LogFetchError::FetchMemoryExhausted`]), as an open surfaces it.
fn is_fetch_memory_refusal(e: &DataFusionError) -> bool {
    matches!(
        e,
        DataFusionError::External(inner)
            if matches!(
                inner.downcast_ref::<SqlError>(),
                Some(SqlError::LogFetch(LogFetchError::FetchMemoryExhausted { .. }))
            )
    )
}

/// A ranged fast-path open issued ahead of its partition's turn to drain
/// its segment (ADR-2414 decision A2), held in that partition's
/// [`PrefetchSlot`]. It is the same [`open_segment_fast`] future the
/// sequential open would build, polled from
/// [`LogScanStream::drive_prefetches`] until it resolves; the resolved open
/// is kept, error included, until the segment's turn comes, so an error is
/// reported for the segment that produced it and only once the segments
/// before it have been emitted. Its fetch reservations are owned by the
/// future or by the bytes it resolved to, so dropping it, from whichever
/// partition's task, releases them at once.
struct Prefetch {
    /// The owned work item the open was issued for, kept whole so a
    /// revocation can hand it back to its owner's work.
    owned: OwnedSeg,
    /// When the open was issued: the start of this segment's `open_elapsed`.
    issued: Instant,
    open: PrefetchOpen,
    /// The unit's admission on a scan under a speculative budget. After
    /// `open`, so a dropped prefetch frees its bytes before its admission.
    share: Option<AdmissionShare>,
}

enum PrefetchOpen {
    InFlight(OpenFuture),
    Ready {
        opened: Box<DFResult<Option<LogSegmentScan>>>,
        at: Instant,
    },
}

/// One partition's share of a [`PrefetchPool`].
#[derive(Default)]
struct PrefetchSlot {
    /// The issued opens of the owner's segments after its current one, in
    /// owned order.
    prefetched: VecDeque<Prefetch>,
    /// Segments whose prefetch a revocation dropped, in owned order, for the
    /// owner to move back to the front of its work.
    handed_back: VecDeque<OwnedSeg>,
}

/// One statement's prefetched fast-path opens, a slot per partition
/// (ADR-2414 decision A2). The fetch memory budget is process-wide, so a
/// partition whose current open is refused may be refused for bytes another
/// partition's prefetches hold; [`Self::revoke_all`] lets it drop them all
/// synchronously, without waiting for any other stream to be polled.
///
/// A slot's lock is never held across an await, and no code path holds two
/// slot locks at once.
pub(super) struct PrefetchPool {
    /// Set by the first revocation: no partition of the statement issues
    /// another prefetch.
    off: AtomicBool,
    slots: Vec<std::sync::Mutex<PrefetchSlot>>,
    /// Whether each partition's stream has been built, so a second `execute`
    /// of one partition cannot share a slot with the first.
    registered: Vec<AtomicBool>,
    /// Which partitions may hold a current fast-path open at once.
    fan_out: std::sync::Mutex<FanOut>,
}

/// One statement's admission of current fast-path opens (issue #3899): which
/// partitions hold one, from the open's admission until the segment is
/// finished, how many may at once, and who waits for a turn.
///
/// `cap` starts at the partition count, so before any narrowing a partition,
/// which holds at most one current open, is always admitted at once.
/// [`PrefetchPool::narrow`] lowers it when one partition's retried open is
/// refused, to the number of siblings holding an open plus those
/// [`Self::starting`] whose wait has not run out. Only the lift of a
/// speculative budget raises it, back to the partition count
/// ([`PrefetchPool::widen`]), and a later refusal lowers it again.
/// Waiters are admitted in queue order. A narrowed partition goes first, so a
/// sibling that finishes a segment cannot take the freed turn ahead of it,
/// except that it goes behind the partitions counted as starting.
/// A waiter whose own wait has passed its bound no longer holds up the
/// waiters behind it: its consumer may have stopped polling it, and every
/// sibling would otherwise pay the bound again at each of its segments.
struct FanOut {
    cap: usize,
    holding: Vec<bool>,
    /// The partitions a lifted speculative budget released that have not
    /// taken a turn since: each has a unit to open, so a refused partition
    /// queues behind them until their [`Self::deadlines`] pass.
    starting: Vec<bool>,
    queue: VecDeque<usize>,
    /// When each partition's wait reaches [`Self::wait`]: set when it is
    /// marked [`Self::starting`], when it asks for a turn and joins the queue,
    /// and when it is refused. A starting partition that
    /// [`PrefetchPool::narrow`] queues keeps the one it has. `None` for a
    /// partition neither queued nor starting.
    deadlines: Vec<Option<tokio::time::Instant>>,
    wakers: Vec<Option<std::task::Waker>>,
    /// Bumped whenever a partition gives back an open it held
    /// ([`PrefetchPool::release_open`]), so a partition whose open was
    /// refused can tell whether bytes were freed since it was issued. A
    /// partition [`PrefetchPool::narrow`] stops holding freed no bytes, since
    /// its own open was refused, and does not bump it.
    releases: u64,
    /// How long a partition waits for a turn: [`NARROWED_ADMISSION_WAIT`],
    /// shortened only by tests whose driver cannot serve a wait.
    wait: std::time::Duration,
}

/// What [`PrefetchPool::narrow`] decided for a refused retry.
enum Narrowing {
    /// Siblings hold opens, or are about to: wait for a turn, at most `cap`
    /// partitions holding one at a time until a lift restores the cap.
    Wait { cap: usize },
    /// No sibling holds an open, but one stopped holding since the refused
    /// open was issued: retry at once.
    Retry,
    /// No sibling holds an open and none released since: the refusal stands.
    Alone,
}

/// How long a partition waits for its turn to hold a current fast-path open
/// once its statement's fan-out has been narrowed ([`PrefetchPool::narrow`]).
/// A turn comes when a sibling finishes its segment, which needs that
/// sibling's consumer to keep polling it; the bound keeps a consumer that
/// polls one partition at a time from waiting forever.
pub(super) const NARROWED_ADMISSION_WAIT: std::time::Duration = std::time::Duration::from_secs(30);

impl PrefetchPool {
    pub(super) fn new(partitions: usize) -> Self {
        PrefetchPool {
            off: AtomicBool::new(false),
            slots: (0..partitions)
                .map(|_| std::sync::Mutex::new(PrefetchSlot::default()))
                .collect(),
            registered: (0..partitions).map(|_| AtomicBool::new(false)).collect(),
            fan_out: std::sync::Mutex::new(FanOut {
                cap: partitions,
                holding: vec![false; partitions],
                starting: vec![false; partitions],
                queue: VecDeque::new(),
                deadlines: vec![None; partitions],
                wakers: vec![None; partitions],
                releases: 0,
                wait: NARROWED_ADMISSION_WAIT,
            }),
        }
    }

    fn admission_wait(&self) -> DFResult<std::time::Duration> {
        Ok(self.fan_out()?.wait)
    }

    /// Shortens the wait for a turn, for a test driver that polls one
    /// partition at a time and so can never let a waiting partition's turn
    /// come.
    #[cfg(test)]
    fn set_admission_wait(&self, wait: std::time::Duration) {
        if let Ok(mut f) = self.fan_out.lock() {
            f.wait = wait;
        }
    }

    fn fan_out(&self) -> DFResult<std::sync::MutexGuard<'_, FanOut>> {
        self.fan_out
            .lock()
            .map_err(|_| DataFusionError::Internal("logs scan fan-out lock is poisoned".into()))
    }

    /// Admits `partition` to hold a current fast-path open, or queues it and
    /// registers `cx`'s waker. A partition already holding one is admitted.
    /// It is `partition`'s turn when no queued partition ahead of it is still
    /// within its own wait: one past its deadline keeps its place, so it is
    /// admitted when its consumer polls it and a turn is free, but no longer
    /// blocks the partitions behind it.
    fn admit(&self, partition: usize, cx: &Context<'_>) -> DFResult<bool> {
        let mut wake = Vec::new();
        let admitted = {
            let mut f = self.fan_out()?;
            let Some(&holds) = f.holding.get(partition) else {
                return Err(DataFusionError::Internal(format!(
                    "logs scan partition {partition} has no fan-out slot"
                )));
            };
            if holds {
                return Ok(true);
            }
            let held = f.holding.iter().filter(|h| **h).count();
            let now = tokio::time::Instant::now();
            let turn = f
                .queue
                .iter()
                .find(|&&p| {
                    p == partition
                        || f.deadlines
                            .get(p)
                            .copied()
                            .flatten()
                            .is_none_or(|d| d > now)
                })
                .is_none_or(|&p| p == partition);
            if held < f.cap && turn {
                f.queue.retain(|&p| p != partition);
                f.holding[partition] = true;
                f.starting[partition] = false;
                f.deadlines[partition] = None;
                f.wakers[partition] = None;
                if held + 1 < f.cap {
                    wake.extend(f.wakers.iter_mut().filter_map(Option::take));
                }
                true
            } else {
                if !f.queue.contains(&partition) {
                    f.queue.push_back(partition);
                    f.deadlines[partition] = Some(now + f.wait);
                }
                f.wakers[partition] = Some(cx.waker().clone());
                false
            }
        };
        wake.into_iter().for_each(std::task::Waker::wake);
        Ok(admitted)
    }

    /// Admits `partition` whatever the cap and the queue say: the way out of
    /// a wait that reached [`NARROWED_ADMISSION_WAIT`] for a partition that
    /// was not itself refused.
    fn force_admit(&self, partition: usize) -> DFResult<()> {
        let mut f = self.fan_out()?;
        f.queue.retain(|&p| p != partition);
        if let Some(h) = f.holding.get_mut(partition) {
            *h = true;
        }
        if let Some(s) = f.starting.get_mut(partition) {
            *s = false;
        }
        if let Some(d) = f.deadlines.get_mut(partition) {
            *d = None;
        }
        if let Some(w) = f.wakers.get_mut(partition) {
            *w = None;
        }
        Ok(())
    }

    /// The release count a refused open is later compared against.
    fn releases(&self) -> DFResult<u64> {
        Ok(self.fan_out()?.releases)
    }

    /// `partition`'s retried open was refused too. `since` is
    /// [`Self::releases`] when the refused open was issued.
    ///
    /// Partitions a lifted budget released that have taken no turn yet, and
    /// whose wait has not run out, are about to open: `partition` gives up its
    /// turn and goes behind all of them, and the cap drops to those plus the
    /// siblings holding an open. It has to go behind: at the front it would be
    /// admitted under that cap at once, and refused again, in one poll. It may
    /// have held the only turn, so the waiters are woken here.
    ///
    /// With none of those, while a sibling holds an open, which it gives back
    /// when it finishes its segment, the cap drops to the number of siblings
    /// holding one and `partition` goes to the front of the queue. That leaves
    /// no turn free, so [`Self::release_open`] is the wake.
    ///
    /// With no such sibling either, the open is retried or the refusal stands.
    fn narrow(&self, partition: usize, since: u64) -> DFResult<Narrowing> {
        let (cap, wake) = {
            let mut f = self.fan_out()?;
            let now = tokio::time::Instant::now();
            let holding = f.holding.iter().enumerate();
            let others = holding.filter(|&(p, h)| *h && p != partition).count();
            let starting: Vec<usize> = f
                .starting
                .iter()
                .zip(&f.deadlines)
                .enumerate()
                .filter(|&(p, (s, d))| *s && p != partition && d.is_some_and(|d| d > now))
                .map(|(p, _)| p)
                .collect();
            if starting.is_empty() && others == 0 {
                return Ok(if f.releases != since {
                    Narrowing::Retry
                } else {
                    Narrowing::Alone
                });
            }
            if let Some(h) = f.holding.get_mut(partition) {
                *h = false;
            }
            f.queue.retain(|&p| p != partition);
            f.cap = f.cap.min(others + starting.len());
            let mut wake = Vec::new();
            if starting.is_empty() {
                f.queue.push_front(partition);
            } else {
                for p in starting {
                    if !f.queue.contains(&p) {
                        f.queue.push_back(p);
                    }
                }
                f.queue.push_back(partition);
                wake.extend(f.wakers.iter_mut().filter_map(Option::take));
            }
            let deadline = now + f.wait;
            if let Some(d) = f.deadlines.get_mut(partition) {
                *d = Some(deadline);
            }
            (f.cap, wake)
        };
        wake.into_iter().for_each(std::task::Waker::wake);
        Ok(Narrowing::Wait { cap })
    }

    /// A speculative budget was lifted: restores the cap to the partition
    /// count, marks the `starting` partitions, which waited for an admission
    /// and hold no turn, starts their wait, and returns the wakers of the
    /// partitions waiting for a turn.
    pub(super) fn widen(&self, starting: &BTreeSet<usize>) -> Vec<std::task::Waker> {
        let mut f = self
            .fan_out
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        f.cap = f.holding.len();
        let deadline = tokio::time::Instant::now() + f.wait;
        for &partition in starting {
            if let Some(s) = f.starting.get_mut(partition) {
                *s = true;
            }
            if let Some(d) = f.deadlines.get_mut(partition) {
                *d = Some(deadline);
            }
        }
        f.wakers.iter_mut().filter_map(Option::take).collect()
    }

    /// `partition` gives back its turn and leaves the queue, waking every
    /// waiter to re-check. Infallible, like [`Self::clear`], because it runs
    /// on the stream's way out.
    fn release_open(&self, partition: usize) {
        let wake: Vec<std::task::Waker> = {
            let mut f = self
                .fan_out
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let was_queued = f.queue.contains(&partition);
            f.queue.retain(|&p| p != partition);
            let held = f
                .holding
                .get_mut(partition)
                .is_some_and(|h| std::mem::replace(h, false));
            if let Some(s) = f.starting.get_mut(partition) {
                *s = false;
            }
            if let Some(d) = f.deadlines.get_mut(partition) {
                *d = None;
            }
            if let Some(w) = f.wakers.get_mut(partition) {
                *w = None;
            }
            if !(held || was_queued) {
                return;
            }
            if held {
                f.releases += 1;
            }
            f.wakers.iter_mut().filter_map(Option::take).collect()
        };
        wake.into_iter().for_each(std::task::Waker::wake);
    }

    fn is_off(&self) -> bool {
        self.off.load(Ordering::SeqCst)
    }

    /// Claims `partition`'s slot for the stream `execute` is building.
    pub(super) fn register(&self, partition: usize) -> DFResult<()> {
        let flag = self.registered.get(partition).ok_or_else(|| {
            DataFusionError::Internal(format!(
                "logs scan partition {partition} has no prefetch slot"
            ))
        })?;
        if flag.swap(true, Ordering::SeqCst) {
            return Err(DataFusionError::Internal(format!(
                "logs scan partition {partition} executed twice"
            )));
        }
        Ok(())
    }

    fn slot(&self, partition: usize) -> DFResult<std::sync::MutexGuard<'_, PrefetchSlot>> {
        self.slots
            .get(partition)
            .ok_or_else(|| {
                DataFusionError::Internal(format!(
                    "logs scan partition {partition} has no prefetch slot"
                ))
            })?
            .lock()
            .map_err(|_| {
                DataFusionError::Internal(format!(
                    "logs scan partition {partition}'s prefetch slot lock is poisoned"
                ))
            })
    }

    /// Turns the statement's pipeline off, then drops every unconsumed
    /// prefetch of every partition, one slot at a time in index order:
    /// each is popped from the back and its segment pushed on the front of
    /// that slot's `handed_back`, so owned order is kept. Dropping a
    /// prefetch releases its fetch reservations before this returns, and
    /// its speculative admission, which its segment takes again at its turn.
    /// Returns how many were dropped.
    fn revoke_all(&self) -> DFResult<usize> {
        self.off.store(true, Ordering::SeqCst);
        let mut dropped = 0;
        // Declared before the slot guard, so returned after it is released.
        let mut shares = Vec::new();
        for partition in 0..self.slots.len() {
            let mut slot = self.slot(partition)?;
            while let Some(Prefetch {
                owned, open, share, ..
            }) = slot.prefetched.pop_back()
            {
                drop(open);
                shares.push(share);
                slot.handed_back.push_front(owned);
                dropped += 1;
            }
        }
        Ok(dropped)
    }

    /// Drops everything `partition`'s slot holds and gives back its fan-out
    /// turn. Used on the stream's way out, so it clears a poisoned slot too
    /// rather than leaving its prefetches' bytes reserved.
    fn clear(&self, partition: usize) {
        if let Some(slot) = self.slots.get(partition) {
            let left = std::mem::take(
                &mut *slot
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
            );
            drop(left);
        }
        self.release_open(partition);
    }

    /// Gives `partition`'s slot back when its stream is dropped, so a later
    /// `execute` of the same plan instance (a parent that runs its input
    /// once per iteration) claims it again. Two live streams on one slot
    /// stay refused by [`Self::register`].
    fn unregister(&self, partition: usize) {
        if let Some(flag) = self.registered.get(partition) {
            flag.store(false, Ordering::SeqCst);
        }
    }
}

/// A unit a partition under a speculative budget has taken and not opened.
pub(super) struct NextUnit {
    owned: OwnedSeg,
    /// Whether it needs no admission any more: it has one, the budget was
    /// lifted, or it is a planned unit, which the budget does not bind.
    admitted: bool,
}

/// What a partition opens next: the prefetched open whose turn has come, or
/// the unit to open now. Neither, when it is done.
type TakenUnit = (Option<Prefetch>, Option<OwnedSeg>);

/// Which open [`LogScanStream::on_open_refused`] retries.
#[derive(Clone, Copy)]
pub(super) enum Reopen {
    /// The segment's fast-path open, on the route its first open took.
    Fast,
    /// The `attrs_raw` row-path reopen, skipping the `skip` blocks of this
    /// partition's list already emitted.
    Rows { skip: usize },
}

/// Consecutive `attrs_raw`-overflow fallbacks (see
/// [`LogScanStream::consecutive_fallbacks`]) tolerated within one segment
/// before the rest of this partition's block list is committed to the row
/// path in one reopen, rather than reopening again to retry columnar. `1`:
/// the first fallback still gets a columnar retry (the sparse case, where a
/// single overflowing block among clean ones is common and worth resuming
/// columnar for), but a second fallback immediately after it -- with no
/// clean columnar block in between -- escalates. This bounds each run of
/// consecutive overflowing blocks to `MAX_CONSECUTIVE_ATTR_RAW_FALLBACKS + 1`
/// reopens; a clean block resets the count, so a segment whose overflowing
/// blocks are separated by clean ones can reopen once per such run.
const MAX_CONSECUTIVE_ATTR_RAW_FALLBACKS: usize = 1;

pub(super) enum LogScanState {
    /// Awaiting the shared per-segment block plan (ADR-0102). Once it resolves,
    /// this partition's owned `(segment, block-index-list)` work is computed and
    /// the stream advances to draining.
    Planning(CountsFuture),
    /// Advance to the next owned segment of this partition, or finish.
    NextSegment,
    /// Awaiting one owned segment's GET and prune (restricted to this
    /// partition's block-index list).
    Opening(OpenFuture),
    /// Draining one segment's surviving blocks through the columnar fast path
    /// (ADR-0099 decision 2). Entered when the scan is statically eligible, and
    /// re-entered (issue #1769) once [`LogScanState::RowFallbackBlock`] has
    /// taken the one block that carried an `attrs_raw` overflow page, so only
    /// that block runs the row path instead of the rest of the segment.
    Columnar(Box<LogSegmentScan>),
    /// Draining one segment's surviving blocks through the row path: each
    /// block comes out of [`LogSegmentScan::next_row_block`] owned and
    /// [`build_row_batch`] builds its batches from the decoded columns with
    /// no per-row record (ADR-2773 decision 4). Taken by a scan that is
    /// statically ineligible for the columnar fast path, OR handed the
    /// still-open scan by [`LogScanState::RowFallbackBlock`] once a segment
    /// has hit [`MAX_CONSECUTIVE_ATTR_RAW_FALLBACKS`] consecutive `attrs_raw`
    /// fallbacks, committing the rest of this partition's block list to the
    /// row path in one reopen instead of retrying columnar block by block.
    /// Never carries a `skip`: a fallback reopen needs one only while it is
    /// still resuming columnar, which is `RowFallbackBlock`'s job.
    Rows(Box<LogSegmentScan>),
    /// Re-opening the current segment to restart it on the row path after a
    /// block turned out to carry an `attrs_raw` overflow page. The re-opened
    /// scan is given the SAME block-index list this partition owns for the
    /// segment (ADR-0102), so `skip` is a position within that list: the number
    /// of this partition's blocks already fully emitted (columnar, or by an
    /// earlier `RowFallbackBlock`). Ready, it becomes
    /// [`LogScanState::RowFallbackBlock`], never `Rows`: this state exists only
    /// for the `attrs_raw` fallback.
    ReopenRows {
        fut: OpenFuture,
        skip: usize,
    },
    /// The re-opened row scan from [`LogScanState::ReopenRows`]: drain and
    /// discard `skip` blocks (already emitted columnar or by an earlier
    /// fallback, so re-decoding them here does not re-emit a row), then take
    /// exactly the next block -- the one that carried the `attrs_raw` overflow
    /// page -- through the row path (issue #1769). That block done, the same
    /// still-open scan is handed back to [`LogScanState::Columnar`] so the
    /// blocks after it keep decoding columnar instead of falling the rest of
    /// the segment to rows -- unless this is this segment's
    /// [`MAX_CONSECUTIVE_ATTR_RAW_FALLBACKS`]-th consecutive fallback with no
    /// clean columnar block in between, in which case it is handed to
    /// [`LogScanState::Rows`] instead, committing the rest of
    /// the block list to the row path with no further reopen. A block-index
    /// list this partition owns is never touched by another partition's
    /// fallback (ADR-0102), so this reopen cannot race one.
    RowFallbackBlock {
        scan: Box<LogSegmentScan>,
        skip: usize,
    },
    /// The current segment's retried fast-path open was refused by the fetch
    /// memory budget while sibling partitions held opens of their own
    /// ([`LogScanStream::on_open_refused`], issue #3899). Waits, holding no
    /// open, for this partition's turn under the statement's narrowed
    /// fan-out, then issues `reopen` again. `refused` is returned if the turn
    /// does not come within [`NARROWED_ADMISSION_WAIT`].
    Narrowed {
        refused: DataFusionError,
        reopen: Reopen,
    },
    /// One columnar block's decode and Arrow build, running as a read-gate
    /// job that owns the scan (ADR-1702 decision 7). Resolved, the scan goes
    /// back to [`LogScanState::Columnar`] with the block's outcome in
    /// [`LogScanStream::decoded`].
    DecodingColumnar {
        job: ColumnarJobFuture,
        /// When the job was submitted, so `decode_build_elapsed` includes the
        /// wait for a gate permit.
        started: Instant,
    },
    /// One row-path block decoding on the read gate through
    /// [`LogSegmentScan::next_row_block_on_gate`]. Resolved, the scan goes back
    /// to the state `resume` names with the block in
    /// [`LogScanStream::decoded`].
    DecodingRows {
        job: RowJobFuture,
        resume: RowResume,
        started: Instant,
    },
    Done,
}

type ColumnarJobFuture = Pin<
    Box<
        dyn Future<
                Output = Result<
                    (Box<LogSegmentScan>, MemoryReservation, ColumnarStep),
                    CpuGateError,
                >,
            > + Send,
    >,
>;

type RowJobFuture = Pin<
    Box<
        dyn Future<
                Output = (
                    Box<LogSegmentScan>,
                    Option<usize>,
                    DFResult<Option<RowBlock>>,
                ),
            > + Send,
    >,
>;

/// The row-path state a [`LogScanState::DecodingRows`] job returns its scan
/// to.
#[derive(Clone, Copy)]
pub(super) enum RowResume {
    Rows,
    FallbackBlock { skip: usize },
}

/// A block a gate job decoded, taken by the state the job resumed.
pub(super) enum Decoded {
    Columnar(ColumnarStep),
    Rows {
        /// The block's whole-object index, read before the decode.
        block: Option<usize>,
        next: DFResult<Option<RowBlock>>,
    },
}

/// What [`LogScanStream::next_row_block`] did.
enum RowNext {
    /// The block's whole-object index, read before the decode, and the block.
    Ready(Option<usize>, Box<DFResult<Option<RowBlock>>>),
    /// The decode went to the read gate; the state is now
    /// [`LogScanState::DecodingRows`].
    Submitted,
    Failed(DataFusionError),
}

/// One columnar block's outcome, owned, so the view (which borrows the scan)
/// is dropped before the stream's state or reservation is touched.
pub(super) enum ColumnarStep {
    Exhausted(ScanStats),
    /// A block carrying an `attrs_raw` overflow page (or, only defensively,
    /// an unexpected pending erasure): fall the rest of this segment back to
    /// the row path.
    Fallback,
    /// A clean block's built batches (possibly empty for a block with no
    /// surviving row). The decoded block itself, which stays resident behind
    /// the reader while those batches drain, is charged by
    /// [`ColumnarBlockJob::run`].
    Held {
        batches: Vec<RecordBatch>,
    },
    /// A decode or build error, carried out of the view's borrow.
    Failed(DataFusionError),
}

/// Everything one columnar block's decode and build read besides the scan,
/// owned so the two can run together as one read-gate job.
struct ColumnarBlockJob {
    /// The build schema and projection ([`LogsScanExec::build_schema`]).
    schema: SchemaRef,
    projection: Arc<Vec<usize>>,
    /// The scan's row filter, run on each built batch inside the job, and
    /// [`BlockMetrics::rows_dropped_by_row_filter`], which it adds to.
    row_filters: Option<Arc<BoundRowFilters>>,
    rows_dropped_by_row_filter: Count,
    /// [`BlockMetrics::rows_consumed`], which the job adds the decoded
    /// block's rows to.
    rows_consumed: Count,
    declared: Arc<Vec<DeclaredColumn>>,
    attr_keys: Arc<Vec<String>>,
    full_len: usize,
    /// The segment field of the block's row refs.
    segment: usize,
    /// The block's surviving-block position for its row refs, from
    /// [`block_index`]; consulted only when a block is decoded.
    block: DFResult<Option<usize>>,
    /// The scan's shared-dictionary values ([`LogScanStream::str_values`]).
    str_values: SharedStrValuesCache,
    /// [`BlockMetrics::str_cells_validated`], which the build adds its
    /// plain-page validations to.
    str_cells_validated: Count,
    /// The object's key and the partition's [`BlockMetrics::body_fallback`],
    /// for the body columns the build reads from body text.
    object: String,
    body_fallback: BodyFallback,
    /// Panic inside the gate job instead of running it.
    #[cfg(test)]
    panic_for_test: bool,
}

impl ColumnarBlockJob {
    /// Decodes `scan`'s next block and builds its batches.
    ///
    /// `resident` is the charge for the block the reader held before this
    /// call. The decode frees that block, so the charge is resized to the
    /// block it decoded as soon as the decode returns, and freed when it
    /// decoded none.
    fn run(self, scan: &mut LogSegmentScan, resident: &MemoryReservation) -> ColumnarStep {
        match scan.next_block_columnar() {
            Ok(ColumnarBlockOutcome::Exhausted) => {
                resident.free();
                ColumnarStep::Exhausted(scan.stats())
            }
            // The fast path is only entered with no erasure, so this is
            // unreachable in practice; fall back rather than risk serving an
            // erased record columnar.
            Ok(ColumnarBlockOutcome::ErasurePending) => {
                resident.free();
                ColumnarStep::Fallback
            }
            Ok(ColumnarBlockOutcome::Block(view)) => {
                // Columns served from the decoded-column cache are charged by
                // their entries' reservations, not again here (ADR-3326).
                if let Err(e) = resident.try_resize(view.resident_charge_bytes()) {
                    return ColumnarStep::Failed(e);
                }
                if view.has_attrs_raw_page() {
                    return ColumnarStep::Fallback;
                }
                self.rows_consumed.add(view.record_count());
                let built = self.block.and_then(|block| {
                    build_columnar_batches(
                        &view,
                        &self.schema,
                        &self.projection,
                        &self.declared,
                        &self.attr_keys,
                        self.full_len,
                        block.map(|block| RowRefRange {
                            segment: self.segment,
                            block,
                            first_row: 0,
                        }),
                        &self.str_values,
                        &self.str_cells_validated,
                        &self.object,
                        &self.body_fallback,
                    )
                });
                let filtered = built.and_then(|batches| match &self.row_filters {
                    Some(filters) => {
                        filter_batches(filters, batches, &self.rows_dropped_by_row_filter)
                    }
                    None => Ok(batches),
                });
                match filtered {
                    Ok(batches) => ColumnarStep::Held { batches },
                    Err(e) => ColumnarStep::Failed(e),
                }
            }
            Err(e) => {
                resident.free();
                ColumnarStep::Failed(SqlError::from(e).into())
            }
        }
    }
}

/// `job` on `gate` as one [`ReadSite::LogBlock`] job: the block's decode and
/// its Arrow build both leave the runtime worker, and the scan comes back
/// with the outcome. `resident`, the charge for the block the scan's reader
/// holds, goes with it, so a job waiting for a permit keeps that block
/// charged until its decode frees it, and a job that never hands the scan
/// back drops the charge with the scan.
fn columnar_block_on_gate(
    gate: Arc<ReadGate>,
    size: JobSize,
    mut scan: Box<LogSegmentScan>,
    job: ColumnarBlockJob,
    resident: MemoryReservation,
) -> ColumnarJobFuture {
    Box::pin(async move {
        gate.run(ReadSite::LogBlock, size, move || {
            #[cfg(test)]
            assert!(!job.panic_for_test, "injected columnar block job panic");
            let step = job.run(&mut scan, &resident);
            (scan, resident, step)
        })
        .await
    })
}

/// Object keys whose next columnar block job panics on the gate. Keyed by
/// object so a test arming it leaves every other test's scan alone.
#[cfg(test)]
static PANIC_NEXT_COLUMNAR_JOB: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

/// Whether the next columnar block job over `key` panics, consuming the
/// arming.
#[cfg(test)]
fn take_columnar_job_panic(key: &str) -> bool {
    PANIC_NEXT_COLUMNAR_JOB
        .lock()
        .is_ok_and(|mut keys| match keys.iter().position(|k| k == key) {
            Some(i) => {
                keys.swap_remove(i);
                true
            }
            None => false,
        })
}

/// The row path's next block on the read gate, the scan returned with it.
/// `erasure` is the pending set [`build_row_batch`] applies to its rows.
fn row_block_on_gate(
    mut scan: Box<LogSegmentScan>,
    erasure: Arc<Vec<ErasurePredicate>>,
) -> RowJobFuture {
    Box::pin(async move {
        let block = scan.next_block_index();
        let next = row_block(scan.next_row_block_on_gate(&erasure).await);
        (scan, block, next)
    })
}

/// The row-block exit's outcome as the row path consumes it. A refusal for
/// an unapplied erasure is an internal error: the scan passes the same set it
/// built its fetch query from.
fn row_block(outcome: Result<RowBlockOutcome, LogFetchError>) -> DFResult<Option<RowBlock>> {
    match outcome.map_err(SqlError::from)? {
        RowBlockOutcome::Block(block) => Ok(Some(block)),
        RowBlockOutcome::Exhausted => Ok(None),
        RowBlockOutcome::ErasureUnapplied => Err(DataFusionError::Internal(
            "the row-block exit refused the scan's erasure predicate set".into(),
        )),
    }
}

/// A columnar block job that failed on the gate, classified the way the
/// fetcher classifies its own gated block decodes: a panic is the decode's
/// failure, a job that never ran is transient.
fn log_block_gate_failed(key: &str, err: CpuGateError) -> DataFusionError {
    let fetch = match err {
        CpuGateError::Panicked => LogFetchError::Corrupt {
            key: key.to_string(),
            source: LogSegError::Corrupted(format!("read CPU gate: {err}")),
        },
        CpuGateError::Cancelled | CpuGateError::Closed => LogFetchError::Store {
            key: key.to_string(),
            source: StoreError::Transient(format!("read CPU gate: {err}")),
        },
    };
    SqlError::from(fetch).into()
}

/// The block currently being drained into output batches, and the form it is
/// held in. The charge tracked by [`LogScanStream::held`] covers the records or
/// batches of whichever variant is live; on the columnar path the decoded block
/// behind them is charged separately, in `LogScanStream::resident`.
pub(super) enum Pending {
    /// Nothing held.
    None,
    /// Row path: the decoded block, its surviving rows drained `BATCH_ROWS` at
    /// a time from `pos` ([`build_row_batch`]).
    Rows(Box<RowsPending>),
    /// Columnar fast path: the block's already-built output batches, emitted one
    /// per poll. Built whole from the [`ColumnarBlockView`] so the view (which
    /// borrows the scan) is dropped before the next block is decoded. The
    /// decoded block itself is still resident behind the reader until then; it
    /// is charged in `LogScanStream::resident`, not in the charge for these
    /// batches. Each batch carries its own charge ([`columnar_charges`]).
    Batches(VecDeque<(RecordBatch, usize)>),
}

/// A row-path block being drained ([`Pending::Rows`]).
pub(super) struct RowsPending {
    block: RowBlock,
    /// The next surviving row to build.
    pos: usize,
    /// Rows already emitted, after erasure: the row-ref position of the next
    /// kept row.
    kept: usize,
    /// The block's decoded stream attributes, charged into `held` as each is
    /// decoded and released with the block.
    streams: StreamAttrsCache,
    /// The object key, for attributing a corrupt `attrs_raw` cell.
    key: String,
}

/// The address a run of consecutive output rows carries in the synthetic
/// row-ref column (ADR-0774): the block they were decoded from, plus the
/// surviving-row position of the first of them.
///
/// `segment` is a position in the snapshot's segment list, `block` a position
/// in that segment's surviving-block list for this query, and `first_row` a
/// position in that block's surviving-row list. All three are cursor state the
/// scan already has; nothing is decoded to produce them.
#[derive(Clone, Copy)]
pub(super) struct RowRefRange {
    pub(super) segment: usize,
    pub(super) block: usize,
    pub(super) first_row: usize,
}

/// The surviving-block index of a just-decoded block, or `None` when the scan
/// emits no row refs (ADR-0774).
///
/// `decoded_block` is the whole-object block index the scan itself named as the
/// next block to decode, read before the decode
/// ([`LogSegmentScan::next_block_index`]), not a position into a
/// separately-tracked owned-block list: resolving a row-ref from the scan's
/// own drain order, rather than from a cursor counted alongside it, means a
/// list that has drifted out of step with the scan's actual blocks cannot
/// silently stamp the wrong row-ref (issue #2417). `survivors` is the
/// segment's whole surviving-block list; a row-ref carries a block's position
/// in it, not its whole-object index.
///
/// An unplanned segment ([`PlanCounts::unplanned`]) passes the survivor list
/// its own open pruned to, so it resolves like a planned one.
///
/// The whole-segment fast path has no plan-phase survivor list. When its query
/// carries a prune or content list (only `NumNotEq` and `TraceIdPresent` prune
/// arms and `Contains` and `BodyMatch` content arms reach it,
/// `route_predicate_free`), the open's
/// own survivor list is passed, so it resolves like an unplanned segment.
/// Otherwise it passes `None`, and late materialization resolves the row-ref
/// as a position among the blocks its own reopen keeps. The two agree only while the open has pruned no block
/// before this one, so the decoded block must equal `cursor`, the block's
/// position in this scan's drain. A block that follows one the open pruned
/// (its skip index disagreeing with the catalog's bounds) fails with a typed
/// `Corrupted` error naming `key` rather than stamping a row-ref that would
/// resolve to another block.
///
/// A free function rather than a method because the columnar drain calls it
/// while the block cursor holds a mutable borrow of the stream's state field.
fn block_index(
    row_refs: bool,
    survivors: Option<&[usize]>,
    decoded_block: Option<usize>,
    cursor: usize,
    key: &str,
) -> DFResult<Option<usize>> {
    if !row_refs {
        return Ok(None);
    }
    let owned = decoded_block.ok_or_else(|| {
        DataFusionError::Internal(
            "row-ref requested but the scan has not decoded a block yet".into(),
        )
    })?;
    let Some(survivors) = survivors else {
        if owned != cursor {
            return Err(SqlError::from(LogFetchError::Corrupt {
                key: key.to_string(),
                source: LogSegError::Corrupted(format!(
                    "segment survivor mismatch: whole-segment open decoded block {owned} \
                     at drain position {cursor}"
                )),
            })
            .into());
        }
        return Ok(Some(owned));
    };
    survivors.binary_search(&owned).map(Some).map_err(|_| {
        DataFusionError::Internal(format!(
            "owned block {owned} is not among the segment's surviving blocks"
        ))
    })
}

/// The row-ref column for `rows` consecutive rows starting at `range`.
pub(super) fn row_ref_array(range: RowRefRange, rows: usize) -> DFResult<ArrayRef> {
    row_ref_array_at(range, 0..rows)
}

/// [`row_ref_array`] for the rows at `positions` past `range.first_row`.
pub(super) fn row_ref_array_at(
    range: RowRefRange,
    positions: impl ExactSizeIterator<Item = usize>,
) -> DFResult<ArrayRef> {
    let mut packed = Vec::with_capacity(positions.len());
    for i in positions {
        packed.push(
            RowRef {
                segment: range.segment,
                block: range.block,
                row: range.first_row + i,
            }
            .pack()?,
        );
    }
    Ok(Arc::new(UInt64Array::from(packed)))
}

impl LogScanStream {
    /// Publish one timeline point for the segment being drained: `name` at the
    /// current offset from the exec's origin, labelled with the segment's
    /// snapshot ordinal so a reader can line the partitions up on one clock.
    fn mark_segment(&self, name: &'static str) {
        self.mark_segment_at(self.current_seg_ordinal, name);
    }

    /// [`Self::mark_segment`] for the segment at snapshot ordinal `ordinal`,
    /// which a prefetched open reaches before it is the current segment.
    fn mark_segment_at(&self, ordinal: usize, name: &'static str) {
        if !self.segment_timing {
            return;
        }
        MetricBuilder::new(&self.metrics)
            .with_new_label("segment", ordinal.to_string())
            .subset_time(name, self.partition)
            .add_elapsed(self.origin);
    }

    /// Issue the ranged opens of this partition's next owned segments, in
    /// owned order, into its slot of the statement's [`PrefetchPool`], until
    /// [`Self::prefetch_share`] opens are held counting the current one
    /// (ADR-2414 decision A2). Only behind a ranged current segment, only
    /// while the next owned segment is itself a ranged open (the first
    /// whole-object segment stays in `work` and opens sequentially at its
    /// turn), and never once a revocation has turned the statement's
    /// pipeline off.
    ///
    /// On a full drain (issue #5335) the next segments come from the shared
    /// queue once `work` is empty: the queue's head is claimed only while
    /// the queue holds more segments than the round has partitions and the
    /// head is a ranged open, both tested and the head taken under the
    /// queue's one lock. The last partitions-many segments are left for
    /// partitions to take when they need their next one, so every partition
    /// gets a first segment and a prefetch never takes work an idle
    /// partition could start. A claimed segment then belongs to this
    /// partition exactly as an owned one does. A whole-object head stays in
    /// the queue for whichever partition takes it next.
    ///
    /// A full drain with a [`DrainRoute`] claims nothing until its route is
    /// decided: the skipped partition's waker is registered with the route,
    /// and [`Self::resume_read_ahead`] tops up after the decision wakes it.
    /// Once the decision is whole objects [`Self::routes_ranged`] opens every
    /// later segment whole, so there is no ranged head to claim.
    ///
    /// Under a speculative budget each claim takes its admission first. One
    /// the budget has no room for is held back, and [`Self::resume_read_ahead`]
    /// tops up once the lift wakes the partition.
    fn top_up_prefetch(&mut self, cx: &mut Context<'_>) -> DFResult<()> {
        self.read_ahead_held = false;
        if !self.current_by_chunk || self.prefetch_pool.is_off() {
            return Ok(());
        }
        if let Some(route) = self.drain_route() {
            match route.poll_decision(self.partition, cx) {
                Some(DrainDecision::PerSegment) => {}
                Some(DrainDecision::Whole) => return Ok(()),
                None => {
                    self.read_ahead_held = true;
                    return Ok(());
                }
            }
        }
        loop {
            if let Some(next) = self.work.front()
                && !self.ctx.open_by_column_chunk(&next.seg)
            {
                break;
            }
            let ordinal = {
                let mut slot = self.prefetch_pool.slot(self.partition)?;
                // Re-read under the lock: a revoker sets `off` before it
                // drains this slot, so nothing pushed here outlives a drain.
                if self.prefetch_pool.is_off() || slot.prefetched.len() + 1 >= self.prefetch_share {
                    break;
                }
                let share = match (&self.admission, self.work.front()) {
                    (Some(admission), Some(next)) => {
                        match admission.poll_read_ahead(self.partition, next.seg.object_size, cx) {
                            Poll::Ready(share) => share,
                            Poll::Pending => {
                                self.read_ahead_held = true;
                                break;
                            }
                        }
                    }
                    _ => None,
                };
                let next = match self.work.pop_front() {
                    Some(next) => Some(next),
                    None => match (self.queue.as_ref(), self.round.as_ref()) {
                        (Some(queue), Some(round)) => queue
                            .take_next_if(round.partitions(), |next| {
                                self.ctx.open_by_column_chunk(&next.seg)
                            }),
                        _ => None,
                    },
                };
                let Some(next) = next else {
                    break;
                };
                let ordinal = next.ordinal;
                let open = open_segment_fast(
                    Arc::clone(&self.ctx),
                    next.seg.clone(),
                    true,
                    None,
                    self.unit_handle(UnitKind::Other),
                );
                slot.prefetched.push_back(Prefetch {
                    owned: next,
                    issued: Instant::now(),
                    open: PrefetchOpen::InFlight(open),
                    share,
                });
                ordinal
            };
            self.mark_segment_at(ordinal, "seg_open_start_offset");
        }
        self.drive_prefetches(cx)
    }

    /// The full drain's shared route decision, on a drain that has one.
    fn drain_route(&self) -> Option<&Arc<DrainRoute>> {
        self.queue.as_ref().and_then(|queue| queue.route())
    }

    /// Whether the whole-segment fast path opens `seg`, taken now, ranged:
    /// [`PartitionCtx::open_by_column_chunk`]'s answer, unless the full
    /// drain's sample decided for whole objects ([`DrainRoute`]). That
    /// decision holds under a `trace_id IS NOT NULL` conjunct too: the
    /// whole-object open drops the blocks with no `trace_id` page from the
    /// PAGE_DIR in the bytes it read, before any decode.
    fn routes_ranged(&self, seg: &SegmentRef) -> bool {
        self.ctx.open_by_column_chunk(seg)
            && self
                .drain_route()
                .is_none_or(|route| route.decision() != Some(DrainDecision::Whole))
    }

    /// Tops up read-ahead behind a segment already being drained, when an
    /// earlier top-up was skipped because the drain's route was undecided or
    /// the speculative budget had no room.
    /// An open still pending is topped up by its own poll, after it.
    fn resume_read_ahead(&mut self, cx: &mut Context<'_>) -> DFResult<()> {
        let draining = matches!(
            self.state,
            LogScanState::Columnar(_)
                | LogScanState::Rows(_)
                | LogScanState::DecodingColumnar { .. }
                | LogScanState::DecodingRows { .. }
                | LogScanState::ReopenRows { .. }
                | LogScanState::RowFallbackBlock { .. }
        );
        if self.read_ahead_held && draining {
            self.top_up_prefetch(cx)
        } else {
            Ok(())
        }
    }

    /// Poll every in-flight prefetched open in this partition's slot once,
    /// keeping each result until its segment's turn. A pending open has
    /// registered `cx`'s waker, so the stream is polled again when it can
    /// make progress.
    fn drive_prefetches(&mut self, cx: &mut Context<'_>) -> DFResult<()> {
        let mut ready = Vec::new();
        {
            let mut slot = self.prefetch_pool.slot(self.partition)?;
            for prefetch in slot.prefetched.iter_mut() {
                if let PrefetchOpen::InFlight(fut) = &mut prefetch.open
                    && let Poll::Ready(opened) = fut.as_mut().poll(cx)
                {
                    prefetch.open = PrefetchOpen::Ready {
                        opened: Box::new(opened),
                        at: Instant::now(),
                    };
                    ready.push(prefetch.owned.ordinal);
                }
            }
        }
        for ordinal in ready {
            self.mark_segment_at(ordinal, "seg_open_ready_offset");
        }
        Ok(())
    }

    /// Moves the segments a revocation handed back to this partition to the
    /// front of its work, in owned order.
    fn reclaim_handed_back(&mut self) -> DFResult<()> {
        let mut slot = self.prefetch_pool.slot(self.partition)?;
        while let Some(owned) = slot.handed_back.pop_back() {
            self.work.push_front(owned);
        }
        Ok(())
    }

    /// The next owned segment's prefetched open, if its turn has come with
    /// one in this partition's slot. Segments a revocation handed back are
    /// moved to the front of `work` first, under the same lock, so none is
    /// skipped by a revocation landing between the two reads.
    fn take_next_prefetch(&mut self) -> DFResult<Option<Prefetch>> {
        let mut slot = self.prefetch_pool.slot(self.partition)?;
        if slot.handed_back.is_empty() {
            return Ok(slot.prefetched.pop_front());
        }
        while let Some(owned) = slot.handed_back.pop_back() {
            self.work.push_front(owned);
        }
        Ok(None)
    }

    /// Publishes the full drain's shared queue (issue #5335) if this stream
    /// is a member of a fast-path round and has not yet asked for it. The
    /// round's first caller publishes [`full_drain_units`]; every other
    /// member gets the same queue. When the fetcher's projection break-even
    /// came from the store cost profile the queue carries a [`DrainRoute`],
    /// whose sample is the first ranged-routed segments of the queue, as many
    /// as the round has partitions.
    fn publish_drain_queue(&mut self) {
        if !self.fast_whole_segment || self.queue.is_some() {
            return;
        }
        let Some(round) = self.round.as_ref() else {
            return;
        };
        let segments = &self.segments;
        let (ts_min, ts_max) = (self.ctx.query.ts_min_ns, self.ctx.query.ts_max_ns);
        self.queue = Some(round.queue_with(|| {
            let units = full_drain_units(segments, ts_min, ts_max);
            if self.ctx.fetcher.projection_break_even_bytes().is_none() {
                return UnitQueue::new(units);
            }
            let sample = units
                .iter()
                .filter(|unit| self.ctx.open_by_column_chunk(&unit.seg))
                .take(round.partitions())
                .map(|unit| unit.ordinal);
            let route = Arc::new(DrainRoute::new(sample, round.partitions()));
            UnitQueue::with_route(units, route)
        }));
    }

    /// Whether this partition has another fast-path segment to open: one in
    /// its work, one left in the full drain's shared queue, or one its slot
    /// holds as a prefetch or as a segment a revocation handed back.
    fn has_owned_next(&self) -> DFResult<bool> {
        if !self.work.is_empty() || self.queue.as_ref().is_some_and(|queue| !queue.is_empty()) {
            return Ok(true);
        }
        let slot = self.prefetch_pool.slot(self.partition)?;
        Ok(!(slot.prefetched.is_empty() && slot.handed_back.is_empty()))
    }

    /// The next unit of a scan under no speculative budget: a prefetched
    /// open whose turn has come, or a unit to open now, or neither when the
    /// partition is done.
    fn poll_next_unit(&mut self, cx: &mut Context<'_>) -> DFResult<Poll<TakenUnit>> {
        // A fast-path segment is opened on a turn of the statement's fan-out
        // (issue #3899), granted at once unless a refused open narrowed it.
        if self.fast_whole_segment {
            // The fast path usually never enters `Planning`, so a full drain
            // publishes its queue at its first take.
            self.publish_drain_queue();
            if self.has_owned_next()? && self.poll_turn(cx)?.is_pending() {
                return Ok(Poll::Pending);
            }
        }
        if let Some(prefetch) = self.take_next_prefetch()? {
            return Ok(Poll::Ready((Some(prefetch), None)));
        }
        Ok(Poll::Ready((None, self.take_unit())))
    }

    /// [`Self::poll_next_unit`] under a speculative budget: the unit first,
    /// then its admission, then the turn, so a partition waiting for an
    /// admission holds no turn a refused open could wait for. The unit it
    /// took stays its own in [`Self::next_unit`] while it waits. A
    /// prefetched open has its admission and stays in its slot, where a
    /// revocation reaches it, until the turn.
    fn poll_admitted_unit(&mut self, cx: &mut Context<'_>) -> DFResult<Poll<TakenUnit>> {
        loop {
            self.reclaim_handed_back()?;
            if self.next_unit.is_none()
                && self
                    .prefetch_pool
                    .slot(self.partition)?
                    .prefetched
                    .is_empty()
            {
                let Some(owned) = self.take_unit() else {
                    return Ok(Poll::Ready((None, None)));
                };
                let admitted = !(self.fast_whole_segment || owned.unplanned);
                self.next_unit = Some(NextUnit { owned, admitted });
            }
            if let (Some(unit), Some(admission)) = (&mut self.next_unit, &self.admission)
                && !unit.admitted
            {
                match admission.poll_admit(self.partition, unit.owned.seg.object_size, cx) {
                    Poll::Ready(share) => {
                        unit.admitted = true;
                        self.current_share = share;
                    }
                    Poll::Pending => return Ok(Poll::Pending),
                }
            }
            if self.fast_whole_segment && self.poll_turn(cx)?.is_pending() {
                return Ok(Poll::Pending);
            }
            if let Some(unit) = self.next_unit.take() {
                return Ok(Poll::Ready((None, Some(unit.owned))));
            }
            if let Some(prefetch) = self.take_next_prefetch()? {
                return Ok(Poll::Ready((Some(prefetch), None)));
            }
            // A sibling's refused open revoked the prefetch during the wait
            // for the turn. Its segment needs an admission again, which is
            // not waited for with a turn held.
            self.prefetch_pool.release_open(self.partition);
        }
    }

    /// The next unit of this partition's work, or of the shared queue.
    fn take_unit(&mut self) -> Option<OwnedSeg> {
        match self.work.pop_front() {
            Some(owned) => Some(owned),
            None => self.queue.as_ref().and_then(|queue| queue.take_next()),
        }
    }

    /// Waits for this partition's turn to open a fast-path segment. A wait
    /// that runs out admits it anyway: it was not refused, and its open meets
    /// the budget as any open does.
    fn poll_turn(&mut self, cx: &mut Context<'_>) -> DFResult<Poll<()>> {
        Ok(match self.poll_admission(cx)? {
            Poll::Ready(turn) => {
                if !turn {
                    self.prefetch_pool.force_admit(self.partition)?;
                }
                Poll::Ready(())
            }
            Poll::Pending => Poll::Pending,
        })
    }

    /// Handles a refused current open on the whole-segment fast path: a first
    /// open, a consumed prefetch ([`Reopen::Fast`]), or the `attrs_raw`
    /// row-path reopen ([`Reopen::Rows`]).
    ///
    /// The fetch memory budget is process-wide, so the bytes that refused
    /// the open may be held by prefetches of any partition of the statement.
    /// On a fetch memory refusal this turns the statement's pipeline off,
    /// drops every unconsumed prefetch of every partition
    /// ([`PrefetchPool::revoke_all`]; each segment goes back to the front of
    /// its owner's work, in owned order), moves this partition's own handed
    /// back segments into its work, and retries the refused open once, at
    /// once, on the same route and, for the row-path reopen, with the same
    /// `skip`. It waits for no other stream: the bytes are released by the
    /// drop itself. Any other error and any error off the fast path are
    /// returned untouched.
    ///
    /// A refusal of the retry is the statement's own fan-out at work when
    /// sibling partitions still hold current opens (issue #3899): their
    /// bytes come back as each finishes its segment. The statement's fan-out
    /// is then narrowed ([`PrefetchPool::narrow`]): at most as many
    /// partitions as held an open at that moment hold one at a time, until
    /// the lift of a speculative budget restores the partition count, and
    /// this partition waits, at the front of the queue, for the next turn
    /// ([`LogScanState::Narrowed`]) before it issues the open again. Only the
    /// order and concurrency of the opens change, never what they read. When
    /// no sibling holds an open, the retry is issued again at once if one
    /// finished since the refused open was issued. Failing that, partitions
    /// waiting for a speculative admission get one by the lift of the budget.
    /// While partitions a lift released have yet to take a turn, and their
    /// wait is within [`NARROWED_ADMISSION_WAIT`], this partition queues
    /// behind them instead and they count beside the holders. Otherwise the
    /// refusal is returned.
    ///
    /// The property this gives: within one statement a current open (a first
    /// open, a consumed prefetch, or the `attrs_raw` reopen) is reported
    /// refused only when the budget refused it while no other partition of
    /// the statement held a current open or a prefetch and none was waiting
    /// for a speculative admission or, within its bound, for its first turn
    /// after the lift, or when its narrowed turn did not come within
    /// [`NARROWED_ADMISSION_WAIT`]. One case is not covered: a sibling that
    /// held the bytes, was refused too and stopped holding before this
    /// refusal was handled is not seen as a release. Across
    /// statements the budget stays fail-fast: another statement's opens can
    /// hold the bytes, and that refusal is typed and reported like any
    /// contended reservation.
    fn on_open_refused(&mut self, e: DataFusionError, reopen: Reopen) -> DFResult<()> {
        if !(self.fast_whole_segment && is_fetch_memory_refusal(&e)) {
            return Err(e);
        }
        if self.retrying {
            return self.narrow_after_refusal(e, reopen);
        }
        if self.current_seg.is_none() {
            return Err(e);
        }
        let dropped = self.prefetch_pool.revoke_all()?;
        self.reclaim_handed_back()?;
        self.retrying = true;
        self.blocks.prefetch_revocations.add(dropped);
        self.blocks.prefetch_memory_reopens.add(1);
        tracing::debug!(
            partition = self.partition,
            segment = self.current_seg_ordinal,
            dropped,
            error = %e,
            "open refused by the fetch memory budget; dropped the statement's \
             prefetches and retrying once"
        );
        self.reissue(reopen)
    }

    /// The retried open was refused too: narrow the statement's fan-out and
    /// wait for a turn, retry at once, or return `e`
    /// ([`Self::on_open_refused`]).
    fn narrow_after_refusal(&mut self, e: DataFusionError, reopen: Reopen) -> DFResult<()> {
        if self.current_seg.is_none() {
            return Err(e);
        }
        let mut narrowing = self
            .prefetch_pool
            .narrow(self.partition, self.retry_releases)?;
        // Under a speculative budget few partitions hold a turn, so the
        // siblings to wait for may be the ones waiting for an admission.
        if let (Narrowing::Alone, Some(admission)) = (&narrowing, &self.admission) {
            admission.lift_for_waiters(&self.prefetch_pool);
            narrowing = self
                .prefetch_pool
                .narrow(self.partition, self.retry_releases)?;
        }
        match narrowing {
            Narrowing::Alone => Err(e),
            Narrowing::Retry => self.reissue(reopen),
            Narrowing::Wait { cap } => {
                self.blocks.fan_out_narrowings.add(1);
                tracing::debug!(
                    partition = self.partition,
                    segment = self.current_seg_ordinal,
                    cap,
                    error = %e,
                    "retried open refused by the fetch memory budget while sibling \
                     partitions hold opens; narrowed the statement's fan-out and \
                     waiting for a turn"
                );
                self.state = LogScanState::Narrowed { refused: e, reopen };
                Ok(())
            }
        }
    }

    /// Issues the current segment's open again, the way `reopen` names, and
    /// records [`PrefetchPool::releases`] beside it for
    /// [`Self::narrow_after_refusal`].
    fn reissue(&mut self, reopen: Reopen) -> DFResult<()> {
        let Some(seg) = self.current_seg.clone() else {
            return Err(DataFusionError::Internal(
                "logs scan reissued an open with no current segment".into(),
            ));
        };
        self.retry_releases = self.prefetch_pool.releases()?;
        self.state = match reopen {
            Reopen::Fast => {
                self.open_started.get_or_insert_with(Instant::now);
                LogScanState::Opening(open_segment_fast(
                    Arc::clone(&self.ctx),
                    seg,
                    self.current_by_chunk,
                    self.sample_open.as_ref().map(SampleOpen::sink),
                    self.unit_handle(self.unit_kind()),
                ))
            }
            Reopen::Rows { skip } => {
                self.open_started = Some(Instant::now());
                LogScanState::ReopenRows {
                    fut: self.row_reopen(seg),
                    skip,
                }
            }
        };
        Ok(())
    }

    /// Polls this partition's turn to hold a current fast-path open
    /// ([`PrefetchPool::admit`]). `Ready(true)` is a turn; `Ready(false)` is
    /// a wait that reached [`NARROWED_ADMISSION_WAIT`] without one. The
    /// timer is armed only once a wait begins, so an admission granted at
    /// once, as every admission is before a narrowing, never arms it.
    fn poll_admission(&mut self, cx: &mut Context<'_>) -> DFResult<Poll<bool>> {
        if self.prefetch_pool.admit(self.partition, cx)? {
            self.admission_deadline = None;
            return Ok(Poll::Ready(true));
        }
        if self.admission_deadline.is_none() {
            let wait = self.prefetch_pool.admission_wait()?;
            self.admission_deadline = Some(Box::pin(tokio::time::sleep(wait)));
        }
        if let Some(deadline) = self.admission_deadline.as_mut()
            && deadline.as_mut().poll(cx).is_ready()
        {
            self.admission_deadline = None;
            return Ok(Poll::Ready(false));
        }
        Ok(Poll::Pending)
    }

    /// The `attrs_raw` fallback's row-path reopen of `seg`, the current
    /// segment: the route its first open took (#862) on the fast path, and on
    /// the striped route the same block-index list, survivor list, footer and
    /// directories, with the carried whole object `take()`n,
    /// so it is consumed at most once by construction.
    fn row_reopen(&mut self, seg: SegmentRef) -> OpenFuture {
        let reads = self.unit_handle(self.unit_kind());
        if self.fast_whole_segment {
            open_segment_fast(
                Arc::clone(&self.ctx),
                seg,
                self.current_by_chunk,
                None,
                reads,
            )
        } else if self.current_unplanned {
            if self.current_ranged.load(Ordering::Relaxed)
                && let Some(rule) = &self.ctx.wanted
            {
                rule.ranges_reread();
            }
            open_segment_whole(Arc::clone(&self.ctx), seg, reads)
        } else {
            open_segment_subset(
                Arc::clone(&self.ctx),
                seg,
                self.current_indices.clone(),
                self.current_survivors.clone(),
                self.current_footer.clone(),
                self.current_whole_object.take(),
                self.current_dirs.clone(),
                reads,
            )
        }
    }

    /// Whether the current segment, just reopened for one block, goes back to
    /// the columnar path and so may reopen again: not after more than
    /// [`MAX_CONSECUTIVE_ATTR_RAW_FALLBACKS`] fallbacks in a row, and not
    /// without room for the reopen in a budget the wanted-bytes rule has spent
    /// from ([`ScanBudget::may_reopen_again`]).
    fn may_fall_back_again(&self) -> bool {
        let streak = self.consecutive_fallbacks > MAX_CONSECUTIVE_ATTR_RAW_FALLBACKS;
        match &self.current_hold {
            Some(hold) if streak => {
                hold.finished_reading();
                false
            }
            Some(hold) => self.ctx.budget.may_reopen_again(hold),
            None => !streak,
        }
    }

    /// The kind the current unit's reads are reported under: read once the
    /// unit's [`Self::current_unplanned`] is set, and the same for every
    /// open of the unit, since nothing it reads changes while the unit is
    /// current. The planned arm is the condition
    /// [`BlockMetrics::threshold_units_fetched`] counts a unit on.
    fn unit_kind(&self) -> UnitKind {
        if self.fast_whole_segment {
            UnitKind::Other
        } else if self.current_unplanned {
            UnitKind::Unplanned
        } else if self.topk.is_some() {
            UnitKind::ThresholdUnit
        } else {
            UnitKind::Other
        }
    }

    /// The handle an open of a unit of `kind` is called with
    /// ([`UnitTallies::handle`]): the scan entry's own, or a child of it
    /// that charges it in the same call.
    fn unit_handle(&self, kind: UnitKind) -> QueryAccounting {
        self.unit_tallies
            .handle(kind, self.ctx.phase_accounting.scan())
    }

    /// Whether the shared plan pass already recorded the open of the segment
    /// at snapshot ordinal `ordinal` ([`PlanCounts::footer_opened`]), so this
    /// partition's open of it records none (issue #3745).
    fn plan_opened(&self, ordinal: usize) -> bool {
        self.plan_counts
            .as_ref()
            .is_some_and(|counts| counts.footer_opened(ordinal))
    }

    /// Whether this whole-segment fast-path open carries a block-level arm, so
    /// the open's survivor list, not the whole segment, is what a row ref
    /// indexes. It tests only that the prune or content list is non-empty:
    /// `route_predicate_free` is the one way onto the fast path with either,
    /// and it admits only `NumNotEq` and `TraceIdPresent` prune arms and
    /// `Contains` and `BodyMatch` content arms.
    fn fast_path_records_survivors(&self) -> bool {
        self.fast_whole_segment
            && !(self.ctx.query.prune.is_empty() && self.ctx.query.content.is_empty())
    }

    /// The surviving-block index of the block just decoded, or `None` when
    /// this scan emits no row refs. `decoded_block` is that block's
    /// whole-object index, read from the scan before it decoded the block
    /// ([`LogSegmentScan::next_block_index`]), not the cursor's position in
    /// [`Self::current_indices`] (issue #2417).
    fn current_block(&self, decoded_block: Option<usize>) -> DFResult<Option<usize>> {
        block_index(
            self.row_refs,
            self.current_survivors.as_deref().map(Vec::as_slice),
            decoded_block,
            self.block_cursor,
            self.current_seg
                .as_ref()
                .map_or("", |s| s.data_object_key.as_str()),
        )
    }

    /// Skips, undecoded, the blocks at the front of the open segment that the
    /// TopK threshold excludes (ADR-2677 decision 6, [`TsBound::excludes`]):
    /// minimum above an ascending TopK's ceiling, maximum below a descending
    /// one's floor. Called
    /// before each block decode on the `Rows` state (the `Columnar` arm does
    /// the same inline), never on `RowFallbackBlock`, whose reopened scan
    /// re-drains blocks by position.
    ///
    /// The row-ref cursor moves past the skipped blocks with the scan, so the
    /// whole-segment path's check that the decoded block sits at the drain
    /// position still holds and every later row keeps its address.
    fn skip_threshold_blocks(&mut self) {
        let Some(bound) = topk_bound(self.topk.as_ref()) else {
            return;
        };
        let (LogScanState::Columnar(scan) | LogScanState::Rows(scan)) = &mut self.state else {
            return;
        };
        let skipped = skip_excluded_blocks(scan, bound);
        self.block_cursor += skipped;
        self.blocks.blocks_skipped_by_threshold.add(skipped);
    }

    /// The row-ref address for the block just decoded (`decoded_block`, its
    /// whole-object index), and advance the cursor past it.
    fn take_block_range(&mut self, decoded_block: Option<usize>) -> DFResult<Option<RowRefRange>> {
        let range = self.current_block(decoded_block)?.map(|block| RowRefRange {
            segment: self.current_seg_ordinal,
            block,
            first_row: 0,
        });
        self.block_cursor += 1;
        self.count_unit_decoded();
        Ok(range)
    }

    /// A block of the current unit was decoded: count the unit once in
    /// [`BlockMetrics::threshold_units_decoded`] if it is one of
    /// [`BlockMetrics::threshold_units_fetched`].
    fn count_unit_decoded(&mut self) {
        if std::mem::take(&mut self.threshold_unit_undecoded) {
            self.blocks.threshold_units_decoded.add(1);
        }
    }

    /// Emit the next row-path batch out of `pending`, moving the reservation
    /// with it: the previous batch's charge is released (it is downstream's
    /// now), the new batch's charge is taken before it is handed over. The
    /// block's decoded stream attributes join its charge in `held`; each
    /// chunk's decoded `attrs_raw` entries and merge scratch are charged by
    /// [`build_row_batch`] for the length of the build.
    ///
    /// With a row filter, each chunk's filter columns are built and filtered
    /// first, and its other columns are built for the surviving rows only
    /// ([`build_row_batch_filtered`]); a chunk the filter empties builds
    /// nothing further and is skipped. `None` means the block's remaining rows
    /// all failed the filter and nothing was charged.
    fn emit_next_row_batch(&mut self) -> DFResult<Option<RecordBatch>> {
        self.reservation.shrink(std::mem::take(&mut self.emitted));
        let pending_range = self.pending_range;
        let Pending::Rows(rows) = &mut self.pending else {
            return Err(DataFusionError::Internal(
                "emit_next_row_batch called without a row block held".into(),
            ));
        };
        let RowsPending {
            block,
            pos,
            kept,
            streams,
            key,
        } = &mut **rows;
        let shape = RowBatchShape {
            schema: &self.build_schema,
            projection: &self.build_projection,
            declared: &self.declared,
            attr_keys: &self.attr_keys,
            full_len: self.full_len,
            erasure: &self.erasure,
            key,
            attrs_built: &self.blocks.attrs_rows_built,
            body_fallback: &self.blocks.body_fallback,
        };
        let batch = loop {
            if *pos >= block.len() {
                return Ok(None);
            }
            let end = (*pos + BATCH_ROWS).min(block.len());
            let streams_before = streams.charged();
            let row_refs = pending_range.map(|r| RowRefRange {
                first_row: r.first_row + *kept,
                ..r
            });
            // With a row filter, the columns it reads are built and filtered
            // first, and the rest only for the rows it keeps.
            let built = match &self.row_filters {
                None => build_row_batch(
                    block,
                    *pos,
                    end,
                    streams,
                    &shape,
                    &self.reservation,
                    row_refs,
                )
                .map(|batch| FilteredRows {
                    unerased: batch.num_rows(),
                    batch: Some(batch),
                }),
                Some(filters) => build_row_batch_filtered(
                    block,
                    *pos,
                    end,
                    streams,
                    &shape,
                    &self.reservation,
                    row_refs,
                    filters,
                    &self.blocks.rows_dropped_by_row_filter,
                ),
            };
            // Decoded stream attributes stay charged with the block, even
            // when the build fails after decoding them.
            self.held += streams.charged() - streams_before;
            let FilteredRows { batch, unerased } = built?;
            *pos = end;
            *kept += unerased;
            // `unerased` is 0 when every row of the chunk was erased.
            self.blocks.rows_consumed.add(unerased);
            if let Some(batch) = batch.filter(|b| b.num_rows() > 0) {
                break batch;
            }
        };
        let bytes = batch.get_array_memory_size();
        self.reservation.try_grow(bytes)?;
        self.emitted = bytes;
        self.blocks.rowpath_batches.add(1);
        Ok(Some(batch))
    }

    /// Emit the next columnar-path batch: pop the front pre-built batch, relabel
    /// its already-reserved bytes from `held` to `emitted`, and release the
    /// batch handed out on the previous poll. No new reservation is taken -- the
    /// block's batches were charged once in [`Self::hold_batches`], and the
    /// decoded block itself stays charged in [`Self::resident`].
    fn emit_next_columnar_batch(&mut self) -> DFResult<RecordBatch> {
        self.reservation.shrink(std::mem::take(&mut self.emitted));
        let Pending::Batches(queue) = &mut self.pending else {
            return Err(DataFusionError::Internal(
                "emit_next_columnar_batch called without columnar batches held".into(),
            ));
        };
        let Some((batch, bytes)) = queue.pop_front() else {
            return Err(DataFusionError::Internal(
                "emit_next_columnar_batch called on an empty queue".into(),
            ));
        };
        // The batch's bytes were reserved as part of `held`; moving it
        // downstream relabels that charge rather than growing or releasing it.
        self.held = self.held.saturating_sub(bytes);
        self.emitted = bytes;
        self.blocks.columnar_batches.add(1);
        Ok(batch)
    }

    /// Take ownership of one decoded block (row path), charging the pool for
    /// its decoded columns before it is held. A block with no surviving row
    /// leaves the stream to ask for the next once its charge is released.
    fn hold_block(&mut self, block: RowBlock, key: String) -> DFResult<()> {
        let bytes = block.decoded_bytes();
        self.reservation.try_grow(bytes)?;
        self.held = bytes;
        self.pending = Pending::Rows(Box::new(RowsPending {
            block,
            pos: 0,
            kept: 0,
            streams: StreamAttrsCache::new(),
            key,
        }));
        Ok(())
    }

    /// Take ownership of one block's pre-built columnar batches, charging the
    /// pool for their Arrow footprint as [`columnar_charges`] splits it
    /// ([`charge_columnar_batches`]). The decoded block they were built from
    /// is charged separately, in [`Self::resident`], and the string values
    /// arrays the scan's [`StrValuesCache`] holds by the cache, from before
    /// each was built until nothing outside the cache holds its `Arc` or the
    /// stream releases the cache ([`StrValuesCache::retain_live`]).
    ///
    /// [`Self::emit_next_columnar_batch`] moves each emitted batch's own
    /// charge from `held` to `emitted`; shared values the cache does not hold
    /// stay in `held` until [`Self::release_block`].
    fn hold_batches(&mut self, batches: Vec<RecordBatch>) -> DFResult<()> {
        let (charged, bytes) =
            charge_columnar_batches(batches, &self.str_values, &self.reservation)?;
        self.held = bytes;
        self.pending = Pending::Batches(charged);
        Ok(())
    }

    /// Drop every string values array the scan's cache holds and release
    /// their charge: the stream has nothing left to read them for, though an
    /// operator downstream may still hold some ([`StrValuesCache::clear`]).
    fn release_str_values(&mut self) {
        lock_str_values(&self.str_values).clear();
    }

    /// True when the current block still has a batch to emit.
    fn has_pending(&self) -> bool {
        match &self.pending {
            Pending::None => false,
            Pending::Rows(rows) => rows.pos < rows.block.len(),
            Pending::Batches(queue) => !queue.is_empty(),
        }
    }

    /// Drop the drained block's records or batches and release their charge,
    /// with the charge of every cached values array no batch reads any more.
    /// The columnar cursor's decoded block stays charged in
    /// [`Self::resident`] until the next decode replaces it.
    fn release_block(&mut self) {
        self.reservation.shrink(std::mem::take(&mut self.held));
        self.pending = Pending::None;
        lock_str_values(&self.str_values).retain_live();
    }

    /// The scan the state holds reported exhaustion: publish its final
    /// counters and move to the next owned segment.
    fn end_scanned_segment(&mut self) {
        if let LogScanState::Columnar(scan)
        | LogScanState::Rows(scan)
        | LogScanState::RowFallbackBlock { scan, .. } = &self.state
        {
            let stats = scan.stats();
            self.blocks.record_scan(&stats);
            if self.fast_whole_segment || self.current_unplanned {
                self.blocks.record_segment_totals(&stats);
            }
        }
        self.mark_segment("seg_done_offset");
        self.finish_segment();
    }

    /// The next block of the row-path scan the state holds: the one a
    /// [`LogScanState::DecodingRows`] job just decoded, or, with none waiting,
    /// a new decode. That decode goes to the read gate as a job when the
    /// scan's fetcher carries one, leaving the state at
    /// [`LogScanState::DecodingRows`] to return to `resume`, and runs inline
    /// otherwise. Exhaustion decodes nothing and always runs inline.
    fn next_row_block(&mut self, resume: RowResume) -> RowNext {
        match self.decoded.take() {
            Some(Decoded::Rows { block, next }) => return RowNext::Ready(block, Box::new(next)),
            Some(Decoded::Columnar(_)) => {
                return RowNext::Failed(DataFusionError::Internal(
                    "a columnar block resumed on the row path".into(),
                ));
            }
            None => {}
        }
        let (LogScanState::Rows(scan) | LogScanState::RowFallbackBlock { scan, .. }) =
            &mut self.state
        else {
            return RowNext::Failed(DataFusionError::Internal(
                "row block requested off a row-path state".into(),
            ));
        };
        // Unlike the columnar exit, the row exit hands its decoded block out
        // (`BlockScan::next_row_block`), and the previous one was released
        // when it drained, so no previous block is resident behind the reader
        // while this job waits for a permit, and there is no block charge to
        // carry into it.
        if scan.remaining_blocks() > 0 && scan.block_gate().is_some() {
            let (LogScanState::Rows(scan) | LogScanState::RowFallbackBlock { scan, .. }) =
                std::mem::replace(&mut self.state, LogScanState::Done)
            else {
                return RowNext::Failed(DataFusionError::Internal(
                    "row block requested off a row-path state".into(),
                ));
            };
            self.state = LogScanState::DecodingRows {
                job: row_block_on_gate(scan, Arc::clone(&self.erasure)),
                resume,
                started: Instant::now(),
            };
            return RowNext::Submitted;
        }
        let decode_started = Instant::now();
        let block = scan.next_block_index();
        let next = row_block(scan.next_row_block(&self.erasure));
        self.blocks.decode_build_elapsed.add_elapsed(decode_started);
        RowNext::Ready(block, Box::new(next))
    }

    /// This partition is done with the current segment: drop its handle on the
    /// segment's directories and move to the next owned segment.
    fn finish_segment(&mut self) {
        let counted = self
            .blocks
            .rows_consumed
            .value()
            .saturating_sub(self.unit_rows_base);
        self.blocks
            .rows_consumed
            .add(rows_usize(std::mem::take(&mut self.unit_rows)).saturating_sub(counted));
        self.current_dirs = None;
        self.current_hold = None;
        self.sample_open = None;
        // The segment's scan, and with it the open's fetch reservations, is
        // dropped before the turn is given back.
        self.state = LogScanState::NextSegment;
        if self.fast_whole_segment {
            self.prefetch_pool.release_open(self.partition);
        }
        // The lift goes before the share: a waiter this unit's return let in
        // would be counted against a budget that no longer applies.
        if let Some(admission) = &self.admission {
            let fan_out = self
                .fast_whole_segment
                .then_some(self.prefetch_pool.as_ref());
            admission.unit_exhausted(fan_out);
        }
        self.current_share = None;
        lock_str_values(&self.str_values).retain_live();
    }

    /// This partition has emitted its pushed `fetch` rows: stop, mid-segment
    /// if need be, and release everything the scan still holds.
    ///
    /// A scan still open is dropped here instead of running to its
    /// end-of-segment record, so its counters are published first: the decode
    /// counts as they stand (`record_scan` accumulates), and on the
    /// whole-segment fast path the segment's prune totals, which are final from
    /// the open and so are the whole segment's, not a partial count.
    fn finish_at_fetch(&mut self) {
        match std::mem::replace(&mut self.state, LogScanState::Done) {
            LogScanState::Columnar(scan)
            | LogScanState::Rows(scan)
            | LogScanState::RowFallbackBlock { scan, .. } => {
                let stats = scan.stats();
                self.blocks.record_scan(&stats);
                if self.fast_whole_segment || self.current_unplanned {
                    self.blocks.record_segment_totals(&stats);
                }
            }
            // A block job runs only once the previous block's batches or
            // records are all emitted, so no row has been emitted since the
            // last check and `fetch` cannot be reached with one in flight. Dropping it abandons the job; the scan folds its
            // accounting when it drops, with the future or with the job's
            // discarded result.
            LogScanState::Planning(_)
            | LogScanState::NextSegment
            | LogScanState::Opening(_)
            | LogScanState::ReopenRows { .. }
            | LogScanState::Narrowed { .. }
            | LogScanState::DecodingColumnar { .. }
            | LogScanState::DecodingRows { .. }
            | LogScanState::Done => {}
        }
        self.current_dirs = None;
        self.current_hold = None;
        self.work.clear();
        self.queue = None;
        self.round = None;
        self.leave_statement();
        self.release_block();
        self.resident.free();
        self.release_str_values();
    }

    /// Leaves the statement's fan-out and the scan's speculative budget, on
    /// every way out of the stream. The wait for an admission ends first, so
    /// a lift cannot mark this partition as starting once its turn is given
    /// back, and the share goes back last, after the fetch reservations.
    fn leave_statement(&mut self) {
        if let Some(admission) = &self.admission {
            admission.leave(self.partition);
        }
        self.prefetch_pool.clear(self.partition);
        self.next_unit = None;
        self.current_share = None;
        self.admission = None;
    }

    /// Abandon the stream on error, releasing everything the scan still holds.
    fn fail(&mut self, e: DataFusionError) -> Poll<Option<DFResult<RecordBatch>>> {
        self.state = LogScanState::Done;
        self.sample_open = None;
        self.current_dirs = None;
        self.current_hold = None;
        self.work.clear();
        self.queue = None;
        self.round = None;
        self.leave_statement();
        self.release_block();
        self.resident.free();
        self.release_str_values();
        self.reservation.shrink(std::mem::take(&mut self.emitted));
        Poll::Ready(Some(Err(e)))
    }

    /// Take one decoded block through the row path: hold it for
    /// [`build_row_batch`], which applies the selective-erasure exclusion
    /// (ADR-0064) to each chunk's rows before building any column.
    ///
    /// That exclusion matches each row's per-record attributes and the same
    /// merged `attrs` view the surface returns (resource + scope + record), so
    /// a subject named only in a resource/scope attribute is dropped. A block
    /// with no surviving row is normal, not end-of-segment: a block can
    /// survive pruning and hold no matching row, or have every matching row
    /// erased.
    fn take_row_block(&mut self, block: RowBlock) -> DFResult<()> {
        let key = match &self.state {
            LogScanState::Rows(scan)
            | LogScanState::RowFallbackBlock { scan, .. }
            | LogScanState::Columnar(scan) => scan.key().to_string(),
            _ => {
                return Err(DataFusionError::Internal(
                    "row block taken with no scan-holding state".into(),
                ));
            }
        };
        self.hold_block(block, key)
    }
}

impl Stream for LogScanStream {
    type Item = DFResult<RecordBatch>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        this.blocks.polls.add(1);
        let polled = this.poll_inner(cx);
        match &polled {
            Poll::Pending => this.blocks.polls_pending.add(1),
            Poll::Ready(Some(Ok(_))) if !this.first_batch_seen => {
                this.first_batch_seen = true;
                this.blocks.first_batch_elapsed.add_elapsed(this.origin);
            }
            Poll::Ready(None) if !this.done_seen => {
                this.done_seen = true;
                this.blocks.stream_elapsed.add_elapsed(this.origin);
            }
            Poll::Ready(_) => {}
        }
        polled
    }
}

/// The prefetch pool belongs to the exec and outlives this stream, so a
/// stream dropped mid-statement (a cancelled query, a satisfied limit above
/// it) drops its own slot's prefetches here, releasing their fetch
/// reservations with it rather than when the plan is dropped.
impl Drop for LogScanStream {
    fn drop(&mut self) {
        // The open's fetch reservations go before the fan-out turn does.
        self.state = LogScanState::Done;
        self.current_dirs = None;
        self.leave_statement();
        self.prefetch_pool.unregister(self.partition);
    }
}

impl LogScanStream {
    fn poll_inner(&mut self, cx: &mut Context<'_>) -> Poll<Option<DFResult<RecordBatch>>> {
        let this = self;
        if let Err(e) = this
            .reclaim_handed_back()
            .and_then(|()| this.drive_prefetches(cx))
            .and_then(|()| this.resume_read_ahead(cx))
        {
            return this.fail(e);
        }
        loop {
            if this.fetch.is_some_and(|fetch| this.rows_emitted >= fetch) {
                this.finish_at_fetch();
                return Poll::Ready(None);
            }
            // Anything buffered from the current block goes out first.
            if this.has_pending() {
                let emit_started = Instant::now();
                let emitted = match &this.pending {
                    Pending::Rows(_) => this.emit_next_row_batch(),
                    Pending::Batches(_) => this.emit_next_columnar_batch().map(Some),
                    Pending::None => unreachable!("has_pending() ruled this out"),
                };
                this.blocks.emit_elapsed.add_elapsed(emit_started);
                return match emitted {
                    // The row filter or erasure dropped the rest of the block.
                    Ok(None) => continue,
                    Ok(Some(batch)) => {
                        // DataFusion drops the limit above a scan that
                        // accepted `with_fetch`, so the cap is exact here.
                        let batch = match this.fetch {
                            Some(fetch) if this.rows_emitted + batch.num_rows() > fetch => {
                                batch.slice(0, fetch.saturating_sub(this.rows_emitted))
                            }
                            _ => batch,
                        };
                        this.rows_emitted += batch.num_rows();
                        if let Some(admission) = &this.admission {
                            admission.emitted(batch.num_rows());
                        }
                        Poll::Ready(Some(Ok(batch)))
                    }
                    Err(e) => this.fail(e),
                };
            }
            // The block is drained: release its records or batches before
            // decoding another. A columnar block's decoded bytes stay charged
            // until the next decode replaces them (`resident`).
            if this.held > 0 || !matches!(this.pending, Pending::None) {
                this.release_block();
            }

            match &mut this.state {
                LogScanState::Planning(fut) => match fut.as_mut().poll(cx) {
                    Poll::Ready(Ok(counts)) => {
                        this.blocks
                            .planning_wait_elapsed
                            .add_elapsed(this.stream_started);
                        // Every partition takes the one verdict the shared
                        // plan pass made, before its first open.
                        this.ctx.serve_deferred.store(
                            counts.serves_deferred(),
                            std::sync::atomic::Ordering::Relaxed,
                        );
                        // Partition 0 publishes every relevant segment's
                        // whole-segment prune totals, once, so striping a segment
                        // across partitions does not multiply them.
                        if this.partition == 0 {
                            for plan in counts.segs.iter().flatten() {
                                this.blocks.record_segment_totals(&plan.stats);
                            }
                            this.blocks.plan_full_reads.add(counts.full_reads);
                            this.blocks
                                .segments_pruned_by_key_index
                                .add(counts.key_index.segments_pruned as usize);
                            this.blocks
                                .blocks_pruned_by_key_index
                                .add(counts.key_index.blocks_pruned as usize);
                            this.blocks.record_key_index_figures(counts.route_figures);
                            // The fast path's verdict pass publishes no unit;
                            // its partitions own every relevant segment whole.
                            if !this.fast_whole_segment {
                                this.blocks
                                    .rows_consumed
                                    .add(rows_usize(counts.unpublished_rows(&this.segments)));
                            }
                        }
                        if this.fast_whole_segment {
                            // The fast path's verdict publishes no unit of
                            // its own; a full drain's queue is published as
                            // when no verdict was awaited.
                            this.publish_drain_queue();
                        } else {
                            this.queue = this.round.as_ref().map(|round| {
                                round.queue(|| {
                                    let order = publication_order(
                                        &this.segments,
                                        this.topk.as_ref().and_then(|topk| topk.confirmed),
                                        this.alternation.as_ref(),
                                    );
                                    let mut units = counts.publish(
                                        &this.segments,
                                        &order,
                                        this.stripe_blocks,
                                        round.partitions(),
                                    );
                                    if let Some(rule) = &this.ctx.wanted {
                                        rule.hold_units(
                                            &this.ctx,
                                            this.columnar_eligible,
                                            &mut units,
                                        );
                                    }
                                    units
                                })
                            });
                        }
                        this.plan_counts = Some(counts);
                        this.state = LogScanState::NextSegment;
                    }
                    Poll::Ready(Err(e)) => return this.fail(e),
                    Poll::Pending => return Poll::Pending,
                },
                LogScanState::NextSegment => {
                    let (prefetch, next) = if this.admission.is_some() {
                        match this.poll_admitted_unit(cx) {
                            Ok(Poll::Ready(taken)) => taken,
                            Ok(Poll::Pending) => return Poll::Pending,
                            Err(e) => return this.fail(e),
                        }
                    } else {
                        match this.poll_next_unit(cx) {
                            Ok(Poll::Ready(taken)) => taken,
                            Ok(Poll::Pending) => return Poll::Pending,
                            Err(e) => return this.fail(e),
                        }
                    };
                    // The next owned segment's open was issued ahead of its
                    // turn (ADR-2414 decision A2). Everything the sequential
                    // walk records for a fast-path segment is recorded here,
                    // at its turn and in owned order; every prefetch is a
                    // ranged open.
                    if let Some(Prefetch {
                        owned:
                            OwnedSeg {
                                seg, ordinal, rows, ..
                            },
                        issued,
                        open,
                        share,
                    }) = prefetch
                    {
                        this.current_share = share;
                        this.unit_rows = rows;
                        this.unit_rows_base = this.blocks.rows_consumed.value();
                        this.threshold_unit_undecoded = false;
                        this.current_seg = Some(seg);
                        this.current_seg_ordinal = ordinal;
                        this.current_indices = Vec::new();
                        this.current_survivors = None;
                        this.current_footer = None;
                        this.current_dirs = None;
                        this.current_whole_object = None;
                        this.current_unplanned = false;
                        this.current_by_chunk = true;
                        this.retrying = false;
                        this.block_cursor = 0;
                        this.consecutive_fallbacks = 0;
                        this.blocks.segments_opened.add(1);
                        this.blocks.record_fast_path_route(true);
                        this.ctx.record_open_shape(true);
                        this.ctx.record_data_object_touched();
                        this.count_current_open = !this.plan_opened(ordinal);
                        match open {
                            PrefetchOpen::InFlight(fut) => {
                                this.open_started = Some(issued);
                                this.state = LogScanState::Opening(fut);
                            }
                            PrefetchOpen::Ready { opened, at } => {
                                this.open_started = None;
                                this.blocks
                                    .open_elapsed
                                    .add_duration(at.saturating_duration_since(issued));
                                match *opened {
                                    Ok(Some(scan)) => {
                                        if std::mem::take(&mut this.count_current_open) {
                                            this.ctx.record_segment_opened();
                                        }
                                        if this.fast_path_records_survivors() {
                                            this.current_survivors =
                                                Some(Arc::new(scan.survivor_block_indices()));
                                        }
                                        this.state = if this.columnar_eligible {
                                            LogScanState::Columnar(Box::new(scan))
                                        } else {
                                            LogScanState::Rows(Box::new(scan))
                                        };
                                        if let Err(e) = this.top_up_prefetch(cx) {
                                            return this.fail(e);
                                        }
                                    }
                                    Ok(None) => this.finish_segment(),
                                    Err(e) => {
                                        if let Err(e) = this.on_open_refused(e, Reopen::Fast) {
                                            return this.fail(e);
                                        }
                                    }
                                }
                            }
                        }
                        continue;
                    }
                    match next {
                        Some(owned) => {
                            // ADR-5173 decision 2: a unit whose own pair the
                            // TopK's current bound excludes is not opened.
                            // Its rows count as consumed here, once, and the
                            // unit is dropped, not handed back.
                            if topk_bound(this.topk.as_ref())
                                .is_some_and(|bound| owned.excluded_by(bound))
                            {
                                this.blocks.segments_skipped_by_threshold.add(1);
                                this.blocks
                                    .blocks_skipped_before_fetch
                                    .add(owned.indices.len());
                                this.blocks.rows_consumed.add(rows_usize(owned.rows));
                                continue;
                            }
                            let OwnedSeg {
                                seg,
                                ordinal,
                                rows,
                                pair: _,
                                indices,
                                survivors,
                                footer,
                                whole_object,
                                dirs,
                                unplanned,
                                footer_counted,
                                hold,
                            } = owned;
                            this.current_hold = hold;
                            this.current_ranged = Arc::default();
                            this.unit_rows = rows;
                            this.unit_rows_base = this.blocks.rows_consumed.value();
                            // A planned unit is the one opened as a subset,
                            // below.
                            this.threshold_unit_undecoded =
                                this.topk.is_some() && !this.fast_whole_segment && !unplanned;
                            if this.threshold_unit_undecoded {
                                this.blocks.threshold_units_fetched.add(1);
                            }
                            this.current_seg = Some(seg.clone());
                            this.current_seg_ordinal = ordinal;
                            this.current_indices = indices.clone();
                            this.current_survivors = survivors.clone();
                            this.current_footer = footer.clone();
                            let open_dirs = dirs.clone();
                            this.current_dirs = dirs;
                            // Moved, not cloned: this `OwnedSeg` open consumes its
                            // carried whole object exactly once, by whichever open
                            // below `take()`s it first. With row-group runs a
                            // stream can reach this transition several times for
                            // the same segment, one `OwnedSeg` at a time, each
                            // with its own carry. A later `ReopenRows` reopen of
                            // the SAME `OwnedSeg` must see `None` and pay for its
                            // own fetch (real GET or read-cache hit), or
                            // `tenant_bytes_with_footer` charges
                            // `add_bytes_reused` twice for one buffer (issue #835
                            // follow-up).
                            this.current_whole_object = whole_object;
                            this.current_unplanned = unplanned;
                            this.count_current_open =
                                !(footer_counted || this.plan_opened(ordinal));
                            this.retrying = false;
                            this.block_cursor = 0;
                            this.consecutive_fallbacks = 0;
                            this.blocks.segments_opened.add(1);
                            this.open_started = Some(Instant::now());
                            this.mark_segment("seg_open_start_offset");
                            let reads = this.unit_handle(this.unit_kind());
                            // Whole-segment fast path reads the object in one GET
                            // (#693 part 3), or by column chunk when the projection
                            // is narrow enough to pay for the extra round trips
                            // (#862); the striped path opens only this partition's
                            // subset, reusing the plan footer if any.
                            this.state = if this.fast_whole_segment {
                                let by_chunk = this.routes_ranged(&seg);
                                this.current_by_chunk = by_chunk;
                                this.sample_open = this
                                    .drain_route()
                                    .and_then(|route| route.sample_open(ordinal));
                                let verdict = this.sample_open.as_ref().map(SampleOpen::sink);
                                this.blocks.record_fast_path_route(by_chunk);
                                this.ctx.record_open_shape(by_chunk);
                                // The fast path's owning-partition recorder for
                                // ADR-0996 decision 3; see
                                // `PartitionCtx::record_data_object_touched` for why
                                // this site is once per segment per query and why
                                // the planned route's recorder cannot also fire.
                                this.ctx.record_data_object_touched();
                                LogScanState::Opening(open_segment_fast(
                                    Arc::clone(&this.ctx),
                                    seg,
                                    by_chunk,
                                    verdict,
                                    reads,
                                ))
                            } else if unplanned {
                                // ADR-2677 decision 2: one whole-object read,
                                // pruned in the scan, unless the wanted-bytes
                                // rule range-reads it. No plan read touched the
                                // object, and this partition is its only owner,
                                // so the touch is recorded here, once.
                                this.current_by_chunk = false;
                                this.blocks.unplanned_segments.add(1);
                                this.ctx.record_data_object_touched();
                                let ruled = this.ctx.wanted.clone().filter(|_| {
                                    seg.object_size > this.ctx.fetcher.block_range_threshold()
                                });
                                LogScanState::Opening(match ruled {
                                    Some(rule) => open_segment_by_wanted_bytes(
                                        Arc::clone(&this.ctx),
                                        rule,
                                        seg,
                                        this.current_hold.clone(),
                                        Arc::clone(&this.current_ranged),
                                        reads,
                                    ),
                                    None => {
                                        this.ctx.record_open_shape(false);
                                        open_segment_whole(Arc::clone(&this.ctx), seg, reads)
                                    }
                                })
                            } else {
                                // `take()`, not the moved-in value directly: this
                                // IS the one consumption of the carried whole
                                // object (see the comment above where it moved
                                // into `current_whole_object`). Taking it here
                                // leaves `None` behind for any later reopen.
                                let whole_object = this.current_whole_object.take();
                                LogScanState::Opening(open_segment_subset(
                                    Arc::clone(&this.ctx),
                                    seg,
                                    indices,
                                    survivors,
                                    footer,
                                    whole_object,
                                    open_dirs,
                                    reads,
                                ))
                            };
                        }
                        None => {
                            this.prefetch_pool.release_open(this.partition);
                            this.state = LogScanState::Done;
                            this.release_str_values();
                        }
                    }
                }
                // The current open is polled before the opens behind it are
                // topped up, so its first reservation goes first (its later
                // ones can still follow a prefetch's); the top-up then
                // runs whether it resolved or is still in flight, which keeps
                // the next segments' round trips overlapping this one's.
                LogScanState::Opening(fut) => match fut.as_mut().poll(cx) {
                    Poll::Ready(Ok(Some(scan))) => {
                        this.retrying = false;
                        this.sample_open = None;
                        if std::mem::take(&mut this.count_current_open) {
                            this.ctx.record_segment_opened();
                        }
                        if let Some(started) = this.open_started.take() {
                            this.blocks.open_elapsed.add_elapsed(started);
                        }
                        this.mark_segment("seg_open_ready_offset");
                        // An unplanned segment's survivor list is the one its
                        // open just pruned to, which is also the list a
                        // late-materialization reopen prunes to, so a row-ref's
                        // block position resolves the same way on both. A
                        // fast-path open carrying an arm is the same case.
                        if this.current_unplanned || this.fast_path_records_survivors() {
                            this.current_survivors = Some(Arc::new(scan.survivor_block_indices()));
                        }
                        this.state = if this.columnar_eligible {
                            LogScanState::Columnar(Box::new(scan))
                        } else {
                            LogScanState::Rows(Box::new(scan))
                        };
                        if let Err(e) = this.top_up_prefetch(cx) {
                            return this.fail(e);
                        }
                    }
                    // The segment's ts span could not satisfy the query: no GET
                    // was issued and there is nothing to drain.
                    Poll::Ready(Ok(None)) => {
                        if let Some(started) = this.open_started.take() {
                            this.blocks.open_elapsed.add_elapsed(started);
                        }
                        this.retrying = false;
                        this.finish_segment();
                    }
                    Poll::Ready(Err(e)) => {
                        if let Err(e) = this.on_open_refused(e, Reopen::Fast) {
                            return this.fail(e);
                        }
                    }
                    Poll::Pending => {
                        this.blocks.open_pending_polls.add(1);
                        if let Err(e) = this.top_up_prefetch(cx) {
                            return this.fail(e);
                        }
                        return Poll::Pending;
                    }
                },
                LogScanState::ReopenRows { fut, skip } => match fut.as_mut().poll(cx) {
                    Poll::Ready(Ok(Some(scan))) => {
                        this.retrying = false;
                        if let Some(started) = this.open_started.take() {
                            this.blocks.reopen_elapsed.add_elapsed(started);
                        }
                        let skip = *skip;
                        this.state = LogScanState::RowFallbackBlock {
                            scan: Box::new(scan),
                            skip,
                        };
                    }
                    // Cannot happen for a segment already opened once this scan;
                    // treat a vanished segment as end-of-segment rather than
                    // panicking.
                    Poll::Ready(Ok(None)) => {
                        this.retrying = false;
                        this.finish_segment();
                    }
                    Poll::Ready(Err(e)) => {
                        let skip = *skip;
                        if let Err(e) = this.on_open_refused(e, Reopen::Rows { skip }) {
                            return this.fail(e);
                        }
                    }
                    Poll::Pending => return Poll::Pending,
                },
                LogScanState::Narrowed { reopen, .. } => {
                    let reopen = *reopen;
                    match this.poll_admission(cx) {
                        Ok(Poll::Ready(true)) => {
                            if let Err(e) = this.reissue(reopen) {
                                return this.fail(e);
                            }
                        }
                        Ok(Poll::Ready(false)) => {
                            let refused =
                                match std::mem::replace(&mut this.state, LogScanState::Done) {
                                    LogScanState::Narrowed { refused, .. } => refused,
                                    _ => DataFusionError::Internal(
                                        "logs scan left the narrowed wait unexpectedly".into(),
                                    ),
                                };
                            return this.fail(refused);
                        }
                        Ok(Poll::Pending) => return Poll::Pending,
                        Err(e) => return this.fail(e),
                    }
                }
                LogScanState::Columnar(scan) => {
                    let step = match this.decoded.take() {
                        Some(Decoded::Columnar(step)) => step,
                        Some(Decoded::Rows { .. }) => {
                            return this.fail(DataFusionError::Internal(
                                "a row-path block resumed on the columnar path".into(),
                            ));
                        }
                        None => {
                            if let Some(bound) = topk_bound(this.topk.as_ref()) {
                                let skipped = skip_excluded_blocks(scan, bound);
                                this.block_cursor += skipped;
                                this.blocks.blocks_skipped_by_threshold.add(skipped);
                            }
                            // The row-ref address of the block this call
                            // decodes, resolved from the scan's own next block
                            // (issue #2417), not from the cursor's position in
                            // `current_indices`. Read before the decode, since
                            // the view it returns holds the scan borrowed; only
                            // a decoded block consumes it, and with no next
                            // block none is decoded.
                            let block = match scan.next_block_index() {
                                Some(next) => block_index(
                                    this.row_refs,
                                    this.current_survivors.as_deref().map(Vec::as_slice),
                                    Some(next),
                                    this.block_cursor,
                                    this.current_seg
                                        .as_ref()
                                        .map_or("", |s| s.data_object_key.as_str()),
                                ),
                                None => Ok(None),
                            };
                            let job = ColumnarBlockJob {
                                schema: Arc::clone(&this.build_schema),
                                projection: Arc::clone(&this.build_projection),
                                row_filters: this.row_filters.clone(),
                                rows_dropped_by_row_filter: this
                                    .blocks
                                    .rows_dropped_by_row_filter
                                    .clone(),
                                rows_consumed: this.blocks.rows_consumed.clone(),
                                declared: Arc::clone(&this.declared),
                                attr_keys: Arc::clone(&this.attr_keys),
                                full_len: this.full_len,
                                segment: this.current_seg_ordinal,
                                block,
                                str_values: Arc::clone(&this.str_values),
                                str_cells_validated: this.blocks.str_cells_validated.clone(),
                                object: this
                                    .current_seg
                                    .as_ref()
                                    .map(|s| s.data_object_key.clone())
                                    .unwrap_or_default(),
                                body_fallback: this.blocks.body_fallback.clone(),
                                #[cfg(test)]
                                panic_for_test: take_columnar_job_panic(
                                    this.current_seg
                                        .as_ref()
                                        .map_or("", |s| s.data_object_key.as_str()),
                                ),
                            };
                            match scan.block_gate() {
                                // Exhaustion decodes nothing, so it submits no
                                // job.
                                Some((gate, size)) if scan.remaining_blocks() > 0 => {
                                    let LogScanState::Columnar(scan) =
                                        std::mem::replace(&mut this.state, LogScanState::Done)
                                    else {
                                        return this.fail(DataFusionError::Internal(
                                            "columnar decode submitted off a non-columnar state"
                                                .into(),
                                        ));
                                    };
                                    // The previous block's charge goes with the
                                    // scan: the reader frees that block only
                                    // when the job's decode runs.
                                    let resident = this.resident.take();
                                    this.state = LogScanState::DecodingColumnar {
                                        job: columnar_block_on_gate(
                                            gate, size, scan, job, resident,
                                        ),
                                        started: Instant::now(),
                                    };
                                    continue;
                                }
                                _ => {
                                    let decode_started = Instant::now();
                                    let step = job.run(scan, &this.resident);
                                    this.blocks.decode_build_elapsed.add_elapsed(decode_started);
                                    step
                                }
                            }
                        }
                    };
                    match step {
                        ColumnarStep::Failed(e) => return this.fail(e),
                        ColumnarStep::Exhausted(stats) => {
                            this.blocks.record_scan(&stats);
                            // The whole-segment fast path has no plan phase, so
                            // the whole-segment prune totals are recorded here,
                            // per segment (one owner per segment, no double
                            // count), instead of by partition 0 during planning.
                            // An unplanned segment has one owner too.
                            if this.fast_whole_segment || this.current_unplanned {
                                this.blocks.record_segment_totals(&stats);
                            }
                            this.mark_segment("seg_done_offset");
                            this.finish_segment();
                        }
                        ColumnarStep::Fallback => {
                            // Re-open the segment on the row path over the SAME
                            // block-index list this partition owns (ADR-0102),
                            // skipping the blocks already fully emitted (columnar,
                            // or row-emitted by an earlier fallback in this same
                            // segment) so no row is emitted twice. `skip` is
                            // `block_cursor`, a position within this partition's
                            // own list, so the count and the list line up even
                            // when the segment's blocks are striped across several
                            // partitions. `RowFallbackBlock` (issue #1769) takes
                            // only the next block -- the one that just failed the
                            // columnar attempt -- through the row path, then hands
                            // this reopened scan back to `Columnar` for the rest.
                            //
                            // Publish the abandoned columnar cursor's partial
                            // counters (issue #474) before it is dropped: the
                            // re-opened row scan below re-decodes this partition's
                            // list from the start up to `skip`, so those blocks'
                            // pages are decoded twice, but the abandoned cursor's
                            // own count of its first pass was previously discarded
                            // along with it. `record_scan` accumulates, so this
                            // and the reopened scan's own eventual `record_scan`
                            // call(s) sum to the real total decode work across all
                            // passes, matching what `EXPLAIN ANALYZE` claims the
                            // counters prove (ADR-0087): that projection reached
                            // the page level.
                            this.blocks.record_scan(&scan.stats());
                            let seg = match this.current_seg.clone() {
                                Some(seg) => seg,
                                None => {
                                    return this.fail(DataFusionError::Internal(
                                        "attrs_raw fallback with no current segment".into(),
                                    ));
                                }
                            };
                            // Re-opened through the same routing decision the
                            // first open took (#862), and deliberately not
                            // re-counted: the route metric and the accounting
                            // handle's opens-by-shape counters both tally
                            // segments, not opens.
                            let fut = this.row_reopen(seg);
                            this.blocks.reopens.add(1);
                            this.consecutive_fallbacks += 1;
                            this.open_started = Some(Instant::now());
                            this.state = LogScanState::ReopenRows {
                                fut,
                                skip: this.block_cursor,
                            };
                            // The abandoned cursor, and the block its reader
                            // held, went with the state it was in.
                            this.resident.free();
                        }
                        ColumnarStep::Held { batches } => {
                            // A clean columnar block: the streak of consecutive
                            // fallbacks that would otherwise escalate to a
                            // full row-path commit is broken.
                            this.consecutive_fallbacks = 0;
                            // Count every consumed clean block, empty or not, so
                            // a later `attrs_raw` fallback's `ReopenRows` skips
                            // exactly the blocks the cursor advanced past. The
                            // row-ref cursor moves with it, so a fallback
                            // re-opens at the same surviving-block position.
                            this.block_cursor += 1;
                            this.count_unit_decoded();
                            // The decoded block, whether or not a row survived,
                            // is already charged in `resident`: the job that
                            // decoded it resized that charge from the previous
                            // block's as its decode returned, and the next job
                            // resizes it again only once its own decode has
                            // freed this block. Outside the decode calls
                            // themselves there is no interval during which it
                            // is resident and uncharged, a wait for a gate
                            // permit included.
                            if !batches.is_empty()
                                && let Err(e) = this.hold_batches(batches)
                            {
                                return this.fail(e);
                            }
                        }
                    }
                }
                LogScanState::Rows(_) => {
                    if this.decoded.is_none() {
                        this.skip_threshold_blocks();
                    }
                    let (decoded_block, next) = match this.next_row_block(RowResume::Rows) {
                        RowNext::Ready(block, next) => (block, *next),
                        RowNext::Submitted => continue,
                        RowNext::Failed(e) => return this.fail(e),
                    };
                    match next {
                        Ok(Some(rows)) => {
                            // Stamp the block's row-ref address before the
                            // block is held: the batch builder reads it out
                            // of `pending_range` as it chunks the block. Resolved
                            // from the block the scan itself yielded (issue
                            // #2417), not from the cursor's position in
                            // `current_indices`.
                            match this.take_block_range(decoded_block) {
                                Ok(range) => this.pending_range = range,
                                Err(e) => return this.fail(e),
                            }
                            if let Err(e) = this.take_row_block(rows) {
                                return this.fail(e);
                            }
                        }
                        // Only `None` ends the segment. Its counters are final
                        // now, so publish them before moving on.
                        Ok(None) => this.end_scanned_segment(),
                        Err(e) => return this.fail(e),
                    }
                }
                LogScanState::RowFallbackBlock { skip, .. } => {
                    // Drain and discard the blocks already fully emitted
                    // (columnar, or row-emitted by an earlier fallback in this
                    // same segment), then take exactly the next block -- the one
                    // that carried the `attrs_raw` overflow page -- through the
                    // row path.
                    let skip = *skip;
                    let (decoded_block, next) =
                        match this.next_row_block(RowResume::FallbackBlock { skip }) {
                            RowNext::Ready(block, next) => (block, *next),
                            RowNext::Submitted => continue,
                            RowNext::Failed(e) => return this.fail(e),
                        };
                    if skip > 0 {
                        match next {
                            Ok(Some(_)) => {
                                if let LogScanState::RowFallbackBlock { skip, .. } = &mut this.state
                                {
                                    *skip -= 1;
                                }
                            }
                            Ok(None) => this.end_scanned_segment(),
                            Err(e) => return this.fail(e),
                        }
                        continue;
                    }
                    match next {
                        Ok(Some(rows)) => {
                            // Stamp the block's row-ref address before the
                            // block is held: the batch builder reads it out
                            // of `pending_range` as it chunks the block. Resolved
                            // from the block the scan itself yielded (issue
                            // #2417), not from the cursor's position in
                            // `current_indices`.
                            match this.take_block_range(decoded_block) {
                                Ok(range) => this.pending_range = range,
                                Err(e) => return this.fail(e),
                            }
                            if let Err(e) = this.take_row_block(rows) {
                                return this.fail(e);
                            }
                            // Exactly one block goes through the row path per
                            // fallback (issue #1769): hand the still-open scan
                            // back to the columnar cursor for the blocks after
                            // it instead of falling the rest of the segment to
                            // rows -- UNLESS this segment has now hit
                            // `MAX_CONSECUTIVE_ATTR_RAW_FALLBACKS` fallbacks in
                            // a row with no clean columnar block between them
                            // (issue #1769 follow-up): the per-object `attrs_raw` budget
                            // that caused this block to overflow almost
                            // certainly causes the rest of this partition's
                            // block list to as well, so retrying columnar
                            // block by block would pay one reopen per
                            // remaining block for no columnar benefit. Commit
                            // the still-open scan straight to `Rows` instead:
                            // it already sits right after the block just
                            // emitted, so the remaining blocks drain through
                            // the row path with no further reopen, bounding
                            // this run of overflowing blocks to
                            // `MAX_CONSECUTIVE_ATTR_RAW_FALLBACKS + 1` reopens. A
                            // budget the wanted-bytes rule has spent from
                            // commits it too
                            // ([`LogScanStream::may_fall_back_again`]).
                            let scan = match std::mem::replace(&mut this.state, LogScanState::Done)
                            {
                                LogScanState::RowFallbackBlock { scan, .. } => scan,
                                _ => unreachable!("state just matched as RowFallbackBlock"),
                            };
                            this.state = if this.may_fall_back_again() {
                                LogScanState::Columnar(scan)
                            } else {
                                LogScanState::Rows(scan)
                            };
                        }
                        // Cannot happen: the columnar cursor that triggered this
                        // fallback had already decoded this exact block, so a
                        // fresh cursor positioned at the same index (past the
                        // `skip` already discarded) must yield it too. Treated
                        // as end-of-segment rather than panicking, matching
                        // `ReopenRows`'s own `Ok(None)` handling above.
                        Ok(None) => this.end_scanned_segment(),
                        Err(e) => return this.fail(e),
                    }
                }
                LogScanState::DecodingColumnar { job, started } => {
                    let started = *started;
                    let ran = match job.as_mut().poll(cx) {
                        Poll::Ready(ran) => ran,
                        Poll::Pending => return Poll::Pending,
                    };
                    this.blocks.decode_build_elapsed.add_elapsed(started);
                    match ran {
                        Ok((scan, resident, step)) => {
                            this.resident = resident;
                            this.decoded = Some(Decoded::Columnar(step));
                            this.state = LogScanState::Columnar(scan);
                        }
                        Err(err) => {
                            let key = this
                                .current_seg
                                .as_ref()
                                .map_or("", |s| s.data_object_key.as_str());
                            let e = log_block_gate_failed(key, err);
                            return this.fail(e);
                        }
                    }
                }
                LogScanState::DecodingRows {
                    job,
                    resume,
                    started,
                } => {
                    let (resume, started) = (*resume, *started);
                    let (scan, block, next) = match job.as_mut().poll(cx) {
                        Poll::Ready(ran) => ran,
                        Poll::Pending => return Poll::Pending,
                    };
                    this.blocks.decode_build_elapsed.add_elapsed(started);
                    this.decoded = Some(Decoded::Rows { block, next });
                    this.state = match resume {
                        RowResume::Rows => LogScanState::Rows(scan),
                        RowResume::FallbackBlock { skip } => {
                            LogScanState::RowFallbackBlock { scan, skip }
                        }
                    };
                }
                LogScanState::Done => return Poll::Ready(None),
            }
        }
    }
}

impl RecordBatchStream for LogScanStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

#[cfg(test)]
mod unit_tallies_tests {
    //! ADR-5173 decision 6: an open charges the scan entry as it reads,
    //! whatever its unit's kind, and the split figures are read from the
    //! two kinds' own tallies.

    use super::*;
    use ravel_types::accounting::AccessIntent;

    /// One GET of `bytes` wire bytes, with the figures beside it that an
    /// open's fetch and its scan's decode also charge.
    fn read(handle: &QueryAccounting, bytes: u64) {
        handle.record_s3_request(AccountedOp::Get);
        handle.add_s3_bytes(AccountedOp::Get, bytes);
        handle.add_s3_get_extra_requests(2);
        handle.record_cache_miss();
        handle.add_decompressed_bytes(3 * bytes);
        handle.add_page_bytes_fetched(5 * bytes);
        handle.add_page_bytes_decoded(4 * bytes);
        handle.observe_intermediate_bytes(7 * bytes);
    }

    /// The four split figures as `metrics()` publishes them, in the order
    /// threshold-unit bytes and GETs, unplanned bytes and GETs, with the
    /// partitions they are labelled with.
    fn published(tallies: &UnitTallies) -> ([usize; 4], Vec<Option<usize>>) {
        let mut set = MetricsSet::new();
        tallies.publish(&mut set);
        let partitions = set.iter().map(|m| m.partition()).collect();
        let sum = |name: &str| set.sum_by_name(name).map_or(0, |v| v.as_usize());
        (
            [
                sum(METRIC_THRESHOLD_UNIT_WIRE_BYTES),
                sum(METRIC_THRESHOLD_UNIT_GET_REQUESTS),
                sum(METRIC_UNPLANNED_WIRE_BYTES),
                sum(METRIC_UNPLANNED_GET_REQUESTS),
            ],
            partitions,
        )
    }

    /// With every open's handle still held, as during an open in flight, the
    /// scan entry holds each read the moment it is charged, exactly as a
    /// handle charged directly does, and the published figures hold the two
    /// kinds' GETs and nothing of an open of neither kind.
    ///
    /// Fails against a tally that is a handle of its own added to the scan
    /// entry later: the first comparison with `direct` finds the scan entry
    /// without the read.
    #[test]
    fn a_read_of_any_kind_is_on_the_scan_entry_at_once_and_in_its_own_tally() {
        let scan = QueryAccounting::new();
        let direct = QueryAccounting::new();
        // What the entry holds from an earlier read.
        read(&scan, 1_000);
        read(&direct, 1_000);
        let tallies = UnitTallies::new(&scan, 3);
        assert_eq!(published(&tallies).0, [0, 0, 0, 0]);

        let unit = tallies.handle(UnitKind::ThresholdUnit, &scan);
        let unplanned = tallies.handle(UnitKind::Unplanned, &scan);
        let other = tallies.handle(UnitKind::Other, &scan);
        for (handle, bytes) in [
            (&unit, 100),
            (&unplanned, 30),
            (&other, 7),
            (&unit, 50),
            (&unplanned, 4),
        ] {
            read(handle, bytes);
            read(&direct, bytes);
            assert_eq!(
                scan.snapshot(),
                direct.snapshot(),
                "after a read of {bytes}"
            );
        }
        assert_eq!(
            published(&tallies),
            ([150, 2, 34, 2], vec![Some(3); 4]),
            "with every handle still held"
        );

        // A second open of a unit of the same kind adds to the same tally,
        // and dropping the handles changes nothing.
        read(&tallies.handle(UnitKind::ThresholdUnit, &scan), 1);
        read(&direct, 1);
        drop((unit, unplanned, other));
        assert_eq!(scan.snapshot(), direct.snapshot());
        assert_eq!(published(&tallies).0, [151, 3, 34, 2]);
    }

    /// An open of any kind reads under the statement's access intent.
    #[test]
    fn a_handle_of_any_kind_carries_the_scan_entrys_access_intent() {
        let scan = QueryAccounting::new();
        scan.set_access_intent(AccessIntent::BulkScan);
        let tallies = UnitTallies::new(&scan, 0);
        for kind in [
            UnitKind::ThresholdUnit,
            UnitKind::Unplanned,
            UnitKind::Other,
        ] {
            assert_eq!(
                tallies.handle(kind, &scan).access_intent(),
                AccessIntent::BulkScan,
                "{kind:?}"
            );
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::panic)]
mod coverage_verdict_tests;

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests;

#[cfg(test)]
#[allow(clippy::expect_used)]
mod fast_path_prefetch_tests {
    //! ADR-2414 decision A2: on the ranged whole-segment fast path a partition
    //! issues its next owned segments' opens while the current one opens and
    //! decodes, at most its share of the GET permits at once, and consumes
    //! them in owned order.

    use std::time::Duration;

    use super::*;
    use datafusion::arrow::array::TimestampNanosecondArray;
    use datafusion::physical_plan::ExecutionPlan;
    use ravel_catalog::SegmentLevel;
    use ravel_logseg::record::stream_attrs_bytes;
    use ravel_logseg::{ObjectIdentity, RlogConfig, RlogWriter};
    use ravel_object_store::fault::{FaultPlan, FaultStore, GateHandle, Occurrence, Op};
    use ravel_object_store::memory::MemoryStore;
    use ravel_object_store::{ObjectStoreBackend, PutOptions};
    use ravel_query::BlockRangeFetcher;
    use ravel_types::accounting::QueryAccountingSnapshot;
    use ravel_types::logstream::log_stream_id;
    use uuid::Uuid;

    const TENANT: TenantHash = TenantHash([9u8; 16]);
    const BLOCKS: i64 = 4;
    const SEGMENTS: usize = 6;
    /// Segment `i` holds timestamps `i * SPAN .. i * SPAN + BLOCKS`.
    const SPAN: i64 = 100;

    /// Segment `seq`'s object: `BLOCKS` one-record blocks. With
    /// `overflow_last`, the last block carries a second attribute past a
    /// one-column dynamic budget, so it alone has an `attrs_raw` page and the
    /// columnar drain falls back to one row-path reopen on it.
    pub(super) fn object(seq: usize, overflow_last: bool) -> Vec<u8> {
        let cfg = RlogConfig {
            block_target_records: 1,
            max_dynamic_columns: 1,
            ..RlogConfig::default()
        };
        let identity = ObjectIdentity {
            tenant_hash: TENANT.0,
            shard: 0,
            writer_id: [4u8; 16],
            writer_epoch: 1,
            writer_seq: seq as u64 + 1,
        };
        let resource = vec![("service.name".to_string(), AttrValue::Str("svc".into()))];
        let mut writer = RlogWriter::new(cfg, identity);
        for j in 0..BLOCKS {
            let ts = seq as i64 * SPAN + j;
            let mut attrs = vec![("a".to_string(), AttrValue::Str(format!("a{ts:03}")))];
            if overflow_last && j == BLOCKS - 1 {
                attrs.push(("b".to_string(), AttrValue::Str(format!("b{ts:03}"))));
            }
            writer
                .push(ravel_logseg::LogRecord {
                    stream_id: log_stream_id(&resource, "scope", "1.0", &[]),
                    stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
                    ts_ns: ts,
                    observed_ts_ns: ts,
                    severity_num: 9,
                    severity_text: "INFO".into(),
                    body: format!("row {ts:03} {}", "payload ".repeat(16)),
                    trace_id: None,
                    span_id: None,
                    flags: 0,
                    attrs,
                })
                .expect("push");
        }
        writer.finish().expect("finish")
    }

    pub(super) fn key(seq: usize) -> String {
        format!("t/pf{seq}.rlog")
    }

    /// `SEGMENTS` segments in one store, segment `overflow` (if any) built
    /// with an overflowing last block.
    async fn fixture(overflow: Option<usize>) -> (Arc<FaultStore<MemoryStore>>, Vec<SegmentRef>) {
        fixture_with_faults(overflow, FaultPlan::empty()).await
    }

    /// [`fixture`] over a store that injects `faults`.
    async fn fixture_with_faults(
        overflow: Option<usize>,
        faults: FaultPlan,
    ) -> (Arc<FaultStore<MemoryStore>>, Vec<SegmentRef>) {
        fixture_of(SEGMENTS, overflow, faults).await
    }

    /// [`fixture_with_faults`] with `count` segments instead of `SEGMENTS`.
    pub(super) async fn fixture_of(
        count: usize,
        overflow: Option<usize>,
        faults: FaultPlan,
    ) -> (Arc<FaultStore<MemoryStore>>, Vec<SegmentRef>) {
        let store = Arc::new(FaultStore::new(MemoryStore::new(), faults));
        let mut segments = Vec::new();
        for seq in 0..count {
            let obj = object(seq, overflow == Some(seq));
            store
                .put(
                    &key(seq),
                    bytes::Bytes::from(obj.clone()),
                    PutOptions::default(),
                )
                .await
                .expect("put");
            segments.push(SegmentRef {
                data_object_key: key(seq),
                object_size: obj.len() as u64,
                min_event_ts_ns: seq as i64 * SPAN,
                max_event_ts_ns: seq as i64 * SPAN + BLOCKS - 1,
                ingest_hour_bucket: 0,
                sample_count: BLOCKS as u64,
                series_count: 0,
                shard: 0,
                content_hash: [seq as u8 + 1; 32],
                writer_id: Uuid::from_u128(4),
                writer_epoch: 1,
                writer_seq: seq as u64 + 1,
                created_unix_ns: 0,
                level: SegmentLevel::L0,
                segment_format_version: u32::from(ravel_logseg::footer::VERSION),
                declared_column_stats: Default::default(),
            });
        }
        (store, segments)
    }

    /// The order a full drain takes `segments` in (issue #5335): largest
    /// object first, ties by snapshot index. The objects' sizes differ by
    /// their compressed bytes, so tests read the order here rather than
    /// assume one; it is never the snapshot order on [`fixture`].
    fn drain_order(segments: &[SegmentRef]) -> Vec<usize> {
        let order: Vec<usize> = full_drain_units(segments, i64::MIN, i64::MAX)
            .iter()
            .map(|unit| unit.ordinal)
            .collect();
        assert_ne!(
            order,
            (0..segments.len()).collect::<Vec<_>>(),
            "fixture precondition: the drain order is not the static deal's"
        );
        order
    }

    /// Whether each partition's rows are whole segments in drain order and
    /// every segment's rows came exactly once across `rows`: what a full
    /// drain guarantees, whichever partition took which segment.
    fn assert_drained_once(rows: &[Vec<i64>], order: &[usize]) {
        let position = |seg: usize| order.iter().position(|&s| s == seg);
        let mut taken = Vec::new();
        for partition in rows {
            assert_eq!(
                partition.len() % BLOCKS as usize,
                0,
                "whole segments: {partition:?}"
            );
            let segments: Vec<usize> = partition
                .chunks(BLOCKS as usize)
                .map(|chunk| usize::try_from(chunk[0] / SPAN).expect("segment"))
                .collect();
            assert_eq!(*partition, rows_of(&segments), "whole segments, in order");
            assert!(
                segments.windows(2).all(|w| position(w[0]) < position(w[1])),
                "each partition takes segments in drain order: {segments:?} of {order:?}"
            );
            taken.extend(segments);
        }
        taken.sort_unstable();
        assert_eq!(
            taken,
            (0..order.len()).collect::<Vec<_>>(),
            "every segment exactly once"
        );
    }

    /// A `ts`-only scan over `segments` at `partitions` partitions, whose
    /// fetcher has `permits` GET permits and routes every segment ranged.
    /// The window contains every segment and there is no predicate, so the
    /// whole-segment fast path runs. With no fetch it is a full drain: every
    /// partition takes the next segment from one shared queue in
    /// [`drain_order`], so partition 0 executed alone opens all of them. A
    /// pushed fetch keeps the static deal, where partition 0 owns segments
    /// 0, 2 and 4 at two partitions.
    fn exec(
        store: &Arc<FaultStore<MemoryStore>>,
        segments: &[SegmentRef],
        partitions: usize,
        permits: usize,
        accounting: PhaseAccounting,
    ) -> LogsScanExec {
        exec_with(
            ranged_fetcher(store, permits),
            segments,
            partitions,
            accounting,
        )
    }

    /// The fetcher [`exec`] scans with: `permits` GET permits, every segment
    /// routed ranged.
    pub(super) fn ranged_fetcher(
        store: &Arc<FaultStore<MemoryStore>>,
        permits: usize,
    ) -> LogSegmentFetcher {
        let store = Arc::clone(store) as Arc<dyn ObjectStoreBackend>;
        LogSegmentFetcher::new(Arc::clone(&store))
            .with_block_range(
                BlockRangeFetcher::new(store)
                    .with_suffix_len(256)
                    .with_whole_object_threshold(0),
            )
            .with_block_range_threshold(0)
            .with_max_concurrent_gets(permits)
    }

    /// [`exec`] over a caller-built fetcher.
    pub(super) fn exec_with(
        fetcher: LogSegmentFetcher,
        segments: &[SegmentRef],
        partitions: usize,
        accounting: PhaseAccounting,
    ) -> LogsScanExec {
        LogsScanExec::new(
            TENANT,
            fetcher,
            segments,
            partitions,
            0,
            segments.len() as i64 * SPAN,
            Arc::new(Vec::new()),
            Arc::new(Vec::new()),
            Arc::new(Vec::new()),
            Some(&vec![crate::logs_schema::LOG_COL_TS]),
            accounting,
            crate::logs_schema::logs_schema_with_declared(&[]),
            Arc::new(Vec::new()),
        )
        .expect("scan")
        .with_segment_timing(true)
    }

    pub(super) fn timestamps(batches: &[RecordBatch]) -> Vec<i64> {
        batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<TimestampNanosecondArray>()
                    .expect("ts column")
                    .values()
                    .to_vec()
            })
            .collect()
    }

    pub(super) fn metric_total(plan: &dyn ExecutionPlan, name: &str) -> usize {
        plan.metrics()
            .expect("metrics")
            .iter()
            .filter(|m| m.value().name() == name && m.labels().is_empty())
            .map(|m| m.value().as_usize())
            .sum()
    }

    /// Whether segment `ordinal`'s open has resolved: its
    /// `seg_open_ready_offset` timeline point exists.
    fn opened(plan: &dyn ExecutionPlan, ordinal: usize) -> bool {
        let label = ordinal.to_string();
        plan.metrics().expect("metrics").iter().any(|m| {
            m.value().name() == "seg_open_ready_offset"
                && m.labels()
                    .iter()
                    .any(|l| l.name() == "segment" && l.value() == label)
        })
    }

    fn held_on(gate: &GateHandle, seq: usize) -> bool {
        let k = key(seq);
        gate.held_details().iter().any(|(_, _, held)| *held == k)
    }

    /// Yields to the partition task until segment `ordinal` has opened.
    async fn wait_opened(plan: &dyn ExecutionPlan, ordinal: usize) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while !opened(plan, ordinal) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("segment {ordinal} never opened"));
    }

    /// Releases every held call until the task it is spawned beside ends.
    pub(super) fn release_all(gate: GateHandle) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            loop {
                gate.wait_until_held(1).await;
                for id in gate.held() {
                    gate.release(id);
                }
            }
        })
    }

    /// The sequential walk of every segment: the rows and scan-phase
    /// accounting of one partition that owns them all, with the pipeline off.
    /// A pushed fetch no row count reaches disables it, and stops nothing;
    /// it also keeps the static deal, which at one partition is snapshot
    /// order, the order a full drain takes them in on this fixture.
    async fn sequential(
        overflow: Option<usize>,
        permits: usize,
    ) -> (Vec<i64>, usize, QueryAccountingSnapshot) {
        let (store, segments) = fixture(overflow).await;
        let accounting = PhaseAccounting::new();
        let plan = exec(&store, &segments, 1, permits, accounting.clone())
            .with_fetch(Some(usize::MAX))
            .expect("fetch pushdown");
        let batches: Vec<RecordBatch> = plan
            .execute(0, Arc::new(TaskContext::default()))
            .expect("execute")
            .map(|b| b.expect("batch"))
            .collect()
            .await;
        (
            timestamps(&batches),
            metric_total(plan.as_ref(), "segments_opened"),
            accounting.scan().snapshot(),
        )
    }

    /// Issue #5093: a partition's GETs reach the statement's re-fetch
    /// tracker. A one-partition scan reading each segment whole executed
    /// twice: the first execution reads each object once and re-fetches
    /// nothing, and the second reads only bytes the first already read, so
    /// every byte and every GET of the second execution is a re-fetch, all of
    /// it `samePartition`: one partition of one scan issued all of it.
    ///
    /// Fails against a partition fetcher without the statement's re-fetch
    /// scope (every figure stays zero), and against a tracker that counts
    /// every GET as a re-fetch (the first execution's figures are nonzero).
    #[tokio::test]
    async fn a_reexecuted_partition_refetches_everything_it_reads() {
        use ravel_query::RefetchCause;
        use ravel_types::accounting::AccountedOp;

        let (store, segments) = fixture(None).await;
        let accounting = PhaseAccounting::new();
        let whole = LogSegmentFetcher::new(Arc::clone(&store) as Arc<dyn ObjectStoreBackend>);
        let plan = exec_with(whole, &segments, 1, accounting.clone());
        let run = || async {
            let batches: Vec<RecordBatch> = plan
                .execute(0, Arc::new(TaskContext::default()))
                .expect("execute")
                .map(|b| b.expect("batch"))
                .collect()
                .await;
            timestamps(&batches)
        };
        let first = run().await;
        let after_first = accounting.snapshot();
        let second = run().await;
        assert_eq!(first, second, "the second execution reads every row again");
        let after_second = accounting.snapshot();

        let pooled = |s: &ravel_query::PhaseAccountingSnapshot| {
            let p = s.pooled();
            (
                p.s3_requests(AccountedOp::Get),
                p.s3_bytes(AccountedOp::Get),
            )
        };
        let refetched = |s: &ravel_query::PhaseAccountingSnapshot| {
            let gets: u64 = ravel_query::QueryPhase::ALL
                .iter()
                .map(|p| s.refetch.phase_gets(*p))
                .sum();
            (gets, s.refetch.total_bytes())
        };
        let causes = |s: &ravel_query::PhaseAccountingSnapshot| {
            RefetchCause::ALL.map(|c| s.refetch.cause_bytes(c))
        };
        let (gets_1, bytes_1) = pooled(&after_first);
        let (gets_2, bytes_2) = pooled(&after_second);
        assert!(gets_1 > 0, "the first execution issues GETs");
        assert!(gets_2 > gets_1, "the second execution issues GETs");
        assert_eq!(gets_1, segments.len() as u64, "one whole-object GET each");
        assert_eq!(refetched(&after_first), (0, 0));
        assert_eq!(causes(&after_first), [0, 0, 0]);
        let (refetch_gets_2, refetch_bytes_2) = refetched(&after_second);
        assert_eq!(refetch_gets_2, gets_2 - gets_1);
        assert_eq!(refetch_bytes_2, bytes_2 - bytes_1);
        assert_eq!(causes(&after_second), [0, 0, bytes_2 - bytes_1]);
        assert_eq!(after_second.refetch.unattributed_gets, 0);
    }

    /// With the first segment's GETs held, the second segment opens
    /// completely and the third is not issued: two opens, the share, are
    /// held at once. Released, the rows are every segment's in drain order,
    /// and the segments opened and the scan-phase accounting equal the
    /// sequential walk's. Partition 0 runs alone, so on the full drain it
    /// takes every segment from the shared queue, and its prefetches claim
    /// from the queue. "First", "second" and "third" are drain positions.
    ///
    /// Fails against no prefetch (the second segment never opens under the
    /// hold), against unbounded prefetch (the third's GET is held), and
    /// against emitting segments in completion order (the second, opened
    /// first, would lead the rows).
    async fn prefetches_within_the_share(partitions: usize, permits: usize) {
        let (store, segments) = fixture(None).await;
        let d = drain_order(&segments);
        let gate = store.hold(Op::Get, Some(key(d[0])), Occurrence::Always);
        store.hold(Op::Get, Some(key(d[2])), Occurrence::Always);
        let accounting = PhaseAccounting::new();
        let plan = Arc::new(exec(
            &store,
            &segments,
            partitions,
            permits,
            accounting.clone(),
        ));
        let stream = plan
            .execute(0, Arc::new(TaskContext::default()))
            .expect("execute");
        let task =
            tokio::spawn(
                async move { stream.map(|b| b.expect("batch")).collect::<Vec<_>>().await },
            );

        gate.wait_until_held(1).await;
        assert!(
            held_on(&gate, d[0]),
            "the first segment's first GET is held"
        );
        wait_opened(plan.as_ref(), d[1]).await;
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        assert!(held_on(&gate, d[0]), "the first segment is still held");
        assert!(
            !held_on(&gate, d[2]) && !opened(plan.as_ref(), d[2]),
            "the third segment is not issued while the first two hold the share"
        );

        let releaser = release_all(gate);
        let batches = task.await.expect("partition task");
        releaser.abort();

        let (rows, opened_segments, scan) = sequential(None, permits).await;
        assert_eq!(
            rows,
            rows_of(&[0, 1, 2, 3, 4, 5]),
            "the sequential walk's rows, segment 0 first"
        );
        assert_eq!(
            timestamps(&batches),
            rows_of(&d),
            "every segment's rows, in drain order"
        );
        assert_eq!(metric_total(plan.as_ref(), "segments_opened"), SEGMENTS);
        assert_eq!(opened_segments, SEGMENTS);
        let piped = accounting.scan().snapshot();
        assert_eq!(piped.data_objects_touched, SEGMENTS as u64);
        assert_eq!(piped.logs_ranged_opens, SEGMENTS as u64);
        assert_eq!(
            piped.segments_opened, SEGMENTS as u64,
            "one open per object (issue #3745)"
        );
        assert_eq!(
            piped, scan,
            "scan-phase accounting equals the sequential walk's"
        );
    }

    /// Partition 0, executed alone, takes every segment from the full drain's
    /// queue; the first GET of the second segment in drain order fails. The
    /// first segment's open is recorded, the second's failed open is not (no
    /// footer was decoded) and the statement fails there. A second execution
    /// over the same store, whose GETs pass through, records each of the six
    /// opens once (issue #3745).
    ///
    /// FLIP: recording the open where the segment is taken, before its open
    /// resolves (where `count_current_open` is set), reads `left: 2, right: 1`
    /// on the failed execution.
    #[tokio::test]
    async fn a_failed_open_records_no_segment_open() {
        use ravel_object_store::fault::{FaultKind, Rule, ScriptedFault};

        let d = drain_order(&fixture(None).await.1);
        let faults = FaultPlan::empty().with_rule(
            Rule::new(Op::Get, ScriptedFault::Permanent("injected".into()))
                .with_key_contains(key(d[1]))
                .with_occurrence(Occurrence::Nth(1)),
        );
        let (store, segments) = fixture_with_faults(None, faults).await;
        let run = |accounting: PhaseAccounting| {
            let plan = exec(&store, &segments, 2, 4, accounting);
            async move {
                let mut stream = plan
                    .execute(0, Arc::new(TaskContext::default()))
                    .expect("execute");
                let mut failed = false;
                while let Some(batch) = stream.next().await {
                    if batch.is_err() {
                        failed = true;
                        break;
                    }
                }
                failed
            }
        };

        let failed = PhaseAccounting::new();
        assert!(
            run(failed.clone()).await,
            "the second segment's failed GET fails the statement"
        );
        assert_eq!(
            store.fault_count(Op::Get, FaultKind::Permanent),
            1,
            "the fault fired"
        );
        assert_eq!(
            failed.scan().snapshot().segments_opened,
            1,
            "the first segment only: the second's open never decoded a footer"
        );

        let retried = PhaseAccounting::new();
        assert!(
            !run(retried.clone()).await,
            "the second execution passes through"
        );
        assert_eq!(store.fault_count(Op::Get, FaultKind::Permanent), 1);
        assert_eq!(retried.scan().snapshot().segments_opened, SEGMENTS as u64);
    }

    #[tokio::test]
    async fn a_partition_prefetches_its_next_segments_ranges() {
        // Four permits at two partitions: a share of 2, with permits to spare
        // so the limiter cannot be what stops segment 4.
        assert_eq!(fast_path_prefetch_share(4, 2), 2);
        prefetches_within_the_share(2, 4).await;
    }

    /// Two permits at two partitions is a share of 1, floored at 2: the next
    /// segment still opens under the hold. Fails against a share without the
    /// floor, where segment 2 never opens.
    #[tokio::test]
    async fn the_share_is_at_least_two() {
        assert_eq!(fast_path_prefetch_share(2, 2), 2);
        prefetches_within_the_share(2, 2).await;
    }

    /// With the second segment's GETs held, every row of the first is emitted:
    /// its decode is not waiting on the prefetch.
    ///
    /// Fails against an implementation that waits for the prefetches before
    /// draining the current segment (the first batch never arrives).
    #[tokio::test]
    async fn the_current_segment_drains_while_the_next_is_held() {
        let (store, segments) = fixture(None).await;
        let d = drain_order(&segments);
        let gate = store.hold(Op::Get, Some(key(d[1])), Occurrence::Always);
        let plan = exec(&store, &segments, 2, 4, PhaseAccounting::new());
        let mut stream = plan
            .execute(0, Arc::new(TaskContext::default()))
            .expect("execute");
        let mut rows = Vec::new();
        while rows.len() < BLOCKS as usize {
            let batch = tokio::time::timeout(Duration::from_secs(10), stream.next())
                .await
                .expect("the first segment drains under the hold")
                .expect("a batch")
                .expect("batch");
            rows.extend(timestamps(&[batch]));
        }
        assert_eq!(rows, rows_of(&d[..1]));
        assert!(
            held_on(&gate, d[1]),
            "the second segment's GET is still held"
        );

        let releaser = release_all(gate);
        let rest: Vec<RecordBatch> = stream.map(|b| b.expect("batch")).collect().await;
        releaser.abort();
        assert_eq!(timestamps(&rest), rows_of(&d[1..]));
    }

    /// The first segment the drain takes falls back to the row path for its
    /// last block while the second's open, claimed from the full drain's
    /// queue, is in flight behind it: the reopen is the one sequential open,
    /// the second segment's prefetch is consumed after it, and every row
    /// comes once, in drain order. The overflowing segment is segment 2, the
    /// first of the largest, so its extra page makes it the drain's first.
    ///
    /// Fails against a reopen that drops the in-flight prefetches (the
    /// second segment's rows are missing) and against counting the reopened
    /// segment again, whether in the DataFusion metric (`segments_opened`
    /// reads 7) or in `stats.phases[scan].segmentsOpened` (issue #3745): one
    /// object read by several ranged GETs (the first open, then the fallback
    /// reopen) still counts once.
    #[tokio::test]
    async fn a_fallback_reopen_drains_the_prefetches_behind_it() {
        let (store, segments) = fixture(Some(2)).await;
        let d = drain_order(&segments);
        assert_eq!(d[0], 2, "fixture precondition: the overflow drains first");
        let gate = store.hold(Op::Get, Some(key(d[1])), Occurrence::Always);
        let accounting = PhaseAccounting::new();
        let plan = exec(&store, &segments, 2, 4, accounting.clone());
        let mut stream = plan
            .execute(0, Arc::new(TaskContext::default()))
            .expect("execute");
        let mut rows = Vec::new();
        while rows.len() < BLOCKS as usize {
            let batch = tokio::time::timeout(Duration::from_secs(10), stream.next())
                .await
                .expect("segment 2 drains under the hold")
                .expect("a batch")
                .expect("batch");
            rows.extend(timestamps(&[batch]));
        }
        assert!(
            held_on(&gate, d[1]),
            "the second segment's open was issued before segment 2 finished"
        );
        assert_eq!(
            metric_total(&plan, "reopens"),
            1,
            "one reopen, on segment 2"
        );

        let releaser = release_all(gate);
        let rest: Vec<RecordBatch> = stream.map(|b| b.expect("batch")).collect().await;
        releaser.abort();
        rows.extend(timestamps(&rest));
        assert_eq!(rows, rows_of(&d));
        assert_eq!(metric_total(&plan, "reopens"), 1);
        assert_eq!(metric_total(&plan, "segments_opened"), SEGMENTS);
        assert_eq!(
            accounting.scan().snapshot().segments_opened,
            SEGMENTS as u64,
            "the reopened segment's second GET does not add a second open"
        );
        let (mut sequential_rows, _, _) = sequential(Some(2), 4).await;
        sequential_rows.sort_unstable();
        let mut sorted = rows.clone();
        sorted.sort_unstable();
        assert_eq!(sorted, sequential_rows);
    }

    /// A prefetched open's error surfaces at that segment's turn, after the
    /// segments before it have emitted every row.
    #[tokio::test]
    async fn a_prefetch_error_surfaces_at_its_own_segment() {
        let (store, mut segments) = fixture(None).await;
        let d = drain_order(&segments);
        segments[d[1]].segment_format_version = u32::MAX;
        let plan = exec(&store, &segments, 2, 4, PhaseAccounting::new());
        let mut stream = plan
            .execute(0, Arc::new(TaskContext::default()))
            .expect("execute");
        let mut rows = Vec::new();
        let err = loop {
            match stream.next().await.expect("an item before the end") {
                Ok(batch) => rows.extend(timestamps(&[batch])),
                Err(e) => break e,
            }
        };
        assert_eq!(
            rows,
            rows_of(&d[..1]),
            "the first segment is emitted whole first"
        );
        assert!(
            err.to_string().contains(&key(d[1])),
            "the error names the second segment: {err}"
        );
    }

    /// What partition 0 of a two-partition exec produced, executed alone, so
    /// on the full drain it takes every segment, under a fetch memory budget
    /// of `limit` bytes: its rows, `segments_opened`,
    /// `fast_path_ranged_segments`, `prefetch_memory_reopens`, and the scan
    /// phase's data objects touched, or the error the stream ended with.
    /// `pipelined: false` is [`sequential`]'s walk instead: one partition
    /// owning every segment, the pipeline off. Every reservation is checked
    /// released before an error is returned.
    async fn budgeted(
        limit: u64,
        pipelined: bool,
    ) -> Result<(Vec<i64>, usize, usize, usize, u64), DataFusionError> {
        let (store, segments) = fixture(None).await;
        let accounting = PhaseAccounting::new();
        let budget = Arc::new(ravel_memory::MemoryBudget::new(limit));
        let fetcher = ranged_fetcher(&store, 4).with_memory_budget(Arc::clone(&budget));
        let partitions = if pipelined { 2 } else { 1 };
        let exec = Arc::new(exec_with(
            fetcher,
            &segments,
            partitions,
            accounting.clone(),
        ));
        let plan: Arc<dyn ExecutionPlan> = if pipelined {
            exec
        } else {
            exec.with_fetch(Some(usize::MAX)).expect("fetch pushdown")
        };
        let mut stream = plan
            .execute(0, Arc::new(TaskContext::default()))
            .expect("execute");
        let mut rows = Vec::new();
        let drained = tokio::time::timeout(Duration::from_secs(10), async {
            while let Some(item) = stream.next().await {
                rows.extend(timestamps(&[item?]));
            }
            Ok::<(), DataFusionError>(())
        })
        .await
        .expect("the scan ends rather than retrying a refused open forever");
        drop(stream);
        assert_eq!(
            budget.reserved(),
            0,
            "every fetch reservation is released, on success and on error"
        );
        drained?;
        Ok((
            rows,
            metric_total(plan.as_ref(), "segments_opened"),
            metric_total(plan.as_ref(), "fast_path_ranged_segments"),
            metric_total(plan.as_ref(), "prefetch_memory_reopens"),
            accounting.scan().snapshot().data_objects_touched,
        ))
    }

    /// One partition, partition 0 of a two-partition exec executed alone: a
    /// ranged prefetch the fetch memory budget refuses does not fail a query
    /// the sequential walk runs. At the smallest budget the sequential walk
    /// completes in, the pipelined walk (share 2) is refused its second open,
    /// turns the pipeline off and retries the refused segment once at its
    /// turn, and returns the sequential walk's rows, segments opened,
    /// ranged-route count and data objects touched, with the retry counted
    /// exactly once. One byte below that budget the retry is refused too, and
    /// the query fails with the typed refusal, every reservation released.
    ///
    /// Fails against failing the query on the prefetch's refusal (the first
    /// pipelined run errors) and against retrying every refusal (the run one
    /// byte short never ends, and the timeout fires).
    #[tokio::test]
    async fn a_prefetch_refused_by_the_memory_budget_reopens_sequentially() {
        assert_eq!(fast_path_prefetch_share(4, 2), 2);
        let ceiling: u64 = 1 << 24;
        assert!(
            budgeted(ceiling, false).await.is_ok(),
            "the ceiling fits the sequential walk"
        );
        // The smallest budget the sequential walk completes in.
        let (mut lo, mut hi) = (0u64, ceiling);
        while hi - lo > 1 {
            let mid = lo + (hi - lo) / 2;
            if budgeted(mid, false).await.is_ok() {
                hi = mid;
            } else {
                lo = mid;
            }
        }
        let fits = hi;

        let unlimited = budgeted(ceiling, true)
            .await
            .expect("pipelined, no pressure");
        assert_eq!(unlimited.3, 0, "no refusal, no fallback reopen");

        let sequential = budgeted(fits, false).await.expect("sequential fits");
        let pipelined = budgeted(fits, true)
            .await
            .expect("the pipelined walk falls back instead of failing");
        assert_eq!(sequential.0, rows_of(&[0, 1, 2, 3, 4, 5]));
        let d = drain_order(&fixture(None).await.1);
        assert_eq!(pipelined.0, rows_of(&d), "the drain's rows, in drain order");
        let mut sorted = pipelined.0.clone();
        sorted.sort_unstable();
        assert_eq!(
            (&sorted, pipelined.1, pipelined.2, pipelined.4),
            (&sequential.0, sequential.1, sequential.2, sequential.4),
            "rows, segments opened, ranged opens and data objects touched match \
             the sequential walk"
        );
        assert_eq!((sequential.1, sequential.2, sequential.4), (6, 6, 6));
        assert_eq!(
            (sequential.3, pipelined.3),
            (0, 1),
            "the fallback is counted once, on the pipelined run only"
        );

        for pipelined in [false, true] {
            let err = budgeted(fits - 1, pipelined)
                .await
                .expect_err("one byte short refuses the sequential open too");
            assert!(
                is_fetch_memory_refusal(&err),
                "the typed refusal surfaces (pipelined {pipelined}): {err}"
            );
        }
    }

    /// The largest budget [`fits_with`] bisects from; every run fits in it.
    const CEILING: u64 = 1 << 24;

    /// The wait for a fan-out turn under a driver that polls one partition
    /// at a time ([`Drive::Lockstep`], [`Drive::Order`], [`reopen_refused`]):
    /// the sibling a narrowed partition waits on is not polled while it
    /// waits, so its turn never comes and the wait only delays the refusal.
    const SERIAL_DRIVER_WAIT: Duration = Duration::from_millis(1);

    /// How [`run_statement`] drives the partitions of one exec.
    #[derive(Clone)]
    enum Drive {
        /// One item from each live partition in turn, partition 0 first.
        Lockstep,
        /// One spawned task per partition.
        Spawned,
        /// Each listed partition to its end, in the order given.
        Order(Vec<usize>),
    }

    /// What every partition of one statement produced.
    struct Statement {
        /// Each partition's timestamps, in emitted order.
        rows: Vec<Vec<i64>>,
        plan: Arc<dyn ExecutionPlan>,
        scan: QueryAccountingSnapshot,
    }

    impl Statement {
        fn metric(&self, name: &str) -> usize {
            metric_total(self.plan.as_ref(), name)
        }
    }

    /// The fixture's rows for `segments`, in that order.
    pub(super) fn rows_of(segments: &[usize]) -> Vec<i64> {
        segments
            .iter()
            .flat_map(|&s| (0..BLOCKS).map(move |j| s as i64 * SPAN + j))
            .collect()
    }

    /// Executes every partition of ONE exec over the fixture (segment
    /// `overflow`, if any, falling back to the `attrs_raw` reopen), at
    /// `partitions` partitions and 4 GET permits, under one fetch memory
    /// budget of `limit` bytes, driven by `drive`. Every stream is dropped
    /// and the budget's reserved bytes are asserted 0 before any error is
    /// returned. `pipelined: false` turns the pipeline off the way
    /// [`sequential`] does.
    async fn run_statement(
        limit: u64,
        partitions: usize,
        overflow: Option<usize>,
        pipelined: bool,
        drive: Drive,
    ) -> Result<Statement, DataFusionError> {
        let (store, segments) = fixture(overflow).await;
        let accounting = PhaseAccounting::new();
        let budget = Arc::new(ravel_memory::MemoryBudget::new(limit));
        let fetcher = ranged_fetcher(&store, 4).with_memory_budget(Arc::clone(&budget));
        let exec = Arc::new(exec_with(
            fetcher,
            &segments,
            partitions,
            accounting.clone(),
        ));
        if !matches!(drive, Drive::Spawned) {
            exec.prefetch_pool.set_admission_wait(SERIAL_DRIVER_WAIT);
        }
        let plan: Arc<dyn ExecutionPlan> = if pipelined {
            exec
        } else {
            exec.with_fetch(Some(usize::MAX)).expect("fetch pushdown")
        };
        let streams: Vec<SendableRecordBatchStream> = (0..partitions)
            .map(|p| {
                plan.execute(p, Arc::new(TaskContext::default()))
                    .expect("execute")
            })
            .collect();
        let mut rows = vec![Vec::new(); partitions];
        let outcome = tokio::time::timeout(
            Duration::from_secs(10),
            drive_streams(streams, drive, &mut rows),
        )
        .await
        .expect("the statement ends rather than waiting or retrying forever");
        assert_eq!(
            budget.reserved(),
            0,
            "every stream dropped releases every fetch reservation"
        );
        outcome?;
        Ok(Statement {
            rows,
            plan,
            scan: accounting.scan().snapshot(),
        })
    }

    /// Drives `streams` (partition `p` at index `p`) to their ends, or to the
    /// first error, collecting each partition's timestamps into `rows`. Every
    /// stream is dropped before this returns.
    async fn drive_streams(
        streams: Vec<SendableRecordBatchStream>,
        drive: Drive,
        rows: &mut [Vec<i64>],
    ) -> Result<(), DataFusionError> {
        match drive {
            Drive::Lockstep => {
                let mut live: Vec<Option<SendableRecordBatchStream>> =
                    streams.into_iter().map(Some).collect();
                while live.iter().any(Option::is_some) {
                    for (p, slot) in live.iter_mut().enumerate() {
                        let Some(stream) = slot.as_mut() else {
                            continue;
                        };
                        match stream.next().await {
                            Some(Ok(batch)) => rows[p].extend(timestamps(&[batch])),
                            Some(Err(e)) => return Err(e),
                            None => *slot = None,
                        }
                    }
                }
                Ok(())
            }
            Drive::Spawned => {
                let tasks: Vec<_> = streams
                    .into_iter()
                    .map(|mut stream| {
                        tokio::spawn(async move {
                            let mut out = Vec::new();
                            while let Some(item) = stream.next().await {
                                out.extend(timestamps(&[item?]));
                            }
                            Ok::<_, DataFusionError>(out)
                        })
                    })
                    .collect();
                let mut first_error = None;
                for (p, task) in tasks.into_iter().enumerate() {
                    match task.await.expect("partition task") {
                        Ok(out) => rows[p] = out,
                        Err(e) => {
                            first_error.get_or_insert(e);
                        }
                    }
                }
                first_error.map_or(Ok(()), Err)
            }
            Drive::Order(order) => {
                let mut live: Vec<Option<SendableRecordBatchStream>> =
                    streams.into_iter().map(Some).collect();
                for p in order {
                    let Some(mut stream) = live[p].take() else {
                        continue;
                    };
                    while let Some(item) = stream.next().await {
                        rows[p].extend(timestamps(&[item?]));
                    }
                }
                Ok(())
            }
        }
    }

    /// The smallest budget at which `partitions` partitions with the
    /// pipeline off, driven by `drive`, complete.
    async fn fits_with(partitions: usize, overflow: Option<usize>, drive: Drive) -> u64 {
        assert!(
            run_statement(CEILING, partitions, overflow, false, drive.clone())
                .await
                .is_ok(),
            "the ceiling fits"
        );
        let (mut lo, mut hi) = (0u64, CEILING);
        while hi - lo > 1 {
            let mid = lo + (hi - lo) / 2;
            if run_statement(mid, partitions, overflow, false, drive.clone())
                .await
                .is_ok()
            {
                hi = mid;
            } else {
                lo = mid;
            }
        }
        hi
    }

    /// Whether partition `p`'s slot holds a prefetch that resolved with an
    /// open scan.
    fn holds_open_prefetch(exec: &LogsScanExec, p: usize) -> bool {
        exec.prefetch_pool
            .slot(p)
            .expect("slot")
            .prefetched
            .iter()
            .any(|f| matches!(&f.open, PrefetchOpen::Ready { opened, .. } if matches!(**opened, Ok(Some(_)))))
    }

    /// What [`reopen_refused`] observed.
    struct ReopenRun {
        rows: [Vec<i64>; 2],
        exec: Arc<LogsScanExec>,
        /// Whether partition 1 held its current open and an open prefetch
        /// while partition 0's `attrs_raw` reopen GET was held.
        sibling_held_both: bool,
        /// Calls the hold gate held for the reopen, counted when partition 0
        /// was parked on it.
        reopen_held: usize,
        /// How the statement ended, observed after every stream was dropped
        /// and the reserved bytes checked.
        outcome: Result<(), DataFusionError>,
    }

    /// The overflow fixture (segment 2's last block falls back to the
    /// `attrs_raw` reopen, and segment 2 is the first the full drain takes)
    /// at two partitions under a budget of `limit`, in a forced order:
    /// partition 0 takes segment 2, drains its three clean blocks and parks
    /// on its reopen's first GET, held by a gate on segment 2's key; only
    /// then is partition 1 polled until it has emitted its first batch, which
    /// leaves it holding the third drained segment's open and the fourth's
    /// prefetch; then the gate releases everything and partition 0, then
    /// partition 1, run to their ends. Every stream is dropped and reserved
    /// bytes are asserted 0 before the outcome is returned.
    async fn reopen_refused(limit: u64) -> ReopenRun {
        let (store, segments) = fixture(Some(2)).await;
        assert_eq!(
            drain_order(&segments)[0],
            2,
            "fixture precondition: the overflow drains first"
        );
        let budget = Arc::new(ravel_memory::MemoryBudget::new(limit));
        let fetcher = ranged_fetcher(&store, 4).with_memory_budget(Arc::clone(&budget));
        let exec = Arc::new(exec_with(fetcher, &segments, 2, PhaseAccounting::new()));
        exec.prefetch_pool.set_admission_wait(SERIAL_DRIVER_WAIT);
        let gate = store.hold(Op::Get, Some(key(2)), Occurrence::Always);
        let mut s0 = exec
            .execute(0, Arc::new(TaskContext::default()))
            .expect("execute 0");
        let mut s1 = exec
            .execute(1, Arc::new(TaskContext::default()))
            .expect("execute 1");
        let mut rows = [Vec::new(), Vec::new()];
        let mut sibling_held_both = false;
        let mut reopen_held = 0;
        let outcome = tokio::time::timeout(Duration::from_secs(10), async {
            reopen_held = loop {
                match futures::poll!(s0.next()) {
                    Poll::Ready(Some(item)) => rows[0].extend(timestamps(&[item?])),
                    Poll::Ready(None) => {
                        return Err(DataFusionError::Internal(
                            "partition 0 ended before its reopen".into(),
                        ));
                    }
                    Poll::Pending => {
                        if rows[0].len() == BLOCKS as usize - 1 && held_on(&gate, 2) {
                            break gate.held_count();
                        }
                        for id in gate.held() {
                            gate.release(id);
                        }
                        tokio::task::yield_now().await;
                    }
                }
            };
            loop {
                match futures::poll!(s1.next()) {
                    Poll::Ready(Some(item)) => {
                        rows[1].extend(timestamps(&[item?]));
                        break;
                    }
                    Poll::Ready(None) => {
                        return Err(DataFusionError::Internal(
                            "partition 1 ended before its first batch".into(),
                        ));
                    }
                    Poll::Pending => tokio::task::yield_now().await,
                }
            }
            sibling_held_both = holds_open_prefetch(&exec, 1);
            let releaser = release_all(gate.clone());
            let drained = async {
                while let Some(item) = s0.next().await {
                    rows[0].extend(timestamps(&[item?]));
                }
                while let Some(item) = s1.next().await {
                    rows[1].extend(timestamps(&[item?]));
                }
                Ok::<(), DataFusionError>(())
            }
            .await;
            releaser.abort();
            drained
        })
        .await
        .expect("the statement ends rather than waiting or retrying forever");
        drop(s0);
        drop(s1);
        assert_eq!(budget.reserved(), 0, "every fetch reservation is released");
        ReopenRun {
            rows,
            exec,
            sibling_held_both,
            reopen_held,
            outcome,
        }
    }

    /// `name`'s value on partition `p` alone.
    fn partition_metric(plan: &dyn ExecutionPlan, name: &str, p: usize) -> usize {
        plan.metrics()
            .expect("metrics")
            .iter()
            .filter(|m| {
                m.value().name() == name && m.labels().is_empty() && m.partition() == Some(p)
            })
            .map(|m| m.value().as_usize())
            .sum()
    }

    /// The smallest budget the one-partition pipeline-off run completes in.
    pub(super) async fn fits_1() -> u64 {
        fits_with(1, None, Drive::Order(vec![0])).await
    }

    /// The smallest budget the two-partition pipeline-off run, driven in
    /// lockstep, completes in.
    async fn fits_2(overflow: Option<usize>) -> u64 {
        fits_with(2, overflow, Drive::Lockstep).await
    }

    /// At two partitions in lockstep and the budget the pipeline-off run
    /// needs, partition 0 holds its current open and a prefetch when
    /// partition 1's first open is refused: the refusal drops partition 0's
    /// prefetch, hands its segment back, and partition 1's retry succeeds.
    /// Segments opened, the route split and data objects touched are the
    /// pipeline-off run's. The pipeline-off run (a pushed fetch) keeps the
    /// static deal; the pipelined run is a full drain, so which partition
    /// takes which segment differs, and its rows are each segment's exactly
    /// once, each partition's in drain order.
    ///
    /// Fails against the branch before the pool (partition 1 holds nothing
    /// behind its open and fails with no retry), against dropping only the
    /// refused partition's own prefetches (the retry is refused again),
    /// and against dropping without handing the segments back (the dropped
    /// prefetch's segment is missing).
    #[tokio::test]
    async fn a_refused_open_drops_every_partitions_prefetches_and_retries_once() {
        assert_eq!(fast_path_prefetch_share(4, 2), 2);
        let fits_1 = fits_1().await;
        let fits_2 = fits_2(None).await;
        assert!(fits_2 >= fits_1, "{fits_2} >= {fits_1}");
        let off = run_statement(fits_2, 2, None, false, Drive::Lockstep)
            .await
            .expect("the pipeline-off run fits");
        assert_eq!(off.rows, [rows_of(&[0, 2, 4]), rows_of(&[1, 3, 5])]);
        let on = run_statement(fits_2, 2, None, true, Drive::Lockstep)
            .await
            .expect("the pipelined run retries instead of failing");
        assert_drained_once(&on.rows, &drain_order(&fixture(None).await.1));
        assert_eq!(
            (
                on.metric("segments_opened"),
                on.metric("fast_path_ranged_segments"),
                on.scan.data_objects_touched
            ),
            (6, 6, 6)
        );
        let reopens = on.metric("prefetch_memory_reopens");
        assert!(
            (1..=2).contains(&reopens),
            "a refusal occurs and each partition retries at most once: {reopens}"
        );
        let revocations = on.metric("prefetch_revocations");
        assert!(
            revocations <= 2,
            "at most one prefetch per partition: {revocations}"
        );
        assert_eq!(off.metric("prefetch_memory_reopens"), 0);
    }

    /// Two partitions on spawned tasks at the two-partition pipeline-off
    /// budget both complete with the pipeline-off rows, each once. One byte
    /// below the
    /// one-partition pipeline-off budget, which no interleaving of the two
    /// tasks completes in, the run ends with the typed refusal inside the
    /// timeout. Both runs release every reservation once their streams are
    /// dropped ([`run_statement`]), and so does dropping both streams after
    /// their first batch, while each slot holds an open prefetch and the
    /// plan is still alive.
    ///
    /// Fails against retrying every refusal (the run one byte short never
    /// ends and the timeout fires) and against a `Drop` that does not clear
    /// the stream's slot (the cancelled prefetches stay reserved).
    #[test]
    fn all_partitions_spawned_match_the_sequential_walk_below_the_pipelined_peak() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build()
            .expect("runtime");
        // The body runs on a worker so the timeout below still fires if a
        // refused open retried forever inside one poll; the shutdown then
        // abandons that worker instead of waiting for it.
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            rt.block_on(async {
                let body = tokio::spawn(spawned_partitions());
                match tokio::time::timeout(Duration::from_secs(60), body).await {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
                    Ok(Err(e)) => panic!("test body task: {e}"),
                    Err(_) => panic!("the test body never ended"),
                }
            });
        }));
        rt.shutdown_timeout(Duration::from_secs(1));
        if let Err(panic) = outcome {
            std::panic::resume_unwind(panic);
        }
    }

    /// The body of
    /// [`all_partitions_spawned_match_the_sequential_walk_below_the_pipelined_peak`].
    async fn spawned_partitions() {
        let fits_1 = fits_1().await;
        let fits_2 = fits_2(None).await;
        let off = run_statement(fits_2, 2, None, false, Drive::Lockstep)
            .await
            .expect("pipeline off fits");
        let spawned = run_statement(fits_2, 2, None, true, Drive::Spawned)
            .await
            .expect("both spawned partitions complete");
        let sorted = |rows: &[Vec<i64>]| {
            let mut all: Vec<i64> = rows.concat();
            all.sort_unstable();
            all
        };
        assert_eq!(sorted(&spawned.rows), sorted(&off.rows));
        // The spawned run is a full drain: which partition takes which
        // segment depends on the schedule, so the pin is each segment once
        // and each partition's own rows in drain order.
        assert_drained_once(&spawned.rows, &drain_order(&fixture(None).await.1));
        assert_eq!(spawned.metric("segments_opened"), 6);

        let err = run_statement(fits_1 - 1, 2, None, true, Drive::Spawned)
            .await
            .err()
            .expect("one byte below the one-partition fit refuses");
        assert!(is_fetch_memory_refusal(&err), "typed refusal: {err}");

        let (store, segments) = fixture(None).await;
        let budget = Arc::new(ravel_memory::MemoryBudget::new(CEILING));
        let fetcher = ranged_fetcher(&store, 4).with_memory_budget(Arc::clone(&budget));
        let exec = exec_with(fetcher, &segments, 2, PhaseAccounting::new());
        let mut streams: Vec<SendableRecordBatchStream> = (0..2)
            .map(|p| {
                exec.execute(p, Arc::new(TaskContext::default()))
                    .expect("execute")
            })
            .collect();
        for stream in &mut streams {
            stream
                .next()
                .await
                .expect("a first batch")
                .expect("first batch");
        }
        assert!(
            holds_open_prefetch(&exec, 0) && holds_open_prefetch(&exec, 1),
            "each slot holds an open prefetch when the streams are dropped"
        );
        drop(streams);
        assert_eq!(
            budget.reserved(),
            0,
            "dropped streams release their prefetches with the plan still alive"
        );
    }

    /// Partition 1 alone is polled until it holds its current open and a
    /// prefetch, at the two-partition pipeline-off budget: on the full drain
    /// those are the first two segments in drain order. Then only partition
    /// 0 is polled: its first open (the third segment) is refused, it drops
    /// partition 1's prefetch from its own task, retries and finishes every
    /// segment left in the queue with partition 1 never polled in between.
    /// Partition 1 then reopens the second segment from the segments handed
    /// back to it.
    ///
    /// Fails against any design in which the refused open waits for
    /// partition 1 to be polled (the timeout fires), against dropping only
    /// partition 0's own prefetches (its retry is refused again), and
    /// against handing the second segment back into partition 0's work or
    /// into the shared queue (partition 0's rows gain it, partition 1's lose
    /// it).
    #[tokio::test]
    async fn the_refused_partition_completes_without_its_sibling_being_polled() {
        let fits_2 = fits_2(None).await;
        let (store, segments) = fixture(None).await;
        let d = drain_order(&segments);
        let budget = Arc::new(ravel_memory::MemoryBudget::new(fits_2));
        let fetcher = ranged_fetcher(&store, 4).with_memory_budget(Arc::clone(&budget));
        let exec = exec_with(fetcher, &segments, 2, PhaseAccounting::new());
        let mut s0 = exec
            .execute(0, Arc::new(TaskContext::default()))
            .expect("execute 0");
        let mut s1 = exec
            .execute(1, Arc::new(TaskContext::default()))
            .expect("execute 1");

        let mut rows1 = timestamps(&[s1
            .next()
            .await
            .expect("partition 1's first batch")
            .expect("batch")]);
        assert!(
            holds_open_prefetch(&exec, 1),
            "partition 1 holds the second segment's prefetch"
        );

        let rows0 = tokio::time::timeout(Duration::from_secs(10), async {
            let mut rows = Vec::new();
            while let Some(item) = s0.next().await {
                rows.extend(timestamps(&[item.expect("partition 0 completes")]));
            }
            rows
        })
        .await
        .expect("partition 0 completes without partition 1 being polled");
        assert_eq!(rows0, rows_of(&d[2..]));
        assert_eq!(partition_metric(&exec, "prefetch_memory_reopens", 0), 1);
        assert_eq!(partition_metric(&exec, "prefetch_revocations", 0), 1);
        drop(s0);
        assert!(
            budget.reserved() > 0,
            "partition 1's current open is still held"
        );

        while let Some(item) = s1.next().await {
            rows1.extend(timestamps(&[item.expect("partition 1 completes")]));
        }
        assert_eq!(
            rows1,
            rows_of(&d[..2]),
            "the second segment is reopened from handed_back"
        );
        drop(s1);
        assert_eq!(budget.reserved(), 0);
    }

    /// One partition taking all six segments from the full drain's queue,
    /// share 4, at the budget the pipeline-off run needs: the first segment
    /// opens, the three prefetches claimed behind it are refused, and the
    /// first of them is consumed refused at its turn, which drops the other
    /// two and retries it once. The dropped segments go back to work in
    /// owned order, so rows come in drain order, every segment once.
    ///
    /// Fails against popping from the front in the revoker's drain or in the
    /// owner's hand-back drain (the third and fourth segments swap), against
    /// dropping without handing back (they are missing), against leaving the
    /// pipeline on (the retried segment's prefetches are refused and retried
    /// again, two reopens), and against failing the query at the consumed
    /// prefetch's refusal.
    #[tokio::test]
    async fn released_prefetches_go_back_to_work_in_owned_order() {
        assert_eq!(fast_path_prefetch_share(4, 1), 4);
        let fits_1 = fits_1().await;
        let run = run_statement(fits_1, 1, None, true, Drive::Order(vec![0]))
            .await
            .expect("the pipelined run retries instead of failing");
        assert_eq!(run.rows, [rows_of(&drain_order(&fixture(None).await.1))]);
        assert_eq!(run.metric("segments_opened"), 6);
        assert_eq!(run.metric("prefetch_memory_reopens"), 1);
        assert_eq!(
            run.metric("prefetch_revocations"),
            2,
            "the third and fourth segments' refused prefetches"
        );
    }

    /// The fixture variant whose segment 2 falls back to the `attrs_raw`
    /// reopen, in the order [`reopen_refused`] forces: partition 1 takes its
    /// current open and a prefetch while partition 0 is parked on its
    /// reopen's first GET, so the reopen is refused once released. The
    /// refusal drops both partitions' prefetches and retries the row-path
    /// reopen with the same `skip`. Each partition keeps the segments it
    /// claimed: partition 0 its current segment and its handed-back
    /// prefetch, then what is left in the queue; partition 1 its open and
    /// its handed-back prefetch. Every row comes once.
    ///
    /// The budget is the smallest at which partition 1 holds both opens at
    /// that point, bisected.
    ///
    /// Fails against the reopen's refusal still failing the query, against
    /// retrying it as a fast-path open (segment 2's first three rows come
    /// twice), against losing `skip` (the same), and against not handing
    /// partition 1's prefetch back (partition 1 loses its rows).
    #[tokio::test]
    async fn a_refused_attrs_raw_reopen_drops_the_prefetches_behind_it() {
        let fits_2 = fits_2(Some(2)).await;
        let off = run_statement(fits_2, 2, Some(2), false, Drive::Lockstep)
            .await
            .expect("pipeline off fits");
        assert_eq!(off.rows, [rows_of(&[0, 2, 4]), rows_of(&[1, 3, 5])]);
        assert_eq!(off.metric("reopens"), 1);
        let d = drain_order(&fixture(Some(2)).await.1);

        // Whether partition 1 held both opens at the park point depends only
        // on what happened before it, not on how the run then ends.
        assert!(reopen_refused(CEILING).await.sibling_held_both);
        let (mut lo, mut hi) = (fits_2, CEILING);
        while hi - lo > 1 {
            let mid = lo + (hi - lo) / 2;
            if reopen_refused(mid).await.sibling_held_both {
                hi = mid;
            } else {
                lo = mid;
            }
        }
        let run = reopen_refused(hi).await;
        if let Err(e) = &run.outcome {
            panic!("the refused reopen is retried: {e}");
        }
        assert!(run.sibling_held_both);
        assert_eq!(
            run.reopen_held, 1,
            "the gate parked partition 0 on the reopen"
        );
        assert_eq!(
            run.rows.to_vec(),
            [rows_of(&[d[0], d[1], d[4], d[5]]), rows_of(&[d[2], d[3]])]
        );
        let plan = run.exec.as_ref();
        assert_eq!(metric_total(plan, "reopens"), 1);
        assert_eq!(partition_metric(plan, "prefetch_memory_reopens", 0), 1);
        assert_eq!(metric_total(plan, "prefetch_memory_reopens"), 1);
        assert!(partition_metric(plan, "prefetch_revocations", 0) >= 1);
    }

    /// Two statements over clones of one fetcher share one budget, one
    /// partition each, share 4, at twice the one-partition pipeline-off
    /// budget. Statement 1 is driven to its first batch; statement 2's first
    /// open is then refused, its own pool holds nothing to drop, its one
    /// retry is refused too, and it ends with the typed refusal at once,
    /// leaving the budget where it found it. Statement 1 then completes.
    ///
    /// Fails against a refused open that waits for statement 1 (the timeout
    /// fires) and against retrying more than once (two reopens counted).
    #[tokio::test]
    async fn another_statements_prefetches_fail_an_open_fast_and_typed() {
        let limit = 2 * fits_1().await;
        let (store, segments) = fixture(None).await;
        let budget = Arc::new(ravel_memory::MemoryBudget::new(limit));
        let fetcher = ranged_fetcher(&store, 4).with_memory_budget(Arc::clone(&budget));
        let one = exec_with(fetcher.clone(), &segments, 1, PhaseAccounting::new());
        let two = exec_with(fetcher, &segments, 1, PhaseAccounting::new());
        let mut s1 = one
            .execute(0, Arc::new(TaskContext::default()))
            .expect("execute 1");
        let mut rows1 = timestamps(&[s1
            .next()
            .await
            .expect("statement 1's first batch")
            .expect("batch")]);
        let before = budget.reserved();
        assert!(before > 0, "statement 1 holds its opens");

        let mut s2 = two
            .execute(0, Arc::new(TaskContext::default()))
            .expect("execute 2");
        let ended = tokio::time::timeout(Duration::from_secs(10), async {
            while let Some(item) = s2.next().await {
                item?;
            }
            Ok::<(), DataFusionError>(())
        })
        .await
        .expect("statement 2 ends rather than waiting for statement 1");
        let err = ended.expect_err("statement 2 is refused twice");
        assert!(is_fetch_memory_refusal(&err), "typed refusal: {err}");
        assert_eq!(metric_total(&two, "prefetch_memory_reopens"), 1);
        drop(s2);
        assert_eq!(budget.reserved(), before);

        while let Some(item) = s1.next().await {
            rows1.extend(timestamps(&[item.expect("statement 1 completes")]));
        }
        assert_eq!(rows1, rows_of(&drain_order(&segments)));
        drop(s1);
        assert_eq!(budget.reserved(), 0);
    }

    /// What [`edge`] left behind: both streams, the rows each emitted so far,
    /// the plan their metrics live on, and the budget.
    struct Edge {
        plan: Arc<dyn ExecutionPlan>,
        s0: SendableRecordBatchStream,
        s1: SendableRecordBatchStream,
        rows: [Vec<i64>; 2],
        budget: Arc<ravel_memory::MemoryBudget>,
    }

    /// Two partitions of one statement under one fetch memory budget of
    /// `limit`. Partition 1 is polled to its first batch, so it holds its
    /// first segment's open; then partition 0 alone, until it narrows the
    /// statement's fan-out (`fan_out_narrowings` on partition 0 moves) or
    /// ends, or the error it ended with. The fixture has `count` segments.
    async fn edge(limit: u64, pipelined: bool, count: usize) -> Result<Edge, DataFusionError> {
        let (store, segments) = fixture_of(count, None, FaultPlan::empty()).await;
        let budget = Arc::new(ravel_memory::MemoryBudget::new(limit));
        let fetcher = ranged_fetcher(&store, 4).with_memory_budget(Arc::clone(&budget));
        let exec = Arc::new(exec_with(fetcher, &segments, 2, PhaseAccounting::new()));
        let plan: Arc<dyn ExecutionPlan> = if pipelined {
            exec
        } else {
            exec.with_fetch(Some(usize::MAX)).expect("fetch pushdown")
        };
        let mut s0 = plan
            .execute(0, Arc::new(TaskContext::default()))
            .expect("execute 0");
        let mut s1 = plan
            .execute(1, Arc::new(TaskContext::default()))
            .expect("execute 1");
        let mut rows = [Vec::new(), Vec::new()];
        tokio::time::timeout(Duration::from_secs(10), async {
            let first = s1.next().await.expect("partition 1's first batch")?;
            rows[1].extend(timestamps(&[first]));
            while partition_metric(plan.as_ref(), "fan_out_narrowings", 0) == 0 {
                match futures::poll!(s0.next()) {
                    Poll::Ready(Some(item)) => rows[0].extend(timestamps(&[item?])),
                    Poll::Ready(None) => break,
                    Poll::Pending => tokio::task::yield_now().await,
                }
            }
            Ok::<(), DataFusionError>(())
        })
        .await
        .expect("partition 0 parks or ends")?;
        Ok(Edge {
            plan,
            s0,
            s1,
            rows,
            budget,
        })
    }

    /// `stream`'s timestamps to its end, or its first error.
    async fn drain(stream: &mut SendableRecordBatchStream) -> Result<Vec<i64>, DataFusionError> {
        let mut rows = Vec::new();
        while let Some(item) = stream.next().await {
            rows.extend(timestamps(&[item?]));
        }
        Ok(rows)
    }

    /// Issue #3899. At the smallest budget one partition's sequential walk
    /// completes in, which the two-partition walk exceeds, partition 1 holds
    /// its first segment's open (segment 1 under the static deal of the
    /// pipeline-off run, the drain's first on the pipelined full drain) when
    /// partition 0's first open is refused, and its retry is refused again.
    /// Partition 0 narrows the statement's fan-out once and waits; partition
    /// 1, polled alone, finishes that segment and then waits behind
    /// partition 0 rather than opening another. Driven together, the two
    /// partitions then open one segment at a time. With the pipeline off,
    /// rows per partition equal an unlimited run's; on the full drain every
    /// segment's rows come once, each partition's in drain order. Segments
    /// opened are six and exactly one narrowing is counted.
    ///
    /// Fails against returning the retry's refusal (partition 0 ends with
    /// the fetch refusal inside [`edge`]), against letting partition 1 take
    /// the next turn ahead of the narrowed partition (partition 1 emits a
    /// second segment while partition 0 waits), and against any order
    /// change in a partition's rows.
    #[tokio::test]
    async fn an_open_refused_by_its_own_fan_out_waits_for_a_turn() {
        let fits_1 = fits_1().await;
        let fits_2 = fits_2(None).await;
        assert!(
            fits_1 < fits_2,
            "two partitions at once need more than one: {fits_1} < {fits_2}"
        );
        let d = drain_order(&fixture(None).await.1);
        let unlimited = run_statement(CEILING, 2, None, true, Drive::Lockstep)
            .await
            .expect("unlimited");
        assert_drained_once(&unlimited.rows, &d);
        assert_eq!(unlimited.metric("fan_out_narrowings"), 0);
        let unlimited_off = run_statement(CEILING, 2, None, false, Drive::Lockstep)
            .await
            .expect("unlimited, pipeline off");
        assert_eq!(
            unlimited_off.rows,
            [rows_of(&[0, 2, 4]), rows_of(&[1, 3, 5])]
        );
        for pipelined in [false, true] {
            // Partition 1, polled first, owns segment 1 under the static
            // deal and takes the drain's first segment from the queue.
            let first = if pipelined { d[0] } else { 1 };
            let Edge {
                plan,
                mut s0,
                mut s1,
                mut rows,
                budget,
            } = edge(fits_1, pipelined, SEGMENTS)
                .await
                .unwrap_or_else(|e| panic!("partition 0 failed (pipelined {pipelined}): {e}"));
            assert_eq!(
                partition_metric(plan.as_ref(), "fan_out_narrowings", 0),
                1,
                "partition 0 narrowed the fan-out (pipelined {pipelined})"
            );
            assert!(rows[0].is_empty(), "partition 0 parked before any row");
            // Partition 1 alone finishes its first segment, then waits
            // behind partition 0 instead of opening another.
            let mut pending_polls = 0;
            tokio::time::timeout(Duration::from_secs(10), async {
                while pending_polls < 50 {
                    match futures::poll!(s1.next()) {
                        Poll::Ready(Some(item)) => {
                            rows[1].extend(timestamps(&[item.expect("partition 1's batch")]));
                            pending_polls = 0;
                        }
                        Poll::Ready(None) => break,
                        Poll::Pending => pending_polls += 1,
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("partition 1 parks");
            assert_eq!(
                rows[1],
                rows_of(&[first]),
                "partition 1 waits for partition 0's turn after its first \
                 segment (pipelined {pipelined})"
            );
            let (r0, r1) = tokio::time::timeout(
                Duration::from_secs(10),
                futures::future::join(drain(&mut s0), drain(&mut s1)),
            )
            .await
            .expect("both partitions end");
            rows[0].extend(r0.expect("partition 0 completes"));
            rows[1].extend(r1.expect("partition 1 completes"));
            if pipelined {
                assert_drained_once(&rows, &d);
            } else {
                assert_eq!(rows.to_vec(), unlimited_off.rows);
            }
            assert_eq!(metric_total(plan.as_ref(), "fan_out_narrowings"), 1);
            assert_eq!(metric_total(plan.as_ref(), "segments_opened"), 6);
            drop(s0);
            drop(s1);
            assert_eq!(budget.reserved(), 0);
        }
    }

    /// Issue #3899. One byte below the smallest budget one partition's
    /// sequential walk completes in, no schedule fits: whichever way the two
    /// partitions are driven, the statement ends with the typed
    /// `FetchMemoryExhausted` refusal, carrying the budget's limit, inside
    /// the timeout and with every reservation released.
    ///
    /// Fails against waiting on a refusal no sibling's open can relieve
    /// (the timeout fires) and against narrowing into any other error.
    #[tokio::test]
    async fn a_budget_below_one_open_still_returns_the_typed_refusal() {
        let limit = fits_1().await - 1;
        for pipelined in [false, true] {
            for drive in [Drive::Lockstep, Drive::Spawned] {
                let err = run_statement(limit, 2, None, pipelined, drive)
                    .await
                    .err()
                    .expect("no schedule fits");
                let DataFusionError::External(inner) = &err else {
                    panic!("not an external error: {err}");
                };
                match inner.downcast_ref::<SqlError>() {
                    Some(SqlError::LogFetch(LogFetchError::FetchMemoryExhausted {
                        limit: refused_at,
                        ..
                    })) => assert_eq!(*refused_at, limit),
                    _ => panic!("not the typed refusal: {err}"),
                }
            }
        }
    }

    /// Issue #3899. When partition 0 has narrowed the fan-out and partition
    /// 1, which holds the open it waits on, is never polled again, partition
    /// 0 ends with the typed refusal once [`NARROWED_ADMISSION_WAIT`] has
    /// passed, not before. Partition 1 then completes its own segments.
    ///
    /// Fails against an unbounded wait (the paused clock reaches twice the
    /// bound first) and against returning before the bound.
    #[tokio::test]
    async fn a_narrowed_wait_is_bounded() {
        let fits_1 = fits_1().await;
        let started = tokio::time::Instant::now();
        let Edge {
            plan,
            mut s0,
            mut s1,
            mut rows,
            budget,
        } = edge(fits_1, false, SEGMENTS)
            .await
            .expect("partition 0 parks");
        assert_eq!(partition_metric(plan.as_ref(), "fan_out_narrowings", 0), 1);
        tokio::time::pause();
        let err = match tokio::time::timeout(2 * NARROWED_ADMISSION_WAIT, s0.next())
            .await
            .expect("partition 0's wait ends within the bound")
        {
            Some(Err(e)) => e,
            Some(Ok(_)) => panic!("partition 0 emitted a row without a turn"),
            None => panic!("partition 0 ended without its segments"),
        };
        // hygiene-allow: wall-clock -- `started` is a tokio Instant and the
        // clock is paused, so this reads the injected clock the bound runs on.
        assert!(
            started.elapsed() >= NARROWED_ADMISSION_WAIT,
            "waited {:?}",
            started.elapsed()
        );
        assert!(is_fetch_memory_refusal(&err), "typed refusal: {err}");
        drop(s0);
        rows[1].extend(drain(&mut s1).await.expect("partition 1 completes"));
        assert_eq!(rows[1], rows_of(&[1, 3, 5]));
        drop(s1);
        assert_eq!(budget.reserved(), 0);
    }

    /// Issue #3899. Partition 0 narrows the fan-out and parks at the head of
    /// the queue, and its consumer stops polling it. Partition 1, with
    /// segments 3, 5 and 7 still to open, pays [`NARROWED_ADMISSION_WAIT`]
    /// once, not once per segment: its paused-clock time to segment 7 is at
    /// least the bound and under twice the bound, and it opens all four of
    /// its segments. Partition 0, polled again while partition 1 holds
    /// segment 7, still ends with the typed refusal.
    ///
    /// Fails against a head past its own wait still blocking the turns
    /// behind it (partition 1 waits the bound at each of segments 3, 5 and
    /// 7, about three times the bound).
    #[tokio::test]
    async fn a_stale_narrowed_head_delays_a_sibling_once() {
        const COUNT: usize = 8;
        let fits_1 = fits_1().await;
        let started = tokio::time::Instant::now();
        let Edge {
            plan,
            mut s0,
            mut s1,
            mut rows,
            budget,
        } = edge(fits_1, false, COUNT).await.expect("partition 0 parks");
        assert_eq!(partition_metric(plan.as_ref(), "fan_out_narrowings", 0), 1);
        assert!(rows[0].is_empty(), "partition 0 parked before any row");
        tokio::time::pause();
        let to_segment_7 = 3 * BLOCKS as usize + 1;
        tokio::time::timeout(4 * NARROWED_ADMISSION_WAIT, async {
            while rows[1].len() < to_segment_7 {
                let batch = s1
                    .next()
                    .await
                    .expect("partition 1 reaches segment 7")
                    .expect("partition 1's batch");
                rows[1].extend(timestamps(&[batch]));
            }
        })
        .await
        .expect("partition 1 reaches segment 7 within four times the bound");
        let waited = started.elapsed();
        // hygiene-allow: wall-clock -- `started` is a tokio Instant and the
        // clock is paused, so `waited` reads the injected clock the bound
        // runs on.
        assert!(
            waited >= NARROWED_ADMISSION_WAIT && waited < 2 * NARROWED_ADMISSION_WAIT,
            "partition 1 waited {waited:?}"
        );
        let err = match futures::poll!(s0.next()) {
            Poll::Ready(Some(Err(e))) => e,
            Poll::Ready(Some(Ok(_))) => panic!("partition 0 emitted a row without a turn"),
            Poll::Ready(None) => panic!("partition 0 ended without its segments"),
            Poll::Pending => panic!("partition 0 kept waiting past its bound"),
        };
        assert!(is_fetch_memory_refusal(&err), "typed refusal: {err}");
        drop(s0);
        rows[1].extend(drain(&mut s1).await.expect("partition 1 completes"));
        assert_eq!(rows[1], rows_of(&[1, 3, 5, 7]));
        assert_eq!(partition_metric(plan.as_ref(), "segments_opened", 1), 4);
        drop(s1);
        assert_eq!(budget.reserved(), 0);
    }

    /// The snapshot indices of the segments partition `p` started opening,
    /// read off its `seg_open_start_offset` timeline points.
    fn opened_by(plan: &dyn ExecutionPlan, p: usize) -> Vec<usize> {
        let mut out: Vec<usize> = plan
            .metrics()
            .expect("metrics")
            .iter()
            .filter(|m| m.value().name() == "seg_open_start_offset" && m.partition() == Some(p))
            .filter_map(|m| {
                m.labels()
                    .iter()
                    .find(|l| l.name() == "segment")
                    .and_then(|l| l.value().parse().ok())
            })
            .collect();
        out.sort_unstable();
        out
    }

    /// Executes every partition of `plan`, then drains them one after
    /// another, partition 0 to its end before partition 1 is first polled,
    /// and returns each partition's rows.
    async fn drain_in_partition_order(plan: &Arc<dyn ExecutionPlan>, n: usize) -> Vec<Vec<i64>> {
        let mut streams: Vec<SendableRecordBatchStream> = (0..n)
            .map(|p| {
                plan.execute(p, Arc::new(TaskContext::default()))
                    .expect("execute")
            })
            .collect();
        let mut rows = Vec::new();
        for stream in &mut streams {
            rows.push(drain(stream).await.expect("partition completes"));
        }
        rows
    }

    /// Issue #5335, take-next rather than a better static deal: with every
    /// partition executed, partition 0 polled to its end before any other
    /// partition is polled opens every segment, in drain order, and the
    /// other partitions then open nothing and emit nothing. Whole-object and
    /// ranged routes alike, at two, three and five partitions.
    ///
    /// Fails against any static deal, whatever its order or balance
    /// (largest first, round-robin or least-loaded per-partition lists):
    /// partition 0 opens only its own list, and the others still have
    /// segments to open once polled.
    #[tokio::test]
    async fn partition_0_alone_drains_every_segment_and_leaves_the_rest_nothing() {
        for n in [2usize, 3, 5] {
            for ranged in [false, true] {
                let count = 2 * n + 1;
                let (store, segments) = fixture_of(count, None, FaultPlan::empty()).await;
                let fetcher = if ranged {
                    ranged_fetcher(&store, 4)
                } else {
                    LogSegmentFetcher::new(Arc::clone(&store) as Arc<dyn ObjectStoreBackend>)
                };
                let plan: Arc<dyn ExecutionPlan> =
                    Arc::new(exec_with(fetcher, &segments, n, PhaseAccounting::new()));
                let rows = drain_in_partition_order(&plan, n).await;
                let d = drain_order(&segments);
                assert_eq!(rows[0], rows_of(&d), "n {n} ranged {ranged}");
                assert_eq!(
                    opened_by(plan.as_ref(), 0),
                    (0..count).collect::<Vec<_>>(),
                    "partition 0 opens every segment (n {n} ranged {ranged})"
                );
                assert_eq!(partition_metric(plan.as_ref(), "segments_opened", 0), count);
                for (p, emitted) in rows.iter().enumerate().skip(1) {
                    assert!(emitted.is_empty(), "partition {p} emits nothing");
                    assert!(opened_by(plan.as_ref(), p).is_empty());
                    assert_eq!(partition_metric(plan.as_ref(), "segments_opened", p), 0);
                }
            }
        }
    }

    /// Issue #5335: the order segments leave the shared queue is descending
    /// `object_size`, ties by snapshot index, computed here from the
    /// fixture's sizes rather than through [`full_drain_units`]. One
    /// partition reading whole objects opens one segment at a time, so its
    /// rows come in that order.
    ///
    /// Fails against a queue in snapshot order (segment 0's rows lead), and
    /// against ties broken any other way (segments 2 to 5 share one size).
    #[tokio::test]
    async fn the_queue_hands_out_the_largest_object_first() {
        let (store, segments) = fixture(None).await;
        let mut expected: Vec<usize> = (0..segments.len()).collect();
        expected.sort_by(|&a, &b| {
            segments[b]
                .object_size
                .cmp(&segments[a].object_size)
                .then(a.cmp(&b))
        });
        let sizes: Vec<u64> = segments.iter().map(|s| s.object_size).collect();
        assert!(
            sizes.windows(2).any(|w| w[0] == w[1]) && sizes.windows(2).any(|w| w[0] < w[1]),
            "fixture precondition: sizes rise and tie somewhere: {sizes:?}"
        );
        let whole = LogSegmentFetcher::new(Arc::clone(&store) as Arc<dyn ObjectStoreBackend>);
        let plan: Arc<dyn ExecutionPlan> =
            Arc::new(exec_with(whole, &segments, 1, PhaseAccounting::new()));
        let rows = drain_in_partition_order(&plan, 1).await;
        assert_eq!(rows, [rows_of(&expected)], "sizes {sizes:?}");
    }

    /// Issue #5335: a fast-path scan with a pushed fetch, a limit hint or a
    /// confirmed `ts` TopK keeps the static deal. The limits here are above
    /// the scan's rows, so no scan opens a first wave. Partition 0, polled to
    /// its end before any other, opens exactly relevant segment `j` with
    /// `j % n == 0`, in snapshot order (which is also ascending minimum `ts`
    /// here, the TopK's visit order), and each other partition then opens
    /// exactly its own share.
    ///
    /// Fails against applying the shared queue to these scans too:
    /// partition 0 then opens every segment.
    #[tokio::test]
    async fn fetch_limit_hint_and_topk_scans_keep_the_static_deal() {
        use datafusion::physical_expr::expressions::Column;
        use datafusion::physical_plan::PhysicalExpr;
        use datafusion::physical_plan::expressions::DynamicFilterPhysicalExpr;

        for n in [2usize, 3] {
            let count = 2 * n + 1;
            let (store, segments) = fixture_of(count, None, FaultPlan::empty()).await;
            let base = || exec(&store, &segments, n, 4, PhaseAccounting::new());
            let ts: Arc<dyn PhysicalExpr> =
                Arc::new(Column::new("ts", crate::logs_schema::LOG_COL_TS));
            let filter = Arc::new(DynamicFilterPhysicalExpr::new(
                vec![ts],
                datafusion::physical_expr::expressions::lit(true),
            ));
            let shapes: [(&str, Arc<dyn ExecutionPlan>); 3] = [
                (
                    "fetch",
                    base().with_fetch(Some(usize::MAX)).expect("fetch pushdown"),
                ),
                (
                    "limit hint",
                    Arc::new(base().with_limit_hint(Some(usize::MAX))),
                ),
                (
                    "confirmed TopK",
                    Arc::new(base().with_topk(Some(TopKThreshold {
                        filter: Arc::clone(&filter),
                        confirmed: Some(super::super::threshold::TopKDirection::Ascending),
                    }))),
                ),
            ];
            for (shape, plan) in shapes {
                let rows = drain_in_partition_order(&plan, n).await;
                for (p, rows) in rows.iter().enumerate() {
                    let share: Vec<usize> = (0..count).filter(|j| j % n == p).collect();
                    assert_eq!(
                        opened_by(plan.as_ref(), p),
                        share,
                        "{shape}, n {n}: partition {p} opens its static share"
                    );
                    assert_eq!(*rows, rows_of(&share), "{shape}, n {n}: partition {p}");
                }
            }
        }
    }

    /// The snapshot indices of `segments` from the smallest object to the
    /// largest, ties by snapshot index.
    fn by_size(segments: &[SegmentRef]) -> Vec<usize> {
        let mut order: Vec<usize> = (0..segments.len()).collect();
        order.sort_by_key(|&idx| (segments[idx].object_size, idx));
        order
    }

    /// Each partition's queue when `order` is dealt `j % n`.
    fn dealt(order: &[usize], n: usize) -> Vec<Vec<usize>> {
        (0..n)
            .map(|p| order.iter().copied().skip(p).step_by(n).collect())
            .collect()
    }

    /// Each partition's queue behind `wave`: the wave's segment `p`, and then
    /// partition `p`'s share of the snapshot order without the wave.
    fn behind_the_wave(wave: &[usize], count: usize, n: usize) -> Vec<Vec<usize>> {
        let snapshot: Vec<usize> = (0..count).collect();
        let mut queues = dealt(&snapshot, n);
        for (p, queue) in queues.iter_mut().enumerate() {
            queue.retain(|idx| !wave.contains(idx));
            queue.splice(..0, wave.get(p).copied());
        }
        queues
    }

    /// Drains `scan` partition by partition and asserts that each opens its
    /// queue of `queues`, in that order, each open reported under the
    /// segment's snapshot index.
    async fn assert_opens(
        scan: LogsScanExec,
        segments: &[SegmentRef],
        queues: &[Vec<usize>],
        case: &str,
    ) {
        let plan: Arc<dyn ExecutionPlan> = Arc::new(scan);
        let drained = drain_in_partition_order(&plan, queues.len()).await;
        for (p, (rows, queue)) in drained.iter().zip(queues).enumerate() {
            let slots: Vec<usize> = queue
                .iter()
                .map(|&idx| (segments[idx].min_event_ts_ns / SPAN) as usize)
                .collect();
            assert_eq!(*rows, rows_of(&slots), "{case}, partition {p}");
            let mut opened = queue.clone();
            opened.sort_unstable();
            assert_eq!(opened_by(plan.as_ref(), p), opened, "{case}, partition {p}");
        }
    }

    /// ADR-5480, first wave amendment: under a pushed fetch or a limit hint
    /// one row below the scan's rows, partition `p` opens the `p`-th smallest
    /// segment and then its share of the snapshot order without the wave. The
    /// same fetch beside a confirmed `ts` TopK, or one row more, opens no
    /// wave. No speculative budget is installed.
    ///
    /// Fails against a unit that carries its place in the wave as its
    /// ordinal, and against a predicate that does not ask for a TopK.
    #[tokio::test]
    async fn a_limit_below_the_rows_opens_the_wave_then_the_snapshot_share() {
        use datafusion::physical_expr::expressions::Column;
        use datafusion::physical_plan::PhysicalExpr;
        use datafusion::physical_plan::expressions::DynamicFilterPhysicalExpr;

        use super::super::threshold::TopKDirection::Descending;

        for n in [2usize, 3] {
            let count = 2 * n + 1;
            let (store, mut segments) = fixture_of(count, None, FaultPlan::empty()).await;
            // The objects are written in `ts` order with sizes that differ by
            // a few bytes. Rotated, the snapshot order is not that order.
            segments.rotate_left(1);
            let snapshot: Vec<usize> = (0..count).collect();
            let by_size = by_size(&segments);
            let waved = behind_the_wave(&by_size[..n], count, n);
            let in_order = dealt(&snapshot, n);
            let by_ts = dealt(&topk_visit_order(&segments, Some(Descending)), n);
            let queues = [&waved, &dealt(&by_size, n), &in_order, &by_ts];
            for (i, a) in queues.iter().enumerate() {
                for b in &queues[i + 1..] {
                    assert_ne!(a, b, "the fixture tells the orders apart");
                }
            }
            let base = || exec(&store, &segments, n, 4, PhaseAccounting::new());
            let ts: Arc<dyn PhysicalExpr> =
                Arc::new(Column::new("ts", crate::logs_schema::LOG_COL_TS));
            let topk = TopKThreshold {
                filter: Arc::new(DynamicFilterPhysicalExpr::new(
                    vec![ts],
                    datafusion::physical_expr::expressions::lit(true),
                )),
                confirmed: Some(Descending),
            };
            let rows = count * BLOCKS as usize;
            let fetch = |limit| base().sibling(Some(limit), None);
            let shapes = [
                ("fetch", fetch(rows - 1), &waved),
                ("limit hint", base().with_limit_hint(Some(rows - 1)), &waved),
                ("fetch of every row", fetch(rows), &in_order),
                (
                    "confirmed TopK and a fetch",
                    base().sibling(Some(rows - 1), Some(topk)),
                    &by_ts,
                ),
            ];
            for (shape, scan, queues) in shapes {
                assert_opens(scan, &segments, queues, &format!("{shape} at {n}")).await;
            }
        }
    }

    /// One of the `k` smallest objects over the cap leaves the snapshot deal.
    /// An object outside those `k` over it does not, also when it is among the
    /// `n` smallest and the permits are fewer than the partitions.
    ///
    /// Fails against no cap, against a wave cut at the first object over it,
    /// against a cap on the wave's summed bytes, and against one tested on the
    /// `n` smallest.
    #[tokio::test]
    async fn a_scan_with_no_wave_is_dealt_in_snapshot_order() {
        let count = 12;
        let (store, mut segments) = fixture_of(count, None, FaultPlan::empty()).await;
        segments.rotate_left(1);
        let by_size = by_size(&segments);
        let size = |rank: usize| segments[by_size[rank]].object_size;
        let snapshot: Vec<usize> = (0..count).collect();
        for (n, permits) in [(2, 4), (3, 4), (3, 2)] {
            let k = n.min(permits);
            assert!(
                size(k - 1) < size(k),
                "the {k} smallest are smaller than the next: {} and {}",
                size(k - 1),
                size(k)
            );
            let waved = behind_the_wave(&by_size[..k], count, n);
            let in_order = dealt(&snapshot, n);
            assert!(waved.iter().zip(&in_order).take(k).all(|(a, b)| a != b));
            for (cap, queues) in [
                (size(k) - 1, &waved),
                (size(k - 1), &waved),
                (size(k - 1) - 1, &in_order),
            ] {
                let base = || {
                    exec(&store, &segments, n, permits, PhaseAccounting::new())
                        .with_first_wave_max_object_bytes(cap)
                };
                let limit = Some(count * BLOCKS as usize - 1);
                for (shape, scan) in [
                    ("fetch", base().sibling(limit, None)),
                    ("limit hint", base().with_limit_hint(limit)),
                ] {
                    let case = format!("{shape} at {n}, {permits} permits, cap {cap}");
                    assert_opens(scan, &segments, queues, &case).await;
                }
            }
        }
    }

    /// A scan built with no call of the test setter carries the cap a server
    /// runs with.
    #[tokio::test]
    async fn the_default_cap_is_four_mebibytes() {
        assert_eq!(FIRST_WAVE_MAX_OBJECT_BYTES, 4_194_304);
        let (store, segments) = fixture(None).await;
        let scan = exec(&store, &segments, 2, 4, PhaseAccounting::new());
        assert_eq!(scan.first_wave_max_object_bytes, 4_194_304);
        let sibling = scan.sibling(Some(1), None);
        assert_eq!(sibling.first_wave_max_object_bytes, 4_194_304);
    }

    /// Issue #5335, a stream dropped mid-scan: what a partition claimed from
    /// the shared queue is its own, current open and prefetches alike, and
    /// is not handed back when its stream is dropped. Partition 0 is polled
    /// to its first batch, which leaves it holding the first segment's open
    /// and the second's prefetch, and its stream is then dropped. Partition
    /// 1 drains the rest of the queue and never opens either of partition
    /// 0's segments, so no segment is opened twice and the rows partition 0
    /// did not emit are emitted by nobody: the statement's rows are not
    /// complete. DataFusion drops a stream like this on cancellation or
    /// failure, or when its consumer needs no more rows, so no answer that
    /// depends on the unread rows is reported from such a run.
    ///
    /// Fails against a drop that returns its claims to the queue (partition
    /// 1 opens and emits them) and against a prefetch that leaves its
    /// segment in the queue as well (partition 1 opens the second segment
    /// too).
    #[tokio::test]
    async fn a_dropped_partition_keeps_its_claims_and_no_segment_is_read_twice() {
        let (store, segments) = fixture(None).await;
        let d = drain_order(&segments);
        let scan = Arc::new(exec(&store, &segments, 2, 4, PhaseAccounting::new()));
        let plan: Arc<dyn ExecutionPlan> = Arc::clone(&scan) as _;
        let mut s0 = plan
            .execute(0, Arc::new(TaskContext::default()))
            .expect("execute 0");
        let mut s1 = plan
            .execute(1, Arc::new(TaskContext::default()))
            .expect("execute 1");
        let first = s0
            .next()
            .await
            .expect("partition 0's first batch")
            .expect("batch");
        assert!(
            holds_open_prefetch(&scan, 0),
            "partition 0 holds the second segment's prefetch"
        );
        assert_eq!(opened_by(plan.as_ref(), 0), {
            let mut claimed = d[..2].to_vec();
            claimed.sort_unstable();
            claimed
        });
        drop(s0);
        let rows1 = drain(&mut s1).await.expect("partition 1 completes");
        assert_eq!(rows1, rows_of(&d[2..]), "partition 1 drains the rest");
        let mut rest = d[2..].to_vec();
        rest.sort_unstable();
        assert_eq!(
            opened_by(plan.as_ref(), 1),
            rest,
            "partition 1 opens neither of partition 0's claims"
        );
        let emitted = timestamps(&[first]).len() + rows1.len();
        assert!(
            emitted < SEGMENTS * BLOCKS as usize,
            "the dropped partition's unread rows are emitted by nobody: {emitted}"
        );
    }

    /// A ranged full drain over `count` fixture segments at `n` partitions
    /// and 4 GET permits, every partition executed, with the serial drivers'
    /// admission wait.
    async fn ranged_drain(
        n: usize,
        count: usize,
    ) -> (
        Arc<LogsScanExec>,
        Vec<usize>,
        Vec<Option<SendableRecordBatchStream>>,
    ) {
        let (store, segments) = fixture_of(count, None, FaultPlan::empty()).await;
        let d = drain_order(&segments);
        let exec = Arc::new(exec(&store, &segments, n, 4, PhaseAccounting::new()));
        exec.prefetch_pool.set_admission_wait(SERIAL_DRIVER_WAIT);
        let streams = (0..n)
            .map(|p| {
                Some(
                    exec.execute(p, Arc::new(TaskContext::default()))
                        .expect("execute"),
                )
            })
            .collect();
        (exec, d, streams)
    }

    /// Polls the partitions in `which` in turn, one batch from each live one
    /// per pass, the first listed first, as the bench driver does, until each
    /// has ended. After every batch it records the segments the partition's
    /// slot holds as prefetches, into `prefetched` (snapshot indices, each
    /// once, in the order first seen), and the batch's timestamps into
    /// `rows`. A prefetch is claimed when the current segment's open
    /// resolves and consumed only once that segment has emitted its blocks,
    /// so every claim is seen.
    async fn poll_in_turn(
        exec: &LogsScanExec,
        streams: &mut [Option<SendableRecordBatchStream>],
        which: &[usize],
        rows: &mut [Vec<i64>],
        prefetched: &mut Vec<usize>,
    ) {
        while which.iter().any(|&p| streams[p].is_some()) {
            for &p in which {
                let Some(stream) = streams[p].as_mut() else {
                    continue;
                };
                match stream.next().await {
                    Some(batch) => rows[p].extend(timestamps(&[batch.expect("batch")])),
                    None => streams[p] = None,
                }
                let slot = exec.prefetch_pool.slot(p).expect("slot");
                for prefetch in &slot.prefetched {
                    if !prefetched.contains(&prefetch.owned.ordinal) {
                        prefetched.push(prefetch.owned.ordinal);
                    }
                }
            }
        }
    }

    /// The drain positions of `ordinals`: segment `d[k]` is at position `k`,
    /// and leaves a queue of `d.len()` segments when it holds `d.len() - k`.
    fn positions(d: &[usize], ordinals: &[usize]) -> Vec<usize> {
        let mut out: Vec<usize> = ordinals
            .iter()
            .map(|o| d.iter().position(|s| s == o).expect("a drained segment"))
            .collect();
        out.sort_unstable();
        out
    }

    /// Issue #5335: with as many relevant segments as partitions, a full
    /// drain polled one batch per partition in turn, as the bench driver
    /// polls, opens exactly one segment in every partition and prefetches
    /// none. The queue never holds more segments than the round has
    /// partitions, so a partition whose first open is in flight leaves the
    /// next segment for the partition polled after it.
    ///
    /// Fails against a prefetch that claims from the queue unconditionally:
    /// partition 0 claims the second segment while its first open is in
    /// flight, so at two partitions partition 1 opens nothing.
    #[tokio::test]
    async fn as_many_segments_as_partitions_gives_each_partition_one() {
        for n in [2usize, 3, 5] {
            let (exec, d, mut streams) = ranged_drain(n, n).await;
            let mut rows = vec![Vec::new(); n];
            let mut prefetched = Vec::new();
            let all: Vec<usize> = (0..n).collect();
            poll_in_turn(&exec, &mut streams, &all, &mut rows, &mut prefetched).await;
            assert!(prefetched.is_empty(), "n {n}: prefetched {prefetched:?}");
            for p in 0..n {
                assert_eq!(
                    opened_by(exec.as_ref(), p).len(),
                    1,
                    "n {n}: partition {p} opens exactly one segment, opened {:?}",
                    (0..n)
                        .map(|q| opened_by(exec.as_ref(), q))
                        .collect::<Vec<_>>()
                );
                assert_eq!(partition_metric(exec.as_ref(), "segments_opened", p), 1);
            }
            assert_drained_once(&rows, &d);
        }
    }

    /// Issue #5335: with `4n + 1` relevant segments at `n` partitions, a
    /// prefetch claims from the shared queue only while it holds more than
    /// `n` segments. Segment `d[k]` leaves a queue of `4n + 1 - k`, so a
    /// claim at drain position `k` holds the queue above `n` exactly when
    /// `k < 3n + 1`.
    ///
    /// Partition 0 polled alone (its siblings executed and not yet polled)
    /// takes the first segment and then prefetches exactly drain positions
    /// `1 .. 3n + 1`, one at a time at its share, and takes the last `n`
    /// segments itself when it needs them. Polled in turn with its siblings,
    /// some partition prefetches, and no prefetched segment sits at position
    /// `3n + 1` or later. Every segment's rows come exactly once both ways.
    ///
    /// Fails against an unconditional claim (partition 0 prefetches through
    /// position `4n`) and against claiming while the queue holds `n` or more
    /// (position `3n + 1` is prefetched).
    #[tokio::test]
    async fn prefetch_claims_only_while_the_queue_holds_more_than_the_partitions() {
        for n in [2usize, 3, 5] {
            let count = 4 * n + 1;
            let last_claim = count - n;

            let (exec, d, mut streams) = ranged_drain(n, count).await;
            let mut rows = vec![Vec::new(); n];
            let mut prefetched = Vec::new();
            poll_in_turn(&exec, &mut streams, &[0], &mut rows, &mut prefetched).await;
            assert_eq!(
                positions(&d, &prefetched),
                (1..last_claim).collect::<Vec<_>>(),
                "n {n}: partition 0 alone prefetches while the queue holds more than {n}"
            );
            assert_eq!(rows[0], rows_of(&d), "n {n}: partition 0 alone drains all");
            let rest: Vec<usize> = (1..n).collect();
            poll_in_turn(&exec, &mut streams, &rest, &mut rows, &mut prefetched).await;
            assert_drained_once(&rows, &d);

            let (exec, d, mut streams) = ranged_drain(n, count).await;
            let mut rows = vec![Vec::new(); n];
            let mut prefetched = Vec::new();
            let all: Vec<usize> = (0..n).collect();
            poll_in_turn(&exec, &mut streams, &all, &mut rows, &mut prefetched).await;
            let at = positions(&d, &prefetched);
            assert!(!at.is_empty(), "n {n}: polled in turn, prefetch still runs");
            assert!(
                at.iter().all(|&k| k < last_claim),
                "n {n}: no claim once the queue holds {n} or fewer: positions {at:?}"
            );
            for p in 0..n {
                assert!(
                    !opened_by(exec.as_ref(), p).is_empty(),
                    "n {n}: partition {p} opens a segment"
                );
            }
            assert_drained_once(&rows, &d);
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod read_gate_tests {
    //! ADR-1702 task 8: with a read gate on the fetcher, the logs scan
    //! decodes each block as one `log_block` job. The placement test, that a
    //! parked block decode leaves the runtime free, is
    //! `tests/logs_scan_read_gate.rs`, in a binary of its own.

    use super::*;
    use datafusion::physical_plan::ExecutionPlan;
    use ravel_catalog::SegmentLevel;
    use ravel_cpu_gate::{CpuGateConfig, InstantClock};
    use ravel_logseg::record::stream_attrs_bytes;
    use ravel_logseg::{ObjectIdentity, RlogConfig, RlogWriter};
    use ravel_object_store::memory::MemoryStore;
    use ravel_object_store::{ObjectStoreBackend, PutOptions};
    use ravel_types::logstream::log_stream_id;
    use uuid::Uuid;

    const TENANT: TenantHash = TenantHash([7u8; 16]);
    /// Records in the fixture's one object. The writer cuts a block per
    /// record (`block_target_records: 1`), so this is also its block count,
    /// and with no predicate and a window over every record each block
    /// survives pruning and is decoded exactly once.
    const BLOCKS: u64 = 4;
    const KEY: &str = "t/gate0.rlog";

    /// One object of [`BLOCKS`] one-record blocks, each carrying one
    /// attribute, so no block has an `attrs_raw` page and the columnar
    /// drain never falls back.
    fn object() -> Vec<u8> {
        let cfg = RlogConfig {
            block_target_records: 1,
            ..RlogConfig::default()
        };
        let identity = ObjectIdentity {
            tenant_hash: TENANT.0,
            shard: 0,
            writer_id: [5u8; 16],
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
                    body: format!("row {ts} {}", "payload ".repeat(16)),
                    trace_id: None,
                    span_id: None,
                    flags: 0,
                    attrs: vec![("a".to_string(), AttrValue::Str(format!("a{ts}")))],
                })
                .expect("push");
        }
        writer.finish().expect("finish")
    }

    async fn fixture() -> (Arc<dyn ObjectStoreBackend>, Vec<SegmentRef>) {
        fixture_at(KEY).await
    }

    /// The fixture stored under `key`.
    async fn fixture_at(key: &str) -> (Arc<dyn ObjectStoreBackend>, Vec<SegmentRef>) {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let obj = object();
        store
            .put(key, bytes::Bytes::from(obj.clone()), PutOptions::default())
            .await
            .expect("put");
        let segment = SegmentRef {
            data_object_key: key.to_string(),
            object_size: obj.len() as u64,
            min_event_ts_ns: 0,
            max_event_ts_ns: BLOCKS as i64 - 1,
            ingest_hour_bucket: 0,
            sample_count: BLOCKS,
            series_count: 0,
            shard: 0,
            content_hash: [3u8; 32],
            writer_id: Uuid::from_u128(5),
            writer_epoch: 1,
            writer_seq: 1,
            created_unix_ns: 0,
            level: SegmentLevel::L0,
            segment_format_version: u32::from(ravel_logseg::footer::VERSION),
            declared_column_stats: Default::default(),
        };
        (store, vec![segment])
    }

    /// A read gate whose byte floor is 0, so every block is a gate job.
    fn floor_zero_gate() -> Arc<ReadGate> {
        Arc::new(ReadGate::new(
            CpuGateConfig {
                permits: 2,
                inline_floor_bytes: 0,
                eval_floor_samples: 0,
            },
            Arc::new(InstantClock::new()),
        ))
    }

    fn site_counts(gate: &ReadGate, site: ReadSite) -> (u64, u64) {
        gate.snapshot()
            .sites
            .iter()
            .find(|counts| counts.site == site)
            .map_or((0, 0), |counts| (counts.jobs, counts.inline))
    }

    fn total_inline(gate: &ReadGate) -> u64 {
        gate.snapshot().sites.iter().map(|c| c.inline).sum()
    }

    /// `ts` alone is the columnar fast path; adding `attrs` makes the scan
    /// statically ineligible for it, so every block drains the row path.
    fn projection(rows: bool) -> Vec<usize> {
        if rows {
            vec![crate::logs_schema::LOG_COL_TS, LOG_COL_ATTRS]
        } else {
            vec![crate::logs_schema::LOG_COL_TS]
        }
    }

    /// A one-partition scan over the whole fixture window, with `gate` on
    /// the fetcher when given.
    fn exec(
        store: &Arc<dyn ObjectStoreBackend>,
        segments: &[SegmentRef],
        gate: Option<Arc<ReadGate>>,
        rows: bool,
    ) -> LogsScanExec {
        let fetcher = LogSegmentFetcher::new(Arc::clone(store));
        let fetcher = match gate {
            Some(gate) => fetcher.with_read_gate(gate),
            None => fetcher,
        };
        LogsScanExec::new(
            TENANT,
            fetcher,
            segments,
            1,
            0,
            BLOCKS as i64,
            Arc::new(Vec::new()),
            Arc::new(Vec::new()),
            Arc::new(Vec::new()),
            Some(&projection(rows)),
            PhaseAccounting::new(),
            crate::logs_schema::logs_schema_with_declared(&[]),
            Arc::new(Vec::new()),
        )
        .expect("scan")
    }

    async fn collect(plan: &LogsScanExec) -> Vec<RecordBatch> {
        plan.execute(0, Arc::new(TaskContext::default()))
            .expect("execute")
            .map(|b| b.expect("batch"))
            .collect()
            .await
    }

    fn metric_total(plan: &dyn ExecutionPlan, name: &str) -> usize {
        plan.metrics()
            .expect("metrics")
            .iter()
            .filter(|m| m.value().name() == name && m.labels().is_empty())
            .map(|m| m.value().as_usize())
            .sum()
    }

    /// With the floor at 0, a scan moves the `log_block` job count by exactly
    /// the fixture's [`BLOCKS`], on the columnar path and on the row path, runs
    /// nothing inline, and returns what the same scan returns with no gate.
    ///
    /// Fails with the columnar path's `gate.run` wrap removed (the columnar
    /// case reads `(0, 0)`), and with the row path back on the inline
    /// `next_block` (the row case reads `(0, 0)`).
    #[tokio::test]
    async fn log_block_decodes_run_through_the_read_gate() {
        let (store, segments) = fixture().await;
        for rows in [false, true] {
            let gate = floor_zero_gate();
            let gated = exec(&store, &segments, Some(Arc::clone(&gate)), rows);
            let got = collect(&gated).await;
            assert_eq!(
                site_counts(&gate, ReadSite::LogBlock),
                (BLOCKS, 0),
                "one log_block job per fixture block (rows path: {rows})"
            );
            assert_eq!(total_inline(&gate), 0, "nothing ran inline (rows: {rows})");
            let path_batches = if rows {
                "rowpath_batches"
            } else {
                "columnar_batches"
            };
            assert!(
                metric_total(&gated, path_batches) > 0,
                "the scan took the path under test (rows: {rows})"
            );
            let want = collect(&exec(&store, &segments, None, rows)).await;
            assert_eq!(got, want, "gated and inline output agree (rows: {rows})");
        }
    }

    /// The late-materialization re-read of one block
    /// ([`RowFetchSource::fetch_block`]) is one `log_block` job per block, and
    /// returns the record the same re-read returns with no gate.
    ///
    /// Fails with `fetch_block` back on the inline `next_block`: the count
    /// reads `(0, 0)`.
    #[tokio::test]
    async fn row_ref_block_fetches_run_through_the_read_gate() {
        let (store, segments) = fixture().await;
        let gate = floor_zero_gate();
        let gated = exec(&store, &segments, Some(Arc::clone(&gate)), false).row_fetch_source();
        let inline = exec(&store, &segments, None, false).row_fetch_source();
        for block in 0..BLOCKS as usize {
            let got = gated
                .fetch_block(0, block, &[(0, block)])
                .await
                .expect("gated fetch");
            let want = inline
                .fetch_block(0, block, &[(0, block)])
                .await
                .expect("inline fetch");
            assert_eq!(got.len(), 1, "one record per one-record block");
            assert_eq!(got, want, "gated and inline re-reads agree (block {block})");
        }
        assert_eq!(site_counts(&gate, ReadSite::LogBlock), (BLOCKS, 0));
        assert_eq!(total_inline(&gate), 0, "nothing ran inline");
    }

    /// A columnar block job that panics on the gate fails the scan, as its
    /// first and only item, with the fetcher's corrupt error for the object:
    /// the class the fetcher's own gated block decode reports for a panic.
    ///
    /// Fails with `log_block_gate_failed` mapping `Panicked` to the transient
    /// store error (the match reads `Store`), and with the job's panic hook
    /// removed (the stream yields the fixture's four batches instead).
    #[tokio::test]
    async fn a_panicking_columnar_block_job_fails_the_scan_as_corrupt() {
        const PANIC_KEY: &str = "t/gate-panic.rlog";
        let (store, segments) = fixture_at(PANIC_KEY).await;
        let gate = floor_zero_gate();
        PANIC_NEXT_COLUMNAR_JOB
            .lock()
            .expect("panic hook")
            .push(PANIC_KEY.to_string());
        let gated = exec(&store, &segments, Some(Arc::clone(&gate)), false);
        let items: Vec<DFResult<RecordBatch>> = gated
            .execute(0, Arc::new(TaskContext::default()))
            .expect("execute")
            .collect()
            .await;
        assert_eq!(items.len(), 1, "the failure ends the stream");
        let Some(Err(DataFusionError::External(err))) = items.into_iter().next() else {
            panic!("the scan's only item is an external error");
        };
        match err.downcast_ref::<SqlError>() {
            Some(SqlError::LogFetch(LogFetchError::Corrupt {
                key,
                source: LogSegError::Corrupted(message),
            })) => {
                assert_eq!(key, PANIC_KEY);
                assert_eq!(
                    message,
                    &format!("read CPU gate: {}", CpuGateError::Panicked)
                );
            }
            other => panic!("expected the corrupt log fetch error, got {other:?}"),
        }
        assert_eq!(
            site_counts(&gate, ReadSite::LogBlock),
            (1, 0),
            "the first block's job took a permit and panicked"
        );
    }

    /// A columnar block job that never ran, cancelled or refused by a closed
    /// gate, maps to the transient store error the fetcher's `gate_not_run`
    /// builds for its own gated decodes: `StoreError::Transient` carrying
    /// "read CPU gate: " and the gate error. Checked on the mapping itself:
    /// the gate reports `Cancelled` only for a blocking task the runtime
    /// cancelled at shutdown, which leaves nothing to poll the scan, and
    /// `ReadGate` has no way to close its semaphore.
    ///
    /// Fails with either variant mapped to `Corrupt`.
    #[test]
    fn a_columnar_block_job_that_never_ran_is_transient() {
        for gate_err in [CpuGateError::Cancelled, CpuGateError::Closed] {
            let err = log_block_gate_failed(KEY, gate_err);
            let DataFusionError::External(err) = err else {
                panic!("an external error for {gate_err:?}");
            };
            match err.downcast_ref::<SqlError>() {
                Some(SqlError::LogFetch(LogFetchError::Store {
                    key,
                    source: StoreError::Transient(message),
                })) => {
                    assert_eq!(key, KEY);
                    assert_eq!(message, &format!("read CPU gate: {gate_err}"));
                }
                other => panic!("expected a transient store error, got {other:?}"),
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod row_path_row_ref_tests {
    //! The row path's emitted row refs under a pending erasure that empties
    //! a whole `BATCH_ROWS` chunk of a block.

    use super::*;
    use crate::late_materialization::RowRef;
    use datafusion::arrow::array::TimestampNanosecondArray;
    use datafusion::physical_plan::ExecutionPlan;
    use ravel_catalog::SegmentLevel;
    use ravel_logseg::record::stream_attrs_bytes;
    use ravel_logseg::{ObjectIdentity, RlogConfig, RlogWriter};
    use ravel_object_store::memory::MemoryStore;
    use ravel_object_store::{ObjectStoreBackend, PutOptions};
    use ravel_types::logstream::log_stream_id;
    use uuid::Uuid;

    const TENANT: TenantHash = TenantHash([8u8; 16]);
    const KEY: &str = "t/rowref0.rlog";
    /// Three chunks: a full one, a full one every row of which is erased,
    /// and a short one.
    const ROWS: usize = 2 * BATCH_ROWS + 4;

    fn erased(row: usize) -> bool {
        row == 1 || (BATCH_ROWS..2 * BATCH_ROWS).contains(&row)
    }

    /// One single-block object of [`ROWS`] records at `ts` 1..=ROWS, the
    /// rows [`erased`] names carrying `user=gone` and the rest `user=kept`.
    async fn fixture() -> (Arc<dyn ObjectStoreBackend>, Vec<SegmentRef>) {
        let cfg = RlogConfig {
            block_target_records: ROWS,
            block_max_bytes: 64 << 20,
            ..RlogConfig::default()
        };
        let identity = ObjectIdentity {
            tenant_hash: TENANT.0,
            shard: 0,
            writer_id: [6u8; 16],
            writer_epoch: 1,
            writer_seq: 1,
        };
        let resource = vec![("service.name".to_string(), AttrValue::Str("svc".into()))];
        let mut writer = RlogWriter::new(cfg, identity);
        for row in 0..ROWS {
            let user = if erased(row) { "gone" } else { "kept" };
            writer
                .push(ravel_logseg::LogRecord {
                    stream_id: log_stream_id(&resource, "scope", "1.0", &[]),
                    stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
                    ts_ns: row as i64 + 1,
                    observed_ts_ns: row as i64 + 1,
                    severity_num: 9,
                    severity_text: "INFO".into(),
                    body: String::new(),
                    trace_id: None,
                    span_id: None,
                    flags: 0,
                    attrs: vec![("user".to_string(), AttrValue::Str(user.into()))],
                })
                .expect("push");
        }
        let obj = writer.finish().expect("finish");
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        store
            .put(KEY, bytes::Bytes::from(obj.clone()), PutOptions::default())
            .await
            .expect("put");
        let segment = SegmentRef {
            data_object_key: KEY.to_string(),
            object_size: obj.len() as u64,
            min_event_ts_ns: 1,
            max_event_ts_ns: ROWS as i64,
            ingest_hour_bucket: 0,
            sample_count: ROWS as u64,
            series_count: 0,
            shard: 0,
            content_hash: [4u8; 32],
            writer_id: Uuid::from_u128(6),
            writer_epoch: 1,
            writer_seq: 1,
            created_unix_ns: 0,
            level: SegmentLevel::L0,
            segment_format_version: u32::from(ravel_logseg::footer::VERSION),
            declared_column_stats: Default::default(),
        };
        (store, vec![segment])
    }

    fn metric_total(plan: &dyn ExecutionPlan, name: &str) -> usize {
        plan.metrics()
            .expect("metrics")
            .iter()
            .filter(|m| m.value().name() == name && m.labels().is_empty())
            .map(|m| m.value().as_usize())
            .sum()
    }

    /// Under `user=gone` erasure the scan emits the kept rows' `ts` with row
    /// refs numbering them 0, 1, 2, ... in the one block: the erased chunk
    /// emits no batch and takes no row-ref position, and the chunk after it
    /// continues the numbering where the first chunk left off.
    #[tokio::test]
    async fn an_erased_chunk_emits_no_batch_and_takes_no_row_ref() {
        let (store, segments) = fixture().await;
        let erasure = ErasurePredicate::windowless(vec![("user".into(), "gone".into())]);
        let ts = vec![crate::logs_schema::LOG_COL_TS];
        let plan = LogsScanExec::new(
            TENANT,
            LogSegmentFetcher::new(store),
            &segments,
            1,
            0,
            ROWS as i64 + 1,
            Arc::new(Vec::new()),
            Arc::new(Vec::new()),
            Arc::new(vec![erasure]),
            Some(&ts),
            PhaseAccounting::new(),
            crate::logs_schema::logs_schema_with_declared(&[]),
            Arc::new(Vec::new()),
        )
        .expect("scan")
        .reproject(ts, true)
        .expect("row refs");
        let batches: Vec<RecordBatch> = plan
            .execute(0, Arc::new(TaskContext::default()))
            .expect("execute")
            .map(|b| b.expect("batch"))
            .collect()
            .await;

        let kept: Vec<usize> = (0..ROWS).filter(|&row| !erased(row)).collect();
        assert_eq!(
            batches
                .iter()
                .map(RecordBatch::num_rows)
                .collect::<Vec<_>>(),
            vec![BATCH_ROWS - 1, ROWS - 2 * BATCH_ROWS],
            "the first chunk less its erased row, then the last chunk"
        );
        assert_eq!(metric_total(&plan, "rowpath_batches"), 2);
        let mut got_ts = Vec::new();
        let mut got_refs = Vec::new();
        for batch in &batches {
            let ts = batch
                .column(0)
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .expect("ts");
            got_ts.extend(ts.values().iter().copied());
            let refs = batch
                .column(1)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .expect("row refs");
            got_refs.extend(refs.values().iter().map(|&p| {
                let r = RowRef::unpack(p);
                (r.segment, r.block, r.row)
            }));
        }
        assert_eq!(
            got_ts,
            kept.iter().map(|&row| row as i64 + 1).collect::<Vec<_>>()
        );
        assert_eq!(
            got_refs,
            (0..kept.len()).map(|n| (0, 0, n)).collect::<Vec<_>>()
        );
    }
}
