//! The wanted-bytes rule (ADR-2677, wanted-bytes amendment): an unplanned
//! segment above the block-range threshold is probed and range-read instead
//! of read whole once the scan's own segments show that it wants few enough
//! of their bytes.
//!
//! The rule only chooses how an unplanned segment is opened. Which segments
//! are unplanned is [`super::plan`]'s decision and is made before any of this
//! runs, and a TopK's bound is tested before the open that asks here.
//!
//! Off by default: a scan takes the rule only through a fetcher with
//! [`LogSegmentFetcher::with_wanted_bytes_reads`] set.

use super::*;

use std::sync::{Mutex, PoisonError};

use ravel_query::{GetTimings, MeasuredGets, RequestCost, WantedBytes, WantedReads};

use crate::late_materialization::LogsRowFetchExec;
use crate::scan_budget::{ReadHold, ReadReservations};

/// How many of the scan's most recently opened segments the estimate covers,
/// and how many it needs before the rule decides one.
///
/// Eight whole reads are 0.4 % of the 1,903 parts the amendment was measured
/// on, and among parts of one size one unusual segment moves the fraction by
/// at most an eighth. Eight later segments replace the estimate entirely, so
/// the decision follows the scan in both directions.
pub(super) const ESTIMATE_SEGMENTS: usize = 8;

pub(crate) const METRIC_WANTED_SEGMENTS_RANGED: &str = "wanted_segments_ranged";
pub(crate) const METRIC_WANTED_SEGMENTS_WHOLE: &str = "wanted_segments_whole";
pub(crate) const METRIC_WANTED_PROBES_DECLINED: &str = "wanted_probes_declined";
pub(crate) const METRIC_WANTED_PROBE_GETS: &str = "wanted_probe_get_requests";
pub(crate) const METRIC_WANTED_PROBE_BYTES: &str = "wanted_probe_wire_bytes";
pub(crate) const METRIC_WANTED_RANGE_GETS: &str = "wanted_range_get_requests";
pub(crate) const METRIC_WANTED_RANGE_BYTES: &str = "wanted_range_wire_bytes";
pub(crate) const METRIC_WANTED_BRIDGED_BYTES: &str = "wanted_bridged_wire_bytes";
pub(crate) const METRIC_WANTED_ESTIMATE_BYTES: &str = "wanted_estimate_bytes";
pub(crate) const METRIC_WANTED_ESTIMATE_OBJECT_BYTES: &str = "wanted_estimate_object_bytes";
pub(crate) const METRIC_WANTED_TIMED_GETS: &str = "wanted_timed_gets";
pub(crate) const METRIC_WANTED_FIRST_BYTE_NS: &str = "wanted_first_byte_ns";
pub(crate) const METRIC_WANTED_BODY_BYTES: &str = "wanted_body_bytes";
pub(crate) const METRIC_WANTED_BODY_NS: &str = "wanted_body_ns";

/// One scan's share of the rule, held by every partition.
pub(super) struct WantedRule {
    timings: Arc<GetTimings>,
    reservations: Arc<ReadReservations>,
    state: Mutex<RuleState>,
}

#[derive(Default)]
struct RuleState {
    /// Whether an execution of the scan ran under the rule.
    applied: bool,
    /// Whether a range-read segment had to be read again for its rows, which
    /// costs the whole read the ranges were to save.
    reread: bool,
    recent: VecDeque<WantedBytes>,
    ranged: u64,
    whole: u64,
    declined: u64,
    reads: WantedReads,
}

/// How the rule opens one segment.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Choice {
    /// The estimate does not cover [`ESTIMATE_SEGMENTS`] segments yet.
    Undecided,
    Whole,
    /// A probe and the ranges the estimate expects, at these requests and
    /// bytes.
    Ranged(ReadBound),
}

impl WantedRule {
    pub(super) fn new(fetcher: &LogSegmentFetcher) -> Self {
        WantedRule {
            timings: fetcher.new_get_timings(),
            reservations: Arc::default(),
            state: Mutex::default(),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, RuleState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether the rule covers a scan reading through `fetcher`: the switch is
    /// on, the policy is cost-based with a derived projection break-even, and
    /// the scan is off the threshold route.
    pub(super) fn covers(
        fetcher: &LogSegmentFetcher,
        threshold_route: Option<TopKDirection>,
    ) -> bool {
        fetcher.wanted_bytes_reads()
            && fetcher.projection_break_even_bytes().is_some()
            && threshold_route.is_none()
    }

    /// `fetcher` measuring its GETs for the rule.
    pub(super) fn measuring(&self, fetcher: LogSegmentFetcher) -> LogSegmentFetcher {
        self.lock().applied = true;
        fetcher.with_get_timings(Arc::clone(&self.timings))
    }

    pub(super) fn set_owed_after(&self, owed: Option<ReadBound>) {
        self.reservations.set_owed_after(owed);
    }

    /// Promises the reads each of `units` will issue against the statement's
    /// request and byte budgets, until the unit is dropped or finished: its
    /// open and, when the scan's blocks can fall back to the row path
    /// (`reopens`), one reopen, which reads what the open reads.
    pub(super) fn hold_units(
        &self,
        ctx: &PartitionCtx,
        reopens: bool,
        units: &mut VecDeque<OwnedSeg>,
    ) {
        for unit in units {
            let read = if unit.unplanned {
                Some(ctx.fetcher.whole_read_bound(unit.seg.object_size))
            } else {
                unit.dirs.as_ref().and_then(|carried| {
                    ctx.fetcher.subset_read_bound(
                        &unit.seg,
                        &ctx.columns,
                        &unit.indices,
                        &carried.dirs,
                    )
                })
            };
            let reopen = read.filter(|_| reopens).unwrap_or_default();
            // A carried whole object serves the open, and only the open.
            let open = match unit.whole_object {
                Some(_) => read.map(|_| ReadBound::default()),
                None => read,
            };
            unit.hold = ctx.budget.hold(&self.reservations, open, reopen);
        }
    }

    /// How `seg` is opened now. An object the read cache holds whole is read
    /// from there, and a suffix probe it holds is charged no request.
    async fn choose(
        &self,
        ctx: &PartitionCtx,
        seg: &SegmentRef,
        accounting: &QueryAccounting,
    ) -> Choice {
        let recent = {
            let state = self.lock();
            if state.recent.len() < ESTIMATE_SEGMENTS {
                return Choice::Undecided;
            }
            if state.reread {
                return Choice::Whole;
            }
            state.recent.clone()
        };
        let (fetcher, tenant) = (&ctx.fetcher, ctx.tenant_hash);
        if fetcher.whole_object_cached(seg, tenant, accounting).await {
            return Choice::Whole;
        }
        let probe_cached = fetcher.suffix_probe_cached(seg, tenant, accounting).await;
        choose(
            &recent,
            seg.object_size,
            fetcher.suffix_probe_bytes(seg.object_size),
            probe_cached,
            fetcher.whole_read_requests(seg.object_size),
            fetcher.request_cost(),
        )
    }

    fn record(&self, wanted: Option<WantedBytes>) {
        let Some(wanted) = wanted else {
            return;
        };
        let mut state = self.lock();
        if state.recent.len() >= ESTIMATE_SEGMENTS {
            state.recent.pop_front();
        }
        state.recent.push_back(wanted);
    }

    /// A range-read segment's rows need a whole read of it after all: the
    /// scan's later segments are read whole.
    pub(super) fn ranges_reread(&self) {
        self.lock().reread = true;
    }

    /// The rule's counters, for [`LogsScanExec`]'s `metrics()`. Nothing for a
    /// scan the rule never covered.
    pub(super) fn publish(&self, set: &mut MetricsSet) {
        let state = self.lock();
        if !state.applied {
            return;
        }
        let measured = self.timings.measured();
        let sum = |field: fn(&WantedBytes) -> u64| state.recent.iter().map(field).sum::<u64>();
        for (name, value) in [
            (METRIC_WANTED_SEGMENTS_RANGED, state.ranged),
            (METRIC_WANTED_SEGMENTS_WHOLE, state.whole),
            (METRIC_WANTED_PROBES_DECLINED, state.declined),
            (METRIC_WANTED_PROBE_GETS, state.reads.probe_gets),
            (METRIC_WANTED_PROBE_BYTES, state.reads.probe_bytes),
            (METRIC_WANTED_RANGE_GETS, state.reads.range_gets),
            (METRIC_WANTED_RANGE_BYTES, state.reads.range_bytes),
            (METRIC_WANTED_BRIDGED_BYTES, state.reads.bridged_bytes),
            (METRIC_WANTED_ESTIMATE_BYTES, sum(|w| w.wanted_bytes)),
            (METRIC_WANTED_ESTIMATE_OBJECT_BYTES, sum(|w| w.object_bytes)),
            (METRIC_WANTED_TIMED_GETS, measured.gets),
            (METRIC_WANTED_FIRST_BYTE_NS, measured.first_byte_ns),
            (METRIC_WANTED_BODY_BYTES, measured.body_bytes),
            (METRIC_WANTED_BODY_NS, measured.body_ns),
        ] {
            let count = Count::new();
            count.add(rows_usize(value));
            set.push(Arc::new(Metric::new(
                MetricValue::Count {
                    name: name.into(),
                    count,
                },
                None,
            )));
        }
    }
}

/// Whether an object of `object_bytes` costs less probed and range-read than
/// read whole, from what the scan wanted of the segments in `recent`.
///
/// The ranged read adds `extra` requests, each one connection's time to first
/// byte, and leaves out `saved` bytes at one connection's throughput, so with
/// the cost of a request as a byte volume it is faster when `extra` of them
/// is below `saved`. Where bytes are billed it must also be cheaper, which is
/// the same test at the request's price.
fn choose(
    recent: &VecDeque<WantedBytes>,
    object_bytes: u64,
    probe_bytes: u64,
    probe_cached: bool,
    whole_requests: u64,
    cost: RequestCost,
) -> Choice {
    let sum = |field: fn(&WantedBytes) -> u64| recent.iter().map(|w| u128::from(field(w))).sum();
    let mean = |total: u128| total.div_ceil(recent.len().max(1) as u128);
    let (wanted, sampled): (u128, u128) = (sum(|w| w.wanted_bytes), sum(|w| w.object_bytes));
    let object = u128::from(object_bytes);
    let wanted = (wanted * object).div_ceil(sampled.max(1));
    let requests = 1 + mean(sum(|w| w.section_gets)) + mean(sum(|w| w.ranges));
    let read = u128::from(probe_bytes) + mean(sum(|w| w.section_bytes)) + wanted;
    let Some(saved) = object.checked_sub(read) else {
        return Choice::Whole;
    };
    let issued = requests - u128::from(probe_cached);
    let extra = issued.saturating_sub(u128::from(whole_requests));
    let worth = |request: u64| extra * u128::from(request) < saved;
    if worth(cost.time_bytes) && cost.price_bytes.is_none_or(worth) {
        let clamp = |figure: u128| u64::try_from(figure).unwrap_or(u64::MAX);
        Choice::Ranged(ReadBound {
            requests: clamp(requests),
            bytes: clamp(read),
        })
    } else {
        Choice::Whole
    }
}

/// Opens one unplanned segment, whole or ranged as `rule` decides it now.
///
/// `hold` is the unit's promise of its own whole read and of one reopen. A
/// probe is issued only once the hold also covers it and the ranges the
/// estimate expects. Once the open is done the reopen stays promised, whichever
/// way the segment was read, until the unit has reopened or is finished.
/// `range_read` is set when the open range-read the segment.
pub(super) fn open_segment_by_wanted_bytes(
    ctx: Arc<PartitionCtx>,
    rule: Arc<WantedRule>,
    seg: SegmentRef,
    hold: Option<Arc<ReadHold>>,
    range_read: Arc<AtomicBool>,
    reads: QueryAccounting,
) -> OpenFuture {
    Box::pin(async move {
        refuse_unreadable_version(&seg)?;
        let own = reads.child();
        let whole = ctx.fetcher.whole_read_bound(seg.object_size);
        let choice = rule.choose(&ctx, &seg, &own).await;
        let admitted = match choice {
            Choice::Ranged(expected) => {
                let admitted = ctx.budget.reserve_probe(hold.as_deref(), expected, whole);
                if !admitted {
                    rule.lock().declined += 1;
                }
                admitted.then_some(expected)
            }
            Choice::Undecided | Choice::Whole => None,
        };
        let (opened, ranged) = match admitted {
            Some(expected) => {
                let covered = Mutex::new(expected);
                let admit = |total: ReadBound| {
                    let mut covered = covered.lock().unwrap_or_else(PoisonError::into_inner);
                    if covered.covers(total) {
                        return true;
                    }
                    let issued = own.snapshot();
                    let left = total.saturating_sub(ReadBound {
                        requests: issued.total_s3_requests(),
                        bytes: issued.total_s3_bytes(),
                    });
                    let admitted = ctx.budget.reserve_probe(hold.as_deref(), left, whole);
                    if admitted {
                        *covered = total;
                    }
                    admitted
                };
                let opened = ctx
                    .fetcher
                    .scan_wanted_ranges(
                        &seg,
                        ctx.tenant_hash,
                        &ctx.query,
                        &ctx.columns,
                        &admit,
                        &own,
                    )
                    .await
                    .map_err(SqlError::from)?;
                match opened {
                    Some(open) => {
                        let mut state = rule.lock();
                        state.reads = state.reads.saturating_add(&open.reads);
                        (Some((open.scan, open.wanted)), open.ranged)
                    }
                    None => (None, false),
                }
            }
            None => (
                ctx.fetcher
                    .scan_whole_measuring_wanted(
                        &seg,
                        ctx.tenant_hash,
                        &ctx.query,
                        &ctx.columns,
                        &own,
                    )
                    .await
                    .map_err(SqlError::from)?,
                false,
            ),
        };
        ctx.record_open_shape(ranged);
        ctx.budget.check()?;
        range_read.store(ranged, Ordering::Relaxed);
        if let Some(hold) = &hold {
            hold.opened();
        }
        let Some((mut scan, wanted)) = opened else {
            return Ok(None);
        };
        rule.record(wanted);
        if ranged {
            rule.lock().ranged += 1;
        } else if choice != Choice::Undecided {
            rule.lock().whole += 1;
        }
        ctx.attach_decoded_cache(&mut scan, &seg);
        Ok(Some(scan))
    })
}

/// Tells the logs scan of `plan` what the statement can still read once the
/// scan is done: the late-materialized row fetch at its bound.
///
/// A plan with any other source of store requests, a second scan included,
/// leaves the scan without a figure, so under a bounded request or byte budget
/// it admits no probe.
pub(crate) fn note_reads_owed_after_scan(plan: &Arc<dyn ExecutionPlan>) {
    let mut nodes = vec![Arc::clone(plan)];
    let mut scans: Vec<Arc<dyn ExecutionPlan>> = Vec::new();
    let mut owed = Some(ReadBound::default());
    while let Some(node) = nodes.pop() {
        if node.downcast_ref::<LogsScanExec>().is_some() {
            scans.push(node);
            continue;
        }
        if let Some(fetch) = node.downcast_ref::<LogsRowFetchExec>() {
            owed = owed
                .zip(fetch.reads_bound())
                .map(|(owed, fetch)| owed.saturating_add(fetch));
        }
        let children = node.children();
        // A recursive query runs its recursive term once per iteration.
        let issues_unknown = if children.is_empty() {
            !matches!(node.name(), "EmptyExec" | "PlaceholderRowExec")
        } else {
            node.name() == "RecursiveQueryExec"
        };
        if issues_unknown {
            owed = None;
        }
        nodes.extend(children.into_iter().cloned());
    }
    if scans.len() != 1 {
        owed = None;
    }
    for scan in &scans {
        if let Some(scan) = scan.downcast_ref::<LogsScanExec>() {
            scan.wanted.set_owed_after(owed);
        }
    }
}

/// What the wanted-bytes rule did over a statement's logs scans, summed over
/// every scan it covered. All zero for a statement with none.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WantedBytesStats {
    /// Segments the rule decided and range-read.
    pub segments_ranged: u64,
    /// Segments the rule decided and read whole: the whole read cost less, a
    /// probe was declined, or the directory asked for more than the request or
    /// byte budget had room for.
    pub segments_whole: u64,
    /// Probes the request or byte budget had no room for.
    pub probes_declined: u64,
    /// The bytes wanted of the segments the estimate covered when the scan
    /// ended, and those segments' sizes.
    pub estimate_wanted_bytes: u64,
    pub estimate_object_bytes: u64,
    /// What the scans' own GETs measured.
    pub measured: MeasuredGets,
}

impl WantedBytesStats {
    /// The wanted fraction at the end of the scan; `None` when the rule
    /// measured no segment.
    #[must_use]
    pub fn wanted_fraction(&self) -> Option<f64> {
        (self.estimate_object_bytes > 0)
            .then(|| self.estimate_wanted_bytes as f64 / self.estimate_object_bytes as f64)
    }

    /// Adds what one plan node's `metrics` hold.
    pub(crate) fn add_metrics(&mut self, metrics: &MetricsSet) {
        let sum = |name: &str| metrics.sum_by_name(name).map_or(0, |v| v.as_usize() as u64);
        for (field, name) in [
            (&mut self.segments_ranged, METRIC_WANTED_SEGMENTS_RANGED),
            (&mut self.segments_whole, METRIC_WANTED_SEGMENTS_WHOLE),
            (&mut self.probes_declined, METRIC_WANTED_PROBES_DECLINED),
            (
                &mut self.estimate_wanted_bytes,
                METRIC_WANTED_ESTIMATE_BYTES,
            ),
            (
                &mut self.estimate_object_bytes,
                METRIC_WANTED_ESTIMATE_OBJECT_BYTES,
            ),
            (&mut self.measured.gets, METRIC_WANTED_TIMED_GETS),
            (
                &mut self.measured.first_byte_ns,
                METRIC_WANTED_FIRST_BYTE_NS,
            ),
            (&mut self.measured.body_bytes, METRIC_WANTED_BODY_BYTES),
            (&mut self.measured.body_ns, METRIC_WANTED_BODY_NS),
        ] {
            *field = field.saturating_add(sum(name));
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use ravel_logseg::LogRecord;
    use ravel_object_store::memory::MemoryStore;
    use ravel_query::{EngineConfig, RequestLimit};

    use super::super::plan::whole_segment_unit;
    use super::*;
    use crate::scan_budget::test_support::{TENANT, write_rlog};
    use crate::statement_accounting::StatementAccounting;

    const MB: u64 = 1_000_000;

    fn estimate(object_bytes: u64, wanted_bytes: u64, ranges: u64) -> VecDeque<WantedBytes> {
        let wanted = WantedBytes {
            object_bytes,
            wanted_bytes,
            ranges,
            ..WantedBytes::default()
        };
        VecDeque::from(vec![wanted; ESTIMATE_SEGMENTS])
    }

    fn ranged(requests: u64, bytes: u64) -> Choice {
        Choice::Ranged(ReadBound { requests, bytes })
    }

    fn time(time_bytes: u64) -> RequestCost {
        RequestCost {
            time_bytes,
            price_bytes: None,
        }
    }

    /// The amendment's Q10 arithmetic: a 7.16 MB part with 0.26 of it wanted
    /// in one range and a 256 KiB probe leaves out 5,036,256 bytes, so it is
    /// ranged below that much latency times throughput and whole at it. The
    /// reference profile's 6.3 MB keeps it whole.
    #[test]
    fn one_range_wins_below_the_bytes_it_leaves_out() {
        let recent = estimate(100, 26, 1);
        let choose = |cost| choose(&recent, 7_160_000, 256 << 10, false, 1, time(cost));
        let left_out = 7_160_000 - 1_861_600 - (256 << 10);
        assert_eq!(left_out, 5_036_256);
        assert_eq!(choose(left_out - 1), ranged(2, 1_861_600 + (256 << 10)));
        assert_eq!(choose(left_out), Choice::Whole);
        assert_eq!(choose(6_300_000), Choice::Whole);
    }

    /// Each range beyond the first is one more request at one connection's
    /// latency, not divided among concurrent GETs; a cached probe is one less.
    #[test]
    fn every_extra_request_costs_one_latency() {
        let recent = estimate(10 * MB, MB, 4);
        let choose = |probe_cached, cost| choose(&recent, 10 * MB, MB, probe_cached, 1, time(cost));
        // 10 - 1 - 1 = 8 MB left out, for four extra requests.
        assert_eq!(choose(false, 2 * MB - 1), ranged(5, 2 * MB));
        assert_eq!(choose(false, 2 * MB), Choice::Whole);
        assert_eq!(choose(true, 2 * MB), ranged(5, 2 * MB));
        assert_eq!(choose(true, 8 * MB / 3 + 1), Choice::Whole);
    }

    /// Where bytes are billed the ranges must also save more than their
    /// requests cost.
    #[test]
    fn a_billed_request_must_pay_for_itself_too() {
        let recent = estimate(10 * MB, MB, 1);
        let choose = |price_bytes| {
            let cost = RequestCost {
                time_bytes: 1,
                price_bytes,
            };
            choose(&recent, 10 * MB, MB, false, 1, cost)
        };
        assert_eq!(choose(None), ranged(2, 2 * MB));
        assert_eq!(choose(Some(8 * MB - 1)), ranged(2, 2 * MB));
        assert_eq!(choose(Some(8 * MB)), Choice::Whole);
    }

    /// A read as large as the object is whole whatever a request costs, and
    /// one of several whole-read requests charges only those beyond them.
    #[test]
    fn a_full_read_is_whole_and_a_split_one_is_credited() {
        let full = estimate(10 * MB, 10 * MB, 1);
        assert_eq!(
            choose(&full, 10 * MB, 0, true, 1, time(0)),
            Choice::Whole,
            "nothing left out"
        );
        let recent = estimate(10 * MB, MB, 3);
        let split = |whole| choose(&recent, 10 * MB, MB, false, whole, time(8 * MB - 1));
        assert_eq!((split(1), split(3)), (Choice::Whole, ranged(4, 2 * MB)));
    }

    /// A segment read whole keeps one more whole read promised after its open,
    /// for the reopen its blocks may need, and none in a scan whose blocks
    /// cannot need one. A probe weighed by another partition in between sees
    /// it.
    ///
    /// FLIP: giving the promise back when the open is done leaves only the
    /// second unit's.
    #[tokio::test]
    async fn an_opened_segment_keeps_its_reopen_promised() {
        let resource = vec![("service.name".to_string(), AttrValue::Str("api".into()))];
        let record = LogRecord {
            stream_id: ravel_types::logstream::log_stream_id(&resource, "s", "1", &[]),
            stream_attrs: ravel_logseg::stream_attrs_bytes(&resource, "s", "1", &[]),
            ts_ns: 1,
            observed_ts_ns: 1,
            severity_num: 9,
            severity_text: "INFO".into(),
            body: "row".into(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: Vec::new(),
        };
        let store = Arc::new(MemoryStore::new());
        let seg = write_rlog(store.as_ref(), "t/one.rlog", &[record]).await;
        for reopens in [true, false] {
            let fetcher = LogSegmentFetcher::new(Arc::clone(&store) as _);
            let whole = fetcher.whole_read_bound(seg.object_size);
            assert_eq!(whole.requests, 1);
            let rule = Arc::new(WantedRule::new(&fetcher));
            let engine = EngineConfig {
                max_s3_requests: RequestLimit::Bounded(100),
                ..EngineConfig::default()
            };
            let ctx = Arc::new(PartitionCtx {
                fetcher,
                wanted: Some(Arc::clone(&rule)),
                tenant_hash: TenantHash(TENANT),
                query: LogQuery::new(0, 100),
                columns: ColumnSelection::all(),
                projected_fraction: 1.0,
                phase_accounting: PhaseAccounting::new(),
                budget: ScanBudget::new(&engine, StatementAccounting::new(), None),
                serve_deferred: Default::default(),
                key_index_route: None,
            });
            let mut units: VecDeque<OwnedSeg> = (0..2)
                .map(|ordinal| OwnedSeg {
                    unplanned: true,
                    ..whole_segment_unit(&seg, ordinal)
                })
                .collect();
            rule.hold_units(&ctx, reopens, &mut units);
            let promised = || rule.reservations.promised();
            let twice = whole.saturating_add(whole);
            let unit = if reopens { twice } else { whole };
            assert_eq!(promised(), unit.saturating_add(unit));

            let opened = open_segment_by_wanted_bytes(
                Arc::clone(&ctx),
                Arc::clone(&rule),
                seg.clone(),
                units[0].hold.clone(),
                Arc::default(),
                QueryAccounting::new(),
            );
            assert!(opened.await.expect("open").is_some());
            let reopen = unit.saturating_sub(whole);
            assert_eq!(promised(), unit.saturating_add(reopen), "{reopens}");
            units.pop_front();
            assert_eq!(promised(), unit, "the unit is done");
        }
    }
}
