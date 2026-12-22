//! ADR-2414's coverage-verdict amendment: a full drain whose projection
//! break-even comes from the store cost profile decides its route once, from
//! the verdicts of its first ranged opens, and holds read-ahead until then.
//!
//! Every drain projects `ts` and `body`, which with `stream_ref` is 3 of the
//! 10 object columns, so the column-count estimate is the same for every
//! object. An object built [`Shape::Covered`] holds its bytes in `body`, so
//! its open reads it whole; one built [`Shape::Ranged`] holds them in an
//! attribute the projection leaves out. Segment `i` is larger than segment
//! `i + 1`, so the queue hands them out in snapshot order.

use std::collections::BTreeSet;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use super::*;
use datafusion::arrow::array::TimestampNanosecondArray;
use datafusion::physical_expr::expressions::lit;
use futures::task::{ArcWake, waker};
use ravel_catalog::SegmentLevel;
use ravel_logseg::record::stream_attrs_bytes;
use ravel_logseg::{ObjectIdentity, RlogConfig, RlogWriter};
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, GateHandle, Occurrence, Op, Rule, ScriptedFault,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, PutOptions};
use ravel_query::{BlockRangeFetcher, CoverageVerdict, LogsFetchPolicy, resolve_logs_fetch};
use ravel_types::accounting::QueryAccountingSnapshot;
use ravel_types::cost_profile::StoreCostProfile;
use ravel_types::logstream::log_stream_id;
use uuid::Uuid;

use Shape::{Covered, Ranged};

const TENANT: TenantHash = TenantHash([9u8; 16]);
/// One-record blocks per object, so batches per segment.
const BLOCKS: i64 = 4;
/// Segment `i` holds timestamps `i * SPAN .. i * SPAN + BLOCKS`.
const SPAN: i64 = 100;
/// Passes a driver makes before it calls a drain stuck.
const MAX_PASSES: usize = 2_000;

type Store = Arc<FaultStore<MemoryStore>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shape {
    Covered,
    Ranged,
}

fn key(seq: usize) -> String {
    format!("t/cv{seq:02}.rlog")
}

/// `len` characters zstd cannot shrink much.
fn noise(seed: u64, len: usize) -> String {
    let mut state = seed.wrapping_mul(6_364_136_223_846_793_005) | 1;
    (0..len)
        .map(|_| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            char::from(b'0' + ((state >> 58) as u8))
        })
        .collect()
}

/// Segment `seq`'s object. With `overflow` its last block carries an
/// attribute past the one-column dynamic budget, so the columnar drain falls
/// back to one row-path reopen on it.
fn object(seq: usize, shape: Shape, overflow: bool) -> Vec<u8> {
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
        let wide = noise(ts as u64 + 1, 16_384 - 512 * seq);
        let (body, attr) = match shape {
            Covered => (wide, "a".to_string()),
            Ranged => ("b".to_string(), wide),
        };
        let mut attrs = vec![("a".to_string(), AttrValue::Str(attr))];
        if overflow && j == BLOCKS - 1 {
            attrs.push(("b".to_string(), AttrValue::Str("over".into())));
        }
        writer
            .push(ravel_logseg::LogRecord {
                stream_id: log_stream_id(&resource, "scope", "1.0", &[]),
                stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
                ts_ns: ts,
                observed_ts_ns: ts,
                severity_num: 9,
                severity_text: "INFO".into(),
                body,
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs,
            })
            .expect("push");
    }
    writer.finish().expect("finish")
}

/// One segment per entry of `shapes`, over a store that injects `faults`.
async fn fixture_with(
    shapes: &[Shape],
    overflow: Option<usize>,
    faults: FaultPlan,
) -> (Store, Vec<SegmentRef>) {
    let store = Arc::new(FaultStore::new(MemoryStore::new(), faults));
    let mut segments = Vec::new();
    for (seq, &shape) in shapes.iter().enumerate() {
        let obj = object(seq, shape, overflow == Some(seq));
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
        store
            .put(&key(seq), bytes::Bytes::from(obj), PutOptions::default())
            .await
            .expect("put");
    }
    assert!(
        segments
            .windows(2)
            .all(|w| w[0].object_size > w[1].object_size),
        "fixture precondition: the queue's order is snapshot order"
    );
    (store, segments)
}

async fn fixture(shapes: &[Shape]) -> (Store, Vec<SegmentRef>) {
    fixture_with(shapes, None, FaultPlan::empty()).await
}

/// A fetcher that routes every fixture object ranged and bridges no gap, with
/// `break_even` as its projection break-even.
fn fetcher(store: &Store, permits: usize, break_even: Option<u64>) -> LogSegmentFetcher {
    let store = Arc::clone(store) as Arc<dyn ObjectStoreBackend>;
    LogSegmentFetcher::new(Arc::clone(&store))
        .with_block_range(
            BlockRangeFetcher::new(store)
                .with_suffix_len(256)
                .with_coalesce_gap(0)
                .with_whole_object_threshold(0),
        )
        .with_block_range_threshold(0)
        .with_projection_break_even_bytes(break_even)
        .with_max_concurrent_gets(permits)
}

/// [`fetcher`] with a break-even from the store cost profile, the case the
/// rule applies to. Zero still routes every fixture object ranged.
fn cost_based(store: &Store) -> LogSegmentFetcher {
    fetcher(store, 4, Some(0))
}

fn exec(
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
        Some(&vec![LOG_COL_TS, LOG_COL_BODY]),
        accounting,
        crate::logs_schema::logs_schema_with_declared(&[]),
        Arc::new(Vec::new()),
    )
    .expect("scan")
}

/// Every segment's timestamps, sorted.
fn all_rows(count: usize) -> Vec<i64> {
    (0..count as i64)
        .flat_map(|s| (0..BLOCKS).map(move |j| s * SPAN + j))
        .collect()
}

#[derive(Default)]
struct Wakes(AtomicUsize);

impl ArcWake for Wakes {
    fn wake_by_ref(this: &Arc<Self>) {
        this.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// One statement's partitions, polled by hand so a test decides which
/// partition runs and when.
struct Drain {
    plan: Arc<dyn ExecutionPlan>,
    pool: Arc<PrefetchPool>,
    accounting: PhaseAccounting,
    streams: Vec<Option<SendableRecordBatchStream>>,
    wakes: Vec<Arc<Wakes>>,
    rows: Vec<i64>,
    /// Every segment a partition was seen holding as a prefetch.
    claimed: BTreeSet<usize>,
}

impl Drain {
    fn new(fetcher: LogSegmentFetcher, segments: &[SegmentRef], partitions: usize) -> Self {
        Self::shaped(fetcher, segments, partitions, |exec| Arc::new(exec))
    }

    /// [`Self::new`] over the scan `shape` makes of the full drain.
    fn shaped(
        fetcher: LogSegmentFetcher,
        segments: &[SegmentRef],
        partitions: usize,
        shape: impl FnOnce(LogsScanExec) -> Arc<dyn ExecutionPlan>,
    ) -> Self {
        let accounting = PhaseAccounting::new();
        let plan = shape(exec(fetcher, segments, partitions, accounting.clone()));
        let pool = Arc::clone(
            &plan
                .downcast_ref::<LogsScanExec>()
                .expect("a logs scan")
                .prefetch_pool,
        );
        let streams = (0..partitions)
            .map(|p| {
                Some(
                    plan.execute(p, Arc::new(TaskContext::default()))
                        .expect("execute"),
                )
            })
            .collect();
        Drain {
            plan,
            pool,
            accounting,
            streams,
            wakes: (0..partitions).map(|_| Arc::default()).collect(),
            rows: Vec::new(),
            claimed: BTreeSet::new(),
        }
    }

    /// Polls partition `p` once: whether it emitted a batch.
    async fn poll(&mut self, p: usize) -> bool {
        // A hand-polled stream spends the test task's cooperative budget.
        tokio::task::yield_now().await;
        let Some(stream) = self.streams[p].as_mut() else {
            return false;
        };
        let waker = waker(Arc::clone(&self.wakes[p]));
        let polled = stream.as_mut().poll_next(&mut Context::from_waker(&waker));
        let held = self.held_by(p);
        self.claimed.extend(held);
        match polled {
            Poll::Ready(Some(batch)) => {
                let batch = batch.expect("batch");
                let ts = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<TimestampNanosecondArray>()
                    .expect("ts column");
                self.rows.extend(ts.values());
                true
            }
            Poll::Ready(None) => {
                self.streams[p] = None;
                false
            }
            Poll::Pending => false,
        }
    }

    /// The segments partition `p` holds as prefetches now.
    fn held_by(&self, p: usize) -> Vec<usize> {
        let slot = self.pool.slot(p).expect("slot");
        slot.prefetched.iter().map(|f| f.owned.ordinal).collect()
    }

    fn scan(&self) -> QueryAccountingSnapshot {
        self.accounting.scan().snapshot()
    }

    /// (ranged opens, whole-object opens) so far.
    fn opens(&self) -> (u64, u64) {
        let scan = self.scan();
        (scan.logs_ranged_opens, scan.logs_whole_object_opens)
    }

    fn gets(&self) -> u64 {
        self.scan().s3_requests(AccountedOp::Get)
    }

    /// Polls partition `p` until `done`, releasing its held GETs of the
    /// segments in `release`.
    async fn poll_until(
        &mut self,
        p: usize,
        gate: Option<(&GateHandle, &[usize])>,
        what: &str,
        done: impl Fn(&Self) -> bool,
    ) {
        for _ in 0..MAX_PASSES {
            if done(self) {
                return;
            }
            if let Some((gate, segments)) = gate {
                release(gate, segments);
            }
            self.poll(p).await;
        }
        panic!("partition {p} never reached: {what}");
    }

    /// Polls every live partition once per pass, partition 0 first, until
    /// all have ended, releasing whatever `gate` holds before each pass.
    async fn finish(&mut self, gate: Option<&GateHandle>) {
        for _ in 0..MAX_PASSES {
            if let Some(gate) = gate {
                for id in gate.held() {
                    gate.release(id);
                }
            }
            for p in 0..self.streams.len() {
                self.poll(p).await;
            }
            if self.streams.iter().all(Option::is_none) {
                self.rows.sort_unstable();
                return;
            }
        }
        panic!("the drain never ended");
    }
}

/// Releases the GETs `gate` holds on `segments`.
fn release(gate: &GateHandle, segments: &[usize]) {
    let keys: Vec<String> = segments.iter().map(|&s| key(s)).collect();
    for (id, _, held) in gate.held_details() {
        if keys.contains(&held) {
            gate.release(id);
        }
    }
}

fn hold_all(store: &Store) -> GateHandle {
    store.hold(Op::Get, None, Occurrence::Always)
}

/// The verdict and GET count of one ranged open of `seg` on its own.
async fn open_alone(store: &Store, seg: &SegmentRef) -> (Option<CoverageVerdict>, u64) {
    let verdict = Arc::new(std::sync::Mutex::new(None));
    let seen = Arc::clone(&verdict);
    let sink = CoverageVerdictSink::new(move |v| *seen.lock().expect("lock") = Some(v));
    let accounting = PhaseAccounting::new();
    let plan = exec(
        cost_based(store),
        std::slice::from_ref(seg),
        1,
        accounting.clone(),
    );
    let reads = accounting.scan().clone();
    cost_based(store)
        .with_coverage_verdict_sink(sink)
        .scan_accounted_with_tenant(
            seg,
            TENANT,
            &LogQuery::new(i64::MIN, i64::MAX),
            &plan.columns,
            &reads,
        )
        .await
        .expect("open")
        .expect("relevant");
    let verdict = *verdict.lock().expect("lock");
    (verdict, reads.snapshot().s3_requests(AccountedOp::Get))
}

/// The two shapes are what the drains below take them for: the estimate
/// routes both ranged, and the open's own crossover tells them apart.
#[tokio::test]
async fn the_fixture_shapes_have_the_verdicts_their_names_say() {
    let shapes = [Covered, Ranged, Covered, Ranged];
    let (store, segments) = fixture(&shapes).await;
    for (seg, shape) in segments.iter().zip(shapes) {
        assert!(cost_based(&store).ranged_projection_pays(seg.object_size, 0.3));
        let (verdict, gets) = open_alone(&store, seg).await;
        let expected = match shape {
            Covered => CoverageVerdict::Covered,
            Ranged => CoverageVerdict::Ranged,
        };
        assert_eq!(verdict, Some(expected), "{shape:?}");
        assert!(gets > 1, "{shape:?}: a probe comes before the data");
    }
}

/// A full drain over objects narrow by count and wide by bytes opens exactly
/// its sample, one segment per partition, ranged, then every other segment
/// whole with one GET and no probe, and claims no read-ahead. It holds
/// whether each open finishes within one poll or every partition is polled
/// before any probe returns.
///
/// Fails against read-ahead filling the sample: with the probes held, the
/// first partitions polled claim behind their takes and the later partitions
/// take past the sample, so more than `n` segments open ranged.
#[tokio::test]
async fn a_covered_drain_reads_whole_after_one_ranged_open_per_partition() {
    for n in [2usize, 3] {
        for held in [false, true] {
            let count = 4 * n + 1;
            let (store, segments) = fixture(&vec![Covered; count]).await;
            let mut sample_gets = 0;
            for seg in &segments[..n] {
                sample_gets += open_alone(&store, seg).await.1;
            }
            let gate = held.then(|| hold_all(&store));
            let mut drain = Drain::new(cost_based(&store), &segments, n);
            if let Some(gate) = &gate {
                for p in 0..n {
                    assert!(!drain.poll(p).await);
                }
                assert_eq!(gate.held_count(), n, "one held probe per partition");
            }
            drain.finish(gate.as_ref()).await;

            let context = format!("n {n} held {held}");
            assert_eq!(drain.opens(), (n as u64, (count - n) as u64), "{context}");
            assert_eq!(
                drain.gets(),
                sample_gets + (count - n) as u64,
                "{context}: one GET per whole open"
            );
            assert!(drain.claimed.is_empty(), "{context}: {:?}", drain.claimed);
            assert_eq!(drain.rows, all_rows(count), "{context}");
        }
    }
}

/// The same drain over objects narrow by bytes too opens every segment
/// ranged. While one sample probe is held no read-ahead is claimed, and the
/// partitions that go on take past the sample without waiting; once it
/// returns, read-ahead is claimed.
///
/// Fails against claiming before the decision, and against a take that waits
/// for the decision (partition 0 never reaches its third segment).
#[tokio::test]
async fn a_ranged_drain_claims_read_ahead_only_after_its_sample() {
    let (n, count) = (2, 11);
    let (store, segments) = fixture(&vec![Ranged; count]).await;
    let gate = store.hold(Op::Get, Some(key(1)), Occurrence::Always);
    let mut drain = Drain::new(cost_based(&store), &segments, n);
    drain.poll(0).await;
    drain.poll(1).await;
    drain
        .poll_until(0, None, "its third segment", |d| d.opens().0 == 4)
        .await;
    assert!(drain.claimed.is_empty(), "undecided: {:?}", drain.claimed);

    drain
        .poll_until(1, Some((&gate, &[1])), "a claim", |d| !d.claimed.is_empty())
        .await;
    drain.finish(Some(&gate)).await;
    assert_eq!(drain.opens(), (count as u64, 0));
    assert!(
        drain.claimed.iter().all(|&s| (4..count - n).contains(&s)),
        "claims start after the takes and leave the last {n}: {:?}",
        drain.claimed
    );
    assert_eq!(drain.rows, all_rows(count));
}

/// Runs a three-partition drain whose sample is `sample`, with the probes of
/// the segments in `first` returning before the rest of the sample's, and the
/// first of their partitions going on to its next segment before the rest
/// return. Returns the opens at that point and at the end.
async fn mixed(sample: [Shape; 3], first: &[usize]) -> ((u64, u64), (u64, u64)) {
    let rest = [
        Covered, Ranged, Covered, Ranged, Covered, Ranged, Covered, Ranged,
    ];
    let shapes = [sample.as_slice(), &rest].concat();
    let (store, segments) = fixture(&shapes).await;
    let gate = hold_all(&store);
    let mut drain = Drain::new(cost_based(&store), &segments, 3);
    for p in 0..3 {
        drain.poll(p).await;
    }
    assert_eq!(gate.held_count(), 3, "every sample probe is held");
    // Partition `p` took segment `p`.
    for &p in first {
        drain
            .poll_until(p, Some((&gate, &[p])), "its first batch", |d| {
                d.rows.contains(&(p as i64 * SPAN))
            })
            .await;
    }
    drain
        .poll_until(first[0], Some((&gate, first)), "its next segment", |d| {
            let (ranged, whole) = d.opens();
            ranged + whole == 4
        })
        .await;
    let before = drain.opens();
    assert!(drain.claimed.is_empty(), "undecided: {:?}", drain.claimed);
    drain.finish(Some(&gate)).await;
    assert_eq!(drain.rows, all_rows(shapes.len()));
    (before, drain.opens())
}

/// One covered object in a ranged sample leaves every segment on its own
/// route, whether its verdict comes first or last.
///
/// Fails against a running count that switches where covered verdicts lead:
/// with the covered object first, partition 0's next segment opens whole.
#[tokio::test]
async fn a_covered_minority_leaves_the_route_alone_in_any_order() {
    for first in [&[0usize][..], &[1, 2]] {
        assert_eq!(
            mixed([Covered, Ranged, Ranged], first).await,
            ((4, 0), (11, 0)),
            "verdicts of {first:?} first"
        );
    }
}

/// A mostly covered sample opens every segment taken after the decision
/// whole, whatever its own shape, whether the ranged object's verdict comes
/// first or last. The one segment taken before the decision opened ranged.
#[tokio::test]
async fn a_covered_majority_reads_whole_in_any_order() {
    for first in [&[2usize][..], &[0, 1]] {
        assert_eq!(
            mixed([Covered, Covered, Ranged], first).await,
            ((4, 0), (4, 7)),
            "verdicts of {first:?} first"
        );
    }
}

/// A partition whose read-ahead was held back is woken by the decision a
/// sibling's verdict makes, and claims on its next poll: while its own open
/// is still pending, and while it drains a segment whose open resolved before
/// the decision, with no segment boundary in between.
///
/// Fails without the wake (partition 0's waker is never called), and against
/// topping up only where an open resolves or is pending (the draining case
/// claims nothing).
#[tokio::test]
async fn the_decision_wakes_a_partition_to_claim_read_ahead() {
    for draining in [false, true] {
        let (store, segments) = fixture(&[Ranged; 9]).await;
        let gate = hold_all(&store);
        let mut drain = Drain::new(cost_based(&store), &segments, 2);
        drain.poll(0).await;
        drain.poll(1).await;
        if draining {
            drain
                .poll_until(0, Some((&gate, &[0])), "its first batch", |d| {
                    !d.rows.is_empty()
                })
                .await;
        }
        assert!(drain.claimed.is_empty(), "draining {draining}");
        let opened = drain.opens();

        // Partition 1's verdict decides; its own claim shows it has. In the
        // pending case partition 0's verdict comes first, and its data GETs
        // stay held.
        if !draining {
            let before = drain.gets();
            drain
                .poll_until(0, Some((&gate, &[0])), "its data GET", |d| {
                    d.gets() >= before + 3
                })
                .await;
            assert!(drain.rows.is_empty(), "partition 0's open is pending");
        }
        assert!(drain.claimed.is_empty(), "undecided, draining {draining}");
        let woken = drain.wakes[0].0.load(Ordering::SeqCst);
        drain
            .poll_until(1, Some((&gate, &[1])), "a claim", |d| {
                !d.held_by(1).is_empty()
            })
            .await;
        assert!(
            drain.wakes[0].0.load(Ordering::SeqCst) > woken,
            "the decision wakes partition 0 (draining {draining})"
        );
        assert!(drain.held_by(0).is_empty());

        let rows = drain.rows.len();
        drain.poll(0).await;
        assert!(
            !drain.held_by(0).is_empty(),
            "the poll after the wake claims (draining {draining})"
        );
        assert_eq!(drain.opens(), opened, "still on its first segment");
        assert_eq!(drain.rows.len() - rows, usize::from(draining));

        drain.finish(Some(&gate)).await;
        assert_eq!(drain.opens(), (9, 0));
        assert_eq!(drain.rows, all_rows(9));
    }
}

/// A sample open that ends without a verdict counts as ranged and does not
/// leave the route undecided: partition 1 is dropped while its probe is
/// held, and partition 0, whose own sample open was covered, is decided to
/// keep its route (one covered of two is a tie) and claims read-ahead.
///
/// Fails against a sample open settled only by a verdict: partition 0 never
/// claims.
#[tokio::test]
async fn a_dropped_sample_open_counts_as_ranged() {
    let mut shapes = vec![Ranged; 9];
    shapes[0] = Covered;
    let (store, segments) = fixture(&shapes).await;
    let gate = store.hold(Op::Get, Some(key(1)), Occurrence::Always);
    let mut drain = Drain::new(cost_based(&store), &segments, 2);
    drain.poll(0).await;
    drain.poll(1).await;
    assert!(gate.held_count() == 1 && drain.claimed.is_empty());
    let woken = drain.wakes[0].0.load(Ordering::SeqCst);
    drain.streams[1] = None;
    assert!(drain.wakes[0].0.load(Ordering::SeqCst) > woken);
    drain.poll(0).await;
    assert_eq!(drain.held_by(0), [2]);
    drain.finish(None).await;
    assert_eq!(drain.opens(), (9, 0));
}

/// A failed sample open ends its place in the sample too: the statement's
/// other partition is woken and claims.
#[tokio::test]
async fn a_failed_sample_open_counts_as_ranged() {
    let faults = FaultPlan::empty().with_rule(
        Rule::new(Op::Get, ScriptedFault::Permanent("injected".into()))
            .with_key_contains(key(1))
            .with_occurrence(Occurrence::Nth(1)),
    );
    let (store, segments) = fixture_with(&[Ranged; 9], None, faults).await;
    let mut drain = Drain::new(cost_based(&store), &segments, 2);
    drain.poll(0).await;
    assert!(drain.claimed.is_empty());
    let mut failing = drain.streams[1].take().expect("stream");
    let failed = failing.next().await.expect("an item");
    assert!(failed.is_err());
    assert_eq!(store.fault_count(Op::Get, FaultKind::Permanent), 1);
    drain.poll(0).await;
    assert_eq!(drain.held_by(0), [2], "decided while partition 1 lives");
    drop(failing);
}

/// The `attrs_raw` row-path reopen of a segment the decision opened whole is
/// a whole-object read too, one GET with no probe.
///
/// Fails against a reopen routed by the projection estimate again.
#[tokio::test]
async fn a_reopen_keeps_the_route_the_decision_chose() {
    let (n, count, overflow) = (2, 7, 4);
    let shapes = vec![Covered; count];
    let (store, segments) = fixture_with(&shapes, Some(overflow), FaultPlan::empty()).await;
    let mut sample_gets = 0;
    for seg in &segments[..n] {
        sample_gets += open_alone(&store, seg).await.1;
    }
    let mut drain = Drain::new(cost_based(&store), &segments, n);
    drain.finish(None).await;
    let reopens: usize = drain
        .plan
        .metrics()
        .expect("metrics")
        .iter()
        .filter(|m| m.value().name() == "reopens")
        .map(|m| m.value().as_usize())
        .sum();
    assert_eq!(reopens, 1);
    assert_eq!(drain.opens(), (n as u64, (count - n) as u64));
    assert_eq!(
        drain.gets(),
        sample_gets + (count - n) as u64 + 1,
        "one GET per whole open and one for the reopen"
    );
    assert_eq!(drain.rows, all_rows(count));
}

/// What a drain of nine segments did: its opens, claims and GETs.
async fn outcome(mut drain: Drain) -> ((u64, u64), BTreeSet<usize>, u64) {
    drain.finish(None).await;
    assert_eq!(drain.rows, all_rows(9));
    (drain.opens(), drain.claimed.clone(), drain.gets())
}

/// A scan on the static deal (a pushed fetch, a limit hint, a confirmed
/// TopK) routes and reads ahead under a profile-derived break-even exactly
/// as it does without one: every covered segment opens ranged.
#[tokio::test]
async fn a_static_deal_scan_does_not_sample() {
    type Shaping = fn(LogsScanExec) -> Arc<dyn ExecutionPlan>;
    let shapes: [(&str, Shaping, bool); 3] = [
        (
            "fetch",
            |e| e.with_fetch(Some(usize::MAX)).expect("fetch"),
            false,
        ),
        (
            "limit hint",
            |e| Arc::new(e.with_limit_hint(Some(usize::MAX))),
            true,
        ),
        (
            "confirmed TopK",
            |e| {
                let ts: Arc<dyn PhysicalExpr> = Arc::new(Column::new("ts", LOG_COL_TS));
                Arc::new(e.with_topk(Some(TopKThreshold {
                    filter: Arc::new(DynamicFilterPhysicalExpr::new(vec![ts], lit(true))),
                    confirmed: Some(TopKDirection::Ascending),
                })))
            },
            false,
        ),
    ];
    let (store, segments) = fixture(&[Covered; 9]).await;
    for (name, shape, reads_ahead) in shapes {
        let with = outcome(Drain::shaped(cost_based(&store), &segments, 2, shape)).await;
        let without = outcome(Drain::shaped(fetcher(&store, 4, None), &segments, 2, shape)).await;
        assert_eq!(with, without, "{name}");
        assert_eq!(with.0, (9, 0), "{name}");
        assert_eq!(!with.1.is_empty(), reads_ahead, "{name}: {:?}", with.1);
    }
}

/// `byte-minimal`, `latency-first` and `cost-based` with an explicit
/// `--logs-request-cost-bytes` resolve no projection break-even, and the
/// covered fixture then opens every segment ranged and reads ahead: partition
/// 0 alone claims every segment while the queue holds more than the
/// partitions. `cost-based` with the profile's rate, the control, does not.
///
/// Fails against applying the rule when the break-even is `None`.
#[tokio::test]
async fn only_a_profile_derived_break_even_samples() {
    let (n, count) = (2, 9);
    let (store, segments) = fixture(&vec![Covered; count]).await;
    // One microsecond at 1 MB/s is a one-byte request cost, so the control's
    // break-even routes the small fixture ranged as well.
    let profile = StoreCostProfile {
        request_latency_micros: Some(1),
        per_connection_throughput_bytes_per_s: Some(1_000_000),
        ..StoreCostProfile::reference()
    };
    let cases = [
        (LogsFetchPolicy::ByteMinimal, None, false),
        (LogsFetchPolicy::LatencyFirst, None, false),
        (LogsFetchPolicy::CostBased, Some(1), false),
        (LogsFetchPolicy::CostBased, None, true),
    ];
    for (policy, explicit, samples) in cases {
        let r = resolve_logs_fetch(policy, &profile, explicit, 1, 0, None);
        assert_eq!(r.projection_break_even_bytes.is_some(), samples);
        let fetcher = fetcher(&store, 4, r.projection_break_even_bytes);
        let mut drain = Drain::new(fetcher, &segments, n);
        drain
            .poll_until(0, None, "its end", |d| d.streams[0].is_none())
            .await;
        let context = format!("{policy:?} explicit {explicit:?}");
        if samples {
            assert_eq!(drain.opens(), (n as u64, (count - n) as u64), "{context}");
            assert!(drain.claimed.is_empty(), "{context}");
        } else {
            assert_eq!(drain.opens(), (count as u64, 0), "{context}");
            assert_eq!(
                drain.claimed,
                (1..count - n).collect::<BTreeSet<_>>(),
                "{context}"
            );
        }
    }
}

/// Decision A2's pipeline once the route is decided. Partition 0, polled
/// alone, takes the sample's two segments, whose verdicts keep the route.
/// With the third segment's GETs then held, the fourth opens completely
/// behind it and the fifth is not issued: two opens, the share, are held at
/// once.
async fn prefetches_within_the_share_once_decided(permits: usize) {
    let (store, segments) = fixture(&[Ranged; 9]).await;
    let gate = store.hold(Op::Get, Some(key(2)), Occurrence::Always);
    store.hold(Op::Get, Some(key(4)), Occurrence::Always);
    let fetcher = fetcher(&store, permits, Some(0));
    let mut drain = Drain::new(fetcher, &segments, 2);
    drain
        .poll_until(0, None, "the fourth segment", |d| d.held_by(0) == [3])
        .await;
    assert_eq!(drain.rows, all_rows(2), "both sample segments are drained");
    for _ in 0..8 {
        drain.poll(0).await;
    }
    let held: BTreeSet<String> = gate.held_details().into_iter().map(|h| h.2).collect();
    assert_eq!(
        held,
        BTreeSet::from([key(2)]),
        "the third segment is still held and the fifth is not issued"
    );
    {
        let slot = drain.pool.slot(0).expect("slot");
        assert!(
            matches!(slot.prefetched[0].open, PrefetchOpen::Ready { .. }),
            "the fourth segment opened under the hold"
        );
    }
    assert_eq!(drain.held_by(0), [3], "the share is two opens");

    drain
        .poll_until(0, Some((&gate, &[2])), "the third segment", |d| {
            d.rows.contains(&(2 * SPAN))
        })
        .await;
    drain.finish(Some(&gate)).await;
    assert_eq!(drain.opens(), (9, 0));
    assert_eq!(drain.rows, all_rows(9));
}

/// The `cost-based` variant of `a_partition_prefetches_its_next_segments_ranges`.
#[tokio::test]
async fn a_decided_partition_prefetches_its_next_segments_ranges() {
    assert_eq!(fast_path_prefetch_share(4, 2), 2);
    prefetches_within_the_share_once_decided(4).await;
}

/// The `cost-based` variant of `the_share_is_at_least_two`: a share of 1,
/// floored at 2.
#[tokio::test]
async fn the_share_is_at_least_two_once_decided() {
    assert_eq!(fast_path_prefetch_share(2, 2), 2);
    prefetches_within_the_share_once_decided(2).await;
}

/// The oracle: every shape mix returns the rows a drain with no break-even
/// does, on spawned partitions racing each other.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn spawned_drains_return_every_row_once() {
    for shapes in [
        vec![Covered; 13],
        vec![Ranged; 13],
        [Covered, Ranged, Ranged, Covered].repeat(3),
        [Covered, Covered, Ranged].repeat(4),
    ] {
        let (store, segments) = fixture(&shapes).await;
        for n in [1usize, 3, 4] {
            let accounting = PhaseAccounting::new();
            let plan = exec(cost_based(&store), &segments, n, accounting.clone());
            let tasks: Vec<_> = (0..n)
                .map(|p| {
                    let stream = plan
                        .execute(p, Arc::new(TaskContext::default()))
                        .expect("execute");
                    tokio::spawn(async move {
                        stream
                            .map(|b| {
                                b.expect("batch")
                                    .column(0)
                                    .as_any()
                                    .downcast_ref::<TimestampNanosecondArray>()
                                    .expect("ts column")
                                    .values()
                                    .to_vec()
                            })
                            .collect::<Vec<_>>()
                            .await
                            .concat()
                    })
                })
                .collect();
            let mut rows = Vec::new();
            for task in tasks {
                rows.extend(
                    tokio::time::timeout(Duration::from_secs(20), task)
                        .await
                        .expect("the drain ends")
                        .expect("partition task"),
                );
            }
            rows.sort_unstable();
            assert_eq!(rows, all_rows(shapes.len()), "n {n} {shapes:?}");
            let scan = accounting.scan().snapshot();
            assert_eq!(
                scan.logs_ranged_opens + scan.logs_whole_object_opens,
                shapes.len() as u64
            );
            assert!(scan.logs_ranged_opens >= n as u64);
        }
    }
}
