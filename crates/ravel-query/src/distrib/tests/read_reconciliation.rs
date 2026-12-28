//! A distributed query's cost report against the store's own count (ADR-5559
//! decision 4).
//!
//! Every worker reads one [`MemoryStore`] through one [`InstrumentedStore`],
//! whose counters per task and per operation are the truth. The figures
//! checked against it are the ones a caller is shown: the `stats.phases`
//! entries and the `stats.timings.fanout.ledger` lines, as rendered.
//!
//! What the store saw is, per operation and exactly:
//!
//! ```text
//! sum(phases, `unattributed` included) + recordGets + unknown
//! ```
//!
//! `unknown` is what the coordinator cannot know. It shows a count of the
//! slices behind it, and the tests read the figure itself from a second
//! [`InstrumentedStore`] in front of that one worker.

use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
};
use ravel_object_store::instrument::{InstrumentedStore, StoreMetrics, StoreOp};
use ravel_object_store::{ForTask, StoreTask};
use std::sync::atomic::{AtomicU64, Ordering};

use super::*;
use crate::tally_test_support::StillClock;

/// GET requests and the wire bytes they returned.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Gets {
    requests: u64,
    bytes: u64,
}

impl std::ops::Add for Gets {
    type Output = Gets;

    fn add(self, other: Gets) -> Gets {
        Gets {
            requests: self.requests + other.requests,
            bytes: self.bytes + other.bytes,
        }
    }
}

impl std::iter::Sum for Gets {
    fn sum<I: Iterator<Item = Gets>>(gets: I) -> Gets {
        gets.fold(Gets::default(), |sum, next| sum + next)
    }
}

/// What `metrics` counted for GETs under `task`.
fn store_gets(metrics: &StoreMetrics, task: StoreTask) -> Gets {
    let snapshot = metrics.task_snapshot(task);
    let get = snapshot.op(StoreOp::Get);
    Gets {
        requests: get.calls,
        bytes: get.bytes,
    }
}

/// What `metrics` counted for GETs under every task.
fn all_store_gets(metrics: &StoreMetrics) -> Gets {
    StoreTask::ALL
        .into_iter()
        .map(|task| store_gets(metrics, task))
        .sum()
}

/// `inner` behind counters whose latencies read a clock that stands still.
fn counted<S: ObjectStoreBackend>(inner: S) -> Arc<InstrumentedStore<S>> {
    Arc::new(InstrumentedStore::with_clock(inner, Arc::new(StillClock)))
}

type FaultyStore = FaultStore<Arc<MemoryStore>>;

/// The store every worker of a query reads.
struct SharedStore {
    faults: Arc<FaultyStore>,
    counted: Arc<InstrumentedStore<Arc<FaultyStore>>>,
}

impl SharedStore {
    fn new(memory: &Arc<MemoryStore>, plan: FaultPlan) -> Self {
        let faults = Arc::new(FaultStore::new(Arc::clone(memory), plan));
        SharedStore {
            counted: counted(Arc::clone(&faults)),
            faults,
        }
    }

    fn metrics(&self) -> Arc<StoreMetrics> {
        self.counted.metrics()
    }
}

/// A slice worker and the calls it alone issued.
struct CountedWorker {
    service: SeriesFetchService<ReconstructingSegmentResolver>,
    own: Arc<StoreMetrics>,
}

impl CountedWorker {
    /// A metrics worker over `shared`. A `ranged` one opens a segment by its
    /// 64-byte tail and reads its catalog and pages apart; the other reads
    /// each segment whole.
    fn new(shared: &SharedStore, ranged: bool) -> Self {
        let own = counted(shared.counted.for_query());
        let store = own.for_query();
        let limiter = Arc::new(crate::GetLimiter::new(8).expect("nonzero permits"));
        let resolver = Arc::new(ReconstructingSegmentResolver::new(
            Arc::clone(&store),
            TENANT,
            Signal::Metrics,
            Arc::clone(&limiter),
        ));
        let mut fetcher = SegmentFetcher::new(store).with_get_limiter(limiter);
        if ranged {
            fetcher = fetcher.with_whole_object_threshold(0).with_suffix_len(64);
        }
        CountedWorker {
            service: SeriesFetchService::new(fetcher, resolver)
                .with_monotonic_clock(Arc::new(TestClock::default())),
            own: own.metrics(),
        }
    }

    /// Runs `request` to its end and returns every frame it answered.
    async fn serve(&self, request: pb::FetchRequest) -> Vec<pb::FetchResponse> {
        let response = SeriesFetch::fetch(&self.service, tonic::Request::new(request))
            .await
            .expect("served");
        futures::StreamExt::collect::<Vec<_>>(response.into_inner())
            .await
            .into_iter()
            .map(|frame| frame.expect("frame"))
            .collect()
    }

    /// The record GETs of this worker's pinned resolves.
    fn record_gets(&self) -> Gets {
        store_gets(&self.own, StoreTask::Resolve)
    }

    /// Every GET this worker issued.
    fn gets(&self) -> Gets {
        all_store_gets(&self.own)
    }
}

/// How one shard's slice goes.
enum Play {
    /// The worker's answer arrives.
    Answers,
    /// The worker's answer arrives without its slice report, as from a worker
    /// built before the field.
    HidesReport,
    /// The worker reads everything and the stream ends before its summary.
    LosesSummary,
    /// The worker reads everything, `read` is notified, and its answer never
    /// arrives.
    Hangs(Arc<tokio::sync::Notify>),
    /// Once `read` is notified, the worker is asked for the slice under a
    /// 1-byte scan budget, which it refuses after its first segment.
    RefusesAfter(Arc<tokio::sync::Notify>),
    /// This other worker is asked first and answers `Unavailable`; the slice
    /// is asked again of its own worker, and the answer carries the first
    /// attempt's accounting, as `RoutingSliceFetcher` hands it on.
    Retries(Box<CountedWorker>),
}

/// Hands each slice to its shard's worker, in process, and plays its
/// [`Play`].
struct PlayedSlices {
    workers: Vec<CountedWorker>,
    plays: Vec<Play>,
    summaries_dropped: AtomicU64,
}

fn decoded(frames: Vec<pb::FetchResponse>) -> Result<SliceResponse, DistribError> {
    client::decode_slice_frames(frames)
}

fn summary_of(frames: &mut [pb::FetchResponse]) -> &mut pb::Summary {
    match frames.last_mut().and_then(|frame| frame.frame.as_mut()) {
        Some(pb::fetch_response::Frame::Summary(summary)) => summary,
        other => panic!("the last frame is the summary, got {other:?}"),
    }
}

#[async_trait::async_trait]
impl SliceFetcher for PlayedSlices {
    async fn fetch(&self, mut request: pb::FetchRequest) -> Result<SliceResponse, DistribError> {
        let shard = pinned_shard(&request);
        let worker = &self.workers[shard];
        match &self.plays[shard] {
            Play::Answers => decoded(worker.serve(request).await),
            Play::HidesReport => {
                let mut frames = worker.serve(request).await;
                let report = summary_of(&mut frames).slice_report.take();
                assert!(report.is_some(), "the worker sent the report hidden here");
                decoded(frames)
            }
            Play::LosesSummary => {
                let mut frames = worker.serve(request).await;
                let _ = summary_of(&mut frames);
                frames.pop();
                self.summaries_dropped.fetch_add(1, Ordering::SeqCst);
                decoded(frames)
            }
            Play::Hangs(read) => {
                worker.serve(request).await;
                read.notify_one();
                std::future::pending().await
            }
            Play::RefusesAfter(read) => {
                read.notified().await;
                request.budgets = Some(pb::Budgets {
                    max_bytes_scanned: 1,
                    ..pb::Budgets::default()
                });
                decoded(worker.serve(request).await)
            }
            Play::Retries(first) => {
                let lost = decoded(first.serve(request.clone()).await)?;
                assert_eq!(lost.status, pb::status::Code::Unavailable);
                let mut answer = decoded(worker.serve(request).await)?;
                answer.accounting = answer.accounting.saturating_merge(&lost.accounting);
                answer.carried_abandoned_spend = true;
                Ok(answer)
            }
        }
    }
}

/// The corpus: shard 0 with two segments, read whole, and shard 1 with
/// three, read in ranges.
struct Corpus {
    memory: Arc<MemoryStore>,
    segments: Vec<SegmentRef>,
    /// Bytes of each shard's commit records.
    record_bytes: [u64; 2],
}

const SEGMENTS: [u64; 2] = [2, 3];

impl Corpus {
    async fn new() -> Self {
        let memory = Arc::new(MemoryStore::new());
        let mut segments = Vec::new();
        let mut record_bytes = [0; 2];
        let mut key = 0;
        for (shard, count) in [(0u32, SEGMENTS[0]), (1, SEGMENTS[1])] {
            for n in 0..count {
                key += 1;
                let written = write_segment(
                    &memory,
                    key,
                    shard,
                    100,
                    &[SeriesDesc {
                        metric: format!("s{shard}_m{n}"),
                        samples: vec![(NS, 1.0f64.to_bits()), (2 * NS, 2.0f64.to_bits())],
                    }],
                )
                .await;
                let (segment, record_len) = commit_segment(&memory, written).await;
                record_bytes[shard as usize] += record_len;
                segments.push(segment);
            }
        }
        Corpus {
            memory,
            segments,
            record_bytes,
        }
    }

    fn object_bytes(&self, shard: u32) -> u64 {
        self.segments
            .iter()
            .filter(|segment| segment.shard == shard)
            .map(|segment| segment.object_size)
            .sum()
    }
}

/// One query's cost report, beside the store it read.
struct Reported {
    /// `stats.phases`: each entry's GETs, by its `phase`.
    phases: Vec<(String, Gets)>,
    /// The LIST requests those entries show.
    lists: u64,
    /// `stats.accounting`'s GETs.
    pooled: Gets,
    /// `stats.timings.fanout.ledger`.
    ledger: serde_json::Value,
    result: Result<Vec<Vec<u8>>, QueryError>,
    slices: Arc<PlayedSlices>,
    store: Arc<StoreMetrics>,
}

impl Reported {
    fn phase(&self, name: &str) -> Gets {
        self.phases
            .iter()
            .find(|(phase, _)| phase == name)
            .map(|(_, gets)| *gets)
            .unwrap_or_default()
    }

    fn record_gets(&self) -> Gets {
        Gets {
            requests: self.ledger["recordGets"]["requests"].as_u64().expect("u64"),
            bytes: self.ledger["recordGets"]["wireBytes"]
                .as_u64()
                .expect("u64"),
        }
    }

    /// The ledger's (unreported, retried, lost, cancelled) slice counts.
    fn slice_lines(&self) -> [u64; 4] {
        [
            "slicesUnreported",
            "slicesRetried",
            "slicesLost",
            "slicesCancelled",
        ]
        .map(|line| self.ledger[line].as_u64().expect("u64"))
    }

    /// Per operation, the report and `unknown` add up to the store's count.
    fn reconcile(&self, leg: &str, unknown: Gets) {
        let phases: Gets = self.phases.iter().map(|(_, gets)| *gets).sum();
        assert_eq!(phases, self.pooled, "{leg}: the phases sum to accounting");
        assert_eq!(
            phases + self.record_gets() + unknown,
            all_store_gets(&self.store),
            "{leg}: phases {:?}, record GETs {:?}, unknown {unknown:?}",
            self.phases,
            self.record_gets(),
        );
        let store = self.store.snapshot();
        assert_eq!(self.lists, store.op(StoreOp::List).calls, "{leg}: LIST");
        for op in StoreOp::ALL {
            if op != StoreOp::Get {
                assert_eq!(store.op(op).calls, 0, "{leg}: a slice issues no {op:?}");
            }
        }
    }
}

/// Fans the corpus out, one slice per shard, and renders the cost report.
async fn report(
    corpus: &Corpus,
    plays: [Play; 2],
    plan: FaultPlan,
) -> (Reported, Arc<FaultyStore>) {
    let shared = SharedStore::new(&corpus.memory, plan);
    report_on(corpus, plays, shared).await
}

async fn report_on(
    corpus: &Corpus,
    plays: [Play; 2],
    shared: SharedStore,
) -> (Reported, Arc<FaultyStore>) {
    let slices = Arc::new(PlayedSlices {
        workers: vec![
            CountedWorker::new(&shared, false),
            CountedWorker::new(&shared, true),
        ],
        plays: plays.into(),
        summaries_dropped: AtomicU64::new(0),
    });
    let timings = crate::QueryTimings::start(
        Arc::new(TestClock::default()),
        Arc::new(ravel_memory::MemoryBudget::unlimited()),
    );
    let accounting = PhaseAccounting::new();
    let result = Distributed::new(Arc::clone(&slices) as Arc<dyn SliceFetcher>, fan_out(2))
        .fetch_reporting_carried_spend(
            TENANT,
            Signal::Metrics,
            &snapshot_of(&corpus.segments),
            &[],
            &[],
            &accounting,
            &EngineConfig::default(),
            test_deadline(),
            None,
            Some(&timings),
        )
        .await
        .map(|fetched| {
            let ((scalar, _, _), _, _) = fetched.expect("distributed");
            let mut rows: Vec<Vec<u8>> = scalar
                .iter()
                .flatten()
                .map(|soa| {
                    prost::Message::encode_to_vec(&crate::distrib::codec::encode_series_frame(soa))
                })
                .collect();
            rows.sort();
            rows
        });

    let spent = accounting.snapshot();
    let phases = serde_json::to_value(crate::http::json::phase_costs(
        &spent,
        accounting.unattributed(),
    ))
    .expect("serialize");
    let phases = phases.as_array().expect("phases");
    let pooled = spent.pooled();
    let sealed = serde_json::to_value(crate::http::json::TimingsJson::new(
        &timings.seal(),
        [0; 16],
    ))
    .expect("serialize");
    let reported = Reported {
        phases: phases
            .iter()
            .map(|entry| {
                (
                    entry["phase"].as_str().expect("phase").to_string(),
                    Gets {
                        requests: entry["s3GetRequests"].as_u64().expect("u64"),
                        bytes: entry["s3GetWireBytes"].as_u64().expect("u64"),
                    },
                )
            })
            .collect(),
        lists: phases
            .iter()
            .map(|entry| entry["s3ListRequests"].as_u64().expect("u64"))
            .sum(),
        pooled: Gets {
            requests: pooled.s3_requests(AccountedOp::Get),
            bytes: pooled.s3_bytes(AccountedOp::Get),
        },
        ledger: sealed["fanout"]["ledger"].clone(),
        result,
        slices,
        store: shared.metrics(),
    };
    (reported, shared.faults)
}

/// Every slice answers and reports: each phase's figure is what the store
/// served in that phase, the one line beside them is the record GETs, and
/// together they are the store's whole count.
#[tokio::test]
async fn a_fan_out_reports_every_worker_read_under_its_phase() {
    let corpus = Corpus::new().await;
    let (run, _) = report(&corpus, [Play::Answers, Play::Answers], FaultPlan::empty()).await;
    assert_eq!(run.result.as_ref().expect("rows").len(), 5);

    // Requests. Plan: one whole-object GET per segment of shard 0, and per
    // segment of shard 1 one 64-byte tail and one footer below it. Probe and
    // scan: one catalog and one page read per segment of shard 1.
    assert_eq!(run.phase("plan").requests, SEGMENTS[0] + 2 * SEGMENTS[1]);
    assert_eq!(run.phase("probe").requests, SEGMENTS[1]);
    assert_eq!(run.phase("scan").requests, SEGMENTS[1]);
    // Bytes. Shard 0's plan GETs are its objects; every other figure is the
    // store's count of that phase.
    let whole = Gets {
        requests: SEGMENTS[0],
        bytes: corpus.object_bytes(0),
    };
    assert_eq!(
        store_gets(&run.slices.workers[0].own, StoreTask::Plan),
        whole
    );
    for (phase, task) in [
        ("plan", StoreTask::Plan),
        ("probe", StoreTask::Probe),
        ("scan", StoreTask::Scan),
    ] {
        let served = store_gets(&run.store, task);
        assert!(served.bytes > 0, "{phase} moved bytes");
        assert_eq!(run.phase(phase), served, "{phase}");
    }
    // The coordinator resolved nothing here, and no GET is unattributed.
    assert_eq!(run.phase("resolve"), Gets::default());
    assert!(run.phases.iter().all(|(phase, _)| phase != "unattributed"));

    // Record GETs: one commit record per segment, each read whole.
    let records = Gets {
        requests: SEGMENTS[0] + SEGMENTS[1],
        bytes: corpus.record_bytes[0] + corpus.record_bytes[1],
    };
    assert_eq!(run.record_gets(), records);
    assert_eq!(store_gets(&run.store, StoreTask::Resolve), records);
    assert_eq!(run.slice_lines(), [0, 0, 0, 0]);

    run.reconcile("answered", Gets::default());
}

/// A worker built before the slice report: the query answers the same rows,
/// that slice's data GETs are on the unattributed line and in no phase, and
/// its record GETs are unknown, named by `slicesUnreported`.
#[tokio::test]
async fn an_older_workers_reads_are_unattributed() {
    let corpus = Corpus::new().await;
    let (reporting, _) = report(&corpus, [Play::Answers, Play::Answers], FaultPlan::empty()).await;
    let (run, _) = report(
        &corpus,
        [Play::Answers, Play::HidesReport],
        FaultPlan::empty(),
    )
    .await;
    assert_eq!(
        run.result.as_ref().expect("rows"),
        reporting.result.as_ref().expect("rows"),
        "the same rows"
    );

    let older = &run.slices.workers[1];
    // Four data GETs per segment: two plan, one probe, one scan.
    assert_eq!(run.phase("unattributed").requests, 4 * SEGMENTS[1]);
    assert_eq!(
        run.phase("unattributed"),
        [StoreTask::Plan, StoreTask::Probe, StoreTask::Scan]
            .into_iter()
            .map(|task| store_gets(&older.own, task))
            .sum::<Gets>()
    );
    // What is left in the phases is shard 0's, all of it plan.
    assert_eq!(
        run.phase("plan"),
        Gets {
            requests: SEGMENTS[0],
            bytes: corpus.object_bytes(0),
        }
    );
    assert_eq!(run.phase("probe"), Gets::default());
    assert_eq!(run.phase("scan"), Gets::default());
    assert_eq!(
        run.record_gets(),
        Gets {
            requests: SEGMENTS[0],
            bytes: corpus.record_bytes[0],
        }
    );
    assert_eq!(run.slice_lines(), [1, 0, 0, 0]);

    let unknown = older.record_gets();
    assert_eq!(
        unknown,
        Gets {
            requests: SEGMENTS[1],
            bytes: corpus.record_bytes[1],
        }
    );
    run.reconcile("older worker", unknown);
}

/// A slice whose stream ends before its summary: what it read is unknown,
/// named by `slicesLost`, and the report still holds the slice that
/// answered.
#[tokio::test]
async fn a_lost_slice_is_counted_and_its_reads_are_the_store_remainder() {
    let corpus = Corpus::new().await;
    let (run, _) = report(
        &corpus,
        [Play::Answers, Play::LosesSummary],
        FaultPlan::empty(),
    )
    .await;
    assert!(
        run.result.is_err(),
        "a slice with no summary fails the query"
    );
    assert_eq!(run.slices.summaries_dropped.load(Ordering::SeqCst), 1);
    assert_eq!(run.slice_lines(), [0, 0, 1, 0]);

    // The lost slice read one record and four data ranges per segment.
    let unknown = run.slices.workers[1].gets();
    assert_eq!(unknown.requests, 5 * SEGMENTS[1]);
    assert_eq!(
        run.pooled,
        Gets {
            requests: SEGMENTS[0],
            bytes: corpus.object_bytes(0),
        }
    );
    run.reconcile("lost", unknown);
}

/// A slice the coordinator stopped waiting for because its sibling failed
/// the query: what it read is unknown, named by `slicesCancelled`.
#[tokio::test]
async fn a_cancelled_slice_is_counted_and_its_reads_are_the_store_remainder() {
    let corpus = Corpus::new().await;
    let read = Arc::new(tokio::sync::Notify::new());
    let (run, _) = report(
        &corpus,
        [Play::Hangs(Arc::clone(&read)), Play::RefusesAfter(read)],
        FaultPlan::empty(),
    )
    .await;
    assert!(run.result.is_err(), "the sibling's refusal fails the query");
    assert_eq!(run.slice_lines(), [0, 0, 0, 1]);

    // The refusing worker stopped after its first segment and reported it.
    assert_eq!(run.phase("plan").requests, 2);
    assert_eq!(run.phase("probe").requests, 1);
    assert_eq!(run.phase("scan").requests, 1);
    assert_eq!(run.record_gets(), run.slices.workers[1].record_gets());

    // The cancelled slice read one record and one whole object per segment.
    let unknown = run.slices.workers[0].gets();
    assert_eq!(
        unknown,
        Gets {
            requests: 2 * SEGMENTS[0],
            bytes: corpus.record_bytes[0] + corpus.object_bytes(0),
        }
    );
    run.reconcile("cancelled", unknown);
}

/// A slice asked again after its first worker's store failed: the first
/// attempt's data GETs are counted once, on the unattributed line, and its
/// record GETs are unknown, named by `slicesRetried`.
#[tokio::test]
async fn a_retried_slice_counts_each_attempts_reads_once() {
    let corpus = Corpus::new().await;
    // The first attempt's fifth data GET, the second segment's tail.
    let second = &corpus
        .segments
        .iter()
        .filter(|segment| segment.shard == 1)
        .nth(1)
        .expect("shard 1's second segment")
        .data_object_key;
    let shared = SharedStore::new(
        &corpus.memory,
        FaultPlan::empty().with_rule(
            Rule::new(Op::Get, ScriptedFault::Transient("503".to_string()))
                .with_key_contains(second.clone())
                .with_occurrence(Occurrence::Nth(1)),
        ),
    );
    let first = CountedWorker::new(&shared, true);
    let first_own = Arc::clone(&first.own);
    let (run, faults) = report_on(
        &corpus,
        [Play::Answers, Play::Retries(Box::new(first))],
        shared,
    )
    .await;
    assert_eq!(run.result.as_ref().expect("rows").len(), 5);
    assert_eq!(faults.fault_count(Op::Get, FaultKind::Transient), 1);
    assert_eq!(run.slice_lines(), [0, 1, 0, 0]);

    // The answering attempts' reads are the undisturbed query's.
    assert_eq!(run.phase("plan").requests, SEGMENTS[0] + 2 * SEGMENTS[1]);
    assert_eq!(run.phase("probe").requests, SEGMENTS[1]);
    assert_eq!(run.phase("scan").requests, SEGMENTS[1]);
    // The first attempt read one segment, in four GETs, and issued the one
    // that failed, which returned no bytes.
    let abandoned: Gets = [StoreTask::Plan, StoreTask::Probe, StoreTask::Scan]
        .into_iter()
        .map(|task| store_gets(&first_own, task))
        .sum();
    assert_eq!(abandoned.requests, 4 + 1);
    assert_eq!(run.phase("unattributed"), abandoned);

    let unknown = store_gets(&first_own, StoreTask::Resolve);
    assert_eq!(
        unknown,
        Gets {
            requests: SEGMENTS[1],
            bytes: corpus.record_bytes[1],
        }
    );
    run.reconcile("retried", unknown);
}

/// A log and a span slice report their GETs under the phases the store saw
/// them in, so nothing is unattributed.
#[tokio::test]
async fn log_and_span_slices_report_their_reads_by_phase() {
    for (signal, phases) in [
        // Read in ranges: metadata is probe, blocks are scan.
        (Signal::Logs, vec!["probe", "scan"]),
        (Signal::Spans, vec!["scan"]),
    ] {
        let memory = Arc::new(MemoryStore::new());
        let segments = extra_get_requests::write_corpus(
            &memory,
            match signal {
                Signal::Logs => extra_get_requests::Path::Logs,
                _ => extra_get_requests::Path::Spans,
            },
        )
        .await;
        let counted = counted(memory);
        let store = counted.for_query();
        let service = SeriesFetchService::new(
            SegmentFetcher::new(Arc::clone(&store)),
            Arc::new(SnapshotSegmentResolver::new(segments.clone())),
        )
        .with_monotonic_clock(Arc::new(TestClock::default()))
        .with_log_fetcher(LogSegmentFetcher::new(Arc::clone(&store)).with_block_range_threshold(0))
        .with_span_fetcher(SpanSegmentFetcher::new(store));
        let (channel, server) = serve_loopback(service).await;
        let distributed =
            Distributed::new(Arc::new(LoopbackSliceFetcher::new(channel)), fan_out(3));
        let accounting = PhaseAccounting::new();
        let snapshot = snapshot_of(&segments);
        let config = EngineConfig::default();
        let returned = match signal {
            Signal::Logs => distributed
                .fetch_logs(
                    TENANT,
                    signal,
                    &snapshot,
                    &[],
                    &[],
                    &accounting,
                    &config,
                    test_deadline(),
                )
                .await
                .expect("log fetch")
                .expect("served")
                .len(),
            _ => distributed
                .fetch_spans(
                    TENANT,
                    signal,
                    &snapshot,
                    &[],
                    &[],
                    &accounting,
                    &config,
                    test_deadline(),
                )
                .await
                .expect("span fetch")
                .expect("served")
                .len(),
        };
        server.abort();
        assert_eq!(returned, 6, "{signal:?}: two rows from each segment");

        let metrics = counted.metrics();
        let spent = accounting.snapshot();
        let merged = |phase: QueryPhase| Gets {
            requests: spent.phase(phase).s3_requests(AccountedOp::Get),
            bytes: spent.phase(phase).s3_bytes(AccountedOp::Get),
        };
        for (phase, task) in [
            (QueryPhase::Resolve, StoreTask::Resolve),
            (QueryPhase::Plan, StoreTask::Plan),
            (QueryPhase::Probe, StoreTask::Probe),
            (QueryPhase::Scan, StoreTask::Scan),
        ] {
            let served = store_gets(&metrics, task);
            assert_eq!(merged(phase), served, "{signal:?} {}", phase.name());
            assert_eq!(
                served.requests > 0,
                phases.contains(&phase.name()),
                "{signal:?} {}: {served:?}",
                phase.name()
            );
        }
        assert_eq!(
            accounting.unattributed(),
            crate::UnattributedGets::default()
        );
        assert_eq!(
            QueryPhase::ALL.into_iter().map(merged).sum::<Gets>(),
            all_store_gets(&metrics),
            "{signal:?}: every GET is in a phase"
        );
    }
}

/// A log or span slice that stops at its byte budget reports the GETs it
/// issued up to there.
#[tokio::test]
async fn a_log_or_span_slice_over_its_byte_budget_reports_its_reads() {
    for (signal, path) in [
        (Signal::Logs, extra_get_requests::Path::Logs),
        (Signal::Spans, extra_get_requests::Path::Spans),
    ] {
        let memory = Arc::new(MemoryStore::new());
        let segments = extra_get_requests::write_corpus(&memory, path).await;
        let counted = counted(memory);
        let store = counted.for_query();
        let service = SeriesFetchService::new(
            SegmentFetcher::new(Arc::clone(&store)),
            Arc::new(SnapshotSegmentResolver::new(segments.clone())),
        )
        .with_monotonic_clock(Arc::new(TestClock::default()))
        .with_log_fetcher(LogSegmentFetcher::new(Arc::clone(&store)))
        .with_span_fetcher(SpanSegmentFetcher::new(store));
        let (channel, server) = serve_loopback(service).await;
        let request = pb::FetchRequest {
            budgets: Some(pb::Budgets {
                max_bytes_scanned: 1,
                ..pb::Budgets::default()
            }),
            ..signal_request(&segments, signal)
        };
        let response = SliceFetcher::fetch(&LoopbackSliceFetcher::new(channel), request)
            .await
            .expect("a terminal summary");
        server.abort();
        assert_eq!(
            response.status,
            pb::status::Code::BudgetExceeded,
            "{signal:?}"
        );
        let (requests, bytes) = reported_gets(&response);
        assert!(requests > 0, "{signal:?}");
        assert_eq!(
            Gets { requests, bytes },
            all_store_gets(&counted.metrics()),
            "{signal:?}"
        );
    }
}

/// A slice of any signal refused by its pinned resolve reports the record
/// GETs it issued, and no other GET.
#[tokio::test]
async fn a_refused_resolve_reports_its_record_gets() {
    for signal in [Signal::Metrics, Signal::Logs, Signal::Spans] {
        let corpus = Corpus::new().await;
        // Shard 0's second segment names a commit record that is not there.
        let mut segments = corpus.segments[..2].to_vec();
        segments[1].writer_seq += 100;
        let counted = counted(Arc::clone(&corpus.memory));
        let store = counted.for_query();
        let service = SeriesFetchService::new(
            SegmentFetcher::new(Arc::clone(&store)),
            Arc::new(ReconstructingSegmentResolver::new(
                Arc::clone(&store),
                TENANT,
                Signal::Metrics,
                Arc::new(crate::GetLimiter::new(8).expect("nonzero permits")),
            )),
        )
        .with_monotonic_clock(Arc::new(TestClock::default()))
        .with_log_fetcher(LogSegmentFetcher::new(Arc::clone(&store)))
        .with_span_fetcher(SpanSegmentFetcher::new(store));
        let summary = serve_summary(&service, signal_request(&segments, signal)).await;
        assert_eq!(
            summary.status.as_ref().map(|status| status.code),
            Some(pb::status::Code::Unsupported as i32),
            "{signal:?}: {summary:?}"
        );
        let accounting =
            crate::distrib::codec::decode_accounting(summary.accounting.expect("field 1"));
        assert_eq!(accounting, QueryAccountingSnapshot::default(), "{signal:?}");
        let report = crate::distrib::codec::decode_slice_report(summary.slice_report)
            .unwrap_or_else(|| panic!("{signal:?}: the refusal carries a report"));
        let records = Gets {
            requests: report.record_get_requests,
            bytes: report.record_get_wire_bytes,
        };
        assert_eq!(records.requests, 2, "{signal:?}: one GET per pin");
        assert_eq!(records, all_store_gets(&counted.metrics()), "{signal:?}");
    }
}
