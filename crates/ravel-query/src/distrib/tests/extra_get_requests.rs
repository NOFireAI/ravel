//! A worker's extra GET requests reach the coordinator's accounting (ADR-5171
//! decision 3): the worker's terminal summary carries them in field 17 of
//! `QueryAccountingSnapshot`, and the coordinator's fold of that summary adds
//! them to its own.
//!
//! Each test drives one real exchange on one path. The worker is a
//! `SeriesFetchService` served over loopback gRPC that reads through a
//! [`TallyingStore`] simulating `WORKER_K` HTTP requests per GET call. The
//! coordinator first reads one segment itself through a second
//! [`TallyingStore`] at `OWN_K` requests per call, then sends the other two
//! segments to the worker, through `Distributed` or `Federation`. The same
//! exchange at one request per call is the reference for every figure the
//! extra requests must leave alone.

use super::*;
use crate::tally_test_support::TallyingStore;

/// HTTP requests the coordinator's store simulates per GET call.
const OWN_K: u64 = 3;
/// HTTP requests the worker's store simulates per GET call.
const WORKER_K: u64 = 5;

#[derive(Debug, Clone, Copy)]
pub(super) enum Path {
    /// `Distributed::fetch`, two metrics slices.
    Metrics,
    /// `Distributed::fetch_logs`, two log slices.
    Logs,
    /// `Distributed::fetch_spans`, two span slices.
    Spans,
    /// `Federation::fetch`, one remote cluster answering one metrics request.
    Federated,
}

/// A federation remote that answers with a real worker's slice over
/// `segments`. `Federation` sends a resolve-scope request, which this crate's
/// worker answers `Unsupported`, so the remote swaps in a request that pins
/// the segments. The response comes back over loopback gRPC through
/// `RemoteSliceFetcher`.
struct PinnedRemote {
    worker: LoopbackSliceFetcher,
    segments: Vec<SegmentRef>,
}

#[async_trait::async_trait]
impl SliceFetcher for PinnedRemote {
    async fn fetch(&self, _request: pb::FetchRequest) -> Result<SliceResponse, DistribError> {
        self.worker
            .fetch(signal_request(&self.segments, Signal::Metrics))
            .await
    }
}

/// What one exchange cost.
struct Exchange {
    /// The coordinator's accounting after its own read, before the fan-out.
    own: QueryAccountingSnapshot,
    /// The same handle after the fan-out folded every slice's summary.
    folded: QueryAccountingSnapshot,
    /// GET calls the coordinator's store served.
    own_calls: u64,
    /// GET calls the worker's store served.
    worker_calls: u64,
    /// Requests the worker's store simulated beyond one per call.
    worker_extra: u64,
    /// The sizes of the three segment objects, summed.
    object_bytes: u64,
}

/// A loopback worker over `store` that serves metrics, logs and spans slices
/// of `segments`.
async fn spawn_worker_over(
    store: Arc<dyn ObjectStoreBackend>,
    segments: Vec<SegmentRef>,
) -> (LoopbackSliceFetcher, JoinHandle<()>) {
    let service = SeriesFetchService::new(
        SegmentFetcher::new(Arc::clone(&store)),
        Arc::new(SnapshotSegmentResolver::new(segments)),
    )
    .with_log_fetcher(LogSegmentFetcher::new(Arc::clone(&store)))
    .with_span_fetcher(SpanSegmentFetcher::new(store));
    let (channel, server) = serve_loopback(service).await;
    (LoopbackSliceFetcher::new(channel), server)
}

/// Three segments of `path`'s signal in shards 0, 1 and 2: the first for the
/// coordinator's own read, the other two for the worker.
pub(super) async fn write_corpus(store: &MemoryStore, path: Path) -> Vec<SegmentRef> {
    let mut segments = Vec::new();
    for shard in 0..3u32 {
        let key = u64::from(shard) + 1;
        let ts = i64::from(shard) * 10 + 1;
        segments.push(match path {
            Path::Metrics | Path::Federated => {
                let descs = [SeriesDesc {
                    metric: format!("extra_requests_{shard}"),
                    samples: vec![
                        (ts * NS, 1.5f64.to_bits()),
                        ((ts + 1) * NS, 2.5f64.to_bits()),
                    ],
                }];
                write_segment(store, key, shard, 0, &descs).await
            }
            Path::Logs => {
                let records = [
                    log_record("api", ts, "first", &[("user", "u1")]),
                    log_record("api", ts + 1, "second", &[("user", "u2")]),
                ];
                write_log_records(store, key, shard, &records).await
            }
            Path::Spans => {
                let records = [
                    span(
                        shard as u8,
                        1,
                        None,
                        "root",
                        ts,
                        ts + 5,
                        1,
                        Some("api"),
                        None,
                    ),
                    span(
                        shard as u8,
                        2,
                        Some(1),
                        "child",
                        ts + 1,
                        ts + 2,
                        0,
                        None,
                        None,
                    ),
                ];
                write_span_records(store, key, shard, &records).await
            }
        });
    }
    segments
}

/// Runs one exchange on `path` with the coordinator's store at `own_k`
/// requests per GET call and the worker's at `worker_k`.
async fn exchange(path: Path, own_k: u64, worker_k: u64) -> Exchange {
    let inner = Arc::new(MemoryStore::new());
    let segments = write_corpus(&inner, path).await;
    let own_store = Arc::new(TallyingStore::new(
        Arc::clone(&inner) as Arc<dyn ObjectStoreBackend>,
        move |_, _| own_k,
    ));
    let worker_store = Arc::new(TallyingStore::new(
        Arc::clone(&inner) as Arc<dyn ObjectStoreBackend>,
        move |_, _| worker_k,
    ));
    let own_backend: Arc<dyn ObjectStoreBackend> = own_store.clone();
    let worker_backend: Arc<dyn ObjectStoreBackend> = worker_store.clone();

    let accounting = QueryAccounting::new();
    let own_segment = &segments[0];
    match path {
        Path::Metrics | Path::Federated => {
            SegmentFetcher::new(own_backend)
                .fetch_soa_and_histograms_accounted(TENANT, own_segment, &[], &accounting)
                .await
                .expect("the coordinator's own metrics read");
        }
        Path::Logs => {
            LogSegmentFetcher::new(own_backend)
                .fetch_accounted_with_tenant(
                    own_segment,
                    TENANT,
                    &LogQuery::new(i64::MIN, i64::MAX),
                    &accounting,
                )
                .await
                .expect("the coordinator's own log read")
                .expect("the segment is relevant");
        }
        Path::Spans => {
            SpanSegmentFetcher::new(own_backend)
                .fetch_accounted(
                    own_segment,
                    TENANT,
                    &SpanQuery::ts_range(i64::MIN, i64::MAX),
                    None,
                    None,
                    &[],
                    &accounting,
                )
                .await
                .expect("the coordinator's own span read")
                .expect("the segment is relevant");
        }
    }
    let own = accounting.snapshot();

    let remote = segments[1..].to_vec();
    let snapshot = snapshot_of(&remote);
    assert_eq!(
        crate::distrib::partition::partition_snapshot(&snapshot, 4).len(),
        2,
        "two shards, which `Distributed` sends as two slices"
    );
    let (fetcher, server) = spawn_worker_over(worker_backend, remote.clone()).await;
    let config = EngineConfig::default();
    match path {
        Path::Metrics => {
            Distributed::new(Arc::new(fetcher), fan_out(4))
                .fetch(
                    TENANT,
                    Signal::Metrics,
                    &snapshot,
                    &[],
                    &[],
                    &accounting,
                    &config,
                    test_deadline(),
                    None,
                )
                .await
                .expect("distributed metrics fetch")
                .expect("served by the worker, not a local fallback");
        }
        Path::Logs => {
            let records = Distributed::new(Arc::new(fetcher), fan_out(4))
                .fetch_logs(
                    TENANT,
                    Signal::Logs,
                    &snapshot,
                    &[],
                    &[],
                    &PhaseAccounting::pooled_over(&accounting),
                    &config,
                    test_deadline(),
                )
                .await
                .expect("distributed log fetch")
                .expect("served by the worker, not a local fallback");
            assert_eq!(records.len(), 4, "two records from each worker slice");
        }
        Path::Spans => {
            let spans = Distributed::new(Arc::new(fetcher), fan_out(4))
                .fetch_spans(
                    TENANT,
                    Signal::Spans,
                    &snapshot,
                    &[],
                    &[],
                    &PhaseAccounting::pooled_over(&accounting),
                    &config,
                    test_deadline(),
                )
                .await
                .expect("distributed span fetch")
                .expect("served by the worker, not a local fallback");
            assert_eq!(spans.len(), 4, "two spans from each worker slice");
        }
        Path::Federated => {
            let federation = Federation::new(vec![RemoteCluster {
                name: "eu-west".to_string(),
                fetcher: Arc::new(PinnedRemote {
                    worker: fetcher,
                    segments: remote,
                }),
                tenant: None,
                skip_unavailable: false,
                soft_timeout: Duration::from_secs(5),
            }]);
            let outcome = federation
                .fetch(
                    TENANT,
                    Signal::Metrics,
                    Vec::new(),
                    Vec::new(),
                    i64::MIN,
                    i64::MAX,
                    Vec::new(),
                    PhaseAccounting::pooled_over(&accounting),
                    config,
                    test_deadline(),
                )
                .await
                .expect("federated fetch");
            assert!(outcome.spend_folded, "the remote answered and was folded");
            assert_eq!(outcome.series.len(), 1, "one healthy remote");
        }
    }
    server.abort();

    Exchange {
        own,
        folded: accounting.snapshot(),
        own_calls: own_store.calls().len() as u64,
        worker_calls: worker_store.calls().len() as u64,
        worker_extra: worker_store.extra_requests(),
        object_bytes: segments.iter().map(|seg| seg.object_size).sum(),
    }
}

/// The figures one path's exchange must report.
struct Expected {
    /// GET calls the coordinator's own read makes.
    own_calls: u64,
    /// GET calls the worker makes for the two segments it serves.
    worker_calls: u64,
    /// `(OWN_K - 1) * own_calls`.
    own_extra: u64,
    /// `(WORKER_K - 1) * worker_calls`.
    worker_extra: u64,
}

/// Runs `path` at one request per call and at `OWN_K` and `WORKER_K`, and
/// asserts the coordinator's accounting shows its own extra requests plus the
/// worker's, with every other figure equal to the one-request-per-call run.
async fn assert_the_workers_extra_requests_are_folded(path: Path, want: Expected) {
    let plain = exchange(path, 1, 1).await;
    let tallied = exchange(path, OWN_K, WORKER_K).await;

    for run in [&plain, &tallied] {
        assert_eq!(run.own_calls, want.own_calls, "{path:?}: own GET calls");
        assert_eq!(
            run.worker_calls, want.worker_calls,
            "{path:?}: worker GET calls"
        );
        assert_eq!(
            run.folded.s3_requests(AccountedOp::Get),
            want.own_calls + want.worker_calls,
            "{path:?}: the GET figure counts store calls, the coordinator's and the worker's"
        );
        assert_eq!(
            run.folded.s3_bytes(AccountedOp::Get),
            run.object_bytes,
            "{path:?}: each call read one object whole, and the byte figure is their sizes"
        );
    }
    assert_eq!(plain.own.s3_get_extra_requests(), 0);
    assert_eq!(plain.folded.s3_get_extra_requests(), 0);
    assert_eq!(plain.worker_extra, 0);

    assert_eq!(
        tallied.own.s3_get_extra_requests(),
        want.own_extra,
        "{path:?}: the coordinator's own extra requests"
    );
    assert_eq!(
        tallied.worker_extra, want.worker_extra,
        "{path:?}: what the worker's store simulated beyond one per call"
    );
    assert_eq!(
        tallied.folded.s3_get_extra_requests(),
        want.own_extra + want.worker_extra,
        "{path:?}: the worker's extra requests are added to the coordinator's own"
    );
    assert_eq!(
        QueryAccountingSnapshot {
            s3_get_extra_requests: 0,
            ..tallied.folded
        },
        plain.folded,
        "{path:?}: every other figure is what it is at one request per call"
    );
    assert_eq!(
        tallied.folded.total_s3_requests(),
        plain.folded.total_s3_requests(),
        "{path:?}: the total does not take the extra requests"
    );
}

/// The PromQL fragment path: `Distributed::fetch` folds each metrics slice's
/// summary through `fold_slice`, decoded by the production
/// `RemoteSliceFetcher` and `SliceStreamDecoder`.
///
/// FLIP: write 0 for `s3_get_extra_requests` in `encode_accounting` and the
/// folded figure is the coordinator's own 2; add field 17 to
/// `s3_requests[Get]` in `decode_accounting` and the GET figure reads 11, not
/// 3; zero the counter in `fold_slice` before the merge and the folded
/// figure is the coordinator's own 2.
#[tokio::test]
async fn a_metrics_fan_out_adds_its_workers_extra_get_requests() {
    assert_the_workers_extra_requests_are_folded(
        Path::Metrics,
        Expected {
            own_calls: 1,
            worker_calls: 2,
            own_extra: 2,
            worker_extra: 8,
        },
    )
    .await;
}

/// The logs path: `Distributed::fetch_logs` folds each slice's summary through
/// `fold_log_slice`.
#[tokio::test]
async fn a_log_fan_out_adds_its_workers_extra_get_requests() {
    assert_the_workers_extra_requests_are_folded(
        Path::Logs,
        Expected {
            own_calls: 1,
            worker_calls: 2,
            own_extra: 2,
            worker_extra: 8,
        },
    )
    .await;
}

/// The spans path: `Distributed::fetch_spans` folds each slice's summary
/// through `fold_span_slice`.
#[tokio::test]
async fn a_span_fan_out_adds_its_workers_extra_get_requests() {
    assert_the_workers_extra_requests_are_folded(
        Path::Spans,
        Expected {
            own_calls: 1,
            worker_calls: 2,
            own_extra: 2,
            worker_extra: 8,
        },
    )
    .await;
}

/// One terminal summary frame whose accounting is `accounting`, taken through
/// its wire bytes and the production frame decoder.
fn decoded_summary(accounting: pb::QueryAccountingSnapshot) -> SliceResponse {
    use prost::Message;
    let frame = pb::FetchResponse {
        frame: Some(pb::fetch_response::Frame::Summary(pb::Summary {
            accounting: Some(accounting),
            status: Some(pb::Status {
                code: pb::status::Code::Ok as i32,
                message: String::new(),
            }),
            ..pb::Summary::default()
        })),
    };
    let wire = pb::FetchResponse::decode(frame.encode_to_vec().as_slice()).expect("decodes");
    client::decode_slice_frames(vec![wire]).expect("one summary frame")
}

/// A summary with no field 17, as a worker built before the field sends it,
/// folds as 0 extra requests: the coordinator keeps its own count and still
/// takes the summary's GET calls and bytes. The same summary with field 17
/// set folds that many more.
#[test]
fn a_summary_without_field_17_folds_as_zero_extra_requests() {
    let older = pb::QueryAccountingSnapshot {
        s3_get_requests: 3,
        s3_get_bytes: 99,
        ..pb::QueryAccountingSnapshot::default()
    };
    let current = pb::QueryAccountingSnapshot {
        s3_get_extra_requests: 7,
        ..older
    };
    for (accounting, folded_extra, running_extra) in [(older, 2, 0), (current, 9, 7)] {
        let live = QueryAccounting::new();
        live.add_s3_get_extra_requests(2);
        let mut running = QueryAccountingSnapshot::default();
        let mut stats = crate::fetcher::FetchStats::default();
        crate::distrib::fold_slice(
            &PhaseAccounting::pooled_over(&live),
            &mut running,
            &mut stats,
            &decoded_summary(accounting),
        );
        let folded = live.snapshot();
        assert_eq!(folded.s3_get_extra_requests(), folded_extra);
        assert_eq!(running.s3_get_extra_requests(), running_extra);
        assert_eq!(folded.s3_requests(AccountedOp::Get), 3);
        assert_eq!(folded.s3_bytes(AccountedOp::Get), 99);
        assert_eq!(folded.total_s3_requests(), 3);
    }
}

/// The federation path: `Federation::fetch` folds a remote cluster's summary
/// through `fold_remote`.
///
/// FLIP: zero the counter in `fold_remote` before the merge and the
/// folded figure is the coordinator's own 2.
#[tokio::test]
async fn a_federated_fetch_adds_the_remote_clusters_extra_get_requests() {
    assert_the_workers_extra_requests_are_folded(
        Path::Federated,
        Expected {
            own_calls: 1,
            worker_calls: 2,
            own_extra: 2,
            worker_extra: 8,
        },
    )
    .await;
}
