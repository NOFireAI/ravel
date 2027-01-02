//! A worker's metrics slice reads up to `promql_fetch_fanout` segments at once
//! and answers as if it had read them one at a time.
//!
//! [`GateStore`] holds every segment GET until the test releases it, and
//! [`Slice::settle`] polls the slice until nothing wakes it, so which reads are
//! in flight and the order they end in are the test's choice. No test sleeps or
//! reads a wall clock.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Wake, Waker};

use prost::Message;
use ravel_catalog::{SegmentLevel, SegmentRef};
use ravel_cpu_gate::MonotonicClock;
use ravel_memory::MemoryBudget;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError,
};
use ravel_promql::{LabelMatcher, MatchOp};
use ravel_proto::queryfrag::v1 as pb;
use ravel_proto::queryfrag::v1::fetch_response::Frame;
use ravel_proto::queryfrag::v1::status::Code;
use ravel_query::distrib::codec;
use ravel_query::distrib::proto::series_fetch_server::SeriesFetch;
use ravel_query::distrib::service::{SeriesFetchService, SnapshotSegmentResolver};
use ravel_query::erasure::ErasurePredicate;
use ravel_query::{EngineConfig, SegmentFetcher};
use ravel_segment::{
    HistogramCounts, HistogramSample, HistogramSpan, HistogramValue, IngestBounds, ResetHint,
    SegmentIdentity, SegmentWriter, SeriesInput, SeriesInputV3, SeriesValues, ValueKind,
};
use ravel_types::{Label, LabelSet, Sample, SeriesId, Signal, TenantHash, TenantId};
use uuid::Uuid;

const TENANT: TenantHash = TenantHash([7u8; 16]);
const SEC: i64 = 1_000_000_000;

// ---------------------------------------------------------------------------
// The store
// ---------------------------------------------------------------------------

#[derive(Default)]
struct GateState {
    /// The keys with a GET in flight, in the order the GETs arrived.
    open: Vec<String>,
    max_open: usize,
    /// Keys whose held GET may go on. A later GET of the key is held again.
    released: BTreeSet<String>,
    wakers: Vec<Waker>,
    /// Every GET that reached the store, in order.
    issued: Vec<String>,
    /// Bytes of the GETs that returned.
    returned_bytes: u64,
    failures: BTreeMap<String, StoreError>,
    /// The keys whose failure was returned, in order.
    failed: Vec<String>,
}

/// A store whose GETs wait until the test releases them.
struct GateStore {
    inner: MemoryStore,
    state: Mutex<GateState>,
}

impl GateStore {
    fn new() -> Arc<Self> {
        Arc::new(GateStore {
            inner: MemoryStore::new(),
            state: Mutex::default(),
        })
    }

    fn state(&self) -> MutexGuard<'_, GateState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn open(&self) -> Vec<String> {
        self.state().open.clone()
    }

    fn issued(&self) -> Vec<String> {
        self.state().issued.clone()
    }

    fn release(&self, key: &str) {
        let wakers = {
            let mut state = self.state();
            assert!(
                state.open.iter().any(|open| open == key),
                "{key} is not in flight: {:?}",
                state.open
            );
            state.released.insert(key.to_string());
            std::mem::take(&mut state.wakers)
        };
        wakers.into_iter().for_each(Waker::wake);
    }

    fn fail(&self, key: &str, with: StoreError) {
        self.state().failures.insert(key.to_string(), with);
    }
}

/// A GET held by the gate. Dropping it takes it out of `open`.
struct Held<'a> {
    store: &'a GateStore,
    key: &'a str,
}

impl Future for Held<'_> {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut state = self.store.state();
        if state.released.remove(self.key) {
            return Poll::Ready(());
        }
        state.wakers.push(cx.waker().clone());
        Poll::Pending
    }
}

impl Drop for Held<'_> {
    fn drop(&mut self) {
        let mut state = self.store.state();
        let at = state.open.iter().position(|open| open == self.key);
        state.open.remove(at.expect("a held GET is open"));
    }
}

#[async_trait::async_trait]
impl ObjectStoreBackend for GateStore {
    async fn put(
        &self,
        key: &str,
        data: bytes::Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.inner.put(key, data, opts).await
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        {
            let mut state = self.state();
            state.issued.push(key.to_string());
            state.open.push(key.to_string());
            state.max_open = state.max_open.max(state.open.len());
        }
        Held { store: self, key }.await;
        {
            let mut state = self.state();
            if let Some(err) = state.failures.remove(key) {
                state.failed.push(key.to_string());
                return Err(err);
            }
        }
        let got = self.inner.get(key, range).await?;
        self.state().returned_bytes += got.data.len() as u64;
        Ok(got)
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.inner.head(key).await
    }

    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        self.inner.list(prefix, page).await
    }

    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        self.inner.list_delimited(prefix).await
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.inner.delete(key).await
    }

    fn capabilities(&self) -> Capabilities {
        Capabilities {
            multipart: false,
            ..self.inner.capabilities()
        }
    }
}

// ---------------------------------------------------------------------------
// The slice
// ---------------------------------------------------------------------------

/// A clock that stands still, so a slice report's times are all zero.
struct StillClock;

impl MonotonicClock for StillClock {
    fn now_nanos(&self) -> u64 {
        0
    }
}

struct Woken(AtomicBool);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }
}

type Frames = Vec<pb::FetchResponse>;

/// One slice run, polled only by [`Self::settle`].
struct Slice {
    run: Pin<Box<dyn Future<Output = Frames> + Send>>,
}

impl Slice {
    fn start(
        store: &Arc<GateStore>,
        config: EngineConfig,
        reads: &Reads,
        request: pb::FetchRequest,
        segments: &[SegmentRef],
    ) -> Self {
        let mut fetcher = SegmentFetcher::new(Arc::clone(store) as Arc<dyn ObjectStoreBackend>);
        if let Some(budget) = &reads.budget {
            fetcher = fetcher.with_memory_budget(Arc::clone(budget));
        }
        if reads.ranged {
            fetcher = fetcher.with_whole_object_threshold(0).with_suffix_len(64);
        }
        let service = SeriesFetchService::new(
            fetcher,
            Arc::new(SnapshotSegmentResolver::new(segments.to_vec())),
        )
        .with_engine_config(config)
        .with_monotonic_clock(Arc::new(StillClock));
        Slice {
            run: Box::pin(async move {
                let response = SeriesFetch::fetch(&service, tonic::Request::new(request))
                    .await
                    .expect("the fetch RPC answers");
                futures::StreamExt::collect::<Vec<_>>(response.into_inner())
                    .await
                    .into_iter()
                    .map(|frame| frame.expect("frame"))
                    .collect()
            }),
        }
    }

    /// Polls the slice until it ends or nothing has woken it, so every read it
    /// will start before the next release is in flight.
    fn settle(&mut self) -> Option<Frames> {
        loop {
            let woken = Arc::new(Woken(AtomicBool::new(false)));
            let waker = Waker::from(Arc::clone(&woken));
            match self.run.as_mut().poll(&mut Context::from_waker(&waker)) {
                Poll::Ready(frames) => return Some(frames),
                Poll::Pending if !woken.0.load(Ordering::SeqCst) => return None,
                Poll::Pending => {}
            }
        }
    }

    fn settle_pending(&mut self) {
        assert!(self.settle().is_none(), "the slice waits for the store");
    }
}

/// How a slice's fetcher reads.
#[derive(Default)]
struct Reads {
    budget: Option<Arc<MemoryBudget>>,
    /// Open a segment by its tail and read its catalog and pages apart.
    ranged: bool,
}

#[derive(Clone, Copy, Debug)]
enum EndOrder {
    FirstStartedFirst,
    LastStartedFirst,
}

/// Runs `slice` to its end, releasing one GET at a time.
fn finish(store: &GateStore, slice: &mut Slice, order: EndOrder) -> Frames {
    loop {
        if let Some(frames) = slice.settle() {
            return frames;
        }
        let open = store.open();
        let next = match order {
            EndOrder::FirstStartedFirst => open.first(),
            EndOrder::LastStartedFirst => open.last(),
        };
        store.release(next.expect("a pending slice has a GET in flight"));
    }
}

fn fanout(promql_fetch_fanout: usize) -> EngineConfig {
    EngineConfig {
        promql_fetch_fanout: Some(promql_fetch_fanout),
        ..EngineConfig::default()
    }
}

/// What one run of a slice left behind.
struct Run {
    frames: Frames,
    issued: Vec<String>,
    returned_bytes: u64,
    max_open: usize,
}

/// Runs `request` over a fresh copy of `corpus`.
fn run(
    corpus: &Corpus,
    config: EngineConfig,
    reads: &Reads,
    request: pb::FetchRequest,
    order: EndOrder,
) -> Run {
    let store = corpus.store();
    let mut slice = Slice::start(&store, config, reads, request, &corpus.segments);
    let frames = finish(&store, &mut slice, order);
    let state = store.state();
    assert_eq!(state.open, Vec::<String>::new());
    Run {
        frames,
        issued: state.issued.clone(),
        returned_bytes: state.returned_bytes,
        max_open: state.max_open,
    }
}

fn summary(frames: &[pb::FetchResponse]) -> &pb::Summary {
    match frames.last().and_then(|frame| frame.frame.as_ref()) {
        Some(Frame::Summary(summary)) => summary,
        other => panic!("the last frame is the summary, got {other:?}"),
    }
}

fn code(frames: &[pb::FetchResponse]) -> Code {
    summary(frames).status.as_ref().expect("status").code()
}

fn message(frames: &[pb::FetchResponse]) -> &str {
    &summary(frames).status.as_ref().expect("status").message
}

/// The GETs and the GET bytes the summary charges, asserted to be the ones its
/// slice report attributes to phases too.
fn spend(frames: &[pb::FetchResponse]) -> (u64, u64) {
    let summary = summary(frames);
    let accounting = summary.accounting.as_ref().expect("accounting");
    let charged = (accounting.s3_get_requests, accounting.s3_get_bytes);
    let phases = &summary.slice_report.as_ref().expect("report").phases;
    let reported = (
        phases.iter().map(|p| p.get_requests).sum(),
        phases.iter().map(|p| p.get_wire_bytes).sum(),
    );
    assert_eq!(charged, reported, "the report splits the whole spend");
    charged
}

/// The wire bytes of every frame. `peak_reserved_bytes` is cleared: it measures
/// how much was reserved at once, which is what a fan-out changes.
fn wire(frames: &[pb::FetchResponse]) -> Vec<Vec<u8>> {
    frames
        .iter()
        .cloned()
        .map(|mut frame| {
            if let Some(Frame::Summary(summary)) = &mut frame.frame {
                let report = summary.slice_report.as_mut().expect("report");
                report.peak_reserved_bytes = 0;
            }
            frame.encode_to_vec()
        })
        .collect()
}

// ---------------------------------------------------------------------------
// The corpus
// ---------------------------------------------------------------------------

#[derive(Default)]
struct Corpus {
    objects: Vec<(String, bytes::Bytes)>,
    segments: Vec<SegmentRef>,
}

fn key(index: usize) -> String {
    format!("seg/{index:02}.rseg")
}

fn keys(indexes: impl IntoIterator<Item = usize>) -> Vec<String> {
    indexes.into_iter().map(key).collect()
}

fn labels(metric: &str) -> LabelSet {
    LabelSet::new(vec![Label {
        name: "__name__".to_string(),
        value: metric.to_string(),
    }])
    .expect("valid labels")
}

fn series_id(metric: &str) -> SeriesId {
    SeriesId::compute(&TenantId::new("acme".to_string()), metric, &labels(metric))
        .expect("series id")
}

impl Corpus {
    /// A fresh gate over these objects.
    fn store(&self) -> Arc<GateStore> {
        let store = GateStore::new();
        for (key, bytes) in &self.objects {
            futures::executor::block_on(store.put(key, bytes.clone(), PutOptions::default()))
                .expect("put segment");
        }
        store
    }

    fn identity(&self) -> SegmentIdentity {
        let index = self.segments.len() as u64;
        SegmentIdentity {
            tenant_hash: TENANT.0,
            shard: 0,
            writer_id: Uuid::from_u128(u128::from(index) + 1).to_string(),
            writer_epoch: 1,
            writer_seq: index,
        }
    }

    fn push(&mut self, written: ravel_segment::WrittenSegment) {
        let index = self.segments.len();
        self.segments.push(SegmentRef {
            data_object_key: key(index),
            object_size: written.bytes.len() as u64,
            min_event_ts_ns: written.summary.min_event_ts_ns,
            max_event_ts_ns: written.summary.max_event_ts_ns,
            ingest_hour_bucket: 100,
            sample_count: written.summary.sample_count,
            series_count: written.summary.series_count,
            shard: 0,
            content_hash: written.summary.blake3,
            writer_id: Uuid::from_u128(index as u128 + 1),
            writer_epoch: 1,
            writer_seq: index as u64,
            created_unix_ns: 0,
            level: SegmentLevel::L0,
            segment_format_version: u32::from(ravel_segment::SegmentVersion::CURRENT.number()),
            declared_column_stats: Default::default(),
        });
        self.objects.push((key(index), written.bytes));
    }

    /// Adds a segment of scalar series, each with these values one second apart.
    fn scalar(&mut self, series: &[(&str, &[f64])]) -> &mut Self {
        let input = series
            .iter()
            .map(|(metric, values)| SeriesInput {
                series_id: series_id(metric),
                labels: labels(metric),
                samples: values
                    .iter()
                    .zip(1i64..)
                    .map(|(value, sec)| Sample {
                        ts_ns: sec * SEC,
                        value: *value,
                    })
                    .collect(),
            })
            .collect();
        let written = SegmentWriter::write(input, self.identity(), BOUNDS).expect("write");
        self.push(written);
        self
    }

    fn histogram(&mut self, metric: &str) -> &mut Self {
        let sample = |sec: i64, sum: f64, count: u64| HistogramSample {
            ts_ns: sec * SEC,
            value: HistogramValue {
                scale: 0,
                zero_threshold: 0.0,
                sum: Some(sum),
                custom_values: None,
                positive_spans: vec![HistogramSpan {
                    offset: 0,
                    length: 1,
                }],
                negative_spans: Vec::new(),
                counts: HistogramCounts::Int {
                    zero_count: 0,
                    count,
                    positive: vec![count],
                    negative: Vec::new(),
                },
                reset_hint: ResetHint::Unknown,
            },
        };
        let input = vec![SeriesInputV3 {
            series_id: series_id(metric),
            labels: labels(metric),
            value_kind: ValueKind::Histogram,
            values: SeriesValues::Histogram(vec![sample(1, -0.0, 1), sample(2, 2.5, 3)]),
        }];
        let written =
            SegmentWriter::write_histograms(input, self.identity(), BOUNDS).expect("write");
        self.push(written);
        self
    }

    /// `count` segments of one series each, `m00` in the first.
    fn one_series_each(count: usize, values: &[f64]) -> Self {
        let mut corpus = Corpus::default();
        for index in 0..count {
            corpus.scalar(&[(&format!("m{index:02}"), values)]);
        }
        corpus
    }

    fn uniform(count: usize) -> Self {
        Self::one_series_each(count, &[1.5, 2.5, 3.5])
    }

    /// Segments whose bytes are mostly a series the request does not select, so
    /// that an object's bytes outweigh what its decode reserves beside them.
    fn bulky(count: usize) -> Self {
        let mut corpus = Corpus::default();
        let bulk = raw_page_values(4096);
        for index in 0..count {
            corpus.scalar(&[
                (&format!("m{index:02}"), &[1.5, 2.5, 3.5]),
                ("other", &bulk),
            ]);
        }
        corpus
    }

    /// The bytes of the objects at `indexes`.
    fn bytes_of(&self, indexes: impl IntoIterator<Item = usize>) -> u64 {
        indexes
            .into_iter()
            .map(|index| self.segments[index].object_size)
            .sum()
    }

    /// Segments with unequal numbers of series and repeated ones, one with no
    /// series the request's matcher selects, and with `histogram` one holding a
    /// native histogram.
    fn mixed(histogram: bool) -> Self {
        let nan_payload = f64::from_bits(0x7ff8_0000_dead_beef);
        let mut corpus = Corpus::default();
        corpus
            .scalar(&[("m_a", &[1.0, 2.0]), ("m_b", &[3.0]), ("m_c", &[-0.0])])
            .scalar(&[("m_b", &[nan_payload, 0.0, 7.25])])
            .scalar(&[("other", &[9.0, 9.0])]);
        if histogram {
            corpus.histogram("m_h");
        }
        corpus
            .scalar(&[
                ("m_a", &[1.0, 5.0, 6.0]),
                ("m_c", &[0.0, 1e-300]),
                ("m_d", &[0.1, 0.2, 0.3, 0.4]),
                ("m_e", &[f64::INFINITY]),
            ])
            .scalar(&[("m_a", &[8.0]), ("other", &[1.0])])
            .scalar(&[("m_d", &[0.5])]);
        corpus
    }

    fn total_bytes(&self) -> u64 {
        self.bytes_of(0..self.segments.len())
    }

    fn request(&self) -> pb::FetchRequest {
        pb::FetchRequest {
            protocol_version: codec::PROTOCOL_VERSION,
            tenant_hash: TENANT.0.to_vec(),
            signal: codec::signal_to_u32(Signal::Metrics),
            scope: Some(pb::fetch_request::Scope::Pinned(pb::PinnedScope {
                segments: self
                    .segments
                    .iter()
                    .map(codec::encode_segment_identity)
                    .collect(),
            })),
            matchers: codec::encode_matchers(&[LabelMatcher {
                name: "__name__".to_string(),
                op: MatchOp::Ne,
                value: "other".to_string(),
            }]),
            ..pb::FetchRequest::default()
        }
    }
}

const BOUNDS: IngestBounds = IngestBounds {
    min_ingest_ts_ns: 0,
    max_ingest_ts_ns: 0,
};

fn with_byte_limit(mut request: pb::FetchRequest, max_bytes_scanned: u64) -> pb::FetchRequest {
    request.budgets = Some(pb::Budgets {
        max_bytes_scanned,
        ..pb::Budgets::default()
    });
    request
}

fn metric_of(frame: &pb::FetchResponse) -> String {
    let labels = match frame.frame.as_ref().expect("frame") {
        Frame::Series(series) => &series.labels,
        Frame::Hist(hist) => &hist.labels,
        Frame::PartialAggregate(partial) => &partial.labels,
        other => panic!("not a series frame: {other:?}"),
    };
    labels[0].value.clone()
}

// ---------------------------------------------------------------------------
// Reads in flight
// ---------------------------------------------------------------------------

/// Steps a slice of `corpus` under `config` through its reads in order and
/// asserts that exactly the next `expected` segments are in flight at each step.
fn assert_in_flight(corpus: &Corpus, config: EngineConfig, expected: usize) {
    let store = corpus.store();
    let count = corpus.segments.len();
    let mut slice = Slice::start(
        &store,
        config,
        &Reads::default(),
        corpus.request(),
        &corpus.segments,
    );
    for next in 0..count {
        slice.settle_pending();
        assert_eq!(
            store.open(),
            keys(next..count.min(next + expected)),
            "in flight once {next} segments are merged"
        );
        store.release(&key(next));
    }
    let frames = slice.settle().expect("every read was released");
    assert_eq!(code(&frames), Code::Ok);
    assert_eq!(store.issued(), keys(0..count), "one GET per segment");
    assert_eq!(store.state().max_open, expected);
}

#[test]
fn a_slice_reads_as_many_segments_at_once_as_its_fan_out() {
    let corpus = Corpus::uniform(16);
    assert_in_flight(&corpus, fanout(8), 8);
    assert_in_flight(&corpus, fanout(1), 1);
    assert_in_flight(&corpus, fanout(0), 1);
}

#[test]
fn a_slice_uses_the_fan_out_of_its_own_engine_config() {
    let corpus = Corpus::uniform(16);
    assert_in_flight(&corpus, fanout(3), 3);
    let legacy = EngineConfig {
        fetch_concurrency: 5,
        promql_fetch_fanout: None,
        ..EngineConfig::default()
    };
    assert_in_flight(&corpus, legacy, 5);
}

/// A finished segment that waits for an earlier one keeps its place, so decoded
/// segments do not pile up behind a slow one.
#[test]
fn a_finished_segment_keeps_its_place_until_it_is_merged() {
    let corpus = Corpus::uniform(16);
    let store = corpus.store();
    let mut slice = Slice::start(
        &store,
        fanout(4),
        &Reads::default(),
        corpus.request(),
        &corpus.segments,
    );
    slice.settle_pending();
    for finished in [3, 2, 1] {
        store.release(&key(finished));
        slice.settle_pending();
        assert_eq!(store.open(), keys(0..finished));
    }
    store.release(&key(0));
    slice.settle_pending();
    assert_eq!(store.open(), keys(4..8));
}

#[test]
fn dropping_a_slice_drops_its_reads_in_flight() {
    let corpus = Corpus::uniform(16);
    let store = corpus.store();
    let mut slice = Slice::start(
        &store,
        fanout(8),
        &Reads::default(),
        corpus.request(),
        &corpus.segments,
    );
    slice.settle_pending();
    assert_eq!(store.open(), keys(0..8));
    drop(slice);
    assert_eq!(store.open(), Vec::<String>::new());
    assert_eq!(store.issued(), keys(0..8));
}

// ---------------------------------------------------------------------------
// The same answer
// ---------------------------------------------------------------------------

/// Asserts that `request` is answered with the same wire bytes and the same
/// GETs at every fan-out, whichever reads end first, and returns the frames.
fn assert_same_at_every_fan_out(corpus: &Corpus, request: &pb::FetchRequest) -> Frames {
    for ranged in [false, true] {
        let reads = Reads {
            budget: None,
            ranged,
        };
        let one = run(
            corpus,
            fanout(1),
            &reads,
            request.clone(),
            EndOrder::FirstStartedFirst,
        );
        assert_eq!(one.max_open, 1);
        assert_eq!(
            spend(&one.frames),
            (one.issued.len() as u64, one.returned_bytes)
        );
        for width in [1, 2, 8, 64] {
            for order in [EndOrder::FirstStartedFirst, EndOrder::LastStartedFirst] {
                let wide = run(corpus, fanout(width), &reads, request.clone(), order);
                let case = format!("ranged {ranged}, fan-out {width}, {order:?}");
                assert_eq!(wide.max_open, width.min(corpus.segments.len()), "{case}");
                assert_eq!(wire(&wide.frames), wire(&one.frames), "{case}");
                assert_eq!(spend(&wide.frames), spend(&one.frames), "{case}");
                let (mut a, mut b) = (wide.issued, one.issued.clone());
                a.sort();
                b.sort();
                assert_eq!(a, b, "{case}: the GETs per segment");
            }
        }
        if ranged {
            assert!(one.issued.len() > corpus.segments.len());
            return one.frames;
        }
    }
    unreachable!("the ranged pass returns")
}

#[test]
fn raw_frames_are_the_same_at_every_fan_out() {
    let corpus = Corpus::mixed(true);
    let frames = assert_same_at_every_fan_out(&corpus, &corpus.request());
    assert_eq!(code(&frames), Code::Ok);
    // Segment order, then the histograms: written out here so that the fan-out
    // of one is held to it too.
    let (last, series) = frames.split_last().expect("frames");
    assert!(matches!(last.frame, Some(Frame::Summary(_))));
    let mut by_segment: Vec<Vec<String>> = Vec::new();
    let mut names = series.iter().map(metric_of);
    for count in [3, 1, 4, 1, 1, 1] {
        let mut segment: Vec<String> = names.by_ref().take(count).collect();
        segment.sort();
        by_segment.push(segment);
    }
    assert_eq!(names.next(), None);
    assert_eq!(
        by_segment,
        [
            vec!["m_a", "m_b", "m_c"],
            vec!["m_b"],
            vec!["m_a", "m_c", "m_d", "m_e"],
            vec!["m_a"],
            vec!["m_d"],
            vec!["m_h"],
        ]
    );
    let Some(Frame::Series(m_b)) = &series[3].frame else {
        panic!("a scalar series, got {:?}", series[3]);
    };
    assert_eq!(
        m_b.runs[0].value_bits,
        [0x7ff8_0000_dead_beef, 0, 7.25f64.to_bits()]
    );
}

#[test]
fn partial_aggregates_are_the_same_at_every_fan_out() {
    let want = pb::PartialAggregateRequest {
        want_count: true,
        want_min: true,
        want_max: true,
        reduce_start_ns: None,
        reduce_end_ns: None,
    };
    let corpus = Corpus::mixed(false);
    let mut request = corpus.request();
    request.partial_aggregate = Some(want);
    let frames = assert_same_at_every_fan_out(&corpus, &request);
    assert_eq!(code(&frames), Code::Ok);
    let mut names: Vec<String> = frames[..frames.len() - 1].iter().map(metric_of).collect();
    names.sort();
    assert_eq!(names, ["m_a", "m_b", "m_c", "m_d", "m_e"]);

    let corpus = Corpus::mixed(true);
    let mut request = corpus.request();
    request.partial_aggregate = Some(want);
    let frames = assert_same_at_every_fan_out(&corpus, &request);
    assert_eq!(code(&frames), Code::Unsupported, "a histogram has none");
}

#[test]
fn an_erasure_predicate_gives_the_same_frames_at_every_fan_out() {
    let corpus = Corpus::mixed(true);
    let mut request = corpus.request();
    request.erasure = codec::encode_erasure(&[
        ErasurePredicate::windowless(vec![("__name__".to_string(), "m_b".to_string())]),
        ErasurePredicate::new(
            vec![("__name__".to_string(), "m_a".to_string())],
            SEC,
            2 * SEC,
        ),
    ]);
    let frames = assert_same_at_every_fan_out(&corpus, &request);
    let samples: BTreeMap<String, usize> =
        frames[..frames.len() - 1]
            .iter()
            .fold(BTreeMap::new(), |mut samples, frame| {
                if let Some(Frame::Series(series)) = &frame.frame {
                    *samples.entry(metric_of(frame)).or_default() += series
                        .runs
                        .iter()
                        .map(|r| r.value_bits.len())
                        .sum::<usize>();
                }
                samples
            });
    // Of the six samples of `m_a`, the three at 1 s are erased.
    let expected = [("m_a", 3), ("m_c", 3), ("m_d", 5), ("m_e", 1)];
    assert_eq!(
        samples,
        expected.map(|(name, n)| (name.to_string(), n)).into()
    );
}

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

/// Values no f64 encoding shrinks, so their page is stored raw and counted in
/// the summary's page counters.
fn raw_page_values(count: u64) -> Vec<f64> {
    (0..count)
        .map(|n| f64::from_bits(mixed_bits(n) & !(0x7ff << 52) | (0x3ff << 52)))
        .collect()
}

/// A fixed pseudo-random word for `n` (splitmix64).
fn mixed_bits(n: u64) -> u64 {
    let mut z = n.wrapping_add(1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

#[test]
fn the_first_failing_segment_in_order_decides_and_the_spend_is_what_was_issued() {
    let values = raw_page_values(64);
    let corpus = Corpus::one_series_each(16, &values);
    let store = corpus.store();
    store.fail(&key(2), StoreError::Transient("the earlier one".into()));
    store.fail(&key(5), StoreError::NotFound);
    let mut slice = Slice::start(
        &store,
        fanout(8),
        &Reads::default(),
        corpus.request(),
        &corpus.segments,
    );
    slice.settle_pending();
    store.release(&key(5));
    slice.settle_pending();
    assert_eq!(store.state().failed, keys([5]), "the later one fails first");
    store.release(&key(0));
    store.release(&key(1));
    slice.settle_pending();
    assert_eq!(store.open(), keys([2, 3, 4, 6, 7, 8, 9]));
    store.release(&key(2));
    let frames = slice.settle().expect("the slice fails");

    assert_eq!(store.state().failed, keys([5, 2]));
    assert_eq!(code(&frames), Code::Unavailable);
    assert!(
        message(&frames).contains(&key(2)) && message(&frames).contains("the earlier one"),
        "{}",
        message(&frames)
    );
    assert_eq!(frames.len(), 1, "no series of a failed slice");
    // Ten GETs were issued: two merged, two failed, six dropped in flight.
    assert_eq!(store.issued(), keys(0..10));
    assert_eq!(store.open(), Vec::<String>::new());
    let returned = corpus.bytes_of([0, 1]);
    assert_eq!(store.state().returned_bytes, returned);
    assert_eq!(spend(&frames), (10, returned));
    // The page counters are those of the two merged segments.
    let merged = Corpus::one_series_each(2, &values);
    let merged = run(
        &merged,
        fanout(1),
        &Reads::default(),
        merged.request(),
        EndOrder::FirstStartedFirst,
    );
    assert_eq!(summary(&merged.frames).raw_f64_pages, 2);
    assert_eq!(summary(&frames).raw_f64_pages, 2);
    assert_eq!(
        summary(&frames).raw_f64_bytes,
        summary(&merged.frames).raw_f64_bytes
    );
}

// ---------------------------------------------------------------------------
// The byte limit
// ---------------------------------------------------------------------------

#[test]
fn the_byte_limit_admits_a_slice_of_exactly_the_limit_and_refuses_one_over_it() {
    let corpus = Corpus::mixed(true);
    let total = corpus.total_bytes();
    for width in [1, 8] {
        for order in [EndOrder::FirstStartedFirst, EndOrder::LastStartedFirst] {
            let reads = Reads::default();
            let request = with_byte_limit(corpus.request(), total);
            let at = run(&corpus, fanout(width), &reads, request, order);
            assert_eq!(code(&at.frames), Code::Ok, "fan-out {width}, {order:?}");
            assert_eq!(spend(&at.frames).1, total);

            let request = with_byte_limit(corpus.request(), total - 1);
            let over = run(&corpus, fanout(width), &reads, request, order);
            assert_eq!(code(&over.frames), Code::BudgetExceeded);
            assert_eq!(over.frames.len(), 1);
            assert!(
                message(&over.frames).contains(&format!("{}", total - 1)),
                "{}",
                message(&over.frames)
            );
            assert_eq!(
                spend(&over.frames),
                (over.issued.len() as u64, over.returned_bytes)
            );
        }
    }
}

/// The counter holds the segments in flight, so the limit can trip at the first
/// merged segment; what is in flight then is dropped and its GETs are charged.
#[test]
fn a_slice_over_its_byte_limit_is_refused_early_and_charged_for_reads_in_flight() {
    let corpus = Corpus::uniform(16);
    let store = corpus.store();
    let mut slice = Slice::start(
        &store,
        fanout(8),
        &Reads::default(),
        with_byte_limit(corpus.request(), corpus.bytes_of([6, 7])),
        &corpus.segments,
    );
    slice.settle_pending();
    for finished in [7, 6] {
        store.release(&key(finished));
        slice.settle_pending();
    }
    store.release(&key(0));
    let frames = slice.settle().expect("the slice is refused");
    assert_eq!(code(&frames), Code::BudgetExceeded);
    assert_eq!(store.issued(), keys(0..8));
    assert_eq!(store.open(), Vec::<String>::new());
    assert_eq!(spend(&frames), (8, corpus.bytes_of([0, 6, 7])));
}

// ---------------------------------------------------------------------------
// Memory
// ---------------------------------------------------------------------------

fn budgeted(limit: u64, ranged: bool) -> (Arc<MemoryBudget>, Reads) {
    let budget = Arc::new(MemoryBudget::new(limit));
    let reads = Reads {
        budget: Some(Arc::clone(&budget)),
        ranged,
    };
    (budget, reads)
}

/// The smallest memory budget `corpus` is read under one segment at a time.
fn room_for_one(corpus: &Corpus, ranged: bool) -> u64 {
    let answers = |limit: u64| {
        let (_, reads) = budgeted(limit, ranged);
        let order = EndOrder::FirstStartedFirst;
        let run = run(corpus, fanout(1), &reads, corpus.request(), order);
        code(&run.frames) == Code::Ok
    };
    let (mut refused, mut fits) = (0u64, 1u64 << 24);
    assert!(answers(fits));
    while fits - refused > 1 {
        let middle = refused + (fits - refused) / 2;
        if answers(middle) {
            fits = middle;
        } else {
            refused = middle;
        }
    }
    fits
}

/// The budget refuses a reservation that does not fit, without waiting. With
/// room for one segment every other read of the first fan-out is refused before
/// its GET, and the slice still answers as at a fan-out of one.
#[test]
fn a_memory_budget_with_room_for_one_segment_answers_at_a_fan_out_of_eight() {
    let corpus = Corpus::bulky(16);
    let limit = room_for_one(&corpus, false);
    let order = EndOrder::FirstStartedFirst;
    let (one_budget, reads) = budgeted(limit, false);
    let one = run(&corpus, fanout(1), &reads, corpus.request(), order);
    assert_eq!(one_budget.accounted_refusals(), 0);

    let (budget, reads) = budgeted(limit, false);
    let wide = run(&corpus, fanout(8), &reads, corpus.request(), order);
    assert_eq!(code(&wide.frames), Code::Ok, "{}", message(&wide.frames));
    assert!(budget.accounted_refusals() >= 7, "the reads were refused");
    assert_eq!(budget.reserved(), 0);
    assert_eq!(wide.max_open, 1);
    let segments: BTreeSet<String> = wide.issued.iter().cloned().collect();
    assert_eq!(wide.issued.len(), 16, "a refused segment issued no GET");
    assert_eq!(segments, keys(0..16).into_iter().collect());
    let series = |run: &Run| wire(&run.frames)[..run.frames.len() - 1].to_vec();
    assert_eq!(series(&wide), series(&one));
    assert_eq!(spend(&wide.frames), spend(&one.frames));

    let (_, reads) = budgeted(limit - 1, false);
    let refused = run(&corpus, fanout(8), &reads, corpus.request(), order);
    assert_eq!(code(&refused.frames), Code::BudgetExceeded);
}

/// A refused segment is read again only once the reads in flight have ended, and
/// every segment after it is read alone.
#[test]
fn a_refused_segment_is_read_alone_after_the_reads_in_flight() {
    let corpus = Corpus::bulky(16);
    let store = corpus.store();
    // Room for one segment's whole read beside the bytes of one more object.
    let sizes = || corpus.segments.iter().map(|seg| seg.object_size);
    let limit = room_for_one(&corpus, false) + sizes().max().expect("segments");
    assert!(limit < 3 * sizes().min().expect("segments"), "{limit}");
    let (budget, reads) = budgeted(limit, false);
    let mut slice = Slice::start(
        &store,
        fanout(8),
        &reads,
        corpus.request(),
        &corpus.segments,
    );
    slice.settle_pending();
    assert_eq!(store.open(), keys([0, 1]), "the rest are refused");
    store.release(&key(0));
    slice.settle_pending();
    assert_eq!(
        store.open(),
        keys([1, 8]),
        "the freed room goes to the next"
    );
    store.release(&key(1));
    slice.settle_pending();
    // Segment 2 is next and was refused. Nothing starts until 8 and 9 end.
    assert_eq!(store.open(), keys([8, 9]));
    store.release(&key(9));
    slice.settle_pending();
    assert_eq!(store.open(), keys([8]));
    store.release(&key(8));
    for alone in [2, 3, 4, 5, 6, 7, 10, 11, 12, 13, 14, 15] {
        slice.settle_pending();
        assert_eq!(store.open(), keys([alone]));
        store.release(&key(alone));
    }
    let frames = slice.settle().expect("every read was released");
    assert_eq!(code(&frames), Code::Ok);
    let names: Vec<String> = frames[..16].iter().map(metric_of).collect();
    let expected: Vec<String> = (0..16).map(|n| format!("m{n:02}")).collect();
    assert_eq!(names, expected);
    assert_eq!(spend(&frames), (16, corpus.total_bytes()));
    assert_eq!(budget.reserved(), 0);
}

/// A segment refused after its first GET repeats that GET, and the slice is
/// charged for both.
#[test]
fn a_second_read_is_charged_to_the_slice() {
    let corpus = Corpus::uniform(16);
    let limit = room_for_one(&corpus, true);
    let order = EndOrder::LastStartedFirst;
    let (_, reads) = budgeted(limit, true);
    let one = run(&corpus, fanout(1), &reads, corpus.request(), order);
    let (budget, reads) = budgeted(limit, true);
    let wide = run(&corpus, fanout(8), &reads, corpus.request(), order);
    assert_eq!(code(&wide.frames), Code::Ok, "{}", message(&wide.frames));
    assert!(budget.accounted_refusals() > 0);
    assert!(wide.issued.len() > one.issued.len(), "GETs were repeated");
    assert_eq!(
        spend(&wide.frames),
        (wide.issued.len() as u64, wide.returned_bytes)
    );
    let series = |run: &Run| wire(&run.frames)[..run.frames.len() - 1].to_vec();
    assert_eq!(series(&wide), series(&one));
}

/// A slice of one segment has nothing to read beside it, so a refusal is final.
#[test]
fn a_refused_slice_of_one_segment_is_not_read_twice() {
    let corpus = Corpus::uniform(1);
    let (budget, reads) = budgeted(corpus.segments[0].object_size - 1, false);
    let order = EndOrder::FirstStartedFirst;
    let refused = run(&corpus, fanout(8), &reads, corpus.request(), order);
    assert_eq!(code(&refused.frames), Code::BudgetExceeded);
    assert_eq!(budget.accounted_refusals(), 1);
}
