//! ADR-5698 decisions 3 to 5 on the metrics write path: delta-temporality
//! points are refused while the `rseg` version in force is below 8, stored under
//! their own value kinds from 8, kept apart from cumulative points of the same
//! series inside one buffer, and counted when two values share a timestamp.
//!
//! Only direct callers of the router reach the refusals: `ravel-server` asks
//! [`IngestRouter::check_delta`] before it normalizes a request, and its
//! normalizers produce a delta point only when that admits it.
#![allow(clippy::expect_used)]

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use common::{TestClock, build_labels, tenant};
use ravel_catalog::compat::{
    COMPAT_KEY, COMPAT_VIEW_HORIZON_NS, FAMILY_RLOG, FAMILY_RSEG, FAMILY_RSPAN, activate_family,
    create_compat,
};
use ravel_catalog::{AbsentPolicy, CompatClock, CompatKeys, CompatView, validate_or_adopt};
use ravel_ingest::{
    AckedLossCause, DeltaRefusal, FormatFamily, IngestByteBudget, IngestByteBudgetLimit,
    IngestCompatPolicy, IngestConfig, IngestExemplar, IngestPoint, IngestRouter, IngestValue,
    PendingAckBudget, WriteError, WriteMode,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions, list_all};
use ravel_proto::sys::v1 as sysproto;
use ravel_segment::merge::histogram_sort_key;
use ravel_segment::{
    ExemplarRecord, HistogramCounts, HistogramSample, HistogramSpan, HistogramValue, ReaderLimits,
    ResetHint, ValueKind,
};
use ravel_types::{Exemplar, METRIC_NAME_LABEL, Sample, SeriesId, Signal, TenantId};

const BASE_NS: i64 = 1_700_000_000_000_000_000;
const ACK_DEADLINE: Duration = Duration::from_secs(60);

struct FixedCompatClock;

impl CompatClock for FixedCompatClock {
    fn now_unix_ns(&self) -> i64 {
        BASE_NS
    }
}

/// A store with `acme` provisioned and a `sys/compat` that names `rseg` 7.
struct Rig {
    store: Arc<dyn ObjectStoreBackend>,
    keys: CompatKeys,
    acme: TenantId,
}

impl Rig {
    async fn at_rseg_7() -> Rig {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let acme = tenant("acme");
        validate_or_adopt(
            store.as_ref(),
            &acme.hash(),
            Signal::Metrics,
            1,
            BASE_NS,
            AbsentPolicy::CreateFromConfig,
        )
        .await
        .expect("provision");
        let keys = CompatKeys::from_file_keys(&[[3; 32]]).expect("one key");
        let families = [
            (FAMILY_RSEG, 7),
            (FAMILY_RLOG, FormatFamily::Rlog.writable_version()),
            (FAMILY_RSPAN, FormatFamily::Rspan.writable_version()),
        ]
        .map(|(name, version)| sysproto::CompatFamily {
            family: name.to_string(),
            active_write_version: version,
            ..Default::default()
        });
        create_compat(
            store.as_ref(),
            &keys,
            sysproto::CompatRecord {
                compat_epoch: 1,
                families: families.into(),
                ..Default::default()
            },
        )
        .await
        .expect("create sys/compat");
        Rig { store, keys, acme }
    }

    async fn at_rseg_8() -> Rig {
        let rig = Rig::at_rseg_7().await;
        rig.activate_rseg_8().await;
        rig
    }

    async fn activate_rseg_8(&self) {
        activate_family(
            self.store.as_ref(),
            &self.keys,
            FAMILY_RSEG,
            8,
            "test",
            BASE_NS,
        )
        .await
        .expect("activate rseg 8");
    }

    /// A view that has read `sys/compat` as it stands now.
    async fn view(&self) -> CompatView {
        let view = CompatView::new(
            Arc::clone(&self.store),
            self.keys.clone(),
            Arc::new(FixedCompatClock),
        );
        view.refresh().await.expect("read sys/compat");
        view
    }

    /// One shard that flushes only on [`WriteMode::StrictArrival`] or
    /// `flush_all`, with no activation policy.
    fn router_without_policy(&self) -> IngestRouter {
        IngestRouter::new(
            IngestConfig {
                shard_count: 1,
                max_flush_delay: Duration::from_secs(3600),
                max_flush_delay_idle: Duration::from_secs(3600),
                flush_tick: Duration::from_millis(10),
                ..IngestConfig::default()
            },
            Arc::clone(&self.store),
            Signal::Metrics,
            TestClock::new(BASE_NS),
            Arc::new(PendingAckBudget::new(0)),
        )
    }

    /// [`Self::router_without_policy`] following a fresh view.
    async fn router(&self) -> IngestRouter {
        let view = self.view().await;
        with_view(self.router_without_policy(), view)
    }

    async fn write(
        &self,
        router: &IngestRouter,
        points: Vec<IngestPoint>,
        mode: WriteMode,
    ) -> Result<(), WriteError> {
        router
            .write_values(self.acme.clone(), points, mode, ACK_DEADLINE)
            .await
            .map(|_| ())
    }

    fn point(&self, metric: &str, value: IngestValue) -> IngestPoint {
        let labels = build_labels(&[(METRIC_NAME_LABEL, metric)]);
        IngestPoint {
            series_id: SeriesId::compute(&self.acme, metric, &labels).expect("series id"),
            labels: Arc::new(labels),
            value,
        }
    }

    /// Every stored data object, whether or not a commit record names it.
    async fn data_objects(&self) -> Vec<Object> {
        let mut objects = Vec::new();
        for meta in list_all(self.store.as_ref(), "t/").await.expect("list") {
            if meta.key.contains("/l0/") {
                let bytes = self
                    .store
                    .get(&meta.key, GetRange::Full)
                    .await
                    .expect("get data object")
                    .data;
                objects.push(decode(&bytes));
            }
        }
        objects
    }

    /// The sample count of every commit record.
    async fn committed_samples(&self) -> Vec<u64> {
        let mut counts = Vec::new();
        for meta in list_all(self.store.as_ref(), "t/").await.expect("list") {
            if meta.key.contains("/c/") {
                let raw = self
                    .store
                    .get(&meta.key, GetRange::Full)
                    .await
                    .expect("get commit record")
                    .data;
                counts.push(
                    ravel_commit::record::decode(&raw)
                        .expect("decode commit record")
                        .sample_count,
                );
            }
        }
        counts
    }
}

fn with_view(router: IngestRouter, view: CompatView) -> IngestRouter {
    router
        .with_compat_policy(Some(Arc::new(IngestCompatPolicy::new(
            view,
            Arc::new(FixedCompatClock),
        ))))
        .expect("no publish bound")
}

fn sample(ts_ns: i64, value: f64) -> Sample {
    Sample { ts_ns, value }
}

fn histogram(ts_ns: i64, sum: f64, reset_hint: ResetHint) -> HistogramSample {
    HistogramSample {
        ts_ns,
        value: HistogramValue {
            scale: 2,
            zero_threshold: 1e-9,
            sum: Some(sum),
            custom_values: None,
            positive_spans: vec![HistogramSpan {
                offset: 0,
                length: 3,
            }],
            negative_spans: vec![],
            counts: HistogramCounts::Int {
                zero_count: 1,
                count: 7,
                positive: vec![2, 3, 1],
                negative: vec![],
            },
            reset_hint,
        },
    }
}

/// RSEG section kinds (docs/segment-format.md).
const STRING_DICT: u32 = 1;
const EXEMPLARS: u32 = 10;

/// One decoded data object: its RSEG version, each series' id, kind and
/// samples, and its exemplars.
#[derive(Debug)]
struct Object {
    version: u16,
    series: Vec<(SeriesId, ValueKind, Samples)>,
    exemplars: Vec<ExemplarRecord>,
}

#[derive(Debug)]
enum Samples {
    /// `(timestamp, value bits)` in stored order.
    Scalar(Vec<(i64, u64)>),
    Histogram(Vec<HistogramSample>),
}

impl Object {
    fn kinds(&self) -> Vec<ValueKind> {
        self.series.iter().map(|(_, kind, _)| *kind).collect()
    }
}

fn decode(bytes: &[u8]) -> Object {
    let limits = ReaderLimits::default();
    let loc = ravel_segment::open_from_full(bytes, limits).expect("open segment");
    let entries = ravel_segment::decode_catalog_v5(&loc.footer, loc.version, bytes, limits)
        .expect("decode catalog");
    let refs: Vec<_> = entries.iter().collect();
    let ranges = ravel_segment::plan_ranges_v4(&loc.footer, &refs).expect("plan ranges");
    let slice = |(offset, len): (u64, u64)| &bytes[offset as usize..(offset + len) as usize];
    let series = entries
        .iter()
        .map(|entry| {
            let id = entry.entry.series_id;
            assert_eq!(entry.runs.len(), 1, "an L0 object holds one run per series");
            let run = &entry.runs[0];
            let range = ranges
                .iter()
                .find(|r| r.series_id == id)
                .expect("planned range");
            let samples = if entry.entry.value_kind.is_histogram() {
                Samples::Histogram(
                    ravel_segment::decode_run_histogram_pages(
                        &id,
                        run,
                        slice(range.ts_range),
                        slice(range.hist_range),
                        limits,
                    )
                    .expect("decode histogram page"),
                )
            } else {
                let (mut scratch, mut ts, mut values) = (Vec::new(), Vec::new(), Vec::new());
                ravel_segment::decode_run_pages_soa(
                    &id,
                    run,
                    slice(range.ts_range),
                    slice(range.val_range),
                    limits,
                    &mut scratch,
                    &mut ts,
                    &mut values,
                )
                .expect("decode scalar page");
                Samples::Scalar(
                    ts.into_iter()
                        .zip(values.into_iter().map(f64::to_bits))
                        .collect(),
                )
            };
            (id, entry.entry.value_kind, samples)
        })
        .collect();
    let section = |kind: u32| {
        let found = loc.footer.sections.iter().find(|s| s.kind == kind)?;
        Some(slice((found.offset, found.len)))
    };
    let exemplars = section(EXEMPLARS).map_or_else(Vec::new, |stored| {
        let strings = section(STRING_DICT).expect("exemplars come with a string dictionary");
        ravel_segment::decode_exemplars_section(&loc.footer, strings, stored, limits)
            .expect("decode exemplars")
    });
    Object {
        version: loc.version,
        series,
        exemplars,
    }
}

#[tokio::test]
async fn delta_series_flushes_as_value_kind_two_under_rseg_8() {
    let rig = Rig::at_rseg_8().await;
    let router = rig.router().await;
    let points = [(BASE_NS, 1.5), (BASE_NS + 10, -0.0), (BASE_NS + 20, 7.25)];
    let batch = points
        .iter()
        .map(|&(ts, v)| rig.point("requests", IngestValue::DeltaScalar(sample(ts, v))))
        .collect();
    rig.write(&router, batch, WriteMode::StrictArrival)
        .await
        .expect("rseg 8 is active");

    let objects = rig.data_objects().await;
    assert_eq!(objects.len(), 1);
    assert_eq!(objects[0].version, 8);
    assert_eq!(objects[0].series.len(), 1);
    let (id, kind, samples) = &objects[0].series[0];
    assert_eq!(
        *id,
        rig.point("requests", IngestValue::DeltaScalar(sample(0, 0.0)))
            .series_id
    );
    assert_eq!(*kind, ValueKind::DeltaScalar);
    assert_eq!(kind.to_byte(), 2);
    let Samples::Scalar(stored) = samples else {
        panic!("a delta scalar is stored in scalar pages: {samples:?}");
    };
    assert_eq!(*stored, points.map(|(ts, v)| (ts, v.to_bits())));
    assert_eq!(rig.committed_samples().await, [3]);
    router.shutdown().await;
}

#[tokio::test]
async fn an_exemplar_of_a_delta_series_is_stored_with_it() {
    let rig = Rig::at_rseg_8().await;
    let router = rig.router().await;
    let point = rig.point("requests", IngestValue::DeltaScalar(sample(BASE_NS, 1.5)));
    let exemplar = IngestExemplar {
        series_id: point.series_id,
        exemplar: Exemplar {
            ts_ns: BASE_NS,
            value_bits: 0.25f64.to_bits(),
            trace_id: [7; 16],
            span_id: [9; 8],
            filtered_attributes: vec![],
        },
    };
    router
        .write_values_with_exemplars(
            rig.acme.clone(),
            vec![point],
            vec![exemplar],
            WriteMode::StrictArrival,
            ACK_DEADLINE,
        )
        .await
        .expect("rseg 8 is active");

    let objects = rig.data_objects().await;
    assert_eq!(objects.len(), 1);
    assert_eq!(objects[0].kinds(), [ValueKind::DeltaScalar]);
    let [stored] = objects[0].exemplars.as_slice() else {
        panic!("one exemplar is stored: {:?}", objects[0].exemplars);
    };
    assert_eq!(stored.series_index, 0);
    assert_eq!(stored.ts_ns, BASE_NS);
    assert_eq!(stored.value.to_bits(), 0.25f64.to_bits());
    assert_eq!((stored.trace_id, stored.span_id), ([7; 16], [9; 8]));
    router.shutdown().await;
}

/// The point carries `reset_hint` Yes and is stored with GAUGE; every other
/// field is stored bit for bit. A cumulative histogram beside it keeps its own
/// hint.
#[tokio::test]
async fn delta_histogram_flushes_as_value_kind_three_under_rseg_8() {
    let rig = Rig::at_rseg_8().await;
    let router = rig.router().await;
    let sums = [(BASE_NS, 42.5), (BASE_NS + 10, 0.1 + 0.2)];
    let mut batch: Vec<_> = sums
        .iter()
        .map(|&(ts, sum)| {
            rig.point(
                "latency",
                IngestValue::DeltaHistogram(histogram(ts, sum, ResetHint::Yes)),
            )
        })
        .collect();
    batch.push(rig.point(
        "cumulative_latency",
        IngestValue::Histogram(histogram(BASE_NS, 9.0, ResetHint::Yes)),
    ));
    rig.write(&router, batch, WriteMode::StrictArrival)
        .await
        .expect("rseg 8 is active");

    let objects = rig.data_objects().await;
    assert_eq!(objects.len(), 1);
    assert_eq!(objects[0].version, 8);
    assert_eq!(objects[0].series.len(), 2);
    let delta_id = rig
        .point("latency", IngestValue::DeltaScalar(sample(0, 0.0)))
        .series_id;
    for (id, kind, samples) in &objects[0].series {
        let Samples::Histogram(stored) = samples else {
            panic!("a histogram kind is stored in histogram pages: {samples:?}");
        };
        let want = if *id == delta_id {
            assert_eq!(*kind, ValueKind::DeltaHistogram);
            assert_eq!(kind.to_byte(), 3);
            sums.map(|(ts, sum)| histogram(ts, sum, ResetHint::Gauge))
                .to_vec()
        } else {
            assert_eq!(*kind, ValueKind::Histogram);
            vec![histogram(BASE_NS, 9.0, ResetHint::Yes)]
        };
        let keyed = |samples: &[HistogramSample]| -> Vec<_> {
            samples
                .iter()
                .map(|s| (s.ts_ns, histogram_sort_key(&s.value)))
                .collect()
        };
        assert_eq!(keyed(stored), keyed(&want));
    }
    router.shutdown().await;
}

/// The batch every gate test sends: one cumulative point beside one delta
/// point of another series, so a gate that looks at the first point only, or
/// drops just the delta rows, is told from one that refuses the batch.
fn mixed_batch(rig: &Rig) -> Vec<IngestPoint> {
    vec![
        rig.point("memory", IngestValue::Scalar(sample(BASE_NS, 1.0))),
        rig.point("requests", IngestValue::DeltaScalar(sample(BASE_NS, 2.0))),
    ]
}

/// The refused [`mixed_batch`] left nothing buffered: the store is empty, and 5
/// cumulative points of the series the refused delta point named commit as
/// exactly 5 samples of kind 0.
async fn assert_nothing_was_buffered(rig: &Rig, router: &IngestRouter) {
    assert_eq!(router.metrics().snapshot().buffered_points_total, 0);
    router.flush_all().await;
    assert_eq!(rig.data_objects().await.len(), 0);
    assert_eq!(rig.committed_samples().await, [0u64; 0]);

    let follow_up = (0..5)
        .map(|i| rig.point("requests", IngestValue::Scalar(sample(BASE_NS + i, 3.0))))
        .collect();
    rig.write(router, follow_up, WriteMode::StrictArrival)
        .await
        .expect("cumulative points are accepted");
    assert_eq!(rig.committed_samples().await, [5]);
    let objects = rig.data_objects().await;
    assert_eq!(objects.len(), 1);
    assert_eq!(objects[0].version, 7);
    assert_eq!(objects[0].kinds(), [ValueKind::Scalar]);
}

#[tokio::test]
async fn delta_point_is_refused_while_rseg_active_is_7_and_writes_no_object() {
    for mode in [
        WriteMode::Buffered,
        WriteMode::Strict,
        WriteMode::StrictArrival,
    ] {
        let rig = Rig::at_rseg_7().await;
        let router = rig.router().await;
        let err = rig
            .write(&router, mixed_batch(&rig), mode)
            .await
            .expect_err("rseg 8 is not active");
        assert!(
            matches!(
                err,
                WriteError::DeltaRefused(DeltaRefusal::RsegNotActive { active: 7 })
            ),
            "{mode:?}: {err:?}"
        );
        assert!(!err.is_retryable());
        assert!(err.is_client_error());

        let histogram = IngestValue::DeltaHistogram(histogram(BASE_NS, 1.0, ResetHint::Gauge));
        let err = rig
            .write(&router, vec![rig.point("latency", histogram)], mode)
            .await
            .expect_err("a delta histogram is a delta point");
        assert!(matches!(err, WriteError::DeltaRefused(_)), "{err:?}");

        assert_nothing_was_buffered(&rig, &router).await;
        router.shutdown().await;
    }
}

/// With no policy the process writes its built-in version 7, so the same batch
/// is refused with the other cause and another message.
#[tokio::test]
async fn delta_point_is_refused_without_a_compat_policy() {
    let rig = Rig::at_rseg_7().await;
    let router = rig.router_without_policy();
    let err = rig
        .write(&router, mixed_batch(&rig), WriteMode::Buffered)
        .await
        .expect_err("no policy, so rseg 7 is written");
    assert!(
        matches!(
            err,
            WriteError::DeltaRefused(DeltaRefusal::NoActivationPolicy { writes: 7 })
        ),
        "{err:?}"
    );
    assert!(!err.is_retryable());
    assert_eq!(
        err.to_string(),
        "delta-temporality points need rseg version 8, which is not active: this process has no \
         format activation policy and writes its built-in rseg version 7"
    );
    assert_nothing_was_buffered(&rig, &router).await;
    router.shutdown().await;
}

/// One store and one router: the batch refused under rseg 7 is accepted once
/// the router's view has read the activation.
#[tokio::test]
async fn activating_rseg_8_admits_the_same_batch() {
    let rig = Rig::at_rseg_7().await;
    let view = rig.view().await;
    let router = with_view(rig.router_without_policy(), view.clone());
    let err = rig
        .write(&router, mixed_batch(&rig), WriteMode::StrictArrival)
        .await
        .expect_err("rseg 8 is not active");
    assert_eq!(
        err.to_string(),
        "delta-temporality points need rseg version 8, which is not active: the active rseg \
         version is 7"
    );
    assert_eq!(rig.data_objects().await.len(), 0);

    rig.activate_rseg_8().await;
    view.refresh().await.expect("read sys/compat");
    rig.write(&router, mixed_batch(&rig), WriteMode::StrictArrival)
        .await
        .expect("rseg 8 is active");
    let objects = rig.data_objects().await;
    assert_eq!(objects.len(), 1);
    assert_eq!(objects[0].version, 8);
    let mut kinds = objects[0].kinds();
    kinds.sort_unstable();
    assert_eq!(kinds, [ValueKind::Scalar, ValueKind::DeltaScalar]);
    assert_eq!(rig.committed_samples().await, [2]);
    router.shutdown().await;
}

/// A [`CompatClock`] a test sets.
struct SetCompatClock(AtomicI64);

impl CompatClock for SetCompatClock {
    fn now_unix_ns(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }
}

/// [`IngestRouter::check_delta`] and a write of a delta point give one answer
/// in every state of the policy view: a definite refusal at `rseg` 7 and with
/// no policy, `Ok` at 8, and a retryable `view_stale` for a view past its
/// horizon and for one that never read `sys/compat`. That holds although the
/// second view is blind, and so lets a cumulative point through at the
/// baseline. A refusal of the unknown states is counted once by each call.
#[tokio::test]
async fn check_delta_answers_as_a_write_of_a_delta_point_does() {
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum State {
        At7,
        At8,
        NoPolicy,
        Stale,
        NeverRead,
    }
    for state in [
        State::At7,
        State::At8,
        State::NoPolicy,
        State::Stale,
        State::NeverRead,
    ] {
        let rig = match state {
            State::At7 | State::NoPolicy => Rig::at_rseg_7().await,
            State::At8 | State::Stale | State::NeverRead => Rig::at_rseg_8().await,
        };
        let clock = Arc::new(SetCompatClock(AtomicI64::new(BASE_NS)));
        let view = CompatView::new(Arc::clone(&rig.store), rig.keys.clone(), clock.clone());
        if state != State::NeverRead {
            view.refresh().await.expect("read sys/compat");
        }
        if state == State::Stale {
            clock
                .0
                .store(BASE_NS + COMPAT_VIEW_HORIZON_NS, Ordering::SeqCst);
        }
        let mut router = rig.router_without_policy();
        if state != State::NoPolicy {
            let policy = Arc::new(IngestCompatPolicy::new(view, clock));
            router = router
                .with_compat_policy(Some(policy))
                .expect("no publish bound");
        }

        let checked = router.check_delta(&rig.acme).await;
        let delta = rig.point("requests", IngestValue::DeltaScalar(sample(BASE_NS, 2.0)));
        let written = rig
            .write(&router, vec![delta], WriteMode::StrictArrival)
            .await;
        assert_eq!(
            checked.as_ref().map_err(ToString::to_string),
            written.as_ref().map_err(ToString::to_string),
            "{state:?}"
        );
        match state {
            State::At8 => assert!(checked.is_ok(), "{checked:?}"),
            State::At7 => assert!(
                matches!(
                    checked,
                    Err(WriteError::DeltaRefused(DeltaRefusal::RsegNotActive {
                        active: 7
                    }))
                ),
                "{checked:?}"
            ),
            State::NoPolicy => assert!(
                matches!(
                    checked,
                    Err(WriteError::DeltaRefused(DeltaRefusal::NoActivationPolicy {
                        writes: 7
                    }))
                ),
                "{checked:?}"
            ),
            State::Stale | State::NeverRead => {
                for answer in [&checked, &written] {
                    let err = answer.as_ref().expect_err("the state is not known");
                    assert!(
                        matches!(err, WriteError::CompatRefused(r) if r.is_view_stale()),
                        "{state:?}: {err:?}"
                    );
                    assert!(err.is_retryable());
                    assert!(!err.is_client_error());
                }
            }
        }
        let unknown = matches!(state, State::Stale | State::NeverRead);
        let refused = router.metrics().snapshot().compat_publish_refused;
        assert_eq!(
            (refused.view_stale, refused.total()),
            if unknown { (2, 2) } else { (0, 0) },
            "{state:?}"
        );
        assert_eq!(
            rig.committed_samples().await,
            if state == State::At8 { vec![1] } else { vec![] },
            "{state:?}"
        );

        // A write with no delta point keeps the answer the policy gave it.
        let cumulative = rig.point("memory", IngestValue::Scalar(sample(BASE_NS, 1.0)));
        let written = rig
            .write(&router, vec![cumulative], WriteMode::StrictArrival)
            .await;
        assert_eq!(written.is_err(), state == State::Stale, "{written:?}");
        router.shutdown().await;
    }
}

/// Once a view has seen `rseg` 8, a record that names 7 again does not make the
/// router refuse a delta point for good: a caller that was told `Ok` can only
/// meet a retryable refusal afterwards.
#[tokio::test]
async fn a_view_that_saw_rseg_8_never_goes_back_to_a_definite_refusal() {
    let rig = Rig::at_rseg_7().await;
    let at_7 = rig
        .store
        .get(COMPAT_KEY, GetRange::Full)
        .await
        .expect("the record at 7")
        .data;
    rig.activate_rseg_8().await;
    let view = rig.view().await;
    let router = with_view(rig.router_without_policy(), view.clone());
    router.check_delta(&rig.acme).await.expect("rseg 8");

    rig.store
        .put(COMPAT_KEY, at_7, PutOptions::default())
        .await
        .expect("roll the record back");
    let read = view.refresh().await.expect("read sys/compat");
    assert_eq!(read.rolled_back.len(), 1, "{read:?}");
    router.check_delta(&rig.acme).await.expect("still rseg 8");

    rig.store.delete(COMPAT_KEY).await.expect("lose the record");
    view.refresh().await.expect("read its absence");
    let err = router
        .check_delta(&rig.acme)
        .await
        .expect_err("the record is missing after an activation");
    assert!(matches!(err, WriteError::CompatRefused(_)), "{err:?}");
    assert!(err.is_retryable());
    router.shutdown().await;
}

/// Both orders, both shapes, inside one batch and against the buffer: typed
/// refusal naming both kinds, with the buffered point kept.
#[tokio::test]
async fn cumulative_then_delta_for_one_series_in_one_buffer_is_a_kind_mismatch() {
    let scalar = |ts| IngestValue::Scalar(sample(ts, 1.0));
    let delta_scalar = |ts| IngestValue::DeltaScalar(sample(ts, 1.0));
    let hist = |ts| IngestValue::Histogram(histogram(ts, 1.0, ResetHint::No));
    let delta_hist = |ts| IngestValue::DeltaHistogram(histogram(ts, 1.0, ResetHint::Gauge));
    let cases = [
        (
            scalar(1),
            delta_scalar(2),
            ValueKind::Scalar,
            "both scalar and delta scalar points",
        ),
        (
            delta_scalar(1),
            scalar(2),
            ValueKind::DeltaScalar,
            "both scalar and delta scalar points",
        ),
        (
            hist(1),
            delta_hist(2),
            ValueKind::Histogram,
            "both histogram and delta histogram points",
        ),
        (
            delta_hist(1),
            hist(2),
            ValueKind::DeltaHistogram,
            "both histogram and delta histogram points",
        ),
    ];
    for (first, second, kept, names) in cases {
        let rig = Rig::at_rseg_8().await;
        let router = rig.router().await;
        let assert_mismatch = |err: WriteError| {
            assert!(err.is_series_value_kind_mismatch(), "{err:?}");
            assert!(!err.is_retryable());
            assert!(err.to_string().contains(names), "{err}");
        };
        assert_mismatch(
            rig.write(
                &router,
                vec![
                    rig.point("requests", first.clone()),
                    rig.point("requests", second.clone()),
                ],
                WriteMode::StrictArrival,
            )
            .await
            .expect_err("two kinds in one batch"),
        );
        rig.write(
            &router,
            vec![rig.point("requests", first)],
            WriteMode::Buffered,
        )
        .await
        .expect("the first kind is buffered");
        assert_mismatch(
            rig.write(
                &router,
                vec![rig.point("requests", second)],
                WriteMode::StrictArrival,
            )
            .await
            .expect_err("the buffer holds the other kind"),
        );
        assert_eq!(router.metrics().snapshot().series_id_collisions, 2);
        router.flush_all().await;
        let objects = rig.data_objects().await;
        assert_eq!(objects.len(), 1);
        assert_eq!(objects[0].kinds(), [kept]);
        assert_eq!(rig.committed_samples().await, [1]);
        router.shutdown().await;
    }
}

#[tokio::test]
async fn cumulative_then_delta_across_flushes_is_accepted() {
    let rig = Rig::at_rseg_8().await;
    let router = rig.router().await;
    for value in [
        IngestValue::Scalar(sample(BASE_NS, 1.0)),
        IngestValue::DeltaScalar(sample(BASE_NS + 1, 2.0)),
    ] {
        rig.write(
            &router,
            vec![rig.point("requests", value)],
            WriteMode::StrictArrival,
        )
        .await
        .expect("each flush holds one kind");
    }
    let objects = rig.data_objects().await;
    assert_eq!(objects.len(), 2);
    let mut kinds: Vec<_> = objects.iter().flat_map(Object::kinds).collect();
    kinds.sort_unstable();
    assert_eq!(kinds, [ValueKind::Scalar, ValueKind::DeltaScalar]);
    let ids: Vec<_> = objects.iter().map(|o| o.series[0].0).collect();
    assert_eq!(ids[0], ids[1]);
    router.shutdown().await;
}

/// Each case is one flush, fed by two buffered batches, and its exact addition
/// to the counter.
#[tokio::test]
async fn delta_timestamp_collision_counter_counts_differing_values_only() {
    use IngestValue::{DeltaHistogram, DeltaScalar, Histogram, Scalar};
    let hist = |ts, sum| histogram(ts, sum, ResetHint::Unknown);
    let altered = |change: fn(&mut HistogramValue)| {
        let mut sample = hist(1, 1.0);
        change(&mut sample.value);
        sample
    };
    let cases: Vec<(&str, Vec<IngestValue>, Vec<IngestValue>, u64)> = vec![
        (
            "a differing value against the buffer",
            vec![DeltaScalar(sample(1, 1.0)), DeltaScalar(sample(2, 2.0))],
            vec![DeltaScalar(sample(2, 3.0))],
            1,
        ),
        (
            "differing values earlier in the batch",
            vec![DeltaScalar(sample(1, 1.0))],
            vec![
                DeltaScalar(sample(5, 1.0)),
                DeltaScalar(sample(5, 2.0)),
                DeltaScalar(sample(5, 3.0)),
            ],
            2,
        ),
        (
            "an identical retry",
            vec![DeltaScalar(sample(1, 1.0)), DeltaScalar(sample(2, 2.0))],
            vec![DeltaScalar(sample(1, 1.0)), DeltaScalar(sample(2, 2.0))],
            0,
        ),
        (
            "a retry of a batch that itself collided",
            vec![DeltaScalar(sample(1, 1.0)), DeltaScalar(sample(1, 2.0))],
            vec![DeltaScalar(sample(1, 1.0)), DeltaScalar(sample(1, 2.0))],
            1,
        ),
        (
            "0.0 and -0.0 differ in bits",
            vec![DeltaScalar(sample(1, 0.0))],
            vec![DeltaScalar(sample(1, -0.0))],
            1,
        ),
        (
            "histograms that differ in their sum",
            vec![DeltaHistogram(hist(1, 1.0))],
            vec![DeltaHistogram(hist(1, 2.0))],
            1,
        ),
        (
            "histograms of equal sum that differ in their buckets",
            vec![DeltaHistogram(hist(1, 1.0))],
            vec![DeltaHistogram(altered(|value| {
                value.counts = HistogramCounts::Int {
                    zero_count: 1,
                    count: 7,
                    positive: vec![3, 2, 1],
                    negative: vec![],
                };
            }))],
            1,
        ),
        (
            "histograms of equal sum that differ in a span offset",
            vec![DeltaHistogram(hist(1, 1.0))],
            vec![DeltaHistogram(altered(|value| {
                value.positive_spans[0].offset = 1;
            }))],
            1,
        ),
        (
            "histograms of equal sum that differ in their zero threshold",
            vec![DeltaHistogram(hist(1, 1.0))],
            vec![DeltaHistogram(altered(|value| value.zero_threshold = 1e-8))],
            1,
        ),
        (
            "a histogram repeated after a differing one",
            vec![DeltaHistogram(hist(1, 1.0))],
            vec![DeltaHistogram(hist(1, 2.0)), DeltaHistogram(hist(1, 1.0))],
            1,
        ),
        (
            "an identical histogram, whatever its reset hint",
            vec![DeltaHistogram(hist(1, 1.0))],
            vec![DeltaHistogram(histogram(1, 1.0, ResetHint::Gauge))],
            0,
        ),
        (
            "cumulative scalars",
            vec![Scalar(sample(1, 1.0))],
            vec![Scalar(sample(1, 2.0))],
            0,
        ),
        (
            "cumulative histograms",
            vec![Histogram(hist(1, 1.0))],
            vec![Histogram(hist(1, 2.0))],
            0,
        ),
    ];
    let rig = Rig::at_rseg_8().await;
    let router = rig.router().await;
    let counter = || router.metrics().snapshot().delta_timestamp_collisions;
    let mut committed = 0u64;
    for (name, first, second, want) in cases {
        let before = counter();
        for batch in [first, second] {
            committed += batch.len() as u64;
            let points = batch
                .into_iter()
                .map(|value| rig.point("requests", value))
                .collect();
            rig.write(&router, points, WriteMode::Buffered)
                .await
                .expect("buffered");
        }
        router.flush_all().await;
        assert_eq!(counter() - before, want, "{name}");
        assert_eq!(
            rig.committed_samples().await.iter().sum::<u64>(),
            committed,
            "{name}: every point is written, a colliding one included"
        );
    }

    // Two flushes, one timestamp, two values: not seen.
    let before = counter();
    for value in [1.0, 2.0] {
        let point = rig.point("requests", DeltaScalar(sample(9, value)));
        rig.write(&router, vec![point], WriteMode::StrictArrival)
            .await
            .expect("written");
    }
    assert_eq!(counter() - before, 0);
    router.shutdown().await;
}

/// Rows admitted under rseg 8 whose flush is granted 7, because the policy in
/// force at the grant reads a view that has not seen the activation. The flush
/// is refused before any store call, and every row it held, acknowledged in
/// buffered mode, is counted as lost under `compat_refused` and its byte charge
/// is released.
#[tokio::test]
async fn delta_rows_granted_rseg_7_at_flush_are_counted_lost_and_store_nothing() {
    let rig = Rig::at_rseg_7().await;
    let lagging = rig.view().await;
    rig.activate_rseg_8().await;
    let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Unlimited);
    let router = rig.router().await.with_budget(Arc::clone(&budget));

    let mut batch: Vec<_> = (0..3)
        .map(|i| {
            rig.point(
                "requests",
                IngestValue::DeltaScalar(sample(BASE_NS + i, 1.0)),
            )
        })
        .collect();
    batch
        .extend((0..2).map(|i| rig.point("memory", IngestValue::Scalar(sample(BASE_NS + i, 1.0)))));
    rig.write(&router, batch, WriteMode::Buffered)
        .await
        .expect("admitted under rseg 8");
    let snap = router.metrics().snapshot();
    assert_eq!(snap.acked_rows.lost_by_cause.iter().sum::<u64>(), 0);
    assert_ne!(budget.in_flight_bytes(), 0);

    let router = with_view(router, lagging);
    router.flush_all().await;
    assert_eq!(budget.in_flight_bytes(), 0);

    let snap = router.metrics().snapshot();
    assert_eq!(snap.acked_rows.lost(AckedLossCause::CompatRefused), 5);
    assert_eq!(snap.acked_rows.lost_by_cause.iter().sum::<u64>(), 5);
    assert_eq!(snap.acked_rows.unwritten, 0);
    assert_eq!(snap.compat_publish_refused.active_version_moved, 1);
    assert_eq!(snap.compat_publish_refused.total(), 1);
    assert_eq!(snap.abandoned_input_rejected, 0);
    assert_eq!(rig.data_objects().await.len(), 0);
    assert_eq!(rig.committed_samples().await, [0u64; 0]);

    // A cumulative flush under the same lagging view is written at 7.
    let point = rig.point("memory", IngestValue::Scalar(sample(BASE_NS, 1.0)));
    rig.write(&router, vec![point], WriteMode::StrictArrival)
        .await
        .expect("cumulative points need no activation");
    let objects = rig.data_objects().await;
    assert_eq!(objects.len(), 1);
    assert_eq!(objects[0].version, 7);
    assert_eq!(objects[0].kinds(), [ValueKind::Scalar]);
    router.shutdown().await;
}

/// The conversion from the OTLP normalizer's points keeps the temporality:
/// without it a delta point is stored as a cumulative one with no error.
#[test]
fn normalized_delta_points_become_delta_ingest_values() {
    use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
    use opentelemetry_proto::tonic::metrics::v1::{
        AggregationTemporality, ExponentialHistogram, ExponentialHistogramDataPoint, Gauge,
        Histogram, HistogramDataPoint, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum,
        metric::Data, number_data_point::Value,
    };
    use ravel_ipcrypt::rules::TenantRules;
    use ravel_otlp::{DeltaGate, IngestLimits, normalize_metrics};

    let number = |value| NumberDataPoint {
        time_unix_nano: BASE_NS as u64,
        value: Some(Value::AsDouble(value)),
        ..Default::default()
    };
    let metric = |name: String, data| Metric {
        name,
        data: Some(data),
        ..Default::default()
    };
    let mut metrics = vec![metric(
        "temperature".to_string(),
        Data::Gauge(Gauge {
            data_points: vec![number(1.5)],
        }),
    )];
    for (prefix, temporality) in [
        ("c", AggregationTemporality::Cumulative),
        ("d", AggregationTemporality::Delta),
    ] {
        let aggregation_temporality = temporality as i32;
        metrics.push(metric(
            format!("{prefix}_sum"),
            Data::Sum(Sum {
                data_points: vec![number(2.5)],
                aggregation_temporality,
                is_monotonic: true,
            }),
        ));
        metrics.push(metric(
            format!("{prefix}_hist"),
            Data::Histogram(Histogram {
                data_points: vec![HistogramDataPoint {
                    time_unix_nano: BASE_NS as u64,
                    count: 3,
                    sum: Some(4.5),
                    explicit_bounds: vec![0.5],
                    bucket_counts: vec![1, 2],
                    ..Default::default()
                }],
                aggregation_temporality,
            }),
        ));
        metrics.push(metric(
            format!("{prefix}_exp"),
            Data::ExponentialHistogram(ExponentialHistogram {
                data_points: vec![ExponentialHistogramDataPoint {
                    time_unix_nano: BASE_NS as u64,
                    count: 1,
                    sum: Some(7.5),
                    zero_count: 1,
                    ..Default::default()
                }],
                aggregation_temporality,
            }),
        ));
    }
    let out = normalize_metrics(
        &tenant("acme"),
        ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                scope_metrics: vec![ScopeMetrics {
                    metrics,
                    ..Default::default()
                }],
                ..Default::default()
            }],
        },
        &IngestLimits {
            delta: DeltaGate::Accept,
            ..IngestLimits::default()
        },
        &TenantRules::none(),
        BASE_NS,
    );
    assert!(out.rejected.is_empty(), "{:?}", out.rejected);

    // `(__name__, ingest value variant, value or histogram sum)`.
    let view: Vec<(String, &str, f64)> = out
        .points
        .into_iter()
        .map(IngestPoint::from)
        .chain(out.histogram_points.into_iter().map(IngestPoint::from))
        .map(|p| {
            let (variant, ts_ns, value) = match &p.value {
                IngestValue::Scalar(s) => ("Scalar", s.ts_ns, s.value),
                IngestValue::DeltaScalar(s) => ("DeltaScalar", s.ts_ns, s.value),
                IngestValue::Histogram(h) => {
                    ("Histogram", h.ts_ns, h.value.sum.expect("a histogram sum"))
                }
                IngestValue::DeltaHistogram(h) => (
                    "DeltaHistogram",
                    h.ts_ns,
                    h.value.sum.expect("a histogram sum"),
                ),
            };
            assert_eq!(ts_ns, BASE_NS);
            let name = p.labels.get(METRIC_NAME_LABEL).expect("a name label");
            (name.to_string(), variant, value)
        })
        .collect();
    let want: Vec<(String, &str, f64)> = [
        ("temperature", "Scalar", 1.5),
        ("c_sum_total", "Scalar", 2.5),
        ("c_hist_bucket", "Scalar", 1.0),
        ("c_hist_bucket", "Scalar", 3.0),
        ("c_hist_sum", "Scalar", 4.5),
        ("c_hist_count", "Scalar", 3.0),
        ("d_sum_total", "DeltaScalar", 2.5),
        ("d_hist_bucket", "DeltaScalar", 1.0),
        ("d_hist_bucket", "DeltaScalar", 3.0),
        ("d_hist_sum", "DeltaScalar", 4.5),
        ("d_hist_count", "DeltaScalar", 3.0),
        ("c_exp", "Histogram", 7.5),
        ("d_exp", "DeltaHistogram", 7.5),
    ]
    .map(|(name, variant, value)| (name.to_string(), variant, value))
    .to_vec();
    assert_eq!(view, want);
}
