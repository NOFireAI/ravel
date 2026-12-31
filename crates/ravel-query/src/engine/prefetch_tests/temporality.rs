//! Cumulative and delta samples of one series through the engine's read
//! (ADR-5698 decisions 5 and 8), from objects the segment writer produced: no
//! production path writes a delta kind yet.

use std::collections::BTreeMap;
use std::sync::Mutex;

use proptest::prelude::*;
use ravel_maintain::{
    Bucket, CompactionOutcome, CompactorConfig, FixedClock, PublishOutcome, compact_bucket,
};
use ravel_promql::TemporalityRun;
use ravel_segment::{SegmentVersion, ValueKind};

use super::*;
use Temporality::{Cumulative, Delta};

const TENANT: &str = "acme";
const HOUR_NS: i64 = 3_600 * NS_PER_SEC;

fn tenant() -> TenantHash {
    TenantId::new(TENANT).hash()
}

fn hour() -> u32 {
    u32::try_from(BASE_NS / HOUR_NS).expect("hour bucket")
}

fn input(metric: &str, value_kind: ValueKind, values: SeriesValues) -> SeriesInputV3 {
    SeriesInputV3 {
        series_id: SeriesId::compute(&TenantId::new(TENANT), metric, &labels(metric))
            .expect("series id"),
        labels: labels(metric),
        value_kind,
        values,
    }
}

fn scalars(metric: &str, temporality: Temporality, samples: &[(i64, f64)]) -> SeriesInputV3 {
    let kind = match temporality {
        Cumulative => ValueKind::Scalar,
        Delta => ValueKind::DeltaScalar,
    };
    let samples = samples
        .iter()
        .map(|&(ts_ns, value)| Sample { ts_ns, value })
        .collect();
    input(metric, kind, SeriesValues::Scalar(samples))
}

/// Histograms of `(ts, count)`, each with a sum of its own.
fn histograms(metric: &str, temporality: Temporality, samples: &[(i64, u64)]) -> SeriesInputV3 {
    let kind = match temporality {
        Cumulative => ValueKind::Histogram,
        Delta => ValueKind::DeltaHistogram,
    };
    let samples = samples
        .iter()
        .map(|&(ts_ns, count)| HistogramSample {
            ts_ns,
            value: HistogramValue {
                scale: 0,
                zero_threshold: 0.0,
                sum: Some(sum_of(count)),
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
                reset_hint: ResetHint::Gauge,
            },
        })
        .collect();
    input(metric, kind, SeriesValues::Histogram(samples))
}

fn sum_of(count: u64) -> f64 {
    count as f64 + 0.5
}

/// Commits one object holding `series`: RSEG 8 when one of them is delta, the
/// default version otherwise. `created_unix_ns` and `seq` are its place in the
/// dedup order.
async fn publish_series(
    store: &MemoryStore,
    seq: u64,
    created_unix_ns: i64,
    series: Vec<SeriesInputV3>,
) {
    let version = if series.iter().any(|s| s.value_kind.is_delta()) {
        SegmentVersion::V8
    } else {
        SegmentVersion::CURRENT
    };
    let writer_id = Uuid::from_u128(u128::from(seq) + 1);
    let written = SegmentWriter::write_histograms_with_exemplars_at(
        version,
        series,
        SegmentIdentity {
            tenant_hash: tenant().0,
            shard: 0,
            writer_id: writer_id.to_string(),
            writer_epoch: 1,
            writer_seq: seq,
        },
        IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
        },
        Vec::new(),
    )
    .expect("write segment");
    let rec = record::build(NewCommitRecord {
        tenant_hash: tenant(),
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
        min_ingest_ts_ns: created_unix_ns,
        max_ingest_ts_ns: created_unix_ns,
        segment_format_version: u32::from(version.number()),
        created_unix_ns,
        ingest_hour_bucket: hour(),
    })
    .expect("valid commit record");
    let data_key = keys::reconstruct_data_key(&rec).expect("data key");
    publish::put_data_object(store, &data_key, written.bytes)
        .await
        .expect("put data object");
    publish::publish(store, &rec, &RetryPolicy::default())
        .await
        .expect("publish");
}

/// Every series' `(ts, value bits, temporality)`, sorted by labels. One entry
/// per entry of the input, so a series surfacing twice shows as two.
type View = Vec<(LabelSet, Vec<(i64, u64, Temporality)>)>;

fn scalar_view(series: &[SeriesData]) -> View {
    let mut out: View = series
        .iter()
        .map(|s| {
            let samples = s
                .samples
                .iter()
                .enumerate()
                .map(|(i, x)| (x.ts_ns, x.value.to_bits(), s.temporality().at(i)))
                .collect();
            (s.labels.clone(), samples)
        })
        .collect();
    out.sort_by(|a, b| a.0.iter().cmp(b.0.iter()));
    out
}

/// As [`scalar_view`], a histogram's value being its sum.
fn histogram_view(series: &[HistogramSeriesData]) -> View {
    let mut out: View = series
        .iter()
        .map(|s| {
            let samples = s
                .samples
                .iter()
                .enumerate()
                .map(|(i, x)| (x.ts_ns, x.value.sum.to_bits(), s.temporality().at(i)))
                .collect();
            (s.labels.clone(), samples)
        })
        .collect();
    out.sort_by(|a, b| a.0.iter().cmp(b.0.iter()));
    out
}

/// Each segment's decoded runs, as the converted fetch path returns them.
async fn fetch_runs(
    store: &Arc<MemoryStore>,
    now_ns: i64,
) -> (Vec<Vec<FetchedSeriesSoa>>, Vec<Vec<FetchedHistogramSeries>>) {
    let fetcher = SegmentFetcher::new(store.clone());
    let accounting = PhaseAccounting::pooled_over(&QueryAccounting::new());
    let mut out = (Vec::new(), Vec::new());
    for seg in resolve_metric_segments(Arc::clone(store), tenant(), now_ns).await {
        let (scalar, _, histogram) = fetcher
            .fetch_soa_and_histograms_phase_accounted(
                tenant(),
                &seg,
                &[],
                DeltaSeries::Return,
                &accounting,
            )
            .await
            .expect("fetch");
        out.0.push(scalar);
        out.1.push(histogram);
    }
    out
}

/// `objects` through both scalar dedup implementations, each fed in both
/// orders, all four of which must agree.
fn dedup_scalars(mut objects: Vec<Vec<FetchedSeriesSoa>>) -> View {
    let mut views = Vec::new();
    for _ in 0..2 {
        let merged = merge_soa_runs(objects.clone(), usize::MAX, usize::MAX).expect("merge");
        views.push(("merge", scalar_view(&merged)));
        let mut fold = ScalarFold::new(
            Arc::new(ravel_memory::MemoryBudget::unlimited()),
            usize::MAX,
        );
        for object in objects.clone() {
            fold.absorb(object).expect("absorb");
        }
        let folded = fold
            .into_series(usize::MAX, &mut Vec::new())
            .expect("finish");
        views.push(("fold", scalar_view(&folded)));
        objects.reverse();
    }
    for (name, view) in &views {
        assert_eq!(view, &views[0].1, "{name} disagrees with the merge");
    }
    views.swap_remove(0).1
}

/// As [`dedup_scalars`], for histograms.
fn dedup_histograms(mut objects: Vec<Vec<FetchedHistogramSeries>>) -> View {
    let mut views = Vec::new();
    for _ in 0..2 {
        let merged =
            merge_histogram_soa_runs(objects.clone(), usize::MAX, usize::MAX).expect("merge");
        views.push(("merge", histogram_view(&merged)));
        let mut fold = HistogramFold::new(
            Arc::new(ravel_memory::MemoryBudget::unlimited()),
            usize::MAX,
        );
        for object in objects.clone() {
            fold.absorb(object).expect("absorb");
        }
        let folded = fold
            .into_series(usize::MAX, &mut Vec::new())
            .expect("finish");
        views.push(("fold", histogram_view(&folded)));
        objects.reverse();
    }
    for (name, view) in &views {
        assert_eq!(view, &views[0].1, "{name} disagrees with the merge");
    }
    views.swap_remove(0).1
}

async fn read_at(eng: &QueryEngine, query: &str, now_ns: i64) -> MergedSource {
    let plans = plan_selectors(query, BASE_MS, BASE_MS).expect("plans");
    eng.prefetch(
        tenant(),
        &plans,
        &EvalWindow::Instant { t_ns: BASE_NS },
        &[],
        now_ns,
        QueryDeadline::from_entry(now_ns, Duration::from_secs(3600)),
    )
    .await
    .expect("prefetch")
    .0
}

async fn read(eng: &QueryEngine, query: &str) -> MergedSource {
    read_at(eng, query, BASE_NS).await
}

fn count_of(view: &View, metric: &str, temporality: Temporality) -> usize {
    view.iter()
        .filter(|(l, _)| *l == labels(metric))
        .flat_map(|(_, samples)| samples)
        .filter(|(_, _, t)| *t == temporality)
        .count()
}

/// ADR-0716's fixture: a series holding 100 scalar samples in one input and 50
/// histogram samples in the other, compacted. Its two builds come back as 100
/// scalar and 50 histogram samples under the kinds they are stored under. The
/// same series shape with cumulative and delta scalars comes back as 100
/// cumulative and 50 delta samples of one entry.
#[tokio::test]
async fn scan_surfaces_both_kinds_tagged() {
    let hour_start = i64::from(hour()) * HOUR_NS;
    let first: Vec<(i64, f64)> = (0..100).map(|i| (BASE_NS - 2_000 + i, i as f64)).collect();
    let second: Vec<(i64, u64)> = (0..50)
        .map(|i| (BASE_NS - 1_000 + i, i as u64 + 1))
        .collect();

    let store = Arc::new(MemoryStore::new());
    let created = hour_start + 1;
    publish_series(
        &store,
        1,
        created,
        vec![
            scalars("m", Cumulative, &first),
            scalars("control", Cumulative, &first[..5]),
        ],
    )
    .await;
    publish_series(
        &store,
        2,
        created + 1,
        vec![
            histograms("m", Cumulative, &second),
            scalars("control", Cumulative, &first[5..10]),
        ],
    )
    .await;
    // Past the hour's end and its seal margin.
    let sealed_ns = hour_start + 6 * HOUR_NS;
    let outcome = compact_bucket(
        store.as_ref(),
        &FixedClock::new(sealed_ns),
        &CompactorConfig::default(),
        &Bucket::new(tenant(), Signal::Metrics, 0, hour()),
    )
    .await
    .expect("compact");
    assert!(
        matches!(
            outcome,
            CompactionOutcome::Compacted {
                publish: PublishOutcome::Published,
                ..
            }
        ),
        "{outcome:?}"
    );
    let segments = resolve_metric_segments(Arc::clone(&store), tenant(), sealed_ns).await;
    assert!(
        segments
            .iter()
            .all(|s| matches!(s.level, ravel_catalog::SegmentLevel::L1 { .. })),
        "the read is over compacted parts: {segments:?}"
    );

    let (scalar_runs, histogram_runs) = fetch_runs(&store, sealed_ns).await;
    assert!(
        scalar_runs
            .iter()
            .flatten()
            .all(|r| r.value_kind == ValueKind::Scalar)
    );
    assert!(
        histogram_runs
            .iter()
            .flatten()
            .all(|r| r.value_kind == ValueKind::Histogram)
    );
    let source = read_at(&engine(Arc::clone(&store)), "m", sealed_ns).await;
    let (scalar, histogram) = (
        scalar_view(&source.series),
        histogram_view(&source.histogram_series),
    );
    assert_eq!((scalar.len(), histogram.len()), (1, 1));
    assert_eq!(count_of(&scalar, "m", Cumulative), 100);
    assert_eq!(count_of(&scalar, "m", Delta), 0);
    assert_eq!(count_of(&histogram, "m", Cumulative), 50);
    assert_eq!(count_of(&histogram, "m", Delta), 0);
    assert_eq!(
        scalar,
        dedup_scalars(scalar_runs)[1..],
        "`control` is first"
    );
    assert_eq!(histogram, dedup_histograms(histogram_runs));

    let store = Arc::new(MemoryStore::new());
    let second: Vec<(i64, f64)> = second.iter().map(|&(ts, v)| (ts, v as f64)).collect();
    publish_series(&store, 1, BASE_NS, vec![scalars("m", Cumulative, &first)]).await;
    publish_series(&store, 2, BASE_NS + 1, vec![scalars("m", Delta, &second)]).await;
    let (scalar_runs, histogram_runs) = fetch_runs(&store, BASE_NS).await;
    let mut kinds: Vec<_> = scalar_runs
        .iter()
        .flatten()
        .map(|r| (r.value_kind, r.timestamps.len()))
        .collect();
    kinds.sort();
    assert_eq!(
        kinds,
        vec![(ValueKind::Scalar, 100), (ValueKind::DeltaScalar, 50)]
    );
    assert_eq!(histogram_runs.iter().flatten().count(), 0);
    let source = read(&engine(store), "m").await;
    let view = scalar_view(&source.series);
    assert_eq!(view.len(), 1);
    assert_eq!(count_of(&view, "m", Cumulative), 100);
    assert_eq!(count_of(&view, "m", Delta), 50);
    assert_eq!(view, dedup_scalars(scalar_runs));
}

/// A cumulative and a delta sample at one timestamp are not duplicates: both
/// come out of both dedup implementations, cumulative first, whichever of the
/// two objects the dedup order ranks higher.
#[tokio::test]
async fn cumulative_and_delta_sample_at_one_timestamp_both_survive_dedup() {
    let ts = BASE_NS - NS_PER_MIN;
    for (cumulative_created, delta_created) in [(1, 2), (2, 1)] {
        let store = Arc::new(MemoryStore::new());
        publish_series(
            &store,
            1,
            BASE_NS + cumulative_created,
            vec![
                scalars("s", Cumulative, &[(ts, 100.0)]),
                histograms("h", Cumulative, &[(ts, 100)]),
            ],
        )
        .await;
        publish_series(
            &store,
            2,
            BASE_NS + delta_created,
            vec![
                scalars("s", Delta, &[(ts, 3.0)]),
                histograms("h", Delta, &[(ts, 3)]),
            ],
        )
        .await;
        let want_scalar = vec![(
            labels("s"),
            vec![
                (ts, 100f64.to_bits(), Cumulative),
                (ts, 3f64.to_bits(), Delta),
            ],
        )];
        let want_histogram = vec![(
            labels("h"),
            vec![
                (ts, sum_of(100).to_bits(), Cumulative),
                (ts, sum_of(3).to_bits(), Delta),
            ],
        )];
        let (scalar_runs, histogram_runs) = fetch_runs(&store, BASE_NS).await;
        assert_eq!(dedup_scalars(scalar_runs), want_scalar);
        assert_eq!(dedup_histograms(histogram_runs), want_histogram);

        let source = read(&engine(store), r#"{__name__=~"s|h"}"#).await;
        assert_eq!(scalar_view(&source.series), want_scalar);
        assert_eq!(histogram_view(&source.histogram_series), want_histogram);
    }
}

/// A retried delta flush, two objects holding the same samples, reads as the
/// samples once. Two different delta values at one timestamp are resolved as
/// two cumulative ones are: the later-created object's is served, whichever
/// value is larger.
#[tokio::test]
async fn identical_delta_retry_collapses_to_one_sample() {
    let (t1, t2) = (BASE_NS - 2 * NS_PER_MIN, BASE_NS - NS_PER_MIN);
    let store = Arc::new(MemoryStore::new());
    for seq in [1, 2] {
        publish_series(
            &store,
            seq,
            BASE_NS + seq as i64,
            vec![
                scalars("s", Delta, &[(t1, 5.0), (t2, 6.0)]),
                histograms("h", Delta, &[(t1, 5), (t2, 6)]),
            ],
        )
        .await;
    }
    let (scalar_runs, histogram_runs) = fetch_runs(&store, BASE_NS).await;
    assert_eq!(scalar_runs.iter().flatten().count(), 2, "two objects' runs");
    assert_eq!(
        dedup_scalars(scalar_runs),
        vec![(
            labels("s"),
            vec![(t1, 5f64.to_bits(), Delta), (t2, 6f64.to_bits(), Delta)]
        )]
    );
    assert_eq!(
        dedup_histograms(histogram_runs),
        vec![(
            labels("h"),
            vec![
                (t1, sum_of(5).to_bits(), Delta),
                (t2, sum_of(6).to_bits(), Delta)
            ]
        )]
    );

    for (older, newer) in [(5u64, 9u64), (9, 5)] {
        let store = Arc::new(MemoryStore::new());
        // The later-created object is the first published, so neither the
        // sequence number nor the arrival order picks it.
        for (seq, created, value) in [(1, 20, newer), (2, 10, older)] {
            publish_series(
                &store,
                seq,
                BASE_NS + created,
                vec![
                    scalars("s", Delta, &[(t1, value as f64)]),
                    histograms("h", Delta, &[(t1, value)]),
                ],
            )
            .await;
        }
        let (scalar_runs, histogram_runs) = fetch_runs(&store, BASE_NS).await;
        assert_eq!(
            dedup_scalars(scalar_runs),
            vec![(labels("s"), vec![(t1, (newer as f64).to_bits(), Delta)])]
        );
        assert_eq!(
            dedup_histograms(histogram_runs),
            vec![(labels("h"), vec![(t1, sum_of(newer).to_bits(), Delta)])]
        );
    }
}

/// Minutes before [`BASE_NS`].
fn min(m: i64) -> i64 {
    BASE_NS - m * NS_PER_MIN
}

/// Three objects of one scalar and one histogram series, cumulative then delta
/// then cumulative again, sharing the timestamp two minutes before the base,
/// beside a cumulative series `c`.
async fn publish_mixed(store: &MemoryStore) {
    let objects = [
        (Cumulative, vec![(4, 10), (3, 20), (2, 30)]),
        (Delta, vec![(2, 7), (1, 8)]),
        (Cumulative, vec![(0, 40)]),
    ];
    for (i, (temporality, samples)) in objects.into_iter().enumerate() {
        let scalar: Vec<(i64, f64)> = samples.iter().map(|&(m, v)| (min(m), v as f64)).collect();
        let histogram: Vec<(i64, u64)> = samples.iter().map(|&(m, v)| (min(m), v)).collect();
        publish_series(
            store,
            i as u64 + 1,
            BASE_NS + i as i64,
            vec![
                scalars("s", temporality, &scalar),
                histograms("h", temporality, &histogram),
                scalars("c", Cumulative, &scalar),
            ],
        )
        .await;
    }
}

/// The samples of `s` over [`publish_mixed`], as `(ts, value, temporality)`.
fn mixed_samples() -> Vec<(i64, u64, Temporality)> {
    vec![
        (min(4), 10, Cumulative),
        (min(3), 20, Cumulative),
        (min(2), 30, Cumulative),
        (min(2), 7, Delta),
        (min(1), 8, Delta),
        (min(0), 40, Cumulative),
    ]
}

/// A series stored under both temporalities is one entry with one label set.
/// Its samples ascend by timestamp, cumulative before delta at the shared one,
/// and the runs name where the temporality changes. A read of a narrower
/// window keeps each sample's own temporality.
#[tokio::test]
async fn a_series_with_both_temporalities_surfaces_once_with_ordered_samples() {
    let store = Arc::new(MemoryStore::new());
    publish_mixed(&store).await;
    let source = read(&engine(store), r#"{__name__=~"s|h"}"#).await;

    let scalar: Vec<_> = mixed_samples()
        .into_iter()
        .map(|(ts, v, t)| (ts, (v as f64).to_bits(), t))
        .collect();
    let histogram: Vec<_> = mixed_samples()
        .into_iter()
        .map(|(ts, v, t)| (ts, sum_of(v).to_bits(), t))
        .collect();
    assert_eq!(
        scalar_view(&source.series),
        vec![(labels("s"), scalar.clone())]
    );
    assert_eq!(
        histogram_view(&source.histogram_series),
        vec![(labels("h"), histogram.clone())]
    );
    let runs = [
        TemporalityRun {
            start: 0,
            temporality: Cumulative,
        },
        TemporalityRun {
            start: 3,
            temporality: Delta,
        },
        TemporalityRun {
            start: 5,
            temporality: Cumulative,
        },
    ];
    assert_eq!(source.series[0].temporality().runs(), runs);
    assert_eq!(source.histogram_series[0].temporality().runs(), runs);

    let window = TimeRange {
        start_ns: min(2),
        end_ns: min(0),
    };
    let got = source.query(&[name_matcher("s")], window).expect("query");
    assert_eq!(scalar_view(&got), vec![(labels("s"), scalar[2..].to_vec())]);
    let got = source
        .query_histograms(&[name_matcher("h")], window)
        .expect("query");
    assert_eq!(
        histogram_view(&got),
        vec![(labels("h"), histogram[2..].to_vec())]
    );
}

/// The remote end of a real worker connection, recording how each metrics
/// slice ended.
struct Recording {
    inner: crate::distrib::client::RemoteSliceFetcher,
    ended: Mutex<Vec<(bool, pb::status::Code)>>,
}

#[async_trait::async_trait]
impl crate::distrib::client::SliceFetcher for Recording {
    async fn fetch(
        &self,
        request: pb::FetchRequest,
    ) -> Result<crate::distrib::client::SliceResponse, crate::distrib::client::DistribError> {
        let pushed = request.partial_aggregate.is_some();
        let response = self.inner.fetch(request).await?;
        self.ended
            .lock()
            .expect("lock")
            .push((pushed, response.status));
        Ok(response)
    }
}

/// An engine over `store` that fans out to one real worker, with the record of
/// what that worker answered.
async fn distributed_engine(
    store: &Arc<MemoryStore>,
) -> (QueryEngine, Arc<Recording>, tokio::task::JoinHandle<()>) {
    let segments = resolve_metric_segments(Arc::clone(store), tenant(), BASE_NS).await;
    let (inner, handle) = spawn_metric_worker(Arc::clone(store), segments).await;
    let recording = Arc::new(Recording {
        inner,
        ended: Mutex::new(Vec::new()),
    });
    let distributed = crate::distrib::Distributed::new(
        Arc::clone(&recording) as Arc<dyn crate::distrib::client::SliceFetcher>,
        zero_thresholds(),
    );
    let eng = engine(Arc::clone(store)).with_distributed(Arc::new(distributed));
    (eng, recording, handle)
}

/// Mixed and delta-only series read through a real worker are the samples the
/// local read returns, bit for bit and temporality for temporality, and every
/// query over them ends the same way on both.
#[tokio::test]
async fn distributed_and_local_results_agree_for_mixed_temporality() {
    let store = Arc::new(MemoryStore::new());
    publish_mixed(&store).await;
    publish_series(
        &store,
        9,
        BASE_NS + 9,
        vec![scalars("d", Delta, &[(min(3), -0.0), (min(2), 1.5)])],
    )
    .await;
    let local = engine(Arc::clone(&store));
    let (remote, recording, handle) = distributed_engine(&store).await;

    let query = r#"{__name__=~"s|h|c|d"}"#;
    let (want, got) = (read(&local, query).await, read(&remote, query).await);
    assert_eq!(
        *recording.ended.lock().expect("lock"),
        vec![(false, pb::status::Code::Ok)],
        "the worker answered; nothing fell back to a local read"
    );
    let view = scalar_view(&got.series);
    assert_eq!(view, scalar_view(&want.series));
    assert_eq!(count_of(&view, "s", Delta), 2);
    assert_eq!(count_of(&view, "s", Cumulative), 4);
    assert_eq!(count_of(&view, "d", Delta), 2);
    assert_eq!(count_of(&view, "c", Delta), 0);
    let view = histogram_view(&got.histogram_series);
    assert_eq!(view, histogram_view(&want.histogram_series));
    assert_eq!(count_of(&view, "h", Delta), 2);
    assert_eq!(count_of(&view, "h", Cumulative), 4);
    for (a, b) in got.histogram_series[0]
        .samples
        .iter()
        .zip(&want.histogram_series[0].samples)
    {
        assert!(float_histogram_sort_key(&a.value) == float_histogram_sort_key(&b.value));
    }

    let instant = async |eng: &QueryEngine, query: &str| {
        eng.instant(
            tenant(),
            query,
            BASE_MS,
            &[],
            BASE_NS,
            Duration::from_secs(30),
        )
        .await
        .map(|(value, _)| match value {
            ravel_promql::Value::Vector(v) => {
                v.iter().map(|s| s.value.to_bits()).collect::<Vec<u64>>()
            }
            other => panic!("a vector, got {other:?}"),
        })
        .map_err(|e| e.to_string())
    };
    // The five minutes of `s` hold both temporalities; its newest sample is
    // cumulative.
    for (query, want) in [
        ("count_over_time(c[5m])", vec![5f64]),
        ("s", vec![40.0]),
        ("rate(s[5m])", vec![]),
        ("increase(s[90s] offset 1m)", vec![]),
        ("increase(d[5m])", vec![1.5]),
        ("rate(d[5m])", vec![1.5 / 300.0]),
        ("irate(d[5m])", vec![1.5 / 60.0]),
    ] {
        let want: Vec<u64> = want.into_iter().map(f64::to_bits).collect();
        let got = instant(&remote, query).await;
        assert_eq!(got.as_ref(), Ok(&want), "{query}");
        assert_eq!(got, instant(&local, query).await, "{query}");
    }
    handle.abort();
}

/// The worker-side count, and the precomputed table it fills, never count a
/// delta sample: the worker declines the slice, the coordinator reads raw
/// tagged runs, and the evaluator decides each window by its temporality. The
/// cumulative series beside them still takes the pushed path.
#[tokio::test]
async fn count_over_time_pushdown_declines_a_delta_series() {
    let store = Arc::new(MemoryStore::new());
    publish_mixed(&store).await;
    let (eng, recording, handle) = distributed_engine(&store).await;

    let query = "count_over_time(s[5m])";
    let source = read(&eng, query).await;
    assert_eq!(
        recording.ended.lock().expect("lock").first(),
        Some(&(true, pb::status::Code::Unsupported)),
        "the pushed slice was declined"
    );
    assert!(source.precomputed_count.is_none());
    assert_eq!(count_of(&scalar_view(&source.series), "s", Delta), 2);
    let got = Evaluator::new()
        .instant(&source, query, BASE_MS)
        .expect("evaluate");
    assert_eq!(got, Vec::new(), "the window holds both temporalities");
    // (min 2 before the base, min 1]: the one delta sample at minute 1.
    let raw = Evaluator::new()
        .instant(&source, "count_over_time(s[1m] offset 1m)", BASE_MS)
        .expect("evaluate");
    assert_eq!(raw.len(), 1);
    assert_eq!(raw[0].value.to_bits(), 1f64.to_bits());

    recording.ended.lock().expect("lock").clear();
    let query = "count_over_time(c[5m])";
    let source = read(&eng, query).await;
    assert_eq!(
        *recording.ended.lock().expect("lock"),
        vec![(true, pb::status::Code::Ok)]
    );
    assert!(source.precomputed_count.is_some());
    let got = Evaluator::new()
        .instant(&source, query, BASE_MS)
        .expect("evaluate");
    assert_eq!(got.len(), 1);
    // Minutes 4 to 0, minute 2 written twice.
    assert_eq!(got[0].value.to_bits(), 5f64.to_bits());
    handle.abort();
}

/// Two clusters' histograms of one label set are unioned per temporality: a
/// cumulative and a delta sample at one timestamp both stay, whichever cluster
/// comes first, and two delta samples at one timestamp still resolve to one.
#[test]
fn the_cross_cluster_histogram_union_keeps_both_temporalities() {
    let cluster = |samples: &[(i64, u64, Temporality)]| {
        let mut runs = TemporalityRuns::cumulative();
        let samples = samples
            .iter()
            .enumerate()
            .map(|(i, &(ts_ns, count, temporality))| {
                runs.push(i, temporality);
                let SeriesValues::Histogram(mut one) =
                    histograms("h", temporality, &[(ts_ns, count)]).values
                else {
                    panic!("histograms");
                };
                ravel_promql::HistogramSample {
                    ts_ns,
                    value: histogram_value_to_float(&one.remove(0).value),
                }
            })
            .collect();
        HistogramSeriesData::with_temporality(labels("h"), samples, runs)
    };
    let a = cluster(&[(1, 1, Cumulative), (2, 9, Cumulative), (3, 3, Delta)]);
    let b = cluster(&[(2, 2, Delta), (3, 4, Delta)]);
    for clusters in [[a.clone(), b.clone()], [b, a]] {
        let mut combined = HashMap::new();
        for series in clusters {
            insert_or_union_histogram_series(&mut combined, series);
        }
        let combined: Vec<_> = combined.into_values().collect();
        assert_eq!(
            histogram_view(&combined),
            vec![(
                labels("h"),
                vec![
                    (1, sum_of(1).to_bits(), Cumulative),
                    (2, sum_of(9).to_bits(), Cumulative),
                    (2, sum_of(2).to_bits(), Delta),
                    (3, sum_of(4).to_bits(), Delta),
                ]
            )]
        );
    }
}

/// Prometheus' staleness marker, which the read keeps and evaluation drops.
const STALE_NAN_BITS: u64 = 0x7ff0_0000_0000_0002;

/// One generated series: samples as `(seconds before the base, value)`,
/// ascending by timestamp, one possibly repeated.
type Generated = Vec<(i64, u64)>;

/// One generated object: its creation time, each scalar series' samples as
/// value bits, and the samples of the histogram series `h` as counts.
type CumulativeObject = (i64, BTreeMap<u8, Generated>, Generated);

/// The sample served at one timestamp: its dedup key (object creation time,
/// writer sequence, position in the page) and its value bits.
type Winner = ((i64, u64, usize), u64);

fn cumulative_object() -> impl Strategy<Value = CumulativeObject> {
    fn samples(value: impl Strategy<Value = u64>) -> impl Strategy<Value = Generated> {
        prop::collection::vec((1i64..30, value), 1..8).prop_map(|mut s| {
            s.sort_by_key(|&(ago, _)| std::cmp::Reverse(ago));
            s
        })
    }
    let value = prop_oneof![
        4 => (-3i8..=3).prop_map(|v| f64::from(v).to_bits()),
        2 => Just(STALE_NAN_BITS),
        1 => Just((-0.0f64).to_bits()),
        1 => Just(0x7ff8_0000_0000_1234u64),
        1 => any::<u64>(),
    ];
    (
        0i64..3,
        prop::collection::btree_map(0u8..3, samples(value), 1..4),
        prop_oneof![1 => Just(Vec::new()), 3 => samples(1u64..9)],
    )
}

/// The dedup order applied to one series of `objects`, computed from the
/// inputs: at each timestamp the sample of the latest-created object, then the
/// highest writer sequence, then the last in its page.
fn served<'a>(
    objects: impl Iterator<Item = (i64, Option<&'a Generated>)>,
    bits: fn(u64) -> u64,
) -> Vec<(i64, u64, Temporality)> {
    let mut slots: BTreeMap<i64, Winner> = BTreeMap::new();
    for (i, (created, samples)) in objects.enumerate() {
        for (pos, &(ago, value)) in samples.into_iter().flatten().enumerate() {
            let key = (created, i as u64 + 1, pos);
            let slot = slots
                .entry(BASE_NS - ago * NS_PER_SEC)
                .or_insert((key, bits(value)));
            if key > slot.0 {
                *slot = (key, bits(value));
            }
        }
    }
    slots
        .into_iter()
        .map(|(ts, (_, bits))| (ts, bits, Cumulative))
        .collect()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// Over cumulative objects the read is what the dedup order says
    /// ([`served`]) and nothing else, for scalar series, their staleness
    /// markers included, and for a histogram series. The engine's merged
    /// series, both dedup implementations and two functions evaluated over
    /// each series match it by bits, and no series holds a temporality run.
    #[test]
    fn cumulative_only_answers_are_unchanged(
        objects in prop::collection::vec(cumulative_object(), 1..5),
    ) {
        let want_scalar: View = (0u8..3)
            .map(|name| {
                let series = objects.iter().map(|o| (o.0, o.1.get(&name)));
                (labels(&format!("m{name}")), served(series, |bits| bits))
            })
            .filter(|(_, samples)| !samples.is_empty())
            .collect();
        let want_histogram: View = std::iter::once((
            labels("h"),
            served(objects.iter().map(|o| (o.0, Some(&o.2))), |count| sum_of(count).to_bits()),
        ))
        .filter(|(_, samples)| !samples.is_empty())
        .collect();

        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        let ((scalar_runs, histogram_runs), source) = runtime.block_on(async {
            let store = Arc::new(MemoryStore::new());
            for (i, (created, series, histogram)) in objects.iter().enumerate() {
                let at = |ago: i64| BASE_NS - ago * NS_PER_SEC;
                let mut inputs: Vec<SeriesInputV3> = series
                    .iter()
                    .map(|(name, samples)| {
                        let samples: Vec<(i64, f64)> = samples
                            .iter()
                            .map(|&(ago, bits)| (at(ago), f64::from_bits(bits)))
                            .collect();
                        scalars(&format!("m{name}"), Cumulative, &samples)
                    })
                    .collect();
                if !histogram.is_empty() {
                    let samples: Vec<(i64, u64)> =
                        histogram.iter().map(|&(ago, count)| (at(ago), count)).collect();
                    inputs.push(histograms("h", Cumulative, &samples));
                }
                publish_series(&store, i as u64 + 1, BASE_NS + created, inputs).await;
            }
            let runs = fetch_runs(&store, BASE_NS).await;
            let source = read(&engine(store), r#"{__name__=~"m.|h"}[1m]"#).await;
            (runs, source)
        });
        prop_assert_eq!(scalar_view(&source.series), want_scalar.clone());
        prop_assert_eq!(dedup_scalars(scalar_runs), want_scalar.clone());
        prop_assert_eq!(histogram_view(&source.histogram_series), want_histogram.clone());
        prop_assert_eq!(dedup_histograms(histogram_runs), want_histogram.clone());
        for runs in source
            .series
            .iter()
            .map(SeriesData::temporality)
            .chain(source.histogram_series.iter().map(HistogramSeriesData::temporality))
        {
            prop_assert_eq!(runs.heap_bytes(), 0);
        }

        // One query per series, in a fixed order, so each answer is compared
        // with the series it belongs to.
        type Answer = fn(&[u64]) -> u64;
        let functions: [(&str, Answer); 2] = [
            ("count_over_time", |live| (live.len() as f64).to_bits()),
            ("last_over_time", |live| live[live.len() - 1]),
        ];
        for (function, answer) in functions {
            let mut got = Vec::new();
            let mut want = Vec::new();
            for (labels, samples) in want_scalar.iter().chain(&want_histogram) {
                let name = labels.get(METRIC_NAME_LABEL).expect("a name").to_string();
                let live: Vec<u64> = samples
                    .iter()
                    .map(|s| s.1)
                    .filter(|bits| *bits != STALE_NAN_BITS)
                    .collect();
                let answers: Vec<u64> = Evaluator::new()
                    .instant(&source, &format!("{function}({name}[1m])"), BASE_MS)
                    .expect("evaluate")
                    .iter()
                    .map(|s| s.histogram.as_ref().map_or(s.value, |h| h.sum).to_bits())
                    .collect();
                got.push((name.clone(), answers));
                let expected = if live.is_empty() { Vec::new() } else { vec![answer(&live)] };
                want.push((name, expected));
            }
            prop_assert_eq!(got, want, "{}", function);
        }
    }
}
