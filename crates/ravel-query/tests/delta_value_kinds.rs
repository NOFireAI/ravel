//! RSEG 8 on the query path (ADR-5698). A series stored under a delta kind is
//! a typed [`FetchError::UnsupportedValueKind`] on every public sample fetch
//! whose callers read a sample as cumulative: `ravel-cli export` refuses it that
//! way. SQL `samples` asks for delta samples by a fetch of their own and names
//! each row's temporality. The PromQL engine reads them tagged as such, and
//! evaluates them by the rules of decision 7. The segment writer builds the
//! objects here; `ravel-server`'s delta ingest tests cover the ones ingest
//! writes.
//!
//! Cumulative series read the same from an RSEG 7 and an RSEG 8 object.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use ravel_catalog::{Catalog, CatalogConfig, SegmentRef};
use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{keys, publish, record};
use ravel_object_store::ObjectStoreBackend;
use ravel_object_store::memory::MemoryStore;
use ravel_promql::{Annotations, FloatHistogram, RangeValue, Value};
use ravel_query::{
    EngineConfig, FetchError, PhaseAccounting, QueryEngine, QueryError, SegmentFetcher,
};
use ravel_segment::{
    HistogramCounts, HistogramSample, HistogramValue, IngestBounds, ResetHint, SegmentIdentity,
    SegmentVersion, SegmentWriter, SeriesInputV3, SeriesValues, ValueKind,
};
use ravel_types::{
    CommitToken, Label, LabelSet, METRIC_NAME_LABEL, Sample, SeriesId, Signal, TenantId, TimeRange,
};
use uuid::Uuid;

const NS: i64 = 1_000_000_000;
const T: i64 = 1_000 * NS;
/// Read time, after every sample.
const NOW: i64 = T + NS;
const TENANT: &str = "tenant-a";

fn labels(metric: &str) -> LabelSet {
    LabelSet::new(vec![Label {
        name: METRIC_NAME_LABEL.to_string(),
        value: metric.to_string(),
    }])
    .expect("valid labels")
}

/// Two samples of `metric` in the shape `kind` stores.
fn series(metric: &str, kind: ValueKind) -> SeriesInputV3 {
    series_at(metric, kind, [T - NS, T])
}

/// The value of every scalar sample, and the count and sum of every histogram.
const SCALAR: f64 = 2.5;
const COUNT: f64 = 3.0;

fn series_at(metric: &str, kind: ValueKind, times: [i64; 2]) -> SeriesInputV3 {
    let values = if kind.is_histogram() {
        let value = |count: u64| HistogramValue {
            scale: 0,
            zero_threshold: 0.0,
            sum: Some(count as f64),
            custom_values: None,
            positive_spans: Vec::new(),
            negative_spans: Vec::new(),
            counts: HistogramCounts::Int {
                zero_count: count,
                count,
                positive: Vec::new(),
                negative: Vec::new(),
            },
            reset_hint: ResetHint::Gauge,
        };
        let sample = |ts_ns| HistogramSample {
            ts_ns,
            value: value(COUNT as u64),
        };
        SeriesValues::Histogram(times.map(sample).to_vec())
    } else {
        SeriesValues::Scalar(
            times
                .map(|ts_ns| Sample {
                    ts_ns,
                    value: SCALAR,
                })
                .to_vec(),
        )
    };
    let labels = labels(metric);
    SeriesInputV3 {
        series_id: SeriesId::compute(&TenantId::new(TENANT), metric, &labels).expect("series id"),
        labels,
        value_kind: kind,
        values,
    }
}

/// Commits one segment of `series` at `version` and returns its token.
async fn publish(
    store: &MemoryStore,
    seq: u64,
    version: SegmentVersion,
    series: Vec<SeriesInputV3>,
) -> CommitToken {
    let writer_id = Uuid::from_u128(7);
    let tenant_hash = TenantId::new(TENANT).hash();
    let written = SegmentWriter::write_histograms_with_exemplars_at(
        version,
        series,
        SegmentIdentity {
            tenant_hash: tenant_hash.0,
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
        tenant_hash,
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
        min_ingest_ts_ns: 0,
        max_ingest_ts_ns: 0,
        segment_format_version: u32::from(version.number()),
        created_unix_ns: 42,
        ingest_hour_bucket: 0,
    })
    .expect("valid commit record");
    let data_key = keys::reconstruct_data_key(&rec).expect("data key");
    publish::put_data_object(store, &data_key, written.bytes)
        .await
        .expect("put data object");
    publish::publish(store, &rec, &RetryPolicy::default())
        .await
        .expect("publish")
}

const DELTA_KINDS: [ValueKind; 2] = [ValueKind::DeltaScalar, ValueKind::DeltaHistogram];

fn catalog(store: &Arc<MemoryStore>) -> Arc<Catalog> {
    let backend: Arc<dyn ObjectStoreBackend> = store.clone();
    Arc::new(Catalog::new(backend, CatalogConfig::default()).expect("catalog"))
}

async fn segments(store: &Arc<MemoryStore>, tokens: &[CommitToken]) -> Vec<SegmentRef> {
    let window = TimeRange {
        start_ns: 0,
        end_ns: NOW,
    };
    catalog(store)
        .resolve(
            &TenantId::new(TENANT).hash(),
            Signal::Metrics,
            window,
            tokens,
            NOW,
        )
        .await
        .expect("resolve")
        .segments
}

fn assert_refused<T: std::fmt::Debug>(result: Result<T, FetchError>, kind: ValueKind) {
    match result {
        Err(FetchError::UnsupportedValueKind {
            series_id,
            kind: got,
            ..
        }) => {
            assert_eq!(got, kind);
            assert_eq!(series_id, series("d", kind).series_id);
        }
        other => panic!("expected {kind} refused, got {other:?}"),
    }
}

/// Every sample fetch refuses both delta kinds, also the fetch that would have
/// dropped the series for its shape: a scalar-only read of a `DeltaHistogram`
/// and a histogram-only read of a `DeltaScalar`. The cumulative series beside
/// it does not make the read partial.
#[tokio::test]
async fn every_sample_fetch_refuses_a_delta_series() {
    let tenant = TenantId::new(TENANT).hash();
    for kind in DELTA_KINDS {
        let store = Arc::new(MemoryStore::new());
        let inputs = vec![series("c", ValueKind::Scalar), series("d", kind)];
        let token = publish(&store, 1, SegmentVersion::V8, inputs).await;
        let segments = segments(&store, &[token]).await;
        assert_eq!(segments.len(), 1);
        let seg = &segments[0];
        let fetcher = SegmentFetcher::new(store.clone());

        assert_refused(fetcher.fetch(tenant, seg, &[]).await, kind);
        assert_refused(fetcher.fetch_soa(tenant, seg, &[]).await, kind);
        assert_refused(fetcher.fetch_histograms(tenant, seg, &[]).await, kind);
        assert_refused(
            fetcher.fetch_soa_and_histograms(tenant, seg, &[]).await,
            kind,
        );

        // Labels carry no samples, so a listing still shows the series.
        let mut listed: Vec<_> = fetcher
            .fetch_series(tenant, seg, &[])
            .await
            .expect("list")
            .into_iter()
            .map(|e| {
                (
                    e.labels.get(METRIC_NAME_LABEL).unwrap().to_string(),
                    e.value_kind,
                )
            })
            .collect();
        listed.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            listed,
            vec![
                ("c".to_string(), ValueKind::Scalar),
                ("d".to_string(), kind)
            ]
        );
    }
}

/// The fetch under SQL `samples` returns each scalar series under the kind it is
/// stored as, and counts a histogram of either temporality as skipped.
///
/// FLIP: `fetch_soa_with_delta_phase_accounted` passing `DeltaSeries::Refuse`
/// fails the fetch.
#[tokio::test]
async fn the_fetch_for_delta_samples_tags_every_series_with_its_kind() {
    let tenant = TenantId::new(TENANT).hash();
    let store = Arc::new(MemoryStore::new());
    let inputs = vec![
        series("c", ValueKind::Scalar),
        series("ch", ValueKind::Histogram),
        series("d", ValueKind::DeltaScalar),
        series("dh", ValueKind::DeltaHistogram),
    ];
    let token = publish(&store, 1, SegmentVersion::V8, inputs).await;
    let segments = segments(&store, &[token]).await;
    let (fetched, stats) = SegmentFetcher::new(store.clone())
        .fetch_soa_with_delta_phase_accounted(tenant, &segments[0], &[], &PhaseAccounting::new())
        .await
        .expect("fetch");
    let mut got: Vec<_> = fetched
        .iter()
        .map(|s| {
            let metric = s.labels.get(METRIC_NAME_LABEL).expect("name").to_string();
            (metric, s.value_kind, s.values.clone())
        })
        .collect();
    got.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        got,
        [
            ("c".to_string(), ValueKind::Scalar, vec![SCALAR; 2]),
            ("d".to_string(), ValueKind::DeltaScalar, vec![SCALAR; 2]),
        ]
    );
    assert_eq!(stats.histogram_series_skipped, 2);
}

async fn instant_annotated(
    store: &Arc<MemoryStore>,
    query: &str,
    tokens: &[CommitToken],
) -> Result<(Value, Annotations), QueryError> {
    let backend: Arc<dyn ObjectStoreBackend> = store.clone();
    QueryEngine::new(catalog(store), backend, EngineConfig::default())
        .instant_with_stats_annotated(
            TenantId::new(TENANT).hash(),
            query,
            T / 1_000_000,
            tokens,
            NOW,
            Duration::from_secs(30),
        )
        .await
        .map(|(value, annotations, _)| (value, annotations))
}

async fn instant(
    store: &Arc<MemoryStore>,
    query: &str,
    tokens: &[CommitToken],
) -> Result<Value, QueryError> {
    let (value, _) = instant_annotated(store, query, tokens).await?;
    Ok(value)
}

/// Over the steps `T - 120 s` to `T`, 30 s apart. Only the last one is at or
/// after a sample of [`series`].
async fn range_annotated(
    store: &Arc<MemoryStore>,
    query: &str,
    tokens: &[CommitToken],
) -> Result<(RangeValue, Annotations), QueryError> {
    let backend: Arc<dyn ObjectStoreBackend> = store.clone();
    let t_ms = T / 1_000_000;
    QueryEngine::new(catalog(store), backend, EngineConfig::default())
        .range_hist_with_stats_annotated(
            TenantId::new(TENANT).hash(),
            query,
            t_ms - 120_000,
            t_ms,
            30_000,
            tokens,
            NOW,
            Duration::from_secs(30),
        )
        .await
        .map(|(value, annotations, _)| (value, annotations))
}

/// One element's value.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Got {
    Float(f64),
    /// A native histogram's count and sum.
    Histogram(f64, f64),
}

use Got::{Float, Histogram};

fn got(value: f64, histogram: Option<&FloatHistogram>) -> Got {
    histogram.map_or(Float(value), |h| Histogram(h.count, h.sum))
}

fn vector(value: &Value) -> Vec<Got> {
    match value {
        Value::Vector(v) => v
            .iter()
            .map(|s| got(s.value, s.histogram.as_ref()))
            .collect(),
        other => panic!("expected a vector, got {other:?}"),
    }
}

/// `(ts_ns, value)` of every element of every series, in time order.
fn matrix(value: &RangeValue) -> Vec<(i64, Got)> {
    let RangeValue::Matrix(series) = value else {
        panic!("expected a matrix, got {value:?}");
    };
    let mut out: Vec<_> = series
        .iter()
        .flat_map(|(_, samples)| samples)
        .map(|s| (s.ts_ns, got(s.value, s.histogram.as_ref())))
        .collect();
    out.sort_by_key(|(ts, _)| *ts);
    out
}

fn answered(value: &Value) -> usize {
    vector(value).len()
}

/// Every way a query reads samples answers a delta series, scalar and
/// histogram, in an instant and in a range query, with the same value at the
/// step both evaluate and no warning about its temporality. The range query has no value at the
/// steps before the samples.
#[tokio::test]
async fn promql_evaluates_a_delta_series() {
    let sum = 2.0 * SCALAR;
    let one = Histogram(COUNT, COUNT);
    let both = Histogram(2.0 * COUNT, 2.0 * COUNT);
    let rate = Histogram(2.0 * COUNT / 300.0, 2.0 * COUNT / 300.0);
    let queries: [(&str, Option<Got>, Option<Got>); 23] = [
        ("d", Some(Float(SCALAR)), Some(one)),
        ("d @ 1000", Some(Float(SCALAR)), Some(one)),
        ("-d", Some(Float(-SCALAR)), Some(Histogram(-COUNT, -COUNT))),
        ("sum(d)", Some(Float(SCALAR)), Some(one)),
        ("absent(d)", None, None),
        ("rate(d[5m])", Some(Float(sum / 300.0)), Some(rate)),
        ("increase(d[5m])", Some(Float(sum)), Some(both)),
        ("irate(d[5m])", Some(Float(SCALAR)), Some(one)),
        ("resets(d[5m])", Some(Float(0.0)), Some(Float(0.0))),
        // One sample is enough for the first two and not for the third.
        ("rate(d[1s])", Some(Float(SCALAR)), Some(one)),
        ("increase(d[1s])", Some(Float(SCALAR)), Some(one)),
        ("irate(d[1s])", None, None),
        ("changes(d[5m])", Some(Float(0.0)), Some(Float(0.0))),
        ("sum_over_time(d[5m])", Some(Float(sum)), Some(both)),
        ("count_over_time(d[5m])", Some(Float(2.0)), Some(Float(2.0))),
        ("last_over_time(d[5m])", Some(Float(SCALAR)), Some(one)),
        (
            "present_over_time(d[5m])",
            Some(Float(1.0)),
            Some(Float(1.0)),
        ),
        ("absent_over_time(d[5m])", None, None),
        ("predict_linear(d[5m], 60)", Some(Float(SCALAR)), None),
        ("quantile_over_time(0.5, d[5m])", Some(Float(SCALAR)), None),
        ("sum(rate(d[5m]))", Some(Float(sum / 300.0)), Some(rate)),
        (
            "histogram_quantile(0.9, rate(d[5m]))",
            None,
            // Every observation is in the zero bucket.
            Some(Float(0.0)),
        ),
        (
            "sum(increase(d[5m])) / count(d)",
            Some(Float(sum)),
            Some(both),
        ),
    ];
    for delta in DELTA_KINDS {
        let store = Arc::new(MemoryStore::new());
        let inputs = vec![series("c", ValueKind::Scalar), series("d", delta)];
        let tokens = [publish(&store, 1, SegmentVersion::V8, inputs).await];
        for (query, scalar, histogram) in &queries {
            let want = if delta.is_histogram() {
                histogram
            } else {
                scalar
            };
            let (value, annotations) = instant_annotated(&store, query, &tokens)
                .await
                .unwrap_or_else(|e| panic!("instant {delta} {query}: {e}"));
            let want: Vec<Got> = want.iter().copied().collect();
            // A float series with no `le` label is no classic histogram.
            let warnings =
                usize::from(query.starts_with("histogram_quantile") && !delta.is_histogram());
            assert_eq!(vector(&value), want, "instant {delta} {query}");
            assert_eq!(annotations.warnings().len(), warnings, "{delta} {query}");

            let (value, annotations) = range_annotated(&store, query, &tokens)
                .await
                .unwrap_or_else(|e| panic!("range {delta} {query}: {e}"));
            assert_eq!(annotations.warnings().len(), warnings, "{delta} {query}");
            let (before, at_t): (Vec<_>, Vec<_>) =
                matrix(&value).into_iter().partition(|(ts, _)| *ts < T);
            let at_t: Vec<Got> = at_t.into_iter().map(|(_, v)| v).collect();
            assert_eq!(at_t, want, "range {delta} {query}");
            // `@` has the samples at every step, and an absence is 1 where
            // there are none.
            let early = if query.contains('@') || query.starts_with("absent") {
                4
            } else {
                0
            };
            assert_eq!(before.len(), early, "range {delta} {query}");
        }
    }
}

/// `rate`, `increase`, `irate` and `resets` over a subquery that reads delta
/// samples are refused with the typed error of an unsupported construct. Other
/// functions over it are answered, and so is the same subquery over a
/// cumulative series.
#[tokio::test]
async fn a_counter_function_over_a_subquery_of_delta_samples_is_unsupported() {
    let store = Arc::new(MemoryStore::new());
    let inputs = vec![
        series("c", ValueKind::Scalar),
        series("d", ValueKind::DeltaScalar),
    ];
    let tokens = [publish(&store, 1, SegmentVersion::V8, inputs).await];
    for function in ["rate", "increase", "irate", "resets"] {
        let query = format!("{function}(d[5m:1s])");
        let refused = [
            instant(&store, &query, &tokens).await.expect_err(&query),
            range_annotated(&store, &query, &tokens)
                .await
                .expect_err(&query),
        ];
        for err in refused {
            match &err {
                QueryError::Eval(ravel_promql::Error::Unsupported { construct }) => assert_eq!(
                    *construct,
                    format!("{function} over a subquery that reads delta samples")
                ),
                other => panic!("{query}: {other:?}"),
            }
        }
        let cumulative = instant(&store, &format!("{function}(c[5m:1s])"), &tokens).await;
        assert_eq!(answered(&cumulative.expect("cumulative")), 1, "{function}");
    }
    for (query, want) in [
        ("count_over_time(d[5m:1s])", 2.0),
        ("max_over_time(increase(d[5m])[5m:1s])", 2.0 * SCALAR),
    ] {
        let value = instant(&store, query, &tokens).await.expect(query);
        assert_eq!(vector(&value), [Float(want)], "{query}");
    }
}

/// A series stored under both temporalities, in two objects: the windows that
/// hold both have no value and one warning, in both endpoints, and an instant
/// selector returns the newest sample.
#[tokio::test]
async fn a_window_across_a_change_of_temporality_has_no_value_and_a_warning() {
    let warning = "series {__name__=\"m\"} has both cumulative and delta samples where it is \
                   evaluated, so it has no value there";
    for (cumulative, delta, newest) in [
        (ValueKind::Scalar, ValueKind::DeltaScalar, Float(SCALAR)),
        (
            ValueKind::Histogram,
            ValueKind::DeltaHistogram,
            Histogram(COUNT, COUNT),
        ),
    ] {
        let store = Arc::new(MemoryStore::new());
        // Read at T - 120 s to T: the 90 s windows of the steps T - 60 s and
        // T - 30 s hold both kinds.
        let older = series_at("m", cumulative, [T - 130 * NS, T - 100 * NS]);
        let newer = series_at("m", delta, [T - 70 * NS, T]);
        let tokens = [
            publish(&store, 1, SegmentVersion::V8, vec![older]).await,
            publish(&store, 2, SegmentVersion::V8, vec![newer]).await,
        ];
        for query in ["count_over_time(m[90s])", "sum(count_over_time(m[90s]))"] {
            let (value, annotations) = range_annotated(&store, query, &tokens).await.expect(query);
            let want = [
                (T - 120 * NS, Float(1.0)),
                (T - 90 * NS, Float(2.0)),
                (T, Float(2.0)),
            ];
            assert_eq!(matrix(&value), want, "{query}");
            assert_eq!(annotations.warnings(), [warning], "{query}");
        }
        for query in ["rate(m[5m])", "sum(increase(m[5m]))", "irate(m[5m])"] {
            let (value, annotations) = instant_annotated(&store, query, &tokens)
                .await
                .expect(query);
            assert_eq!(vector(&value), [], "{query}");
            assert_eq!(annotations.warnings(), [warning], "{query}");
        }
        let (value, annotations) = instant_annotated(&store, "m", &tokens).await.expect("m");
        assert_eq!(vector(&value), [newest]);
        assert!(annotations.is_empty(), "{annotations:?}");
    }
}

/// A query whose window holds none of a series' delta samples reads the series
/// without a sample, while the object holding them was still selected.
#[tokio::test]
async fn a_window_without_a_delta_sample_is_empty() {
    let store = Arc::new(MemoryStore::new());
    let inputs = vec![
        series("c", ValueKind::Scalar),
        series("d", ValueKind::DeltaScalar),
    ];
    let tokens = [publish(&store, 1, SegmentVersion::V8, inputs).await];
    for query in ["d offset 1m", "c or d offset 1m"] {
        let value = instant(&store, query, &tokens).await.expect("instant");
        let want = usize::from(query.starts_with('c'));
        assert_eq!(answered(&value), want, "{query}");
    }
}

/// One bucket holding an RSEG 7 and an RSEG 8 object answers for both.
#[tokio::test]
async fn a_bucket_holding_rseg_7_and_8_reads_both() {
    let store = Arc::new(MemoryStore::new());
    let tokens = [
        publish(
            &store,
            1,
            SegmentVersion::V7,
            vec![series("seven", ValueKind::Scalar)],
        )
        .await,
        publish(
            &store,
            2,
            SegmentVersion::V8,
            vec![series("eight", ValueKind::Scalar)],
        )
        .await,
    ];
    let mut versions: Vec<u32> = segments(&store, &tokens)
        .await
        .iter()
        .map(|s| s.segment_format_version)
        .collect();
    versions.sort_unstable();
    assert_eq!(versions, vec![7, 8]);
    let query = r#"{__name__=~"seven|eight"}"#;
    let Value::Vector(vector) = instant(&store, query, &tokens).await.expect("instant") else {
        panic!("a selector returns a vector");
    };
    let mut got: Vec<_> = vector
        .iter()
        .map(|s| {
            let name = s.labels.get(METRIC_NAME_LABEL).unwrap().to_string();
            (name, s.value.to_bits())
        })
        .collect();
    got.sort();
    let value = SCALAR.to_bits();
    assert_eq!(
        got,
        vec![("eight".to_string(), value), ("seven".to_string(), value)]
    );
}
