//! RSEG 8 on the query path (ADR-5698 decision 3). A series stored under a
//! delta kind is a typed [`FetchError::UnsupportedValueKind`] on every sample
//! read, never samples: evaluation reads a sample as cumulative. Nothing
//! writes a delta kind in production, so the segment writer builds the
//! objects here.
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
use ravel_promql::Value;
use ravel_query::{EngineConfig, FetchError, QueryEngine, QueryError, SegmentFetcher};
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
    let times = [T - NS, T];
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
            value: value(3),
        };
        SeriesValues::Histogram(times.map(sample).to_vec())
    } else {
        SeriesValues::Scalar(times.map(|ts_ns| Sample { ts_ns, value: 2.5 }).to_vec())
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

async fn instant(
    store: &Arc<MemoryStore>,
    query: &str,
    tokens: &[CommitToken],
) -> Result<Value, QueryError> {
    let backend: Arc<dyn ObjectStoreBackend> = store.clone();
    QueryEngine::new(catalog(store), backend, EngineConfig::default())
        .instant(
            TenantId::new(TENANT).hash(),
            query,
            T / 1_000_000,
            tokens,
            NOW,
            Duration::from_secs(30),
        )
        .await
        .map(|(value, _)| value)
}

/// PromQL over a delta series is the typed error through the engine, for a
/// bare selector and under `rate`, while a query of the cumulative series in
/// the same object is answered.
#[tokio::test]
async fn promql_refuses_a_delta_series_and_answers_its_neighbour() {
    for kind in DELTA_KINDS {
        let store = Arc::new(MemoryStore::new());
        let inputs = vec![series("c", ValueKind::Scalar), series("d", kind)];
        let tokens = [publish(&store, 1, SegmentVersion::V8, inputs).await];
        for query in ["d", "rate(d[5m])"] {
            match instant(&store, query, &tokens).await {
                Err(QueryError::Fetch(err)) => assert_refused::<()>(Err(err), kind),
                other => panic!("{query}: expected {kind} refused, got {other:?}"),
            }
        }
        let Value::Vector(vector) = instant(&store, "c", &tokens).await.expect("instant") else {
            panic!("a selector returns a vector");
        };
        assert_eq!(vector.len(), 1);
        assert_eq!(vector[0].value.to_bits(), 2.5f64.to_bits());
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
    let value = 2.5f64.to_bits();
    assert_eq!(
        got,
        vec![("eight".to_string(), value), ("seven".to_string(), value)]
    );
}
