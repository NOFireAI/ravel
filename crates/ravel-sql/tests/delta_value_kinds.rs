//! The SQL `samples` table refuses a series stored under a delta kind
//! (ADR-5698 decision 3) with the typed fetch error, never rows: a `value` is
//! read as cumulative. Nothing writes a delta kind in production, so the
//! segment writer builds the objects here.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use ravel_catalog::{Catalog, CatalogConfig};
use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{keys, publish, record};
use ravel_object_store::ObjectStoreBackend;
use ravel_object_store::memory::MemoryStore;
use ravel_query::{FetchError, LogSegmentFetcher, SegmentFetcher};
use ravel_segment::{
    HistogramCounts, HistogramSample, HistogramValue, IngestBounds, ResetHint, SegmentIdentity,
    SegmentVersion, SegmentWriter, SeriesInputV3, SeriesValues, ValueKind,
};
use ravel_sql::{ErrorClass, SqlConfig, SqlError, SqlExecutor, SqlRequest};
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

/// `sql`'s row count, or its error.
async fn run(store: &Arc<MemoryStore>, token: &CommitToken, sql: &str) -> Result<usize, SqlError> {
    let backend: Arc<dyn ObjectStoreBackend> = store.clone();
    let catalog =
        Arc::new(Catalog::new(backend.clone(), CatalogConfig::default()).expect("catalog"));
    let executor = SqlExecutor::new(
        catalog,
        SegmentFetcher::new(backend.clone()),
        LogSegmentFetcher::new(backend.clone()),
        ravel_sql::SpanSegmentFetcher::new(backend),
        SqlConfig::default(),
        1 << 30,
    );
    let outcome = executor
        .execute(
            TenantId::new(TENANT).hash(),
            &SqlRequest {
                sql: sql.to_string(),
                window: TimeRange {
                    start_ns: 0,
                    end_ns: NOW,
                },
                window_defaulted: false,
                min_tokens: vec![ravel_sql::MinCommitToken::from(token.clone())],
                now_ns: NOW,
                deadline: Duration::from_secs(30),
                row_window: false,
                max_rows: None,
                budgets: None,
            },
        )
        .await?;
    Ok(outcome.output.batches().iter().map(|b| b.num_rows()).sum())
}

#[tokio::test]
async fn the_samples_table_refuses_a_delta_series() {
    for kind in [ValueKind::DeltaScalar, ValueKind::DeltaHistogram] {
        let store = Arc::new(MemoryStore::new());
        let inputs = vec![series("c", ValueKind::Scalar), series("d", kind)];
        let token = publish(&store, 1, SegmentVersion::V8, inputs).await;
        for sql in [
            "SELECT ts, value FROM samples",
            "SELECT count(*) FROM samples",
            "SELECT ts, value FROM samples WHERE label(labels, '__name__') = 'd'",
        ] {
            let err = match run(&store, &token, sql).await {
                Err(err) => err,
                Ok(rows) => panic!("{sql}: {kind} answered {rows} rows"),
            };
            // A plan with an exchange shares one error between its partitions,
            // which keeps the class and the message but not the variant.
            match &err {
                SqlError::Fetch(FetchError::UnsupportedValueKind { kind: got, .. }) => {
                    assert_eq!(*got, kind, "{sql}");
                }
                SqlError::Shared { .. } => {}
                other => panic!("{sql}: {other:?}"),
            }
            assert_eq!(err.class(), ErrorClass::Unsupported);
            assert_eq!(
                err.client_message(),
                format!("a matched series has value kind {kind}, which queries do not support")
            );
        }
        // The cumulative series of the same RSEG 8 object still answers.
        let sql = "SELECT ts, value FROM samples WHERE label(labels, '__name__') = 'c'";
        assert_eq!(run(&store, &token, sql).await.expect("cumulative"), 2);
    }
}
