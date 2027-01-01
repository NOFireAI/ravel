//! OTAP side of the delta-temporality ingest tests: batches whose root table a
//! test may rewrite, and the stream that sends them.
//! Included with `#[path]` beside `delta_ingest.rs`.

#![allow(dead_code, clippy::expect_used)]

use std::net::SocketAddr;
use std::sync::Arc;

use arrow::array::{ArrayRef, Int32Array, RecordBatch, UInt8Array, UInt16Array, UInt32Array};
use arrow::datatypes::Schema;
use arrow::ipc::writer::StreamWriter;
use ravel_otap::encode::{
    DataPointRow, HistogramMetricRow, HistogramPointRow, MetricKind, MetricRow,
    MetricsStreamEncoder,
};
use ravel_otap::normalize::{
    AGGREGATION_TEMPORALITY_CUMULATIVE, AGGREGATION_TEMPORALITY_DELTA,
    METRIC_TYPE_EXPONENTIAL_HISTOGRAM,
};
use ravel_otap::proto::experimental::arrow::v1::arrow_metrics_service_client::ArrowMetricsServiceClient;
use ravel_otap::proto::experimental::arrow::v1::{
    ArrowPayload, ArrowPayloadType, BatchArrowRecords, BatchStatus, StatusCode,
};
use ravel_otap::stream::{DecodedBatch, StreamConfig, StreamState};

pub const DELTA: i32 = AGGREGATION_TEMPORALITY_DELTA;
pub const CUMULATIVE: i32 = AGGREGATION_TEMPORALITY_CUMULATIVE;

const NS_PER_SEC: i64 = 1_000_000_000;

/// A monotonic Sum: PromQL names it `<name>_total`.
pub fn sum(name: &str, temporality: i32, points: &[(i64, f64)]) -> MetricRow {
    MetricRow {
        name: name.to_string(),
        kind: MetricKind::Sum {
            temporality,
            is_monotonic: true,
        },
        data_points: points
            .iter()
            .map(|&(ts, value)| DataPointRow {
                time_unix_nano: ts * NS_PER_SEC,
                value,
                flags: 0,
                exemplars: vec![],
                attrs: vec![],
            })
            .collect(),
    }
}

/// An explicit-bucket histogram over the bounds 1 and 2.
pub fn histogram(
    name: &str,
    temporality: i32,
    points: &[(i64, [u64; 3], f64)],
) -> HistogramMetricRow {
    HistogramMetricRow {
        name: name.to_string(),
        temporality,
        data_points: points
            .iter()
            .map(|&(ts, counts, sum)| HistogramPointRow {
                time_unix_nano: ts * NS_PER_SEC,
                count: counts.iter().sum(),
                sum: Some(sum),
                bucket_counts: counts.to_vec(),
                explicit_bounds: vec![1.0, 2.0],
                flags: 0,
                min: None,
                max: None,
                exemplars: vec![],
                attrs: vec![],
            })
            .collect(),
    }
}

/// The first batch of a stream.
pub fn batch(metrics: &[MetricRow], histograms: &[HistogramMetricRow]) -> BatchArrowRecords {
    MetricsStreamEncoder::new("delta-ingest")
        .expect("new encoder")
        .encode_batch_ext(0, metrics, histograms, &[])
        .expect("encode batch")
}

/// `batch` as the server decodes it.
pub fn decoded(batch: BatchArrowRecords) -> DecodedBatch {
    StreamState::new(StreamConfig::default())
        .decode(batch)
        .expect("decode batch")
}

/// `rows` as one payload of `kind`, an IPC stream with no zstd frame around it.
fn payload(kind: ArrowPayloadType, rows: &RecordBatch) -> ArrowPayload {
    let mut writer = StreamWriter::try_new(Vec::new(), &rows.schema()).expect("IPC stream");
    writer.write(rows).expect("write rows");
    ArrowPayload {
        schema_id: format!("rewritten-{}", kind as i32),
        r#type: kind as i32,
        record: writer.get_ref().clone().into(),
    }
}

/// `batch` with its METRICS table replaced by what `rewrite` makes of it.
fn with_root(
    mut batch: BatchArrowRecords,
    rewrite: impl FnOnce(RecordBatch) -> RecordBatch,
) -> BatchArrowRecords {
    let (_, root) = decoded(batch.clone())
        .payloads
        .into_iter()
        .find(|(kind, _)| *kind == ArrowPayloadType::UnivariateMetrics)
        .expect("a METRICS table");
    let slot = batch
        .arrow_payloads
        .iter_mut()
        .find(|payload| payload.r#type == ArrowPayloadType::UnivariateMetrics as i32)
        .expect("a METRICS payload");
    *slot = payload(ArrowPayloadType::UnivariateMetrics, &rewrite(root));
    batch
}

/// `rows` with the values of `column` replaced. Every column becomes nullable
/// and keeps its metadata, which says how its ids are encoded.
fn with_column(rows: RecordBatch, column: &str, values: ArrayRef) -> RecordBatch {
    let schema = rows.schema();
    let at = schema.index_of(column).expect("the column");
    let mut columns = rows.columns().to_vec();
    columns[at] = values;
    let fields = schema
        .fields()
        .iter()
        .map(|field| field.as_ref().clone().with_nullable(true));
    RecordBatch::try_new(Arc::new(Schema::new(fields.collect::<Vec<_>>())), columns)
        .expect("rewritten rows")
}

/// The `aggregation_temporality` column of a METRICS table.
pub enum TemporalityColumn {
    Holds(Vec<Option<i32>>),
    Missing,
}

/// `batch` with the temporality column a sender other than the encoder wrote.
pub fn with_temporality(batch: BatchArrowRecords, column: TemporalityColumn) -> BatchArrowRecords {
    const NAME: &str = "aggregation_temporality";
    with_root(batch, |root| match column {
        TemporalityColumn::Holds(values) => {
            with_column(root, NAME, Arc::new(Int32Array::from(values)))
        }
        TemporalityColumn::Missing => {
            let kept: Vec<usize> = (0..root.num_columns())
                .filter(|&i| root.schema().field(i).name() != NAME)
                .collect();
            assert_eq!(kept.len() + 1, root.num_columns());
            root.project(&kept).expect("project")
        }
    })
}

/// A batch whose only metric is a delta exponential histogram of `points`
/// points. The encoder writes none, so this is the METRICS table of a Sum with
/// the other type, and an `EXP_HISTOGRAM_DATA_POINTS` table of ids.
pub fn exponential_histogram_batch(points: u32) -> BatchArrowRecords {
    let mut batch = with_root(batch(&[sum("latency", DELTA, &[])], &[]), |root| {
        let types = UInt8Array::from(vec![METRIC_TYPE_EXPONENTIAL_HISTOGRAM]);
        with_column(root, "metric_type", Arc::new(types))
    });
    let ids = UInt32Array::from_iter_values(0..points);
    let parents = UInt16Array::from_iter_values((0..points).map(|_| 0));
    let rows = RecordBatch::try_from_iter([
        ("id", Arc::new(ids) as ArrayRef),
        ("parent_id", Arc::new(parents) as ArrayRef),
    ])
    .expect("exponential histogram rows");
    batch
        .arrow_payloads
        .push(payload(ArrowPayloadType::ExpHistogramDataPoints, &rows));
    batch
}

/// Send `batch` on a stream of its own in `mode`, and return the one status
/// that answers it.
pub async fn send(grpc: SocketAddr, mode: &'static str, batch: BatchArrowRecords) -> BatchStatus {
    let mut client = ArrowMetricsServiceClient::connect(format!("http://{grpc}"))
        .await
        .expect("connect to the gRPC listener");
    let mut request = tonic::Request::new(futures::stream::iter(vec![batch]));
    let metadata = request.metadata_mut();
    metadata.insert(
        "authorization",
        tonic::metadata::MetadataValue::from_static("Bearer testtoken"),
    );
    metadata.insert(
        "x-ravel-ingest-mode",
        tonic::metadata::MetadataValue::from_static(mode),
    );
    let mut statuses = client
        .arrow_metrics(request)
        .await
        .expect("the stream opens")
        .into_inner();
    statuses
        .message()
        .await
        .expect("read a batch status")
        .expect("one batch status")
}

pub fn assert_ok(status: &BatchStatus) {
    assert_eq!(status.status_code, StatusCode::Ok as i32, "{status:?}");
}

/// The batch was refused with a retryable status and nothing acknowledged.
pub fn assert_view_stale(status: &BatchStatus) {
    assert_eq!(
        status.status_code,
        StatusCode::Unavailable as i32,
        "{status:?}"
    );
    assert!(
        status.status_message.contains("sys/compat view is stale"),
        "{status:?}"
    );
}
