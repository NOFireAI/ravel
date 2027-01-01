//! OTLP decode and normalization into Ravel canonical metric and log
//! batches.
//!
//! Gauge and Sum `NumberDataPoint`s, plus Histogram and Summary data points
//! exploded into Prometheus-convention scalar series (ADR-0016), and
//! `ExponentialHistogram` data points admitted as native histogram samples
//! (ADR-0017). Delta temporality is refused unless [`DeltaGate`] is open
//! (ADR-5698). Resource attributes flatten into labels per
//! the standard Prometheus mapping; see ADR-0005 note.
//!
//! Logs take a parallel path: `logs_normalize` maps an
//! `ExportLogsServiceRequest` to canonical log records carrying a log stream
//! identity (ADR-0029), computed once per `ScopeLogs` from the resource and
//! scope attributes. `logs_direct` walks the same request's protobuf bytes
//! straight into columnar pieces, one per shard, and bails to that path on
//! anything it cannot take as sent (ADR-5213).
//!
//! Traces take a third path: `traces_normalize` maps an
//! `ExportTraceServiceRequest` to canonical spans (ADR-0041). Spans have no
//! stream identity at all, so resource and scope attributes are merged into
//! each span's single `attrs` map instead of feeding an identity hash.

pub mod label_projection;
pub mod limits;
pub mod logs_direct;
pub mod logs_limits;
pub mod logs_normalize;
pub mod metadata;
pub mod normalize;
pub mod promcompat;
pub mod traces_limits;
pub mod traces_normalize;

pub use label_projection::{
    ProjectedLabelBytes, RESOLVED_LABEL_OVERHEAD_BYTES, project_log_resolved_label_bytes,
    project_resolved_label_bytes, project_span_resolved_label_bytes, resource_prefix_bytes,
};
pub use limits::{
    AdmissionClass, DEFAULT_MAX_RESOLVED_LABEL_BYTES_PER_REQUEST, DeltaGate, DeltaRefusalCause,
    IngestLimits, NormalizeRejectCounts, Rejection, TemporalityCause,
    resource_attrs_dropped_from_rejections,
};
pub use logs_limits::{LogIngestLimits, LogRejection};
pub use logs_normalize::{
    LogNormalizeOutput, NormalizedLogRecord, normalize_logs, normalize_logs_projected,
};
pub use metadata::{MetricKind, MetricMetadata};
pub use normalize::{
    MetricsNormalizeResult, NormalizeOutput, NormalizedHistogramPoint, NormalizedPoint,
    ResourceAttrValue, admit_resource_labels, apply_ipcrypt, apply_ipcrypt_as_sent,
    build_resource_labels_from, normalize_metrics, normalize_metrics_with_exemplars,
    normalize_metrics_with_metadata, normalize_metrics_with_metadata_projected,
};
/// The temporality [`NormalizedPoint`] and [`NormalizedHistogramPoint`] carry,
/// under this crate's name so a caller building one needs no segment import.
pub use ravel_segment::merge::Temporality;
pub use traces_limits::{SpanIngestLimits, SpanRejection};
pub use traces_normalize::{
    NormalizedSpan, SpanNormalizeOutput, normalize_traces, normalize_traces_projected,
};
