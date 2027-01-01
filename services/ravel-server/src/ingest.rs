//! OTLP-transport-agnostic ingest logic shared by the HTTP and gRPC handlers.

use std::borrow::Cow;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsPartialSuccess, ExportMetricsServiceRequest, ExportMetricsServiceResponse,
};
use opentelemetry_proto::tonic::metrics::v1::{AggregationTemporality, metric::Data};
use ravel_ingest::{
    AdmissionController, DeltaRefusal, IngestByteBudget, IngestByteCharge, IngestByteShed,
    IngestExemplar, IngestPoint, IngestRouter, MetadataSink, RequestRejection, WriteError,
    WriteMode, plausible_ingest_clock,
};
use ravel_otlp::normalize::normalize_metrics_with_metadata_projected;
use ravel_otlp::{DeltaGate, DeltaRefusalCause, IngestLimits, NormalizeRejectCounts, Rejection};
use ravel_types::{CommitToken, ExemplarCap, SeriesId, TenantId};

use crate::ingest_admission::PendingAckHandle;
use crate::ingest_concurrency::IngestPermitHandle;

pub struct IngestState {
    pub router: Arc<IngestRouter>,
    /// The admission limits, without the delta gate: a request is normalized
    /// under [`IngestState::request_limits`], which sets it.
    pub limits: IngestLimits,
    pub ack_deadline: Duration,
    /// Tenant admission (ADR-0051): series-creation-rate and active-series
    /// cap (layer 4). Body size and byte rate (layers 1-2) are enforced
    /// upstream of `handle_export`, at the transport handler, on undecoded
    /// wire bytes.
    pub admission: Arc<AdmissionController>,
    /// Recovery-manifest writer (ADR-0050 section 3), `Some` only on a keyed
    /// bucket. `handle_export` ensures the tenant's manifest before its first
    /// write; `None` (an unkeyed bucket) is a no-op.
    pub recovery: Option<Arc<crate::tenancy::RecoveryManifestWriter>>,
    /// Durable shard_count provisioning-record writer (ADR-0050 section 5).
    /// `handle_export` pins the (tenant, Metrics) record on the tenant's first
    /// write and fails the request on a `shard_count` mismatch. `Some` in the
    /// ingest modes; `None` (e.g. a unit test) is a no-op.
    pub provisioning: Option<Arc<crate::provisioning::ProvisioningRecordWriter>>,
    /// The one-per-process metric metadata sink (ADR-0085 decision 1). Every
    /// ingest surface shares this one `Arc`; `handle_export` hands it what
    /// normalization decoded, synchronously and off the acknowledgement path.
    /// `None` in a unit test or a mode that captures no metadata.
    pub metadata_sink: Option<Arc<MetadataSink>>,
    /// Per-tenant counter for normalization's own admission decisions
    /// (ADR-0051 section 3, layer 3), rendered as the `skew` and `structural`
    /// reasons of `ravel_admission_rejected_total`. Every ingest surface shares
    /// this one `Arc`, so the counter does not move when a fleet switches
    /// transport.
    pub normalize_metrics: Arc<crate::normalize_reject_metrics::NormalizeRejectMetrics>,
    /// The process-wide ingest byte budget (ADR-0069), the same `Arc` the
    /// router charges. `handle_export` charges a request's projected
    /// resolved-label bytes to it for the duration of normalization (ADR-2708
    /// D2).
    pub budget: Arc<IngestByteBudget>,
    /// The process's IPCrypt policy (ADR-2993), shared by every ingest
    /// surface. `handle_export` resolves the tenant's rule set from it and
    /// hands that to projection and normalization.
    pub ipcrypt: Arc<crate::ipcrypt::IpcryptPolicy>,
}

impl IngestState {
    /// The limits one request of `tenant` is normalized under (ADR-5698
    /// decision 3). `holds_delta` is whether it holds delta points. Only then
    /// is the gate decided, from what the metrics router answers now, since the
    /// active `rseg` version changes while the process runs. A request calls
    /// this once and hands the result to its projection and its normalizer.
    ///
    /// An error is the router's retryable refusal of a policy view that does
    /// not know the active version. The caller stops there: going on would drop
    /// the delta points and acknowledge the request.
    pub(crate) async fn request_limits(
        &self,
        tenant: &TenantId,
        holds_delta: bool,
    ) -> Result<Cow<'_, IngestLimits>, IngestRequestError> {
        if !holds_delta {
            return Ok(Cow::Borrowed(&self.limits));
        }
        let delta = match self.router.check_delta(tenant).await {
            Ok(()) => DeltaGate::Accept,
            Err(WriteError::DeltaRefused(refusal)) => DeltaGate::Refuse(match refusal {
                DeltaRefusal::RsegNotActive { active } => {
                    DeltaRefusalCause::RsegNotActive { active }
                }
                DeltaRefusal::NoActivationPolicy { .. } => DeltaRefusalCause::NoActivationPolicy,
            }),
            Err(unknown) => return Err(IngestRequestError::Write(unknown)),
        };
        Ok(Cow::Owned(IngestLimits {
            delta,
            ..self.limits.clone()
        }))
    }
}

/// Whether `request` holds a data point of a metric of delta temporality.
pub(crate) fn holds_delta_point(request: &ExportMetricsServiceRequest) -> bool {
    request
        .resource_metrics
        .iter()
        .flat_map(|resource| &resource.scope_metrics)
        .flat_map(|scope| &scope.metrics)
        .any(|metric| {
            let (temporality, empty) = match &metric.data {
                Some(Data::Sum(m)) => (m.aggregation_temporality, m.data_points.is_empty()),
                Some(Data::Histogram(m)) => (m.aggregation_temporality, m.data_points.is_empty()),
                Some(Data::ExponentialHistogram(m)) => {
                    (m.aggregation_temporality, m.data_points.is_empty())
                }
                Some(Data::Gauge(_) | Data::Summary(_)) | None => return false,
            };
            temporality == AggregationTemporality::Delta as i32 && !empty
        })
}

pub struct IngestOutcome {
    pub response: ExportMetricsServiceResponse,
    pub tokens: Vec<CommitToken>,
}

/// Failure from [`handle_export`]: either the tenant's admission limits
/// rejected the request (layer 4, ADR-0051) or the write itself failed.
#[derive(Debug, Clone)]
pub enum IngestRequestError {
    /// A whole-request, retryable-later rejection: series-creation-rate
    /// exceeded. No tokens are consumed on rejection.
    Admission(RequestRejection),
    /// The receiver's admission-time clock was implausible (below the 2020
    /// floor or non-representable, ADR-0051 amendment). No per-record
    /// decision is meaningful when the reference clock is nonsense, so the
    /// whole request is rejected with HTTP 503 / gRPC `UNAVAILABLE`; the fault
    /// is the replica's, and a retry against a healthy replica succeeds.
    ClockImplausible(String),
    /// The configured `shard_count` disagrees with this (tenant, signal)'s
    /// durable provisioning record (ADR-0050 section 5). The request fails
    /// rather than writing into a shard topology that hides the tenant's
    /// existing data; an operator must reconcile config with the record.
    Provisioning(String),
    /// The tenant's first touch was refused because the process's
    /// `sys/compat` view is stale (ADR-4233 decision 4): a record created now
    /// could miss an activation's fence. Whole-request HTTP 503 / gRPC
    /// `UNAVAILABLE`; retryable once the view refreshes.
    CompatRefused(String),
    /// The tenant's IPCrypt rule set could not be resolved from the policy
    /// (ADR-2993). Nothing is stored: writing the configured values in the
    /// clear is the one outcome the policy exists to prevent. The detail
    /// (tenant hash, rule key) is in the server log, not in this error.
    IpcryptRules,
    Write(WriteError),
}

impl From<crate::provisioning::FirstTouchError> for IngestRequestError {
    fn from(err: crate::provisioning::FirstTouchError) -> Self {
        if err.is_retryable() {
            IngestRequestError::CompatRefused(err.to_string())
        } else {
            IngestRequestError::Provisioning(err.to_string())
        }
    }
}

impl std::fmt::Display for IngestRequestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            IngestRequestError::Admission(rejection) => write!(f, "{}", rejection.reason),
            IngestRequestError::ClockImplausible(msg) => write!(f, "{msg}"),
            IngestRequestError::Provisioning(msg) => write!(f, "{msg}"),
            IngestRequestError::CompatRefused(msg) => write!(f, "{msg}"),
            IngestRequestError::IpcryptRules => {
                f.write_str(crate::ipcrypt::TENANT_RULES_UNAVAILABLE)
            }
            IngestRequestError::Write(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for IngestRequestError {}

impl IngestRequestError {
    /// Whether a client may reasonably retry the whole request. An
    /// admission rejection is always retryable later, once the tenant's
    /// bucket refills; delegates to [`WriteError::is_retryable`] otherwise. A
    /// provisioning mismatch is an operator misconfiguration, not a transient
    /// condition, so a naive client retry cannot succeed.
    pub fn is_retryable(&self) -> bool {
        match self {
            IngestRequestError::Admission(_) => true,
            // The bad clock is the replica's; a retry against a healthy one works.
            IngestRequestError::ClockImplausible(_) => true,
            IngestRequestError::Provisioning(_) => false,
            IngestRequestError::CompatRefused(_) => true,
            // A policy the operator must fix; the cache retries each write,
            // but a client retry against the same policy fails the same way.
            IngestRequestError::IpcryptRules => false,
            IngestRequestError::Write(err) => err.is_retryable(),
        }
    }
}

/// Upper bound on the assembled `error_message` byte length. Without a cap,
/// a request rejected across many distinct reasons (e.g. one per data point,
/// each with a different oversized label) would still produce an unbounded
/// response string even after aggregation collapses identical reasons.
/// Chosen to comfortably fit a handful of readable rejection
/// messages (each well under 200 bytes) while staying far under typical
/// HTTP header/body sanity limits.
const MAX_ERROR_MESSAGE_BYTES: usize = 4096;

/// How many recent rejection groups [`collapse_rejection_variants`] compares a
/// new rejection against before giving up and starting a new group. Comfortably
/// above the number of distinct reasons a real request produces (the metrics
/// [`Rejection`] enum has under thirty variants in total), and small enough that
/// the scan stays a constant factor rather than turning the collapse quadratic
/// on a request whose reasons genuinely are all distinct.
const MAX_PREGROUPED_VARIANTS: usize = 16;

/// Charges the resolved-label bytes normalization is projected to build
/// (ADR-2708 D2) to the ingest byte budget, before it builds them. A
/// projection over `max_projected` charges nothing: the normalizer rejects
/// that request whole before allocating a label, so there is nothing to hold
/// budget for, and the sender gets the partial-success rejection rather than
/// a 429 it would retry. The caller holds the guard across normalization and
/// drops it before the router takes its own charge, so the two never coexist.
pub(crate) fn charge_projected_labels(
    budget: &Arc<IngestByteBudget>,
    projected: usize,
    max_projected: usize,
) -> Result<IngestByteCharge, IngestByteShed> {
    let bytes = if projected > max_projected {
        0
    } else {
        u64::try_from(projected).unwrap_or(u64::MAX)
    };
    budget.try_charge(bytes)
}

pub async fn handle_export(
    state: &IngestState,
    tenant: TenantId,
    mode: WriteMode,
    request: ExportMetricsServiceRequest,
    ingest_ts_ns: i64,
) -> Result<IngestOutcome, IngestRequestError> {
    handle_export_releasing(
        state,
        tenant,
        mode,
        request,
        ingest_ts_ns,
        &IngestPermitHandle::default(),
        &PendingAckHandle::default(),
    )
    .await
}

/// [`handle_export`] for a transport that holds the request's in-flight
/// permit: `permit` is released once the write is enqueued, before the
/// strict ack is awaited (ADR-2793 decision 4), so the ack wait holds no slot
/// of the in-flight ceiling. `pending_ack` carries the pending strict-ack
/// permit the admission layer took at the request head, which the router's
/// `submit_admitted` uses instead of taking its own; an empty handle leaves
/// the router to take it (issue #2805).
pub async fn handle_export_releasing(
    state: &IngestState,
    tenant: TenantId,
    mode: WriteMode,
    request: ExportMetricsServiceRequest,
    ingest_ts_ns: i64,
    permit: &IngestPermitHandle,
    pending_ack: &PendingAckHandle,
) -> Result<IngestOutcome, IngestRequestError> {
    // Receiver-clock plausibility (ADR-0051 amendment): the admission
    // clock must sit above the 2020 floor and yield a representable hour bucket
    // before it is used to build the normalize context. Checked first, before
    // any work: a nonsense reference clock makes no per-record decision
    // meaningful. Whole-request 503 / UNAVAILABLE, counted reason="clock".
    if let Err(msg) = plausible_ingest_clock(ingest_ts_ns) {
        state
            .admission
            .record_clock_rejection(&tenant, ravel_types::Signal::Metrics);
        return Err(IngestRequestError::ClockImplausible(msg));
    }
    // Record the tenant's recovery manifest on its first write in this process
    // (ADR-0050 section 3). Best-effort and off the durability path: see
    // `crate::tenancy::ensure_recovery_manifest`.
    crate::tenancy::ensure_recovery_manifest(&state.recovery, &tenant, ingest_ts_ns).await;

    // Pin (and validate) the (tenant, Metrics) shard_count provisioning record
    // on the tenant's first write (ADR-0050 section 5). A hard mismatch fails
    // this one request with a typed error; a store blip or corrupt record is
    // logged inside `ensure_provisioning_record` and ingest proceeds.
    crate::provisioning::ensure_provisioning_record(
        &state.provisioning,
        &tenant,
        ravel_types::Signal::Metrics,
        ingest_ts_ns,
    )
    .await?;

    // Admit points AND exemplars through a per-request cap, rather than the
    // `normalize_metrics` wrapper that builds the same throwaway cap and then
    // counts every admitted exemplar as dropped because it has nowhere to
    // store them. ADR-0047 decision 2 enforces the real per-series-per-window
    // budget per shard actor, with no cross-shard coordination
    // (`crates/ravel-ingest/src/shard.rs`); a transport-level cap only needs
    // to exist long enough to admit this request's exemplars into that path,
    // so it is built fresh here and dropped at the end of the call, exactly
    // like every other OTLP normalize entry point. A tenant-lived cap at this
    // layer was tried and reverted: `ExemplarCap`'s per-series map has no
    // eviction, so anything that outlives one request grows unbounded with
    // tenant x lifetime series cardinality (the same growth vector
    // `shard.rs`'s per-flush cap comment already rejected building one layer
    // lower).
    // The tenant's IPCrypt rules (ADR-2993): projection and normalization must
    // see the same set, since a ruled value's stored width differs from its
    // raw width.
    let rules = state
        .ipcrypt
        .rules_for(&tenant)
        .map_err(|_| IngestRequestError::IpcryptRules)?;
    let limits = state
        .request_limits(&tenant, holds_delta_point(&request))
        .await?;
    let projected = ravel_otlp::project_resolved_label_bytes(&request, &limits, &rules);
    let label_charge = charge_projected_labels(
        &state.budget,
        projected.get(),
        limits.max_resolved_label_bytes_per_request,
    )
    .map_err(|IngestByteShed| IngestRequestError::Write(WriteError::BufferBudgetExceeded))?;
    let mut cap = ExemplarCap::new(limits.exemplar_cap_window_ns);
    let (result, metadata) = normalize_metrics_with_metadata_projected(
        &tenant,
        request,
        &limits,
        &rules,
        ingest_ts_ns,
        &mut cap,
        projected,
    );
    // Capture this request's `(family, type, help, unit)` tuples (ADR-0085
    // decision 1). Synchronous, no I/O, infallible: it only compares
    // fingerprints and stores the changed ones for the background flush window,
    // so it is deliberately called here, right after normalization, rather than
    // anywhere near the write's await. A point is acked on its data write and is
    // never blocked on or failed by the metadata record.
    if let Some(sink) = &state.metadata_sink {
        sink.observe(&tenant, tenant.hash(), metadata);
    }
    let exemplars: Vec<IngestExemplar> = result
        .exemplars
        .into_iter()
        .map(IngestExemplar::from)
        .collect();
    let mut normalized = result.output;
    // Layer 3's rejections, counted where they are observed rather than inside
    // the normalizer, which knows no tenant. Classified per point, so the
    // counter moves by exactly the normalization share of the
    // `rejected_data_points` reported below; the layer-4 cap count is added to
    // that field separately and counted by the admission controller.
    state.normalize_metrics.record(
        &tenant,
        ravel_types::Signal::Metrics,
        NormalizeRejectCounts::from_metric_rejections(&normalized.rejected),
    );
    // Informational, not an admission decision: counted separately so it
    // never moves the `reason` label above, and recorded to `/metrics` only.
    // It must never reach the OTLP response, so strip it from `rejected`
    // before anything downstream (the partial-success gate, the error
    // message) reads that list. Every stock SDK resource carries
    // `telemetry.sdk.*` attributes the default allowlist does not cover, so
    // surfacing this to senders would flag nearly every clean export as
    // partial.
    state.normalize_metrics.record_resource_attrs_dropped(
        &tenant,
        ravel_types::Signal::Metrics,
        ravel_otlp::resource_attrs_dropped_from_rejections(&normalized.rejected),
    );
    normalized
        .rejected
        .retain(|r| !matches!(r, Rejection::ResourceAttributesDropped { .. }));
    let mut rejected_count: usize = normalized.rejected.iter().map(|r| r.rejected_count()).sum();

    // Scalar and native-histogram points arrive in separate vectors; both
    // feed one ingest write so a request's points share a single receipt.
    let mut points: Vec<IngestPoint> =
        Vec::with_capacity(normalized.points.len() + normalized.histogram_points.len());
    points.extend(normalized.points.into_iter().map(IngestPoint::from));
    points.extend(
        normalized
            .histogram_points
            .into_iter()
            .map(IngestPoint::from),
    );

    // Layer 4 (ADR-0051 section 1): series-creation-rate is a whole-request
    // rate limit checked first (breach rejects the whole request, no tokens
    // consumed); the active-series cap that follows is per-series partial
    // success, never a whole-request rejection.
    let candidate_series: Vec<SeriesId> = points.iter().map(|p| p.series_id).collect();
    state
        .admission
        .check_series_creation_rate(&tenant, &candidate_series, ingest_ts_ns)
        .map_err(IngestRequestError::Admission)?;
    let admission = state
        .admission
        .admit_series(&tenant, candidate_series, ingest_ts_ns);
    let series_cap_rejected = admission.rejected.len();
    if series_cap_rejected > 0 {
        let admitted: HashSet<SeriesId> = admission.admitted.into_iter().collect();
        points.retain(|p| admitted.contains(&p.series_id));
        rejected_count += series_cap_rejected;
    }

    // Released before the router charges the normalized batch (ADR-2708 D2):
    // the projection and the batch estimate describe the same labels.
    drop(label_charge);
    let tenant_hash = tenant.hash();
    let classify = |err: WriteError| {
        // A PartialWrite's durable siblings are real, durably committed
        // data (docs/consistency-model.md). OTLP has no error-response
        // channel to hand their tokens back to the client, so logging the
        // count is the only recovery this path offers. The metrics pipeline
        // has no idempotency marker at all: dedup is by `(series_id, ts)` at
        // read time, so a retry of these siblings is harmless rather than
        // duplicating.
        let durable_shard_count = err.durable_tokens().len();
        if durable_shard_count > 0 {
            antithesis_reachable!(
                "metrics ingest: a write committed on some shards before a sibling shard failed",
                serde_json::json!({ "durable_shard_count": durable_shard_count })
            );
            tracing::warn!(
                tenant_hash = %tenant_hash.to_hex(),
                durable_shard_count,
                "metric write partially committed before a sibling shard \
                 failed"
            );
        }
        IngestRequestError::Write(err)
    };
    let submitted = state
        .router
        .submit_admitted(
            tenant,
            points,
            exemplars,
            mode,
            state.ack_deadline,
            pending_ack.take(),
        )
        .await
        .map_err(classify)?;
    permit.release();
    let receipt = submitted.acks().await.map_err(classify)?;
    // Counted only once the write is acknowledged, and only when the
    // active-series cap dropped nothing: the tally is per request, not per
    // series, so a partly admitted request counts nothing.
    if series_cap_rejected == 0 {
        state
            .normalize_metrics
            .record_ipcrypt(ravel_types::Signal::Metrics, &normalized.ipcrypt_tally);
    }

    // Gate on whether anything was rejected at all, never on the unit count: a
    // zero-count rejection still has to reach the sender. The rule and the
    // reasoning are in docs/guides/ingest.md, "Zero-count partial success".
    //
    // Metrics carry a second term because layer 4's active-series-cap count is
    // tracked outside `normalized.rejected` and never appears in it, so a gate
    // reading only that list would report a fully clean write on a request whose
    // points normalized cleanly and were then turned away by the cap.
    let partial_success = if normalized.rejected.is_empty() && series_cap_rejected == 0 {
        None
    } else {
        let error_message = build_error_message(&normalized.rejected, series_cap_rejected);
        Some(ExportMetricsPartialSuccess {
            rejected_data_points: rejected_count as i64,
            error_message,
        })
    };

    Ok(IngestOutcome {
        response: ExportMetricsServiceResponse { partial_success },
        tokens: receipt.tokens,
    })
}

/// Collapse `rejected` into one entry per distinct rejection value, in
/// first-appearance order, each carrying the data-point count summed over the
/// entries it stands for.
///
/// This runs before anything is rendered, which is the point of it: normalize
/// pushes one rejection per data point, so a request of
/// `max_data_points_per_request` histogram points whose SDK records `min`/`max`
/// arrives with that many entries, all of them the same variant. Rendering
/// first would allocate two strings and hash them per point to produce a
/// message that collapses to a single entry. Collapsing first ties the
/// rendering work to the number of distinct reasons instead.
///
/// The scan is a bounded linear search over the most recent
/// [`MAX_PREGROUPED_VARIANTS`] groups rather than a hash lookup, because
/// [`Rejection`] is `Eq` but not `Hash` and the only key available without one
/// is the rendered text this pass exists to avoid producing. A rejection that
/// matches nothing in the window simply becomes its own group, which is not a
/// correctness question: [`build_error_message`] folds groups together by
/// rendered text afterwards, so an unmatched group costs one extra render and
/// changes no output.
fn collapse_rejection_variants(rejected: &[Rejection]) -> Vec<(&Rejection, usize)> {
    let mut groups: Vec<(&Rejection, usize)> = Vec::new();
    for rejection in rejected {
        let n = rejection.rejected_count();
        let window_start = groups.len().saturating_sub(MAX_PREGROUPED_VARIANTS);
        let hit = groups[window_start..]
            .iter()
            .position(|(seen, _)| *seen == rejection)
            .map(|offset| window_start + offset);
        match hit {
            Some(index) => groups[index].1 += n,
            None => groups.push((rejection, n)),
        }
    }
    groups
}

/// Build the OTLP partial-success `error_message` from `rejected`: one entry
/// per distinct reason with the total point count it covers, rather than
/// joining one string per rejected point. Identical rejections are collapsed by
/// [`collapse_rejection_variants`] before any of them is rendered, so the
/// rendering and hashing cost tracks distinct reasons rather than
/// `rejected.len()`; two rejection values that differ but render alike are
/// still folded together here, by their rendered text.
/// The assembled message is capped at [`MAX_ERROR_MESSAGE_BYTES`]; if more
/// distinct reasons exist than fit, the message is truncated with a count of
/// how many were omitted.
///
/// `series_cap_rejected` folds in the layer-4 active-series-cap count (0
/// when nothing was capped) as one more reason, aggregated the same way as
/// every normalization rejection.
///
/// A reason whose `rejected_count()` is 0 still gets an entry, rendered
/// without a count suffix. That is an informational drop: the point landed
/// and only a field of it was dropped, so the message is the only channel
/// that can name it, and filtering zero-count reasons out here would leave
/// the partial success with an empty `error_message`.
fn build_error_message(rejected: &[Rejection], series_cap_rejected: usize) -> String {
    let mut order: Vec<String> = Vec::new();
    let mut counts: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
    for (rejection, n) in collapse_rejection_variants(rejected) {
        let key = rejection.to_string();
        if let Some(count) = counts.get_mut(&key) {
            *count += n;
        } else {
            counts.insert(key.clone(), n);
            order.push(key);
        }
    }
    if series_cap_rejected > 0 {
        let key = "active series cap exceeded".to_string();
        if let Some(count) = counts.get_mut(&key) {
            *count += series_cap_rejected;
        } else {
            counts.insert(key.clone(), series_cap_rejected);
            order.push(key);
        }
    }

    let mut message = String::new();
    let mut shown = 0usize;
    for reason in &order {
        let count = counts[reason];
        let entry = if count > 1 {
            format!("{reason} (x{count})")
        } else {
            reason.clone()
        };
        let sep_len = if message.is_empty() { 0 } else { 2 };
        if message.len() + sep_len + entry.len() > MAX_ERROR_MESSAGE_BYTES {
            break;
        }
        if !message.is_empty() {
            message.push_str("; ");
        }
        message.push_str(&entry);
        shown += 1;
    }

    if shown < order.len() {
        message.push_str(&format!(
            "; ... {} more distinct rejection reason(s) omitted",
            order.len() - shown
        ));
    }

    message
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
    use ravel_ingest::{AdmissionLimits, CountLimit, IngestConfig, PendingAckBudget, SystemClock};
    use ravel_ipcrypt::rules::TenantRules;
    use ravel_object_store::ObjectStoreBackend;
    use ravel_object_store::memory::MemoryStore;
    use ravel_types::Signal;

    use crate::normalize_reject_metrics::NormalizeRejectMetrics;

    /// Fixed post-floor fixture base, 2026-01-01T00:00:00Z in nanoseconds
    /// (ADR-0051 amendment): the fixture ingest clock anchors to it so
    /// the receiver-clock plausibility floor admits the request. Never
    /// `SystemTime::now()`, so tests stay deterministic.
    const BASE_TS_NS: i64 = 1_767_225_600_000_000_000;

    fn state() -> IngestState {
        state_with_admission_limits(AdmissionLimits::default())
    }

    /// The same fixture state as [`state`], with the tenant admission limits
    /// (layer 4, ADR-0051) supplied, so a test can bound the active-series cap
    /// low enough to reach the per-series partial-success path.
    fn state_with_admission_limits(limits: AdmissionLimits) -> IngestState {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let router = Arc::new(IngestRouter::new(
            IngestConfig::default(),
            store,
            Signal::Metrics,
            Arc::new(SystemClock),
            Arc::new(PendingAckBudget::new(0)),
        ));
        IngestState {
            router,
            limits: IngestLimits::default(),
            ack_deadline: Duration::from_secs(5),
            admission: Arc::new(AdmissionController::new(Arc::new(SystemClock), limits)),
            recovery: None,
            provisioning: None,
            metadata_sink: None,
            normalize_metrics: Arc::new(NormalizeRejectMetrics::new()),
            ipcrypt: crate::ipcrypt::IpcryptPolicy::disabled(),
            budget: IngestByteBudget::shared(ravel_ingest::IngestByteBudgetLimit::Unlimited),
        }
    }

    /// An ingest state whose metric metadata sink writes to the same store the
    /// router does, plus that store and sink, so a test can drive the real
    /// `handle_export` and then flush the window it armed.
    fn state_with_metadata_sink() -> (IngestState, Arc<dyn ObjectStoreBackend>, Arc<MetadataSink>) {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let router = Arc::new(IngestRouter::new(
            IngestConfig::default(),
            store.clone(),
            Signal::Metrics,
            Arc::new(SystemClock),
            Arc::new(PendingAckBudget::new(0)),
        ));
        let sink = Arc::new(MetadataSink::new(
            store.clone(),
            ravel_ingest::MetadataSinkConfig::default(),
            router.metrics_handle(),
        ));
        let state = IngestState {
            router,
            limits: IngestLimits::default(),
            ack_deadline: Duration::from_secs(5),
            admission: Arc::new(AdmissionController::new(
                Arc::new(SystemClock),
                AdmissionLimits::default(),
            )),
            recovery: None,
            provisioning: None,
            metadata_sink: Some(sink.clone()),
            normalize_metrics: Arc::new(NormalizeRejectMetrics::new()),
            ipcrypt: crate::ipcrypt::IpcryptPolicy::disabled(),
            budget: IngestByteBudget::shared(ravel_ingest::IngestByteBudgetLimit::Unlimited),
        };
        (state, store, sink)
    }

    fn empty_request() -> ExportMetricsServiceRequest {
        ExportMetricsServiceRequest {
            resource_metrics: vec![],
        }
    }

    /// `(skew, structural)` summed over the metrics rows of the
    /// normalize-reject counters, so a test can read the same figures before
    /// and after an export and assert the delta rather than the total.
    fn metrics_normalize_totals(state: &IngestState) -> (u64, u64) {
        state
            .normalize_metrics
            .snapshot()
            .into_iter()
            .filter(|row| row.signal == Signal::Metrics)
            .fold((0, 0), |acc, row| {
                (acc.0 + row.skew_total, acc.1 + row.structural_total)
            })
    }

    /// A delta-temporality Sum with `point_count` points, which the normalize
    /// layer rejects whole (`aggregation_temporality` is a field of the Sum
    /// message, not of a data point, so every point under it shares one
    /// temporality).
    pub(crate) fn delta_sum_request(point_count: usize) -> ExportMetricsServiceRequest {
        use opentelemetry_proto::tonic::metrics::v1::number_data_point::Value as NumberValue;
        use opentelemetry_proto::tonic::metrics::v1::{
            Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum, metric::Data as MetricData,
        };

        ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                scope_metrics: vec![ScopeMetrics {
                    metrics: vec![Metric {
                        name: "requests".to_string(),
                        data: Some(MetricData::Sum(Sum {
                            data_points: (0..point_count)
                                .map(|i| NumberDataPoint {
                                    time_unix_nano: BASE_TS_NS as u64,
                                    value: Some(NumberValue::AsDouble(i as f64)),
                                    ..Default::default()
                                })
                                .collect(),
                            // AGGREGATION_TEMPORALITY_DELTA.
                            aggregation_temporality: 1,
                            is_monotonic: true,
                        })),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }
    }

    /// Delta temporality is a structural rejection, and the operator-visible
    /// counter must move by exactly the number of points the response reports
    /// rejected.
    #[tokio::test]
    async fn delta_sum_export_counts_every_point_as_structural() {
        const POINT_COUNT: usize = 3;

        let state = state();
        let before = metrics_normalize_totals(&state);
        let outcome = handle_export(
            &state,
            TenantId::new("acme"),
            WriteMode::Buffered,
            delta_sum_request(POINT_COUNT),
            BASE_TS_NS,
        )
        .await
        .expect("buffered write with zero admitted points never fails");
        let after = metrics_normalize_totals(&state);

        let partial_success = outcome
            .response
            .partial_success
            .expect("the whole delta metric was rejected");
        assert_eq!(partial_success.rejected_data_points, POINT_COUNT as i64);
        assert_eq!(
            (after.0 - before.0, after.1 - before.1),
            (0, POINT_COUNT as u64),
            "every rejected point counts once under structural, none under skew"
        );
    }

    /// Event-time rejections land under the skew reason, one per rejected
    /// point, and move nothing else.
    #[tokio::test]
    async fn stale_points_count_as_skew() {
        use opentelemetry_proto::tonic::metrics::v1::number_data_point::Value as NumberValue;
        use opentelemetry_proto::tonic::metrics::v1::{
            Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics,
            metric::Data as MetricData,
        };

        const POINT_COUNT: usize = 4;

        let state = state();
        let too_old = BASE_TS_NS - state.limits.max_ingest_lag_ns - 1;
        let request = ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                scope_metrics: vec![ScopeMetrics {
                    metrics: vec![Metric {
                        name: "requests".to_string(),
                        data: Some(MetricData::Gauge(Gauge {
                            data_points: (0..POINT_COUNT)
                                .map(|i| NumberDataPoint {
                                    time_unix_nano: (too_old - i as i64) as u64,
                                    value: Some(NumberValue::AsDouble(i as f64)),
                                    ..Default::default()
                                })
                                .collect(),
                        })),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };

        let before = metrics_normalize_totals(&state);
        let outcome = handle_export(
            &state,
            TenantId::new("acme"),
            WriteMode::Buffered,
            request,
            BASE_TS_NS,
        )
        .await
        .expect("buffered write with zero admitted points never fails");
        let after = metrics_normalize_totals(&state);

        assert_eq!(
            outcome
                .response
                .partial_success
                .expect("every point was too old")
                .rejected_data_points,
            POINT_COUNT as i64
        );
        assert_eq!(
            (after.0 - before.0, after.1 - before.1),
            (POINT_COUNT as u64, 0),
            "every rejected point counts once under skew, none under structural"
        );
    }

    /// A resource attribute dropped for sitting outside the label allowlist
    /// (issue #116) must never move any existing rejection figure: same
    /// delta-temporality request as `delta_sum_export_counts_every_point_
    /// as_structural`, with two extra non-allowlisted resource attributes
    /// added, must report the identical `rejected_data_points` and
    /// skew/structural totals. The dropped attributes surface only through
    /// their own `resource_attrs_dropped_total` counter.
    #[tokio::test]
    async fn dropped_resource_attributes_do_not_move_the_rejected_points_figure() {
        use opentelemetry_proto::tonic::common::v1::AnyValue;
        use opentelemetry_proto::tonic::common::v1::KeyValue;
        use opentelemetry_proto::tonic::common::v1::any_value::Value as AnyValueVariant;
        use opentelemetry_proto::tonic::metrics::v1::number_data_point::Value as NumberValue;
        use opentelemetry_proto::tonic::metrics::v1::{
            Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum, metric::Data as MetricData,
        };
        use opentelemetry_proto::tonic::resource::v1::Resource;

        fn string_kv(key: &str, value: &str) -> KeyValue {
            KeyValue {
                key: key.to_string(),
                value: Some(AnyValue {
                    value: Some(AnyValueVariant::StringValue(value.to_string())),
                }),
                ..Default::default()
            }
        }

        const POINT_COUNT: usize = 3;

        let state = state();
        let before = metrics_normalize_totals(&state);
        let request = ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                resource: Some(Resource {
                    attributes: vec![
                        string_kv("team", "payments"),
                        string_kv("build.id", "abc123"),
                    ],
                    ..Default::default()
                }),
                scope_metrics: vec![ScopeMetrics {
                    metrics: vec![Metric {
                        name: "requests".to_string(),
                        data: Some(MetricData::Sum(Sum {
                            data_points: (0..POINT_COUNT)
                                .map(|i| NumberDataPoint {
                                    time_unix_nano: BASE_TS_NS as u64,
                                    value: Some(NumberValue::AsDouble(i as f64)),
                                    ..Default::default()
                                })
                                .collect(),
                            // AGGREGATION_TEMPORALITY_DELTA.
                            aggregation_temporality: 1,
                            is_monotonic: true,
                        })),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };

        let outcome = handle_export(
            &state,
            TenantId::new("acme"),
            WriteMode::Buffered,
            request,
            BASE_TS_NS,
        )
        .await
        .expect("buffered write with zero admitted points never fails");
        let after = metrics_normalize_totals(&state);

        let partial_success = outcome
            .response
            .partial_success
            .expect("the whole delta metric was rejected");
        assert_eq!(
            partial_success.rejected_data_points, POINT_COUNT as i64,
            "the dropped resource attributes must not inflate rejected_data_points"
        );
        assert_eq!(
            (after.0 - before.0, after.1 - before.1),
            (0, POINT_COUNT as u64),
            "dropped resource attributes must not move the skew/structural totals"
        );

        let resource_attrs_dropped: u64 = state
            .normalize_metrics
            .snapshot()
            .into_iter()
            .filter(|row| row.signal == Signal::Metrics)
            .map(|row| row.resource_attrs_dropped_total)
            .sum();
        assert_eq!(
            resource_attrs_dropped, 2,
            "the two non-allowlisted resource attributes are counted separately"
        );
    }

    #[test]
    fn build_error_message_collapses_one_grouped_reason_into_one_entry_with_count() {
        let rejected = vec![Rejection::Grouped {
            reason: Box::new(Rejection::ComplexAttributeValue),
            count: 50_000,
        }];
        let message = build_error_message(&rejected, 0);
        assert!(message.contains("x50000"), "got: {message}");
        assert!(message.len() < 500);
    }

    #[test]
    fn build_error_message_bounded_for_many_distinct_reasons() {
        // Many structurally distinct rejections (different label names), the
        // kind aggregation-by-identical-reason cannot collapse: the length
        // cap and truncation indicator must still bound the result.
        let rejected: Vec<Rejection> = (0..10_000)
            .map(|i| Rejection::DuplicateLabelName(format!("label_{i}")))
            .collect();
        let message = build_error_message(&rejected, 0);
        assert!(
            message.len() <= MAX_ERROR_MESSAGE_BYTES + 128,
            "message not bounded: {} bytes",
            message.len()
        );
        assert!(
            message.contains("more distinct rejection reason(s) omitted"),
            "expected a truncation indicator, got: {message}"
        );
    }

    /// The pre-collapse implementation: render every entry, then fold by the
    /// rendered text. Kept as a test-only oracle so the collapse can be shown
    /// to change cost and nothing else. Any input for which this and
    /// [`build_error_message`] disagree is a sender-visible change.
    fn render_first_reference(rejected: &[Rejection], series_cap_rejected: usize) -> String {
        let mut order: Vec<String> = Vec::new();
        let mut counts: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
        for r in rejected {
            let key = r.to_string();
            let n = r.rejected_count();
            counts
                .entry(key.clone())
                .and_modify(|count| *count += n)
                .or_insert_with(|| {
                    order.push(key);
                    n
                });
        }
        if series_cap_rejected > 0 {
            let key = "active series cap exceeded".to_string();
            counts
                .entry(key.clone())
                .and_modify(|count| *count += series_cap_rejected)
                .or_insert_with(|| {
                    order.push(key);
                    series_cap_rejected
                });
        }

        let mut message = String::new();
        let mut shown = 0usize;
        for reason in &order {
            let count = counts[reason];
            let entry = if count > 1 {
                format!("{reason} (x{count})")
            } else {
                reason.clone()
            };
            let sep_len = if message.is_empty() { 0 } else { 2 };
            if message.len() + sep_len + entry.len() > MAX_ERROR_MESSAGE_BYTES {
                break;
            }
            if !message.is_empty() {
                message.push_str("; ");
            }
            message.push_str(&entry);
            shown += 1;
        }
        if shown < order.len() {
            message.push_str(&format!(
                "; ... {} more distinct rejection reason(s) omitted",
                order.len() - shown
            ));
        }
        message
    }

    /// A corpus built to exercise every way the collapse could diverge from
    /// [`render_first_reference`]: more distinct values than the collapse
    /// window holds, repeats separated by other reasons, a long run of one
    /// value, and two values that are unequal yet render identically
    /// (`HistogramMinMaxDropped` does not print its `count`).
    fn divergence_corpus() -> Vec<Rejection> {
        let mut rejected = Vec::new();
        for i in 0..(MAX_PREGROUPED_VARIANTS * 3) {
            rejected.push(Rejection::DuplicateLabelName(format!("label_{i}")));
            rejected.push(Rejection::HistogramMinMaxDropped { count: 1 });
            rejected.push(Rejection::ZeroTimestamp);
            rejected.push(Rejection::HistogramMinMaxDropped { count: 7 });
            rejected.push(Rejection::MissingValue);
        }
        rejected.extend(
            std::iter::repeat_n(Rejection::ComplexAttributeValue, 1_000)
                .chain(std::iter::once(Rejection::ZeroTimestamp)),
        );
        rejected
    }

    #[test]
    fn build_error_message_renders_one_entry_for_a_request_full_of_one_informational_drop() {
        // The reviewer's case: every point in a full request carries a min/max
        // the SDK recorded, so normalize pushes one rejection per point. The
        // rendered message is one entry, and it carries no count, because an
        // informational drop costs the sender no data point
        // (`Rejection::rejected_count` is 0 for this variant) and the renderer
        // only appends a count above 1.
        let points = IngestLimits::default().max_data_points_per_request;
        assert_eq!(points, 100_000, "the limit this case is sized against");
        let rejected: Vec<Rejection> =
            std::iter::repeat_n(Rejection::HistogramMinMaxDropped { count: 1 }, points).collect();

        assert_eq!(
            build_error_message(&rejected, 0),
            "histogram min/max field(s) dropped: no Prometheus-convention representation"
        );
    }

    #[test]
    fn build_error_message_renders_the_summed_total_for_a_request_full_of_one_reason() {
        // The same shape for a reason that does cost the sender points: the
        // 100_000 entries collapse to one entry whose count is their total.
        let points = IngestLimits::default().max_data_points_per_request;
        let rejected: Vec<Rejection> =
            std::iter::repeat_n(Rejection::ZeroTimestamp, points).collect();

        assert_eq!(
            build_error_message(&rejected, 0),
            "event timestamp is zero (x100000)"
        );
    }

    #[test]
    fn collapse_rejection_variants_is_sized_by_distinct_reasons_not_by_entries() {
        // The shape assertion. One group means one render and one hash for the
        // whole request; a collapse that reverted to per-entry keying would
        // return `max_data_points_per_request` groups here.
        let points = IngestLimits::default().max_data_points_per_request;
        let one_reason: Vec<Rejection> =
            std::iter::repeat_n(Rejection::HistogramMinMaxDropped { count: 1 }, points).collect();
        assert_eq!(collapse_rejection_variants(&one_reason).len(), 1);

        // K distinct reasons, interleaved rather than run-length ordered, so
        // the collapse cannot be passing by only comparing against the group it
        // just pushed.
        let distinct = [
            Rejection::HistogramMinMaxDropped { count: 1 },
            Rejection::HistogramExemplarsDropped { count: 1 },
            Rejection::ZeroTimestamp,
            Rejection::MissingValue,
            Rejection::ComplexAttributeValue,
        ];
        let mixed: Vec<Rejection> = (0..points)
            .map(|i| distinct[i % distinct.len()].clone())
            .collect();
        assert_eq!(
            collapse_rejection_variants(&mixed).len(),
            distinct.len(),
            "one group per distinct reason, whatever the entry count"
        );
    }

    #[test]
    fn collapse_rejection_variants_sums_the_point_count_of_the_entries_it_folds() {
        // Grouping is on the whole value, so two `EmptyMetricName`s fold only
        // when their counts match; they render differently otherwise and are
        // distinct reasons. The folded group carries their summed point count.
        let rejected = vec![
            Rejection::EmptyMetricName { count: 3 },
            Rejection::ZeroTimestamp,
            Rejection::EmptyMetricName { count: 3 },
            Rejection::EmptyMetricName { count: 4 },
        ];
        let groups = collapse_rejection_variants(&rejected);
        assert_eq!(groups.len(), 3);
        assert_eq!(groups[0], (&Rejection::EmptyMetricName { count: 3 }, 6));
        assert_eq!(groups[1], (&Rejection::ZeroTimestamp, 1));
        assert_eq!(groups[2], (&Rejection::EmptyMetricName { count: 4 }, 4));
    }

    #[test]
    fn build_error_message_is_byte_identical_to_rendering_every_entry_first() {
        for series_cap_rejected in [0usize, 1, 4_096] {
            for rejected in [
                Vec::new(),
                vec![Rejection::ZeroTimestamp],
                std::iter::repeat_n(Rejection::HistogramMinMaxDropped { count: 1 }, 10_000)
                    .collect(),
                (0..10_000)
                    .map(|i| Rejection::DuplicateLabelName(format!("label_{i}")))
                    .collect(),
                divergence_corpus(),
            ] {
                assert_eq!(
                    build_error_message(&rejected, series_cap_rejected),
                    render_first_reference(&rejected, series_cap_rejected),
                    "collapsing changed the message for {} entries with cap {series_cap_rejected}",
                    rejected.len()
                );
            }
        }
    }

    #[tokio::test]
    async fn handle_export_error_message_stays_bounded_for_huge_rejected_batch() {
        use opentelemetry_proto::tonic::common::v1::AnyValue;
        use opentelemetry_proto::tonic::common::v1::KeyValue;
        use opentelemetry_proto::tonic::common::v1::any_value::Value as AnyValueVariant;
        use opentelemetry_proto::tonic::metrics::v1::number_data_point::Value as NumberValue;
        use opentelemetry_proto::tonic::metrics::v1::{
            Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics,
            metric::Data as MetricData,
        };
        use opentelemetry_proto::tonic::resource::v1::Resource;

        const POINT_COUNT: usize = 50_000;
        let points: Vec<NumberDataPoint> = (0..POINT_COUNT)
            .map(|i| NumberDataPoint {
                time_unix_nano: BASE_TS_NS as u64,
                value: Some(NumberValue::AsDouble(i as f64)),
                ..Default::default()
            })
            .collect();
        let rm = ResourceMetrics {
            // A bytes-valued service.name fails whole-resource label
            // building, rejecting every point under it.
            resource: Some(Resource {
                attributes: vec![KeyValue {
                    key: "service.name".to_string(),
                    value: Some(AnyValue {
                        value: Some(AnyValueVariant::BytesValue(vec![1, 2, 3])),
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![Metric {
                    name: "widgets".to_string(),
                    data: Some(MetricData::Gauge(Gauge {
                        data_points: points,
                    })),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        let request = ExportMetricsServiceRequest {
            resource_metrics: vec![rm],
        };

        let state = state();
        let outcome = handle_export(
            &state,
            TenantId::new("acme"),
            WriteMode::Buffered,
            request,
            BASE_TS_NS,
        )
        .await
        .expect("buffered write with zero admitted points never fails");

        let partial_success = outcome
            .response
            .partial_success
            .expect("all points rejected");
        assert_eq!(partial_success.rejected_data_points, POINT_COUNT as i64);
        assert!(
            partial_success.error_message.len() <= MAX_ERROR_MESSAGE_BYTES + 128,
            "error_message not bounded: {} bytes",
            partial_success.error_message.len()
        );
    }

    /// The OTLP surface must hand every ingested family's `(type, help, unit)`
    /// to the process metadata sink (ADR-0085 decision 1), keyed by the family
    /// name after the Decision 2 suffix pass. Drives the real `handle_export`,
    /// then flushes the window it armed and reads the durable record back: this
    /// is the wiring, not the sink's own behavior (unit-tested in
    /// `ravel-ingest`), that it proves.
    #[tokio::test]
    async fn handle_export_observes_metric_metadata_for_the_flush_window() {
        use opentelemetry_proto::tonic::metrics::v1::number_data_point::Value as NumberValue;
        use opentelemetry_proto::tonic::metrics::v1::{
            Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum, metric::Data as MetricData,
        };

        let (state, store, sink) = state_with_metadata_sink();
        let tenant = TenantId::new("acme");
        let request = ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                scope_metrics: vec![ScopeMetrics {
                    metrics: vec![Metric {
                        name: "http_request_size".to_string(),
                        description: "size of each request".to_string(),
                        unit: "By".to_string(),
                        data: Some(MetricData::Sum(Sum {
                            data_points: vec![NumberDataPoint {
                                time_unix_nano: BASE_TS_NS as u64,
                                value: Some(NumberValue::AsDouble(1.0)),
                                ..Default::default()
                            }],
                            aggregation_temporality: 2,
                            is_monotonic: true,
                        })),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };

        handle_export(
            &state,
            tenant.clone(),
            WriteMode::Buffered,
            request,
            BASE_TS_NS,
        )
        .await
        .expect("buffered write succeeds");

        let summary = sink.flush_once(BASE_TS_NS).await;
        assert_eq!(summary.tenants_flushed, 1);
        assert_eq!(summary.gets, 1);
        assert_eq!(summary.puts, 1);

        let entries = ravel_catalog::read_metrics_meta(store.as_ref(), &tenant.hash())
            .await
            .expect("read metadata record")
            .expect("record written by the flush")
            .0;
        assert_eq!(entries.len(), 1);
        // Suffixed name (unit word, then `_total` for a monotonic Sum), the
        // mapped unit word, and the OTLP description as help.
        assert_eq!(entries[0].family_name, "http_request_size_bytes_total");
        assert_eq!(entries[0].kind, ravel_catalog::MetricKind::Counter);
        assert_eq!(entries[0].help, "size of each request");
        assert_eq!(entries[0].unit, "bytes");
    }

    /// A cumulative explicit-bucket histogram whose data point carries
    /// `min`/`max`, which the Prometheus-convention mapping has nowhere to
    /// store (ADR-0047 decision 6). The point itself is admitted, so the
    /// rejection's `rejected_count()` is 0.
    fn histogram_with_min_max_request() -> ExportMetricsServiceRequest {
        use opentelemetry_proto::tonic::metrics::v1::{
            Histogram, HistogramDataPoint, Metric, ResourceMetrics, ScopeMetrics,
            metric::Data as MetricData,
        };

        ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                scope_metrics: vec![ScopeMetrics {
                    metrics: vec![Metric {
                        name: "latency".to_string(),
                        data: Some(MetricData::Histogram(Histogram {
                            data_points: vec![HistogramDataPoint {
                                time_unix_nano: BASE_TS_NS as u64,
                                count: 3,
                                sum: Some(6.0),
                                bucket_counts: vec![1, 2],
                                explicit_bounds: vec![1.0],
                                min: Some(0.5),
                                max: Some(4.0),
                                ..Default::default()
                            }],
                            // AGGREGATION_TEMPORALITY_CUMULATIVE.
                            aggregation_temporality: 2,
                        })),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }
    }

    /// `count` cleanly normalizing gauge points, one distinct series each, so
    /// a bounded active-series cap turns away exactly `count - cap` of them
    /// and nothing appears in `normalized.rejected`.
    fn multi_series_gauge_request(count: usize) -> ExportMetricsServiceRequest {
        use opentelemetry_proto::tonic::metrics::v1::number_data_point::Value as NumberValue;
        use opentelemetry_proto::tonic::metrics::v1::{
            Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics,
            metric::Data as MetricData,
        };

        ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                scope_metrics: vec![ScopeMetrics {
                    metrics: (0..count)
                        .map(|i| Metric {
                            name: format!("flood_series_{i}"),
                            data: Some(MetricData::Gauge(Gauge {
                                data_points: vec![NumberDataPoint {
                                    time_unix_nano: BASE_TS_NS as u64,
                                    value: Some(NumberValue::AsDouble(i as f64)),
                                    ..Default::default()
                                }],
                            })),
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }
    }

    /// An informational drop costs no point, so `rejected_data_points` is 0
    /// and `error_message` is the only channel that can tell the sender the
    /// min/max fields are gone. A response that omitted the partial success
    /// would be byte-identical to a clean write.
    #[tokio::test]
    async fn one_dropped_min_max_is_reported_and_the_point_still_lands() {
        let state = state();
        let outcome = handle_export(
            &state,
            TenantId::new("acme"),
            WriteMode::Strict,
            histogram_with_min_max_request(),
            BASE_TS_NS,
        )
        .await
        .expect("strict write publishes");

        let partial_success = outcome
            .response
            .partial_success
            .expect("the dropped min/max is reported");
        assert_eq!(
            partial_success.rejected_data_points, 0,
            "no point was lost, only the histogram's min/max fields"
        );
        assert!(
            partial_success.error_message.contains("min/max"),
            "got: {}",
            partial_success.error_message
        );
        assert!(
            !outcome.tokens.is_empty(),
            "the point itself is admitted, so at least one shard commits"
        );
    }

    /// Every point normalizes cleanly and the layer-4 active-series cap turns
    /// some away. Capped points never enter `normalized.rejected`, so a gate
    /// reading only that list would report a fully clean write while real
    /// points were lost. `admission_e2e.rs`'s `fresh_series_flood_capped_
    /// per_tenant` covers the same shape over HTTP; this is the unit-level
    /// guard on the gate itself.
    #[tokio::test]
    async fn a_series_cap_rejection_alone_is_reported() {
        const CAP: usize = 3;
        const FLOOD: usize = 10;

        let state = state_with_admission_limits(AdmissionLimits {
            max_active_series: CountLimit::Bounded(CAP as u64),
            ..AdmissionLimits::default()
        });
        let outcome = handle_export(
            &state,
            TenantId::new("acme"),
            WriteMode::Strict,
            multi_series_gauge_request(FLOOD),
            BASE_TS_NS,
        )
        .await
        .expect("strict write publishes the admitted points");

        let partial_success = outcome
            .response
            .partial_success
            .expect("the capped series are reported");
        assert_eq!(
            partial_success.rejected_data_points,
            (FLOOD - CAP) as i64,
            "exactly the points beyond the cap are rejected"
        );
        assert!(
            partial_success
                .error_message
                .contains("active series cap exceeded"),
            "got: {}",
            partial_success.error_message
        );
    }

    /// Nothing rejected and nothing dropped: the response carries no partial
    /// success at all. This is what a gate widened into always-`Some` breaks,
    /// telling every sender its clean write was partial.
    #[tokio::test]
    async fn a_fully_clean_export_reports_no_partial_success() {
        let state = state();
        let outcome = handle_export(
            &state,
            TenantId::new("acme"),
            WriteMode::Strict,
            multi_series_gauge_request(3),
            BASE_TS_NS,
        )
        .await
        .expect("strict write publishes");

        assert!(
            outcome.response.partial_success.is_none(),
            "nothing was rejected or dropped, got: {:?}",
            outcome.response.partial_success
        );
        assert!(!outcome.tokens.is_empty(), "the points landed");
    }

    /// A resource carrying only stock-SDK attributes the default allowlist
    /// does not cover (`telemetry.sdk.name`, `telemetry.sdk.language`,
    /// `telemetry.sdk.version`, present on every export from every stock
    /// OpenTelemetry SDK) is dropped from the labels but must never turn a
    /// clean export into a partial success. The drop is informational and
    /// visible only on `/metrics`.
    #[tokio::test]
    async fn resource_attrs_dropped_never_produces_partial_success() {
        use opentelemetry_proto::tonic::common::v1::AnyValue;
        use opentelemetry_proto::tonic::common::v1::KeyValue;
        use opentelemetry_proto::tonic::common::v1::any_value::Value as AnyValueVariant;
        use opentelemetry_proto::tonic::metrics::v1::number_data_point::Value as NumberValue;
        use opentelemetry_proto::tonic::metrics::v1::{
            Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics,
            metric::Data as MetricData,
        };
        use opentelemetry_proto::tonic::resource::v1::Resource;

        fn string_kv(key: &str, value: &str) -> KeyValue {
            KeyValue {
                key: key.to_string(),
                value: Some(AnyValue {
                    value: Some(AnyValueVariant::StringValue(value.to_string())),
                }),
                ..Default::default()
            }
        }

        let state = state();
        let request = ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                resource: Some(Resource {
                    attributes: vec![
                        string_kv("telemetry.sdk.name", "opentelemetry"),
                        string_kv("telemetry.sdk.language", "rust"),
                        string_kv("telemetry.sdk.version", "1.2.3"),
                    ],
                    ..Default::default()
                }),
                scope_metrics: vec![ScopeMetrics {
                    metrics: vec![Metric {
                        name: "requests".to_string(),
                        data: Some(MetricData::Gauge(Gauge {
                            data_points: vec![NumberDataPoint {
                                time_unix_nano: BASE_TS_NS as u64,
                                value: Some(NumberValue::AsDouble(1.0)),
                                ..Default::default()
                            }],
                        })),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };

        let outcome = handle_export(
            &state,
            TenantId::new("acme"),
            WriteMode::Strict,
            request,
            BASE_TS_NS,
        )
        .await
        .expect("strict write publishes");

        assert!(
            outcome.response.partial_success.is_none(),
            "dropped resource attributes alone must not produce a partial success, got: {:?}",
            outcome.response.partial_success
        );
        assert!(!outcome.tokens.is_empty(), "the point landed");

        let resource_attrs_dropped: u64 = state
            .normalize_metrics
            .snapshot()
            .into_iter()
            .filter(|row| row.signal == Signal::Metrics)
            .map(|row| row.resource_attrs_dropped_total)
            .sum();
        assert_eq!(
            resource_attrs_dropped, 3,
            "telemetry.sdk.name/language/version are each counted"
        );
    }

    #[tokio::test]
    async fn handle_export_reports_no_partial_success_when_nothing_rejected() {
        let state = state();
        let outcome = handle_export(
            &state,
            TenantId::new("acme"),
            WriteMode::Buffered,
            empty_request(),
            BASE_TS_NS,
        )
        .await
        .expect("empty request never fails");
        assert!(outcome.response.partial_success.is_none());
    }

    /// On a keyed bucket, a tenant's first ingest write must
    /// record its recovery manifest. This drives the real `handle_export`
    /// through an `IngestState` carrying a `RecoveryManifestWriter`, then
    /// asserts `sys/t/<tenant_hash>` exists and decrypts to the tenant id. It is
    /// the wiring, not the writer's own round-trip (unit-tested in `tenancy`),
    /// that this proves.
    #[tokio::test]
    async fn first_ingest_write_records_recovery_manifest_on_keyed_bucket() {
        use ravel_object_store::GetRange;
        use ravel_types::TenantHashScheme;

        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let key = Box::new([0x5Au8; 32]);
        let writer = Arc::new(crate::tenancy::RecoveryManifestWriter::new(
            store.clone(),
            key.clone(),
        ));
        let router = Arc::new(IngestRouter::new(
            IngestConfig::default(),
            store.clone(),
            Signal::Metrics,
            Arc::new(SystemClock),
            Arc::new(PendingAckBudget::new(0)),
        ));
        let state = IngestState {
            router,
            limits: IngestLimits::default(),
            ack_deadline: Duration::from_secs(5),
            admission: Arc::new(AdmissionController::new(
                Arc::new(SystemClock),
                AdmissionLimits::default(),
            )),
            recovery: Some(writer),
            provisioning: None,
            metadata_sink: None,
            normalize_metrics: Arc::new(NormalizeRejectMetrics::new()),
            ipcrypt: crate::ipcrypt::IpcryptPolicy::disabled(),
            budget: IngestByteBudget::shared(ravel_ingest::IngestByteBudgetLimit::Unlimited),
        };

        let tenant = TenantId::new("acme");
        handle_export(
            &state,
            tenant.clone(),
            WriteMode::Buffered,
            empty_request(),
            BASE_TS_NS,
        )
        .await
        .expect("ingest succeeds");

        let hash = TenantHashScheme::v2_from_deployment_key(&key).hash(&tenant);
        let obj = store
            .get(
                &crate::tenancy::recovery_manifest_key(&hash),
                GetRange::Full,
            )
            .await
            .expect("recovery manifest must exist after the first write");
        let recovered = crate::tenancy::open_recovery_manifest(&key, &hash, &obj.data)
            .expect("manifest decrypts under the deployment key");
        assert_eq!(recovered, tenant, "manifest recovers the tenant id");
    }

    /// a metrics/OTLP request whose receiver (ingest) clock is below the
    /// 2020 floor must be rejected as the whole-request `ClockImplausible`
    /// error (which the transport maps to gRPC `UNAVAILABLE` / HTTP 503, via
    /// `is_retryable() == true`), and the `reason="clock"` admission counter
    /// for the tenant's Metrics signal must increment. The clock is injected as
    /// a fixed sub-floor timestamp, never `SystemTime::now()`, so the test is
    /// deterministic.
    ///
    /// Non-vacuity: delete the `plausible_ingest_clock` guard at the top of
    /// `handle_export` (ingest.rs, the `if let Err(msg) = ...` block) and this
    /// test fails, because the empty request then writes cleanly and returns
    /// `Ok` instead of the expected error, and the counter stays at 0.
    #[tokio::test]
    async fn receiver_clock_below_floor_rejects_unavailable_with_reason_clock() {
        use ravel_ingest::MIN_PLAUSIBLE_INGEST_CLOCK_NS;

        let state = state();
        let tenant = TenantId::new("acme");
        // One nanosecond below the 2020 floor: an implausible receiver clock.
        let sub_floor = MIN_PLAUSIBLE_INGEST_CLOCK_NS - 1;

        // `IngestOutcome` is not `Debug`, so match rather than `expect_err`.
        let err = match handle_export(
            &state,
            tenant.clone(),
            WriteMode::Strict,
            empty_request(),
            sub_floor,
        )
        .await
        {
            Ok(_) => panic!("a sub-floor receiver clock must reject the whole request"),
            Err(err) => err,
        };

        // (a) The typed rejection is ClockImplausible, and it is retryable, so
        // the transport maps it to gRPC UNAVAILABLE / HTTP 503.
        assert!(
            matches!(err, IngestRequestError::ClockImplausible(_)),
            "expected ClockImplausible, got: {err:?}"
        );
        assert!(
            err.is_retryable(),
            "ClockImplausible is retryable, which the transport maps to UNAVAILABLE/503"
        );

        // (b) The admission rejected counter increments under reason=\"clock\"
        // for this tenant's Metrics signal.
        let row = state
            .admission
            .usage_snapshot()
            .into_iter()
            .find(|r| r.tenant_hash == tenant.hash() && r.signal == Signal::Metrics)
            .expect("a metrics usage row exists after the clock rejection");
        assert_eq!(
            row.requests_rejected_clock_total, 1,
            "the reason=\"clock\" rejected counter incremented exactly once"
        );
    }

    /// A state whose router charges `router_budget` and whose label projection
    /// charges `label_budget`, which may be the same `Arc`.
    fn state_with_budgets(
        router_budget: Arc<IngestByteBudget>,
        label_budget: Arc<IngestByteBudget>,
    ) -> IngestState {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let router = Arc::new(
            IngestRouter::new(
                IngestConfig::default(),
                store,
                Signal::Metrics,
                Arc::new(SystemClock),
                Arc::new(PendingAckBudget::new(0)),
            )
            .with_budget(router_budget),
        );
        IngestState {
            budget: label_budget,
            router,
            ..state()
        }
    }

    /// Four gauge points, each with its own attribute value, so the label memo
    /// shares nothing and the projection is several hundred bytes.
    fn labelled_gauge_request() -> ExportMetricsServiceRequest {
        use opentelemetry_proto::tonic::common::v1::any_value::Value as AnyValueVariant;
        use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue};
        use opentelemetry_proto::tonic::metrics::v1::number_data_point::Value as NumberValue;
        use opentelemetry_proto::tonic::metrics::v1::{
            Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics,
            metric::Data as MetricData,
        };

        ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                scope_metrics: vec![ScopeMetrics {
                    metrics: vec![Metric {
                        name: "temperature".to_string(),
                        data: Some(MetricData::Gauge(Gauge {
                            data_points: (0..4)
                                .map(|i| NumberDataPoint {
                                    time_unix_nano: BASE_TS_NS as u64,
                                    value: Some(NumberValue::AsDouble(i as f64)),
                                    attributes: vec![KeyValue {
                                        key: "room".to_string(),
                                        value: Some(AnyValue {
                                            value: Some(AnyValueVariant::StringValue(format!(
                                                "room-{i}"
                                            ))),
                                        }),
                                        ..Default::default()
                                    }],
                                    ..Default::default()
                                })
                                .collect(),
                        })),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }
    }

    /// ADR-2708 D2: a budget one byte short of the projected label bytes sheds
    /// the request as `BufferBudgetExceeded` (the transport's 429), and the
    /// stale points normalization would have rejected as skew move no counter.
    /// That the shed happens before normalization allocates is pinned by
    /// `tests/label_charge_allocations.rs`; no counter here can tell.
    #[tokio::test]
    async fn a_budget_short_of_the_label_projection_sheds_the_request() {
        use opentelemetry_proto::tonic::metrics::v1::metric::Data as MetricData;

        let too_old = BASE_TS_NS - IngestLimits::default().max_ingest_lag_ns - 1;
        let mut request = labelled_gauge_request();
        if let Some(MetricData::Gauge(gauge)) =
            &mut request.resource_metrics[0].scope_metrics[0].metrics[0].data
        {
            for point in &mut gauge.data_points {
                point.time_unix_nano = too_old as u64;
            }
        }
        let projected = ravel_otlp::project_resolved_label_bytes(
            &request,
            &IngestLimits::default(),
            &TenantRules::none(),
        )
        .get();
        assert!(projected > 0, "the fixture projects some label bytes");
        let budget = IngestByteBudget::shared(ravel_ingest::IngestByteBudgetLimit::Bounded(
            projected as u64 - 1,
        ));
        let state = state_with_budgets(
            IngestByteBudget::shared(ravel_ingest::IngestByteBudgetLimit::Unlimited),
            budget.clone(),
        );

        let err = match handle_export(
            &state,
            TenantId::new("acme"),
            WriteMode::Buffered,
            request.clone(),
            BASE_TS_NS,
        )
        .await
        {
            Ok(_) => panic!("a projection over the budget must shed"),
            Err(err) => err,
        };
        assert!(
            matches!(
                err,
                IngestRequestError::Write(WriteError::BufferBudgetExceeded)
            ),
            "expected the buffer-budget shed, got: {err:?}"
        );
        assert_eq!(budget.shed_total(), 1);
        assert_eq!(budget.in_flight_bytes(), 0);
        assert_eq!(
            metrics_normalize_totals(&state),
            (0, 0),
            "normalization must not run for a shed request"
        );

        // The same request under a budget that fits reaches normalization.
        let state = state_with_budgets(
            IngestByteBudget::shared(ravel_ingest::IngestByteBudgetLimit::Unlimited),
            IngestByteBudget::shared(ravel_ingest::IngestByteBudgetLimit::Bounded(
                projected as u64,
            )),
        );
        handle_export(
            &state,
            TenantId::new("acme"),
            WriteMode::Buffered,
            request,
            BASE_TS_NS,
        )
        .await
        .expect("a projection that fits is admitted");
        assert_eq!(metrics_normalize_totals(&state), (4, 0));
    }

    /// The projection charge is released before the router charges the
    /// normalized batch, so on one shared budget the peak is the larger of
    /// the two charges, never their sum.
    #[tokio::test]
    async fn label_charge_is_released_before_the_router_charge() {
        // Separate budgets measure each charge alone.
        let label_only = IngestByteBudget::shared(ravel_ingest::IngestByteBudgetLimit::Unlimited);
        let router_only = IngestByteBudget::shared(ravel_ingest::IngestByteBudgetLimit::Unlimited);
        let state = state_with_budgets(router_only.clone(), label_only.clone());
        handle_export(
            &state,
            TenantId::new("acme"),
            WriteMode::Buffered,
            labelled_gauge_request(),
            BASE_TS_NS,
        )
        .await
        .expect("the gauge write succeeds");
        let label_bytes = label_only.peak_bytes();
        let router_bytes = router_only.peak_bytes();
        assert_eq!(
            label_bytes as usize,
            ravel_otlp::project_resolved_label_bytes(
                &labelled_gauge_request(),
                &IngestLimits::default(),
                &TenantRules::none(),
            )
            .get(),
            "the label charge is exactly the projection"
        );
        assert!(router_bytes > 0, "the router charged the batch");
        assert_eq!(
            label_only.in_flight_bytes(),
            0,
            "the label charge is refunded"
        );

        let shared = IngestByteBudget::shared(ravel_ingest::IngestByteBudgetLimit::Unlimited);
        let state = state_with_budgets(shared.clone(), shared.clone());
        handle_export(
            &state,
            TenantId::new("acme"),
            WriteMode::Buffered,
            labelled_gauge_request(),
            BASE_TS_NS,
        )
        .await
        .expect("the gauge write succeeds");
        assert_eq!(
            shared.peak_bytes(),
            label_bytes.max(router_bytes),
            "the two charges must not coexist (label {label_bytes}, router {router_bytes})"
        );
    }

    /// A request over `max_resolved_label_bytes_per_request` charges nothing:
    /// the normalizer rejects it whole before building a label, so it is
    /// reported through partial success rather than shed.
    #[tokio::test]
    async fn over_bound_request_is_rejected_not_shed() {
        let budget = IngestByteBudget::shared(ravel_ingest::IngestByteBudgetLimit::Bounded(1));
        let mut state = state_with_budgets(
            IngestByteBudget::shared(ravel_ingest::IngestByteBudgetLimit::Unlimited),
            budget.clone(),
        );
        state.limits.max_resolved_label_bytes_per_request = 10;

        let outcome = handle_export(
            &state,
            TenantId::new("acme"),
            WriteMode::Buffered,
            labelled_gauge_request(),
            BASE_TS_NS,
        )
        .await
        .expect("an over-bound request is a partial success, not an error");
        let partial = outcome
            .response
            .partial_success
            .expect("the whole request was rejected");
        assert_eq!(partial.rejected_data_points, 4);
        assert_eq!(budget.shed_total(), 0);
        assert_eq!(budget.peak_bytes(), 0);
        let row = state
            .normalize_metrics
            .snapshot()
            .into_iter()
            .find(|r| r.signal == Signal::Metrics)
            .expect("a metrics row");
        assert_eq!(row.resolved_label_bytes_total, 4);
    }
}
