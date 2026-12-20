//! `POST /v1/metrics`, `POST /v1/logs`, and `POST /v1/traces`: OTLP
//! HTTP-protobuf ingest. All three endpoints share this file's tenant
//! resolution, write-mode header, and commit-token header handling; the
//! signal-specific logic lives in [`crate::ingest`], [`crate::logs_ingest`],
//! and [`crate::traces_ingest`].

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::Router;
use axum::extract::{DefaultBodyLimit, Extension, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use bytes::Bytes;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use prost::Message;
use ravel_cpu_gate::WriteGate;
use ravel_ingest::{
    AdmissionController, IngestByteBudget, LogWriteError, SpanWriteError, WriteError,
};
use ravel_query::http::TenantResolver;
use ravel_types::{Signal, TenantId};

use crate::ingest::{IngestRequestError, IngestState};
use crate::ingest_admission::{
    IngestPermitHeld, PendingAckHandle, PendingAckHeld, admission_rejection_response,
    ingest_buffer_budget_shed_response, ingest_deferral_cap_response, pending_ack_shed_response,
};
use crate::ingest_concurrency::{IngestConcurrencyController, IngestPermitHandle};
use crate::ingest_decode::{
    MAX_REQUEST_BODY_BYTES, OtlpBody, admit_and_decode_body, redecode_body,
};
use crate::ingest_mode::resolve_write_mode;
use crate::logs_direct::{FallbackReason, Walk, WalkedRequest};
use crate::logs_ingest::{DirectWrite, LogIngestOutcome, LogIngestRequestError, LogIngestState};
use crate::traces_ingest::{SpanIngestRequestError, SpanIngestState};

pub const INGEST_MODE_HEADER: &str = "x-ravel-ingest-mode";
pub const COMMIT_TOKEN_HEADER: &str = "x-ravel-commit-token";
/// Opaque, caller-supplied idempotency key for logs and spans (ADR-0051
/// section 5). The same string is the HTTP header name and the gRPC metadata
/// key, the way `authorization` is reused verbatim across both transports.
/// A keyed request that a client retries after a lost ack replays the stored
/// receipt instead of re-ingesting (docs/consistency-model.md).
pub const IDEMPOTENCY_KEY_HEADER: &str = "x-ravel-idempotency-key";
/// Cap on the idempotency key length (ravel-ingest's `idempotency` module
/// doc: the key is `≤128 bytes`). A longer key is rejected (HTTP 400 / gRPC
/// `InvalidArgument`), never truncated or hashed anyway: silent truncation
/// would collapse two distinct keys into one dedup identity.
pub const MAX_IDEMPOTENCY_KEY_BYTES: usize = 128;

/// Nanoseconds per hour, the unit an ingest-hour bucket counts in. Mirrors
/// `ravel_ingest`'s private `config::NS_PER_HOUR`; it and the shard actors'
/// `checked_ingest_hour_bucket` are `pub(crate)` to that crate and so
/// unreachable here. See [`request_ingest_hour_bucket`].
const NS_PER_HOUR: i64 = 3_600_000_000_000;

pub struct GatewayState {
    pub tenant_resolver: Arc<dyn TenantResolver>,
    pub ingest: IngestState,
    /// The log pipeline's counterpart of `ingest`. Separate router, separate
    /// limits: logs flush RLOG objects under the `l` keyspace, metrics flush
    /// RSEG under `m`, and nothing is shared between them but this struct.
    pub logs_ingest: LogIngestState,
    /// The span pipeline's counterpart, on the same terms: RSPAN objects under
    /// the `s` keyspace, its own router and its own limits (ADR-0041).
    pub traces_ingest: SpanIngestState,
    /// Tenant admission (ADR-0051): shared by all three signals for the
    /// layer-2 byte-rate check. On the identity path this is done on wire bytes
    /// before decode as before; on the gzip path (ADR-0084) it is done on the
    /// decompressed size after decompression, behind a compressed-size
    /// pre-check.
    pub admission: Arc<AdmissionController>,
    /// Per-tenant wire (compressed) request-body byte counter (ADR-0084
    /// decision 5). Shared with the gRPC ingest services and the `/metrics`
    /// renderer, so an operator can compare wire bytes against the charged
    /// (decompressed) bytes admission reports and tell a tenant that increased
    /// telemetry from one that turned compression off.
    pub ingest_byte_metrics: Arc<crate::ingest_byte_metrics::IngestByteMetrics>,
    /// The process-wide ingest buffer byte budget (ADR-0069 decision 1, amended
    /// by issue #1297). The same `Arc` the ingest routers hold via
    /// `with_budget`. The gzip inflate path (`admit_and_decode_body`) charges
    /// the decompressed bytes into it *while* it inflates, one charge per chunk
    /// taken before that chunk is retained, and holds the charge through decode;
    /// it releases the charge once prost has copied the chunks into owned
    /// structs, before the router takes its own buffered charge, so the inflate
    /// charge and the buffered charge never coexist and transient decode memory
    /// is bounded by `--max-ingest-buffer-bytes` the same way buffered memory
    /// is.
    pub budget: Arc<IngestByteBudget>,
    /// The process-wide in-flight ingest-request ceiling, shared
    /// with every OTLP HTTP/gRPC service and Remote Write on this listener
    /// and the mTLS listener. Checked on the request head by
    /// `crate::ingest_admission`, ahead of the body read, tenant resolution
    /// and the layer-2 byte-rate check, so a shed request does none of that
    /// work.
    pub ingest_concurrency: Arc<IngestConcurrencyController>,
    /// The ADR-1702 write gate. A gzip body's inflate runs on it under the
    /// `otlp_http_gzip` site, and an OTAP stream's payload decompression
    /// under `otap_decode`, each sized by a bound on its inflated bytes. `None`
    /// runs both inline on the request task.
    pub write_gate: Option<Arc<WriteGate>>,
    /// The process default strict flush policy (ADR-2793 decision 1),
    /// resolved from `--strict-flush-policy`. [`resolve_write_mode`] applies
    /// it to a request whose `x-ravel-ingest-mode` header does not name a
    /// mode explicitly.
    pub strict_flush_policy: crate::config::StrictFlushPolicy,
}

impl crate::ingest_admission::IngestAdmissionState for GatewayState {
    fn ingest_concurrency(&self) -> &Arc<IngestConcurrencyController> {
        &self.ingest_concurrency
    }

    fn tenant_resolver(&self) -> &Arc<dyn TenantResolver> {
        &self.tenant_resolver
    }

    /// The metrics router's budget. The server builds all three routers from
    /// one `Arc<PendingAckBudget>`, so this is the budget the log and span
    /// routers hold too.
    fn pending_ack_budget(&self) -> &Arc<ravel_ingest::PendingAckBudget> {
        self.ingest.router.pending_ack_budget()
    }

    /// The handlers resolve the mode the same way from the same headers.
    fn strict_write(&self, headers: &HeaderMap) -> bool {
        resolve_write_mode(headers, self.strict_flush_policy) != ravel_ingest::WriteMode::Buffered
    }
}

pub fn router(state: Arc<GatewayState>) -> Router {
    Router::new()
        .route("/v1/metrics", post(export_metrics))
        .route("/v1/logs", post(export_logs))
        .route("/v1/traces", post(export_traces))
        // Admission and the credential check run on the request head: see
        // `crate::ingest_admission`. `route_layer` so an unrouted path never
        // takes a permit.
        .route_layer(axum::middleware::from_fn_with_state(
            state.clone(),
            crate::ingest_admission::admit_ingest_request::<GatewayState>,
        ))
        .layer(DefaultBodyLimit::max(MAX_REQUEST_BODY_BYTES))
        .with_state(state)
}

/// Attaches the encoded protobuf `body` as an OTLP response, plus the
/// commit-token header `commit_token` when present. Shared by all three
/// endpoints: the header name is the same for either signal, and a client
/// distinguishes them by which endpoint it called.
///
/// `commit_token` is the already-built header value, not the token list: a
/// normal write passes [`encode_commit_tokens`] of its receipt, and an
/// idempotency replay passes the receipt's stored value verbatim, so a
/// replayed response carries the byte-identical header the original did.
fn otlp_response(body: Vec<u8>, commit_token: Option<&str>) -> Response {
    let mut response = Bytes::from(body).into_response();
    response.headers_mut().insert(
        "content-type",
        HeaderValue::from_static("application/x-protobuf"),
    );
    if let Some(encoded) = commit_token
        && let Ok(value) = HeaderValue::from_str(encoded)
    {
        response.headers_mut().insert(COMMIT_TOKEN_HEADER, value);
    }
    response
}

/// Build the `x-ravel-commit-token` header value from a write receipt's
/// tokens: one `CommitToken::encode()` per shard the request flushed through,
/// comma-joined (docs/consistency-model.md). `None` when the write produced
/// no tokens (buffered mode, or nothing admitted), so no header is emitted.
///
/// This is the exact string an idempotency marker stores, so a keyed replay
/// round-trips it back out unchanged; it lives here as the single definition
/// both transports and the marker-write path share.
pub(crate) fn encode_commit_tokens(tokens: &[ravel_types::CommitToken]) -> Option<String> {
    if tokens.is_empty() {
        return None;
    }
    Some(
        tokens
            .iter()
            .map(|token| token.encode())
            .collect::<Vec<_>>()
            .join(","),
    )
}

/// Extract the opaque idempotency key from request headers/metadata (both
/// reach here as a [`HeaderMap`]; the gRPC handlers convert metadata first).
/// An absent or empty key is `None` (plain at-least-once); length validation
/// against [`MAX_IDEMPOTENCY_KEY_BYTES`] happens inside the signal handler so
/// the rejection is a typed error the transport maps to its own status code.
pub(crate) fn idempotency_key_from_headers(headers: &HeaderMap) -> Option<Vec<u8>> {
    headers
        .get(IDEMPOTENCY_KEY_HEADER)
        .map(|value| value.as_bytes().to_vec())
        .filter(|key| !key.is_empty())
}

/// The request's ingest-hour bucket, computed once from `ingest_ts_ns` and
/// used for both the marker lookup (`read_marker`'s `now` bucket) and the
/// marker write, so the two can never drift within one request.
///
/// It mirrors `ravel_ingest`'s `checked_ingest_hour_bucket` formula
/// (`div_euclid` by [`NS_PER_HOUR`]); that function and its `NS_PER_HOUR` are
/// `pub(crate)` to `ravel-ingest` and unreachable from this crate, and the
/// commit token's `ingest_hour_bucket` field (the other in-tree source) only
/// exists *after* a write, so it cannot serve the pre-write lookup. `None`
/// for a non-positive or non-representable reading: idempotency then fails
/// open to the normal at-least-once path rather than failing a request whose
/// data is (or will be) durably committed regardless.
pub(crate) fn request_ingest_hour_bucket(ingest_ts_ns: i64) -> Option<u32> {
    if ingest_ts_ns <= 0 {
        return None;
    }
    u32::try_from(ingest_ts_ns.div_euclid(NS_PER_HOUR)).ok()
}

pub(crate) fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}

/// The in-flight permit and the tenant both come from
/// [`crate::ingest_admission::admit_ingest_request`], which ran on this
/// request's head before `body` was read (issue #1705). `Extension<TenantId>`
/// is present on every request that reaches here: the middleware is wired
/// onto these routes in [`router`] and returns 401 itself when it cannot
/// resolve one.
async fn export_metrics(
    State(state): State<Arc<GatewayState>>,
    Extension(tenant): Extension<TenantId>,
    Extension(IngestPermitHeld(permit)): Extension<IngestPermitHeld>,
    Extension(PendingAckHeld(pending_ack)): Extension<PendingAckHeld>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let mode = resolve_write_mode(&headers, state.strict_flush_policy);

    // Layer 2 (ADR-0051 section 2) plus gzip dispatch (ADR-0084): charge the
    // byte rate and return the OTLP protobuf bytes, decompressing first when
    // the client sent gzip. Identity is unchanged from before. On the gzip path
    // `decode_charge` holds the process-wide budget charge for the retained
    // inflate chunks (empty on the identity path); it is released once prost has
    // decoded and freed them, just below (ADR-0069 as amended by issue #1297).
    let (body, decode_charge) =
        match admit_and_decode_body(&state, &headers, &tenant, Signal::Metrics, body).await {
            Ok(decoded) => decoded,
            Err(response) => return *response,
        };

    // `decode` consumes the body, so prost's own return frees the
    // retained inflate chunks: it copies them into owned protobuf structs and
    // nothing borrows them afterwards.
    let request = match body.decode::<ExportMetricsServiceRequest>() {
        Ok(request) => request,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                format!("invalid OTLP payload: {err}"),
            )
                .into_response();
        }
    };
    // Release the inflate charge here, with the chunks already freed, before the
    // router takes its own charge for the normalized batch: the inflate charge
    // and the router's buffered charge never coexist, so a request whose inflate
    // and batch each fit the budget is not shed for their sum (issue #1297).
    drop(decode_charge);

    match crate::ingest::handle_export_releasing(
        &state.ingest,
        tenant,
        mode,
        request,
        now_ns(),
        &permit,
        &pending_ack,
    )
    .await
    {
        Ok(outcome) => otlp_response(
            outcome.response.encode_to_vec(),
            encode_commit_tokens(&outcome.tokens).as_deref(),
        ),
        Err(IngestRequestError::Admission(rejection)) => admission_rejection_response(rejection),
        // Receiver-clock floor (ADR-0051 amendment): 503, the fault is
        // the replica's and a retry against a healthy one succeeds.
        Err(
            err @ (IngestRequestError::ClockImplausible(_) | IngestRequestError::CompatRefused(_)),
        ) => (StatusCode::SERVICE_UNAVAILABLE, err.to_string()).into_response(),
        Err(err @ (IngestRequestError::Provisioning(_) | IngestRequestError::IpcryptRules)) => {
            (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response()
        }
        // The buffer-budget shed (ADR-0069) is a 429, not the 503 the other
        // write failures take: it is an admission backpressure signal, not a
        // durability failure, and the client should retry with backoff.
        Err(IngestRequestError::Write(WriteError::BufferBudgetExceeded)) => {
            ingest_buffer_budget_shed_response()
        }
        // The pending strict-ack bound (ADR-2793 decision 4) refuses a strict
        // write before it buffers anything: the same 429 as the in-flight
        // shed, with its own body text.
        Err(IngestRequestError::Write(WriteError::PendingAckLimitReached)) => {
            pending_ack_shed_response()
        }
        Err(IngestRequestError::Write(err @ WriteError::DeferralCapReached)) => {
            ingest_deferral_cap_response(err.to_string())
        }
        // Retryable at the client: the same replica or a healthy one can
        // succeed on the identical request later.
        Err(IngestRequestError::Write(write_err)) if write_err.is_retryable() => {
            #[cfg(feature = "antithesis")]
            antithesis_metrics_write_failure(&write_err);
            (StatusCode::SERVICE_UNAVAILABLE, write_err.to_string()).into_response()
        }
        // Not retryable: the input itself cannot be accepted (e.g. a
        // series value-kind mismatch), so 400 rather than the 503 that would
        // tell a well-behaved exporter to retry forever.
        Err(IngestRequestError::Write(write_err)) => {
            (StatusCode::BAD_REQUEST, write_err.to_string()).into_response()
        }
    }
}

/// `POST /v1/logs`. Same shape as [`export_metrics`], down to the status
/// codes: 401 for an unresolvable tenant, 400 for an undecodable body or a
/// non-retryable write the log pipeline rejected, 503 for a retryable write
/// failure.
async fn export_logs(
    State(state): State<Arc<GatewayState>>,
    Extension(tenant): Extension<TenantId>,
    Extension(IngestPermitHeld(permit)): Extension<IngestPermitHeld>,
    Extension(PendingAckHeld(pending_ack)): Extension<PendingAckHeld>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let mode = resolve_write_mode(&headers, state.strict_flush_policy);
    let direct = state.logs_ingest.normalize_metrics.logs_direct().enabled();
    // The wire body, kept for a direct-path request the router hands back
    // after the inflate chunks are gone. `Bytes` clones share the buffer.
    let wire = direct.then(|| body.clone());

    // Layer 2 (ADR-0051 section 2) plus gzip dispatch (ADR-0084): charge the
    // byte rate and return the OTLP protobuf bytes, decompressing first when
    // the client sent gzip. Identity is unchanged from before.
    // `decode_charge`: see `export_metrics`. Released once decode or the
    // direct walk has consumed and freed the inflate chunks, before the log
    // write below.
    let (body, decode_charge) =
        match admit_and_decode_body(&state, &headers, &tenant, Signal::Logs, body).await {
            Ok(decoded) => decoded,
            Err(response) => return *response,
        };

    let idempotency_key = idempotency_key_from_headers(&headers);
    // One clock reading per request: the walk normalizes under it and the
    // write admits under it, on the direct path and on either fallback.
    let ingest_ts_ns = now_ns();

    let (body, decode_charge) = if let Some(wire) = wire {
        let walk = body.with_request_bytes(|bytes| {
            crate::logs_direct::walk_request(&state.logs_ingest, &tenant, bytes, ingest_ts_ns)
        });
        match walk {
            Walk::Walked(walked) => {
                // The pieces own copies of every cell, so the chunks and
                // their charge go before the projection charge is taken.
                drop(body);
                drop(decode_charge);
                return export_logs_walked(
                    &state,
                    &headers,
                    wire,
                    tenant,
                    mode,
                    *walked,
                    ingest_ts_ns,
                    idempotency_key,
                    &permit,
                    &pending_ack,
                )
                .await;
            }
            Walk::Bail(reason) => {
                state
                    .logs_ingest
                    .normalize_metrics
                    .logs_direct()
                    .record_fallback(FallbackReason::Bail(reason));
                (body, decode_charge)
            }
        }
    } else {
        (body, decode_charge)
    };

    let request = match decode_logs_request(body) {
        Ok(request) => request,
        Err(response) => return *response,
    };
    // See `export_metrics`: decode consumed the chunks and prost owns the
    // decoded structs, so release the charge before the router charges the
    // normalized batch, so the two never coexist (issue #1297).
    drop(decode_charge);

    logs_response(
        crate::logs_ingest::handle_export_logs_releasing(
            &state.logs_ingest,
            tenant,
            mode,
            request,
            ingest_ts_ns,
            idempotency_key,
            &permit,
            &pending_ack,
        )
        .await,
    )
}

/// The prost decode of a logs body, a malformed one answered 400 with
/// prost's error text.
fn decode_logs_request(body: OtlpBody) -> Result<ExportLogsServiceRequest, Box<Response>> {
    body.decode::<ExportLogsServiceRequest>().map_err(|err| {
        Box::new(
            (
                StatusCode::BAD_REQUEST,
                format!("invalid OTLP payload: {err}"),
            )
                .into_response(),
        )
    })
}

/// The direct path's write of a request [`crate::logs_direct::walk_request`]
/// walked. `wire` moves into the write, which drops it once the router takes
/// the pieces. A request the router hands back comes back with it and is
/// decoded again from it (a gzip body inflated again, under a fresh charge
/// released after decode, as above) and written as rows with the stream
/// admission already decided.
#[allow(clippy::too_many_arguments)]
async fn export_logs_walked(
    state: &GatewayState,
    headers: &HeaderMap,
    wire: Bytes,
    tenant: TenantId,
    mode: ravel_ingest::WriteMode,
    walked: WalkedRequest,
    ingest_ts_ns: i64,
    idempotency_key: Option<Vec<u8>>,
    permit: &IngestPermitHandle,
    pending_ack: &PendingAckHandle,
) -> Response {
    let mut resume = match crate::logs_ingest::handle_export_logs_walked(
        &state.logs_ingest,
        tenant,
        mode,
        walked,
        wire,
        ingest_ts_ns,
        idempotency_key,
        permit,
        pending_ack,
    )
    .await
    {
        DirectWrite::Done(result) => return logs_response(result),
        DirectWrite::RowPath(resume) => resume,
    };
    let (body, decode_charge) = match redecode_body(state, headers, resume.take_wire()).await {
        Ok(decoded) => decoded,
        Err(response) => return *response,
    };
    let request = match decode_logs_request(body) {
        Ok(request) => request,
        Err(response) => return *response,
    };
    drop(decode_charge);
    logs_response(
        crate::logs_ingest::resume_row_path(&state.logs_ingest, *resume, request, permit).await,
    )
}

/// The HTTP answer to a log write's outcome.
fn logs_response(result: Result<LogIngestOutcome, LogIngestRequestError>) -> Response {
    match result {
        Ok(outcome) => otlp_response(
            outcome.response.encode_to_vec(),
            outcome.commit_token_header().as_deref(),
        ),
        Err(LogIngestRequestError::Admission(rejection)) => admission_rejection_response(rejection),
        Err(
            err @ (LogIngestRequestError::ClockImplausible(_)
            | LogIngestRequestError::CompatRefused(_)),
        ) => (StatusCode::SERVICE_UNAVAILABLE, err.to_string()).into_response(),
        Err(err @ LogIngestRequestError::InvalidIdempotencyKey { .. }) => {
            (StatusCode::BAD_REQUEST, err.to_string()).into_response()
        }
        Err(
            err @ (LogIngestRequestError::Provisioning(_) | LogIngestRequestError::IpcryptRules),
        ) => (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
        Err(LogIngestRequestError::Write(LogWriteError::BufferBudgetExceeded)) => {
            ingest_buffer_budget_shed_response()
        }
        Err(LogIngestRequestError::Write(LogWriteError::PendingAckLimitReached)) => {
            pending_ack_shed_response()
        }
        Err(LogIngestRequestError::Write(err @ LogWriteError::DeferralCapReached)) => {
            ingest_deferral_cap_response(err.to_string())
        }
        // Retryable at the client: the same replica or a healthy one can
        // succeed on the identical request later.
        Err(LogIngestRequestError::Write(write_err)) if write_err.is_retryable() => {
            #[cfg(feature = "antithesis")]
            antithesis_logs_write_failure(&write_err);
            (StatusCode::SERVICE_UNAVAILABLE, write_err.to_string()).into_response()
        }
        // Not retryable: the input itself cannot be accepted, so 400 rather
        // than the 503 that would tell a well-behaved exporter to retry
        // forever.
        Err(LogIngestRequestError::Write(write_err)) => {
            (StatusCode::BAD_REQUEST, write_err.to_string()).into_response()
        }
    }
}

/// Marks which retryable failure a metrics write answered with, so a run
/// shows which of the outcome-unknown paths it reached.
#[cfg(feature = "antithesis")]
fn antithesis_metrics_write_failure(err: &WriteError) {
    let err = match err {
        WriteError::PartialWrite { inner, .. } => inner.as_ref(),
        other => other,
    };
    match err {
        WriteError::AckTimeout => antithesis_reachable!(
            "metrics ingest: a strict write timed out waiting for its shard ack",
            serde_json::json!({})
        ),
        WriteError::Abandoned(message) => antithesis_reachable!(
            "metrics ingest: a write was answered Abandoned",
            serde_json::json!({ "message": message })
        ),
        WriteError::ShardUnavailable => antithesis_reachable!(
            "metrics ingest: a write found its shard actor unavailable",
            serde_json::json!({})
        ),
        _ => {}
    }
}

/// The log-pipeline counterpart of [`antithesis_metrics_write_failure`].
#[cfg(feature = "antithesis")]
fn antithesis_logs_write_failure(err: &LogWriteError) {
    let err = match err {
        LogWriteError::PartialWrite { inner, .. } => inner.as_ref(),
        other => other,
    };
    match err {
        LogWriteError::AckTimeout => antithesis_reachable!(
            "logs ingest: a strict write timed out waiting for its shard ack",
            serde_json::json!({})
        ),
        LogWriteError::Abandoned(message) => antithesis_reachable!(
            "logs ingest: a write was answered Abandoned",
            serde_json::json!({ "message": message })
        ),
        LogWriteError::ShardUnavailable => antithesis_reachable!(
            "logs ingest: a write found its shard actor unavailable",
            serde_json::json!({})
        ),
        _ => {}
    }
}

/// `POST /v1/traces`. Same shape as [`export_metrics`] and [`export_logs`],
/// down to the status codes: 401 for an unresolvable tenant, 400 for an
/// undecodable body or a non-retryable write the span pipeline rejected, 503
/// for a retryable write failure.
async fn export_traces(
    State(state): State<Arc<GatewayState>>,
    Extension(tenant): Extension<TenantId>,
    Extension(IngestPermitHeld(permit)): Extension<IngestPermitHeld>,
    Extension(PendingAckHeld(pending_ack)): Extension<PendingAckHeld>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let mode = resolve_write_mode(&headers, state.strict_flush_policy);

    // Layer 2 (ADR-0051 section 2) plus gzip dispatch (ADR-0084): byte rate
    // applies uniformly to every signal including spans (even though spans get
    // no layer-4 admission), charged after decompression on the gzip path.
    // `decode_charge`: see `export_metrics`. Released once decode has consumed
    // and freed the inflate chunks, before the span write below.
    let (body, decode_charge) =
        match admit_and_decode_body(&state, &headers, &tenant, Signal::Spans, body).await {
            Ok(decoded) => decoded,
            Err(response) => return *response,
        };

    let request = match body.decode::<ExportTraceServiceRequest>() {
        Ok(request) => request,
        Err(err) => {
            return (
                StatusCode::BAD_REQUEST,
                format!("invalid OTLP payload: {err}"),
            )
                .into_response();
        }
    };
    // See `export_metrics`: decode consumed the chunks and prost owns the
    // decoded structs, so release the charge before the router charges the
    // normalized batch, so the two never coexist (issue #1297).
    drop(decode_charge);

    let idempotency_key = idempotency_key_from_headers(&headers);

    match crate::traces_ingest::handle_export_traces_releasing(
        &state.traces_ingest,
        tenant,
        mode,
        request,
        now_ns(),
        idempotency_key,
        &permit,
        &pending_ack,
    )
    .await
    {
        Ok(outcome) => otlp_response(
            outcome.response.encode_to_vec(),
            outcome.commit_token_header().as_deref(),
        ),
        Err(
            err @ (SpanIngestRequestError::ClockImplausible(_)
            | SpanIngestRequestError::CompatRefused(_)),
        ) => (StatusCode::SERVICE_UNAVAILABLE, err.to_string()).into_response(),
        Err(err @ SpanIngestRequestError::InvalidIdempotencyKey { .. }) => {
            (StatusCode::BAD_REQUEST, err.to_string()).into_response()
        }
        Err(
            err @ (SpanIngestRequestError::Provisioning(_) | SpanIngestRequestError::IpcryptRules),
        ) => (StatusCode::INTERNAL_SERVER_ERROR, err.to_string()).into_response(),
        Err(SpanIngestRequestError::Write(SpanWriteError::BufferBudgetExceeded)) => {
            ingest_buffer_budget_shed_response()
        }
        Err(SpanIngestRequestError::Write(SpanWriteError::PendingAckLimitReached)) => {
            pending_ack_shed_response()
        }
        Err(SpanIngestRequestError::Write(err @ SpanWriteError::DeferralCapReached)) => {
            ingest_deferral_cap_response(err.to_string())
        }
        // Retryable at the client: the same replica or a healthy one can
        // succeed on the identical request later.
        Err(SpanIngestRequestError::Write(write_err)) if write_err.is_retryable() => {
            (StatusCode::SERVICE_UNAVAILABLE, write_err.to_string()).into_response()
        }
        // Not retryable: the input itself cannot be accepted, so 400 rather
        // than the 503 that would tell a well-behaved exporter to retry
        // forever.
        Err(SpanIngestRequestError::Write(write_err)) => {
            (StatusCode::BAD_REQUEST, write_err.to_string()).into_response()
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
pub(crate) mod tests {
    use std::io::Write as _;

    use axum::http::header;
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
    use opentelemetry_proto::tonic::metrics::v1::metric::Data as MetricData;
    use opentelemetry_proto::tonic::metrics::v1::number_data_point::Value as NumberValue;
    use opentelemetry_proto::tonic::metrics::v1::{
        AggregationTemporality, ExponentialHistogram, ExponentialHistogramDataPoint, Gauge, Metric,
        NumberDataPoint, ResourceMetrics, ScopeMetrics,
    };
    use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};
    use ravel_ingest::{
        AdmissionController, AdmissionLimits, IngestByteBudget, IngestByteBudgetLimit,
        IngestConfig, IngestRouter, LogIngestRouter, PendingAckBudget, RateLimit, SpanIngestRouter,
        SystemClock,
    };
    use ravel_object_store::ObjectStoreBackend;
    use ravel_object_store::fault::{FaultPlan, FaultStore, Op, Rule, ScriptedFault};
    use ravel_object_store::memory::MemoryStore;
    use ravel_otlp::{IngestLimits, LogIngestLimits, SpanIngestLimits};
    use ravel_query::http::AuthError;

    use super::*;
    use crate::ingest_byte_metrics::IngestByteMetrics;
    use crate::ingest_concurrency::{IngestConcurrencyController, IngestConcurrencyLimit};
    use crate::ingest_decode::{MAX_DECOMPRESSED_OTLP_BODY_BYTES, decompress_gzip_capped_charged};
    use crate::normalize_reject_metrics::NormalizeRejectMetrics;

    pub(crate) const TENANT: &str = "acme";

    /// Resolves every request to the same fixed tenant, so a handler test can
    /// find that tenant's admission usage row without threading a token.
    struct FixedTenantResolver(TenantId);

    impl TenantResolver for FixedTenantResolver {
        fn resolve(&self, _headers: &HeaderMap) -> Result<TenantId, AuthError> {
            Ok(self.0.clone())
        }
    }

    /// A `GatewayState` over `store`, whose admission controller carries
    /// `limits` as its per-tenant defaults (so the fixed tenant gets them), and
    /// whose metrics, log, and span routers all share `budget` as their ingest
    /// buffer byte budget. The routers are all real, so a handler runs the full
    /// ingest path and returns the same status a client would see.
    pub(crate) fn state_with_store_and_budget(
        store: Arc<dyn ObjectStoreBackend>,
        limits: AdmissionLimits,
        budget: Arc<IngestByteBudget>,
    ) -> Arc<GatewayState> {
        state_with_pending_ack(store, limits, budget, Arc::new(PendingAckBudget::new(0)))
    }

    /// [`state_with_store_and_budget`] whose three routers share `pending_ack`
    /// as their pending strict-ack budget, as the server builds them, so the
    /// admission layer's `pending_ack_budget` is each router's.
    pub(crate) fn state_with_pending_ack(
        store: Arc<dyn ObjectStoreBackend>,
        limits: AdmissionLimits,
        budget: Arc<IngestByteBudget>,
        pending_ack: Arc<PendingAckBudget>,
    ) -> Arc<GatewayState> {
        let log_router = Arc::new(
            LogIngestRouter::new(
                IngestConfig::default(),
                store.clone(),
                Arc::new(SystemClock),
                pending_ack.clone(),
            )
            .with_budget(budget.clone()),
        );
        state_with_log_router(
            store,
            limits,
            budget,
            pending_ack,
            log_router,
            // One instance across all three signals, as in `gateway_state`: a
            // test that reads it sees what a scrape would.
            Arc::new(NormalizeRejectMetrics::new()),
        )
    }

    /// [`state_with_pending_ack`] whose log pipeline writes through
    /// `log_router`, and whose three signals share `normalize_metrics`.
    pub(crate) fn state_with_log_router(
        store: Arc<dyn ObjectStoreBackend>,
        limits: AdmissionLimits,
        budget: Arc<IngestByteBudget>,
        pending_ack: Arc<PendingAckBudget>,
        log_router: Arc<LogIngestRouter>,
        normalize_metrics: Arc<NormalizeRejectMetrics>,
    ) -> Arc<GatewayState> {
        let metrics_router = Arc::new(
            IngestRouter::new(
                IngestConfig::default(),
                store.clone(),
                Signal::Metrics,
                Arc::new(SystemClock),
                pending_ack.clone(),
            )
            .with_budget(budget.clone()),
        );
        let span_router = Arc::new(
            SpanIngestRouter::new(
                IngestConfig::default(),
                store.clone(),
                Arc::new(SystemClock),
                pending_ack.clone(),
            )
            .with_budget(budget.clone()),
        );
        let admission = Arc::new(AdmissionController::new(Arc::new(SystemClock), limits));
        Arc::new(GatewayState {
            tenant_resolver: Arc::new(FixedTenantResolver(TenantId::new(TENANT))),
            ingest: crate::ingest::IngestState {
                router: metrics_router,
                limits: IngestLimits::default(),
                ack_deadline: std::time::Duration::from_secs(5),
                admission: admission.clone(),
                recovery: None,
                provisioning: None,
                metadata_sink: None,
                normalize_metrics: normalize_metrics.clone(),
                budget: budget.clone(),
                ipcrypt: crate::ipcrypt::IpcryptPolicy::disabled(),
            },
            logs_ingest: crate::logs_ingest::LogIngestState {
                router: log_router,
                limits: LogIngestLimits::default(),
                ack_deadline: std::time::Duration::from_secs(5),
                admission: admission.clone(),
                store: store.clone(),
                recovery: None,
                provisioning: None,
                normalize_metrics: normalize_metrics.clone(),
                budget: budget.clone(),
                ipcrypt: crate::ipcrypt::IpcryptPolicy::disabled(),
            },
            traces_ingest: crate::traces_ingest::SpanIngestState {
                router: span_router,
                limits: SpanIngestLimits::default(),
                ack_deadline: std::time::Duration::from_secs(5),
                admission: admission.clone(),
                store: store.clone(),
                recovery: None,
                provisioning: None,
                normalize_metrics: normalize_metrics.clone(),
                budget: budget.clone(),
                ipcrypt: crate::ipcrypt::IpcryptPolicy::disabled(),
            },
            admission,
            budget,
            ingest_concurrency: IngestConcurrencyController::shared(
                IngestConcurrencyLimit::Unlimited,
            ),
            ingest_byte_metrics: Arc::new(IngestByteMetrics::new()),
            write_gate: None,
            strict_flush_policy: crate::config::StrictFlushPolicy::Aged,
        })
    }

    /// A `GatewayState` over `MemoryStore`, whose admission controller carries
    /// `limits` as its per-tenant defaults and whose routers share an
    /// unlimited ingest buffer budget (today's default).
    ///
    /// `pub(crate)`: reused by `otlp_grpc`'s test module, so the gRPC
    /// permanent-write-error status test exercises the same fixture as the
    /// HTTP one instead of a second hand-built `GatewayState`.
    pub(crate) fn state_with_limits(limits: AdmissionLimits) -> Arc<GatewayState> {
        state_with_store_and_budget(
            Arc::new(MemoryStore::new()),
            limits,
            IngestByteBudget::shared(IngestByteBudgetLimit::Unlimited),
        )
    }

    /// A `GatewayState` over `store`, with default admission limits and an
    /// unlimited ingest buffer budget: for tests that fault-inject the store
    /// rather than the admission or budget layers.
    fn state_with_store(store: Arc<dyn ObjectStoreBackend>) -> Arc<GatewayState> {
        state_with_store_and_budget(
            store,
            AdmissionLimits::default(),
            IngestByteBudget::shared(IngestByteBudgetLimit::Unlimited),
        )
    }

    /// A `GatewayState` over `MemoryStore`, with default admission limits and
    /// an ingest buffer budget of zero: any write charges it and is shed
    /// before touching a shard.
    fn state_with_zero_budget() -> Arc<GatewayState> {
        state_with_store_and_budget(
            Arc::new(MemoryStore::new()),
            AdmissionLimits::default(),
            IngestByteBudget::shared(IngestByteBudgetLimit::Bounded(0)),
        )
    }

    /// A metrics export that compresses well: `points` copies of one gauge data
    /// point, so the decompressed protobuf is many times the gzip size. The
    /// distinction matters for the charging tests, which assert the byte rate is
    /// charged the decompressed length, not the compressed one.
    pub(crate) fn compressible_request(points: usize) -> ExportMetricsServiceRequest {
        let data_points = (0..points)
            .map(|_| NumberDataPoint {
                time_unix_nano: now_ns() as u64,
                value: Some(NumberValue::AsDouble(1.0)),
                ..Default::default()
            })
            .collect();
        ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                scope_metrics: vec![ScopeMetrics {
                    metrics: vec![Metric {
                        name: "requests_total".to_string(),
                        data: Some(MetricData::Gauge(Gauge { data_points })),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }
    }

    /// A metrics export carrying two metrics of the same name and empty
    /// attributes, so they share one `series_id`: one a scalar `Gauge` point,
    /// the other a native (`ExponentialHistogram`) point. `ingest.rs`'s
    /// `handle_export` routes both points through one
    /// `write_values_with_exemplars` call, so `shard.rs`'s `merge` sees both
    /// claims for the same series in one batch and returns
    /// `WriteError::SeriesValueKindMismatch` -- a non-retryable, permanent
    /// rejection of the input itself.
    ///
    /// `pub(crate)`: reused by `otlp_grpc`'s test module (see
    /// `state_with_limits`).
    pub(crate) fn value_kind_mismatch_request() -> ExportMetricsServiceRequest {
        let ts = now_ns() as u64;
        ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                scope_metrics: vec![ScopeMetrics {
                    metrics: vec![
                        Metric {
                            name: "conflicting_series".to_string(),
                            data: Some(MetricData::Gauge(Gauge {
                                data_points: vec![NumberDataPoint {
                                    time_unix_nano: ts,
                                    value: Some(NumberValue::AsDouble(1.0)),
                                    ..Default::default()
                                }],
                            })),
                            ..Default::default()
                        },
                        Metric {
                            name: "conflicting_series".to_string(),
                            data: Some(MetricData::ExponentialHistogram(ExponentialHistogram {
                                data_points: vec![ExponentialHistogramDataPoint {
                                    time_unix_nano: ts,
                                    ..Default::default()
                                }],
                                aggregation_temporality: AggregationTemporality::Cumulative as i32,
                            })),
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }
    }

    /// One minimal, valid log export: a single record, so a handler exercises
    /// the full decode-and-write path without tripping any admission or
    /// decode rejection ahead of the write itself.
    fn minimal_log_request() -> ExportLogsServiceRequest {
        ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                scope_logs: vec![ScopeLogs {
                    log_records: vec![LogRecord {
                        time_unix_nano: now_ns() as u64,
                        severity_number: 9,
                        severity_text: "INFO".to_string(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }
    }

    /// One minimal, valid trace export: a single span, so a handler exercises
    /// the full decode-and-write path without tripping any admission or
    /// decode rejection ahead of the write itself.
    fn minimal_trace_request() -> ExportTraceServiceRequest {
        ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                scope_spans: vec![ScopeSpans {
                    spans: vec![Span {
                        trace_id: vec![7u8; 16],
                        span_id: vec![3u8; 8],
                        name: "span".to_string(),
                        start_time_unix_nano: now_ns() as u64,
                        end_time_unix_nano: now_ns() as u64,
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }
    }

    /// One-member gzip of `data`.
    pub(crate) fn gzip(data: &[u8]) -> Vec<u8> {
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder.write_all(data).expect("gzip write");
        encoder.finish().expect("gzip finish")
    }

    /// The fixed tenant's metrics admission usage row, or `None` if untouched.
    fn metrics_usage(state: &GatewayState) -> Option<ravel_ingest::TenantUsage> {
        let want = TenantId::new(TENANT).hash();
        state
            .admission
            .usage_snapshot()
            .into_iter()
            .find(|row| row.tenant_hash == want && row.signal == Signal::Metrics)
    }

    /// The tenant the admission middleware resolves from the request headers
    /// before the body extractor runs (issue #1705). A test that calls a
    /// handler directly stands in for that middleware, since the handler no
    /// longer resolves a tenant of its own.
    fn admitted_tenant() -> Extension<TenantId> {
        Extension(TenantId::new(TENANT))
    }

    /// The marker a handler called directly sees: no layer admitted it, so
    /// the handle holds nothing and its release is a no-op.
    fn no_permit() -> Extension<IngestPermitHeld> {
        Extension(IngestPermitHeld(
            crate::ingest_concurrency::IngestPermitHandle::default(),
        ))
    }

    /// The pending-ack marker a handler called directly sees: an empty
    /// handle, so the router takes the permit itself for a strict write.
    fn no_pending_ack() -> Extension<PendingAckHeld> {
        Extension(PendingAckHeld(
            crate::ingest_admission::PendingAckHandle::default(),
        ))
    }

    pub(crate) fn gzip_headers() -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"));
        headers
    }

    /// ADR-0084 decision 1/4: a gzip body is decoded and ingested (200), and the
    /// byte rate is charged the DECOMPRESSED length, not the compressed one.
    ///
    /// Non-vacuity: the request is chosen so `compressed_len` is far below
    /// `decompressed_len`, and the test asserts the charge equals the latter and
    /// differs from the former. Change `admit_and_decode_body`'s gzip
    /// `check_byte_rate(decompressed_len)` to charge `wire_len` and this fails.
    #[tokio::test]
    async fn gzip_body_is_accepted_and_charged_decompressed() {
        let state = state_with_limits(AdmissionLimits::default());
        let encoded = compressible_request(2000).encode_to_vec();
        let compressed = gzip(&encoded);
        assert!(
            compressed.len() < encoded.len(),
            "fixture must compress: compressed={} decompressed={}",
            compressed.len(),
            encoded.len()
        );

        let response = export_metrics(
            State(state.clone()),
            admitted_tenant(),
            no_permit(),
            no_pending_ack(),
            gzip_headers(),
            Bytes::from(compressed.clone()),
        )
        .await;
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "gzip body must be accepted"
        );

        let usage = metrics_usage(&state).expect("a metrics usage row after admitting the request");
        assert_eq!(
            usage.bytes_admitted_total,
            encoded.len() as u64,
            "the byte rate must charge the decompressed length"
        );
        assert_ne!(
            usage.bytes_admitted_total,
            compressed.len() as u64,
            "the charge must not be the compressed length"
        );

        // The wire (compressed) size is recorded separately for /metrics.
        let wire = state.ingest_byte_metrics.snapshot();
        let row = wire
            .iter()
            .find(|r| r.tenant_hash == TenantId::new(TENANT).hash() && r.signal == Signal::Metrics)
            .expect("a wire-bytes row");
        assert_eq!(row.wire_bytes_total, compressed.len() as u64);
    }

    /// ADR-0084 decision 3: a body inflating past 64 MiB is rejected 413 while
    /// expanding, without the process allocating the full expansion (the decoder
    /// is read through `take(cap + 1)`, so at most 64 MiB + 1 is ever buffered).
    ///
    /// Non-vacuity: delete `decompress_gzip_capped_charged`'s projected-size cap
    /// check (`if produced + read as u64 > cap_u64 { return Err(TooLarge) }`) and
    /// the oversized body flows on to prost as a truncated buffer, turning the
    /// 413 into a 400.
    #[tokio::test]
    async fn gzip_bomb_over_cap_is_rejected_413() {
        let state = state_with_limits(AdmissionLimits::default());
        // Zeros compress ~1000:1, so this is a small body that inflates past the
        // 64 MiB cap. It need not be valid OTLP: the cap trips before decode.
        let bomb_plain = vec![0u8; MAX_DECOMPRESSED_OTLP_BODY_BYTES + 1024];
        let compressed = gzip(&bomb_plain);
        assert!(
            compressed.len() < 1024 * 1024,
            "the compressed bomb must stay small: {}",
            compressed.len()
        );

        let response = export_metrics(
            State(state),
            admitted_tenant(),
            no_permit(),
            no_pending_ack(),
            gzip_headers(),
            Bytes::from(compressed),
        )
        .await;
        assert_eq!(
            response.status(),
            StatusCode::PAYLOAD_TOO_LARGE,
            "an over-cap decompression must be 413"
        );
    }

    /// Issue #1297 review finding 1: the decompressed cap is checked BEFORE the
    /// budget charge, so a body inflating one byte past the cap is answered with
    /// the documented 413 even when the budget has exactly the cap of headroom
    /// and the crossing byte would not fit. The shed counter stays at zero (the
    /// request was refused by the cap, not by backpressure) and every partial
    /// charge taken while inflating is refunded, so the in-flight gauge returns
    /// to zero.
    ///
    /// The ceiling is deliberately the cap exactly: that is the configuration in
    /// which charging the crossing byte first is observable, because the byte
    /// past the cap is also the byte past the ceiling.
    ///
    /// Non-vacuity: move the cap check back after the loop (charge and retain
    /// every chunk, then `if produced > cap_u64 { return Err(TooLarge) }`) and
    /// the crossing byte is charged before the cap is consulted, so the budget
    /// rejects it and the handler answers 429 where 413 is asserted.
    #[tokio::test]
    async fn over_cap_gzip_body_is_413_even_when_the_ceiling_equals_the_cap() {
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Bounded(
            MAX_DECOMPRESSED_OTLP_BODY_BYTES as u64,
        ));
        let state = state_with_store_and_budget(
            Arc::new(MemoryStore::new()),
            AdmissionLimits::default(),
            budget.clone(),
        );
        // Exactly one byte past the cap: zeros, so the compressed body stays
        // small and the cap (not the wire-body limit) is what trips.
        let one_past_cap = vec![0u8; MAX_DECOMPRESSED_OTLP_BODY_BYTES + 1];
        let compressed = gzip(&one_past_cap);

        let response = export_metrics(
            State(state),
            admitted_tenant(),
            no_permit(),
            no_pending_ack(),
            gzip_headers(),
            Bytes::from(compressed),
        )
        .await;
        assert_eq!(
            response.status(),
            StatusCode::PAYLOAD_TOO_LARGE,
            "an over-cap inflate is refused by the cap, so 413 and never the budget's 429"
        );
        assert_eq!(
            budget.shed_total(),
            0,
            "the cap rejection is not a budget shed, so the shed counter is untouched"
        );
        assert_eq!(
            budget.in_flight_bytes(),
            0,
            "every chunk charged while inflating is refunded on the cap rejection"
        );
    }

    /// ADR-0084 decision 1: a concatenated multi-member gzip stream ingests ALL
    /// members. The fixture splits one encoded request across two members, so a
    /// decoder that stops after member one (`GzDecoder`) yields a truncated,
    /// undecodable protobuf.
    ///
    /// Non-vacuity: swap `decompress_gzip_capped_charged`'s `MultiGzDecoder` for
    /// `GzDecoder` and only the first half decompresses, so prost sees a
    /// truncated message and the handler returns 400 instead of 200.
    #[tokio::test]
    async fn gzip_multi_member_stream_ingests_all_members() {
        let state = state_with_limits(AdmissionLimits::default());
        let encoded = compressible_request(500).encode_to_vec();
        let mid = encoded.len() / 2;
        assert!(mid > 0 && mid < encoded.len(), "need a real two-way split");
        // Two independently-framed gzip members, concatenated. Each is a
        // complete gzip stream; MultiGzDecoder decodes both and yields the full
        // `encoded`, GzDecoder would yield only the first half.
        let mut two_member = gzip(&encoded[..mid]);
        two_member.extend_from_slice(&gzip(&encoded[mid..]));

        // Sanity: our own capped decoder reconstructs the whole thing. An
        // unlimited budget never sheds, so this exercises decode alone.
        let unlimited = IngestByteBudget::shared(IngestByteBudgetLimit::Unlimited);
        let (round_trip, _charges) = decompress_gzip_capped_charged(
            &two_member,
            MAX_DECOMPRESSED_OTLP_BODY_BYTES,
            &unlimited,
        )
        .expect("decodes");
        assert_eq!(round_trip.concat(), encoded, "both members must decompress");

        let response = export_metrics(
            State(state.clone()),
            admitted_tenant(),
            no_permit(),
            no_pending_ack(),
            gzip_headers(),
            Bytes::from(two_member),
        )
        .await;
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "both members must ingest as one request"
        );
        let usage = metrics_usage(&state).expect("a metrics usage row");
        assert_eq!(
            usage.bytes_admitted_total,
            encoded.len() as u64,
            "the charge covers the whole decompressed stream, not one member"
        );
    }

    /// ADR-0084 decision 1: trailing bytes after a well-formed gzip stream are a
    /// 400, never silently truncated.
    #[tokio::test]
    async fn gzip_trailing_garbage_is_rejected_400() {
        let state = state_with_limits(AdmissionLimits::default());
        let encoded = compressible_request(10).encode_to_vec();
        let mut body = gzip(&encoded);
        body.extend_from_slice(b"trailing junk not a gzip header");

        let response = export_metrics(
            State(state),
            admitted_tenant(),
            no_permit(),
            no_pending_ack(),
            gzip_headers(),
            Bytes::from(body),
        )
        .await;
        assert_eq!(
            response.status(),
            StatusCode::BAD_REQUEST,
            "trailing bytes after the stream must be 400"
        );
    }

    /// ADR-0084 decision 1: an unsupported single coding, and any multi-coding
    /// list, are 415 (never treated as identity, which would hand prost a
    /// compressed body and produce the misleading 400 this ADR removes).
    #[tokio::test]
    async fn unsupported_content_encoding_is_415() {
        for value in ["deflate", "br", "gzip, gzip", "deflate, gzip"] {
            let state = state_with_limits(AdmissionLimits::default());
            let encoded = compressible_request(10).encode_to_vec();
            let mut headers = HeaderMap::new();
            headers.insert(
                header::CONTENT_ENCODING,
                HeaderValue::from_str(value).unwrap(),
            );
            let response = export_metrics(
                State(state),
                admitted_tenant(),
                no_permit(),
                no_pending_ack(),
                headers,
                Bytes::from(gzip(&encoded)),
            )
            .await;
            assert_eq!(
                response.status(),
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "Content-Encoding {value:?} must be 415"
            );
        }
    }

    /// ADR-0084 decision 1/4: the identity path is byte-for-byte unchanged. An
    /// uncompressed body (absent Content-Encoding) is charged its wire length,
    /// exactly as today, and `x-gzip` is honored as a gzip alias.
    #[tokio::test]
    async fn identity_path_charge_is_wire_length() {
        let state = state_with_limits(AdmissionLimits::default());
        let encoded = compressible_request(50).encode_to_vec();

        let response = export_metrics(
            State(state.clone()),
            admitted_tenant(),
            no_permit(),
            no_pending_ack(),
            HeaderMap::new(),
            Bytes::from(encoded.clone()),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let usage = metrics_usage(&state).expect("a metrics usage row");
        assert_eq!(
            usage.bytes_admitted_total,
            encoded.len() as u64,
            "identity charge must equal the wire body length, as before this change"
        );
    }

    /// ADR-0084 decision 1: `x-gzip` is an accepted alias for `gzip`.
    #[tokio::test]
    async fn x_gzip_alias_is_accepted() {
        let state = state_with_limits(AdmissionLimits::default());
        let encoded = compressible_request(50).encode_to_vec();
        let mut headers = HeaderMap::new();
        headers.insert(header::CONTENT_ENCODING, HeaderValue::from_static("X-Gzip"));
        let response = export_metrics(
            State(state),
            admitted_tenant(),
            no_permit(),
            no_pending_ack(),
            headers,
            Bytes::from(gzip(&encoded)),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK, "x-gzip must be accepted");
    }

    /// ADR-0084 decision 4: an already-over-rate tenant sending a compressed body
    /// is rejected 429 by the compressed-size pre-check, WITHOUT the decompressor
    /// running.
    ///
    /// The body is deliberately not valid gzip. If the pre-check runs first (as
    /// it must), the request is 429 and the bytes are never fed to the decoder;
    /// if decompression ran before the check, the invalid body would surface as
    /// a 400. Asserting 429 therefore proves the decompressor did not run.
    ///
    /// Non-vacuity: delete the `peek_byte_rate` pre-check in
    /// `admit_and_decode_body`'s gzip arm and this returns 400 (the invalid body
    /// reaches the decoder).
    #[tokio::test]
    async fn over_rate_compressed_body_pre_check_rejects_429_without_decompressing() {
        // A tight byte-rate bucket: burst 16 bytes, so any real body is over.
        let limits = AdmissionLimits {
            ingest_byte_rate: RateLimit::Bounded {
                per_sec: 1,
                burst: 16,
            },
            ..AdmissionLimits::default()
        };
        let state = state_with_limits(limits);
        // Not a gzip stream at all, and larger than the 16-byte burst.
        let not_gzip = Bytes::from(vec![0x42u8; 1024]);

        let response = export_metrics(
            State(state.clone()),
            admitted_tenant(),
            no_permit(),
            no_pending_ack(),
            gzip_headers(),
            not_gzip,
        )
        .await;
        assert_eq!(
            response.status(),
            StatusCode::TOO_MANY_REQUESTS,
            "the compressed-size pre-check must reject before decompressing"
        );
        let usage = metrics_usage(&state).expect("a metrics usage row after the rejection");
        assert_eq!(
            usage.requests_rejected_byte_rate_total, 1,
            "the pre-check rejection is counted as a byte-rate rejection"
        );
        assert_eq!(
            usage.bytes_admitted_total, 0,
            "nothing is admitted and no tokens are consumed on the pre-check rejection"
        );
    }

    /// A permanent, non-retryable write rejection (`WriteError::SeriesValueKindMismatch`)
    /// must be 400, not the 503 a retryable failure gets: a well-behaved
    /// exporter that retries only on 503/429 would otherwise retry a request
    /// that can never succeed.
    ///
    /// Non-vacuity: change `export_metrics`'s final `Err(IngestRequestError::Write(write_err))`
    /// arm back to `(StatusCode::SERVICE_UNAVAILABLE, ...)` and this fails,
    /// observing 503 where 400 is asserted.
    #[tokio::test]
    async fn series_value_kind_mismatch_returns_400_not_503() {
        let state = state_with_limits(AdmissionLimits::default());
        let encoded = value_kind_mismatch_request().encode_to_vec();

        let response = export_metrics(
            State(state),
            admitted_tenant(),
            no_permit(),
            no_pending_ack(),
            HeaderMap::new(),
            Bytes::from(encoded),
        )
        .await;
        assert_eq!(
            response.status(),
            StatusCode::BAD_REQUEST,
            "a series value-kind mismatch is a permanent, non-retryable rejection"
        );
    }

    /// A retryable write failure (`WriteError::Abandoned`, from a store that
    /// permanently fails every `Put`) must still be 503: the reorder that
    /// added the 400 arm must not swallow the retryable arm ahead of it.
    ///
    /// Non-vacuity: delete the `if write_err.is_retryable()` guard's arm (or
    /// reorder it after the bare `Write(write_err)` arm) and this fails,
    /// observing 400 where 503 is asserted.
    #[tokio::test]
    async fn a_retryable_write_error_still_returns_503() {
        let plan = FaultPlan::empty().with_rule(Rule::new(
            Op::Put,
            ScriptedFault::Permanent("boom".to_string()),
        ));
        let store: Arc<dyn ObjectStoreBackend> =
            Arc::new(FaultStore::new(MemoryStore::new(), plan));
        let state = state_with_store(store);
        let encoded = compressible_request(10).encode_to_vec();

        let response = export_metrics(
            State(state),
            admitted_tenant(),
            no_permit(),
            no_pending_ack(),
            HeaderMap::new(),
            Bytes::from(encoded),
        )
        .await;
        assert_eq!(
            response.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "an abandoned flush is retryable at the client"
        );
    }

    /// The dedicated buffer-budget-shed 429 arm must survive the reorder that
    /// added the retryable-vs-permanent split below it, for all three
    /// signals: it is easy to accidentally fold into the new
    /// `is_retryable()` guard (`BufferBudgetExceeded` is itself retryable),
    /// which would still return 503 instead of the 429 backpressure signal
    /// clients are meant to see.
    ///
    /// Non-vacuity: delete a handler's dedicated
    /// `Write(*WriteError::BufferBudgetExceeded)` arm (letting it fall
    /// through to the `is_retryable()` arm) and that handler's assertion
    /// fails, observing 503 where 429 is asserted.
    #[tokio::test]
    async fn buffer_budget_shed_still_returns_429() {
        let state = state_with_zero_budget();

        let metrics_response = export_metrics(
            State(state.clone()),
            admitted_tenant(),
            no_permit(),
            no_pending_ack(),
            HeaderMap::new(),
            Bytes::from(compressible_request(1).encode_to_vec()),
        )
        .await;
        assert_eq!(
            metrics_response.status(),
            StatusCode::TOO_MANY_REQUESTS,
            "a zero metrics buffer budget must shed as 429, not 503"
        );

        let logs_response = export_logs(
            State(state.clone()),
            admitted_tenant(),
            no_permit(),
            no_pending_ack(),
            HeaderMap::new(),
            Bytes::from(minimal_log_request().encode_to_vec()),
        )
        .await;
        assert_eq!(
            logs_response.status(),
            StatusCode::TOO_MANY_REQUESTS,
            "a zero log buffer budget must shed as 429, not 503"
        );

        let traces_response = export_traces(
            State(state),
            admitted_tenant(),
            no_permit(),
            no_pending_ack(),
            HeaderMap::new(),
            Bytes::from(minimal_trace_request().encode_to_vec()),
        )
        .await;
        assert_eq!(
            traces_response.status(),
            StatusCode::TOO_MANY_REQUESTS,
            "a zero span buffer budget must shed as 429, not 503"
        );
    }

    /// Writes the marker for `key` at `hour`, then re-stamps it as marker
    /// version 2 with a checksum valid for the re-stamped body, the bytes a
    /// build that writes version 2 would leave.
    async fn plant_newer_marker(store: &MemoryStore, signal: Signal, key: &[u8], hour: u32) {
        use ravel_object_store::{GetRange, PutMode, PutOptions};

        let tenant = TenantId::new(TENANT);
        let receipt = ravel_ingest::IdempotencyReceipt {
            written_count: 1,
            commit_token: "v9:from-a-newer-build".to_string(),
        };
        ravel_ingest::write_marker(store, &tenant, signal, key, hour, &receipt)
            .await
            .expect("write marker");
        let marker = ravel_ingest::marker_key(&tenant, signal, key, hour);
        let mut body = store
            .get(&marker, GetRange::Full)
            .await
            .expect("read marker")
            .data
            .to_vec();
        // RIDM magic (4), u16 version (2), crc32c (4), payload; the checksum
        // covers magic, version and payload.
        body[4..6].copy_from_slice(&2u16.to_le_bytes());
        let crc = crc32c::crc32c_append(crc32c::crc32c(&body[..6]), &body[10..]);
        body[6..10].copy_from_slice(&crc.to_le_bytes());
        store
            .put(
                &marker,
                Bytes::from(body),
                PutOptions {
                    mode: PutMode::Overwrite,
                    checksum: None,
                },
            )
            .await
            .expect("re-stamp marker");
    }

    async fn all_keys(store: &MemoryStore) -> Vec<String> {
        let mut keys: Vec<String> = ravel_object_store::list_all(store, "")
            .await
            .expect("list")
            .into_iter()
            .map(|meta| meta.key)
            .collect();
        keys.sort();
        keys
    }

    /// ADR-4233 decision 4 (issue #4238): a keyed logs or traces export whose
    /// newest marker was written by a newer build gets the retryable 503 every
    /// other retryable write refusal gets, and writes nothing: the store
    /// listing after both requests is the listing before them, the two planted
    /// markers and no data object or commit record. The real `/metrics`
    /// scrape then shows one refusal per signal on
    /// `ravel_ingest_idempotency_newer_marker_refusals_total` and none on
    /// `ravel_ingest_idempotency_lookup_failures_total`.
    ///
    /// Non-vacuity: treating `NewerMarker` as a miss in the handlers' lookup
    /// arm writes the batch (200, new keys in the listing); mapping the
    /// refusal to a non-retryable write error answers 400; counting it in
    /// `marker_lookup_failure` moves the lookup-failure sample.
    #[tokio::test]
    async fn keyed_export_over_a_newer_marker_is_refused_503_and_writes_nothing() {
        use crate::logs_ingest::MARKER_NEWER_MESSAGE;
        use crate::logs_ingest::marker_lookup_test_support::LOOKUP_FAILURE_COUNTER;
        use crate::metrics::scrape_test_support::{sample_value, scrape_gateway};

        let _counter = LOOKUP_FAILURE_COUNTER.lock().await;
        let store = Arc::new(MemoryStore::new());
        let state = state_with_store(store.clone());
        let hour = request_ingest_hour_bucket(now_ns()).expect("valid clock");
        plant_newer_marker(&store, Signal::Logs, b"idem-4238-logs", hour).await;
        plant_newer_marker(&store, Signal::Spans, b"idem-4238-spans", hour).await;
        let before = all_keys(&store).await;
        assert_eq!(before.len(), 2, "only the two planted markers: {before:?}");

        let scrape = || {
            scrape_gateway(
                state.logs_ingest.router.clone(),
                state.traces_ingest.router.clone(),
            )
        };
        let series =
            |name: &str, signal: &str| format!("{name}{{mode=\"gateway\",signal=\"{signal}\"}}");
        const NEWER: &str = "ravel_ingest_idempotency_newer_marker_refusals_total";
        const FAILURES: &str = "ravel_ingest_idempotency_lookup_failures_total";
        let scraped_before = scrape().await;

        let keyed = |key: &'static str| {
            let mut headers = HeaderMap::new();
            headers.insert(IDEMPOTENCY_KEY_HEADER, HeaderValue::from_static(key));
            headers.insert(
                INGEST_MODE_HEADER,
                HeaderValue::from_static("strict-arrival"),
            );
            headers
        };
        let logs_response = export_logs(
            State(state.clone()),
            admitted_tenant(),
            no_permit(),
            no_pending_ack(),
            keyed("idem-4238-logs"),
            Bytes::from(minimal_log_request().encode_to_vec()),
        )
        .await;
        let traces_response = export_traces(
            State(state.clone()),
            admitted_tenant(),
            no_permit(),
            no_pending_ack(),
            keyed("idem-4238-spans"),
            Bytes::from(minimal_trace_request().encode_to_vec()),
        )
        .await;

        // Checked before the statuses, so a handler that writes the batch and
        // then answers 503 fails here on its own.
        assert_eq!(
            all_keys(&store).await,
            before,
            "a refused request must write no data object and no commit record"
        );
        for (signal, response) in [("logs", logs_response), ("traces", traces_response)] {
            assert_eq!(
                response.status(),
                StatusCode::SERVICE_UNAVAILABLE,
                "{signal}: a newer marker must refuse with the retryable 503"
            );
            let body = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("read body");
            let text = String::from_utf8(body.to_vec()).expect("utf8 body");
            assert!(text.contains(MARKER_NEWER_MESSAGE), "{signal}: {text}");
        }

        let scraped_after = scrape().await;
        for signal in ["logs", "spans"] {
            assert_eq!(
                sample_value(&scraped_after, &series(NEWER, signal))
                    - sample_value(&scraped_before, &series(NEWER, signal)),
                1,
                "{signal}: one newer-marker refusal on the rendered /metrics"
            );
            assert_eq!(
                sample_value(&scraped_after, &series(FAILURES, signal)),
                sample_value(&scraped_before, &series(FAILURES, signal)),
                "{signal}: a newer marker is not a lookup failure"
            );
        }
    }

    /// Sends `body` to the `signal` handler on `state` with `headers`, and
    /// returns the status and the response body text.
    async fn post_otlp(
        state: &Arc<GatewayState>,
        signal: Signal,
        headers: HeaderMap,
        body: Vec<u8>,
    ) -> (StatusCode, String) {
        let body = Bytes::from(body);
        let response = match signal {
            Signal::Metrics => {
                export_metrics(
                    State(state.clone()),
                    admitted_tenant(),
                    no_permit(),
                    no_pending_ack(),
                    headers,
                    body,
                )
                .await
            }
            Signal::Logs => {
                export_logs(
                    State(state.clone()),
                    admitted_tenant(),
                    no_permit(),
                    no_pending_ack(),
                    headers,
                    body,
                )
                .await
            }
            Signal::Spans => {
                export_traces(
                    State(state.clone()),
                    admitted_tenant(),
                    no_permit(),
                    no_pending_ack(),
                    headers,
                    body,
                )
                .await
            }
            other => panic!("no OTLP/HTTP handler for {other:?}"),
        };
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body");
        (status, String::from_utf8(body.to_vec()).expect("utf8 body"))
    }

    /// A router clock pinned at one reading: the flush hour, object ids and
    /// route-view freshness then do not move between two arms of a test.
    struct PinnedClock(i64);

    impl ravel_ingest::Clock for PinnedClock {
        fn now_ns(&self) -> i64 {
            self.0
        }
    }

    /// One arm of a direct-decode comparison: a gateway over a fresh
    /// `MemoryStore` whose four-shard log router is seeded and on a pinned
    /// clock, buffers until `flush_all`, and charges `budget`. Two arms fed
    /// the same requests in the same order store the same bytes under the
    /// same keys unless the two write paths differ. The in-flight ceiling is
    /// one request, so a test can tell when a request has released its slot.
    struct DirectArm {
        state: Arc<GatewayState>,
        store: Arc<dyn ObjectStoreBackend>,
        router: Arc<LogIngestRouter>,
        budget: Arc<IngestByteBudget>,
        normalize: Arc<NormalizeRejectMetrics>,
    }

    fn direct_arm(switch: crate::logs_direct::DirectDecode, limits: AdmissionLimits) -> DirectArm {
        let pending_ack = Arc::new(PendingAckBudget::new(0));
        direct_arm_over(
            switch,
            limits,
            Arc::new(MemoryStore::new()),
            pending_ack.clone(),
            pending_ack,
        )
    }

    /// [`direct_arm`] over `store`, whose admission layer takes a strict
    /// request's pending-ack permit from `head_pending_ack` and whose log
    /// router takes any permit of its own from `router_pending_ack`. The
    /// server builds both from one budget; two separate ones show which of
    /// the two took a permit.
    fn direct_arm_over(
        switch: crate::logs_direct::DirectDecode,
        limits: AdmissionLimits,
        store: Arc<dyn ObjectStoreBackend>,
        head_pending_ack: Arc<PendingAckBudget>,
        router_pending_ack: Arc<PendingAckBudget>,
    ) -> DirectArm {
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Bounded(64 * 1024 * 1024));
        let hour = std::time::Duration::from_secs(3600);
        let router = Arc::new(
            LogIngestRouter::with_rng(
                IngestConfig {
                    shard_count: 4,
                    target_bytes: 64 * 1024 * 1024,
                    max_flush_delay: hour,
                    max_flush_delay_idle: hour,
                    flush_tick: hour,
                    ..IngestConfig::default()
                },
                store.clone(),
                Arc::new(PinnedClock(1_700_000_000_000_000_000)),
                Arc::new(ravel_ingest::IndexedFieldsOverlay::new(Arc::new(
                    ravel_ingest::NoIndexedFields,
                ))),
                Arc::new(ravel_commit::rng::SeededRng::new(0x5223)),
                router_pending_ack,
            )
            .with_budget(budget.clone()),
        );
        let normalize = Arc::new(NormalizeRejectMetrics::with_logs_direct_decode(switch));
        let mut state = Arc::into_inner(state_with_log_router(
            store.clone(),
            limits,
            budget.clone(),
            head_pending_ack,
            router.clone(),
            normalize.clone(),
        ))
        .expect("the only reference");
        state.ingest_concurrency =
            IngestConcurrencyController::shared(IngestConcurrencyLimit::Bounded(1));
        let state = Arc::new(state);
        DirectArm {
            state,
            store,
            router,
            budget,
            normalize,
        }
    }

    fn kv(
        key: &str,
        value: opentelemetry_proto::tonic::common::v1::any_value::Value,
    ) -> opentelemetry_proto::tonic::common::v1::KeyValue {
        use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue};
        KeyValue {
            key: key.to_string(),
            value: Some(AnyValue { value: Some(value) }),
            ..Default::default()
        }
    }

    fn string_kv(key: &str, value: String) -> opentelemetry_proto::tonic::common::v1::KeyValue {
        kv(
            key,
            opentelemetry_proto::tonic::common::v1::any_value::Value::StringValue(value),
        )
    }

    /// A log export of `streams` streams (`service.name` `svc-{first}`
    /// onwards), `per_stream` records each, every record carrying both
    /// timestamps and string, int, bool and double attributes: a request the
    /// direct walk takes. `structured` gives the first record an array
    /// attribute value, which the walk does not take.
    fn direct_log_request(
        tag: &str,
        first: usize,
        streams: usize,
        per_stream: usize,
        ts_ns: u64,
        structured: bool,
    ) -> ExportLogsServiceRequest {
        use opentelemetry_proto::tonic::common::v1::{
            AnyValue, ArrayValue, InstrumentationScope, any_value,
        };
        use opentelemetry_proto::tonic::resource::v1::Resource;
        let resource_logs = (first..first + streams)
            .map(|stream| {
                let log_records = (0..per_stream)
                    .map(|i| {
                        let mut attributes = vec![
                            string_kv(
                                "http.route",
                                format!("/api/v1/tenants/{stream}/objects/{i}/children"),
                            ),
                            kv(
                                "http.status_code",
                                any_value::Value::IntValue(200 + i as i64),
                            ),
                            kv("cache.hit", any_value::Value::BoolValue(i % 2 == 0)),
                            kv(
                                "latency.seconds",
                                any_value::Value::DoubleValue(0.25 * i as f64),
                            ),
                        ];
                        if structured && stream == first && i == 0 {
                            attributes.push(kv(
                                "tags",
                                any_value::Value::ArrayValue(ArrayValue {
                                    values: vec![AnyValue {
                                        value: Some(any_value::Value::StringValue("a".to_string())),
                                    }],
                                }),
                            ));
                        }
                        let offset = (stream * per_stream + i) as u64;
                        LogRecord {
                            time_unix_nano: ts_ns + offset,
                            observed_time_unix_nano: ts_ns + offset + 1,
                            severity_number: 9,
                            severity_text: "INFO".to_string(),
                            body: Some(AnyValue {
                                value: Some(any_value::Value::StringValue(format!(
                                    "{tag}: request {i} on stream {stream} finished after a \
                                     long and fully uneventful wait for its upstream"
                                ))),
                            }),
                            attributes,
                            trace_id: vec![stream as u8 + 1; 16],
                            span_id: vec![i as u8 + 1; 8],
                            ..Default::default()
                        }
                    })
                    .collect();
                ResourceLogs {
                    resource: Some(Resource {
                        attributes: vec![
                            string_kv("service.name", format!("svc-{stream}")),
                            string_kv(
                                "deployment.environment",
                                "production-eu-west-with-a-long-name".to_string(),
                            ),
                        ],
                        ..Default::default()
                    }),
                    scope_logs: vec![ScopeLogs {
                        scope: Some(InstrumentationScope {
                            name: "direct-decode-test".to_string(),
                            version: "1.0.0".to_string(),
                            ..Default::default()
                        }),
                        log_records,
                        ..Default::default()
                    }],
                    ..Default::default()
                }
            })
            .collect();
        ExportLogsServiceRequest { resource_logs }
    }

    /// What a client sees of one logs response.
    #[derive(Debug, PartialEq, Eq)]
    struct LogsAnswer {
        status: StatusCode,
        commit_token: Option<String>,
        body: Vec<u8>,
    }

    /// Posts `body` to `POST /v1/logs` through [`router`], so the admission
    /// middleware takes the in-flight permit and, for a strict request, the
    /// pending-ack permit at the head, as on a live listener. A
    /// `strict-aged` request is acknowledged by a flush the test runs once
    /// the request waits for its ack (see [`flush_when_awaiting_ack`]), since
    /// the arm's router never flushes on age.
    async fn post_logs(arm: &DirectArm, headers: HeaderMap, body: Vec<u8>) -> LogsAnswer {
        use tower::ServiceExt;
        let aged = headers
            .get(INGEST_MODE_HEADER)
            .is_some_and(|mode| mode == "strict-aged");
        let mut request = axum::http::Request::builder()
            .method(axum::http::Method::POST)
            .uri("/v1/logs")
            .body(axum::body::Body::from(body))
            .expect("request builds");
        *request.headers_mut() = headers;
        let task = tokio::spawn(router(arm.state.clone()).oneshot(request));
        if aged {
            flush_when_awaiting_ack(arm, &task).await;
        }
        let response = task
            .await
            .expect("the request task")
            .expect("infallible router");
        let status = response.status();
        let commit_token = response
            .headers()
            .get(COMMIT_TOKEN_HEADER)
            .map(|value| value.to_str().expect("ascii token").to_string());
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body")
            .to_vec();
        LogsAnswer {
            status,
            commit_token,
            body,
        }
    }

    /// Flushes `arm`'s log router once the strict request `task` runs waits
    /// for its ack: its pending-ack permit is held (the middleware takes it
    /// before the handler runs and the write holds it through the ack) while
    /// its in-flight slot is free (the handler releases it once the write is
    /// enqueued). The `FlushNow` each shard then receives is behind the
    /// request's write in that shard's mailbox. A request answered without an
    /// ack wait (a 400) ends the wait with no flush.
    async fn flush_when_awaiting_ack<T>(arm: &DirectArm, task: &tokio::task::JoinHandle<T>) {
        let pending_ack = arm.state.ingest.router.pending_ack_budget().clone();
        for _ in 0..1_000_000 {
            if task.is_finished() {
                return;
            }
            if pending_ack.held() == 1
                && let Ok(slot) = arm.state.ingest_concurrency.try_admit()
            {
                drop(slot);
                arm.router.flush_all().await;
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("the strict request never reached its ack wait");
    }

    fn logs_headers(mode: &'static str, gzip: bool) -> HeaderMap {
        let mut headers = if gzip {
            gzip_headers()
        } else {
            HeaderMap::new()
        };
        headers.insert(INGEST_MODE_HEADER, HeaderValue::from_static(mode));
        headers
    }

    async fn stored_objects(store: &dyn ObjectStoreBackend) -> Vec<(String, Vec<u8>)> {
        let mut metas = ravel_object_store::list_all(store, "")
            .await
            .expect("list every object");
        metas.sort_by(|a, b| a.key.cmp(&b.key));
        let mut out = Vec::with_capacity(metas.len());
        for meta in metas {
            let bytes = store
                .get(&meta.key, ravel_object_store::GetRange::Full)
                .await
                .expect("get object")
                .data;
            out.push((meta.key, bytes.to_vec()));
        }
        out
    }

    /// The fixed tenant's logs admission usage, as comparable figures:
    /// requests and bytes admitted, streams admitted and turned away by the
    /// active-stream cap, and active streams.
    fn logs_admission(state: &GatewayState) -> Option<(u64, u64, u64, u64, u64)> {
        let want = TenantId::new(TENANT).hash();
        state
            .admission
            .usage_snapshot()
            .into_iter()
            .find(|row| row.tenant_hash == want && row.signal == Signal::Logs)
            .map(|row| {
                (
                    row.requests_admitted_total,
                    row.bytes_admitted_total,
                    row.series_admitted_total,
                    row.series_rejected_cap_total,
                    row.active_series,
                )
            })
    }

    /// Everything one arm leaves behind once flushed, for comparing arms.
    #[derive(Debug)]
    struct ArmResult {
        answers: Vec<(String, LogsAnswer)>,
        objects: Vec<(String, Vec<u8>)>,
        in_flight_bytes: u64,
        peak_bytes: u64,
        shed_total: u64,
        admission: Option<(u64, u64, u64, u64, u64)>,
    }

    /// Asserts the switch-on arm left what the switch-off arm did, one figure
    /// per assertion so a failure names the figure that moved.
    fn assert_arms_agree(on: &ArmResult, off: &ArmResult) {
        assert_eq!(
            on.answers, off.answers,
            "status, token and body per request"
        );
        let keys = |result: &ArmResult| -> Vec<String> {
            result.objects.iter().map(|(key, _)| key.clone()).collect()
        };
        assert_eq!(keys(on), keys(off), "object keys");
        for ((key, on_bytes), (_, off_bytes)) in on.objects.iter().zip(&off.objects) {
            assert!(on_bytes == off_bytes, "bytes of {key}");
        }
        assert_eq!(on.in_flight_bytes, off.in_flight_bytes, "in_flight_bytes");
        // Both paths take the same label-projection charge for a request
        // (`charge_projected_labels`, over the same projected figure) and
        // release it before the router charges the buffered records. The
        // buffered charge is lower on the direct path, whose columnar pieces
        // are charged the bytes their buffers hold, than on the row path,
        // which charges a struct header per attribute (ADR-5200 decision 1).
        // So the direct arm's peak is at most the row arm's, and equal
        // whenever a projection charge rather than the buffered records sets
        // the peak: the one-request tests peak at their request's projected
        // label bytes on both arms, whether or not it went direct.
        assert!(
            on.peak_bytes <= off.peak_bytes,
            "peak_bytes: direct {} against row {}",
            on.peak_bytes,
            off.peak_bytes
        );
        assert_eq!(on.shed_total, off.shed_total, "shed_total");
        assert_eq!(on.admission, off.admission, "logs admission usage");
    }

    async fn finish_arm(arm: &DirectArm, answers: Vec<(String, LogsAnswer)>) -> ArmResult {
        arm.router.flush_all().await;
        ArmResult {
            answers,
            objects: stored_objects(arm.store.as_ref()).await,
            in_flight_bytes: arm.budget.in_flight_bytes(),
            peak_bytes: arm.budget.peak_bytes(),
            shed_total: arm.budget.shed_total(),
            admission: logs_admission(&arm.state),
        }
    }

    /// Streams admitted before the cap request of
    /// [`logs_direct_decode_on_and_off_agree_end_to_end`]: eight clean
    /// streams and the structured request's one, plus two of the cap
    /// request's four.
    const DIRECT_STREAM_CAP: u64 = 11;

    /// The write modes [`run_direct_sequence`] sends: `x-ravel-ingest-mode`
    /// values for `WriteMode::Buffered`, `StrictArrival` and `Strict`.
    const DIRECT_MODES: [&str; 3] = ["buffered", "strict-arrival", "strict-aged"];

    /// Sends the end-to-end sequence to `arm`: per write mode, a clean
    /// identity request, a clean gzip request, a request the walk bails on
    /// (an array attribute value), and a malformed body as identity and as
    /// gzip; then, per mode, a request four new streams into which the
    /// active-stream cap admits two.
    async fn run_direct_sequence(arm: &DirectArm, ts_ns: u64) -> ArmResult {
        let mut answers = Vec::new();
        for mode in DIRECT_MODES {
            let identity = direct_log_request(mode, 0, 4, 3, ts_ns, false).encode_to_vec();
            let gzipped = direct_log_request(mode, 4, 4, 3, ts_ns, false).encode_to_vec();
            let structured = direct_log_request(mode, 8, 1, 3, ts_ns, true).encode_to_vec();
            let malformed = identity[..identity.len() - 3].to_vec();
            for (name, headers, body) in [
                ("identity", logs_headers(mode, false), identity),
                ("gzip", logs_headers(mode, true), gzip(&gzipped)),
                ("structured", logs_headers(mode, false), structured),
                ("malformed", logs_headers(mode, false), malformed.clone()),
                ("malformed gzip", logs_headers(mode, true), gzip(&malformed)),
            ] {
                let answer = post_logs(arm, headers, body).await;
                answers.push((format!("{mode} {name}"), answer));
            }
        }
        for mode in DIRECT_MODES {
            let capped = direct_log_request(mode, 9, 4, 3, ts_ns, false).encode_to_vec();
            let answer = post_logs(arm, logs_headers(mode, true), gzip(&capped)).await;
            answers.push((format!("{mode} capped"), answer));
        }
        finish_arm(arm, answers).await
    }

    /// The record timestamp both arms of a test share: now, to the second,
    /// so the walk and normalization admit it against the handler's clock.
    fn direct_ts_ns() -> u64 {
        let now = now_ns() as u64;
        now - now % 1_000_000_000
    }

    /// ADR-5213 (issue #5223): `--logs-direct-decode` on and off answer the
    /// same requests the same way and store the same objects. One arm runs
    /// with the switch off, one with it on, each against a fresh store and a
    /// router seeded and pinned alike, fed the same sequence through
    /// [`router`] and its admission middleware: per write mode (buffered,
    /// strict-arrival and strict-aged) a clean identity request, a clean gzip
    /// request, a request the walk bails on, and a malformed body as identity
    /// and as gzip, then a request the active-stream cap admits in part.
    /// Asserted equal across the arms: every status, commit-token header and
    /// response body; every object key and its bytes after `flush_all`; the
    /// byte budget's `in_flight_bytes` and `shed_total`; and the tenant's logs
    /// admission usage. The budget's `peak_bytes` on the direct arm is at
    /// most the row arm's, since columnar pieces are charged the bytes they
    /// hold (ADR-5200 decision 1). The direct-path request counter is
    /// non-zero only with the switch on, and the on arm counts each bail
    /// under its reason: the array values under `structured_value`, the
    /// malformed bodies under `truncated`, and nothing under any other.
    #[tokio::test]
    async fn logs_direct_decode_on_and_off_agree_end_to_end() {
        use crate::logs_direct::{DirectDecode, FallbackReason};
        use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceResponse;
        use ravel_otlp::logs_direct::BailReason;
        let ts_ns = direct_ts_ns();
        let limits = AdmissionLimits {
            max_active_streams: ravel_ingest::CountLimit::Bounded(DIRECT_STREAM_CAP),
            ..AdmissionLimits::default()
        };
        let off = direct_arm(DirectDecode::Off, limits);
        let on = direct_arm(DirectDecode::On, limits);
        let off_result = run_direct_sequence(&off, ts_ns).await;
        let on_result = run_direct_sequence(&on, ts_ns).await;

        let statuses: Vec<(&str, StatusCode)> = off_result
            .answers
            .iter()
            .map(|(name, answer)| (name.as_str(), answer.status))
            .collect();
        for (name, status) in &statuses {
            let want = if name.contains("malformed") {
                StatusCode::BAD_REQUEST
            } else {
                StatusCode::OK
            };
            assert_eq!(*status, want, "{name}");
        }
        for (name, answer) in &off_result.answers {
            if name.contains("capped") {
                let response = ExportLogsServiceResponse::decode(answer.body.as_slice())
                    .expect("a response message");
                let partial = response.partial_success.expect("a partial success");
                assert_eq!(
                    partial.rejected_log_records, 6,
                    "{name}: two streams of three"
                );
            }
            if name.starts_with("strict") && !name.contains("malformed") {
                assert!(
                    answer.commit_token.is_some(),
                    "{name}: a strict write's token"
                );
            }
        }
        assert!(!off_result.objects.is_empty());
        assert_eq!(off_result.in_flight_bytes, 0);
        assert!(off_result.peak_bytes > 0);
        assert_arms_agree(&on_result, &off_result);

        let off_direct = off.normalize.logs_direct();
        let on_direct = on.normalize.logs_direct();
        assert_eq!(off_direct.direct_requests(), 0);
        let fallbacks = |direct: &crate::logs_direct::LogsDirectDecode| -> Vec<(&str, u64)> {
            FallbackReason::all()
                .map(|reason| (reason.as_str(), direct.fallbacks(reason)))
                .filter(|(_, count)| *count > 0)
                .collect()
        };
        assert_eq!(fallbacks(off_direct), Vec::new());
        // Two clean requests and one capped one per mode went as pieces.
        assert_eq!(on_direct.direct_requests(), 9);
        assert_eq!(
            fallbacks(on_direct),
            vec![
                (FallbackReason::Bail(BailReason::Truncated).as_str(), 6),
                (
                    FallbackReason::Bail(BailReason::StructuredValue).as_str(),
                    3
                ),
            ],
            "per mode, two malformed bodies and one structured request fell back"
        );
    }

    /// Writes a (tenant, logs) provisioning record pinning `shard_count`.
    async fn seed_logs_provisioning(store: &dyn ObjectStoreBackend, shard_count: u32) {
        use ravel_proto::sys::v1 as sysproto;
        let tenant = TenantId::new(TENANT).hash();
        let record = sysproto::ProvisioningRecord {
            format_version: 1,
            tenant_hash: tenant.0.to_vec(),
            signal: sysproto::Signal::Logs as i32,
            shard_count,
            created_unix_ns: 1,
            generations: Vec::new(),
            format_floors: Vec::new(),
            compat_epoch: 0,
            compat_fenced_unix_ns: 0,
        };
        store
            .put(
                &ravel_catalog::provisioning_key(&tenant, Signal::Logs),
                record.encode_to_vec().into(),
                ravel_object_store::PutOptions::default(),
            )
            .await
            .expect("seed the provisioning record");
    }

    /// ADR-5213 decision 4 through `POST /v1/logs`: a gzip request walked into
    /// pieces for the router's default four shards, for a tenant whose
    /// provisioning record gives two, is handed back at submit and written on
    /// the row path from the body inflated again, with the stream admission
    /// already decided. It answers, stores and charges as the switch-off arm
    /// does, its admission usage counts each stream once, the fallback is
    /// counted under `shard_count_mismatch`, and no request counts as direct.
    ///
    /// The fixture is one where holding the inflate charge into the
    /// projection charge would raise the peak above the switch-off arm's:
    /// the inflated body plus the projected label bytes exceed that peak.
    #[tokio::test]
    async fn a_shard_count_moved_before_submit_falls_back_to_the_same_objects() {
        use crate::logs_direct::{DirectDecode, FallbackReason};
        let ts_ns = direct_ts_ns();
        let request = direct_log_request("mismatch", 100, 12, 2, ts_ns, false);
        let wire = request.encode_to_vec();
        let mut results = Vec::new();
        for switch in [DirectDecode::Off, DirectDecode::On] {
            let arm = direct_arm(switch, AdmissionLimits::default());
            seed_logs_provisioning(arm.store.as_ref(), 2).await;
            assert_eq!(
                arm.router.peek_shard_count(TenantId::new(TENANT).hash()),
                None,
                "no route view is cached before the first write"
            );
            let answer = post_logs(&arm, logs_headers("strict-arrival", true), gzip(&wire)).await;
            assert_eq!(answer.status, StatusCode::OK, "{switch:?}");
            let result = finish_arm(&arm, vec![("mismatch".to_string(), answer)]).await;
            assert_eq!(
                arm.router.peek_shard_count(TenantId::new(TENANT).hash()),
                Some(2),
                "{switch:?}: the write routed on the record's two shards"
            );
            results.push((arm, result));
        }
        let (off, off_result) = &results[0];
        let (on, on_result) = &results[1];
        let shards: std::collections::HashSet<u32> = ravel_otlp::normalize_logs(
            request.clone(),
            &LogIngestLimits::default(),
            &ravel_ipcrypt::rules::TenantRules::none(),
            ts_ns as i64,
        )
        .records
        .iter()
        .map(|record| ravel_types::shard_for_log(&record.stream_id, 2))
        .collect();
        assert_eq!(shards.len(), 2, "the request's streams span both shards");
        assert_eq!(
            off_result
                .objects
                .iter()
                .filter(|(key, _)| key.ends_with(".rseg"))
                .count(),
            2,
            "one data object per shard: {:?}",
            off_result
                .objects
                .iter()
                .map(|(key, _)| key)
                .collect::<Vec<_>>()
        );
        assert_arms_agree(on_result, off_result);
        assert_eq!(
            off_result.admission.map(|usage| usage.2),
            Some(24),
            "each of the 24 records' streams is admitted once"
        );
        let projected = ravel_otlp::project_log_resolved_label_bytes(
            &request,
            &LogIngestLimits::default(),
            &ravel_ipcrypt::rules::TenantRules::none(),
        )
        .get() as u64;
        assert!(
            wire.len() as u64 + projected > off_result.peak_bytes,
            "inflated {} + projected {projected} must exceed the peak {}",
            wire.len(),
            off_result.peak_bytes
        );
        let on_direct = on.normalize.logs_direct();
        assert_eq!(on_direct.fallbacks(FallbackReason::ShardCountMismatch), 1);
        assert_eq!(on_direct.direct_requests(), 0);
        assert_eq!(off.normalize.logs_direct().direct_requests(), 0);
    }

    /// A request body's buffer that records when it is freed: the owner of
    /// the `Bytes` a test hands the handler.
    struct WireProbe {
        bytes: Vec<u8>,
        freed: Arc<std::sync::atomic::AtomicBool>,
    }

    impl AsRef<[u8]> for WireProbe {
        fn as_ref(&self) -> &[u8] {
            &self.bytes
        }
    }

    impl Drop for WireProbe {
        fn drop(&mut self) {
            self.freed.store(true, std::sync::atomic::Ordering::SeqCst);
        }
    }

    /// Issue #5223: a request waiting for its strict ack holds no request
    /// body. Term 2 of docs/ingest.md's memory bound counts the bodies held at
    /// once against `--max-inflight-ingest-requests`, and the handler gives up
    /// its in-flight permit before it waits for the ack, so a body still held
    /// past that point is bounded by nothing. For an identity and a gzip
    /// strict-arrival request, with the switch off and on, the first data
    /// object PUT is held; once the handler has released its in-flight permit
    /// (it then waits for the ack the held PUT blocks), the body's buffer is
    /// already freed. Each request then answers 200, and with the switch on
    /// it went as pieces.
    #[tokio::test]
    async fn a_request_body_is_freed_before_the_strict_ack_wait() {
        use crate::logs_direct::DirectDecode;
        use ravel_object_store::fault::Occurrence;
        use std::sync::atomic::{AtomicBool, Ordering};
        let ts_ns = direct_ts_ns();
        let encoded = direct_log_request("probe", 0, 4, 3, ts_ns, false).encode_to_vec();
        for gzipped in [false, true] {
            for switch in [DirectDecode::Off, DirectDecode::On] {
                let case = format!("{switch:?}, gzip {gzipped}");
                let store = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
                let gate = store.hold(Op::Put, Some(".rseg".to_string()), Occurrence::Nth(1));
                let pending_ack = Arc::new(PendingAckBudget::new(0));
                let arm = direct_arm_over(
                    switch,
                    AdmissionLimits::default(),
                    store,
                    pending_ack.clone(),
                    pending_ack,
                );
                let freed = Arc::new(AtomicBool::new(false));
                let bytes = if gzipped {
                    gzip(&encoded)
                } else {
                    encoded.clone()
                };
                let body = Bytes::from_owner(WireProbe {
                    bytes,
                    freed: freed.clone(),
                });
                let permit = IngestPermitHandle::new(
                    arm.state
                        .ingest_concurrency
                        .try_admit()
                        .expect("a free in-flight slot"),
                );
                let mut task = tokio::spawn(export_logs(
                    State(arm.state.clone()),
                    admitted_tenant(),
                    Extension(IngestPermitHeld(permit.clone())),
                    no_pending_ack(),
                    logs_headers("strict-arrival", gzipped),
                    body,
                ));
                tokio::select! {
                    () = gate.wait_until_held(1) => {}
                    answered = &mut task => panic!(
                        "{case}: answered before its data PUT: {:?}",
                        answered.map(|response| response.status())
                    ),
                }
                for _ in 0..1_000_000 {
                    if !permit.is_held() {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
                assert!(
                    !permit.is_held(),
                    "{case}: the handler released its in-flight permit"
                );
                let freed_in_ack_wait = freed.load(Ordering::SeqCst);
                for id in gate.held() {
                    gate.release(id);
                }
                let response = task.await.expect("the request task");
                assert_eq!(response.status(), StatusCode::OK, "{case}");
                assert!(
                    freed_in_ack_wait,
                    "{case}: the body outlived the in-flight permit into the ack wait"
                );
                assert_eq!(
                    arm.normalize.logs_direct().direct_requests(),
                    u64::from(switch == DirectDecode::On),
                    "{case}"
                );
            }
        }
    }

    /// The direct-path and fallback counters a case leaves on an arm:
    /// requests written as pieces, then `shard_count_mismatch` fallbacks.
    fn direct_counts(arm: &DirectArm) -> (u64, u64) {
        let direct = arm.normalize.logs_direct();
        (
            direct.direct_requests(),
            direct.fallbacks(crate::logs_direct::FallbackReason::ShardCountMismatch),
        )
    }

    /// What [`direct_counts`] reads after one request of `case` (`direct`, or
    /// `mismatch` for a tenant whose shard count moved), and its replay.
    fn want_direct_counts(switch: crate::logs_direct::DirectDecode, case: &str) -> (u64, u64) {
        match (switch, case) {
            (crate::logs_direct::DirectDecode::Off, _) => (0, 0),
            (_, "direct") => (1, 0),
            _ => (0, 1),
        }
    }

    /// ADR-2793 decision 4 on the direct path (issue #5223): the pending-ack
    /// permit the admission middleware takes at a strict request's head is
    /// the one its write holds, on the direct path and through a
    /// shard-count-mismatch fallback alike. The middleware takes it from a
    /// budget of one; the log router is given a separate budget of one whose
    /// permit the test holds, so a permit the router took of its own would be
    /// refused with a 429 and counted on that budget. Per case, with the
    /// switch off and on: 200 with a commit token, the head budget at 0 held
    /// and 0 shed, the router's budget still at the test's 1 held and 0 shed
    /// (and 0 once the test lets it go), and the two arms answer, store and
    /// charge alike.
    #[tokio::test]
    async fn a_strict_requests_pending_ack_permit_is_taken_once() {
        use crate::logs_direct::DirectDecode;
        let ts_ns = direct_ts_ns();
        let wire = direct_log_request("permit", 0, 6, 2, ts_ns, false).encode_to_vec();
        for (case, seeded_shards) in [("direct", None), ("mismatch", Some(2))] {
            let mut results = Vec::new();
            for switch in [DirectDecode::Off, DirectDecode::On] {
                let label = format!("{case}, {switch:?}");
                let head = Arc::new(PendingAckBudget::new(1));
                let router_own = Arc::new(PendingAckBudget::new(1));
                let held_by_test = router_own
                    .try_acquire()
                    .expect("the router budget's one permit");
                let arm = direct_arm_over(
                    switch,
                    AdmissionLimits::default(),
                    Arc::new(MemoryStore::new()),
                    head.clone(),
                    router_own.clone(),
                );
                if let Some(shards) = seeded_shards {
                    seed_logs_provisioning(arm.store.as_ref(), shards).await;
                }
                let answer =
                    post_logs(&arm, logs_headers("strict-arrival", true), gzip(&wire)).await;
                assert_eq!(
                    answer.status,
                    StatusCode::OK,
                    "{label}: {}",
                    String::from_utf8_lossy(&answer.body)
                );
                assert!(answer.commit_token.is_some(), "{label}");
                assert_eq!(
                    (head.held(), head.shed_total()),
                    (0, 0),
                    "{label}: the head permit"
                );
                assert_eq!(
                    (router_own.held(), router_own.shed_total()),
                    (1, 0),
                    "{label}: the router took no permit of its own"
                );
                drop(held_by_test);
                assert_eq!(router_own.held(), 0, "{label}");
                assert_eq!(
                    direct_counts(&arm),
                    want_direct_counts(switch, case),
                    "{label}"
                );
                results.push(finish_arm(&arm, vec![(case.to_string(), answer)]).await);
            }
            assert_arms_agree(&results[1], &results[0]);
        }
    }

    /// A keyed strict request on the direct path and through a
    /// shard-count-mismatch fallback, then the same request under the same
    /// key again (ADR-0051 section 5): with the switch off and on, the replay
    /// answers exactly as the first request did (status, commit-token header
    /// and body) and writes nothing, the listing after it being the one
    /// before it, which holds the request's one marker. The two arms answer,
    /// store and charge alike, and the replay counts as neither a direct
    /// request nor a fallback.
    #[tokio::test]
    async fn a_keyed_request_replays_alike_on_the_direct_path_and_its_fallback() {
        use crate::logs_direct::DirectDecode;
        let ts_ns = direct_ts_ns();
        let wire = direct_log_request("keyed", 0, 6, 2, ts_ns, false).encode_to_vec();
        for (case, seeded_shards) in [("direct", None), ("mismatch", Some(2))] {
            let mut results = Vec::new();
            for switch in [DirectDecode::Off, DirectDecode::On] {
                let label = format!("{case}, {switch:?}");
                let arm = direct_arm(switch, AdmissionLimits::default());
                if let Some(shards) = seeded_shards {
                    seed_logs_provisioning(arm.store.as_ref(), shards).await;
                }
                let mut headers = logs_headers("strict-arrival", true);
                headers.insert(
                    IDEMPOTENCY_KEY_HEADER,
                    HeaderValue::from_static("idem-5223"),
                );
                let first = post_logs(&arm, headers.clone(), gzip(&wire)).await;
                assert_eq!(first.status, StatusCode::OK, "{label}");
                assert!(first.commit_token.is_some(), "{label}");
                let written = stored_objects(arm.store.as_ref()).await;
                assert_eq!(
                    written
                        .iter()
                        .filter(|(key, _)| key.contains("/idem/"))
                        .count(),
                    1,
                    "{label}: the request's marker"
                );
                let replay = post_logs(&arm, headers, gzip(&wire)).await;
                assert_eq!(replay, first, "{label}: the replay answers as the first");
                assert_eq!(
                    stored_objects(arm.store.as_ref()).await,
                    written,
                    "{label}: the replay writes nothing"
                );
                assert_eq!(
                    direct_counts(&arm),
                    want_direct_counts(switch, case),
                    "{label}"
                );
                results.push(
                    finish_arm(
                        &arm,
                        vec![("first".to_string(), first), ("replay".to_string(), replay)],
                    )
                    .await,
                );
            }
            assert_arms_agree(&results[1], &results[0]);
        }
    }

    /// The direct-decode counters on the real `/metrics` scrape: with the
    /// switch on, one clean request, two requests the walk bails on with an
    /// array attribute value, and one gzip request handed back for a moved
    /// shard count render `ravel_ingest_logs_direct_decode_requests_total`
    /// 1, `ravel_ingest_logs_direct_decode_fallbacks_total` 2 under
    /// `structured_value` and 1 under `shard_count_mismatch`, and 0 under
    /// every other reason, each reason rendered exactly once.
    #[tokio::test]
    async fn direct_decode_fallbacks_render_per_reason_on_metrics() {
        use crate::logs_direct::{DirectDecode, FallbackReason};
        use crate::metrics::scrape_test_support::{sample_value, scrape_gateway_with};
        let arm = direct_arm(DirectDecode::On, AdmissionLimits::default());
        seed_logs_provisioning(arm.store.as_ref(), 2).await;
        let ts_ns = direct_ts_ns();
        let moved = direct_log_request("moved", 0, 4, 2, ts_ns, false).encode_to_vec();
        let clean = direct_log_request("clean", 4, 4, 2, ts_ns, false).encode_to_vec();
        let structured = direct_log_request("structured", 8, 1, 2, ts_ns, true).encode_to_vec();
        for (headers, body) in [
            (logs_headers("buffered", true), gzip(&moved)),
            (logs_headers("buffered", false), clean),
            (logs_headers("buffered", false), structured.clone()),
            (logs_headers("buffered", true), gzip(&structured)),
        ] {
            let answer = post_logs(&arm, headers, body).await;
            assert_eq!(answer.status, StatusCode::OK);
        }
        let scraped = scrape_gateway_with(
            arm.router.clone(),
            arm.state.traces_ingest.router.clone(),
            arm.normalize.clone(),
        )
        .await;
        assert_eq!(
            sample_value(
                &scraped,
                "ravel_ingest_logs_direct_decode_requests_total{mode=\"gateway\"}"
            ),
            1
        );
        for reason in FallbackReason::all() {
            let want = match reason.as_str() {
                "structured_value" => 2,
                "shard_count_mismatch" => 1,
                _ => 0,
            };
            assert_eq!(
                sample_value(
                    &scraped,
                    &format!(
                        "ravel_ingest_logs_direct_decode_fallbacks_total{{mode=\"gateway\",reason=\"{}\"}}",
                        reason.as_str()
                    )
                ),
                want,
                "{}",
                reason.as_str()
            );
        }
    }

    /// The logs pipeline as the server builds it at default flags:
    /// `IngestConfig::default()` (`target_bytes` is not a flag), the
    /// `--max-ingest-buffer-bytes` default ceiling and `--logs-direct-decode`
    /// at its default, on. The shard clock is pinned, so no buffer ages.
    fn default_flags_arm() -> DirectArm {
        flags_arm_with_ceiling(512 * 1024 * 1024)
    }

    /// [`default_flags_arm`] with `--max-ingest-buffer-bytes` at `ceiling`.
    fn flags_arm_with_ceiling(ceiling: u64) -> DirectArm {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let pending_ack = Arc::new(PendingAckBudget::new(0));
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Bounded(ceiling));
        let router = Arc::new(
            LogIngestRouter::with_rng(
                IngestConfig::default(),
                store.clone(),
                Arc::new(PinnedClock(1_700_000_000_000_000_000)),
                Arc::new(ravel_ingest::IndexedFieldsOverlay::new(Arc::new(
                    ravel_ingest::NoIndexedFields,
                ))),
                Arc::new(ravel_commit::rng::SeededRng::new(0x5348)),
                pending_ack.clone(),
            )
            .with_budget(budget.clone()),
        );
        let normalize = Arc::new(NormalizeRejectMetrics::with_logs_direct_decode(
            crate::logs_direct::DirectDecode::default(),
        ));
        let state = state_with_log_router(
            store.clone(),
            AdmissionLimits::default(),
            budget.clone(),
            pending_ack,
            router.clone(),
            normalize.clone(),
        );
        DirectArm {
            state,
            store,
            router,
            budget,
            normalize,
        }
    }

    /// `rows` records of one stream, rows `first..first + rows`, each of the
    /// same estimated object size: a 256-character hex body drawn from the
    /// row index and two fixed-width attributes.
    fn sized_log_request(first: usize, rows: usize, ts_ns: u64) -> ExportLogsServiceRequest {
        use opentelemetry_proto::tonic::common::v1::{AnyValue, InstrumentationScope, any_value};
        use opentelemetry_proto::tonic::resource::v1::Resource;
        let noise = |x: u64| {
            let mut z = x.wrapping_mul(0x9e37_79b9_7f4a_7c15);
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        };
        let log_records = (first..first + rows)
            .map(|row| {
                let body: String = (0..16)
                    .map(|k| format!("{:016x}", noise((row * 16 + k) as u64)))
                    .collect();
                LogRecord {
                    time_unix_nano: ts_ns + row as u64,
                    observed_time_unix_nano: ts_ns + row as u64,
                    severity_number: 9,
                    severity_text: "INFO".to_string(),
                    body: Some(AnyValue {
                        value: Some(any_value::Value::StringValue(body)),
                    }),
                    attributes: vec![
                        string_kv("http.route", format!("/api/v1/items/{:08}", row % 100_000)),
                        kv("http.status_code", any_value::Value::IntValue(200)),
                    ],
                    ..Default::default()
                }
            })
            .collect();
        ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: Some(Resource {
                    attributes: vec![string_kv("service.name", "ratio".to_string())],
                    ..Default::default()
                }),
                scope_logs: vec![ScopeLogs {
                    scope: Some(InstrumentationScope {
                        name: "ratio-test".to_string(),
                        ..Default::default()
                    }),
                    log_records,
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }
    }

    /// The tenant's committed log flushes in `arm`'s store as (rows, stored
    /// object bytes), in writer sequence order.
    async fn committed_log_flushes(arm: &DirectArm) -> Vec<(u64, u64)> {
        let mut flushes: Vec<(u64, u64, u64)> = stored_objects(arm.store.as_ref())
            .await
            .into_iter()
            .filter(|(key, _)| key.contains("/c/"))
            .map(|(_, bytes)| {
                let record = ravel_commit::record::decode(&bytes).expect("a commit record");
                (record.writer_seq, record.sample_count, record.object_size)
            })
            .collect();
        flushes.sort_unstable();
        flushes
            .into_iter()
            .map(|(_, rows, size)| (rows, size))
            .collect()
    }

    /// ADR-5200 decision 2 through the server's OTLP/HTTP logs handler at
    /// default flags, on the direct decode path: buffered requests for one
    /// tenant until the first object is written, cut at `target_bytes` of
    /// object estimate; then more buffered requests, and the second object is
    /// cut at `target_bytes` times the ratio the first recorded, on the
    /// object estimate line. Both requests counts are derived from the
    /// records' estimate and the first object's stored length, and the line
    /// before each crossing is shown not to cut. The new families render on
    /// the real `/metrics` scrape.
    #[tokio::test]
    async fn a_buffered_tenants_second_object_is_cut_at_the_stored_ratio_through_the_logs_handler()
    {
        use crate::metrics::scrape_test_support::{sample_value, scrape_gateway_with};
        const ROWS: usize = 500;
        const ONE: u64 = ravel_ingest::FLUSH_RATIO_ONE;
        let arm = default_flags_arm();
        let target = IngestConfig::default().target_bytes;
        let ts_ns = direct_ts_ns();
        let estimate = |first: usize| {
            ravel_ingest::est_log_records_object_bytes(
                &ravel_otlp::normalize_logs(
                    sized_log_request(first, ROWS, ts_ns),
                    &LogIngestLimits::default(),
                    &ravel_ipcrypt::rules::TenantRules::none(),
                    ts_ns as i64,
                )
                .records,
            )
        };
        let per_request = estimate(0);
        assert_eq!(estimate(ROWS * 1_000), per_request, "a fixed estimate");
        let mut next = 0;
        async fn post(arm: &DirectArm, next: &mut usize, requests: usize, ts_ns: u64) {
            for _ in 0..requests {
                let body = sized_log_request(*next, ROWS, ts_ns).encode_to_vec();
                let answer = post_logs(arm, logs_headers("buffered", false), body).await;
                assert_eq!(answer.status, StatusCode::OK);
                *next += ROWS;
            }
        }
        async fn settle() {
            for _ in 0..200 {
                tokio::task::yield_now().await;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        async fn wait_for_ratios(arm: &DirectArm, count: u64) {
            tokio::time::timeout(std::time::Duration::from_secs(120), async {
                while arm.router.metrics_snapshot().flush_size_ratio.count() < count {
                    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                }
            })
            .await
            .expect("the flush completes");
        }

        let first_requests = target.div_ceil(per_request);
        post(&arm, &mut next, first_requests - 1, ts_ns).await;
        settle().await;
        assert_eq!(arm.router.metrics_snapshot().flushes_by_size, 0);
        post(&arm, &mut next, 1, ts_ns).await;
        wait_for_ratios(&arm, 1).await;
        let flushes = committed_log_flushes(&arm).await;
        assert_eq!(flushes.len(), 1);
        assert_eq!(
            flushes[0].0,
            (first_requests * ROWS) as u64,
            "the first object is cut at target_bytes of estimate"
        );
        let estimate1 = (first_requests * per_request) as u128;
        let ratio = u64::try_from(estimate1 * u128::from(ONE) / u128::from(flushes[0].1))
            .expect("a ratio")
            .max(ONE);
        let snap = arm.router.metrics_snapshot();
        assert_eq!(snap.flush_size_ratio.sum, ratio, "the recorded ratio");
        assert!(
            ratio > 2 * ONE && ratio < 4 * ONE,
            "the fixture's ratio is {:.3}",
            ratio as f64 / ONE as f64
        );
        let scaled = usize::try_from(target as u128 * u128::from(ratio) / u128::from(ONE))
            .expect("a scaled target");
        let second_requests = scaled.div_ceil(per_request);

        post(&arm, &mut next, second_requests - 1, ts_ns).await;
        settle().await;
        assert_eq!(arm.router.metrics_snapshot().flushes_by_size, 1);
        post(&arm, &mut next, 1, ts_ns).await;
        wait_for_ratios(&arm, 2).await;
        let flushes = committed_log_flushes(&arm).await;
        assert_eq!(flushes.len(), 2);
        assert_eq!(
            flushes[1].0,
            (second_requests * ROWS) as u64,
            "the second object is cut at target_bytes times the recorded ratio"
        );
        assert!(flushes[1].0 > flushes[0].0);
        let snap = arm.router.metrics_snapshot();
        assert_eq!(snap.flushes_by_size, 2);
        assert_eq!(snap.flushes_by_size_object_estimate, 2);
        assert_eq!(snap.flushes_by_size_memory_backstop, 0);
        assert_eq!(
            arm.normalize.logs_direct().direct_requests(),
            next as u64 / ROWS as u64
        );
        println!(
            "per request {per_request} estimated bytes; first object {} rows, {} bytes; ratio \
             {:.4}; second object {} rows, {} bytes",
            flushes[0].0,
            flushes[0].1,
            ratio as f64 / ONE as f64,
            flushes[1].0,
            flushes[1].1
        );

        let scraped = scrape_gateway_with(
            arm.router.clone(),
            arm.state.traces_ingest.router.clone(),
            arm.normalize.clone(),
        )
        .await;
        let labels = "{mode=\"gateway\",signal=\"logs\"}";
        for (series, want) in [
            ("ravel_ingest_flushes_by_size_total", 2),
            ("ravel_ingest_flushes_by_size_object_estimate_total", 2),
            ("ravel_ingest_flushes_by_size_memory_backstop_total", 0),
            ("ravel_ingest_flushes_by_size_scaled_buffer_cap_total", 0),
            ("ravel_ingest_flush_size_ratio_count", 2),
        ] {
            assert_eq!(
                sample_value(&scraped, &format!("{series}{labels}")),
                want,
                "{series}"
            );
        }
        assert_eq!(
            sample_value(
                &scraped,
                "ravel_ingest_flush_size_ratio_bucket{mode=\"gateway\",signal=\"logs\",le=\"+Inf\"}"
            ),
            2
        );
        for line in scraped.lines().filter(|line| {
            line.contains("ravel_ingest_flush_size_ratio") || line.contains("flushes_by_size")
        }) {
            println!("{line}");
        }
    }

    /// The scaled-buffer cap (ADR-5200, the decision 2 fallback) through the
    /// server's OTLP/HTTP logs handler on the direct decode path, at the
    /// default `IngestConfig` (4 shards) under a ceiling chosen so the cap,
    /// `ceiling / (4 * 4)`, sits between the first object's charge and the
    /// charge at the scaled target. The first buffered object is cut at
    /// `target_bytes` of estimate; the second at the request whose charge
    /// reaches the cap, derived from the charge one request holds. The cap's
    /// counter renders on the real `/metrics` scrape, and the three size
    /// lines sum to `ravel_ingest_flushes_by_size_total` there.
    #[tokio::test]
    async fn a_buffered_tenants_second_object_is_cut_by_the_scaled_buffer_cap_on_metrics() {
        use crate::metrics::scrape_test_support::{sample_value, scrape_gateway_with};
        const ROWS: usize = 500;
        let config = IngestConfig::default();
        let target = config.target_bytes;
        let ts_ns = direct_ts_ns();
        async fn post(arm: &DirectArm, next: &mut usize, requests: usize, ts_ns: u64) {
            for _ in 0..requests {
                let body = sized_log_request(*next, ROWS, ts_ns).encode_to_vec();
                let answer = post_logs(arm, logs_headers("buffered", false), body).await;
                assert_eq!(answer.status, StatusCode::OK);
                *next += ROWS;
            }
        }
        async fn settle() {
            for _ in 0..200 {
                tokio::task::yield_now().await;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        async fn wait_for_ratios(arm: &DirectArm, count: u64) {
            tokio::time::timeout(std::time::Duration::from_secs(120), async {
                while arm.router.metrics_snapshot().flush_size_ratio.count() < count {
                    tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                }
            })
            .await
            .expect("the flush completes");
        }

        // The charge one buffered request holds, read off the budget gauge.
        let probe = default_flags_arm();
        let mut probe_next = 0;
        post(&probe, &mut probe_next, 1, ts_ns).await;
        settle().await;
        let per_request = usize::try_from(probe.budget.in_flight_bytes()).expect("a charge");
        post(&probe, &mut probe_next, 1, ts_ns).await;
        settle().await;
        assert_eq!(
            probe.budget.in_flight_bytes(),
            2 * per_request as u64,
            "every request holds the same charge"
        );
        let per_request_estimate = ravel_ingest::est_log_records_object_bytes(
            &ravel_otlp::normalize_logs(
                sized_log_request(0, ROWS, ts_ns),
                &LogIngestLimits::default(),
                &ravel_ipcrypt::rules::TenantRules::none(),
                ts_ns as i64,
            )
            .records,
        );
        let first_requests = target.div_ceil(per_request_estimate);

        // A cap one and a half times the first object's charge, not a whole
        // number of requests, and the ceiling that gives it at four shards.
        let cap = (first_requests * per_request * 3 / 2 + per_request / 2).max(target);
        let ceiling = 4 * u64::from(config.shard_count) * cap as u64;
        assert_eq!(config.shard_count, 4);
        assert!(
            2 * cap <= 64 * 1024 * 1024,
            "the backstop, an eighth of the ceiling, is under its 64 MiB cap"
        );
        let cut = cap.div_ceil(per_request);
        let arm = flags_arm_with_ceiling(ceiling);
        let mut next = 0;

        post(&arm, &mut next, first_requests - 1, ts_ns).await;
        settle().await;
        assert_eq!(arm.router.metrics_snapshot().flushes_by_size, 0);
        post(&arm, &mut next, 1, ts_ns).await;
        wait_for_ratios(&arm, 1).await;
        let flushes = committed_log_flushes(&arm).await;
        assert_eq!(flushes[0].0, (first_requests * ROWS) as u64);
        let ratio = ravel_ingest::FLUSH_RATIO_ONE.max(
            u64::try_from(
                (first_requests * per_request_estimate) as u128
                    * u128::from(ravel_ingest::FLUSH_RATIO_ONE)
                    / u128::from(flushes[0].1),
            )
            .expect("a ratio"),
        );
        let scaled_requests = usize::try_from(
            target as u128 * u128::from(ratio) / u128::from(ravel_ingest::FLUSH_RATIO_ONE),
        )
        .expect("a scaled target")
        .div_ceil(per_request_estimate);
        assert!(
            cut < scaled_requests,
            "the cap ({cut} requests) is reached before the scaled target ({scaled_requests})"
        );

        post(&arm, &mut next, cut - 1, ts_ns).await;
        settle().await;
        assert_eq!(arm.router.metrics_snapshot().flushes_by_size, 1);
        post(&arm, &mut next, 1, ts_ns).await;
        wait_for_ratios(&arm, 2).await;
        let flushes = committed_log_flushes(&arm).await;
        assert_eq!(
            flushes.iter().map(|f| f.0).collect::<Vec<_>>(),
            vec![(first_requests * ROWS) as u64, (cut * ROWS) as u64],
            "the second object is cut at the request whose charge reaches the cap"
        );
        assert_eq!(
            arm.normalize.logs_direct().direct_requests(),
            (next / ROWS) as u64
        );

        let scraped = scrape_gateway_with(
            arm.router.clone(),
            arm.state.traces_ingest.router.clone(),
            arm.normalize.clone(),
        )
        .await;
        let labels = "{mode=\"gateway\",signal=\"logs\"}";
        let sample = |series: &str| sample_value(&scraped, &format!("{series}{labels}"));
        assert_eq!(sample("ravel_ingest_flushes_by_size_total"), 2);
        assert_eq!(
            sample("ravel_ingest_flushes_by_size_object_estimate_total"),
            1
        );
        assert_eq!(
            sample("ravel_ingest_flushes_by_size_memory_backstop_total"),
            0
        );
        assert_eq!(
            sample("ravel_ingest_flushes_by_size_scaled_buffer_cap_total"),
            1
        );
        assert_eq!(
            sample("ravel_ingest_flushes_by_size_object_estimate_total")
                + sample("ravel_ingest_flushes_by_size_memory_backstop_total")
                + sample("ravel_ingest_flushes_by_size_scaled_buffer_cap_total"),
            sample("ravel_ingest_flushes_by_size_total"),
            "the three lines sum to the size flush count"
        );
        println!(
            "per request: charge {per_request}, estimate {per_request_estimate}; cap {cap}; \
             ratio {:.4}; objects {:?}",
            ratio as f64 / ravel_ingest::FLUSH_RATIO_ONE as f64,
            flushes
        );
        for line in scraped
            .lines()
            .filter(|line| line.contains("flushes_by_size"))
        {
            println!("{line}");
        }
    }

    /// `ravel_ingest_lines_refused_without_waiter_total` on the real
    /// `/metrics` scrape: a buffered columnar write whose stream blob differs
    /// from the one a buffered row write already holds for that stream id is
    /// refused at merge with no waiter to answer, and its one line renders
    /// under `signal="logs",reason="stream_collision_across_shapes"`, with 0
    /// under the two other reasons.
    #[tokio::test]
    async fn lines_refused_without_waiter_render_on_metrics() {
        use crate::metrics::scrape_test_support::{sample_value, scrape_gateway_with};
        let arm = direct_arm(
            crate::logs_direct::DirectDecode::Off,
            AdmissionLimits::default(),
        );
        let tenant = TenantId::new(TENANT);
        let seed = ravel_otlp::normalize_logs(
            direct_log_request("seed", 0, 1, 2, direct_ts_ns(), false),
            &LogIngestLimits::default(),
            &ravel_ipcrypt::rules::TenantRules::none(),
            now_ns(),
        )
        .records;
        assert_eq!(seed.len(), 2);
        let mut collider = seed[0].clone();
        collider.stream_attrs = b"another blob".to_vec().into();
        collider.body = "collider".to_string();
        let ack_deadline = std::time::Duration::from_secs(5);
        arm.router
            .write(
                tenant.clone(),
                seed,
                ravel_ingest::WriteMode::Buffered,
                ack_deadline,
            )
            .await
            .expect("the buffered rows enqueue");
        let batch =
            ravel_logseg::ColumnarLogBatch::try_from_rows(&[collider]).expect("a one-row batch");
        arm.router
            .write_columnar(
                tenant,
                batch,
                ravel_ingest::WriteMode::Buffered,
                ack_deadline,
            )
            .await
            .expect("a buffered write is answered before the merge");
        arm.router.flush_all().await;
        let scraped = scrape_gateway_with(
            arm.router.clone(),
            arm.state.traces_ingest.router.clone(),
            arm.normalize.clone(),
        )
        .await;
        for reason in ravel_ingest::LinesRefusedReason::ALL {
            let want = u64::from(reason.as_str() == "stream_collision_across_shapes");
            assert_eq!(
                sample_value(
                    &scraped,
                    &format!(
                        "ravel_ingest_lines_refused_without_waiter_total{{mode=\"gateway\",signal=\"logs\",reason=\"{}\"}}",
                        reason.as_str()
                    )
                ),
                want,
                "{}",
                reason.as_str()
            );
        }
        assert!(
            !scraped.contains(
                "ravel_ingest_lines_refused_without_waiter_total{mode=\"gateway\",signal=\"spans\""
            ),
            "spans carry no such figure"
        );
    }

    /// Issue #4958: a truncated OTLP protobuf body answers 400 with the same
    /// body text on the identity path (decoded from the contiguous slice) and
    /// on the gzip path (decoded through the inflate chunks), for every
    /// truncation offset of a one-resource request of each signal. The
    /// literal texts were captured on the code before the contiguous decode
    /// existed. Each request is one top-level field with a one-byte length, so
    /// a one-byte prefix stops inside that length and every longer prefix
    /// stops inside the field.
    #[tokio::test]
    async fn a_truncated_body_answers_the_same_400_on_both_encodings() {
        let state = state_with_limits(AdmissionLimits::default());
        let cases = [
            (
                Signal::Metrics,
                compressible_request(3).encode_to_vec(),
                "ExportMetricsServiceRequest.resource_metrics",
            ),
            (
                Signal::Logs,
                minimal_log_request().encode_to_vec(),
                "ExportLogsServiceRequest.resource_logs",
            ),
            (
                Signal::Spans,
                minimal_trace_request().encode_to_vec(),
                "ExportTraceServiceRequest.resource_spans",
            ),
        ];
        for (signal, encoded, field) in cases {
            assert!(encoded.len() < 130, "{signal:?}: one-byte field length");
            for cut in 1..encoded.len() {
                let prefix = encoded[..cut].to_vec();
                let identity = post_otlp(&state, signal, HeaderMap::new(), prefix.clone()).await;
                let gzipped = post_otlp(&state, signal, gzip_headers(), gzip(&prefix)).await;
                let cause = if cut == 1 {
                    "invalid varint"
                } else {
                    "buffer underflow"
                };
                let expected = (
                    StatusCode::BAD_REQUEST,
                    format!(
                        "invalid OTLP payload: failed to decode Protobuf message: {field}: {cause}"
                    ),
                );
                assert_eq!(identity, expected, "{signal:?} identity, cut {cut}");
                assert_eq!(gzipped, expected, "{signal:?} gzip, cut {cut}");
            }
        }
    }
}
