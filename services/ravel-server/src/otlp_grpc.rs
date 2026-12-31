//! OTLP gRPC `MetricsService::export`.

use std::sync::Arc;

use axum::http::{HeaderMap, HeaderName, HeaderValue};
use opentelemetry_proto::tonic::collector::metrics::v1::metrics_service_server::MetricsService;
use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsServiceRequest, ExportMetricsServiceResponse,
};
use ravel_ingest::WriteError;
use ravel_types::Signal;
use tonic::metadata::{KeyAndValueRef, MetadataMap, MetadataValue};
use tonic::{Request, Response, Status};

use crate::ingest::IngestRequestError;
use crate::ingest_admission::{admission_rejection_status, pending_ack_shed_status};
use crate::ingest_mode::{Acknowledgement, resolve_write_mode};
use crate::otlp_http::{COMMIT_TOKEN_HEADER, EFFECTIVE_INGEST_MODE_HEADER, GatewayState, now_ns};
use crate::wire_byte_count::wire_request_bytes;

pub struct GrpcMetricsService {
    state: Arc<GatewayState>,
}

impl GrpcMetricsService {
    pub fn new(state: Arc<GatewayState>) -> Self {
        GrpcMetricsService { state }
    }
}

/// The request's ASCII metadata as the [`HeaderMap`] the resolvers read.
///
/// `x-ravel-ingest-mode` and `x-ravel-idempotency-key` reach it as an HTTP
/// request's headers do: every value, in arrival order, with its bytes kept
/// whether or not they are text. So a non-text mode is a value the mode
/// resolver does not know (strict), a non-text key is a key (strict, and
/// marked), and repeated values reach the resolver's duplicate rule. Any
/// other entry keeps its last text value and is dropped if it is not text.
pub(crate) fn metadata_to_headers(metadata: &MetadataMap) -> HeaderMap {
    let mut headers = HeaderMap::new();
    for entry in metadata.iter() {
        if let KeyAndValueRef::Ascii(key, value) = entry {
            let Ok(name) = HeaderName::from_bytes(key.as_str().as_bytes()) else {
                continue;
            };
            if name == crate::otlp_http::INGEST_MODE_HEADER
                || name == crate::otlp_http::IDEMPOTENCY_KEY_HEADER
            {
                if let Ok(header_value) = HeaderValue::from_bytes(value.as_bytes()) {
                    headers.append(name, header_value);
                }
                continue;
            }
            let Ok(value_str) = value.to_str() else {
                continue;
            };
            let Ok(header_value) = HeaderValue::from_str(value_str) else {
                continue;
            };
            headers.insert(name, header_value);
        }
    }
    headers
}

/// Names `ack`'s mode in a success response's metadata.
pub(crate) fn insert_effective_mode(metadata: &mut MetadataMap, ack: Acknowledgement) {
    metadata.insert(
        EFFECTIVE_INGEST_MODE_HEADER,
        MetadataValue::from_static(ack.mode.as_str()),
    );
}

#[tonic::async_trait]
impl MetricsService for GrpcMetricsService {
    async fn export(
        &self,
        request: Request<ExportMetricsServiceRequest>,
    ) -> Result<Response<ExportMetricsServiceResponse>, Status> {
        // Normally already taken by `GrpcIngestAdmissionLayer` on the request
        // head, before tonic read or decoded this message (issue #1705), and
        // this is a clone of its release handle; on the direct-call path,
        // where nothing in front of the handler took one, the permit is taken
        // here and this handle owns it alone. Either way exactly one permit
        // covers the request, and it is released once the write is enqueued.
        // Read before `into_inner`, which drops the extensions.
        let permit =
            crate::ingest_admission::admit_grpc_request(&self.state.ingest_concurrency, &request)?;

        let headers = metadata_to_headers(request.metadata());
        let tenant = crate::ingest_admission::grpc_request_tenant(
            self.state.tenant_resolver.as_ref(),
            &request,
            &headers,
        )?;
        let resolved = resolve_write_mode(
            &headers,
            self.state.default_ingest_mode,
            self.state.strict_flush_policy,
        );
        // The pending strict-ack permit, the same way: normally the layer's,
        // taken on the head; on the direct-call path taken here, before
        // anything normalizes or submits the message (issue #2805).
        let pending_ack = crate::ingest_admission::admit_grpc_pending_ack(
            self.state.ingest.router.pending_ack_budget(),
            resolved.mode,
            &request,
            &permit,
        )?;

        // Layer 2 (ADR-0051 section 2): byte rate counted by
        // `WireByteCountLayer` as tonic's decoder reads the request body. For a
        // gzip-compressed frame the charge is the decoded message size, not the
        // compressed wire length (ADR-0084 decision 4), so gRPC and HTTP charge
        // the same for identical telemetry.
        let charge = wire_request_bytes(&request)?;
        if let Err(rejection) = self.state.admission.check_byte_rate(
            &tenant,
            Signal::Metrics,
            charge.charge_bytes,
            now_ns(),
        ) {
            return Err(admission_rejection_status(rejection));
        }
        self.state.ingest_byte_metrics.record_wire_bytes(
            &tenant,
            Signal::Metrics,
            charge.wire_bytes,
        );

        let outcome = crate::ingest::handle_export_releasing(
            &self.state.ingest,
            tenant,
            resolved.mode,
            request.into_inner(),
            now_ns(),
            &permit,
            &pending_ack,
        )
        .await
        .map_err(|err| match err {
            IngestRequestError::Admission(rejection) => admission_rejection_status(rejection),
            // Receiver-clock floor (ADR-0051 amendment): UNAVAILABLE,
            // the replica's fault; a retry against a healthy one succeeds.
            err @ (IngestRequestError::ClockImplausible(_)
            | IngestRequestError::CompatRefused(_)) => Status::unavailable(err.to_string()),
            IngestRequestError::Provisioning(prov_err) => Status::internal(prov_err.to_string()),
            err @ IngestRequestError::IpcryptRules => Status::internal(err.to_string()),
            // The buffer-budget shed (ADR-0069) is RESOURCE_EXHAUSTED, the same
            // status the byte-rate and in-flight sheds use, not the UNAVAILABLE
            // the other retryable write failures take.
            IngestRequestError::Write(WriteError::BufferBudgetExceeded) => {
                Status::resource_exhausted(WriteError::BufferBudgetExceeded.to_string())
            }
            // The pending strict-ack bound (ADR-2793 decision 4): the same
            // status as the in-flight shed, with its own message.
            IngestRequestError::Write(WriteError::PendingAckLimitReached) => {
                pending_ack_shed_status()
            }
            // A shard at the flush deferral cap refused the write before
            // buffering it: the same backpressure class as the budget shed.
            IngestRequestError::Write(WriteError::DeferralCapReached) => {
                Status::resource_exhausted(WriteError::DeferralCapReached.to_string())
            }
            IngestRequestError::Write(write_err) if write_err.is_retryable() => {
                Status::unavailable(write_err.to_string())
            }
            // Two value kinds for one series in one shard buffer (ADR-0716
            // decision 5), or a delta point the active rseg version cannot
            // store (ADR-5698 decision 3): the client's payload, not a server
            // fault.
            IngestRequestError::Write(write_err) if write_err.is_client_error() => {
                Status::invalid_argument(write_err.to_string())
            }
            IngestRequestError::Write(write_err) => Status::internal(write_err.to_string()),
        })?;

        let ack = resolved.acknowledgement();
        self.state.record_acknowledgement(Signal::Metrics, ack);
        let mut response = Response::new(outcome.response);
        insert_effective_mode(response.metadata_mut(), ack);
        if !outcome.tokens.is_empty() {
            let encoded = outcome
                .tokens
                .iter()
                .map(|token| token.encode())
                .collect::<Vec<_>>()
                .join(",");
            if let Ok(value) = MetadataValue::try_from(encoded.as_str()) {
                response.metadata_mut().insert(COMMIT_TOKEN_HEADER, value);
            }
        }
        Ok(response)
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
    use ravel_ingest::{AdmissionLimits, IngestByteBudget, IngestByteBudgetLimit};
    use ravel_object_store::ObjectStoreBackend;
    use ravel_object_store::memory::MemoryStore;
    use tonic::Code;

    use super::*;
    use crate::otlp_http::tests::{
        assert_names_the_kind_mismatch, assert_names_the_partly_committed_kind_mismatch,
        assert_only_the_five_follow_up_points, conflicting_series_gauge_request, state_with_limits,
        state_with_store_and_budget, value_kind_mismatch_request,
    };
    use crate::wire_byte_count::WireByteCounter;

    /// A mode value that is not text reaches the resolver as a value it
    /// does not know, so it resolves strict under a buffered default, as the
    /// same bytes do on HTTP. Dropping it would make the request buffered.
    #[test]
    fn a_non_text_mode_value_survives_and_resolves_strict() {
        use crate::config::{DefaultIngestMode, StrictFlushPolicy};
        use ravel_ingest::WriteMode;

        let mut raw = HeaderMap::new();
        raw.insert(
            crate::otlp_http::INGEST_MODE_HEADER,
            HeaderValue::from_bytes(b"str\xffict").expect("obs-text is a valid header value"),
        );
        raw.insert(
            "x-other",
            HeaderValue::from_bytes(b"\xff").expect("obs-text"),
        );
        let headers = metadata_to_headers(&MetadataMap::from_headers(raw));
        assert_eq!(
            headers
                .get(crate::otlp_http::INGEST_MODE_HEADER)
                .map(|v| v.as_bytes()),
            Some(&b"str\xffict"[..])
        );
        assert!(headers.get("x-other").is_none());
        assert_eq!(
            resolve_write_mode(
                &headers,
                DefaultIngestMode::Buffered,
                StrictFlushPolicy::Aged
            )
            .mode,
            WriteMode::Strict
        );
    }

    /// An idempotency key that is not text keeps its exact bytes, as the
    /// HTTP key reader sees them, so a keyed request with no mode is strict
    /// under a buffered default on gRPC too.
    #[test]
    fn a_non_text_idempotency_key_survives_with_its_bytes() {
        use crate::config::{DefaultIngestMode, StrictFlushPolicy};
        use ravel_ingest::WriteMode;

        let mut raw = HeaderMap::new();
        raw.insert(
            crate::otlp_http::IDEMPOTENCY_KEY_HEADER,
            HeaderValue::from_bytes(b"k\xffey").expect("obs-text is a valid header value"),
        );
        let headers = metadata_to_headers(&MetadataMap::from_headers(raw));
        assert_eq!(
            crate::otlp_http::idempotency_key_from_headers(&headers),
            Some(b"k\xffey".to_vec())
        );
        assert_eq!(
            resolve_write_mode(
                &headers,
                DefaultIngestMode::Buffered,
                StrictFlushPolicy::Aged
            )
            .mode,
            WriteMode::Strict
        );
    }

    /// Repeated mode and key entries reach the resolver as every value in
    /// arrival order, as an HTTP request's headers do; any other repeated
    /// entry keeps its last value.
    #[test]
    fn repeated_mode_and_key_entries_keep_every_value_in_order() {
        let mut raw = HeaderMap::new();
        for (name, value) in [
            (crate::otlp_http::INGEST_MODE_HEADER, &b"strict"[..]),
            (crate::otlp_http::IDEMPOTENCY_KEY_HEADER, b"first"),
            ("x-other", b"one"),
            (crate::otlp_http::INGEST_MODE_HEADER, b"buffered"),
            (crate::otlp_http::IDEMPOTENCY_KEY_HEADER, b"second"),
            ("x-other", b"two"),
        ] {
            raw.append(name, HeaderValue::from_bytes(value).expect("valid value"));
        }
        let headers = metadata_to_headers(&MetadataMap::from_headers(raw));
        let all = |name: &str| {
            headers
                .get_all(name)
                .iter()
                .map(|value| value.as_bytes().to_vec())
                .collect::<Vec<_>>()
        };
        assert_eq!(
            all(crate::otlp_http::INGEST_MODE_HEADER),
            [b"strict".to_vec(), b"buffered".to_vec()]
        );
        assert_eq!(
            all(crate::otlp_http::IDEMPOTENCY_KEY_HEADER),
            [b"first".to_vec(), b"second".to_vec()]
        );
        assert_eq!(all("x-other"), [b"two".to_vec()]);
    }

    /// One direct export of `signal` with `metadata`, under `state`: whether
    /// the answer carried a commit token, or the status it was refused with.
    async fn direct_export(
        state: &Arc<GatewayState>,
        signal: Signal,
        metadata: HeaderMap,
    ) -> Result<bool, Status> {
        use crate::otlp_grpc_logs::GrpcLogsService;
        use crate::otlp_grpc_traces::GrpcTraceService;
        use crate::otlp_http::tests::{
            TENANT, compressible_request, minimal_log_request, minimal_trace_request,
        };
        use opentelemetry_proto::tonic::collector::logs::v1::logs_service_server::LogsService;
        use opentelemetry_proto::tonic::collector::trace::v1::trace_service_server::TraceService;

        fn prepare<T>(message: T, metadata: HeaderMap) -> Request<T> {
            let mut request = Request::new(message);
            *request.metadata_mut() = MetadataMap::from_headers(metadata);
            request
                .extensions_mut()
                .insert(ravel_types::TenantId::new(TENANT));
            request
                .extensions_mut()
                .insert(WireByteCounter::for_test_with_message(false, 64));
            request
        }
        let metadata = match signal {
            Signal::Metrics => GrpcMetricsService::new(state.clone())
                .export(prepare(compressible_request(1), metadata))
                .await?
                .metadata()
                .clone(),
            Signal::Logs => GrpcLogsService::new(state.clone())
                .export(prepare(minimal_log_request(), metadata))
                .await?
                .metadata()
                .clone(),
            _ => GrpcTraceService::new(state.clone())
                .export(prepare(minimal_trace_request(), metadata))
                .await?
                .metadata()
                .clone(),
        };
        Ok(metadata.contains_key(COMMIT_TOKEN_HEADER))
    }

    /// The handler's side of the gRPC agreement, on every OTLP export: with
    /// no pending-ack limit, a case the rule makes strict is answered with a
    /// commit token and any other without one; with the only pending-ack
    /// permit held, a strict case is refused for the permit before it
    /// writes, and any other is answered. The layer's side is
    /// `ingest_admission`'s `grpc_layer_takes_the_pending_ack_permit_exactly_for_strict_requests`.
    #[tokio::test]
    async fn grpc_handler_mode_follows_the_resolution_rule_for_every_case() {
        use crate::ingest_mode::agreement_cases::{CASES, DEFAULTS, apply, expected_strict};
        use crate::otlp_http::tests::mode_case_state;
        use ravel_ingest::PendingAckBudget;

        let refusal = crate::ingest_admission::pending_ack_shed_status();
        for default in DEFAULTS {
            for signal in [Signal::Metrics, Signal::Logs, Signal::Spans] {
                for case in CASES {
                    let strict = expected_strict(case, default);
                    let label = format!("{signal:?}, default {default:?}, case {case:?}");
                    let mut metadata = HeaderMap::new();
                    apply(case, &mut metadata);

                    let open = mode_case_state(default, Arc::new(PendingAckBudget::new(0)));
                    let token = direct_export(&open, signal, metadata.clone())
                        .await
                        .unwrap_or_else(|status| panic!("{label}: {status:?}"));
                    assert_eq!(token, strict, "{label}: a token exactly when strict");

                    let budget = Arc::new(PendingAckBudget::new(1));
                    let _held = budget.try_acquire().expect("the only pending-ack permit");
                    let full = mode_case_state(default, budget);
                    match direct_export(&full, signal, metadata).await {
                        Err(status) => {
                            assert!(strict, "{label}: refused {status:?}");
                            assert_eq!(
                                (status.code(), status.message()),
                                (refusal.code(), refusal.message()),
                                "{label}"
                            );
                        }
                        Ok(token) => {
                            assert!(!strict, "{label}: a strict case took no permit");
                            assert!(!token, "{label}");
                        }
                    }
                }
            }
        }
    }

    /// A non-retryable write rejection
    /// (`WriteError::SeriesValueKindMismatch`) is `INVALID_ARGUMENT`, the
    /// client-error counterpart of the HTTP handlers' 400 (ADR-0716 decision
    /// 5). That code is outside the OTLP-spec retryable set (CANCELLED,
    /// DEADLINE_EXCEEDED, ABORTED, OUT_OF_RANGE, UNAVAILABLE, DATA_LOSS), so a
    /// well-behaved exporter does not retry a request that carries both kinds
    /// itself and so cannot succeed.
    ///
    /// `export` calls `wire_request_bytes` before it ever reaches the
    /// Write-error match arms, and that call fails closed without a
    /// `WireByteCounter` in the request's extensions (normally placed there
    /// by `WireByteCountLayer` on the real tonic listener). This test calls
    /// `export` directly, bypassing that layer, so it must seed the
    /// extension itself or it fails at admission instead of exercising the
    /// mapping under test.
    #[tokio::test]
    async fn permanent_write_error_stays_outside_retryable_grpc_codes() {
        let state = state_with_limits(AdmissionLimits::default());
        let service = GrpcMetricsService::new(state);

        let mut request = Request::new(value_kind_mismatch_request());
        request
            .extensions_mut()
            .insert(WireByteCounter::for_test_with_message(false, 64));
        request.metadata_mut().insert(
            crate::otlp_http::INGEST_MODE_HEADER,
            tonic::metadata::MetadataValue::from_static("strict"),
        );

        let result = service.export(request).await;

        let status = result.expect_err("a series value-kind mismatch must not be admitted");
        assert_eq!(
            status.code(),
            Code::InvalidArgument,
            "a series value-kind mismatch is a client error"
        );
        assert_names_the_kind_mismatch(status.message());
    }

    /// One strict-arrival metrics export of `message` through the service.
    async fn export_strict_arrival(
        state: &Arc<GatewayState>,
        message: ExportMetricsServiceRequest,
    ) -> Result<Response<ExportMetricsServiceResponse>, Status> {
        let mut request = Request::new(message);
        request
            .extensions_mut()
            .insert(WireByteCounter::for_test_with_message(false, 64));
        request.metadata_mut().insert(
            crate::otlp_http::INGEST_MODE_HEADER,
            MetadataValue::from_static("strict-arrival"),
        );
        GrpcMetricsService::new(state.clone()).export(request).await
    }

    fn state_over(store: &Arc<dyn ObjectStoreBackend>) -> Arc<GatewayState> {
        state_with_store_and_budget(
            store.clone(),
            AdmissionLimits::default(),
            IngestByteBudget::shared(IngestByteBudgetLimit::Unlimited),
        )
    }

    /// ADR-0716 decision 5 on gRPC: a mixed-kind export is `INVALID_ARGUMENT`
    /// and leaves the shard buffer as it was.
    #[tokio::test]
    async fn ingest_rejects_mixed_kind_within_one_buffer_as_invalid_argument() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let state = state_over(&store);

        let refused = export_strict_arrival(&state, value_kind_mismatch_request())
            .await
            .expect_err("a mixed-kind export is refused");
        assert_eq!(refused.code(), Code::InvalidArgument);
        assert_names_the_kind_mismatch(refused.message());

        export_strict_arrival(&state, conflicting_series_gauge_request(5))
            .await
            .expect("a batch of one kind is accepted");
        assert_only_the_five_follow_up_points(&state.ingest.router, store.as_ref()).await;
    }

    /// The mismatch keeps its status when a sibling shard of the same export
    /// committed, and the message says that part of it was.
    #[tokio::test]
    async fn a_partially_committed_kind_mismatch_is_invalid_argument_and_names_the_partial_commit()
    {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let state = state_over(&store);
        let mut message = value_kind_mismatch_request();
        let metrics = &mut message.resource_metrics[0].scope_metrics[0].metrics;
        for i in 0..32 {
            let mut sibling = metrics[0].clone();
            sibling.name = format!("sibling_{i}");
            metrics.push(sibling);
        }

        let refused = export_strict_arrival(&state, message)
            .await
            .expect_err("one shard refuses its part");
        assert_eq!(state.ingest.router.metrics_snapshot().partial_writes, 1);
        assert_eq!(refused.code(), Code::InvalidArgument);
        assert_names_the_partly_committed_kind_mismatch(refused.message());
    }

    /// The counters a log export moves before its router submit: the
    /// tenant's admission usage for logs, its wire bytes, and the log
    /// router's own snapshot.
    fn log_counters(
        state: &GatewayState,
    ) -> (
        Vec<ravel_ingest::TenantUsage>,
        Vec<crate::ingest_byte_metrics::TenantWireBytes>,
        ravel_ingest::LogIngestMetricsSnapshot,
    ) {
        let usage = state
            .admission
            .usage_snapshot()
            .into_iter()
            .filter(|row| row.signal == Signal::Logs)
            .collect();
        let wire = state
            .ingest_byte_metrics
            .snapshot()
            .into_iter()
            .filter(|row| row.signal == Signal::Logs)
            .collect();
        (usage, wire, state.logs_ingest.router.metrics_snapshot())
    }

    fn strict_log_export(body: &str) -> Request<ExportLogsServiceRequest> {
        use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};

        let mut request = Request::new(ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                scope_logs: vec![ScopeLogs {
                    log_records: vec![LogRecord {
                        time_unix_nano: now_ns() as u64,
                        body: Some(opentelemetry_proto::tonic::common::v1::AnyValue {
                            value: Some(
                                opentelemetry_proto::tonic::common::v1::any_value::Value::StringValue(
                                    body.to_string(),
                                ),
                            ),
                        }),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        });
        request.metadata_mut().insert(
            crate::otlp_http::INGEST_MODE_HEADER,
            "strict-arrival".parse().expect("ascii metadata"),
        );
        request
    }

    /// A direct call to a gRPC export service method takes its pending-ack
    /// permit from the same budget as the layer: with a budget of 1 held by a
    /// strict export that came through the real listener's layer stack and
    /// waits on its held provisioning-record PUT, a direct
    /// `GrpcLogsService::export` is refused `RESOURCE_EXHAUSTED` before it
    /// charges admission, records wire bytes, or reaches the store or the
    /// router, and the layered export still acks once the PUT is released.
    /// That PUT is issued after the handler read its permit out of the
    /// extensions and before `submit`, so the permit holding the budget there
    /// is the one taken on the head, not one the router took.
    #[tokio::test]
    async fn direct_call_export_is_refused_while_a_layered_export_holds_the_pending_ack_budget() {
        use opentelemetry_proto::tonic::collector::logs::v1::logs_service_client::LogsServiceClient;
        use opentelemetry_proto::tonic::collector::logs::v1::logs_service_server::{
            LogsService, LogsServiceServer,
        };
        use ravel_ingest::{IngestByteBudget, IngestByteBudgetLimit, PendingAckBudget};
        use ravel_object_store::fault::{FaultPlan, FaultStore, Occurrence, Op};
        use ravel_object_store::memory::MemoryStore;
        use ravel_types::TenantId;

        use crate::ingest_admission::{GrpcIngestAdmissionLayer, GrpcIngestServices};
        use crate::otlp_grpc_logs::GrpcLogsService;
        use crate::otlp_http::tests::{TENANT, state_with_pending_ack};

        const WAIT: std::time::Duration = std::time::Duration::from_secs(15);

        let faults = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
        let gate = faults.hold(
            Op::Put,
            Some(ravel_catalog::provisioning_key(
                &TenantId::new(TENANT).hash(),
                ravel_types::Signal::Logs,
            )),
            Occurrence::Always,
        );
        let pending_ack = Arc::new(PendingAckBudget::new(1));
        let mut state = Arc::into_inner(state_with_pending_ack(
            faults.clone(),
            AdmissionLimits::default(),
            IngestByteBudget::shared(IngestByteBudgetLimit::Unlimited),
            pending_ack.clone(),
        ))
        .expect("the fixture's state is not shared yet");
        state.logs_ingest.provisioning = Some(Arc::new(
            crate::provisioning::ProvisioningRecordWriter::new(faults, 1),
        ));
        let state = Arc::new(state);

        let server = tonic::transport::Server::builder()
            .layer(crate::wire_byte_count::WireByteCountLayer)
            .layer(GrpcIngestAdmissionLayer::new(
                state.ingest_concurrency.clone(),
                state.tenant_resolver.clone(),
                GrpcIngestServices {
                    otlp: true,
                    otap: false,
                },
                pending_ack.clone(),
                state.default_ingest_mode,
                state.strict_flush_policy,
            ))
            .add_service(LogsServiceServer::new(GrpcLogsService::new(state.clone())));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind loopback");
        let addr = listener.local_addr().expect("local addr");
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        tokio::spawn(async move {
            server
                .serve_with_incoming_shutdown(
                    tonic::transport::server::TcpIncoming::from(listener),
                    async {
                        let _ = stopped.await;
                    },
                )
                .await
                .expect("listener serves");
        });

        let mut client = LogsServiceClient::connect(format!("http://{addr}"))
            .await
            .expect("gRPC client connects");
        let mut layered = tokio::spawn(async move {
            client
                .export(strict_log_export("layered strict log line"))
                .await
        });
        tokio::time::timeout(WAIT, gate.wait_until_held(1))
            .await
            .expect("the layered export reaches its provisioning PUT");
        let before = log_counters(&state);

        let mut direct = strict_log_export("direct strict log line");
        direct
            .extensions_mut()
            .insert(WireByteCounter::for_test_with_message(false, 64));
        let direct_service = GrpcLogsService::new(state.clone());
        let status = tokio::time::timeout(WAIT, async {
            tokio::select! {
                out = direct_service.export(direct) => out,
                () = gate.wait_until_held(2) => panic!(
                    "the direct call was admitted and issued its own provisioning PUT"
                ),
            }
        })
        .await
        .expect("the direct call is answered")
        .expect_err("the direct call is over the pending-ack budget");
        assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");
        assert_eq!(
            status.message(),
            "process pending strict-acknowledgement limit reached"
        );
        let (usage, wire, router) = before;
        assert_eq!(
            log_counters(&state),
            (
                usage,
                wire,
                ravel_ingest::LogIngestMetricsSnapshot {
                    pending_ack_shed: router.pending_ack_shed + 1,
                    ..router
                }
            ),
            "the direct call was refused before admission, wire bytes and the router, \
             and only the shed counter moved"
        );
        assert_eq!(pending_ack.shed_total(), 1);
        assert_eq!(pending_ack.held(), 1);

        let response = tokio::time::timeout(WAIT, async {
            loop {
                tokio::select! {
                    out = &mut layered => return out,
                    () = gate.wait_until_held(1) => {
                        for id in gate.held() {
                            gate.release(id);
                        }
                    }
                }
            }
        })
        .await
        .expect("the layered export completes once its PUT is released")
        .expect("export task");
        response.expect("the layered export acks");
        assert_eq!(pending_ack.held(), 0, "the ack returned the permit");
        let _ = stop.send(());
    }
}
