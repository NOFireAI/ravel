//! The delta gate of a request (ADR-5698 decision 3) in the states a started
//! server reaches only with time: a `sys/compat` view past its horizon, a blind
//! one, and a view that changes between the decision of a request and the
//! router's own check of its write.
//!
//! The servers here run the real HTTP and gRPC ingest listeners over a policy
//! whose clock the test sets. `tests/delta_ingest_e2e.rs` and
//! `tests/delta_ingest_otap_e2e.rs` cover the states a started server reaches
//! at once.

#![allow(clippy::expect_used)]

#[path = "../tests/support/delta_ingest.rs"]
mod delta_ingest;
#[cfg(feature = "otap")]
#[path = "../tests/support/delta_ingest_otap.rs"]
mod delta_ingest_otap;

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::time::Duration;

use delta_ingest::{
    Answer, Cumulative, Delta, NOT_ACTIVE, NS_PER_SEC, TENANT, Transport, activate_rseg_8, base_s,
    compat_keys, exponential_histogram, export_over, gauge, histogram, init_at_rseg_7, metric,
    request, stored_series, sum,
};
use futures::FutureExt;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::metrics_service_server::MetricsServiceServer;
use opentelemetry_proto::tonic::metrics::v1::metric::Data;
use opentelemetry_proto::tonic::metrics::v1::{
    ExponentialHistogram, Gauge, Histogram, Metric, Sum, Summary,
};
use parking_lot::Mutex;
use ravel_catalog::compat::COMPAT_VIEW_HORIZON_NS;
use ravel_catalog::{AbsentPolicy, CompatClock, CompatView, validate_or_adopt};
use ravel_ingest::{
    AdmissionLimits, IngestByteBudget, IngestByteBudgetLimit, IngestCompatPolicy, IngestConfig,
    IngestRouter, PendingAckBudget, SystemClock,
};
use ravel_ipcrypt::rules::TenantRules;
use ravel_object_store::ObjectStoreBackend;
use ravel_object_store::memory::MemoryStore;
use ravel_otlp::{DeltaGate, DeltaRefusalCause, IngestLimits, Rejection, TemporalityCause};
use ravel_segment::ValueKind;
use ravel_types::{Signal, TenantId};

use crate::ingest::holds_delta_point;
use crate::ingest_admission::{GrpcIngestAdmissionLayer, GrpcIngestServices};
use crate::otlp_grpc::GrpcMetricsService;
use crate::otlp_http::{GatewayState, tests::state_with_pending_ack};

/// The `SCALAR` kinds and counts of [`mixed`]'s cumulative points.
const CUMULATIVE_PART: [(ValueKind, u64); 1] = [(ValueKind::Scalar, 2)];
const WHOLE: [(ValueKind, u64); 2] = [(ValueKind::Scalar, 2), (ValueKind::DeltaScalar, 2)];
#[cfg(feature = "otap")]
const DELTA_PART: [(ValueKind, u64); 1] = [(ValueKind::DeltaScalar, 2)];

type Action = Box<dyn FnOnce() + Send>;

/// The policy's clock. Each admission check of the metrics router reads it
/// once, so a test places a change between two of them by the count of reads.
struct ScriptedClock {
    now: Arc<AtomicI64>,
    reads: AtomicUsize,
    /// What to do before the read of this number, counted from 0.
    at: Mutex<Option<(usize, Action)>>,
}

impl CompatClock for ScriptedClock {
    fn now_unix_ns(&self) -> i64 {
        let read = self.reads.fetch_add(1, Ordering::SeqCst);
        let due = self.at.lock().take_if(|(number, _)| *number == read);
        if let Some((_, action)) = due {
            action();
        }
        self.now.load(Ordering::SeqCst)
    }
}

/// The view's clock: the same instant, with no reads counted.
struct ViewClock(Arc<AtomicI64>);

impl CompatClock for ViewClock {
    fn now_unix_ns(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }
}

/// A gateway with its HTTP and gRPC ingest listeners, over a store whose
/// `sys/compat` names `rseg` 7 or 8.
struct Rig {
    store: Arc<dyn ObjectStoreBackend>,
    now: Arc<AtomicI64>,
    clock: Arc<ScriptedClock>,
    view: CompatView,
    state: Arc<GatewayState>,
    http: SocketAddr,
    grpc: SocketAddr,
}

impl Rig {
    /// The view has not read `sys/compat` yet.
    async fn unread(active: u16) -> Rig {
        Rig::unread_with(active, IngestLimits::default()).await
    }

    async fn unread_with(active: u16, limits: IngestLimits) -> Rig {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        init_at_rseg_7(store.as_ref()).await;
        if active == 8 {
            activate_rseg_8(store.as_ref()).await;
        }
        let start_ns = base_s() * NS_PER_SEC;
        validate_or_adopt(
            store.as_ref(),
            &TenantId::new(TENANT).hash(),
            Signal::Metrics,
            1,
            start_ns,
            AbsentPolicy::CreateFromConfig,
        )
        .await
        .expect("provision");
        let now = Arc::new(AtomicI64::new(start_ns));
        let clock = Arc::new(ScriptedClock {
            now: now.clone(),
            reads: AtomicUsize::new(0),
            at: Mutex::new(None),
        });
        let view = CompatView::new(
            store.clone(),
            compat_keys(),
            Arc::new(ViewClock(now.clone())),
        );

        let pending_ack = Arc::new(PendingAckBudget::new(0));
        let budget = IngestByteBudget::shared(IngestByteBudgetLimit::Unlimited);
        let mut state = Arc::into_inner(state_with_pending_ack(
            store.clone(),
            AdmissionLimits::default(),
            budget.clone(),
            pending_ack.clone(),
        ))
        .expect("the fixture's state is not shared yet");
        state.ingest.limits = limits;
        state.ingest.router = Arc::new(
            IngestRouter::new(
                IngestConfig {
                    shard_count: 1,
                    max_flush_delay: Duration::from_millis(50),
                    flush_tick: Duration::from_millis(10),
                    ..IngestConfig::default()
                },
                store.clone(),
                Signal::Metrics,
                Arc::new(SystemClock),
                pending_ack.clone(),
            )
            .with_budget(budget)
            .with_compat_policy(Some(Arc::new(IngestCompatPolicy::new(
                view.clone(),
                clock.clone(),
            ))))
            .expect("no publish bound"),
        );
        let state = Arc::new(state);
        let (http, grpc) = serve(state.clone(), pending_ack).await;
        Rig {
            store,
            now,
            clock,
            view,
            state,
            http,
            grpc,
        }
    }

    /// The view has just read `sys/compat`.
    async fn fresh(active: u16) -> Rig {
        let rig = Rig::unread(active).await;
        rig.refresh().await;
        rig
    }

    async fn refresh(&self) {
        self.view.refresh().await.expect("read sys/compat");
    }

    /// Move the clock to where the last read is no longer good.
    fn let_the_view_go_stale(&self) {
        self.now.fetch_add(COMPAT_VIEW_HORIZON_NS, Ordering::SeqCst);
    }

    /// Run `action` inside the next request, before the router's check of this
    /// number: 0 and 1 are the two of the gate's decision, 2 and 3 those of the
    /// write, the last for a write with delta points only.
    fn before_check(&self, number: usize, action: impl FnOnce() + Send + 'static) {
        self.clock.reads.store(0, Ordering::SeqCst);
        *self.clock.at.lock() = Some((number, Box::new(action)));
    }

    /// Whether the action of [`Self::before_check`] has run.
    fn action_ran(&self) -> bool {
        self.clock.at.lock().is_none()
    }

    async fn export(
        &self,
        transport: Transport,
        mode: &'static str,
        metrics: Vec<Metric>,
    ) -> Answer {
        export_over(
            transport,
            self.http,
            Some(self.grpc),
            mode,
            request(metrics),
        )
        .await
    }

    /// The version and series of every data object, with nothing left in a
    /// buffer.
    async fn stored(&self) -> Vec<(u16, Vec<(ValueKind, u64)>)> {
        self.state.ingest.router.flush_all().await;
        stored_series(self.store.as_ref()).await
    }

    /// The points counted as rejected, every reason but the clock's.
    fn rejected(&self) -> u64 {
        self.state
            .ingest
            .normalize_metrics
            .snapshot()
            .iter()
            .map(|row| row.skew_total + row.structural_total + row.resolved_label_bytes_total)
            .sum()
    }
}

/// Serve `state` on an HTTP and a gRPC listener until the test's runtime ends.
async fn serve(
    state: Arc<GatewayState>,
    pending_ack: Arc<PendingAckBudget>,
) -> (SocketAddr, SocketAddr) {
    let http = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let http_addr = http.local_addr().expect("local addr");
    let app = crate::otlp_http::router(state.clone());
    tokio::spawn(async move { axum::serve(http, app).await.expect("HTTP listener serves") });

    let server = tonic::transport::Server::builder()
        .layer(crate::wire_byte_count::WireByteCountLayer)
        .layer(GrpcIngestAdmissionLayer::new(
            state.ingest_concurrency.clone(),
            state.tenant_resolver.clone(),
            GrpcIngestServices {
                otlp: true,
                otap: cfg!(feature = "otap"),
            },
            pending_ack,
            state.default_ingest_mode,
            state.strict_flush_policy,
        ))
        .add_service(MetricsServiceServer::new(GrpcMetricsService::new(
            state.clone(),
        )));
    #[cfg(feature = "otap")]
    let server = server.add_service(
        ravel_otap::proto::experimental::arrow::v1::arrow_metrics_service_server::ArrowMetricsServiceServer::new(
            crate::otap_grpc::GrpcArrowMetricsService::new(
                state,
                crate::config::DEFAULT_OTAP_MAX_DECODED_BATCH_BYTES,
            ),
        ),
    );
    let grpc = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let grpc_addr = grpc.local_addr().expect("local addr");
    tokio::spawn(async move {
        server
            .serve_with_incoming(tonic::transport::server::TcpIncoming::from(grpc))
            .await
            .expect("gRPC listener serves");
    });
    (http_addr, grpc_addr)
}

/// Two delta points of one Sum.
fn only_delta() -> Vec<Metric> {
    let t = base_s();
    vec![sum("requests", Delta, &[(t, 3.0), (t + 10, 5.0)])]
}

/// Two cumulative points and the two of [`only_delta`].
fn mixed() -> Vec<Metric> {
    let mut metrics = only_cumulative();
    metrics.extend(only_delta());
    metrics
}

fn only_cumulative() -> Vec<Metric> {
    let t = base_s();
    vec![sum("total", Cumulative, &[(t, 100.0), (t + 10, 130.0)])]
}

const TRANSPORTS: [Transport; 2] = [Transport::Http, Transport::Grpc];
const MODES: [&str; 2] = ["strict", "buffered"];

/// The batches of [`only_delta`] and [`mixed`] over OTAP.
#[cfg(feature = "otap")]
fn otap_batches() -> [ravel_otap::proto::experimental::arrow::v1::BatchArrowRecords; 2] {
    use delta_ingest_otap::{CUMULATIVE, DELTA, batch, sum};
    let t = base_s();
    let delta = || sum("requests", DELTA, &[(t, 3.0), (t + 10, 5.0)]);
    let total = sum("total", CUMULATIVE, &[(t, 100.0), (t + 10, 130.0)]);
    [batch(&[delta()], &[]), batch(&[total, delta()], &[])]
}

/// Every request with delta points is refused with a retryable status on every
/// transport in both modes, and nothing of it is stored or counted as rejected.
async fn assert_delta_is_not_decided(rig: &Rig) {
    for mode in MODES {
        for transport in TRANSPORTS {
            for metrics in [only_delta(), mixed()] {
                rig.export(transport, mode, metrics)
                    .await
                    .assert_view_stale();
            }
        }
        #[cfg(feature = "otap")]
        for batch in otap_batches() {
            delta_ingest_otap::assert_view_stale(
                &delta_ingest_otap::send(rig.grpc, mode, batch).await,
            );
        }
    }
    assert_eq!(rig.stored().await, []);
    assert_eq!(rig.rejected(), 0);
}

/// A view past its horizon is no answer about the active version, whichever
/// one it last read: a request with delta points is refused retryably, as the
/// router refuses every write in that state. Once the view is fresh the retry
/// gets the answer of the version it names.
#[tokio::test]
async fn a_stale_view_refuses_a_delta_request_until_it_is_fresh() {
    for active in [7, 8] {
        let rig = Rig::fresh(active).await;
        rig.let_the_view_go_stale();
        assert_delta_is_not_decided(&rig).await;
        rig.export(Transport::Http, "strict", only_cumulative())
            .await
            .assert_view_stale();

        rig.refresh().await;
        for transport in TRANSPORTS {
            let answer = rig.export(transport, "strict", mixed()).await;
            if active == 7 {
                answer.assert_rejected(2, NOT_ACTIVE);
            } else {
                answer.assert_accepted();
            }
        }
        let want = if active == 7 {
            vec![(7, CUMULATIVE_PART.to_vec()); 2]
        } else {
            vec![(8, WHOLE.to_vec()); 2]
        };
        assert_eq!(rig.stored().await, want);
        #[cfg(feature = "otap")]
        {
            let [delta, _] = otap_batches();
            let status = delta_ingest_otap::send(rig.grpc, "strict", delta).await;
            delta_ingest_otap::assert_ok(&status);
            let stored = rig.stored().await;
            if active == 7 {
                assert_eq!(stored.len(), 2, "nothing more is stored");
            } else {
                assert_eq!(stored.len(), 3);
                assert!(stored.contains(&(8, DELTA_PART.to_vec())), "{stored:?}");
            }
        }
    }
}

/// A view that never read `sys/compat`, in a process that found no evidence of
/// an activation, writes cumulative points at the baseline. That baseline says
/// nothing about delta points: a request that holds some is refused retryably,
/// its cumulative points with it, until the view has read.
#[tokio::test]
async fn a_blind_view_stores_cumulative_points_and_refuses_a_delta_request() {
    let rig = Rig::unread(8).await;
    assert_delta_is_not_decided(&rig).await;
    for transport in TRANSPORTS {
        rig.export(transport, "strict", only_cumulative())
            .await
            .assert_accepted();
    }
    let blind = vec![(7, CUMULATIVE_PART.to_vec()); 2];
    assert_eq!(rig.stored().await, blind);

    rig.refresh().await;
    for transport in TRANSPORTS {
        rig.export(transport, "strict", mixed())
            .await
            .assert_accepted();
    }
    let mut want = blind;
    want.extend([(8, WHOLE.to_vec()), (8, WHOLE.to_vec())]);
    let mut stored = rig.stored().await;
    stored.sort_by_key(|(version, _)| *version);
    assert_eq!(stored, want);
}

/// The gate was open when the request was decided and the view is stale by a
/// later check: the decision's second one, or either of the write's. The
/// request is refused whole with a retryable status, and the retry is stored.
#[tokio::test]
async fn a_view_that_goes_stale_inside_a_request_refuses_it_whole() {
    for check in 1..=3 {
        for transport in TRANSPORTS {
            for (mode, metrics) in [("strict", only_delta()), ("buffered", mixed())] {
                let rig = Rig::fresh(8).await;
                let now = rig.now.clone();
                rig.before_check(check, move || {
                    now.fetch_add(COMPAT_VIEW_HORIZON_NS, Ordering::SeqCst);
                });
                rig.export(transport, mode, metrics)
                    .await
                    .assert_view_stale();
                assert!(rig.action_ran(), "check {check} was made");
                assert_eq!(rig.stored().await, []);
                assert_eq!(rig.rejected(), 0);

                rig.refresh().await;
                rig.export(transport, "strict", mixed())
                    .await
                    .assert_accepted();
                assert_eq!(rig.stored().await, [(8, WHOLE.to_vec())]);
            }
        }
    }
}

/// A request whose decision met a stale view ends there. Going on would let a
/// refresh that lands before the write name the version 7, and the router would
/// then refuse the whole request for good, its cumulative points with it.
#[tokio::test]
async fn a_request_decided_on_a_stale_view_does_not_reach_the_write() {
    for transport in TRANSPORTS {
        for mode in MODES {
            let rig = Rig::fresh(7).await;
            rig.let_the_view_go_stale();
            let view = rig.view.clone();
            rig.before_check(1, move || {
                view.refresh()
                    .now_or_never()
                    .expect("a MemoryStore read does not wait")
                    .expect("read sys/compat");
            });
            rig.export(transport, mode, mixed())
                .await
                .assert_view_stale();
            assert!(!rig.action_ran(), "the request made one check");
            assert_eq!(rig.stored().await, []);
        }
    }
}

/// `rseg` 8 is activated after a request was decided at 7. Its delta points
/// keep the permanent rejection its answer names, its cumulative points are
/// stored under the version now active, and the next request is stored whole.
#[tokio::test]
async fn an_activation_inside_a_request_leaves_its_decision_standing() {
    for transport in TRANSPORTS {
        let rig = Rig::fresh(7).await;
        activate_rseg_8(rig.store.as_ref()).await;
        let view = rig.view.clone();
        rig.before_check(2, move || {
            view.refresh()
                .now_or_never()
                .expect("a MemoryStore read does not wait")
                .expect("read sys/compat");
        });
        rig.export(transport, "strict", mixed())
            .await
            .assert_rejected(2, NOT_ACTIVE);
        assert!(rig.action_ran());
        assert_eq!(rig.rejected(), 2);
        assert_eq!(rig.stored().await, [(8, CUMULATIVE_PART.to_vec())]);

        rig.export(transport, "strict", only_delta())
            .await
            .assert_accepted();
        assert_eq!(rig.rejected(), 2);
        assert_eq!(rig.stored().await.len(), 2);
    }
}

/// The view goes stale after a request was decided at 7. Its cumulative points
/// meet the router's retryable refusal, so the whole request does: no partial
/// success names the delta points while the rest is not stored.
#[tokio::test]
async fn a_closed_gate_and_a_stale_write_answer_the_retryable_refusal() {
    for transport in TRANSPORTS {
        let rig = Rig::fresh(7).await;
        let now = rig.now.clone();
        rig.before_check(2, move || {
            now.fetch_add(COMPAT_VIEW_HORIZON_NS, Ordering::SeqCst);
        });
        rig.export(transport, "strict", mixed())
            .await
            .assert_view_stale();
        assert!(rig.action_ran());
        assert_eq!(rig.stored().await, []);
    }
}

/// The label-byte projection and the normalizer of a request see one gate.
/// Under a bound that no delta point fits, an open gate refuses the points for
/// their label bytes, which a projection under a closed gate would not count;
/// a closed gate refuses them for the version, not for bytes no label takes.
#[tokio::test]
async fn projection_and_normalizer_of_a_request_see_one_gate() {
    const BYTES: &str = "request projects to ";
    for (active, cause) in [(7, NOT_ACTIVE), (8, BYTES)] {
        let limits = IngestLimits {
            max_resolved_label_bytes_per_request: 1,
            ..IngestLimits::default()
        };
        let rig = Rig::unread_with(active, limits).await;
        rig.refresh().await;
        for transport in TRANSPORTS {
            let answer = rig.export(transport, "strict", only_delta()).await;
            let partial = answer.partial.as_ref().expect("a partial success");
            assert_eq!(partial.rejected_data_points, 2, "{answer:?}");
            assert!(partial.error_message.starts_with(cause), "{answer:?}");
        }
        #[cfg(feature = "otap")]
        {
            let [delta, _] = otap_batches();
            delta_ingest_otap::assert_ok(&delta_ingest_otap::send(rig.grpc, "strict", delta).await);
        }
        let sent = if cfg!(feature = "otap") { 6 } else { 4 };
        let row = rig.state.ingest.normalize_metrics.snapshot().remove(0);
        let by_bytes = if active == 8 { sent } else { 0 };
        assert_eq!(
            (row.structural_total, row.resolved_label_bytes_total),
            (sent - by_bytes, by_bytes)
        );
        assert_eq!(rig.stored().await, []);
    }
}

/// Whether a closed gate refuses anything in `rejected`.
fn meets_the_gate(rejected: &[Rejection]) -> bool {
    rejected.iter().any(|rejection| {
        matches!(
            rejection,
            Rejection::UnsupportedTemporality {
                cause: TemporalityCause::Delta(_),
                ..
            }
        )
    })
}

fn no_rules() -> Arc<TenantRules> {
    crate::ipcrypt::IpcryptPolicy::disabled()
        .rules_for(&TenantId::new(TENANT))
        .expect("a policy with no rules derives nothing")
}

fn closed() -> IngestLimits {
    IngestLimits {
        delta: DeltaGate::Refuse(DeltaRefusalCause::RsegNotActive { active: 7 }),
        ..IngestLimits::default()
    }
}

/// The gate is decided for exactly the requests whose normalizer asks for it,
/// over every metric type and temporality value, points or none. A request it
/// missed would be refused under the default gate, which is closed.
#[test]
fn the_gate_is_decided_for_exactly_the_requests_that_meet_it() {
    let t = base_s();
    let mut met = 0;
    for temporality in [-1, 0, 1, 2, 3] {
        for points in [0, 1] {
            let mut shapes = [
                gauge("m", &[(t, 1.0)]),
                sum("m", Delta, &[(t, 1.0)]),
                histogram("m", Delta, &[(t, [1, 0, 0], 1.0)]),
                exponential_histogram("m", Delta, &[(t, 1, 1.0)]),
                metric("m", Data::Summary(Summary::default())),
                Metric::default(),
            ];
            for shape in &mut shapes {
                match &mut shape.data {
                    Some(Data::Gauge(Gauge { data_points })) => data_points.truncate(points),
                    Some(Data::Sum(Sum {
                        data_points,
                        aggregation_temporality,
                        ..
                    })) => {
                        data_points.truncate(points);
                        *aggregation_temporality = temporality;
                    }
                    Some(Data::Histogram(Histogram {
                        data_points,
                        aggregation_temporality,
                    })) => {
                        data_points.truncate(points);
                        *aggregation_temporality = temporality;
                    }
                    Some(Data::ExponentialHistogram(ExponentialHistogram {
                        data_points,
                        aggregation_temporality,
                    })) => {
                        data_points.truncate(points);
                        *aggregation_temporality = temporality;
                    }
                    Some(Data::Summary(_)) | None => {}
                }
                // Behind a metric that never meets the gate.
                let export: ExportMetricsServiceRequest =
                    request(vec![gauge("first", &[(t, 1.0)]), shape.clone()]);
                let rejected = ravel_otlp::normalize::normalize_metrics(
                    &TenantId::new(TENANT),
                    export.clone(),
                    &closed(),
                    &no_rules(),
                    (t + 1) * NS_PER_SEC,
                )
                .rejected;
                assert_eq!(
                    holds_delta_point(&export),
                    meets_the_gate(&rejected),
                    "{shape:?}"
                );
                met += usize::from(meets_the_gate(&rejected));
            }
        }
    }
    assert_eq!(met, 3, "the three types of temporality 1, with points");
}

/// The same for an OTAP batch: a Sum and a Histogram meet the gate, and an
/// exponential histogram never does, whatever its temporality.
#[cfg(feature = "otap")]
#[test]
fn the_gate_is_decided_for_exactly_the_otap_batches_that_meet_it() {
    use delta_ingest_otap::{
        CUMULATIVE, TemporalityColumn, batch, decoded, exponential_histogram_batch, histogram, sum,
        with_temporality,
    };
    let t = base_s();
    let mut batches = vec![
        exponential_histogram_batch(1),
        with_temporality(
            batch(&[sum("m", CUMULATIVE, &[(t, 1.0)])], &[]),
            TemporalityColumn::Missing,
        ),
    ];
    for temporality in [None, Some(-1), Some(0), Some(1), Some(2), Some(3)] {
        for encoded in [
            batch(&[sum("m", CUMULATIVE, &[(t, 1.0)])], &[]),
            batch(&[], &[histogram("m", CUMULATIVE, &[(t, [1, 0, 0], 1.0)])]),
        ] {
            batches.push(with_temporality(
                encoded,
                TemporalityColumn::Holds(vec![temporality]),
            ));
        }
    }
    let mut met = 0;
    for encoded in batches {
        let decoded = decoded(encoded);
        let rejected = ravel_otap::normalize::normalize_decoded(
            &TenantId::new(TENANT),
            &decoded,
            &closed(),
            &no_rules(),
            (t + 1) * NS_PER_SEC,
        )
        .rejected;
        assert_eq!(
            ravel_otap::normalize::holds_delta_metric(&decoded),
            meets_the_gate(&rejected),
            "{rejected:?}"
        );
        met += usize::from(meets_the_gate(&rejected));
    }
    assert_eq!(met, 2, "a Sum and a Histogram of temporality 1");
}
