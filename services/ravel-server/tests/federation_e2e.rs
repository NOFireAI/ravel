//! Acceptance coverage for the ADR-0071 cross-cluster federation wiring in
//! `ravel-server`.
//!
//! Every test drives the real path: a coordinator [`QueryEngine`] with a
//! [`Federation`] whose remotes are genuine in-process [`FragmentService`] gRPC
//! servers, each over its OWN `MemoryStore`, dialed by the production
//! [`FederationSliceFetcher`] over a real tonic channel. The remote resolves its
//! own snapshot, applies its own erasure, and answers a Resolve-scope request
//! through the same fragment surface an intra-cluster slice hits.
//!
//! Three properties:
//!
//! - `remote_failure_fails_query_by_default`: two servers over separate stores
//!   provisioned for different tenants; the remote is unavailable and its
//!   `skip_unavailable` is false, so the whole query fails typed
//!   ([`QueryError::Federation`]).
//! - `federated_query_marks_skipped_cluster_in_warnings`: with
//!   `skip_unavailable = true`, a down cluster is skipped, named by cluster in
//!   the Prometheus-compatible `warnings`, and the stats block records partial
//!   coverage; the healthy remote's series still merge, and that remote saw ONLY
//!   its operator-configured principal (a recording interceptor captures every
//!   `authorization` it was presented).
//! - `federated_query_merges_remote_series`: both clusters healthy; the merged
//!   result equals the union a single store holding both datasets computes
//!   locally (f64 compared as bits), and a tight `max_bytes_scanned` the
//!   local-only fetch clears trips typed on the combined local+remote frames.
//!
//! Plus the two-local-tenant pair at the end of the file, which is the only
//! coverage here with more than one LOCAL tenant. Everything above uses one
//! canonical tenant on both sides, so nothing above can distinguish a remote
//! reached by the tenant it belongs to from one reached by every tenant:
//!
//! - `an_unmapped_local_tenant_gets_no_remote_series_from_a_query`
//! - `an_unmapped_local_tenant_sees_no_remote_label_namespace`
//!
//! And one test through a real `ravel_server::start` on a keyed bucket, where a
//! tenant known only through durable `sys/auth` queries a remote mapped to it:
//!
//! - `a_durable_only_tenant_queries_a_remote_mapped_to_it`

#![allow(clippy::expect_used, clippy::unwrap_used)]

#[path = "support/refused_addr.rs"]
mod refused_addr;

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;
use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{keys, publish, record};
use ravel_ingest::{Clock, SystemClock};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, PutOptions};
use ravel_promql::{LabelMatcher, MatchOp, Value};
use ravel_query::distrib::proto::series_fetch_server::SeriesFetchServer;
use ravel_query::distrib::{Federation, RemoteCluster};
use ravel_query::http::{StaticBearerTokenResolver, TenantResolver};
use ravel_query::{ByteLimit, EngineConfig, QueryEngine, QueryError};
use ravel_segment::{
    HistogramCounts, HistogramSample, HistogramSpan, HistogramValue, IngestBounds, ResetHint,
    SegmentIdentity, SegmentWriter, SeriesInput, SeriesInputV3, SeriesValues,
};
use ravel_server::config::RemoteClusterConfig;
use ravel_server::distrib::{
    AdmissionClasses, FragmentListenerRole, FragmentMetrics, FragmentService,
};
use ravel_server::query::build_catalog;
use ravel_types::{Label, LabelSet, Sample, SeriesId, Signal, TenantId, TimeRange};
use tokio::sync::oneshot;
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;

const METRIC: &str = "http_requests_total";
/// The operator-configured credential the coordinator presents to a remote. It
/// is baked into the remote's fetcher; no client credential exists on this path.
const OPERATOR_CRED: &str = "operator-east-credential";

const NS_PER_MS: i64 = 1_000_000;
const NS_PER_SEC: i64 = 1_000_000_000;
const NS_PER_MIN: i64 = 60 * NS_PER_SEC;
const NS_PER_HOUR: i64 = 60 * NS_PER_MIN;

fn now_ns() -> i64 {
    i64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after epoch")
            .as_nanos(),
    )
    .expect("now fits i64")
}

/// Publish one real RSEG segment (one series, one sample) for `tenant` under an
/// `instance` label, anchored at `base_ns`. `seq` makes each publish into the
/// same store land on a distinct commit-record key.
async fn publish_series(
    store: &dyn ObjectStoreBackend,
    tenant: &TenantId,
    base_ns: i64,
    instance: &str,
    value: f64,
    seq: u64,
) {
    let tenant_hash = tenant.hash();
    let label_set = LabelSet::new(vec![
        Label {
            name: "__name__".to_string(),
            value: METRIC.to_string(),
        },
        Label {
            name: "instance".to_string(),
            value: instance.to_string(),
        },
    ])
    .expect("valid labels");
    let series = vec![SeriesInput {
        series_id: SeriesId::compute(tenant, METRIC, &label_set).expect("series id"),
        labels: label_set,
        samples: vec![Sample {
            ts_ns: base_ns,
            value,
        }],
    }];

    let writer_id = uuid::Uuid::from_u128(u128::from(seq));
    let identity = SegmentIdentity {
        tenant_hash: tenant_hash.0,
        shard: 0,
        writer_id: writer_id.to_string(),
        writer_epoch: 1,
        writer_seq: seq,
    };
    let written = SegmentWriter::write(
        series,
        identity,
        IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
        },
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
        min_ingest_ts_ns: written.summary.min_event_ts_ns,
        max_ingest_ts_ns: written.summary.max_event_ts_ns,
        segment_format_version: 1,
        created_unix_ns: base_ns + NS_PER_MIN,
        ingest_hour_bucket: u32::try_from(base_ns / NS_PER_HOUR).expect("hour bucket fits u32"),
    })
    .expect("valid commit record");

    let data_key = keys::reconstruct_data_key(&rec).expect("data key");
    store
        .put(&data_key, written.bytes, PutOptions::default())
        .await
        .expect("put data object");
    publish::publish(store, &rec, &RetryPolicy::default())
        .await
        .expect("publish");
}

/// Publish one real native-histogram RSEG segment (one series, one sample) for
/// `tenant` under an `instance` label, anchored at `base_ns`, carrying `sum` as
/// its histogram sum. The metrics sibling of [`publish_series`] for the
/// native-histogram fan-out (ADR-0096); `seq` makes each publish land on a
/// distinct commit-record key.
async fn publish_histogram_series(
    store: &dyn ObjectStoreBackend,
    tenant: &TenantId,
    base_ns: i64,
    instance: &str,
    sum: f64,
    count: u64,
    seq: u64,
) {
    let tenant_hash = tenant.hash();
    let label_set = LabelSet::new(vec![
        Label {
            name: "__name__".to_string(),
            value: METRIC.to_string(),
        },
        Label {
            name: "instance".to_string(),
            value: instance.to_string(),
        },
    ])
    .expect("valid labels");
    let value = HistogramValue {
        scale: 0,
        zero_threshold: 0.0,
        sum: Some(sum),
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
        reset_hint: ResetHint::Unknown,
    };
    let inputs = vec![SeriesInputV3 {
        series_id: SeriesId::compute(tenant, METRIC, &label_set).expect("series id"),
        labels: label_set,
        value_kind: ravel_segment::ValueKind::Histogram,
        values: SeriesValues::Histogram(vec![HistogramSample {
            ts_ns: base_ns,
            value,
        }]),
    }];

    let writer_id = uuid::Uuid::from_u128(u128::from(seq) + 0x1000);
    let identity = SegmentIdentity {
        tenant_hash: tenant_hash.0,
        shard: 0,
        writer_id: writer_id.to_string(),
        writer_epoch: 1,
        writer_seq: seq,
    };
    let written = SegmentWriter::write_histograms(
        inputs,
        identity,
        IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
        },
    )
    .expect("write histogram segment");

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
        min_ingest_ts_ns: written.summary.min_event_ts_ns,
        max_ingest_ts_ns: written.summary.max_event_ts_ns,
        segment_format_version: 1,
        created_unix_ns: base_ns + NS_PER_MIN,
        ingest_hour_bucket: u32::try_from(base_ns / NS_PER_HOUR).expect("hour bucket fits u32"),
    })
    .expect("valid commit record");

    let data_key = keys::reconstruct_data_key(&rec).expect("data key");
    store
        .put(&data_key, written.bytes, PutOptions::default())
        .await
        .expect("put data object");
    publish::publish(store, &rec, &RetryPolicy::default())
        .await
        .expect("publish");
}

/// A running in-process remote cluster: its fragment `SeriesFetch` endpoint, the
/// list of `authorization` principals it has been presented (via a recording
/// interceptor), and a shutdown handle.
struct Remote {
    endpoint: String,
    seen_auth: Arc<Mutex<Vec<String>>>,
    shutdown: Option<oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<()>,
}

impl Remote {
    /// Stop the server and wait for its accept loop to finish, so the port is
    /// closed (and connections refused) on return.
    async fn stop(mut self) {
        if let Some(tx) = self.shutdown.take() {
            let _ = tx.send(());
        }
        let _ = self.task.await;
    }
}

/// Stand up a real `FragmentService` gRPC server over `store`, recording every
/// `authorization` metadata value it is presented. `credential` is the ordinary
/// tenant credential the remote resolves to `tenant` (ADR-0071: a federated
/// resolve-scope request authenticates through the remote's normal tenant
/// resolver, not the shared fragment token, and the tenant comes from the
/// credential, never the wire).
async fn spawn_remote(
    store: Arc<dyn ObjectStoreBackend>,
    credential: &str,
    tenant: &TenantId,
) -> Remote {
    let catalog = build_catalog(
        store.clone(),
        1,
        true,
        0,
        None,
        None,
        None,
        std::time::Duration::from_secs(2),
    )
    .expect("catalog");
    let metrics = Arc::new(FragmentMetrics::new());
    let admission = AdmissionClasses::new(8, 8, metrics.clone());
    let clock: Arc<dyn Clock> = Arc::new(SystemClock);
    let tokens = std::collections::HashMap::from([(credential.to_string(), tenant.clone())]);
    let resolver: Arc<dyn TenantResolver> = Arc::new(StaticBearerTokenResolver::new(tokens));
    // Federation authenticates through the tenant resolver, never a fragment
    // capability, so the capability key list is irrelevant here (a dummy key).
    let service = FragmentService::new(
        Arc::new(vec![[0u8; 32]]),
        resolver,
        admission,
        catalog,
        store,
        None,
        clock,
        metrics,
        Arc::new(ravel_query::GetLimiter::new(8).expect("nonzero permits")),
    )
    .with_role(FragmentListenerRole::PublicFederation);

    let seen_auth = Arc::new(Mutex::new(Vec::<String>::new()));
    let recorder = Arc::clone(&seen_auth);
    let intercept = move |req: tonic::Request<()>| -> Result<tonic::Request<()>, tonic::Status> {
        let auth = req
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("<none>")
            .to_string();
        recorder.lock().push(auth);
        Ok(req)
    };

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind remote");
    let addr = listener.local_addr().expect("remote local addr");
    let (tx, rx) = oneshot::channel::<()>();
    let task = tokio::spawn(async move {
        Server::builder()
            .add_service(SeriesFetchServer::with_interceptor(service, intercept))
            .serve_with_incoming_shutdown(TcpIncoming::from(listener), async {
                let _ = rx.await;
            })
            .await
            .expect("remote serves");
    });

    Remote {
        endpoint: addr.to_string(),
        seen_auth,
        shutdown: Some(tx),
        task,
    }
}

/// An address whose connections are refused, so a remote pointed here is
/// unavailable at query time.
fn dead_endpoint() -> String {
    refused_addr::refused_addr().to_string()
}

/// Build a coordinator-side [`RemoteCluster`] dialed by the production
/// [`FederationSliceFetcher`], carrying `credential` as the ONLY principal the
/// remote will see and mapped to `tenant` (`None` = unkeyed, reachable by every
/// local tenant, the shape a single-tenant coordinator writes).
///
/// The mapping is threaded through the real [`RemoteClusterConfig`] and hashed
/// the way `ravel_server::start` hashes it, so a test exercises the production
/// `TenantId` -> `TenantHash` derivation rather than a stand-in.
fn make_remote_cluster(
    name: &str,
    endpoint: &str,
    credential: &str,
    tenant: Option<&TenantId>,
    skip_unavailable: bool,
    soft_timeout: Duration,
) -> RemoteCluster {
    let config = RemoteClusterConfig {
        name: name.to_string(),
        endpoint: endpoint.to_string(),
        credential: credential.to_string(),
        tenant: tenant.cloned(),
        tls: false,
        tls_ca_file: None,
        skip_unavailable,
        soft_timeout,
    };
    let fetcher = ravel_server::distrib::FederationSliceFetcher::connect(&config)
        .expect("federation client connects lazily");
    RemoteCluster {
        name: name.to_string(),
        fetcher: Arc::new(fetcher),
        tenant: config.tenant.as_ref().map(TenantId::hash),
        skip_unavailable,
        soft_timeout,
    }
}

fn label_key(labels: &LabelSet) -> String {
    labels
        .iter()
        .map(|l| format!("{}={}", l.name, l.value))
        .collect::<Vec<_>>()
        .join(",")
}

/// `(label key, value bit pattern)` of an instant vector, sorted. Values are
/// compared as bits so a `-0.0`/NaN divergence cannot pass as equal.
fn vector_bits(value: &Value) -> Vec<(String, u64)> {
    match value {
        Value::Vector(v) => {
            let mut out: Vec<(String, u64)> = v
                .iter()
                .map(|s| (label_key(&s.labels), s.value.to_bits()))
                .collect();
            out.sort();
            out
        }
        other => panic!("expected an instant vector, got {}", other.type_name()),
    }
}

const DEADLINE: Duration = Duration::from_secs(30);

/// A `__name__ == METRIC` matcher, the selector every discovery test resolves.
fn name_matcher() -> LabelMatcher {
    LabelMatcher {
        name: "__name__".to_string(),
        op: MatchOp::Eq,
        value: METRIC.to_string(),
    }
}

/// The sorted `instance` label values of a resolved discovery result. This is
/// what `/api/v1/series` (and, projected onto one label, `/api/v1/labels` and
/// `/api/v1/label/instance/values`) enumerates: a series' identity, not its
/// samples. Sorted so a set comparison is order-independent.
fn instances(series: &[(SeriesId, LabelSet)]) -> Vec<String> {
    let mut out: Vec<String> = series
        .iter()
        .filter_map(|(_, labels)| labels.get("instance").map(str::to_string))
        .collect();
    out.sort();
    out
}

/// Deliverable 1, reachability + union: a federated discovery
/// request (the seam `/api/v1/series` reaches through `resolve_series_with_stats`)
/// returns series from BOTH clusters. The healthy remote's series merge into the
/// local pool exactly as the query path unions them, and a dead cluster under
/// `skip_unavailable = true` degrades to partial coverage with a warning naming
/// only the skipped cluster.
///
/// Flip-line proof for the skipped-cluster warning: `federate_discovery` in
/// crates/ravel-query/src/engine.rs threads `outcome.warnings`/`outcome.partial`
/// out of the `Federation` coordinator and `resolve_series_inner` writes them
/// onto the returned `QueryStats`. Change that thread to drop the federation
/// result -- e.g. `stats.warnings = Vec::new();` in `resolve_series_inner`
/// instead of `stats.warnings = warnings;` -- and the
/// `stats.warnings ... contains("west")` assertion below fails
/// (`assertion failed: ... the skipped discovery cluster must be named`),
/// with `instances == ["east", "local"]` still holding: the union survives, only
/// the partial-coverage signal is lost. That is the non-vacuous proof the
/// warning names the skipped cluster because federation put it there.
#[tokio::test]
async fn federated_series_discovery_returns_union_and_warns_on_skip() {
    let base = now_ns() - 10 * NS_PER_MIN;
    let acme = TenantId::new("acme");

    let local_store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_series(local_store.as_ref(), &acme, base, "local", 1.0, 1).await;

    // Healthy remote "east" over its own store (same canonical tenant, disjoint
    // series identity).
    let east_store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_series(east_store.as_ref(), &acme, base, "east", 2.0, 1).await;
    let east = spawn_remote(east_store, OPERATOR_CRED, &acme).await;

    // A dead cluster "west", skip_unavailable=true.
    let west_endpoint = dead_endpoint();

    let clusters = vec![
        make_remote_cluster(
            "east",
            &east.endpoint,
            OPERATOR_CRED,
            None,
            true,
            Duration::from_secs(5),
        ),
        make_remote_cluster(
            "west",
            &west_endpoint,
            OPERATOR_CRED,
            None,
            true,
            Duration::from_secs(3),
        ),
    ];
    let catalog = build_catalog(
        local_store.clone(),
        1,
        true,
        0,
        None,
        None,
        None,
        std::time::Duration::from_secs(2),
    )
    .expect("catalog");
    let engine = QueryEngine::new(catalog, local_store, EngineConfig::default())
        .with_federation(Arc::new(Federation::new(clusters)));

    let window = TimeRange {
        start_ns: base - NS_PER_HOUR,
        end_ns: now_ns(),
    };
    let (series, stats) = engine
        .resolve_series_with_stats(
            acme.hash(),
            &[name_matcher()],
            window,
            &[],
            now_ns(),
            DEADLINE,
        )
        .await
        .expect("skip_unavailable=true keeps discovery alive past the down cluster");

    // The healthy remote must have been dialed with ONLY the operator principal
    // (no client credential crosses the boundary), checked before the union so a
    // credential-forwarding regression fails on THIS assertion.
    let seen = east.seen_auth.lock().clone();
    assert!(!seen.is_empty(), "the healthy remote must have been dialed");
    assert!(
        seen.iter().all(|a| a == &format!("Bearer {OPERATOR_CRED}")),
        "the remote saw a non-operator principal (client credential leaked \
         across the cluster boundary): {seen:?}"
    );

    // Union: BOTH clusters' series identities appear (local + east). Before this
    // ticket discovery resolved local-only and would return just ["local"].
    assert_eq!(
        instances(&series),
        vec!["east".to_string(), "local".to_string()],
        "federated discovery must union series from both clusters"
    );

    // Partial coverage is surfaced, naming only the skipped cluster.
    assert!(
        stats.partial,
        "a skipped remote must mark discovery coverage partial"
    );
    assert!(
        stats.warnings.iter().any(|w| w.contains("west")),
        "the skipped discovery cluster must be named in warnings: {:?}",
        stats.warnings
    );
    assert!(
        !stats.warnings.iter().any(|w| w.contains("east")),
        "the healthy cluster must not be warned about: {:?}",
        stats.warnings
    );

    east.stop().await;
}

/// Deliverable 1, default half: a federated discovery request fails typed when a
/// remote is unavailable and its `skip_unavailable` is false -- the SAME
/// `skip_unavailable=false` semantics the query path enforces, now on the
/// discovery seam.
#[tokio::test]
async fn federated_series_discovery_fails_without_skip() {
    let base = now_ns() - 10 * NS_PER_MIN;
    let acme = TenantId::new("acme");
    let local_store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_series(local_store.as_ref(), &acme, base, "local", 10.0, 1).await;

    // A remote provisioned then shut down so it is unreachable at query time.
    let remote_store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_series(remote_store.as_ref(), &acme, base, "remote", 20.0, 1).await;
    let remote = spawn_remote(remote_store, OPERATOR_CRED, &acme).await;
    let endpoint = remote.endpoint.clone();
    remote.stop().await;

    let cluster = make_remote_cluster(
        "east",
        &endpoint,
        OPERATOR_CRED,
        None,
        false,
        Duration::from_secs(3),
    );
    let catalog = build_catalog(
        local_store.clone(),
        1,
        true,
        0,
        None,
        None,
        None,
        std::time::Duration::from_secs(2),
    )
    .expect("catalog");
    let engine = QueryEngine::new(catalog, local_store, EngineConfig::default())
        .with_federation(Arc::new(Federation::new(vec![cluster])));

    let window = TimeRange {
        start_ns: base - NS_PER_HOUR,
        end_ns: now_ns(),
    };
    let err = engine
        .resolve_series_with_stats(
            acme.hash(),
            &[name_matcher()],
            window,
            &[],
            now_ns(),
            DEADLINE,
        )
        .await
        .expect_err("an unavailable remote with skip_unavailable=false must fail discovery");
    assert!(
        matches!(err, QueryError::Federation { .. }),
        "expected a typed QueryError::Federation, got {err:?}"
    );
}

/// Deliverable 4, default half: `skip_unavailable = false` fails the whole query
/// typed when a remote is unavailable. The two clusters are provisioned over
/// separate stores for different tenants; the remote is taken down before the
/// query, so it is genuinely unreachable.
#[tokio::test]
async fn remote_failure_fails_query_by_default() {
    let base = now_ns() - 10 * NS_PER_MIN;
    let acme = TenantId::new("acme");
    let local_store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_series(local_store.as_ref(), &acme, base, "local", 10.0, 1).await;

    // A second cluster, independently provisioned for a DIFFERENT tenant over
    // its own store, then shut down so it is unavailable at query time.
    let beta = TenantId::new("beta");
    let remote_store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_series(remote_store.as_ref(), &beta, base, "remote", 20.0, 1).await;
    let remote = spawn_remote(remote_store, OPERATOR_CRED, &beta).await;
    let endpoint = remote.endpoint.clone();
    remote.stop().await;

    let cluster = make_remote_cluster(
        "east",
        &endpoint,
        OPERATOR_CRED,
        None,
        false,
        Duration::from_secs(3),
    );
    let catalog = build_catalog(
        local_store.clone(),
        1,
        true,
        0,
        None,
        None,
        None,
        std::time::Duration::from_secs(2),
    )
    .expect("catalog");
    let engine = QueryEngine::new(catalog, local_store, EngineConfig::default())
        .with_federation(Arc::new(Federation::new(vec![cluster])));

    let err = engine
        .instant_with_stats(
            acme.hash(),
            METRIC,
            (base + NS_PER_MIN) / NS_PER_MS,
            &[],
            now_ns(),
            DEADLINE,
        )
        .await
        .expect_err("an unavailable remote with skip_unavailable=false must fail the query");
    assert!(
        matches!(err, QueryError::Federation { .. }),
        "expected a typed QueryError::Federation, got {err:?}"
    );
}

/// Deliverable 4, skip half + trust boundary: `skip_unavailable = true` skips a
/// down cluster (named in `warnings`, coverage partial), the healthy remote's
/// series still merge, and that remote saw ONLY its operator principal.
#[tokio::test]
async fn federated_query_marks_skipped_cluster_in_warnings() {
    let base = now_ns() - 10 * NS_PER_MIN;
    let acme = TenantId::new("acme");

    let local_store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_series(local_store.as_ref(), &acme, base, "local", 1.0, 1).await;

    // Healthy remote "east" over its own store (same canonical tenant, disjoint
    // series), recording every principal presented to it.
    let east_store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_series(east_store.as_ref(), &acme, base, "east", 2.0, 1).await;
    let east = spawn_remote(east_store, OPERATOR_CRED, &acme).await;

    // A dead cluster "west", also skip_unavailable=true.
    let west_endpoint = dead_endpoint();

    let clusters = vec![
        make_remote_cluster(
            "east",
            &east.endpoint,
            OPERATOR_CRED,
            None,
            true,
            Duration::from_secs(5),
        ),
        make_remote_cluster(
            "west",
            &west_endpoint,
            OPERATOR_CRED,
            None,
            true,
            Duration::from_secs(3),
        ),
    ];
    let catalog = build_catalog(
        local_store.clone(),
        1,
        true,
        0,
        None,
        None,
        None,
        std::time::Duration::from_secs(2),
    )
    .expect("catalog");
    let engine = QueryEngine::new(catalog, local_store, EngineConfig::default())
        .with_federation(Arc::new(Federation::new(clusters)));

    let (value, stats) = engine
        .instant_with_stats(
            acme.hash(),
            METRIC,
            (base + NS_PER_MIN) / NS_PER_MS,
            &[],
            now_ns(),
            DEADLINE,
        )
        .await
        .expect("skip_unavailable=true continues past the down cluster");

    // Trust boundary first, independent of the merge: whatever the outcome, the
    // healthy remote must have been dialed and must have seen ONLY the
    // operator-configured principal. Checked before the merge/warning
    // assertions so a credential-forwarding regression fails on THIS assertion
    // (the flipped-line proof in the task report), not indirectly via the
    // remote's own auth rejecting the wrong token.
    let seen = east.seen_auth.lock().clone();
    assert!(!seen.is_empty(), "the healthy remote must have been dialed");
    assert!(
        seen.iter().all(|a| a == &format!("Bearer {OPERATOR_CRED}")),
        "the remote saw a non-operator principal (client credential leaked \
         across the cluster boundary): {seen:?}"
    );

    assert!(
        stats.partial,
        "a skipped remote must mark the query's coverage partial"
    );
    assert!(
        stats.warnings.iter().any(|w| w.contains("west")),
        "the skipped cluster must be named in warnings: {:?}",
        stats.warnings
    );
    assert!(
        !stats.warnings.iter().any(|w| w.contains("east")),
        "the healthy cluster must not be warned about: {:?}",
        stats.warnings
    );

    let bits = vector_bits(&value);
    assert!(
        bits.iter().any(|(k, _)| k.contains("instance=east")),
        "the healthy remote's series must be merged into the result: {bits:?}"
    );

    east.stop().await;
}

/// Deliverable 2/3 correctness: both clusters healthy, the federated union
/// equals a locally-computed union of both datasets (f64 as bits), and a tight
/// `max_bytes_scanned` the local-only fetch clears trips typed on the combined
/// frames.
#[tokio::test]
async fn federated_query_merges_remote_series() {
    let base = now_ns() - 10 * NS_PER_MIN;
    let acme = TenantId::new("acme");
    let t_ms = (base + NS_PER_MIN) / NS_PER_MS;
    let now = now_ns();

    let local_store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_series(local_store.as_ref(), &acme, base, "local", 10.0, 1).await;
    let remote_store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_series(remote_store.as_ref(), &acme, base, "remote", 20.0, 1).await;
    let remote = spawn_remote(remote_store, OPERATOR_CRED, &acme).await;

    // Oracle: one store holding BOTH datasets, queried with no federation.
    let oracle_store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_series(oracle_store.as_ref(), &acme, base, "local", 10.0, 1).await;
    publish_series(oracle_store.as_ref(), &acme, base, "remote", 20.0, 2).await;
    let oracle_engine = QueryEngine::new(
        build_catalog(
            oracle_store.clone(),
            1,
            true,
            0,
            None,
            None,
            None,
            std::time::Duration::from_secs(2),
        )
        .expect("catalog"),
        oracle_store,
        EngineConfig::default(),
    );
    let (oracle_value, _) = oracle_engine
        .instant_with_stats(acme.hash(), METRIC, t_ms, &[], now, DEADLINE)
        .await
        .expect("oracle query");

    // Federated: local store + one healthy remote.
    let fed_engine = QueryEngine::new(
        build_catalog(
            local_store.clone(),
            1,
            true,
            0,
            None,
            None,
            None,
            std::time::Duration::from_secs(2),
        )
        .expect("catalog"),
        local_store.clone(),
        EngineConfig::default(),
    )
    .with_federation(Arc::new(Federation::new(vec![make_remote_cluster(
        "east",
        &remote.endpoint,
        OPERATOR_CRED,
        None,
        false,
        Duration::from_secs(10),
    )])));
    let (fed_value, fed_stats) = fed_engine
        .instant_with_stats(acme.hash(), METRIC, t_ms, &[], now, DEADLINE)
        .await
        .expect("federated query");

    assert!(
        !fed_stats.partial,
        "both clusters healthy: coverage is complete"
    );
    assert!(
        fed_stats.warnings.is_empty(),
        "no warnings when every remote is healthy"
    );
    assert_eq!(
        vector_bits(&fed_value),
        vector_bits(&oracle_value),
        "the federated union must equal the locally-computed union of both datasets"
    );

    // Budget: the combined frames trip a cap the local-only fetch clears.
    let combined_bytes = fed_stats.accounting.total_s3_bytes();
    let local_engine = QueryEngine::new(
        build_catalog(
            local_store.clone(),
            1,
            true,
            0,
            None,
            None,
            None,
            std::time::Duration::from_secs(2),
        )
        .expect("catalog"),
        local_store.clone(),
        EngineConfig::default(),
    );
    let (_local_value, local_stats) = local_engine
        .instant_with_stats(acme.hash(), METRIC, t_ms, &[], now, DEADLINE)
        .await
        .expect("local-only query");
    let local_bytes = local_stats.accounting.total_s3_bytes();
    assert!(
        local_bytes < combined_bytes,
        "sanity: the remote's frames add scanned bytes ({local_bytes} < {combined_bytes})"
    );

    // A cap the local path clears (cap >= local_bytes) but the combined
    // local+remote total exceeds (cap < combined_bytes).
    let cap = combined_bytes - 1;
    let capped = EngineConfig {
        max_bytes_scanned: ByteLimit::Bounded(cap),
        ..EngineConfig::default()
    };
    let local_capped = QueryEngine::new(
        build_catalog(
            local_store.clone(),
            1,
            true,
            0,
            None,
            None,
            None,
            std::time::Duration::from_secs(2),
        )
        .expect("catalog"),
        local_store.clone(),
        capped,
    );
    local_capped
        .instant_with_stats(acme.hash(), METRIC, t_ms, &[], now, DEADLINE)
        .await
        .expect("the local-only fetch clears the cap");

    let fed_capped = QueryEngine::new(
        build_catalog(
            local_store.clone(),
            1,
            true,
            0,
            None,
            None,
            None,
            std::time::Duration::from_secs(2),
        )
        .expect("catalog"),
        local_store.clone(),
        capped,
    )
    .with_federation(Arc::new(Federation::new(vec![make_remote_cluster(
        "east",
        &remote.endpoint,
        OPERATOR_CRED,
        None,
        false,
        Duration::from_secs(10),
    )])));
    let err = fed_capped
        .instant_with_stats(acme.hash(), METRIC, t_ms, &[], now, DEADLINE)
        .await
        .expect_err("the combined frames must trip the byte budget");
    assert!(
        matches!(err, QueryError::TooManyBytesScanned { .. }),
        "expected a typed QueryError::TooManyBytesScanned on the combined spend, got {err:?}"
    );

    remote.stop().await;
}

/// ADR-0096 acceptance (decision 3 step 4, deliverable 6/7): a healthy remote at
/// the SAME `PROTOCOL_VERSION`, serving real native-histogram series through the
/// real `FragmentService` fragment surface, genuinely contributes its histogram
/// data to the federated merge. The federated result equals a local query over a
/// single store holding BOTH datasets (histogram `sum` compared as bits), and the
/// coverage is complete (not partial, no warning) -- the pre-flip contract where
/// any histogram frame was a skippable coverage gap is gone.
///
/// This replaces the pre-flip `federated_query_skips_histogram_remote_through_real_decode`
/// / `federated_query_histogram_remote_fails_typed_without_skip` pair, which
/// pinned a well-formed histogram frame as a coverage gap. Post-flip a
/// well-formed `HistogramFrame` decodes to real data (the version gate means only
/// a same-version coordinator receives one), so it merges rather than degrading
/// coverage.
///
/// Mutation proof: stubbing `encode_histogram_frame` to omit `records` makes the
/// remote's decoded run length disagree with its timestamps, so the coordinator's
/// `decode_slice_frames` raises `HistogramRunLengthMismatch`; with
/// `skip_unavailable = false` that is a hard `QueryError::Federation` fault and
/// this test's `expect("federated histogram query")` goes RED.
#[tokio::test]
async fn federated_query_merges_remote_histogram_series() {
    let base = now_ns() - 10 * NS_PER_MIN;
    let acme = TenantId::new("acme");
    let t_ms = (base + NS_PER_MIN) / NS_PER_MS;
    let now = now_ns();
    let query = format!("histogram_sum({METRIC})");

    // Local store: one native-histogram series (instance=local, sum=1.0).
    let local_store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_histogram_series(local_store.as_ref(), &acme, base, "local", 1.0, 1, 1).await;

    // Remote store: a disjoint native-histogram series (instance=remote, sum=2.5),
    // served through the real fragment surface at the same PROTOCOL_VERSION.
    let remote_store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_histogram_series(remote_store.as_ref(), &acme, base, "remote", 2.5, 3, 1).await;
    let remote = spawn_remote(remote_store, OPERATOR_CRED, &acme).await;

    // Oracle: one store holding BOTH datasets, queried with no federation.
    let oracle_store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_histogram_series(oracle_store.as_ref(), &acme, base, "local", 1.0, 1, 1).await;
    publish_histogram_series(oracle_store.as_ref(), &acme, base, "remote", 2.5, 3, 2).await;
    let oracle_engine = QueryEngine::new(
        build_catalog(
            oracle_store.clone(),
            1,
            true,
            0,
            None,
            None,
            None,
            std::time::Duration::from_secs(2),
        )
        .expect("catalog"),
        oracle_store,
        EngineConfig::default(),
    );
    let (oracle_value, _) = oracle_engine
        .instant_with_stats(acme.hash(), &query, t_ms, &[], now, DEADLINE)
        .await
        .expect("oracle histogram query");

    // Federated: local store + one healthy histogram-serving remote.
    let fed_engine = QueryEngine::new(
        build_catalog(
            local_store.clone(),
            1,
            true,
            0,
            None,
            None,
            None,
            std::time::Duration::from_secs(2),
        )
        .expect("catalog"),
        local_store.clone(),
        EngineConfig::default(),
    )
    .with_federation(Arc::new(Federation::new(vec![make_remote_cluster(
        "east",
        &remote.endpoint,
        OPERATOR_CRED,
        None,
        false,
        Duration::from_secs(10),
    )])));
    let (fed_value, fed_stats) = fed_engine
        .instant_with_stats(acme.hash(), &query, t_ms, &[], now, DEADLINE)
        .await
        .expect("federated histogram query");

    assert!(
        !fed_stats.partial,
        "a same-version histogram remote is served, not a coverage gap: coverage is complete"
    );
    assert!(
        fed_stats.warnings.is_empty(),
        "no warnings when the histogram remote is healthy: {:?}",
        fed_stats.warnings
    );
    let fed_bits = vector_bits(&fed_value);
    assert_eq!(
        fed_bits,
        vector_bits(&oracle_value),
        "the federated histogram union must equal the locally-computed union of both datasets"
    );
    // Not "two equal empties": the remote's histogram series really merged in.
    assert_eq!(
        fed_bits.len(),
        2,
        "both the local and the remote histogram series must be present: {fed_bits:?}"
    );
    assert!(
        fed_bits.iter().any(|(k, _)| k.contains("instance=remote")),
        "the remote's histogram series must be merged into the result: {fed_bits:?}"
    );

    remote.stop().await;
}

/// The local tenant the remote cluster's credential is mapped to.
const MAPPED_TENANT: &str = "acme";
/// A second local tenant on the same coordinator, mapped to no remote.
const UNMAPPED_TENANT: &str = "beta";
/// The `instance` label only the remote cluster's series carries. Its presence
/// in a local tenant's result is the remote tenant's data having crossed to it.
const REMOTE_ONLY_INSTANCE: &str = "remote-east";

/// The exposure, query half: on a coordinator serving two local tenants, a
/// metric selector from the tenant the remote credential is NOT mapped to must
/// return local data only.
///
/// One coordinator holds ONE credential for the remote, and that credential
/// authorizes one tenant's data there, so it belongs to one local tenant.
/// `make_remote_cluster` maps it to `acme`; `beta` shares the coordinator and
/// maps to nothing. The two queries below differ in the tenant and in nothing
/// else: same engine, same federation, same selector, same window.
///
/// Both local tenants hold their own series under the same metric name, so an
/// empty result would not prove isolation (it would prove the query broke). The
/// assertion is on the `instance` label: `beta` sees only `local-beta` and never
/// `remote-east`, while `acme` does see `remote-east`, which is what shows the
/// remote was reachable and answering throughout.
#[tokio::test]
async fn an_unmapped_local_tenant_gets_no_remote_series_from_a_query() {
    let base = now_ns() - 10 * NS_PER_MIN;
    let t_ms = (base + NS_PER_MIN) / NS_PER_MS;
    let now = now_ns();
    let acme = TenantId::new(MAPPED_TENANT);
    let beta = TenantId::new(UNMAPPED_TENANT);

    // One local store serving both local tenants, each with its own series.
    let local_store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_series(local_store.as_ref(), &acme, base, "local-acme", 1.0, 1).await;
    publish_series(local_store.as_ref(), &beta, base, "local-beta", 2.0, 2).await;

    // The remote cluster, over its own store, holding a tenant of its own. The
    // remote resolves that tenant from the presented credential and overwrites
    // the wire tenant with it, so what comes back is the remote tenant's data
    // regardless of which local tenant asked. That is correct on the remote's
    // side; what decides who may ask is the coordinator-side mapping.
    let remote_store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let remote_tenant = TenantId::new("remote-side-tenant");
    publish_series(
        remote_store.as_ref(),
        &remote_tenant,
        base,
        REMOTE_ONLY_INSTANCE,
        3.0,
        1,
    )
    .await;
    let remote = spawn_remote(remote_store, OPERATOR_CRED, &remote_tenant).await;

    let engine = QueryEngine::new(
        build_catalog(
            local_store.clone(),
            1,
            true,
            0,
            None,
            None,
            None,
            std::time::Duration::from_secs(2),
        )
        .expect("catalog"),
        local_store.clone(),
        EngineConfig::default(),
    )
    .with_federation(Arc::new(Federation::new(vec![make_remote_cluster(
        "east",
        &remote.endpoint,
        OPERATOR_CRED,
        Some(&acme),
        false,
        Duration::from_secs(10),
    )])));

    // The mapped tenant first: the remote is reachable, answering, and its
    // series merge. Asserted before the isolation check so a dead remote fails
    // here instead of making that check pass for the wrong reason.
    let (acme_value, acme_stats) = engine
        .instant_with_stats(acme.hash(), METRIC, t_ms, &[], now, DEADLINE)
        .await
        .expect("the mapped tenant's federated query");
    let acme_keys: Vec<String> = vector_bits(&acme_value)
        .into_iter()
        .map(|(k, _)| k)
        .collect();
    assert!(
        acme_keys
            .iter()
            .any(|k| k.contains(&format!("instance={REMOTE_ONLY_INSTANCE}"))),
        "the mapped tenant must receive the remote's series, or this test proves nothing \
         about the unmapped one: {acme_keys:?}"
    );
    assert!(
        !acme_stats.partial,
        "the remote is healthy and mapped: coverage is complete"
    );

    // The unmapped tenant: local data only.
    let (beta_value, beta_stats) = engine
        .instant_with_stats(beta.hash(), METRIC, t_ms, &[], now, DEADLINE)
        .await
        .expect("the unmapped tenant's query is answered locally, not refused");
    let beta_keys: Vec<String> = vector_bits(&beta_value)
        .into_iter()
        .map(|(k, _)| k)
        .collect();
    assert!(
        !beta_keys
            .iter()
            .any(|k| k.contains(&format!("instance={REMOTE_ONLY_INSTANCE}"))),
        "the unmapped local tenant received the remote tenant's series: {beta_keys:?}"
    );
    assert_eq!(
        beta_keys.len(),
        1,
        "the unmapped tenant must still get its own local series, and only that: {beta_keys:?}"
    );
    assert!(
        beta_keys[0].contains("instance=local-beta"),
        "the unmapped tenant's one series must be its own: {beta_keys:?}"
    );

    // Local-only is a COMPLETE answer for a tenant holding no credential for the
    // remote, not partial coverage: a remote outside its query is not missing
    // from it. Marking it partial would degrade every non-federating tenant's
    // response permanently.
    assert!(
        !beta_stats.partial,
        "an unmapped tenant's local-only result is complete, not partial coverage"
    );
    assert!(
        beta_stats.warnings.is_empty(),
        "an unmapped tenant gets no federation warning: {:?}",
        beta_stats.warnings
    );

    // The credential was never presented on the unmapped tenant's behalf:
    // filtering happens before dispatch, so its query dials nothing. Counted as
    // a delta across one more unmapped query, which is independent of how many
    // times the mapped query above dialed.
    let dials_before = remote.seen_auth.lock().len();
    engine
        .instant_with_stats(beta.hash(), METRIC, t_ms, &[], now, DEADLINE)
        .await
        .expect("a second unmapped query");
    assert_eq!(
        remote.seen_auth.lock().len(),
        dials_before,
        "an unmapped tenant's query must not dial the remote at all"
    );

    remote.stop().await;
}

/// The exposure, discovery half: `/api/v1/series`, `/api/v1/labels` and
/// `/api/v1/label/<name>/values` all resolve through
/// `resolve_series_with_stats`, so the remote tenant's label namespace reaches a
/// local tenant through them exactly as its samples do through a query.
///
/// Same two local tenants, same single mapped remote. [`instances`] projects the
/// resolved series onto the `instance` label, which is what
/// `/api/v1/label/instance/values` enumerates and what `/api/v1/series` returns
/// whole; asserting on it covers all three endpoints at the seam they share.
#[tokio::test]
async fn an_unmapped_local_tenant_sees_no_remote_label_namespace() {
    let base = now_ns() - 10 * NS_PER_MIN;
    let now = now_ns();
    let acme = TenantId::new(MAPPED_TENANT);
    let beta = TenantId::new(UNMAPPED_TENANT);

    let local_store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_series(local_store.as_ref(), &acme, base, "local-acme", 1.0, 1).await;
    publish_series(local_store.as_ref(), &beta, base, "local-beta", 2.0, 2).await;

    let remote_store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let remote_tenant = TenantId::new("remote-side-tenant");
    publish_series(
        remote_store.as_ref(),
        &remote_tenant,
        base,
        REMOTE_ONLY_INSTANCE,
        3.0,
        1,
    )
    .await;
    let remote = spawn_remote(remote_store, OPERATOR_CRED, &remote_tenant).await;

    let engine = QueryEngine::new(
        build_catalog(
            local_store.clone(),
            1,
            true,
            0,
            None,
            None,
            None,
            std::time::Duration::from_secs(2),
        )
        .expect("catalog"),
        local_store.clone(),
        EngineConfig::default(),
    )
    .with_federation(Arc::new(Federation::new(vec![make_remote_cluster(
        "east",
        &remote.endpoint,
        OPERATOR_CRED,
        Some(&acme),
        false,
        Duration::from_secs(10),
    )])));

    let window = TimeRange {
        start_ns: base - NS_PER_HOUR,
        end_ns: now_ns(),
    };

    // Mapped tenant first: discovery really does reach the remote, so the
    // unmapped tenant's local-only enumeration below is the mapping and not a
    // dead remote or an unresolved window.
    let (acme_series, _) = engine
        .resolve_series_with_stats(acme.hash(), &[name_matcher()], window, &[], now, DEADLINE)
        .await
        .expect("the mapped tenant's federated discovery");
    assert_eq!(
        instances(&acme_series),
        vec!["local-acme".to_string(), REMOTE_ONLY_INSTANCE.to_string()],
        "the mapped tenant must enumerate the remote's label namespace too"
    );

    let (beta_series, beta_stats) = engine
        .resolve_series_with_stats(beta.hash(), &[name_matcher()], window, &[], now, DEADLINE)
        .await
        .expect("the unmapped tenant's discovery is answered locally, not refused");
    assert_eq!(
        instances(&beta_series),
        vec!["local-beta".to_string()],
        "the unmapped local tenant enumerated the remote tenant's label namespace through the \
         /api/v1/series, /api/v1/labels and /api/v1/label/<name>/values seam"
    );
    assert!(
        !beta_stats.partial,
        "an unmapped tenant's local-only discovery is complete, not partial coverage"
    );
    assert!(
        beta_stats.warnings.is_empty(),
        "an unmapped tenant gets no federation warning on discovery: {:?}",
        beta_stats.warnings
    );

    remote.stop().await;
}

// ---------------------------------------------------------------------------
// Durable sys/auth tenancy (ADR-2708 D1). On a keyed bucket the startup guard
// admits `tenant=<t>` for a tenant known only through sys/auth. This proves that
// newly admitted spelling serves through the real path: `ravel_server::start`
// installs the durable resolver and builds the federation from the same
// `RemoteClusterConfig`, and a query authenticated by a sys/auth-only token
// reaches the remote mapped to its tenant while a static tenant's does not.
// ---------------------------------------------------------------------------

const KEYED_DEPLOYMENT_KEY: [u8; 32] = [0x5au8; 32];
const STATIC_ACME_TOKEN: &str = "static-acme-token";
const DURABLE_BETA_TOKEN: &str = "durable-beta-token";

/// A real `ravel_server::start` on a keyed bucket in `all` mode with one static
/// bearer tenant (`acme`) and the given remote clusters.
async fn start_keyed_coordinator(
    store: Arc<dyn ObjectStoreBackend>,
    remote_clusters: Vec<RemoteClusterConfig>,
) -> ravel_server::Running {
    let tenant_resolver = ravel_server::tenant::build_resolver(
        std::collections::HashMap::from([(
            STATIC_ACME_TOKEN.to_string(),
            TenantId::new(MAPPED_TENANT),
        )]),
        false,
    );
    let config = ravel_server::ServerConfig {
        emit_declared_stat_aggregates: true,
        strict_flush_policy: ravel_server::config::StrictFlushPolicy::Aged,
        default_ingest_mode: ravel_server::config::DefaultIngestMode::Buffered,
        audit_pipeline: Default::default(),
        audit_text: Default::default(),
        query_budgets: Default::default(),
        max_inflight_flushes: 1,
        max_inflight_flushes_per_tenant: None,
        flush_object_backstop_multiple: 4,
        max_queued_flushes: 8,
        adaptive_flush_delay: false,
        max_flush_delay: Duration::from_secs(2),
        max_flush_delay_idle: Duration::from_secs(40),
        min_flush_bytes: 256 * 1024,
        idle_flush_byte_floor: 0,
        mode: ravel_server::Mode::All,
        listen_http: "127.0.0.1:0".parse().expect("valid loopback addr"),
        listen_grpc: "127.0.0.1:0".parse().expect("valid loopback addr"),
        shard_count: 1,
        tenant_resolver,
        mtls_listener: None,
        fold_tenants: Vec::new(),
        fold: ravel_server::FoldTaskConfig {
            enabled: false,
            ..ravel_server::FoldTaskConfig::default()
        },
        maintain: ravel_server::MaintenanceTaskConfig::default(),
        alerting: ravel_server::AlertEvalConfig::default(),
        oidc_refresh: None,
        otap: false,
        otap_max_decoded_batch_bytes: ravel_server::config::DEFAULT_OTAP_MAX_DECODED_BATCH_BYTES,
        metrics_tenant_labels: false,
        limits: ravel_server::LimitsConfig::default(),
        max_ingest_lag: ravel_server::DEFAULT_MAX_INGEST_LAG,
        deployment_key: Some(Box::new(KEYED_DEPLOYMENT_KEY)),
        gc: ravel_maintain::GcConfigValues::maintain_defaults(),
        query_deadline: EngineConfig::default().deadline,
        store_probe_interval: ravel_server::store_probe::DEFAULT_STORE_PROBE_INTERVAL,
        admission_reconcile_interval: ravel_ingest::DEFAULT_ADMISSION_RECONCILE_INTERVAL,
        query_concurrency_limit: ravel_query::QueryConcurrencyLimit::Unlimited,
        max_s3_requests: EngineConfig::default().max_s3_requests,
        scrub_period: Duration::from_secs(7 * 86_400),
        indexed_fields: Default::default(),
        typed_attr_columns: Default::default(),
        parquet_profiles: None,
        disable_cache: false,
        cache_max_bytes: 256 * 1024 * 1024,
        catalog_cache_max_bytes: 256 * 1024 * 1024,
        process_memory_budget_bytes: u64::MAX,
        process_memory_budget_is_fallback: false,
        cache_dir: None,
        catalog_resolve_concurrency: None,
        cpu_gate_permits: Default::default(),
        ingest_hold: Default::default(),
        max_pending_strict_acks: 8_192,
        ingest_buffer_budget_limit: ravel_server::IngestByteBudgetLimit::Unlimited,
        idle_tenant_state_ttl: Duration::from_secs(3600),
        distrib: None,
        remote_clusters,
        shutdown_timeout: ravel_server::DEFAULT_SHUTDOWN_TIMEOUT,
        drain_settle_interval: Duration::ZERO,
        ingest_concurrency_limit: ravel_server::ingest_concurrency::IngestConcurrencyLimit::Bounded(
            1024,
        ),
    };
    ravel_server::start(
        config,
        store.clone(),
        store.clone(),
        Arc::new(ravel_object_store::StoreMetrics::default()),
        None,
    )
    .await
    .expect("keyed coordinator starts")
}

/// `/api/v1/query` as `token`, returning the sorted `instance` labels of the
/// result vector.
async fn query_instances(
    client: &reqwest::Client,
    base: &str,
    token: &str,
    t_secs: f64,
) -> Vec<String> {
    let resp = client
        .get(format!("{base}/api/v1/query"))
        .header("authorization", format!("Bearer {token}"))
        .query(&[("query", METRIC.to_string()), ("time", t_secs.to_string())])
        .send()
        .await
        .expect("query request");
    let status = resp.status();
    let body: serde_json::Value = resp.json().await.expect("json body");
    assert_eq!(status, 200, "query as {token} must succeed: {body}");
    let mut out: Vec<String> = body["data"]["result"]
        .as_array()
        .expect("result array")
        .iter()
        .filter_map(|s| s["metric"]["instance"].as_str().map(str::to_string))
        .collect();
    out.sort();
    out
}

/// A tenant provisioned only in sys/auth (`beta`, no `--tenant-token`) queries
/// the remote mapped to it with `tenant=beta`, through the resolver chain and
/// federation `ravel_server::start` installs. The static tenant `acme` on the
/// same coordinator gets only its own local series, and its query does not
/// dial the remote.
#[tokio::test]
async fn a_durable_only_tenant_queries_a_remote_mapped_to_it() {
    let base = now_ns() - 10 * NS_PER_MIN;
    let t_secs = ((base + NS_PER_MIN) / NS_PER_MS) as f64 / 1000.0;
    let acme = TenantId::new(MAPPED_TENANT);
    let beta = TenantId::new(UNMAPPED_TENANT);

    let local_store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    publish_series(local_store.as_ref(), &acme, base, "local-acme", 1.0, 1).await;
    publish_series(local_store.as_ref(), &beta, base, "local-beta", 2.0, 2).await;
    ravel_catalog::upsert_token_owned(
        local_store.as_ref(),
        &KEYED_DEPLOYMENT_KEY,
        DURABLE_BETA_TOKEN.as_bytes(),
        UNMAPPED_TENANT,
        Some(ravel_catalog::MANAGED_BY_OPERATOR),
        now_ns(),
    )
    .await
    .expect("seed beta in sys/auth only");

    let remote_store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let remote_tenant = TenantId::new("remote-side-tenant");
    publish_series(
        remote_store.as_ref(),
        &remote_tenant,
        base,
        REMOTE_ONLY_INSTANCE,
        3.0,
        1,
    )
    .await;
    let remote = spawn_remote(remote_store, OPERATOR_CRED, &remote_tenant).await;

    let remote_clusters = vec![RemoteClusterConfig {
        name: "east".to_string(),
        endpoint: remote.endpoint.clone(),
        credential: OPERATOR_CRED.to_string(),
        tenant: Some(beta.clone()),
        tls: false,
        tls_ca_file: None,
        skip_unavailable: false,
        soft_timeout: Duration::from_secs(10),
    }];
    // The startup guard main.rs runs, with what main.rs passes for this
    // configuration: beta is in no --tenant-token, so only durable auth admits it.
    ravel_server::ensure_federation_tenant_mapping(
        &remote_clusters,
        &std::collections::HashMap::from([(STATIC_ACME_TOKEN.to_string(), acme.clone())]),
        &[],
        false,
        ravel_server::durable_auth_enabled(ravel_server::Mode::All, true),
        &ravel_server::config::AuthResolverSettings::default(),
    )
    .expect("a mapping to a durable-only tenant is admitted on a keyed bucket");

    let running = start_keyed_coordinator(local_store, remote_clusters).await;
    let base_url = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();

    assert_eq!(
        query_instances(&client, &base_url, DURABLE_BETA_TOKEN, t_secs).await,
        vec!["local-beta".to_string(), REMOTE_ONLY_INSTANCE.to_string()],
        "the durable-only tenant must get its local series plus the mapped remote's"
    );
    let seen = remote.seen_auth.lock().clone();
    assert!(
        seen.iter().all(|a| a == &format!("Bearer {OPERATOR_CRED}")),
        "the remote sees only the operator credential: {seen:?}"
    );

    let dials_before = seen.len();
    assert!(dials_before > 0, "beta's query must have dialed the remote");
    assert_eq!(
        query_instances(&client, &base_url, STATIC_ACME_TOKEN, t_secs).await,
        vec!["local-acme".to_string()],
        "the static tenant is not mapped to the remote and must get local data only"
    );
    assert_eq!(
        remote.seen_auth.lock().len(),
        dials_before,
        "the static tenant's query must not dial the remote"
    );

    running.shutdown().await.expect("clean shutdown");
    remote.stop().await;
}
