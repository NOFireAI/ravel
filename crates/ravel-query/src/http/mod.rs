//! Prometheus-compatible HTTP API, exported as a plain axum `Router`
//! (docs/query-engine.md "HTTP API"). Library only: binding a listener and
//! wiring this into a service is left to the caller.

mod compat;
mod error;
mod handlers;
pub(crate) mod json;
mod metadata_cache;
mod params;
mod receipt;
pub mod service;
pub mod tenant;

use std::sync::Arc;

use axum::Router;
use axum::routing::get;
use ravel_maintain::{NoopQueryAuditSink, QueryAuditSink};
use ravel_types::accounting::{NoopQueryCostRecorder, QueryCostRecorder};

pub use error::{
    ApiError, MSG_AUDIT_UNAVAILABLE, MSG_CORRUPT, MSG_UNAVAILABLE, MSG_UNSATISFIABLE,
    QueryErrorResponse,
};
pub use handlers::include_log_metric_names;
pub use metadata_cache::{
    MetadataCache, MetadataCacheConfig, MetadataCacheCounters, MetadataRecord, MetadataSnapshot,
};
pub use service::{
    InstantEvaluation, InstantOutcome, InstantRequest, LabelValuesOutcome, LabelsOutcome,
    LiveUsage, MSG_CONCURRENCY, MetadataOutcome, MetadataRequest, NoopQueryUsageSink,
    QueryControls, QueryUsageSink, RangeOutcome, RangeRequest, UsageGuard, UsageStatus,
    audit_instant_evaluation, audit_subject, partial_refusal_message,
};
pub use tenant::{
    AuthError, DevHeaderTenantResolver, MtlsResolver, OidcError, OidcJwksCache, OidcResolver,
    StaticBearerTokenResolver, TenantResolver,
};

use crate::{
    NoopQueryDiagnosticSink, QueryAdmissionController, QueryConcurrencyLimit, QueryDiagnosticSink,
    QueryEngine,
};

const ONE_HOUR_NS: i64 = 60 * 60 * 1_000_000_000;

/// Shared state for every route: the query engine, the tenant resolution
/// strategy, and the per-query cost recorder. There is no `Default`: callers
/// must pick a `TenantResolver` explicitly (default-deny, docs/query-engine.md).
///
/// Construct with [`AppState::new`], which defaults the cost recorder to the
/// no-op, so a caller that mounts the router without a `/metrics` aggregator,
/// and every test, needs no recorder of its own. A deployment attaches a real
/// one with [`AppState::with_cost_recorder`].
#[derive(Clone)]
pub struct AppState {
    pub engine: Arc<QueryEngine>,
    pub tenant_resolver: Arc<dyn TenantResolver>,
    /// Records each completed query's cost (its accounting snapshot and its
    /// pre-execution estimate) into a process aggregate exported at `/metrics`
    /// (ADR-0044 section 4). Defaults to
    /// [`NoopQueryCostRecorder`]; a deployment sets the real aggregator so the
    /// Prometheus-shaped read paths fold into `/metrics` like the SQL path
    /// does.
    pub cost_recorder: Arc<dyn QueryCostRecorder>,
    /// The fleet-global query concurrency ceiling (ADR-0061 decision 2). Every
    /// Prometheus-shaped handler acquires a [`crate::QueryPermit`] from this
    /// before doing any resolve or GET, and is rejected if admitting one more
    /// query would exceed this process's reconciled fleet threshold. Defaults to
    /// an [`QueryConcurrencyLimit::Unlimited`] controller in [`AppState::new`],
    /// so a caller that mounts the router without a ceiling (and every test)
    /// behaves exactly as before this mechanism existed; a deployment attaches
    /// the one shared controller with [`AppState::with_query_admission`].
    pub query_admission: Arc<QueryAdmissionController>,
    /// The evidential audit sink every query surface submits one
    /// [`AuditEvent`](ravel_maintain::AuditEvent) through before releasing its
    /// response (ADR-0062 §2a). Submission awaits the
    /// event's durability, so a completed handler's response is released only
    /// after its audit record is durable (or, in best-effort mode, after the
    /// pipeline decided to release it anyway). Defaults to
    /// [`NoopQueryAuditSink`] in [`AppState::new`], so a caller that mounts the
    /// router without an audit pipeline (and every test) runs unaudited exactly
    /// as before this seam existed; a deployment attaches the one shared
    /// pipeline with [`AppState::with_audit_sink`].
    pub audit_sink: Arc<dyn QueryAuditSink>,
    /// The per-process, per-tenant metric metadata cache backing
    /// `/api/v1/metadata` (ADR-0085 decision 1 read path). Defaults to `None` in
    /// [`AppState::new`]: when it is absent the endpoint keeps its pre-ADR
    /// behavior exactly (a `200` with an empty `data` object), so every existing
    /// caller and `ravel-server`'s [`AppState::new`] call site are unaffected. A
    /// deployment attaches a cache built from its object store with
    /// [`AppState::with_metadata_cache`], at which point the endpoint serves that
    /// process's cached view of each queried tenant's metadata.
    pub metadata_cache: Option<Arc<MetadataCache>>,
    /// The sink each query's usage record is folded into on every exit path,
    /// tagged with how the query ended (ADR-1374 decision 3, item 5). Separate
    /// from [`AppState::cost_recorder`], which only ever sees a query that
    /// produced an answer: this one also sees the cancelled, timed-out, and
    /// failed queries. Defaults to [`NoopQueryUsageSink`] in [`AppState::new`];
    /// a deployment attaches the `/metrics` aggregator with
    /// [`AppState::with_usage_sink`].
    pub usage_sink: Arc<dyn QueryUsageSink>,
    /// The sink each admitted `/api/v1/query` and `/api/v1/query_range`
    /// request hands its one diagnostic record to, on success, error,
    /// deadline and a dropped future alike (ADR-4802 decision 1). Defaults to
    /// [`NoopQueryDiagnosticSink`] in [`AppState::new`]; a deployment attaches
    /// its own with [`AppState::with_diagnostic_sink`].
    pub diagnostic_sink: Arc<dyn QueryDiagnosticSink>,
}

impl AppState {
    /// State with the given engine and resolver, a no-op cost recorder, and an
    /// unlimited (never-rejecting) query concurrency controller.
    pub fn new(engine: Arc<QueryEngine>, tenant_resolver: Arc<dyn TenantResolver>) -> Self {
        AppState {
            engine,
            tenant_resolver,
            cost_recorder: Arc::new(NoopQueryCostRecorder),
            query_admission: QueryAdmissionController::shared(QueryConcurrencyLimit::Unlimited),
            audit_sink: Arc::new(NoopQueryAuditSink),
            metadata_cache: None,
            usage_sink: Arc::new(NoopQueryUsageSink),
            diagnostic_sink: Arc::new(NoopQueryDiagnosticSink),
        }
    }

    /// Set the sink each PromQL query's diagnostic record is handed to.
    /// Returns `self` so it chains off [`AppState::new`].
    pub fn with_diagnostic_sink(mut self, diagnostic_sink: Arc<dyn QueryDiagnosticSink>) -> Self {
        self.diagnostic_sink = diagnostic_sink;
        self
    }

    /// The [`QueryControls`] every handler runs its query through: the one
    /// admission controller, cost recorder, usage sink, and audit sink this
    /// state carries. Handlers parse and encode; the controls do everything
    /// between.
    pub fn controls(&self) -> QueryControls {
        QueryControls {
            admission: Arc::clone(&self.query_admission),
            cost_recorder: Arc::clone(&self.cost_recorder),
            usage_sink: Arc::clone(&self.usage_sink),
            audit_sink: Arc::clone(&self.audit_sink),
            requested_budgets: None,
        }
    }

    /// Set the sink each query's usage record is folded into on every exit
    /// path (ADR-1374 decision 3, item 5). Returns `self` so it chains off
    /// [`AppState::new`].
    pub fn with_usage_sink(mut self, usage_sink: Arc<dyn QueryUsageSink>) -> Self {
        self.usage_sink = usage_sink;
        self
    }

    /// Set the recorder every completed query folds its cost into. Returns
    /// `self` so it chains off [`AppState::new`].
    pub fn with_cost_recorder(mut self, cost_recorder: Arc<dyn QueryCostRecorder>) -> Self {
        self.cost_recorder = cost_recorder;
        self
    }

    /// Set the shared fleet-global query concurrency controller (ADR-0061
    /// decision 2). Returns `self` so it chains off [`AppState::new`]. A
    /// deployment passes the one controller instance shared with the SQL and
    /// Flight SQL surfaces, so the process holds a single honest in-flight count
    /// across every query transport.
    pub fn with_query_admission(mut self, query_admission: Arc<QueryAdmissionController>) -> Self {
        self.query_admission = query_admission;
        self
    }

    /// Set the evidential audit sink every query surface submits one event
    /// through and awaits durability on before responding (ADR-0062 §2a).
    /// Returns `self` so it chains off [`AppState::new`]. A deployment passes
    /// the one shared [`AuditPipeline`](ravel_maintain::AuditPipeline) instance
    /// so every read surface's audit trail lands through one seam.
    pub fn with_audit_sink(mut self, audit_sink: Arc<dyn QueryAuditSink>) -> Self {
        self.audit_sink = audit_sink;
        self
    }

    /// Attach the per-process metric metadata cache that backs
    /// `/api/v1/metadata` (ADR-0085 decision 1). Returns `self` so it chains off
    /// [`AppState::new`]. Without this the endpoint serves the pre-ADR empty
    /// object; with it, a request carrying a resolvable tenant credential gets
    /// that tenant's cached metadata, and a request with no resolvable tenant
    /// still gets the empty object (the endpoint never `401`s, ADR-0085 read
    /// path). A deployment builds the cache from the same object store the query
    /// engine reads and passes it here.
    pub fn with_metadata_cache(mut self, metadata_cache: Arc<MetadataCache>) -> Self {
        self.metadata_cache = Some(metadata_cache);
        self
    }
}

/// Builds the Prometheus-compatible query API router. The caller is
/// responsible for binding a listener, adding middleware (tracing,
/// compression, timeouts), and nesting this under whatever path prefix
/// their service uses.
pub fn router(state: AppState) -> Router {
    // The compatibility routes are now stateful: `/api/v1/metadata` reads
    // `AppState` to reach the metadata cache and the tenant resolver (ADR-0085
    // read path). `buildinfo` still ignores state. Build the compat router with
    // its own clone of `state`, merged so every service mounting this router
    // serves them without extra wiring of its own.
    let compat = compat::router(state.clone());
    Router::new()
        .route("/api/v1/query", get(handlers::query).post(handlers::query))
        .route(
            "/api/v1/query_range",
            get(handlers::query_range).post(handlers::query_range),
        )
        .route("/api/v1/labels", get(handlers::labels))
        .route("/api/v1/label/{name}/values", get(handlers::label_values))
        .route(
            "/api/v1/series",
            get(handlers::series).post(handlers::series),
        )
        .with_state(state)
        .merge(compat)
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used, clippy::too_many_arguments)]
mod tests {
    //! Endpoint-level reachability proof for native-histogram range results:
    //! a real RSEG v5 segment carrying histogram samples is published to a
    //! `MemoryStore`, queried through the production axum router via
    //! `tower::ServiceExt::oneshot`, and the rendered `histograms` field is
    //! asserted in full. A unit test on the encoder alone cannot show that a
    //! range request actually reaches it; this does.
    //!
    //! The per-phase cost split (issue #935) is proven the same way: a scalar
    //! segment is published, queried through the same router, and every phase's
    //! every figure is asserted at the exact value the fixture produces, on both
    //! endpoints that render a stats block.
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    use axum::Router;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use ravel_catalog::{Catalog, CatalogConfig};
    use ravel_commit::publish::RetryPolicy;
    use ravel_commit::record::NewCommitRecord;
    use ravel_commit::{keys, publish, record};
    use ravel_cpu_gate::MonotonicClock;
    use ravel_maintain::QueryAuditSink;
    use ravel_object_store::fault::{FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault};
    use ravel_object_store::instrument::{InstrumentedStore, StoreMetrics, StoreOp};
    use ravel_object_store::memory::MemoryStore;
    use ravel_object_store::{
        Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta,
        ObjectStoreBackend, PageToken, PutOptions, PutOutcome, StoreError,
    };
    use ravel_object_store::{ForTask, StoreTask};
    use ravel_segment::{
        HistogramCounts, HistogramSample, HistogramSpan, HistogramValue, IngestBounds, ResetHint,
        SegmentIdentity, SegmentWriter, SeriesInput, SeriesInputV3, SeriesValues, WrittenSegment,
    };
    use ravel_types::accounting::{
        CostEstimate, QueryAccountingSnapshot, QueryCostRecorder, QueryWorkloadClass,
    };
    use ravel_types::{Label, LabelSet, Sample, SeriesId, Signal, TenantHash, TenantId};
    use serde_json::Value as JsonValue;
    use tower::ServiceExt;
    use uuid::Uuid;

    use super::{AppState, StaticBearerTokenResolver, router};
    use crate::timings::TestClock;
    use crate::{EngineConfig, QueryEngine};

    const NS_PER_SEC: i64 = 1_000_000_000;
    const NS_PER_MIN: i64 = 60 * NS_PER_SEC;
    const NS_PER_HOUR: i64 = 60 * NS_PER_MIN;

    fn now_ns() -> i64 {
        let dur = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after epoch");
        let secs = i64::try_from(dur.as_secs()).expect("seconds fit i64");
        secs * NS_PER_SEC
    }

    /// The native histogram both samples carry: total count 9 (zero_count 4,
    /// one positive bucket count 2, one negative bucket count 3), sum 4.5. With
    /// `scale = 0` the positive span at offset 1 is the bucket `(1, 2]`, the
    /// negative span at offset 1 is `(-2, -1]`, and `zero_threshold = 0.5`
    /// makes the zero bucket `(-0.5, 0.5]`. Matches the instant-path element in
    /// `json::tests::instant_vector_renders_native_histogram_element`, so both
    /// endpoints are proven to render the same shape.
    fn histogram_value() -> HistogramValue {
        HistogramValue {
            scale: 0,
            zero_threshold: 0.5,
            sum: Some(4.5),
            custom_values: None,
            positive_spans: vec![HistogramSpan {
                offset: 1,
                length: 1,
            }],
            negative_spans: vec![HistogramSpan {
                offset: 1,
                length: 1,
            }],
            counts: HistogramCounts::Int {
                zero_count: 4,
                count: 9,
                positive: vec![2],
                negative: vec![3],
            },
            reset_hint: ResetHint::Unknown,
        }
    }

    /// One phase's expected rendered figures, named rather than positional so a
    /// row of eleven numbers cannot be read against the wrong field.
    struct ExpectedPhase {
        phase: &'static str,
        gets: u64,
        wire_bytes: u64,
        lists: u64,
        hits: u64,
        misses: u64,
        cache_bytes: u64,
        decompressed: u64,
        reused: u64,
        opened: u64,
        matched: u64,
    }

    /// Publishes one RSEG segment carrying a single scalar series with two
    /// samples (at `now - 4min` and `now - 2min`) and returns a router serving
    /// it, plus the tenant's bearer token. The per-phase cost of a query over
    /// this fixture is deterministic: one segment, one series, one shard, so
    /// every phase's request count is a fixed number the caller can name.
    async fn scalar_fixture_router(tenant: &str, metric: &str, now: i64) -> Router {
        let store = Arc::new(MemoryStore::new());
        let tenant_id = TenantId::new(tenant.to_string());
        let tenant_hash = tenant_id.hash();
        let hour_bucket = u32::try_from(now / NS_PER_HOUR).expect("hour bucket");

        let labels = LabelSet::new(vec![Label {
            name: "__name__".to_string(),
            value: metric.to_string(),
        }])
        .expect("valid labels");
        let series_id = SeriesId::compute(&tenant_id, metric, &labels).expect("series id");
        let series = vec![SeriesInput {
            series_id,
            labels,
            samples: vec![
                Sample {
                    ts_ns: now - 4 * NS_PER_MIN,
                    value: 1.0,
                },
                Sample {
                    ts_ns: now - 2 * NS_PER_MIN,
                    value: 2.0,
                },
            ],
        }];

        let writer_id = Uuid::new_v4();
        let identity = SegmentIdentity {
            tenant_hash: tenant_hash.0,
            shard: 0,
            writer_id: writer_id.to_string(),
            writer_epoch: 1,
            writer_seq: 1,
        };
        let bounds = IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
        };
        let written: WrittenSegment =
            SegmentWriter::write(series, identity, bounds).expect("write segment");

        let new_record = NewCommitRecord {
            tenant_hash,
            signal: Signal::Metrics,
            shard: 0,
            writer_id,
            writer_epoch: 1,
            writer_seq: 1,
            object_size: written.bytes.len() as u64,
            content_hash: written.summary.blake3,
            sample_count: written.summary.sample_count,
            series_count: written.summary.series_count,
            min_event_ts_ns: written.summary.min_event_ts_ns,
            max_event_ts_ns: written.summary.max_event_ts_ns,
            min_ingest_ts_ns: written.summary.min_event_ts_ns,
            max_ingest_ts_ns: written.summary.max_event_ts_ns,
            segment_format_version: 1,
            created_unix_ns: now,
            ingest_hour_bucket: hour_bucket,
        };
        let rec = record::build(new_record).expect("valid commit record");
        let data_key = keys::reconstruct_data_key(&rec).expect("data key");
        let backend: Arc<dyn ObjectStoreBackend> = store.clone();
        publish::put_data_object(backend.as_ref(), &data_key, written.bytes)
            .await
            .expect("put data object");
        publish::publish(backend.as_ref(), &rec, &RetryPolicy::default())
            .await
            .expect("publish");

        let mut tokens = HashMap::new();
        tokens.insert("secret-phases".to_string(), tenant_id);
        let catalog =
            Arc::new(Catalog::new(backend.clone(), CatalogConfig::default()).expect("catalog"));
        let engine = Arc::new(QueryEngine::new(catalog, backend, EngineConfig::default()));
        let state = AppState::new(engine, Arc::new(StaticBearerTokenResolver::new(tokens)));
        router(state)
    }

    async fn get_json(app: Router, uri: &str) -> (StatusCode, JsonValue) {
        let request = Request::builder()
            .method("GET")
            .uri(uri)
            .header("authorization", "Bearer secret-phases")
            .body(Body::empty())
            .expect("build request");
        let response = match app.oneshot(request).await {
            Ok(response) => response,
            Err(never) => match never {},
        };
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body");
        let json: JsonValue = serde_json::from_slice(&body).expect("parse json");
        (status, json)
    }

    #[tokio::test]
    async fn instant_query_endpoint_serves_the_per_phase_cost_split() {
        // Endpoint-level reachability proof for issue #935: the per-phase cost
        // split is not merely renderable, it is what a caller of the production
        // router actually receives on `/api/v1/query`. Every figure is pinned to
        // an exact expected value: over this one-segment, one-series, one-shard
        // fixture each phase's request count is a fixed number.
        let now = (now_ns() / NS_PER_MIN) * NS_PER_MIN;
        let app = scalar_fixture_router("tenant-phases", "bench_gauge", now).await;
        let time = (now - 2 * NS_PER_MIN) / NS_PER_SEC;
        let (status, json) =
            get_json(app, &format!("/api/v1/query?query=bench_gauge&time={time}")).await;
        assert_eq!(status, StatusCode::OK, "body: {json}");
        assert_eq!(json["status"], "success", "body: {json}");
        // The query returned the sample, so the phases below describe a real
        // read and not an empty result that touched nothing.
        assert_eq!(json["data"]["resultType"], "vector", "body: {json}");
        assert_eq!(
            json["data"]["result"][0]["value"],
            serde_json::json!([time, "2"]),
            "body: {json}"
        );

        let stats = &json["data"]["stats"];
        let phases = stats["phases"].as_array().expect("phases array present");
        assert_eq!(phases.len(), 7, "seven phases, body: {json}");
        let names: Vec<&str> = phases
            .iter()
            .map(|p| p["phase"].as_str().expect("phase name"))
            .collect();
        assert_eq!(
            names,
            vec![
                "resolve", "plan", "probe", "scan", "keyIndex", "fetch", "rollup"
            ]
        );

        // Every phase's every figure, at the exact value this fixture produces.
        // What the split buys is visible in these rows and in no pooled total:
        // the two catalog GETs are `resolve` (the commit record, read once and
        // so never cache-served, and the HEAD probe), the segment's one whole-object
        // read is `plan`, and `probe`/`scan` issue no request at all because
        // they are served from the region the plan read already fetched
        // (`reusedRegionBytes`). Wire bytes, cache-served bytes, reused bytes,
        // and decompressed bytes are four different quantities here and the
        // rows keep them apart.
        let want = [
            ExpectedPhase {
                phase: "resolve",
                gets: 2,
                wire_bytes: 288,
                lists: 2,
                hits: 0,
                misses: 2,
                cache_bytes: 0,
                decompressed: 0,
                reused: 0,
                opened: 0,
                matched: 0,
            },
            ExpectedPhase {
                phase: "plan",
                gets: 1,
                wire_bytes: 341,
                lists: 0,
                hits: 0,
                misses: 0,
                cache_bytes: 0,
                decompressed: 0,
                reused: 0,
                opened: 1,
                matched: 0,
            },
            ExpectedPhase {
                phase: "probe",
                gets: 0,
                wire_bytes: 0,
                lists: 0,
                hits: 0,
                misses: 0,
                cache_bytes: 0,
                decompressed: 0,
                reused: 102,
                opened: 0,
                matched: 1,
            },
            ExpectedPhase {
                phase: "scan",
                gets: 0,
                wire_bytes: 0,
                lists: 0,
                hits: 0,
                misses: 0,
                cache_bytes: 0,
                decompressed: 32,
                reused: 25,
                opened: 0,
                matched: 0,
            },
            // `keyIndex`, `fetch` and `rollup` are all zeros on this metrics
            // query; `zip` stops at this array's length, and the names check
            // above already pins their presence and order.
        ];
        for (row, expect) in phases.iter().zip(want) {
            let name = expect.phase;
            assert_eq!(row["phase"], name);
            assert_eq!(row["s3GetRequests"], expect.gets, "{name} s3GetRequests");
            assert_eq!(
                row["s3GetWireBytes"], expect.wire_bytes,
                "{name} s3GetWireBytes"
            );
            assert_eq!(row["s3ListRequests"], expect.lists, "{name} s3ListRequests");
            assert_eq!(row["cacheHits"], expect.hits, "{name} cacheHits");
            assert_eq!(row["cacheMisses"], expect.misses, "{name} cacheMisses");
            assert_eq!(
                row["cacheServedBytes"], expect.cache_bytes,
                "{name} cacheServedBytes"
            );
            assert_eq!(
                row["decompressedOutputBytes"], expect.decompressed,
                "{name} decompressedOutputBytes"
            );
            assert_eq!(
                row["reusedRegionBytes"], expect.reused,
                "{name} reusedRegionBytes"
            );
            assert_eq!(
                row["segmentsOpened"], expect.opened,
                "{name} segmentsOpened"
            );
            assert_eq!(row["seriesMatched"], expect.matched, "{name} seriesMatched");
        }

        // The pooled block a pre-#935 consumer reads is unchanged and is
        // exactly the sum of the rows above: 2 + 1 GETs, 288 + 341 wire bytes.
        assert_eq!(stats["accounting"]["s3GetRequests"], 3);
        assert_eq!(stats["accounting"]["s3GetBytes"], 629);
        assert_eq!(stats["accounting"]["s3ListRequests"], 2);
        assert_eq!(stats["accounting"]["bytesReused"], 127);
        assert_eq!(stats["accounting"]["decompressedBytes"], 32);
        assert_eq!(stats["segmentsFetched"], 1);
    }

    async fn get_raw(app: Router, uri: &str) -> (StatusCode, String) {
        let request = Request::builder()
            .method("GET")
            .uri(uri)
            .header("authorization", "Bearer secret-phases")
            .body(Body::empty())
            .expect("build request");
        let response = match app.oneshot(request).await {
            Ok(response) => response,
            Err(never) => match never {},
        };
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body");
        (
            status,
            String::from_utf8(body.to_vec()).expect("utf-8 body"),
        )
    }

    /// The `stats` members after `dictionaryProbeSwitchedOff` in both bodies
    /// below, as the router rendered them before `stats.timings` existed, plus
    /// the `rollup` entry of `phases` added since.
    macro_rules! stats_before_timings {
        () => {
            concat!(
                r#","stats":{"segmentsFetched":1,"segmentsPruned":0,"segmentsPrunedByLabelIndex":0,"segmentsPrunedBySeriesIndex":0,"segmentsPrunedByDictionary":0,"segmentsProbedTwoStep":0,"dictionaryProbeSwitchedOff":false"#,
                r#","accounting":{"s3GetRequests":3,"s3GetBytes":629,"s3ListRequests":2,"s3ListBytes":0,"s3HeadRequests":0,"s3HeadBytes":0,"cacheHits":0,"cacheMisses":2,"cacheBytes":0,"lateServedBytes":0,"decompressedBytes":32,"segmentsOpened":1,"seriesMatched":1,"bytesReused":127,"peakIntermediateBytes":0,"rawF64Pages":0,"rawF64Bytes":0}"#,
                r#","phases":["#,
                r#"{"phase":"resolve","s3GetRequests":2,"s3GetWireBytes":288,"s3ListRequests":2,"cacheHits":0,"cacheMisses":2,"cacheServedBytes":0,"lateServedBytes":0,"decompressedOutputBytes":0,"reusedRegionBytes":0,"segmentsOpened":0,"seriesMatched":0},"#,
                r#"{"phase":"plan","s3GetRequests":1,"s3GetWireBytes":341,"s3ListRequests":0,"cacheHits":0,"cacheMisses":0,"cacheServedBytes":0,"lateServedBytes":0,"decompressedOutputBytes":0,"reusedRegionBytes":0,"segmentsOpened":1,"seriesMatched":0},"#,
                r#"{"phase":"probe","s3GetRequests":0,"s3GetWireBytes":0,"s3ListRequests":0,"cacheHits":0,"cacheMisses":0,"cacheServedBytes":0,"lateServedBytes":0,"decompressedOutputBytes":0,"reusedRegionBytes":102,"segmentsOpened":0,"seriesMatched":1},"#,
                r#"{"phase":"scan","s3GetRequests":0,"s3GetWireBytes":0,"s3ListRequests":0,"cacheHits":0,"cacheMisses":0,"cacheServedBytes":0,"lateServedBytes":0,"decompressedOutputBytes":32,"reusedRegionBytes":25,"segmentsOpened":0,"seriesMatched":0},"#,
                r#"{"phase":"keyIndex","s3GetRequests":0,"s3GetWireBytes":0,"s3ListRequests":0,"cacheHits":0,"cacheMisses":0,"cacheServedBytes":0,"lateServedBytes":0,"decompressedOutputBytes":0,"reusedRegionBytes":0,"segmentsOpened":0,"seriesMatched":0},"#,
                r#"{"phase":"fetch","s3GetRequests":0,"s3GetWireBytes":0,"s3ListRequests":0,"cacheHits":0,"cacheMisses":0,"cacheServedBytes":0,"lateServedBytes":0,"decompressedOutputBytes":0,"reusedRegionBytes":0,"segmentsOpened":0,"seriesMatched":0},"#,
                r#"{"phase":"rollup","s3GetRequests":0,"s3GetWireBytes":0,"s3ListRequests":0,"cacheHits":0,"cacheMisses":0,"cacheServedBytes":0,"lateServedBytes":0,"decompressedOutputBytes":0,"reusedRegionBytes":0,"segmentsOpened":0,"seriesMatched":0}]"#,
                r#","io":{"dependencyDepth":1,"listPageDepth":2,"serviceBatches":1,"unfoldedSegmentsResolved":1,"unfoldedRecordsServedFromCache":0,"planClass":"exhaustive_scan"}"#,
                r#","estimate":{"estimatedRequests":26747,"estimatedStoreBytes":682,"estimatedDecompressedBytes":134217728,"segments":1,"series":1},"partial":false}},"partial":false}"#,
            )
        };
    }

    /// `/api/v1/query` over [`scalar_fixture_router`] at a fixed time, as the
    /// router served it at the dispatch base of issue #4818.
    const INSTANT_BODY_BEFORE_TIMINGS: &str = concat!(
        r#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"bench_gauge"},"value":[1699999880,"2"]}]"#,
        stats_before_timings!(),
    );

    /// `/api/v1/query_range` over the same fixture, captured the same way.
    const RANGE_BODY_BEFORE_TIMINGS: &str = concat!(
        r#"{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"__name__":"bench_gauge"},"values":[[1699999760,"1"],[1699999820,"1"],[1699999880,"2"]]}]"#,
        stats_before_timings!(),
    );

    /// `body` with its one `,"timings":{...}` member removed, by brace
    /// matching on the raw text. Panics when the member is absent or present
    /// twice.
    fn without_timings_member(body: &str) -> String {
        const MEMBER: &str = r#","timings":{"#;
        let start = body.find(MEMBER).expect("timings member present");
        assert_eq!(
            body.matches(MEMBER).count(),
            1,
            "timings exactly once: {body}"
        );
        let open = start + MEMBER.len() - 1;
        let mut depth = 0usize;
        let mut end = None;
        for (offset, byte) in body.as_bytes()[open..].iter().enumerate() {
            match byte {
                b'{' => depth += 1,
                b'}' => {
                    depth -= 1;
                    if depth == 0 {
                        end = Some(open + offset + 1);
                        break;
                    }
                }
                _ => {}
            }
        }
        let end = end.expect("timings member closes");
        format!("{}{}", &body[..start], &body[end..])
    }

    /// `body` with the digits of its one `estimatedRequests` value replaced
    /// by `N`. The estimate's catalog term counts the hours from the queried
    /// window to the wall-clock now the handler reads, so with a fixed query
    /// time it grows as real time passes.
    fn with_estimated_requests_masked(body: &str) -> String {
        const KEY: &str = r#""estimatedRequests":"#;
        assert_eq!(body.matches(KEY).count(), 1, "one estimate: {body}");
        let start = body.find(KEY).expect("estimate present") + KEY.len();
        let digits = body[start..].bytes().take_while(u8::is_ascii_digit).count();
        assert!(digits > 0, "estimatedRequests is an integer: {body}");
        format!("{}N{}", &body[..start], &body[start + digits..])
    }

    /// Issue #4818: `stats.timings` is additive. Each endpoint's body, with
    /// the one new member removed from its raw text, is byte-identical to
    /// the body the router served before the member existed (apart from
    /// `estimatedRequests`, which moves with the wall clock, masked on both
    /// sides), and the member carries the route, all seven stages, the four
    /// resolve parts and one `phases` member per query phase.
    #[tokio::test]
    async fn timings_block_is_additive_on_both_endpoints() {
        let now = 1_700_000_000 * NS_PER_SEC;
        let time = (now - 2 * NS_PER_MIN) / NS_PER_SEC;
        let start = (now - 4 * NS_PER_MIN) / NS_PER_SEC;
        let cases = [
            (
                format!("/api/v1/query?query=bench_gauge&time={time}"),
                INSTANT_BODY_BEFORE_TIMINGS,
            ),
            (
                format!("/api/v1/query_range?query=bench_gauge&start={start}&end={time}&step=60s"),
                RANGE_BODY_BEFORE_TIMINGS,
            ),
        ];
        for (uri, before) in cases {
            let app = scalar_fixture_router("tenant-timings", "bench_gauge", now).await;
            let (status, body) = get_raw(app, &uri).await;
            assert_eq!(status, StatusCode::OK, "{uri}: {body}");
            let json: JsonValue = serde_json::from_str(&body).expect("parse json");
            let timings = &json["data"]["stats"]["timings"];
            assert_eq!(timings["route"], "local", "{uri}: {body}");
            assert!(timings.get("fallbackReason").is_none(), "{uri}: {body}");
            let stages = timings["stages"].as_object().expect("stages object");
            let mut keys: Vec<&str> = stages.keys().map(String::as_str).collect();
            keys.sort_unstable();
            let mut want = crate::QueryStage::ALL
                .iter()
                .map(|stage| format!("{}Ms", stage.name()))
                .chain(
                    [
                        "resolveGenerationsMs",
                        "resolveListWaveMs",
                        "resolveRecordsMs",
                        "resolveOtherMs",
                    ]
                    .map(String::from),
                )
                .collect::<Vec<_>>();
            want.sort_unstable();
            assert_eq!(keys, want, "{uri}: {body}");
            assert!(
                stages.values().all(JsonValue::is_f64),
                "every stage a number: {body}"
            );
            let phases = timings["phases"].as_object().expect("phases object");
            assert_eq!(
                phases.len(),
                crate::phase_accounting::QueryPhase::ALL.len(),
                "{uri}: {body}"
            );
            assert_eq!(
                with_estimated_requests_masked(&without_timings_member(&body)),
                with_estimated_requests_masked(before),
                "{uri}"
            );
        }
    }

    const STORE_GET_NS: u64 = 7_000_000;
    const STORE_LIST_NS: u64 = 3_000_000;
    const AUDIT_SUBMIT_NS: u64 = 11_000_000;
    const COST_RECORD_NS: u64 = 13_000_000;
    const READ_NS: u64 = TestClock::READ_STEP_NS;
    /// The catalog GETs inside a resolve's LIST wave on these fixtures (its
    /// HEAD lookup); the resolve's other catalog GETs are in its records part,
    /// and its generations part issues none.
    const RESOLVE_LIST_WAVE_GETS: u64 = 1;

    /// A clock only the store moves: a reading returns the current value and
    /// leaves it, so readings add no time and the order in which concurrent
    /// fetches read it cannot change a figure.
    #[derive(Debug, Default)]
    struct StoreClock {
        now: AtomicU64,
        reads: AtomicU64,
    }

    impl MonotonicClock for StoreClock {
        fn now_nanos(&self) -> u64 {
            self.reads.fetch_add(1, Ordering::SeqCst);
            self.now.load(Ordering::SeqCst)
        }
    }

    /// A [`MemoryStore`] that, on every GET and listing, yields once, moves
    /// the test clock and the store clock 7 ms for a GET or 3 ms for a
    /// listing, and yields again, so concurrent fetches interleave on both
    /// sides of the store time. It counts both by key: a key ending in
    /// `.rseg` is a data object, every other key a catalog object.
    struct ClockedStore {
        inner: Arc<dyn ObjectStoreBackend>,
        clock: Arc<TestClock>,
        store_clock: Arc<StoreClock>,
        catalog_gets: AtomicU64,
        data_gets: AtomicU64,
        lists: AtomicU64,
    }

    impl ClockedStore {
        async fn tick(&self, ns: u64) {
            tokio::task::yield_now().await;
            self.clock.advance(ns);
            self.store_clock.now.fetch_add(ns, Ordering::SeqCst);
            tokio::task::yield_now().await;
        }
    }

    #[async_trait::async_trait]
    impl ObjectStoreBackend for ClockedStore {
        async fn put(
            &self,
            key: &str,
            data: bytes::Bytes,
            opts: PutOptions,
        ) -> Result<PutOutcome, StoreError> {
            self.inner.put(key, data, opts).await
        }
        async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
            let counter = if key.ends_with(".rseg") {
                &self.data_gets
            } else {
                &self.catalog_gets
            };
            counter.fetch_add(1, Ordering::SeqCst);
            self.tick(STORE_GET_NS).await;
            self.inner.get(key, range).await
        }
        async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
            self.inner.head(key).await
        }
        async fn list(
            &self,
            prefix: &str,
            page: Option<PageToken>,
        ) -> Result<ListPage, StoreError> {
            self.lists.fetch_add(1, Ordering::SeqCst);
            self.tick(STORE_LIST_NS).await;
            self.inner.list(prefix, page).await
        }
        async fn list_after(
            &self,
            prefix: &str,
            start_after: Option<&str>,
            page: Option<PageToken>,
        ) -> Result<ListPage, StoreError> {
            self.lists.fetch_add(1, Ordering::SeqCst);
            self.tick(STORE_LIST_NS).await;
            self.inner.list_after(prefix, start_after, page).await
        }
        async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
            self.lists.fetch_add(1, Ordering::SeqCst);
            self.tick(STORE_LIST_NS).await;
            self.inner.list_delimited(prefix).await
        }
        async fn delete(&self, key: &str) -> Result<(), StoreError> {
            self.inner.delete(key).await
        }
        fn capabilities(&self) -> Capabilities {
            self.inner.capabilities()
        }
    }

    /// An audit sink whose every submission moves the test clock 11 ms, and
    /// fails when `fails` is set.
    struct ClockedAudit {
        clock: Arc<TestClock>,
        submits: AtomicU64,
        fails: bool,
    }

    #[async_trait::async_trait]
    impl QueryAuditSink for ClockedAudit {
        async fn submit(&self, _event: ravel_maintain::AuditEvent) -> ravel_maintain::Result<()> {
            self.submits.fetch_add(1, Ordering::SeqCst);
            self.clock.advance(AUDIT_SUBMIT_NS);
            if self.fails {
                return Err(ravel_maintain::MaintainError::AuditFlush(
                    "audit store down".to_string(),
                ));
            }
            Ok(())
        }
    }

    /// A diagnostic sink that keeps every record it is handed.
    #[derive(Default)]
    struct CollectingSink {
        records: std::sync::Mutex<Vec<crate::QueryDiagnosticRecord>>,
    }

    impl crate::QueryDiagnosticSink for CollectingSink {
        fn record(&self, record: crate::QueryDiagnosticRecord) {
            // A sink must not panic: the guard may record while unwinding.
            match self.records.lock() {
                Ok(mut records) => records.push(record),
                Err(poisoned) => poisoned.into_inner().push(record),
            }
        }
    }

    impl CollectingSink {
        /// The records handed over since the last call, as JSON.
        fn take(&self) -> Vec<JsonValue> {
            std::mem::take(&mut *self.records.lock().expect("records"))
                .iter()
                .map(crate::QueryDiagnosticRecord::to_json)
                .collect()
        }
    }

    /// A cost recorder whose every record moves the test clock 13 ms. It runs
    /// between the audit stage and the encode stage, outside every stage.
    struct ClockedCostRecorder {
        clock: Arc<TestClock>,
        records: AtomicU64,
    }

    impl QueryCostRecorder for ClockedCostRecorder {
        fn record(
            &self,
            _accounting: &QueryAccountingSnapshot,
            _estimate: &CostEstimate,
            _tenant_hash: TenantHash,
            _workload_class: QueryWorkloadClass,
        ) {
            self.records.fetch_add(1, Ordering::SeqCst);
            self.clock.advance(COST_RECORD_NS);
        }
    }

    struct ClockedFixture {
        app: Router,
        engine: Arc<QueryEngine>,
        tenant_hash: TenantHash,
        clock: Arc<TestClock>,
        store_clock: Arc<StoreClock>,
        store: Arc<ClockedStore>,
        /// Every call the coordinator (but for a fixture with
        /// [`FixtureOptions::faults`]) and the loopback worker issued.
        store_metrics: Arc<StoreMetrics>,
        audit: Arc<ClockedAudit>,
        cost: Arc<ClockedCostRecorder>,
        gate: Option<Arc<ravel_cpu_gate::ReadGate>>,
        /// Each segment's written object size in bytes, in segment order.
        object_sizes: Vec<u64>,
        /// The fault store between the [`ClockedStore`] and its
        /// [`MemoryStore`], when [`FixtureOptions::faults`] asked for one.
        faults: Option<Arc<FaultStore<Arc<MemoryStore>>>>,
        /// Every diagnostic record the router's queries left.
        diagnostics: Arc<CollectingSink>,
        /// Notified once per slice a [`FixtureOptions::hung_slices`] fetcher
        /// starts.
        hung_entered: Arc<tokio::sync::Notify>,
    }

    /// The fault store a [`clocked_fixture_with`] fixture puts between its
    /// [`ClockedStore`] and its [`MemoryStore`].
    #[derive(Debug, Clone, Copy)]
    enum FixtureFaults {
        /// No scripted fault; the test arms its own holds.
        Holds,
        /// Every listing fails with a permanent error.
        FailEveryList,
    }

    /// The shape of a [`clocked_fixture_with`] fixture.
    #[derive(Debug, Clone, Copy)]
    struct FixtureOptions {
        segments: usize,
        /// Series in each segment.
        series: usize,
        /// Samples in each series.
        samples: usize,
        fanout: usize,
        /// A GET limiter of this many permits instead of the engine's own.
        get_permits: Option<usize>,
        /// A read gate whose floors are 0, so every catalog decode is a job.
        gate: bool,
        /// Timings read the [`StoreClock`] instead of the [`TestClock`].
        store_clocked_query: bool,
        /// No whole-object open and a 64-byte footer read, so plan, probe and
        /// scan each issue their own GETs.
        ranged: bool,
        /// Bit-mixed sample values, so every value page stays raw f64 and
        /// the object stays large.
        incompressible: bool,
        /// A [`FaultStore`] between the [`ClockedStore`] and its
        /// [`MemoryStore`].
        faults: Option<FixtureFaults>,
        /// The engine's `max_samples`, when not the default.
        max_samples: Option<usize>,
        /// Every audit submission fails.
        audit_fails: bool,
        /// A distributed context whose every slice answers `TIMEOUT`, with
        /// thresholds that distribute every query.
        stopped_slices: bool,
        /// A distributed context whose every slice never answers, one slice
        /// at a time, with thresholds that distribute every query.
        hung_slices: bool,
        /// A distributed context over one loopback `SeriesFetch` worker on
        /// the fixture's store, stamping first frames on the query's clock,
        /// with thresholds that distribute every query.
        loopback_worker: bool,
        /// A concurrency limit of 0, so admission refuses every query.
        refuse_admission: bool,
    }

    impl FixtureOptions {
        fn new(segments: usize, samples: usize) -> Self {
            FixtureOptions {
                segments,
                series: 1,
                samples,
                fanout: 4,
                get_permits: None,
                gate: false,
                store_clocked_query: false,
                ranged: false,
                incompressible: false,
                faults: None,
                max_samples: None,
                audit_fails: false,
                stopped_slices: false,
                hung_slices: false,
                loopback_worker: false,
                refuse_admission: false,
            }
        }
    }

    /// `segments` L0 segments, each holding one `bench_gauge{seg="<i>"}`
    /// series of `samples` samples 100 ms apart from `now - 4min`, served by
    /// an engine on a [`TestClock`] over a [`ClockedStore`], with
    /// `promql_fetch_fanout` 4 and no read gate. The catalog reads the
    /// [`StoreClock`].
    async fn clocked_fixture(segments: usize, samples: usize, now: i64) -> ClockedFixture {
        clocked_fixture_with(FixtureOptions::new(segments, samples), now).await
    }

    async fn clocked_fixture_with(opts: FixtureOptions, now: i64) -> ClockedFixture {
        let FixtureOptions {
            segments, samples, ..
        } = opts;
        let inner = Arc::new(MemoryStore::new());
        let tenant_id = TenantId::new("tenant-tiling".to_string());
        let tenant_hash = tenant_id.hash();
        let hour_bucket = u32::try_from(now / NS_PER_HOUR).expect("hour bucket");
        let writer_id = Uuid::from_u128(0x4818);
        let backend: Arc<dyn ObjectStoreBackend> = inner.clone();
        let mut object_sizes = Vec::with_capacity(segments);
        for seg in 0..segments {
            let series = (0..opts.series)
                .map(|ser| {
                    let mut labels = vec![
                        Label {
                            name: "__name__".to_string(),
                            value: "bench_gauge".to_string(),
                        },
                        Label {
                            name: "seg".to_string(),
                            value: seg.to_string(),
                        },
                    ];
                    if opts.series > 1 {
                        labels.push(Label {
                            name: "ser".to_string(),
                            value: ser.to_string(),
                        });
                    }
                    let labels = LabelSet::new(labels).expect("valid labels");
                    let series_id =
                        SeriesId::compute(&tenant_id, "bench_gauge", &labels).expect("series id");
                    let samples = (0..samples)
                        .map(|j| Sample {
                            ts_ns: now - 4 * NS_PER_MIN
                                + i64::try_from(j).expect("index") * 100_000_000,
                            value: if opts.incompressible {
                                f64::from_bits(
                                    (ser as u64)
                                        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
                                        .wrapping_add(
                                            (j as u64).wrapping_mul(0xC2B2_AE3D_27D4_EB4F),
                                        ),
                                )
                            } else {
                                j as f64
                            },
                        })
                        .collect();
                    SeriesInput {
                        series_id,
                        labels,
                        samples,
                    }
                })
                .collect::<Vec<_>>();
            let writer_seq = u64::try_from(seg + 1).expect("seq");
            let identity = SegmentIdentity {
                tenant_hash: tenant_hash.0,
                shard: 0,
                writer_id: writer_id.to_string(),
                writer_epoch: 1,
                writer_seq,
            };
            let bounds = IngestBounds {
                min_ingest_ts_ns: 0,
                max_ingest_ts_ns: 0,
            };
            let written = SegmentWriter::write(series, identity, bounds).expect("write segment");
            let rec = record::build(NewCommitRecord {
                tenant_hash,
                signal: Signal::Metrics,
                shard: 0,
                writer_id,
                writer_epoch: 1,
                writer_seq,
                object_size: written.bytes.len() as u64,
                content_hash: written.summary.blake3,
                sample_count: written.summary.sample_count,
                series_count: written.summary.series_count,
                min_event_ts_ns: written.summary.min_event_ts_ns,
                max_event_ts_ns: written.summary.max_event_ts_ns,
                min_ingest_ts_ns: written.summary.min_event_ts_ns,
                max_ingest_ts_ns: written.summary.max_event_ts_ns,
                segment_format_version: 1,
                created_unix_ns: now,
                ingest_hour_bucket: hour_bucket,
            })
            .expect("valid commit record");
            object_sizes.push(written.bytes.len() as u64);
            let data_key = keys::reconstruct_data_key(&rec).expect("data key");
            publish::put_data_object(backend.as_ref(), &data_key, written.bytes)
                .await
                .expect("put data object");
            publish::publish(backend.as_ref(), &rec, &RetryPolicy::default())
                .await
                .expect("publish");
        }

        let clock = Arc::new(TestClock::default());
        let store_clock = Arc::new(StoreClock::default());
        let faults = opts.faults.map(|faults| {
            let plan = match faults {
                FixtureFaults::Holds => FaultPlan::empty(),
                FixtureFaults::FailEveryList => FaultPlan::empty().with_rule(Rule::new(
                    Op::List,
                    ScriptedFault::Permanent("fault: listing refused".into()),
                )),
            };
            Arc::new(FaultStore::new(Arc::clone(&inner), plan))
        });
        let counted = Arc::new(InstrumentedStore::with_clock(
            inner,
            Arc::new(crate::tally_test_support::StillClock),
        ));
        let store_metrics = counted.metrics();
        let worker_store = counted.for_query();
        let below: Arc<dyn ObjectStoreBackend> = match &faults {
            Some(faults) => faults.clone(),
            None => counted.for_query(),
        };
        let store = Arc::new(ClockedStore {
            inner: below,
            clock: Arc::clone(&clock),
            store_clock: Arc::clone(&store_clock),
            catalog_gets: AtomicU64::new(0),
            data_gets: AtomicU64::new(0),
            lists: AtomicU64::new(0),
        });
        let audit = Arc::new(ClockedAudit {
            clock: Arc::clone(&clock),
            submits: AtomicU64::new(0),
            fails: opts.audit_fails,
        });
        let cost = Arc::new(ClockedCostRecorder {
            clock: Arc::clone(&clock),
            records: AtomicU64::new(0),
        });
        let clocked: Arc<dyn ObjectStoreBackend> = store.clone();
        let catalog = Arc::new(
            Catalog::new(clocked.clone(), CatalogConfig::default())
                .expect("catalog")
                .with_monotonic_clock(Arc::clone(&store_clock) as Arc<dyn MonotonicClock>),
        );
        let defaults = EngineConfig::default();
        let config = EngineConfig {
            promql_fetch_fanout: Some(opts.fanout),
            max_samples: opts.max_samples.unwrap_or(defaults.max_samples),
            ..defaults
        };
        let query_clock: Arc<dyn MonotonicClock> = if opts.store_clocked_query {
            Arc::clone(&store_clock) as Arc<dyn MonotonicClock>
        } else {
            Arc::clone(&clock) as Arc<dyn MonotonicClock>
        };
        let mut engine = QueryEngine::new(catalog, clocked, config)
            .with_monotonic_clock(Arc::clone(&query_clock));
        if let Some(permits) = opts.get_permits {
            engine = engine
                .with_get_limiter(Arc::new(crate::GetLimiter::new(permits).expect("limiter")));
        }
        let gate = opts
            .gate
            .then(crate::read_gate_test_support::floor_zero_gate);
        if let Some(gate) = &gate {
            engine = engine.with_read_gate(Arc::clone(gate));
        }
        if opts.ranged {
            engine = engine.with_fetcher_tuning(|fetcher| {
                fetcher.with_whole_object_threshold(0).with_suffix_len(64)
            });
        }
        if opts.stopped_slices {
            engine = engine.with_distributed(Arc::new(crate::distrib::Distributed::new(
                Arc::new(StoppedAtDeadline),
                crate::distrib::partition::DistribThresholds {
                    min_store_bytes: 0,
                    min_segments: 0,
                    max_parallel_slices: 1,
                },
            )));
        }
        let hung_entered = Arc::new(tokio::sync::Notify::new());
        if opts.hung_slices {
            engine = engine.with_distributed(Arc::new(crate::distrib::Distributed::new(
                Arc::new(HungSlices(Arc::clone(&hung_entered))),
                crate::distrib::partition::DistribThresholds {
                    min_store_bytes: 0,
                    min_segments: 0,
                    max_parallel_slices: 1,
                },
            )));
        }
        if opts.loopback_worker {
            engine = engine.with_distributed(Arc::new(crate::distrib::Distributed::new(
                Arc::new(
                    spawn_loopback_worker(worker_store, tenant_hash, opts.ranged)
                        .with_first_frame_clock(Arc::clone(&query_clock)),
                ),
                crate::distrib::partition::DistribThresholds {
                    min_store_bytes: 0,
                    min_segments: 0,
                    max_parallel_slices: 2,
                },
            )));
        }
        let engine = Arc::new(engine);
        let mut tokens = HashMap::new();
        tokens.insert("secret-phases".to_string(), tenant_id);
        let diagnostics = Arc::new(CollectingSink::default());
        let mut state = AppState::new(
            Arc::clone(&engine),
            Arc::new(StaticBearerTokenResolver::new(tokens)),
        )
        .with_audit_sink(audit.clone())
        .with_cost_recorder(cost.clone());
        if opts.refuse_admission {
            // A bounded controller's threshold starts at its cap, so a cap
            // of 0 refuses every query with no reconcile pass.
            state = state.with_query_admission(crate::QueryAdmissionController::shared(
                crate::QueryConcurrencyLimit::Bounded(0),
            ));
        }
        let state = state.with_diagnostic_sink(diagnostics.clone());
        ClockedFixture {
            app: router(state),
            engine,
            tenant_hash,
            clock,
            store_clock,
            store,
            store_metrics,
            audit,
            cost,
            gate,
            object_sizes,
            faults,
            diagnostics,
            hung_entered,
        }
    }

    /// A slice fetcher whose every slice notifies its [`tokio::sync::Notify`]
    /// and then never answers.
    struct HungSlices(Arc<tokio::sync::Notify>);

    #[async_trait::async_trait]
    impl crate::distrib::client::SliceFetcher for HungSlices {
        async fn fetch(
            &self,
            _request: ravel_proto::queryfrag::v1::FetchRequest,
        ) -> Result<crate::distrib::client::SliceResponse, crate::distrib::client::DistribError>
        {
            self.0.notify_one();
            std::future::pending().await
        }
    }

    /// A slice fetcher whose every slice answers `TIMEOUT`, the way a worker
    /// stopped at the query's deadline does (copied from the engine tests'
    /// double of the same name).
    struct StoppedAtDeadline;

    #[async_trait::async_trait]
    impl crate::distrib::client::SliceFetcher for StoppedAtDeadline {
        async fn fetch(
            &self,
            _request: ravel_proto::queryfrag::v1::FetchRequest,
        ) -> Result<crate::distrib::client::SliceResponse, crate::distrib::client::DistribError>
        {
            Ok(crate::distrib::client::SliceResponse {
                scalar: Vec::new(),
                histogram: Vec::new(),
                partials: Vec::new(),
                accounting: QueryAccountingSnapshot::default(),
                stats: crate::fetcher::FetchStats::default(),
                series_returned: 0,
                samples_returned: 0,
                status: ravel_proto::queryfrag::v1::status::Code::Timeout,
                status_message: "stopped at the deadline".to_string(),
                carried_abandoned_spend: false,
                timing: crate::distrib::client::SliceTiming::default(),
            })
        }
    }

    /// Starts a `SeriesFetch` worker on `127.0.0.1:0` that resolves
    /// `tenant_hash`'s metrics slices from their commit records in `store`,
    /// and returns a fetcher connected to it.
    fn spawn_loopback_worker(
        store: Arc<dyn ObjectStoreBackend>,
        tenant_hash: TenantHash,
        ranged: bool,
    ) -> crate::distrib::client::RemoteSliceFetcher {
        let limiter = Arc::new(crate::GetLimiter::new(8).expect("limiter"));
        let resolver = Arc::new(crate::distrib::service::ReconstructingSegmentResolver::new(
            Arc::clone(&store),
            tenant_hash,
            Signal::Metrics,
            Arc::clone(&limiter),
        ));
        let mut fetcher = crate::fetcher::SegmentFetcher::new(store).with_get_limiter(limiter);
        if ranged {
            fetcher = fetcher.with_whole_object_threshold(0).with_suffix_len(64);
        }
        let service =
            crate::distrib::service::SeriesFetchService::new(fetcher, resolver).into_server();
        let incoming =
            tonic::transport::server::TcpIncoming::bind("127.0.0.1:0".parse().expect("addr"))
                .expect("bind");
        let addr = incoming.local_addr().expect("local addr");
        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(service)
                .serve_with_incoming(incoming)
                .await
                .expect("serve");
        });
        let channel = tonic::transport::Channel::from_shared(format!("http://{addr}"))
            .expect("endpoint")
            .connect_lazy();
        crate::distrib::client::RemoteSliceFetcher::new(channel)
    }

    /// Issue #4818 (ADR-4802 decision 1): through the router, a query a
    /// distributed engine fans out to a loopback worker renders
    /// `timings.fanout` on `/api/v1/query` and `/api/v1/query_range`, one
    /// entry per slice, and the success record's `timings.fanout` is the
    /// response's. A local query's block has no `fanout` key, in the
    /// response or the record.
    #[tokio::test]
    async fn fanout_block_on_both_endpoints_and_in_the_record() {
        let now = 1_700_000_000 * NS_PER_SEC;
        let time = (now - 2 * NS_PER_MIN) / NS_PER_SEC;
        let start = (now - 4 * NS_PER_MIN) / NS_PER_SEC;
        let uris = [
            format!("/api/v1/query?query=bench_gauge&time={time}"),
            format!("/api/v1/query_range?query=bench_gauge&start={start}&end={time}&step=60s"),
        ];
        for uri in &uris {
            let fixture = clocked_fixture_with(
                FixtureOptions {
                    loopback_worker: true,
                    ..FixtureOptions::new(2, 10)
                },
                now,
            )
            .await;
            let (status, _, json) = send(&fixture.app, uri, None, true).await;
            assert_eq!(status, StatusCode::OK, "{uri}: {json}");
            let timings = &json["data"]["stats"]["timings"];
            assert_eq!(timings["route"], "fanout", "{uri}: {timings}");
            let fanout = &timings["fanout"];
            let slices = fanout["slices"].as_array().expect("slices");
            assert!(!slices.is_empty(), "{uri}: {fanout}");
            let segments: u64 = slices
                .iter()
                .map(|slice| slice["segments"].as_u64().expect("segments"))
                .sum();
            assert_eq!(segments, 2, "{uri}: every segment in one slice");
            for slice in slices {
                assert_eq!(slice["status"], "ok", "{uri}: {slice}");
                assert_eq!(slice["reported"], true, "{uri}: {slice}");
                assert!(slice["firstFrameMs"].is_f64(), "{uri}: {slice}");
                assert!(slice["worker"].is_null(), "{uri}: {slice}");
            }
            assert_eq!(fanout["slicesOmitted"], 0, "{uri}");
            assert!(fanout["wireUnionMs"].is_f64(), "{uri}: {fanout}");
            let record = one_record(&fixture.diagnostics, uri);
            assert_eq!(record["status"], "ok", "{uri}: {record}");
            assert_eq!(record["timings"]["fanout"], *fanout, "{uri}");

            let local = clocked_fixture(2, 10, now).await;
            let (status, _, json) = send(&local.app, uri, None, true).await;
            assert_eq!(status, StatusCode::OK, "{uri}: {json}");
            let timings = &json["data"]["stats"]["timings"];
            assert_eq!(timings["route"], "local", "{uri}");
            assert!(timings.get("fanout").is_none(), "{uri}: {timings}");
            let record = one_record(&local.diagnostics, uri);
            assert!(record["timings"].get("fanout").is_none(), "{uri}: {record}");
        }
    }

    /// ADR-5559 decision 4: the response of a distributed query shows its
    /// worker's GETs under the phases the worker issued them in, and its
    /// phases plus the record GET line are every store call of the query,
    /// the coordinator's own resolve included.
    #[tokio::test]
    async fn the_response_shows_a_workers_reads_under_their_phases() {
        let now = 1_700_000_000 * NS_PER_SEC;
        let time = (now - 2 * NS_PER_MIN) / NS_PER_SEC;
        let start = (now - 4 * NS_PER_MIN) / NS_PER_SEC;
        for uri in [
            format!("/api/v1/query?query=bench_gauge&time={time}"),
            format!("/api/v1/query_range?query=bench_gauge&start={start}&end={time}&step=60s"),
        ] {
            let fixture = clocked_fixture_with(
                FixtureOptions {
                    loopback_worker: true,
                    ranged: true,
                    ..FixtureOptions::new(2, 10)
                },
                now,
            )
            .await;
            let (status, _, json) = send(&fixture.app, &uri, None, true).await;
            assert_eq!(status, StatusCode::OK, "{uri}: {json}");
            let stats = &json["data"]["stats"];
            assert_eq!(stats["timings"]["route"], "fanout", "{uri}: {stats}");
            let phases = stats["phases"].as_array().expect("phases");
            let figure = |entry: &JsonValue, name: &str| entry[name].as_u64().expect("u64");
            let gets = |name: &str| {
                let entry = phases
                    .iter()
                    .find(|entry| entry["phase"] == name)
                    .unwrap_or_else(|| panic!("{uri}: {name} in {stats}"));
                (
                    figure(entry, "s3GetRequests"),
                    figure(entry, "s3GetWireBytes"),
                )
            };
            let served = |task: StoreTask| {
                let snapshot = fixture.store_metrics.task_snapshot(task);
                let get = snapshot.op(StoreOp::Get);
                (get.calls, get.bytes)
            };

            // The coordinator reads no segment itself, so the data phases
            // are the worker's: per segment two plan GETs (the 64-byte tail
            // and the footer below it), one probe and one scan.
            for (name, task, requests) in [
                ("plan", StoreTask::Plan, 2 * 2),
                ("probe", StoreTask::Probe, 2),
                ("scan", StoreTask::Scan, 2),
            ] {
                assert_eq!(gets(name), served(task), "{uri}: {name}");
                assert_eq!(gets(name).0, requests, "{uri}: {name}");
            }
            assert_eq!(fixture.store.data_gets.load(Ordering::SeqCst), 0, "{uri}");

            // The worker read one commit record per segment. The resolve
            // phase holds the coordinator's own record GETs, and the store
            // saw both as resolve.
            let ledger = &stats["timings"]["fanout"]["ledger"];
            let records = (
                figure(&ledger["recordGets"], "requests"),
                figure(&ledger["recordGets"], "wireBytes"),
            );
            assert_eq!(records.0, 2, "{uri}: {ledger}");
            assert_eq!(
                gets("resolve").0,
                fixture.store.catalog_gets.load(Ordering::SeqCst),
                "{uri}"
            );
            let resolve = served(StoreTask::Resolve);
            assert_eq!(
                (gets("resolve").0 + records.0, gets("resolve").1 + records.1),
                resolve,
                "{uri}"
            );
            for line in [
                "slicesUnreported",
                "slicesRetried",
                "slicesLost",
                "slicesCancelled",
            ] {
                assert_eq!(ledger[line], 0, "{uri}: {line}");
            }

            // Every operation, over the whole query.
            let store = fixture.store_metrics.snapshot();
            let sum = |name: &str| -> u64 { phases.iter().map(|entry| figure(entry, name)).sum() };
            assert_eq!(
                (
                    sum("s3GetRequests") + records.0,
                    sum("s3GetWireBytes") + records.1
                ),
                (store.op(StoreOp::Get).calls, store.op(StoreOp::Get).bytes),
                "{uri}: GET"
            );
            assert_eq!(
                sum("s3ListRequests"),
                store.op(StoreOp::List).calls + store.op(StoreOp::ListDelimited).calls,
                "{uri}: LIST"
            );
            assert!(sum("s3ListRequests") > 0, "{uri}: the resolve lists");
            assert_eq!(store.op(StoreOp::Head).calls, 0, "{uri}: HEAD");
            assert_eq!(stats["accounting"]["s3HeadRequests"], 0, "{uri}: HEAD");
        }
    }

    /// A rendered duration back in integer nanoseconds, after checking it is
    /// exactly the rendering of those nanoseconds.
    fn rendered_ns(timings: &JsonValue, pointer: &str) -> u64 {
        let ms = timings
            .pointer(pointer)
            .and_then(JsonValue::as_f64)
            .unwrap_or_else(|| panic!("{pointer} is a number: {timings}"));
        let ns = (ms * 1_000_000.0).round() as u64;
        assert_eq!(
            ms.to_bits(),
            (ns as f64 / 1_000_000.0).to_bits(),
            "{pointer} renders whole nanoseconds"
        );
        ns
    }

    /// The clock readings a metrics query makes inside its fetch stage on a
    /// [`clocked_fixture`] (whole-object opens, one series per segment, no
    /// read gate): two for the key-index route call, and per segment two for
    /// the plan interval, two for the probe interval, two for the catalog
    /// decode, two for the one scan page batch and two for its one decode
    /// group, plus two per GET (all `timed_gets` of them are plan GETs here).
    fn fetch_stage_reads(segments: u64, timed_gets: u64) -> u64 {
        2 + segments * 10 + 2 * timed_gets
    }

    /// The readings outside the fetch stage: the start, one per stage
    /// transition (admission, resolve, fetch, fold, evaluate, audit, encode,
    /// and the reading that closes audit) and the seal.
    const NON_FETCH_READS: u64 = 10;

    /// Issue #4818 (ADR-4802 decision 1): the seven stages tile the request.
    /// On a clock that moves 1 microsecond per reading and by a fixed step per
    /// store call, audit submission and cost record, every stage is exactly
    /// its readings plus the store and audit time inside it, `other` is the
    /// readings and the cost record outside them, `other` plus the stage sum is
    /// exactly the wall, and the block's `timerReads` is the clock's own count.
    /// That count is 10 plus [`fetch_stage_reads`]: linear in segments and
    /// timed GETs, the same for 10 and 1,000 samples per series. The resolve
    /// split, on a catalog clock only the store moves, sums to at most
    /// `resolveMs`, and each phase's `unionMs` is at most `fetchMs`.
    #[tokio::test]
    async fn timings_tile_the_request() {
        let now = 1_700_000_000 * NS_PER_SEC;
        let time = (now - 2 * NS_PER_MIN) / NS_PER_SEC;
        let start = (now - 4 * NS_PER_MIN) / NS_PER_SEC;
        let uris = [
            format!("/api/v1/query?query=bench_gauge&time={time}"),
            format!("/api/v1/query_range?query=bench_gauge&start={start}&end={time}&step=60s"),
        ];
        let mut timer_reads = Vec::new();
        for (segments, samples) in [(2usize, 10usize), (1, 10), (4, 10), (2, 1_000)] {
            for uri in &uris {
                let fixture = clocked_fixture(segments, samples, now).await;
                let (status, json) = get_json(fixture.app, uri).await;
                assert_eq!(status, StatusCode::OK, "{uri}: {json}");
                let timings = &json["data"]["stats"]["timings"];
                let case = format!("{segments} segments x {samples} samples, {uri}");

                let catalog_gets = fixture.store.catalog_gets.load(Ordering::SeqCst);
                let data_gets = fixture.store.data_gets.load(Ordering::SeqCst);
                let lists = fixture.store.lists.load(Ordering::SeqCst);
                let submits = fixture.audit.submits.load(Ordering::SeqCst);
                let cost_records = fixture.cost.records.load(Ordering::SeqCst);
                assert_eq!(data_gets, segments as u64, "{case}: one GET per segment");
                assert_eq!(submits, 1, "{case}");
                assert_eq!(cost_records, 1, "{case}");

                // Each stage holds its opening reading (the closing reading
                // belongs to the next stage); fetch also holds the phase
                // timers' readings.
                let fetch_reads = fetch_stage_reads(segments as u64, data_gets);
                let want = [
                    ("admission", READ_NS),
                    (
                        "resolve",
                        READ_NS + catalog_gets * STORE_GET_NS + lists * STORE_LIST_NS,
                    ),
                    (
                        "fetch",
                        READ_NS * (1 + fetch_reads) + data_gets * STORE_GET_NS,
                    ),
                    ("fold", READ_NS),
                    ("evaluate", READ_NS),
                    ("audit", READ_NS + submits * AUDIT_SUBMIT_NS),
                    ("encode", READ_NS),
                ];
                let mut stage_sum = 0;
                for (stage, want_ns) in want {
                    let got = rendered_ns(timings, &format!("/stages/{stage}Ms"));
                    assert_eq!(got, want_ns, "{case}: {stage}Ms in {timings}");
                    stage_sum += got;
                }
                let wall = rendered_ns(timings, "/wallMs");
                let other = rendered_ns(timings, "/otherMs");
                assert_eq!(other + stage_sum, wall, "{case}: identity in {timings}");
                // Outside every stage: the handler's first reading, the
                // reading that closes audit, and the cost record after it.
                assert_eq!(
                    other,
                    2 * READ_NS + cost_records * COST_RECORD_NS,
                    "{case}: otherMs in {timings}"
                );

                let reads = timings["timerReads"].as_u64().expect("timerReads");
                assert_eq!(reads, fixture.clock.reads(), "{case}: {timings}");
                assert_eq!(reads, NON_FETCH_READS + fetch_reads, "{case}: {timings}");
                timer_reads.push((segments, samples, reads));

                // The resolve split reads the catalog's clock, which only the
                // store moves: every catalog GET and listing of the resolve
                // falls inside it, and the query clock's own readings do not.
                let resolve_ms = rendered_ns(timings, "/stages/resolveMs");
                let parts = [
                    rendered_ns(timings, "/stages/resolveGenerationsMs"),
                    rendered_ns(timings, "/stages/resolveListWaveMs"),
                    rendered_ns(timings, "/stages/resolveRecordsMs"),
                    rendered_ns(timings, "/stages/resolveOtherMs"),
                ];
                let parts_total: u64 = parts.iter().sum();
                assert_eq!(
                    parts_total,
                    catalog_gets * STORE_GET_NS + lists * STORE_LIST_NS,
                    "{case}: resolve split {parts:?} in {timings}"
                );
                assert!(parts_total <= resolve_ms, "{case}: {timings}");
                assert_eq!(
                    parts,
                    [
                        0,
                        lists * STORE_LIST_NS + RESOLVE_LIST_WAVE_GETS * STORE_GET_NS,
                        (catalog_gets - RESOLVE_LIST_WAVE_GETS) * STORE_GET_NS,
                        0,
                    ],
                    "{case}: resolve split in {timings}"
                );

                // Every plan, probe, scan and keyIndex interval opens and
                // closes inside the fetch stage.
                let fetch_ms = rendered_ns(timings, "/stages/fetchMs");
                for phase in ["plan", "probe", "scan", "keyIndex"] {
                    let union = rendered_ns(timings, &format!("/phases/{phase}/unionMs"));
                    assert!(union <= fetch_ms, "{case}: {phase} in {timings}");
                }
                assert!(
                    rendered_ns(timings, "/phases/plan/busyMs") >= data_gets * STORE_GET_NS,
                    "{case}: every data GET is inside a plan interval: {timings}"
                );

                assert_eq!(timings["route"], "local", "{case}");
                assert_eq!(timings["snapshot"]["l0Segments"], segments, "{case}");
                assert_eq!(timings["snapshot"]["l1Parts"], 0, "{case}");
                assert_eq!(timings["segmentsPredicted"], segments, "{case}");
                assert_eq!(timings["segmentsOpened"], segments, "{case}");
                assert_eq!(timings["seriesFolded"], segments, "{case}");
                assert_eq!(timings["samplesFolded"], segments * samples, "{case}");
            }
        }
        // One GET per segment on these fixtures, so the reads are
        // 12 + 12 x segments on both endpoints, and samples do not move them.
        for (segments, samples, reads) in &timer_reads {
            assert_eq!(
                *reads,
                NON_FETCH_READS + 2 + 12 * *segments as u64,
                "{segments} segments x {samples} samples: {timer_reads:?}"
            );
        }
    }

    /// `/api/v1/query` over `fixture` at `now - 2min`, returning the timings
    /// block.
    async fn timed_instant(fixture: &ClockedFixture, now: i64) -> JsonValue {
        let time = (now - 2 * NS_PER_MIN) / NS_PER_SEC;
        let uri = format!("/api/v1/query?query=bench_gauge&time={time}");
        let (status, json) = get_json(fixture.app.clone(), &uri).await;
        assert_eq!(status, StatusCode::OK, "{json}");
        json["data"]["stats"]["timings"].clone()
    }

    /// `phase`'s four rendered sums in integer nanoseconds, `None` for a
    /// `null`: busy, union, wait, compute.
    fn phase_ns(timings: &JsonValue, phase: &str) -> (u64, u64, Option<u64>, Option<u64>) {
        let nullable = |field: &str| {
            let pointer = format!("/phases/{phase}/{field}");
            match timings.pointer(&pointer) {
                Some(JsonValue::Null) => None,
                Some(_) => Some(rendered_ns(timings, &pointer)),
                None => panic!("{pointer} absent: {timings}"),
            }
        };
        (
            rendered_ns(timings, &format!("/phases/{phase}/busyMs")),
            rendered_ns(timings, &format!("/phases/{phase}/unionMs")),
            nullable("waitMs"),
            nullable("computeMs"),
        )
    }

    /// Catalog decode jobs the fixture's read gate ran, both sites.
    fn catalog_gate_jobs(fixture: &ClockedFixture) -> u64 {
        use crate::read_gate_test_support::site_counts;
        use ravel_cpu_gate::ReadSite;
        let gate = fixture.gate.as_ref().expect("fixture has a read gate");
        let (section, section_inline) = site_counts(gate, ReadSite::SegmentSection);
        let (sparse, sparse_inline) = site_counts(gate, ReadSite::SegmentSparseCatalog);
        assert_eq!(section_inline + sparse_inline, 0, "floor 0: no inline job");
        section + sparse
    }

    /// Issue #4818 (ADR-4802 decision 1): the per-phase sums over concurrent
    /// segments are exact, in legs that keep one clock reader in flight.
    ///
    /// Union and limiter leg: two segments, fan-out 2, a GET limiter of one
    /// permit, no read gate, the query on a clock only the store moves. The
    /// first segment opens its plan interval at 0 and takes the permit; the
    /// second opens its plan interval at 0 and waits for the permit while the
    /// first's GET moves the clock 7 ms. The first closes at 7 ms, the second
    /// gets the permit at 7 ms and closes at 14 ms. Plan busy is the sum of
    /// both intervals (7 + 14 ms), union the wall they cover (14 ms), below
    /// busy, and wait exactly the 7 ms the second GET waited. Probe and scan
    /// issue no GET and move no time.
    ///
    /// Gate leg: one segment, fan-out 1, a floor-0 read gate, the query on
    /// the 1-microsecond-per-reading test clock. The async side is parked
    /// while each catalog decode job runs, so the job's two readings are 1
    /// microsecond apart (probe compute) and the caller's two readings around
    /// the gate call 3 apart (probe wait, 3 - 1 per job).
    #[tokio::test]
    async fn per_phase_sums_over_concurrent_segments_are_exact() {
        let now = 1_700_000_000 * NS_PER_SEC;
        const MS: u64 = 1_000_000;

        let union_leg = clocked_fixture_with(
            FixtureOptions {
                fanout: 2,
                get_permits: Some(1),
                store_clocked_query: true,
                ..FixtureOptions::new(2, 10)
            },
            now,
        )
        .await;
        let timings = timed_instant(&union_leg, now).await;
        assert_eq!(union_leg.store.data_gets.load(Ordering::SeqCst), 2);
        let (busy, union, wait, compute) = phase_ns(&timings, "plan");
        assert_eq!(busy, 7 * MS + 14 * MS, "plan busyMs in {timings}");
        assert_eq!(union, 14 * MS, "plan unionMs in {timings}");
        assert!(union < busy, "{timings}");
        assert_eq!(wait, Some(7 * MS), "plan waitMs in {timings}");
        assert_eq!(compute, None, "plan computeMs in {timings}");
        for (phase, wait, compute) in [
            ("probe", Some(0), Some(0)),
            ("scan", Some(0), Some(0)),
            ("keyIndex", Some(0), None),
            ("fetch", None, None),
            ("rollup", None, None),
        ] {
            assert_eq!(
                phase_ns(&timings, phase),
                (0, 0, wait, compute),
                "{phase} in {timings}"
            );
        }
        assert!(
            union_leg.store_clock.reads.load(Ordering::SeqCst) > 0,
            "the query read the store clock"
        );

        let gate_leg = clocked_fixture_with(
            FixtureOptions {
                fanout: 1,
                gate: true,
                ..FixtureOptions::new(1, 10)
            },
            now,
        )
        .await;
        let timings = timed_instant(&gate_leg, now).await;
        let jobs = catalog_gate_jobs(&gate_leg);
        assert_eq!(jobs, 1, "one catalog decode job");
        // Probe: the interval's two readings around four per job.
        assert_eq!(
            phase_ns(&timings, "probe"),
            (
                READ_NS * (4 * jobs + 1),
                READ_NS * (4 * jobs + 1),
                Some(2 * READ_NS * jobs),
                Some(READ_NS * jobs),
            ),
            "probe in {timings}"
        );
        // Plan: the interval around the GET's two limiter readings and its
        // 7 ms; the uncontended wait is the 1 microsecond between them.
        assert_eq!(
            phase_ns(&timings, "plan"),
            (
                STORE_GET_NS + 3 * READ_NS,
                STORE_GET_NS + 3 * READ_NS,
                Some(READ_NS),
                None,
            ),
            "plan in {timings}"
        );
        // Scan: one page batch around one decode group.
        assert_eq!(
            phase_ns(&timings, "scan"),
            (3 * READ_NS, 3 * READ_NS, Some(0), Some(READ_NS)),
            "scan in {timings}"
        );
        assert_eq!(
            phase_ns(&timings, "keyIndex"),
            (READ_NS, READ_NS, Some(0), None),
            "keyIndex in {timings}"
        );
    }

    /// Issue #4818: the phase timer's GET mirror equals the phase accounting.
    /// On a local query whose plan, probe and scan each issue GETs (no
    /// whole-object open, a 64-byte footer read), the timer's GET count and
    /// wire bytes per phase equal `stats.phases`' `s3GetRequests` and
    /// `s3GetWireBytes`. The key-index leg needs a folded fixture with a
    /// metrics leaf, which this crate's engine tests do not have.
    #[tokio::test]
    async fn phase_gets_match_the_phase_accounting() {
        use crate::phase_accounting::QueryPhase;
        use ravel_types::accounting::AccountedOp;

        let now = 1_700_000_000 * NS_PER_SEC;
        let fixture = clocked_fixture_with(
            FixtureOptions {
                ranged: true,
                ..FixtureOptions::new(2, 10)
            },
            now,
        )
        .await;
        let trace = crate::QueryTrace::start(&fixture.engine);
        let (_value, stats) = fixture
            .engine
            .with_timings(&trace.timings)
            .instant_with_stats(
                fixture.tenant_hash,
                "bench_gauge",
                (now - 2 * NS_PER_MIN) / 1_000_000,
                &[],
                now,
                std::time::Duration::from_secs(60),
            )
            .await
            .expect("query");
        let sealed = trace.timings.seal();
        for phase in [QueryPhase::Plan, QueryPhase::Probe, QueryPhase::Scan] {
            let accounted = stats.phase_accounting.phase(phase);
            let timed = sealed.phase(phase);
            assert!(
                accounted.s3_requests(AccountedOp::Get) > 0,
                "{}: the fixture issues GETs in this phase",
                phase.name()
            );
            assert_eq!(
                timed.gets,
                accounted.s3_requests(AccountedOp::Get),
                "{} GETs",
                phase.name()
            );
            assert_eq!(
                timed.get_wire_bytes,
                accounted.s3_bytes(AccountedOp::Get),
                "{} wire bytes",
                phase.name()
            );
        }
        for phase in [QueryPhase::KeyIndex, QueryPhase::Fetch, QueryPhase::Rollup] {
            assert_eq!(sealed.phase(phase).gets, 0, "{}", phase.name());
        }
    }

    /// Issue #4818 (ADR-4802 decision 1): the probe phase's sums are exact on
    /// the sparse catalog probe. One segment of 4,096 series (the sparse
    /// threshold) with raw f64 pages is above the sparse probe's size floor,
    /// so a value equality takes the dictionary two-step: a present value
    /// runs the dictionary check and the catalog decode, an absent one only
    /// the check, which drops the object.
    ///
    /// On the 1-microsecond-per-reading test clock, with `g` probe GETs and
    /// `j` catalog decode jobs, the probe interval holds two readings per GET
    /// (its limiter wait, 1 microsecond uncontended) and, with a read gate,
    /// four per job (compute 1 microsecond, wait 3 - 1); without one each
    /// decode runs inline as two readings and no wait. Busy time that is
    /// neither wait nor compute is the GETs' store time plus reading steps.
    #[tokio::test]
    async fn probe_sums_on_the_sparse_catalog_probe_are_exact() {
        use crate::fetcher::SPARSE_PROBE_MIN_OBJECT_SIZE;
        use crate::phase_accounting::QueryPhase;
        use crate::read_gate_test_support::site_counts;
        use ravel_cpu_gate::ReadSite;
        use ravel_types::accounting::AccountedOp;

        let now = 1_700_000_000 * NS_PER_SEC;
        let options = |gate: bool| FixtureOptions {
            series: usize::try_from(ravel_segment::V5_SPARSE_THRESHOLD).expect("threshold"),
            fanout: 1,
            ranged: true,
            incompressible: true,
            gate,
            ..FixtureOptions::new(1, 32)
        };
        // (query, series returned, catalog decode jobs on the gated leg)
        let cases = [
            (r#"bench_gauge{ser="absent"}"#, 0usize, 1u64),
            (r#"bench_gauge{ser="2000"}"#, 1, 2),
        ];
        for (query, want_series, want_jobs) in cases {
            for gated in [true, false] {
                let case = format!("{query}, gated {gated}");
                let fixture = clocked_fixture_with(options(gated), now).await;
                let object_size = fixture.object_sizes[0];
                assert!(
                    object_size > SPARSE_PROBE_MIN_OBJECT_SIZE,
                    "{case}: object of {object_size} bytes"
                );
                let trace = crate::QueryTrace::start(&fixture.engine);
                let (value, stats) = fixture
                    .engine
                    .with_timings(&trace.timings)
                    .instant_with_stats(
                        fixture.tenant_hash,
                        query,
                        (now - 2 * NS_PER_MIN) / 1_000_000,
                        &[],
                        now,
                        std::time::Duration::from_secs(60),
                    )
                    .await
                    .expect("query");
                let sealed = trace.timings.seal();
                let ravel_promql::Value::Vector(vector) = value else {
                    panic!("{case}: an instant vector");
                };
                assert_eq!(vector.len(), want_series, "{case}");

                if let Some(gate) = &fixture.gate {
                    assert_eq!(
                        site_counts(gate, ReadSite::SegmentSection),
                        (0, 0),
                        "{case}"
                    );
                    assert_eq!(
                        site_counts(gate, ReadSite::SegmentSparseCatalog),
                        (want_jobs, 0),
                        "{case}"
                    );
                }
                let j = want_jobs;
                let probe = sealed.phase(QueryPhase::Probe);
                let g = probe.gets;
                assert_eq!(
                    g,
                    stats
                        .phase_accounting
                        .phase(QueryPhase::Probe)
                        .s3_requests(AccountedOp::Get),
                    "{case}: probe GETs"
                );
                assert!(g >= 1, "{case}: probe GETs");
                println!(
                    "{case}: object {object_size} bytes, g {g}, j {j}, probe {probe:?}, \
                     busy - wait - compute {}",
                    probe
                        .busy_ns
                        .saturating_sub(probe.wait_ns.unwrap_or(0))
                        .saturating_sub(probe.compute_ns.unwrap_or(0))
                );
                let (busy, wait) = if gated {
                    (
                        READ_NS * (1 + 4 * j + 2 * g) + g * STORE_GET_NS,
                        READ_NS * (2 * j + g),
                    )
                } else {
                    (
                        READ_NS * (1 + 2 * j + 2 * g) + g * STORE_GET_NS,
                        READ_NS * g,
                    )
                };
                assert_eq!(probe.busy_ns, busy, "{case}: busy in {probe:?}");
                assert_eq!(probe.union_ns, busy, "{case}: union in {probe:?}");
                assert_eq!(probe.wait_ns, Some(wait), "{case}: wait in {probe:?}");
                assert_eq!(
                    probe.compute_ns,
                    Some(READ_NS * j),
                    "{case}: compute in {probe:?}"
                );
                assert_eq!(
                    probe.busy_ns - wait - READ_NS * j,
                    g * STORE_GET_NS + READ_NS * (1 + j + g),
                    "{case}: neither wait nor compute in {probe:?}"
                );
            }
        }
    }

    /// Issue #4818 (ADR-4802, "Cost of the instrument"): `timerReads` is
    /// linear in segments and gate jobs and does not move with samples or
    /// series. Over 1, 2 and 4 segments the second difference is zero; a
    /// floor-0 read gate adds exactly two readings per catalog decode job
    /// (four gated against two inline); 10 and 1,000 samples per series read
    /// the same; and 1 and 50 series in one L0 segment (one page batch, one
    /// decode group) read the same once the two readings per timed GET are
    /// taken off.
    #[tokio::test]
    async fn timer_reads_are_linear_in_segments_and_gate_jobs() {
        let now = 1_700_000_000 * NS_PER_SEC;
        let reads = |timings: &JsonValue| timings["timerReads"].as_u64().expect("timerReads");

        let mut by_segments = Vec::new();
        for segments in [1, 2, 4] {
            let fixture = clocked_fixture(segments, 10, now).await;
            by_segments.push(reads(&timed_instant(&fixture, now).await));
        }
        assert_eq!(
            by_segments[2] - by_segments[1],
            2 * (by_segments[1] - by_segments[0]),
            "reads over 1, 2, 4 segments: {by_segments:?}"
        );

        let ungated = clocked_fixture(2, 10, now).await;
        let ungated_reads = reads(&timed_instant(&ungated, now).await);
        let gated = clocked_fixture_with(
            FixtureOptions {
                gate: true,
                ..FixtureOptions::new(2, 10)
            },
            now,
        )
        .await;
        let gated_reads = reads(&timed_instant(&gated, now).await);
        let jobs = catalog_gate_jobs(&gated);
        assert_eq!(jobs, 2, "one catalog decode job per segment");
        assert_eq!(gated_reads - ungated_reads, 2 * jobs, "gated {gated_reads}");

        let many_samples = clocked_fixture(2, 1_000, now).await;
        assert_eq!(
            reads(&timed_instant(&many_samples, now).await),
            ungated_reads,
            "10 against 1,000 samples per series"
        );

        let mut by_series = Vec::new();
        for series in [1, 50] {
            let fixture = clocked_fixture_with(
                FixtureOptions {
                    series,
                    ..FixtureOptions::new(1, 10)
                },
                now,
            )
            .await;
            let timings = timed_instant(&fixture, now).await;
            assert_eq!(timings["seriesFolded"], series, "{timings}");
            let gets = fixture.store.data_gets.load(Ordering::SeqCst);
            by_series.push((series, reads(&timings), gets));
        }
        let net = |(_, reads, gets): (usize, u64, u64)| reads - 2 * gets;
        assert_eq!(net(by_series[0]), net(by_series[1]), "{by_series:?}");
    }

    /// Issue #4818: `timings.phases` has one member per `QueryPhase`, keyed by
    /// its name in `QueryPhase::ALL` order, read on the raw response text (a
    /// parsed `serde_json::Value` sorts its keys here). `waitMs` is `null` for
    /// resolve, fetch and rollup and a number for every other phase;
    /// `computeMs` is `null` for resolve, plan, keyIndex, fetch and rollup and
    /// a number for probe and scan.
    #[tokio::test]
    async fn phases_object_has_every_query_phase() {
        use crate::phase_accounting::QueryPhase;

        let now = 1_700_000_000 * NS_PER_SEC;
        let fixture = clocked_fixture(1, 10, now).await;
        let time = (now - 2 * NS_PER_MIN) / NS_PER_SEC;
        let (status, body) = get_raw(
            fixture.app,
            &format!("/api/v1/query?query=bench_gauge&time={time}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{body}");

        const MEMBER: &str = r#""phases":{"#;
        assert_eq!(body.matches(MEMBER).count(), 1, "{body}");
        let mut at = body.find(MEMBER).expect("timings.phases") + MEMBER.len();
        let mut names = Vec::new();
        while let Some(rest) = body[at..].strip_prefix('"') {
            let name_end = rest.find('"').expect("key closes");
            names.push(&rest[..name_end]);
            let value = &rest[name_end..];
            assert!(value.starts_with(r#"":{"busyMs":"#), "{body}");
            let close = value.find('}').expect("member closes");
            at += 1 + name_end + close + 1;
            if body[at..].starts_with(',') {
                at += 1;
            }
        }
        assert!(body[at..].starts_with('}'), "phases closes: {body}");
        let want: Vec<&str> = QueryPhase::ALL.iter().map(|phase| phase.name()).collect();
        assert_eq!(names, want, "{body}");

        let json: JsonValue = serde_json::from_str(&body).expect("parse json");
        let phases = &json["data"]["stats"]["timings"]["phases"];
        assert!(phases["resolve"]["waitMs"].is_null(), "{phases}");
        for phase in &want[1..] {
            if ["fetch", "rollup"].contains(phase) {
                assert!(phases[phase]["waitMs"].is_null(), "{phase}: {phases}");
            } else {
                assert!(phases[phase]["waitMs"].is_f64(), "{phase}: {phases}");
            }
        }
        for phase in ["resolve", "plan", "keyIndex", "fetch", "rollup"] {
            assert!(phases[phase]["computeMs"].is_null(), "{phase}: {phases}");
        }
        for phase in ["probe", "scan"] {
            assert!(phases[phase]["computeMs"].is_f64(), "{phase}: {phases}");
        }
        assert_eq!(
            phases["resolve"]["busyMs"], json["data"]["stats"]["timings"]["stages"]["resolveMs"],
            "{phases}"
        );
    }

    #[tokio::test]
    async fn range_query_endpoint_also_serves_the_per_phase_cost_split() {
        // The split rides on `QueryStatsJson`, so it reaches both endpoints
        // that render a stats block. Same fixture, same exact figures: a range
        // query over the same single segment reads it the same way, so a
        // divergence here would mean one endpoint renders the split and the
        // other does not.
        let now = (now_ns() / NS_PER_MIN) * NS_PER_MIN;
        let app = scalar_fixture_router("tenant-phases", "bench_gauge", now).await;
        let start = (now - 4 * NS_PER_MIN) / NS_PER_SEC;
        let end = (now - 2 * NS_PER_MIN) / NS_PER_SEC;
        let (status, json) = get_json(
            app,
            &format!("/api/v1/query_range?query=bench_gauge&start={start}&end={end}&step=60s"),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "body: {json}");
        assert_eq!(json["data"]["resultType"], "matrix", "body: {json}");

        let phases = json["data"]["stats"]["phases"]
            .as_array()
            .expect("phases array present");
        let rendered: Vec<(&str, u64, u64)> = phases
            .iter()
            .map(|p| {
                (
                    p["phase"].as_str().expect("phase name"),
                    p["s3GetRequests"].as_u64().expect("gets"),
                    p["s3GetWireBytes"].as_u64().expect("wire bytes"),
                )
            })
            .collect();
        assert_eq!(
            rendered,
            vec![
                ("resolve", 2, 288),
                ("plan", 1, 341),
                ("probe", 0, 0),
                ("scan", 0, 0),
                ("keyIndex", 0, 0),
                ("fetch", 0, 0),
                ("rollup", 0, 0),
            ],
            "body: {json}"
        );
    }

    #[tokio::test]
    async fn range_query_endpoint_serves_native_histogram_matrices() {
        let store = Arc::new(MemoryStore::new());
        let tenant_id = TenantId::new("tenant-hist".to_string());
        let tenant_hash = tenant_id.hash();
        // Floor to a whole minute so every grid instant is a whole-second
        // (and whole-minute) value the step assertions can name exactly.
        let now = (now_ns() / NS_PER_MIN) * NS_PER_MIN;
        let hour_bucket = u32::try_from(now / NS_PER_HOUR).expect("hour bucket");

        let metric = "req_latency";
        let labels = LabelSet::new(vec![Label {
            name: "__name__".to_string(),
            value: metric.to_string(),
        }])
        .expect("valid labels");
        let series_id = SeriesId::compute(&tenant_id, metric, &labels).expect("series id");
        let series = vec![SeriesInputV3 {
            series_id,
            labels,
            value_kind: ravel_segment::ValueKind::Histogram,
            values: SeriesValues::Histogram(vec![
                HistogramSample {
                    ts_ns: now - 4 * NS_PER_MIN,
                    value: histogram_value(),
                },
                HistogramSample {
                    ts_ns: now - 2 * NS_PER_MIN,
                    value: histogram_value(),
                },
            ]),
        }];

        let writer_id = Uuid::new_v4();
        let identity = SegmentIdentity {
            tenant_hash: tenant_hash.0,
            shard: 0,
            writer_id: writer_id.to_string(),
            writer_epoch: 1,
            writer_seq: 1,
        };
        let bounds = IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
        };
        let written: WrittenSegment =
            SegmentWriter::write_histograms(series, identity, bounds).expect("write segment");

        let new_record = NewCommitRecord {
            tenant_hash,
            signal: Signal::Metrics,
            shard: 0,
            writer_id,
            writer_epoch: 1,
            writer_seq: 1,
            object_size: written.bytes.len() as u64,
            content_hash: written.summary.blake3,
            sample_count: written.summary.sample_count,
            series_count: written.summary.series_count,
            min_event_ts_ns: written.summary.min_event_ts_ns,
            max_event_ts_ns: written.summary.max_event_ts_ns,
            min_ingest_ts_ns: written.summary.min_event_ts_ns,
            max_ingest_ts_ns: written.summary.max_event_ts_ns,
            segment_format_version: 1,
            created_unix_ns: now,
            ingest_hour_bucket: hour_bucket,
        };
        let rec = record::build(new_record).expect("valid commit record");
        let data_key = keys::reconstruct_data_key(&rec).expect("data key");
        let backend: Arc<dyn ObjectStoreBackend> = store.clone();
        publish::put_data_object(backend.as_ref(), &data_key, written.bytes)
            .await
            .expect("put data object");
        publish::publish(backend.as_ref(), &rec, &RetryPolicy::default())
            .await
            .expect("publish");

        let mut tokens = HashMap::new();
        tokens.insert("secret-hist".to_string(), tenant_id.clone());
        let catalog =
            Arc::new(Catalog::new(backend.clone(), CatalogConfig::default()).expect("catalog"));
        let engine = Arc::new(QueryEngine::new(catalog, backend, EngineConfig::default()));
        let state = AppState::new(engine, Arc::new(StaticBearerTokenResolver::new(tokens)));
        let app: Router = router(state);

        let start = (now - 4 * NS_PER_MIN) / NS_PER_SEC;
        let end = (now - NS_PER_MIN) / NS_PER_SEC;
        let uri = format!("/api/v1/query_range?query={metric}&start={start}&end={end}&step=60s");
        let request = Request::builder()
            .method("GET")
            .uri(&uri)
            .header("authorization", "Bearer secret-hist")
            .body(Body::empty())
            .expect("build request");
        let response = match app.oneshot(request).await {
            Ok(response) => response,
            Err(never) => match never {},
        };
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body");
        let json: JsonValue = serde_json::from_slice(&body).expect("parse json");

        assert_eq!(status, StatusCode::OK, "body: {json}");
        assert_eq!(json["status"], "success", "body: {json}");
        assert_eq!(json["data"]["resultType"], "matrix");
        let results = json["data"]["result"]
            .as_array()
            .expect("matrix result array");
        assert_eq!(results.len(), 1, "one series, body: {json}");
        let elem = &results[0];
        assert_eq!(elem["metric"]["__name__"], "req_latency");
        // The float `values` array is absent on a histogram-only series.
        assert!(
            elem.get("values").is_none(),
            "no values field on a histogram-only series, body: {json}"
        );
        let hists = elem["histograms"]
            .as_array()
            .expect("histograms array present");
        // The two source samples (at -4min and -2min) carry across the whole
        // [-4min, -1min] grid by lookback, so every one of the four 60s steps
        // renders a histogram element.
        let expected_ts: Vec<i64> = (1..=4)
            .rev()
            .map(|k| (now - k * NS_PER_MIN) / NS_PER_SEC)
            .collect();
        assert_eq!(hists.len(), 4, "one histogram per grid step, body: {json}");
        // Every rendered step carries the exact shape the source samples encode:
        // its own grid timestamp, count/sum as strings, and the three buckets
        // in cumulative order.
        for (step, want_ts) in hists.iter().zip(expected_ts) {
            assert_eq!(
                step[0].as_i64().expect("integer step timestamp"),
                want_ts,
                "step timestamp, body: {json}"
            );
            assert_eq!(step[1]["count"], "9");
            assert_eq!(step[1]["sum"], "4.5");
            assert_eq!(
                step[1]["buckets"],
                serde_json::json!([
                    [1, "-2", "-1", "3"],
                    [3, "-0.5", "0.5", "4"],
                    [0, "1", "2", "2"],
                ]),
                "bucket contents, body: {json}"
            );
        }
    }

    /// Time the test moves the store clock while a GET is held.
    const HOLD_NS: u64 = 250_000_000;
    /// A client's query id in the 32-hex form.
    const SENT_ID: &str = "4818aaaabbbbccccddddeeeeffff0003";

    /// `text` with every byte outside `[A-Za-z0-9]` percent-encoded.
    fn encode(text: &str) -> String {
        text.bytes()
            .map(|byte| {
                if byte.is_ascii_alphanumeric() {
                    char::from(byte).to_string()
                } else {
                    format!("%{byte:02X}")
                }
            })
            .collect()
    }

    /// A GET of `uri`, with the fixture's credential when `authorized`, and
    /// `X-Ravel-Query-Id: <id>` when `query_id` is set.
    fn query_request(uri: &str, query_id: Option<&str>, authorized: bool) -> Request<Body> {
        let mut builder = Request::builder().method("GET").uri(uri);
        if authorized {
            builder = builder.header("authorization", "Bearer secret-phases");
        }
        if let Some(id) = query_id {
            builder = builder.header("X-Ravel-Query-Id", id);
        }
        builder.body(Body::empty()).expect("build request")
    }

    /// The status, the `x-ravel-query-id` header and the JSON body.
    async fn read_response(
        response: axum::response::Response,
    ) -> (StatusCode, Option<String>, JsonValue) {
        let status = response.status();
        let id = response
            .headers()
            .get("x-ravel-query-id")
            .map(|value| value.to_str().expect("ascii header").to_string());
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body");
        let json: JsonValue = serde_json::from_slice(&body).expect("parse json");
        (status, id, json)
    }

    async fn send(
        app: &Router,
        uri: &str,
        query_id: Option<&str>,
        authorized: bool,
    ) -> (StatusCode, Option<String>, JsonValue) {
        let response = match app
            .clone()
            .oneshot(query_request(uri, query_id, authorized))
            .await
        {
            Ok(response) => response,
            Err(never) => match never {},
        };
        read_response(response).await
    }

    /// The one record `sink` holds, after asserting it holds exactly one.
    fn one_record(sink: &CollectingSink, case: &str) -> JsonValue {
        let mut records = sink.take();
        assert_eq!(records.len(), 1, "{case}: exactly one record: {records:?}");
        records.remove(0)
    }

    /// The block is sealed: `otherMs` plus the seven stages is exactly
    /// `wallMs`, in integer nanoseconds.
    fn assert_tiles(timings: &JsonValue, case: &str) {
        let stages: u64 = crate::QueryStage::ALL
            .iter()
            .map(|stage| rendered_ns(timings, &format!("/stages/{}Ms", stage.name())))
            .sum();
        assert_eq!(
            rendered_ns(timings, "/otherMs") + stages,
            rendered_ns(timings, "/wallMs"),
            "{case}: identity in {timings}"
        );
    }

    /// The record's `phases` entry named `phase`.
    fn phase_entry<'a>(record: &'a JsonValue, phase: &str) -> &'a JsonValue {
        record["phases"]
            .as_array()
            .expect("phases array")
            .iter()
            .find(|entry| entry["phase"] == phase)
            .unwrap_or_else(|| panic!("{phase} entry in {record}"))
    }

    fn gets(record: &JsonValue, phase: &str) -> u64 {
        phase_entry(record, phase)["s3GetRequests"]
            .as_u64()
            .expect("s3GetRequests")
    }

    /// One leg of [`a_timed_out_and_a_cancelled_query_each_leave_one_record`]:
    /// the record of a query cut while its second data GET was held.
    fn assert_cut_at_the_held_get(
        record: &JsonValue,
        fixture: &ClockedFixture,
        status: &str,
        error_type: JsonValue,
        case: &str,
    ) {
        assert_eq!(record["status"], status, "{case}: {record}");
        assert_eq!(record["errorType"], error_type, "{case}: {record}");
        assert_eq!(record["endpoint"], "query", "{case}: {record}");
        assert_eq!(record["queryId"], SENT_ID, "{case}: {record}");
        assert_eq!(
            record["tenant"],
            fixture.tenant_hash.to_hex(),
            "{case}: {record}"
        );
        assert_eq!(record["inFlightStage"], "fetch", "{case}: {record}");
        // The fetch stage opened before either data GET moved the store
        // clock; both moved it 7 ms before reaching the store, and the test
        // moved it while the second was held.
        let in_flight = rendered_ns(record, "/inFlightMs");
        assert_eq!(in_flight, 2 * STORE_GET_NS + HOLD_NS, "{case}: {record}");
        let timings = &record["timings"];
        assert_eq!(
            rendered_ns(timings, "/stages/fetchMs"),
            in_flight,
            "{case}: {record}"
        );
        assert_tiles(timings, case);
        assert_eq!(timings["route"], "local", "{case}: {record}");
        assert_eq!(timings["queryId"], SENT_ID, "{case}: {record}");
        // The resolve returned the fixture's two L0 segments before the fetch
        // began. The first segment's open completed (one whole-object GET,
        // then the identity check); the second's open GET is the held one.
        // The fold never ran.
        assert_eq!(timings["snapshot"]["l0Segments"], 2, "{case}: {record}");
        assert_eq!(timings["snapshot"]["l1Parts"], 0, "{case}: {record}");
        assert_eq!(timings["segmentsPredicted"], 2, "{case}: {record}");
        assert_eq!(timings["segmentsOpened"], 1, "{case}: {record}");
        assert_eq!(timings["seriesFolded"], JsonValue::Null, "{case}: {record}");
        assert_eq!(
            timings["samplesFolded"],
            JsonValue::Null,
            "{case}: {record}"
        );

        let catalog_gets = fixture.store.catalog_gets.load(Ordering::SeqCst);
        let lists = fixture.store.lists.load(Ordering::SeqCst);
        let data_gets = fixture.store.data_gets.load(Ordering::SeqCst);
        assert_eq!(data_gets, 2, "{case}");
        let resolve = phase_entry(record, "resolve");
        assert_eq!(
            resolve["s3GetRequests"].as_u64().expect("gets")
                + resolve["s3ListRequests"].as_u64().expect("lists"),
            catalog_gets + lists,
            "{case}: {record}"
        );
        assert_eq!(
            gets(record, "plan") + gets(record, "probe") + gets(record, "scan"),
            data_gets,
            "{case}: the held GET is counted: {record}"
        );
    }

    /// Issue #4818 (ADR-4802 decision 1, "What a deadline or a cancellation
    /// leaves behind"): a query whose engine future the deadline drops, and
    /// a query whose handler future the client drops, each leave exactly one
    /// record, holding the stage in flight (fetch, on the held GET), its
    /// elapsed time, a sealed timings block and the per-phase GETs issued so
    /// far, the held one included.
    ///
    /// Both legs run on tokio's paused clock, which advances to the engine's
    /// 2 s timeout only once the runtime idles on the held GET. No record
    /// reads that clock; the timings read the store clock.
    #[tokio::test(start_paused = true)]
    async fn a_timed_out_and_a_cancelled_query_each_leave_one_record() {
        let now = 1_700_000_000 * NS_PER_SEC;
        let time = (now - 2 * NS_PER_MIN) / NS_PER_SEC;
        let options = FixtureOptions {
            store_clocked_query: true,
            faults: Some(FixtureFaults::Holds),
            ..FixtureOptions::new(2, 10)
        };

        // Deadline leg: the engine's timeout drops its inner future while
        // the second data GET is held.
        let fixture = clocked_fixture_with(options, now).await;
        let gate = fixture.faults.as_ref().expect("fault store").hold(
            Op::Get,
            Some(".rseg".to_string()),
            Occurrence::Nth(2),
        );
        let uri = format!("/api/v1/query?query=bench_gauge&time={time}&timeout=2s");
        let call = fixture
            .app
            .clone()
            .oneshot(query_request(&uri, Some(SENT_ID), true));
        let (response, ()) = tokio::join!(call, async {
            gate.wait_until_held(1).await;
            assert_eq!(gate.held_count(), 1);
            fixture.store_clock.now.fetch_add(HOLD_NS, Ordering::SeqCst);
        });
        let response = match response {
            Ok(response) => response,
            Err(never) => match never {},
        };
        let (status, id, json) = read_response(response).await;
        assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{json}");
        assert_eq!(json["errorType"], "timeout", "{json}");
        assert_eq!(id.as_deref(), Some(SENT_ID));
        let record = one_record(&fixture.diagnostics, "deadline");
        assert_cut_at_the_held_get(
            &record,
            &fixture,
            "timeout",
            JsonValue::from("timeout"),
            "deadline",
        );

        // Cancel leg: the client drops the handler future while the second
        // data GET is held.
        let fixture = clocked_fixture_with(options, now).await;
        let gate = fixture.faults.as_ref().expect("fault store").hold(
            Op::Get,
            Some(".rseg".to_string()),
            Occurrence::Nth(2),
        );
        let uri = format!("/api/v1/query?query=bench_gauge&time={time}");
        let mut call = Box::pin(fixture.app.clone().oneshot(query_request(
            &uri,
            Some(SENT_ID),
            true,
        )));
        tokio::select! {
            biased;
            _ = &mut call => panic!("the query answered while its GET was held"),
            () = gate.wait_until_held(1) => {}
        }
        assert_eq!(gate.held_count(), 1);
        fixture.store_clock.now.fetch_add(HOLD_NS, Ordering::SeqCst);
        assert!(fixture.diagnostics.take().is_empty(), "no record in flight");
        drop(call);
        let record = one_record(&fixture.diagnostics, "cancel");
        assert_cut_at_the_held_get(&record, &fixture, "canceled", JsonValue::Null, "cancel");
    }

    /// The six counts a query reports only once it reaches them.
    const REACHED_COUNTS: [&str; 6] = [
        "/snapshot/l0Segments",
        "/snapshot/l1Parts",
        "/segmentsPredicted",
        "/segmentsOpened",
        "/seriesFolded",
        "/samplesFolded",
    ];

    /// Issue #4843: a query the deadline cuts while its resolve's first
    /// catalog request, a GET, is held reports all six counts as null,
    /// not 0. Its error body carries no timings block.
    #[tokio::test(start_paused = true)]
    async fn a_query_cut_in_its_resolve_reports_no_counts() {
        let now = 1_700_000_000 * NS_PER_SEC;
        let time = (now - 2 * NS_PER_MIN) / NS_PER_SEC;
        let fixture = clocked_fixture_with(
            FixtureOptions {
                store_clocked_query: true,
                faults: Some(FixtureFaults::Holds),
                ..FixtureOptions::new(2, 10)
            },
            now,
        )
        .await;
        let gets_before = fixture.store.catalog_gets.load(Ordering::SeqCst);
        let lists_before = fixture.store.lists.load(Ordering::SeqCst);
        let gate =
            fixture
                .faults
                .as_ref()
                .expect("fault store")
                .hold(Op::Get, None, Occurrence::Nth(1));
        let uri = format!("/api/v1/query?query=bench_gauge&time={time}&timeout=2s");
        let call = fixture
            .app
            .clone()
            .oneshot(query_request(&uri, Some(SENT_ID), true));
        let (response, ()) = tokio::join!(call, async {
            gate.wait_until_held(1).await;
            assert_eq!(gate.held_count(), 1);
            // The held GET is a catalog object's and the resolve's first
            // catalog request: no listing ran before it.
            assert_eq!(
                fixture.store.catalog_gets.load(Ordering::SeqCst),
                gets_before + 1
            );
            assert_eq!(fixture.store.lists.load(Ordering::SeqCst), lists_before);
        });
        let response = match response {
            Ok(response) => response,
            Err(never) => match never {},
        };
        let (status, id, json) = read_response(response).await;
        assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{json}");
        assert_eq!(json["errorType"], "timeout", "{json}");
        assert_eq!(
            json.get("data"),
            None,
            "no timings in the error body: {json}"
        );
        assert_eq!(id.as_deref(), Some(SENT_ID));
        let record = one_record(&fixture.diagnostics, "resolve");
        assert_eq!(record["status"], "timeout", "{record}");
        assert_eq!(record["inFlightStage"], "resolve", "{record}");
        assert_eq!(fixture.store.data_gets.load(Ordering::SeqCst), 0);
        let timings = &record["timings"];
        assert_tiles(timings, "resolve");
        for count in REACHED_COUNTS {
            assert_eq!(
                timings.pointer(count),
                Some(&JsonValue::Null),
                "{count}: {record}"
            );
        }
    }

    /// Asserts `record`'s `timings.fanout` lists exactly one entry, slice 0
    /// abandoned, with no worker figure and nothing omitted.
    fn assert_one_abandoned_slice(record: &JsonValue, case: &str) {
        let fanout = &record["timings"]["fanout"];
        let slices = fanout["slices"].as_array().expect("slices");
        assert_eq!(slices.len(), 1, "{case}: {record}");
        let slice = &slices[0];
        assert_eq!(slice["index"], 0, "{case}: {record}");
        assert_eq!(slice["status"], "abandoned", "{case}: {record}");
        assert_eq!(slice["reported"], false, "{case}: {record}");
        assert!(slice["firstFrameMs"].is_null(), "{case}: {record}");
        assert!(slice["worker"].is_null(), "{case}: {record}");
        assert!(slice["wallMs"].is_f64(), "{case}: {record}");
        assert_eq!(fanout["slicesOmitted"], 0, "{case}: {record}");
        assert!(fanout["wireUnionMs"].is_null(), "{case}: {record}");
        // The coordinator resolved the fixture's one L0 segment and opened
        // none itself; the fold never ran.
        let timings = &record["timings"];
        assert_eq!(timings["snapshot"]["l0Segments"], 1, "{case}: {record}");
        assert_eq!(timings["snapshot"]["l1Parts"], 0, "{case}: {record}");
        assert_eq!(timings["segmentsPredicted"], 1, "{case}: {record}");
        assert_eq!(timings["segmentsOpened"], 0, "{case}: {record}");
        assert_eq!(timings["seriesFolded"], JsonValue::Null, "{case}: {record}");
        assert_eq!(
            timings["samplesFolded"],
            JsonValue::Null,
            "{case}: {record}"
        );
    }

    /// Issue #4818: a distributed query whose one slice never answers lists
    /// that slice once, `abandoned`, in the record its deadline leaves and in
    /// the record its client's disconnect leaves. Both legs run on tokio's
    /// paused clock, which reaches the 2 s timeout only once the runtime
    /// idles on the hung slice.
    #[tokio::test(start_paused = true)]
    async fn a_cut_distributed_query_lists_its_abandoned_slice() {
        let now = 1_700_000_000 * NS_PER_SEC;
        let time = (now - 2 * NS_PER_MIN) / NS_PER_SEC;
        let options = FixtureOptions {
            hung_slices: true,
            ..FixtureOptions::new(1, 10)
        };

        // Deadline leg: the engine's timeout drops the fetch.
        let fixture = clocked_fixture_with(options, now).await;
        let uri = format!("/api/v1/query?query=bench_gauge&time={time}&timeout=2s");
        let (status, _, json) = send(&fixture.app, &uri, None, true).await;
        assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{json}");
        let record = one_record(&fixture.diagnostics, "deadline");
        assert_eq!(record["status"], "timeout", "{record}");
        assert_eq!(record["timings"]["route"], "fanout", "{record}");
        assert_one_abandoned_slice(&record, "deadline");

        // Cancel leg: the client drops the handler future once the slice
        // has started.
        let fixture = clocked_fixture_with(options, now).await;
        let uri = format!("/api/v1/query?query=bench_gauge&time={time}");
        let mut call = Box::pin(fixture.app.clone().oneshot(query_request(&uri, None, true)));
        tokio::select! {
            biased;
            _ = &mut call => panic!("the query answered while its slice hung"),
            () = fixture.hung_entered.notified() => {}
        }
        assert!(fixture.diagnostics.take().is_empty(), "no record in flight");
        drop(call);
        let record = one_record(&fixture.diagnostics, "cancel");
        assert_eq!(record["status"], "canceled", "{record}");
        assert_one_abandoned_slice(&record, "cancel");
    }

    /// Issue #4818: an engine error, a success, an audit failure and a
    /// catalog failure each leave exactly one record, with the status and
    /// `errorType` of the response and the stage the failure happened in.
    /// The success record's timings and phases are the response's own.
    #[tokio::test]
    async fn an_error_and_a_success_each_leave_one_record() {
        let now = 1_700_000_000 * NS_PER_SEC;
        let time = (now - 2 * NS_PER_MIN) / NS_PER_SEC;
        let uri = format!("/api/v1/query?query=bench_gauge&time={time}");

        // Engine error: the sample cap refuses inside the fold.
        let fixture = clocked_fixture_with(
            FixtureOptions {
                max_samples: Some(1),
                ..FixtureOptions::new(2, 10)
            },
            now,
        )
        .await;
        let (status, id, json) = send(&fixture.app, &uri, None, true).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{json}");
        assert_eq!(json["errorType"], "execution", "{json}");
        let record = one_record(&fixture.diagnostics, "max_samples");
        assert_eq!(record["status"], "error", "{record}");
        assert_eq!(record["errorType"], "execution", "{record}");
        assert_eq!(record["inFlightStage"], "fold", "{record}");
        assert!(record["inFlightMs"].is_f64(), "{record}");
        assert_eq!(id.as_deref(), record["queryId"].as_str());
        assert_tiles(&record["timings"], "max_samples");

        // Success: the record's block is the response's block.
        let fixture = clocked_fixture(2, 10, now).await;
        let (status, id, json) = send(&fixture.app, &uri, None, true).await;
        assert_eq!(status, StatusCode::OK, "{json}");
        let record = one_record(&fixture.diagnostics, "success");
        assert_eq!(record["status"], "ok", "{record}");
        assert_eq!(record["errorType"], JsonValue::Null, "{record}");
        assert_eq!(record["inFlightStage"], JsonValue::Null, "{record}");
        assert_eq!(record["inFlightMs"], JsonValue::Null, "{record}");
        assert_eq!(record["endpoint"], "query", "{record}");
        assert_eq!(
            record["timings"], json["data"]["stats"]["timings"],
            "{record}"
        );
        assert_eq!(
            record["phases"], json["data"]["stats"]["phases"],
            "{record}"
        );
        assert_eq!(id.as_deref(), record["queryId"].as_str());
        assert_tiles(&record["timings"], "success");

        // Audit failure: the answer is withheld, the stage is audit.
        let fixture = clocked_fixture_with(
            FixtureOptions {
                audit_fails: true,
                ..FixtureOptions::new(2, 10)
            },
            now,
        )
        .await;
        let (status, id, json) = send(&fixture.app, &uri, None, true).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{json}");
        let record = one_record(&fixture.diagnostics, "audit");
        assert_eq!(id.as_deref(), record["queryId"].as_str());
        assert_eq!(record["status"], "error", "{record}");
        assert_eq!(record["errorType"], "unavailable", "{record}");
        assert_eq!(record["inFlightStage"], "audit", "{record}");
        assert_tiles(&record["timings"], "audit");

        // Catalog failure: every listing fails, so the resolve errors and
        // adds no split. resolveMs holds the failed resolve's wall time.
        let fixture = clocked_fixture_with(
            FixtureOptions {
                faults: Some(FixtureFaults::FailEveryList),
                ..FixtureOptions::new(2, 10)
            },
            now,
        )
        .await;
        let (status, _, json) = send(&fixture.app, &uri, None, true).await;
        assert!(status.is_server_error(), "{status}: {json}");
        let record = one_record(&fixture.diagnostics, "catalog");
        println!("catalog leg record: {record}");
        assert!(fixture.store.lists.load(Ordering::SeqCst) > 0);
        assert_eq!(record["status"], "error", "{record}");
        assert_eq!(record["errorType"], json["errorType"], "{record}");
        assert_eq!(record["inFlightStage"], "resolve", "{record}");
        let timings = &record["timings"];
        assert_eq!(timings["route"], "none", "no fetch was reached: {record}");
        assert!(rendered_ns(timings, "/stages/resolveMs") > 0, "{record}");
        for part in [
            "resolveGenerationsMs",
            "resolveListWaveMs",
            "resolveRecordsMs",
            "resolveOtherMs",
        ] {
            assert_eq!(
                rendered_ns(timings, &format!("/stages/{part}")),
                0,
                "{part}: {record}"
            );
        }
        assert_tiles(timings, "catalog");
    }

    /// Issue #4818 (ADR-4802, "The id"): a client's id comes back in the
    /// header and in `timings.queryId` as 32 lowercase hex, in whichever
    /// accepted form it was sent; a malformed id is replaced, never refused;
    /// a request refused before admission carries the header and leaves no
    /// record; a parse failure inside the engine leaves one, at admission.
    #[tokio::test]
    async fn a_client_query_id_is_echoed_and_a_malformed_one_is_replaced() {
        let now = 1_700_000_000 * NS_PER_SEC;
        let time = (now - 2 * NS_PER_MIN) / NS_PER_SEC;
        let start = (now - 4 * NS_PER_MIN) / NS_PER_SEC;
        let fixture = clocked_fixture(1, 10, now).await;
        let instant = format!("/api/v1/query?query=bench_gauge&time={time}");
        let range =
            format!("/api/v1/query_range?query=bench_gauge&start={start}&end={time}&step=60s");
        let is_id = |id: &str| {
            id.len() == 32
                && id
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        };

        for (uri, sent) in [
            (&instant, SENT_ID),
            (&instant, "4818AAAA-BBBB-CCCC-DDDD-EEEEFFFF0003"),
            (&range, "4818aaaa-bbbb-cccc-dddd-eeeeffff0003"),
        ] {
            let (status, id, json) = send(&fixture.app, uri, Some(sent), true).await;
            assert_eq!(status, StatusCode::OK, "{sent}: {json}");
            assert_eq!(id.as_deref(), Some(SENT_ID), "{sent}");
            assert_eq!(json["data"]["stats"]["timings"]["queryId"], SENT_ID);
            let record = one_record(&fixture.diagnostics, sent);
            assert_eq!(record["queryId"], SENT_ID, "{sent}");
        }

        for sent in [Some("not-a-query-id"), Some(""), None] {
            let (status, id, json) = send(&fixture.app, &instant, sent, true).await;
            assert_eq!(status, StatusCode::OK, "{sent:?}: {json}");
            let id = id.expect("the header names the id that counts");
            assert!(is_id(&id), "{sent:?}: {id}");
            assert_ne!(Some(id.as_str()), sent);
            assert_eq!(json["data"]["stats"]["timings"]["queryId"], id.as_str());
            let record = one_record(&fixture.diagnostics, "minted");
            assert_eq!(record["queryId"], id.as_str());
        }

        // Refused before admission: the header, no record.
        let (status, id, json) = send(&fixture.app, "/api/v1/query", Some(SENT_ID), true).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{json}");
        assert_eq!(id.as_deref(), Some(SENT_ID));
        let (status, id, json) = send(&fixture.app, &instant, Some(SENT_ID), false).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{json}");
        assert_eq!(id.as_deref(), Some(SENT_ID));
        let (status, id, _) = send(&fixture.app, "/api/v1/query_range", None, false).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert!(is_id(&id.expect("header on a 401")));
        assert!(fixture.diagnostics.take().is_empty(), "no record");

        // Refused inside the engine, after admission.
        let unparsable = format!("/api/v1/query?query={}&time={time}", encode("sum("));
        let (status, id, json) = send(&fixture.app, &unparsable, Some(SENT_ID), true).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{json}");
        assert_eq!(json["errorType"], "bad_data", "{json}");
        assert_eq!(id.as_deref(), Some(SENT_ID));
        let record = one_record(&fixture.diagnostics, "unparsable");
        assert_eq!(record["status"], "error", "{record}");
        assert_eq!(record["errorType"], "bad_data", "{record}");
        assert_eq!(record["inFlightStage"], "admission", "{record}");
    }

    /// Issue #4818 (ADR-4802, "Where it is kept"): a record carries no query
    /// text, label name or value, tenant name or error message, whether the
    /// query answered or failed to parse with a message that quotes it.
    #[tokio::test]
    async fn a_record_holds_no_query_text_or_label_value_and_fits_16_kib() {
        let now = 1_700_000_000 * NS_PER_SEC;
        let time = (now - 2 * NS_PER_MIN) / NS_PER_SEC;
        let fixture = clocked_fixture(1, 10, now).await;
        let secret = r#"zebra_secret_metric{team="ultraviolet-77"}"#;
        let unclosed = r#"zebra_secret_metric{team="ultraviolet-77""#;
        for (query, want) in [
            (secret, StatusCode::OK),
            (unclosed, StatusCode::BAD_REQUEST),
        ] {
            let uri = format!("/api/v1/query?query={}&time={time}", encode(query));
            let (status, _, json) = send(&fixture.app, &uri, None, true).await;
            assert_eq!(status, want, "{query}: {json}");
            let record = one_record(&fixture.diagnostics, query);
            let text = serde_json::to_string(&record).expect("serialize");
            for needle in [
                "zebra_secret_metric",
                "ultraviolet-77",
                "team",
                "tenant-tiling",
            ] {
                assert!(!text.contains(needle), "{needle} in {text}");
            }
            if want != StatusCode::OK {
                let message = json["error"].as_str().expect("error message");
                assert!(!message.is_empty());
                assert!(!text.contains(message), "{message} in {text}");
            }
            assert!(text.len() <= crate::MAX_DIAGNOSTIC_RECORD_BYTES, "{text}");
        }
    }

    /// Issue #4818: a slice stopped at the deadline fails the query inside
    /// the engine's budget, and the record names the fetch it stopped in
    /// and the fanout route noted when the slices were asked.
    #[tokio::test]
    async fn a_slice_stopped_at_the_deadline_leaves_one_timeout_record() {
        let now = 1_700_000_000 * NS_PER_SEC;
        let time = (now - 2 * NS_PER_MIN) / NS_PER_SEC;
        let fixture = clocked_fixture_with(
            FixtureOptions {
                stopped_slices: true,
                ..FixtureOptions::new(1, 10)
            },
            now,
        )
        .await;
        let uri = format!("/api/v1/query?query=bench_gauge&time={time}");
        let (status, _, json) = send(&fixture.app, &uri, None, true).await;
        assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "{json}");
        let record = one_record(&fixture.diagnostics, "stopped slice");
        assert_eq!(record["status"], "timeout", "{record}");
        assert_eq!(record["errorType"], "timeout", "{record}");
        assert_eq!(record["inFlightStage"], "fetch", "{record}");
        assert_eq!(record["timings"]["route"], "fanout", "{record}");
        assert_tiles(&record["timings"], "stopped slice");
    }

    /// Issue #4818: on `/api/v1/query_range`, an engine error, an audit
    /// failure and a slice stopped at the deadline each leave exactly one
    /// record, with the response's id, status and `errorType` and the stage
    /// the query exited in.
    #[tokio::test]
    async fn range_exits_each_leave_one_record() {
        let now = 1_700_000_000 * NS_PER_SEC;
        let time = (now - 2 * NS_PER_MIN) / NS_PER_SEC;
        let start = (now - 4 * NS_PER_MIN) / NS_PER_SEC;
        let uri =
            format!("/api/v1/query_range?query=bench_gauge&start={start}&end={time}&step=60s");
        // (case, options, response status, record status, errorType, stage)
        let legs = [
            (
                "max_samples",
                FixtureOptions {
                    max_samples: Some(1),
                    ..FixtureOptions::new(2, 10)
                },
                StatusCode::UNPROCESSABLE_ENTITY,
                "error",
                "execution",
                "fold",
            ),
            (
                "audit",
                FixtureOptions {
                    audit_fails: true,
                    ..FixtureOptions::new(2, 10)
                },
                StatusCode::SERVICE_UNAVAILABLE,
                "error",
                "unavailable",
                "audit",
            ),
            (
                "stopped slice",
                FixtureOptions {
                    stopped_slices: true,
                    ..FixtureOptions::new(1, 10)
                },
                StatusCode::GATEWAY_TIMEOUT,
                "timeout",
                "timeout",
                "fetch",
            ),
        ];
        for (case, options, want_status, record_status, error_type, stage) in legs {
            let fixture = clocked_fixture_with(options, now).await;
            let (status, id, json) = send(&fixture.app, &uri, None, true).await;
            assert_eq!(status, want_status, "{case}: {json}");
            assert_eq!(json["errorType"], error_type, "{case}: {json}");
            let record = one_record(&fixture.diagnostics, case);
            assert_eq!(record["endpoint"], "query_range", "{case}: {record}");
            assert_eq!(id.as_deref(), record["queryId"].as_str(), "{case}");
            assert_eq!(record["status"], record_status, "{case}: {record}");
            assert_eq!(record["errorType"], error_type, "{case}: {record}");
            assert_eq!(record["inFlightStage"], stage, "{case}: {record}");
            if case == "stopped slice" {
                assert_eq!(record["timings"]["route"], "fanout", "{case}: {record}");
            }
            assert_tiles(&record["timings"], case);
        }
    }

    /// Issue #4818: when the engine refuses inside the fold and the audit
    /// then fails, the response is the audit's 503, and the record keeps the
    /// first failure's stage, fold.
    #[tokio::test]
    async fn the_first_failure_keeps_its_stage() {
        let now = 1_700_000_000 * NS_PER_SEC;
        let time = (now - 2 * NS_PER_MIN) / NS_PER_SEC;
        let fixture = clocked_fixture_with(
            FixtureOptions {
                max_samples: Some(1),
                audit_fails: true,
                ..FixtureOptions::new(2, 10)
            },
            now,
        )
        .await;
        let uri = format!("/api/v1/query?query=bench_gauge&time={time}");
        let (status, id, json) = send(&fixture.app, &uri, None, true).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{json}");
        assert_eq!(json["errorType"], "unavailable", "{json}");
        let record = one_record(&fixture.diagnostics, "fold then audit");
        assert_eq!(id.as_deref(), record["queryId"].as_str());
        assert_eq!(record["status"], "error", "{record}");
        assert_eq!(record["errorType"], "unavailable", "{record}");
        assert_eq!(record["inFlightStage"], "fold", "{record}");
        assert_tiles(&record["timings"], "fold then audit");
        // The fetch finished: both segments resolved, predicted and opened.
        // The sample cap refused the fold, so its counts were never written.
        let timings = &record["timings"];
        assert_eq!(timings["snapshot"]["l0Segments"], 2, "{record}");
        assert_eq!(timings["snapshot"]["l1Parts"], 0, "{record}");
        assert_eq!(timings["segmentsPredicted"], 2, "{record}");
        assert_eq!(timings["segmentsOpened"], 2, "{record}");
        assert_eq!(timings["seriesFolded"], JsonValue::Null, "{record}");
        assert_eq!(timings["samplesFolded"], JsonValue::Null, "{record}");
    }

    /// Issue #4818 (ADR-4802, "The id"): a query the concurrency limit
    /// refuses, on either endpoint, gets the 503 with the client's id in the
    /// header and leaves no record, since the record is armed only after
    /// admission.
    #[tokio::test]
    async fn a_refused_admission_carries_the_id_and_leaves_no_record() {
        let now = 1_700_000_000 * NS_PER_SEC;
        let time = (now - 2 * NS_PER_MIN) / NS_PER_SEC;
        let start = (now - 4 * NS_PER_MIN) / NS_PER_SEC;
        let instant = format!("/api/v1/query?query=bench_gauge&time={time}");
        let range =
            format!("/api/v1/query_range?query=bench_gauge&start={start}&end={time}&step=60s");
        for uri in [&instant, &range] {
            let fixture = clocked_fixture_with(
                FixtureOptions {
                    refuse_admission: true,
                    ..FixtureOptions::new(1, 10)
                },
                now,
            )
            .await;
            let (status, id, json) = send(&fixture.app, uri, Some(SENT_ID), true).await;
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{uri}: {json}");
            assert_eq!(json["errorType"], "unavailable", "{uri}: {json}");
            assert_eq!(id.as_deref(), Some(SENT_ID), "{uri}");
            assert!(fixture.diagnostics.take().is_empty(), "{uri}: no record");
        }
    }

    /// Issue #4818: a request that reaches no metrics fetch reports route
    /// `none`, and a metrics query `local`.
    #[tokio::test]
    async fn a_request_that_fetches_nothing_reports_route_none() {
        let now = 1_700_000_000 * NS_PER_SEC;
        let time = (now - 2 * NS_PER_MIN) / NS_PER_SEC;
        let fixture = clocked_fixture(1, 10, now).await;
        for (query, route) in [("1 + 1", "none"), ("bench_gauge", "local")] {
            let uri = format!("/api/v1/query?query={}&time={time}", encode(query));
            let (status, _, json) = send(&fixture.app, &uri, None, true).await;
            assert_eq!(status, StatusCode::OK, "{query}: {json}");
            assert_eq!(
                json["data"]["stats"]["timings"]["route"], route,
                "{query}: {json}"
            );
            let record = one_record(&fixture.diagnostics, query);
            assert_eq!(record["timings"]["route"], route, "{query}: {record}");
            if route == "none" {
                // A scalar query resolves nothing, so it reaches no count.
                for count in REACHED_COUNTS {
                    for (block, from) in [
                        (&json["data"]["stats"]["timings"], "response"),
                        (&record["timings"], "record"),
                    ] {
                        assert_eq!(
                            block.pointer(count),
                            Some(&JsonValue::Null),
                            "{query} {from} {count}: {block}"
                        );
                    }
                }
            }
        }

        // A snapshot that holds no segment still reaches the fetch, which
        // notes its route before it finds nothing to read. Its zeros are
        // known zeros, not unreached counts.
        let empty = clocked_fixture(0, 10, now).await;
        let uri = format!("/api/v1/query?query=bench_gauge&time={time}");
        let (status, _, json) = send(&empty.app, &uri, None, true).await;
        assert_eq!(status, StatusCode::OK, "{json}");
        let timings = &json["data"]["stats"]["timings"];
        assert_eq!(timings["snapshot"]["l0Segments"], 0, "{json}");
        assert_eq!(timings["segmentsPredicted"], 0, "{json}");
        assert_eq!(timings["segmentsOpened"], 0, "{json}");
        assert_eq!(timings["route"], "local", "{json}");
        one_record(&empty.diagnostics, "empty snapshot");
    }
}
