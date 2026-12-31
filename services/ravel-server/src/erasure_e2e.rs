//! ADR-0064 end-to-end selective-subject erasure reachability acceptance.
//!
//! Where the per-crate unit tests each prove one link of the erasure pipeline in
//! isolation, this module drives the WHOLE shipped chain together, for every
//! signal, through the real surfaces a deployment exposes:
//!
//! 1. Ingest a subject's records plus a bystander's into a sealed bucket.
//! 2. Submit a `.dreq` erasure request exactly as `ravel-cli erase submit` does.
//! 3. Immediate query exclusion, including from a WARM read cache: the subject's
//!    bytes are pulled into the ADR-0046 read cache by a pre-erase query, and the
//!    post-erase query -- reusing that same warm cache -- still excludes them,
//!    because the ADR-0064 scan-time filter runs post-cache.
//! 4. Real maintenance ticks ([`crate::maintain::run_tick_with_clock`] with an
//!    injected clock) publish a `RewriteRecord` for the subject's bucket while
//!    the bystander survives bit-exact.
//! 5. Past `protection_horizon`, the request's `.done` marker exists and its
//!    `.dreq` is swept.
//! 6. Physical absence: the pre-rewrite input object (which held the subject's
//!    bytes) is superseded and swept from durable storage; survivors remain.
//!
//! Plus a `FaultStore` failure-path variant proving a fault during the rewrite
//! publish leaves the system in a safe state (no partial deletion, no `.dreq`
//! removed without its `.done`, and the erasure completes on retry).
//!
//! **Signal coverage.** Metrics and logs are exercised through the real
//! ravel-server HTTP surfaces (`/api/v1/query` and `/api/v1/sql`), including the
//! warm-cache clause. Spans have no ravel-server query endpoint (the SQL
//! executor routes only `logs` and `samples`; `FROM spans` is unreachable
//! through the server -- a pre-existing, documented limitation, ADR-0041 phase
//! 5, NOT an erasure gap), so the span query-exclusion link is driven through
//! the two functions the shipped span scan itself calls --
//! `ravel_query::snapshot_erasure_predicates` over a snapshot the real
//! `Catalog::resolve` produced (which reads the `.dreq`), then
//! `ravel_query::erasure::is_erased_span` per decoded RSPAN row. Because that
//! path has no in-memory read-cache hook, its immediate-exclusion clause is
//! proven in the equivalent pre-rewrite state the cache clause guards: the
//! subject is excluded while its bytes are still physically present in the
//! durable RSPAN object. The physical rewrite/sweep/absence link runs through
//! the same production `run_tick` for all three signals.

#![allow(clippy::expect_used, clippy::unwrap_used, clippy::too_many_arguments)]

use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use clap::Parser;
use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{keys, publish, record};
use ravel_object_store::list_all;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions};
use ravel_query::http::StaticBearerTokenResolver;
use ravel_segment::{IngestBounds, SegmentIdentity, SegmentWriter, SeriesInput};
use ravel_types::{Label, LabelSet, Sample, SeriesId, Signal, TenantHash, TenantId};
use serde_json::Value;
use tower::ServiceExt;
use uuid::Uuid;

use crate::Cli;
use crate::invariant_test_support::{capturing, evaluations, scoped_mutant};
use crate::maintain::{MaintenanceOwnershipMetrics, MaintenanceSafetyMetrics, run_tick_with_clock};
use crate::query::{build_app_state, build_catalog};
use crate::store::build_cache;
use ravel_query::ReadCache;

const NS_PER_HOUR: i64 = 3_600_000_000_000;
/// The injected "now" every tick runs at: hour 10_000 (1971), far past the seal
/// margin for the ingest-hour-0 buckets these tests publish, so the rewrite pass
/// sees a sealed bucket with no wall-clock dependence.
const TEST_NOW_NS: i64 = 10_000 * NS_PER_HOUR;

/// The label/attribute key whose value names the erasure subject.
const SUBJECT_KEY: &str = "user_id";
/// The subject to erase, and the bystander that must survive untouched.
const ERASED_SUBJECT: &str = "u123";
const SURVIVING_SUBJECT: &str = "u999";

const METRIC_NAME: &str = "http_requests";
/// The bystander's sample value. A non-integer f64 so a bit-exact survival check
/// (`to_bits`) after the rewrite is meaningful, not satisfiable by a zeroed or
/// truncated payload.
const SURVIVOR_VALUE: f64 = 1234.5;
/// The subject's sample value, distinct so a stray survival is unambiguous.
const SUBJECT_VALUE: f64 = 42.25;
/// The event time of every metric sample: one second past the epoch, inside
/// ingest-hour bucket 0.
const SAMPLE_TS_NS: i64 = 1_000_000_000;

/// [`crate::maintain::DEFAULT_STALLED_AFTER_INTERVALS`] is private to that
/// module; the value is not load-bearing for these tests (no unit ever stalls),
/// so a local copy of the same default keeps the ownership metric constructible.
const STALLED_AFTER_INTERVALS: u32 = 3;

// --- shared maintenance-tick driver ---------------------------------------

/// The full per-tenant fixture a real tick needs, built once and reused across
/// ticks so the memo persists exactly as the running service's does.
struct TickHarness {
    compactor: ravel_maintain::CompactorConfig,
    retention: ravel_maintain::RetentionConfig,
    memo: ravel_maintain::scan::MaintainMemo,
    safety: MaintenanceSafetyMetrics,
    ownership: MaintenanceOwnershipMetrics,
    worker: ravel_maintain::WorkerSet,
}

impl TickHarness {
    fn new() -> Self {
        Self {
            // The pinned-query window (ADR-1133) zeroed, so a tick's deleting
            // rule 2 pass reclaims a chain in the tick that first finds it
            // unnamed and these tests see the erasure lifecycle alone.
            compactor: ravel_maintain::CompactorConfig {
                max_query_duration_ns: 0,
                head_cache_ttl_ns: 0,
                clock_skew_allowance_ns: 0,
                ..ravel_maintain::CompactorConfig::default()
            },
            retention: ravel_maintain::RetentionConfig::default(),
            memo: ravel_maintain::scan::MaintainMemo::with_default_interval(),
            safety: MaintenanceSafetyMetrics::default(),
            ownership: MaintenanceOwnershipMetrics::new(STALLED_AFTER_INTERVALS),
            worker: ravel_maintain::WorkerSet::with_defaults(0),
        }
    }

    fn protection_horizon_ns(&self) -> i64 {
        self.compactor.protection_horizon_ns
    }

    /// The first tick clock at or past which the ingest hour open at `ack_ns`
    /// has sealed under this harness's compactor config. A request acknowledged
    /// at `ack_ns` has that hour open at its ack, and ADR-0064 (issue #1290)
    /// blocks the request's completion until the hour seals: an hour open at the
    /// ack may still receive the subject's pre-ack records, so a `.done` written
    /// before it seals would resurrect them. A tick at this instant is the first
    /// that can write the request's `.done`.
    fn ack_hour_sealed_ns(&self, ack_ns: i64) -> i64 {
        let hour = ack_ns / NS_PER_HOUR;
        (hour + 1)
            .saturating_mul(NS_PER_HOUR)
            .saturating_add(self.compactor.seal_margin_ns())
            .saturating_add(1)
    }

    /// Drive one real maintenance tick at `now_ns` over `shard_count` shards --
    /// the same `run_tick_with_clock` the running service calls, only with the
    /// clock injected so the `.dreq` sweep's `protection_horizon` wait is
    /// deterministic (CLAUDE.md: time is injected).
    async fn tick(
        &mut self,
        store: &dyn ObjectStoreBackend,
        tenant: &TenantHash,
        now_ns: i64,
        shard_count: u32,
    ) {
        let clock = ravel_maintain::FixedClock::new(now_ns);
        let live_set = self.worker.solo_live_set();
        run_tick_with_clock(
            &clock,
            store,
            tenant,
            &self.compactor,
            &self.retention,
            shard_count,
            &mut self.memo,
            &self.safety,
            &self.ownership,
            &self.worker,
            &live_set,
        )
        .await;
    }

    /// [`Self::tick`] wired to `refold` as a process whose scheduled fold runs
    /// wires it: the superseded-input sweep sends the hours a live HEAD still
    /// names to the queue the fold tick reads.
    async fn tick_with_refold(
        &mut self,
        store: &dyn ObjectStoreBackend,
        tenant: &TenantHash,
        now_ns: i64,
        shard_count: u32,
        refold: &crate::fold::RefoldQueue,
    ) {
        let clock = ravel_maintain::FixedClock::new(now_ns);
        let live_set = self.worker.solo_live_set();
        crate::maintain::run_tick_with_refold(
            &clock,
            store,
            tenant,
            &self.compactor,
            &self.retention,
            shard_count,
            &mut self.memo,
            &self.safety,
            &self.ownership,
            &self.worker,
            &live_set,
            Some(refold),
        )
        .await;
    }
}

// --- durable-store erasure oracles ----------------------------------------

/// Every `RewriteRecord` present in `(tenant, signal, shard, hour)`, decoded, in
/// key order. A published rewrite is the durable evidence the erasure pass acted
/// on the bucket.
async fn rewrite_records(
    store: &dyn ObjectStoreBackend,
    tenant: &TenantHash,
    signal: Signal,
    shard: u32,
    hour: u32,
) -> Vec<ravel_proto::commit::v1::RewriteRecord> {
    let prefix =
        keys::commit_shard_hour_prefix(tenant, signal, shard, hour).expect("bucket prefix");
    let mut found: Vec<String> = list_all(store, &prefix)
        .await
        .expect("list bucket")
        .into_iter()
        .map(|meta| meta.key)
        .filter(|key| key.contains("/rw."))
        .collect();
    found.sort();
    let mut out = Vec::with_capacity(found.len());
    for key in found {
        let got = store.get(&key, GetRange::Full).await.expect("get rewrite");
        out.push(ravel_commit::erasure::decode_rewrite(&got.data).expect("decode rewrite"));
    }
    out
}

/// The label sets a metrics rewrite record's output parts actually hold, read
/// back out of the published segment objects: the "survivors are intact" oracle
/// that reads what a query would read, not what the record claims.
async fn rewritten_metric_labels(
    store: &dyn ObjectStoreBackend,
    record: &ravel_proto::commit::v1::RewriteRecord,
) -> Vec<LabelSet> {
    use ravel_segment::{ReaderLimits, decode_catalog_v5, open_from_full};

    let limits = ReaderLimits::default();
    let mut out = Vec::new();
    for part in &record.parts {
        let key = keys::reconstruct_rewrite_part_key(record, part).expect("part key");
        let got = store.get(&key, GetRange::Full).await.expect("get part");
        let object = got.data;
        let loc = open_from_full(&object, limits).expect("open part");
        for entry in
            decode_catalog_v5(&loc.footer, loc.version, &object, limits).expect("decode catalog")
        {
            out.push(entry.entry.labels);
        }
    }
    out
}

/// Whether `data_key` is still a durable object in the store.
async fn object_exists(store: &dyn ObjectStoreBackend, data_key: &str) -> bool {
    store.get(data_key, GetRange::Full).await.is_ok()
}

// --- erasure request submission (the `erase submit` write) -----------------

/// Submit one erasure request exactly as `ravel-cli erase submit` does: a
/// validated [`ravel_proto::commit::v1::ErasureRequest`] written `CreateIfAbsent`
/// to its `.dreq` key. Returns the key.
async fn submit_erasure_request(
    store: &dyn ObjectStoreBackend,
    tenant: &TenantHash,
    signal: Signal,
    request_id: Uuid,
    subject: &str,
    now_ns: i64,
) -> String {
    submit_erasure_request_on(
        store,
        tenant,
        signal,
        request_id,
        SUBJECT_KEY,
        subject,
        now_ns,
    )
    .await
}

/// [`submit_erasure_request`] for a predicate on `key` rather than
/// [`SUBJECT_KEY`].
async fn submit_erasure_request_on(
    store: &dyn ObjectStoreBackend,
    tenant: &TenantHash,
    signal: Signal,
    request_id: Uuid,
    key: &str,
    subject: &str,
    now_ns: i64,
) -> String {
    let request = ravel_proto::commit::v1::ErasureRequest {
        format_version: ravel_commit::erasure::FORMAT_VERSION,
        tenant_hash: tenant.0.to_vec(),
        signal: ravel_commit::signal::to_proto(signal) as i32,
        request_id: request_id.to_string(),
        created_unix_ns: now_ns,
        predicate: vec![ravel_proto::commit::v1::ErasurePredicateMatcher {
            key: key.to_string(),
            value: subject.to_string(),
        }],
        window_start_ns: 0,
        window_end_ns: 0,
        reason: "dsar".to_string(),
    };
    ravel_commit::erasure::validate_request(&request).expect("valid request");
    let key = keys::erasure_request_key(tenant, signal, request_id).expect("dreq key");
    store
        .put(
            &key,
            ravel_commit::erasure::encode_request(&request),
            PutOptions::create_if_absent(),
        )
        .await
        .expect("submit .dreq");
    key
}

// === Metrics: full HTTP e2e chain =========================================

fn metric_labels(subject: &str, disc: &str) -> LabelSet {
    LabelSet::new(vec![
        Label {
            name: "__name__".to_string(),
            value: METRIC_NAME.to_string(),
        },
        Label {
            name: SUBJECT_KEY.to_string(),
            value: subject.to_string(),
        },
        // A per-bucket discriminator so the subject can appear as a distinct
        // series in more than one shard (multi-shard coverage) without two
        // segments claiming the same series id.
        Label {
            name: "host".to_string(),
            value: disc.to_string(),
        },
    ])
    .expect("valid labels")
}

/// Publish one sealed metrics bucket at ingest hour 0 in `shard`, holding the
/// erasure subject and one bystander (one sample each), tagged with `disc`. A
/// single L0 input keeps the bucket below `min_compaction_inputs`, so the tick's
/// compaction pass leaves the record set as raw L0 and the erasure rewrite is
/// what acts on it. Returns the input data object's key (the physical-absence
/// oracle target).
async fn publish_metrics_bucket(
    store: &dyn ObjectStoreBackend,
    tenant: &TenantId,
    shard: u32,
    disc: &str,
) -> String {
    let tenant_hash = tenant.hash();
    let mut series: Vec<SeriesInput> = [
        (ERASED_SUBJECT, SUBJECT_VALUE),
        (SURVIVING_SUBJECT, SURVIVOR_VALUE),
    ]
    .into_iter()
    .map(|(subject, value)| {
        let labels = metric_labels(subject, disc);
        SeriesInput {
            series_id: SeriesId::compute(tenant, METRIC_NAME, &labels).expect("series id"),
            labels,
            samples: vec![Sample {
                ts_ns: SAMPLE_TS_NS,
                value,
            }],
        }
    })
    .collect();
    series.sort_by_key(|s| s.series_id);

    let writer_id = Uuid::from_u128(0x9100 + u128::from(shard));
    let written = SegmentWriter::write(
        series,
        SegmentIdentity {
            tenant_hash: tenant_hash.0,
            shard,
            writer_id: writer_id.to_string(),
            writer_epoch: 1,
            writer_seq: 1,
        },
        IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
        },
    )
    .expect("write segment");

    let rec = record::build(NewCommitRecord {
        tenant_hash,
        signal: Signal::Metrics,
        shard,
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
        created_unix_ns: 10,
        ingest_hour_bucket: 0,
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
    data_key
}

/// Build a PromQL query app whose read cache is `cache`, so two queries against
/// it share one warm cache, over the given process memory budget.
fn build_metrics_app(
    store: Arc<dyn ObjectStoreBackend>,
    cache: ReadCache,
    tenant: &TenantId,
    shard_count: u32,
    budget: Arc<ravel_memory::MemoryBudget>,
) -> Router {
    let cli = Cli::try_parse_from(["ravel-server"]).expect("default flags parse");
    let flush_cadence = cli.resolve_flush_cadence().expect("flush cadence resolves");
    let catalog = build_catalog(
        Arc::clone(&store),
        shard_count,
        cli.cache.disable_cache,
        crate::config::DEFAULT_CACHE_MAX_BYTES,
        cli.cache.cache_dir.clone(),
        cli.cache.catalog_resolve_concurrency,
        None,
        flush_cadence.max_flush_delay,
    )
    .expect("catalog");
    let mut tokens = std::collections::HashMap::new();
    tokens.insert("acme-token".to_string(), tenant.clone());
    let state = build_app_state(
        catalog,
        store,
        Arc::new(StaticBearerTokenResolver::new(tokens)),
        Some(cache),
        ravel_query::EngineConfig::default(),
        Arc::new(ravel_query::GetLimiter::new(8).expect("nonzero permits")),
        Arc::new(crate::metrics::QueryAccountingMetrics::new(
            std::collections::HashSet::new(),
        )),
        ravel_query::QueryAdmissionController::shared(
            ravel_query::QueryConcurrencyLimit::Unlimited,
        ),
        None,
        None,
        None,
        budget,
        crate::cpu_gates::CpuGates::new(Default::default()).read,
    );
    ravel_query::http::router(state)
}

/// Run an instant PromQL query for [`METRIC_NAME`] at [`SAMPLE_TS_NS`] and return
/// the `(user_id, value)` pairs it yields.
async fn query_metric_subjects(app: &Router) -> Vec<(String, f64)> {
    let uri = format!(
        "/api/v1/query?query={METRIC_NAME}&time={}",
        SAMPLE_TS_NS / 1_000_000_000
    );
    let request = Request::builder()
        .method("GET")
        .uri(&uri)
        .header("authorization", "Bearer acme-token")
        .body(Body::empty())
        .expect("build request");
    let response = app.clone().oneshot(request).await.expect("oneshot");
    assert_eq!(response.status(), StatusCode::OK, "query must succeed");
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read body");
    let json: Value = serde_json::from_slice(&bytes).expect("parse json");
    assert_eq!(json["status"], "success", "query status: {json}");
    let mut out = Vec::new();
    for entry in json["data"]["result"]
        .as_array()
        .expect("result is an array")
    {
        let user_id = entry["metric"][SUBJECT_KEY]
            .as_str()
            .expect("user_id label")
            .to_string();
        let value: f64 = entry["value"][1]
            .as_str()
            .expect("value string")
            .parse()
            .expect("value parses as f64");
        out.push((user_id, value));
    }
    out
}

fn user_ids(pairs: &[(String, f64)]) -> Vec<String> {
    let mut ids: Vec<String> = pairs.iter().map(|(id, _)| id.clone()).collect();
    ids.sort();
    ids.dedup();
    ids
}

/// The metrics end-to-end acceptance: warm-cache immediate exclusion, a real
/// tick's rewrite with a bit-exact bystander, `.dreq` sweep past the horizon,
/// and physical absence of the input from durable storage -- across TWO shards,
/// proving one `(tenant, signal)`-scoped request reaches every shard.
///
/// Non-vacuous flip: delete the `submit_erasure_request` call. Then the
/// post-erase query returns `u123` again (the exclusion assertion fires), and no
/// input is ever superseded so the physical-absence assertion fires too. Both
/// assertions therefore depend on the pipeline, not on a query that returns
/// nothing.
#[tokio::test]
async fn metrics_erasure_reaches_query_cache_rewrite_and_physical_absence() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant_id = TenantId::new("acme");
    let tenant = tenant_id.hash();
    const SHARD_COUNT: u32 = 2;

    // Two sealed buckets: the subject appears as a distinct series in shard 0
    // and shard 1. One (tenant, Metrics) erasure request must reach both.
    let data_key_s0 = publish_metrics_bucket(store.as_ref(), &tenant_id, 0, "a").await;
    let data_key_s1 = publish_metrics_bucket(store.as_ref(), &tenant_id, 1, "b").await;

    let cache = build_cache(
        &Cli::try_parse_from(["ravel-server"]).expect("cli"),
        crate::config::DEFAULT_CACHE_MAX_BYTES,
    )
    .expect("cache enabled by default");
    // The default CLI sets no --cache-dir, so this is the RAM-only variant; hold
    // its concrete `Cache` handle to assert warming (is_empty / hit counters).
    let ReadCache::Ram(ram) = cache.clone() else {
        unreachable!("default CLI has no --cache-dir, so build_cache returns ReadCache::Ram");
    };
    let app = build_metrics_app(
        Arc::clone(&store),
        cache,
        &tenant_id,
        SHARD_COUNT,
        Arc::new(ravel_memory::MemoryBudget::unlimited()),
    );

    // Pre-erase: both subjects reachable in both shards, and the query warms the
    // read cache with the segment bytes (which include the subject's).
    let before = query_metric_subjects(&app).await;
    assert_eq!(
        user_ids(&before),
        vec![ERASED_SUBJECT.to_string(), SURVIVING_SUBJECT.to_string()],
        "pre-erase, both the subject and the bystander are reachable"
    );
    assert_eq!(
        before.iter().filter(|(id, _)| id == ERASED_SUBJECT).count(),
        2,
        "the subject is present as a distinct series in both shards pre-erase"
    );
    assert!(
        !ram.is_empty(),
        "the pre-erase query must have warmed the read cache with the segment bytes"
    );

    // Submit the erasure request. THIS is the flip line: remove
    // it and the two post-erase exclusion assertions below both fail.
    let request_id = Uuid::from_u128(0xE7A5);
    let dreq_key = submit_erasure_request(
        store.as_ref(),
        &tenant,
        Signal::Metrics,
        request_id,
        ERASED_SUBJECT,
        TEST_NOW_NS,
    )
    .await;
    let done_key =
        keys::erasure_completion_key(&tenant, Signal::Metrics, request_id).expect("done key");

    // Immediate exclusion from the WARM cache: the scan-time filter runs
    // post-cache, so the subject is gone even though its bytes are still cached
    // AND still physically present in the durable input objects.
    //
    // Snapshot the cache's hit counter before the post-erase query so the
    // assertion after it proves the exclusion held ON A CACHE HIT: the query
    // served the segment bytes from the warm cache (not a re-fetch from store)
    // and STILL filtered the subject, direct evidence the ADR-0064 scan-time
    // filter runs after the cache, not that the cache was merely warm.
    let hits_before = ram.metrics().snapshot().hits;
    let after = query_metric_subjects(&app).await;
    assert!(
        ram.metrics().snapshot().hits > hits_before,
        "the post-erase query must be served FROM the warm cache (a cache hit), not re-fetched \
         from store: only then does its exclusion of the subject prove the scan-time filter runs \
         post-cache"
    );
    assert_eq!(
        user_ids(&after),
        vec![SURVIVING_SUBJECT.to_string()],
        "post-erase, a query resolving after the request ack excludes the subject from the warm cache"
    );
    assert!(
        object_exists(store.as_ref(), &data_key_s0).await
            && object_exists(store.as_ref(), &data_key_s1).await,
        "exclusion is immediate and logical: the durable input objects still hold the subject's \
         bytes at this point, so the query filtered them, it did not read an emptied store"
    );

    // A real tick at TEST_NOW_NS: ingest hour 0 is long sealed, so the rewrite
    // runs in both shards. But TEST_NOW_NS is the opening instant of ingest hour
    // 10_000, the hour open at this request's ack, and that hour is still
    // unsealed here, so ADR-0064 (issue #1290) blocks completion: the rewrite
    // lands, the `.done` does not.
    let mut harness = TickHarness::new();
    harness
        .tick(store.as_ref(), &tenant, TEST_NOW_NS, SHARD_COUNT)
        .await;

    for shard in 0..SHARD_COUNT {
        let records = rewrite_records(store.as_ref(), &tenant, Signal::Metrics, shard, 0).await;
        assert_eq!(
            records.len(),
            1,
            "shard {shard} must carry exactly one RewriteRecord after the tick"
        );
        let record = &records[0];
        assert_eq!(record.drops.len(), 1, "the one pending request is applied");
        assert_eq!(record.drops[0].request_id, request_id.to_string());
        assert_eq!(
            record.drops[0].dropped_count, 1,
            "exactly the subject's one sample is dropped in shard {shard}"
        );
        let survivors = rewritten_metric_labels(store.as_ref(), record).await;
        assert_eq!(
            survivors,
            vec![metric_labels(
                SURVIVING_SUBJECT,
                if shard == 0 { "a" } else { "b" }
            )],
            "only the bystander series survives the rewrite in shard {shard}"
        );
    }

    // Completion is blocked BECAUSE the ack-open hour (10_000) is unsealed at
    // TEST_NOW_NS, not because the rewrite is missing: the records above prove it
    // ran. No `.done` yet, and the request stays pending with its `.dreq`.
    assert!(
        !object_exists(store.as_ref(), &done_key).await,
        "the ack-open ingest hour 10_000 is unsealed at TEST_NOW_NS, so completion is blocked: \
         the rewrite landed in both shards but no .done is written this tick (ADR-0064, #1290)"
    );
    assert!(
        object_exists(store.as_ref(), &dreq_key).await,
        "the request stays pending on the unsealed ack-open hour, so its .dreq survives"
    );

    // A fold publishes the tenant's first HEAD, the newer HEAD version the
    // rewritten buckets wait for (ADR-4747, the fold race amendment). Then
    // advance past the ack-open hour's seal bound; the request now completes
    // (every in-scope bucket, including the once-open ack hour, is accounted
    // for).
    fold_once(
        store.clone(),
        &tenant,
        Signal::Metrics,
        SHARD_COUNT,
        TEST_NOW_NS,
    )
    .await;
    let ack_sealed_ns = harness.ack_hour_sealed_ns(TEST_NOW_NS);
    harness
        .tick(store.as_ref(), &tenant, ack_sealed_ns, SHARD_COUNT)
        .await;

    assert!(
        object_exists(store.as_ref(), &done_key).await,
        "once the ack-open hour seals and a fold has published a HEAD, every in-scope bucket \
         carries the request, so the tick writes .done"
    );
    assert!(
        object_exists(store.as_ref(), &dreq_key).await,
        ".dreq survives until protection_horizon has elapsed past .done"
    );

    // Past the horizon: the `.dreq` (which carries the subject identifier) is
    // swept, and the superseded input objects are physically deleted.
    let past_horizon = ack_sealed_ns + harness.protection_horizon_ns() + 1;
    harness
        .tick(store.as_ref(), &tenant, past_horizon, SHARD_COUNT)
        .await;

    assert!(
        object_exists(store.as_ref(), &done_key).await,
        ".done is permanent erasure evidence"
    );
    assert!(
        !object_exists(store.as_ref(), &dreq_key).await,
        ".dreq must be swept once its .done is older than protection_horizon"
    );
    assert!(
        !object_exists(store.as_ref(), &data_key_s0).await
            && !object_exists(store.as_ref(), &data_key_s1).await,
        "physical absence: the pre-rewrite input objects holding the subject's bytes are \
         superseded and swept from durable storage"
    );

    // Post-sweep, the `.dreq` is gone, so exclusion now rests PURELY on the
    // physical rewrite: a fresh query still excludes the subject and returns the
    // bystander's sample value bit-exact.
    let cold_cache = build_cache(
        &Cli::try_parse_from(["ravel-server"]).expect("cli"),
        crate::config::DEFAULT_CACHE_MAX_BYTES,
    )
    .expect("cache");
    let fresh_app = build_metrics_app(
        Arc::clone(&store),
        cold_cache,
        &tenant_id,
        SHARD_COUNT,
        Arc::new(ravel_memory::MemoryBudget::unlimited()),
    );
    let post_sweep = query_metric_subjects(&fresh_app).await;
    assert_eq!(
        user_ids(&post_sweep),
        vec![SURVIVING_SUBJECT.to_string()],
        "after the .dreq is swept, the subject stays excluded on the strength of the physical \
         rewrite alone"
    );
    for (_, value) in post_sweep.iter().filter(|(id, _)| id == SURVIVING_SUBJECT) {
        assert_eq!(
            value.to_bits(),
            SURVIVOR_VALUE.to_bits(),
            "the bystander's sample payload survives the rewrite bit-exact"
        );
    }
}

/// Counts the PUTs and GETs a test cares about, by exact key, and forwards
/// every call to the store it wraps.
struct KeyCountingStore {
    inner: Arc<dyn ObjectStoreBackend>,
    puts: std::sync::Mutex<std::collections::HashMap<String, u64>>,
    gets: std::sync::Mutex<std::collections::HashMap<String, u64>>,
}

impl KeyCountingStore {
    fn new(inner: Arc<dyn ObjectStoreBackend>) -> Self {
        Self {
            inner,
            puts: Default::default(),
            gets: Default::default(),
        }
    }

    fn puts_of(&self, key: &str) -> u64 {
        self.puts
            .lock()
            .expect("lock")
            .get(key)
            .copied()
            .unwrap_or(0)
    }

    fn gets_of(&self, key: &str) -> u64 {
        self.gets
            .lock()
            .expect("lock")
            .get(key)
            .copied()
            .unwrap_or(0)
    }
}

#[async_trait::async_trait]
impl ObjectStoreBackend for KeyCountingStore {
    async fn put(
        &self,
        key: &str,
        data: bytes::Bytes,
        opts: PutOptions,
    ) -> Result<ravel_object_store::PutOutcome, ravel_object_store::StoreError> {
        *self
            .puts
            .lock()
            .expect("lock")
            .entry(key.to_string())
            .or_default() += 1;
        self.inner.put(key, data, opts).await
    }

    async fn get(
        &self,
        key: &str,
        range: GetRange,
    ) -> Result<ravel_object_store::GetOutcome, ravel_object_store::StoreError> {
        *self
            .gets
            .lock()
            .expect("lock")
            .entry(key.to_string())
            .or_default() += 1;
        self.inner.get(key, range).await
    }

    async fn head(
        &self,
        key: &str,
    ) -> Result<ravel_object_store::ObjectMeta, ravel_object_store::StoreError> {
        self.inner.head(key).await
    }

    async fn list(
        &self,
        prefix: &str,
        page: Option<ravel_object_store::PageToken>,
    ) -> Result<ravel_object_store::ListPage, ravel_object_store::StoreError> {
        self.inner.list(prefix, page).await
    }

    async fn list_after(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        page: Option<ravel_object_store::PageToken>,
    ) -> Result<ravel_object_store::ListPage, ravel_object_store::StoreError> {
        self.inner.list_after(prefix, start_after, page).await
    }

    async fn list_delimited(
        &self,
        prefix: &str,
    ) -> Result<ravel_object_store::DelimitedList, ravel_object_store::StoreError> {
        self.inner.list_delimited(prefix).await
    }

    async fn delete(&self, key: &str) -> Result<(), ravel_object_store::StoreError> {
        self.inner.delete(key).await
    }

    fn capabilities(&self) -> ravel_object_store::Capabilities {
        self.inner.capabilities()
    }
}

/// Publish one sealed L0 input at ingest hour 0 of metrics shard 0 holding
/// the erasure subject's series, as writer sequence `seq`. Returns its
/// identity and its commit record's key.
async fn publish_subject_l0(
    store: &dyn ObjectStoreBackend,
    tenant: &TenantId,
    seq: u64,
) -> (ravel_proto::commit::v1::CompactionInputIdentity, String) {
    publish_subject_l0_in(store, tenant, seq, 0).await
}

/// [`publish_subject_l0`] at ingest hour `hour`, the sample
/// [`SAMPLE_TS_NS`] past the hour's start.
async fn publish_subject_l0_in(
    store: &dyn ObjectStoreBackend,
    tenant: &TenantId,
    seq: u64,
    hour: u32,
) -> (ravel_proto::commit::v1::CompactionInputIdentity, String) {
    publish_subject_l0_on(store, tenant, 0, seq, hour, false).await
}

/// [`publish_subject_l0_in`] in metrics shard `shard`, with a bystander's
/// series beside the subject's when `bystander`.
async fn publish_subject_l0_on(
    store: &dyn ObjectStoreBackend,
    tenant: &TenantId,
    shard: u32,
    seq: u64,
    hour: u32,
    bystander: bool,
) -> (ravel_proto::commit::v1::CompactionInputIdentity, String) {
    let tenant_hash = tenant.hash();
    let hour_start_ns = i64::from(hour) * NS_PER_HOUR;
    let mut subjects = vec![(ERASED_SUBJECT, SUBJECT_VALUE)];
    if bystander {
        subjects.push((SURVIVING_SUBJECT, SURVIVOR_VALUE));
    }
    let mut series: Vec<SeriesInput> = subjects
        .into_iter()
        .map(|(subject, value)| {
            let labels = metric_labels(subject, "a");
            SeriesInput {
                series_id: SeriesId::compute(tenant, METRIC_NAME, &labels).expect("series id"),
                labels,
                samples: vec![Sample {
                    ts_ns: hour_start_ns + SAMPLE_TS_NS,
                    value,
                }],
            }
        })
        .collect();
    series.sort_by_key(|s| s.series_id);
    let writer_id = Uuid::from_u128(0x9200 + u128::from(seq));
    let written = SegmentWriter::write(
        series,
        SegmentIdentity {
            tenant_hash: tenant_hash.0,
            shard,
            writer_id: writer_id.to_string(),
            writer_epoch: 1,
            writer_seq: seq,
        },
        IngestBounds {
            min_ingest_ts_ns: hour_start_ns,
            max_ingest_ts_ns: hour_start_ns,
        },
    )
    .expect("write segment");
    let rec = record::build(NewCommitRecord {
        tenant_hash,
        signal: Signal::Metrics,
        shard,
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
        created_unix_ns: hour_start_ns + 10 + seq as i64,
        ingest_hour_bucket: hour,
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
    let commit_key = keys::commit_key_for_record(&rec).expect("commit key");
    (
        ravel_proto::commit::v1::CompactionInputIdentity {
            writer_id: writer_id.to_string(),
            writer_epoch: 1,
            writer_seq: seq,
        },
        commit_key,
    )
}

/// Forge a rewrite at `(Metrics, shard 0, hour 0)` that supersedes only
/// `superseded` and names `request_id` in its drops. A real rewrite pass
/// supersedes the whole live input set; this one leaves any other live L0
/// serving the subject, so ravel-maintain's `resolve_live_record` picks it as
/// the single live record and reports the request `AlreadyApplied`, while the
/// catalog resolver still serves the subject.
///
/// Its one part is a real segment holding a bystander's sample at
/// `event_ts_ns`, PUT before the record as a rewrite pass does: a pass over a
/// live rewrite that names a pending request fails on an absent part (#5403).
pub(crate) async fn forge_partial_rewrite(
    store: &dyn ObjectStoreBackend,
    tenant_id: &TenantId,
    superseded: &ravel_proto::commit::v1::CompactionInputIdentity,
    request_id: Uuid,
    event_ts_ns: i64,
) {
    let tenant = tenant_id.hash();
    let labels = metric_labels(SURVIVING_SUBJECT, "a");
    let series_id = SeriesId::compute(tenant_id, METRIC_NAME, &labels).expect("series id");
    let written = SegmentWriter::write(
        vec![SeriesInput {
            series_id,
            labels,
            samples: vec![Sample {
                ts_ns: event_ts_ns,
                value: SURVIVOR_VALUE,
            }],
        }],
        SegmentIdentity {
            tenant_hash: tenant.0,
            shard: 0,
            writer_id: superseded.writer_id.clone(),
            writer_epoch: superseded.writer_epoch,
            writer_seq: superseded.writer_seq,
        },
        IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
        },
    )
    .expect("write rewrite part");
    let part = ravel_proto::commit::v1::CompactionPart {
        part_index: 0,
        first_series_id: series_id.0.to_vec(),
        last_series_id: series_id.0.to_vec(),
        content_hash: written.summary.blake3.to_vec(),
        object_size: written.bytes.len() as u64,
        sample_count: written.summary.sample_count,
        series_count: written.summary.series_count,
        run_count: 1,
        min_event_ts_ns: written.summary.min_event_ts_ns,
        max_event_ts_ns: written.summary.max_event_ts_ns,
        segment_format_version: u32::from(ravel_segment::SegmentVersion::CURRENT.number()),
        declared_column_stats: Vec::new(),
    };
    let inputs = vec![superseded.clone()];
    let applied = vec![request_id.to_string()];
    let input_set_hash =
        ravel_commit::erasure::compute_rewrite_input_set_hash(&inputs, None, &applied);
    let record = ravel_proto::commit::v1::RewriteRecord {
        format_version: 1,
        tenant_hash: tenant.0.to_vec(),
        signal: ravel_commit::signal::to_proto(Signal::Metrics) as i32,
        shard: 0,
        ingest_hour_bucket: 0,
        inputs,
        input_set_hash: input_set_hash.to_vec(),
        parts: vec![part],
        drops: vec![ravel_proto::commit::v1::RewriteDrop {
            request_id: request_id.to_string(),
            dropped_count: 1,
        }],
        created_unix_ns: 20,
        superseded_record_key: String::new(),
        count_index: None,
    };
    ravel_commit::erasure::validate_rewrite(&record).expect("forged rewrite is valid");
    let part_key =
        keys::reconstruct_rewrite_part_key(&record, &record.parts[0]).expect("rewrite part key");
    store
        .put(&part_key, written.bytes, PutOptions::default())
        .await
        .expect("put forged rewrite part");
    let key = keys::rewrite_record_key_for(&record).expect("rewrite record key");
    store
        .put(
            &key,
            ravel_commit::erasure::encode_rewrite(&record),
            PutOptions::create_if_absent(),
        )
        .await
        .expect("put forged rewrite");
}

/// Whether the rewrite record at `rewrite_key` names at least one part and
/// every part it names is present.
async fn rewrite_parts_present(store: &dyn ObjectStoreBackend, rewrite_key: &str) -> bool {
    let got = store
        .get(rewrite_key, GetRange::Full)
        .await
        .expect("get rewrite record");
    let record = ravel_commit::erasure::decode_rewrite(&got.data).expect("decode rewrite record");
    for part in &record.parts {
        let key = keys::reconstruct_rewrite_part_key(&record, part).expect("rewrite part key");
        if !object_exists(store, &key).await {
            return false;
        }
    }
    !record.parts.is_empty()
}

/// Delete the L0 input whose commit record is `commit_key`, record and data
/// object both: what a sweep of a superseded input leaves behind. Returns the
/// data object's key.
async fn sweep_l0_input(store: &dyn ObjectStoreBackend, commit_key: &str) -> String {
    let got = store
        .get(commit_key, GetRange::Full)
        .await
        .expect("get commit record");
    let rec = record::decode(&got.data).expect("decode commit record");
    let data_key = keys::reconstruct_data_key(&rec).expect("data key");
    store
        .delete(commit_key)
        .await
        .expect("delete commit record");
    store.delete(&data_key).await.expect("delete data object");
    data_key
}

/// Every key under `(tenant, Metrics, shard 0, hour 0)`'s commit prefix.
async fn hour_zero_commit_keys(store: &dyn ObjectStoreBackend, tenant: &TenantHash) -> Vec<String> {
    let prefix =
        keys::commit_shard_hour_prefix(tenant, Signal::Metrics, 0, 0).expect("bucket prefix");
    list_all(store, &prefix)
        .await
        .expect("list bucket")
        .into_iter()
        .map(|meta| meta.key)
        .collect()
}

/// The served-set state every completion attempt below runs over: two live
/// L0 inputs in sealed hour 0, both holding the subject, and a rewrite that
/// supersedes only the first and names the request, acknowledged at
/// [`TEST_NOW_NS`]. Returns the second input's commit key, the `.dreq` key
/// and the `.done` key.
async fn served_set_fixture(
    store: &dyn ObjectStoreBackend,
    tenant_id: &TenantId,
    request_id: Uuid,
) -> (String, String, String) {
    let tenant = tenant_id.hash();
    let (l0_one, _) = publish_subject_l0(store, tenant_id, 1).await;
    let (_, l0_two_commit) = publish_subject_l0(store, tenant_id, 2).await;
    forge_partial_rewrite(store, tenant_id, &l0_one, request_id, SAMPLE_TS_NS).await;
    let dreq_key = submit_erasure_request(
        store,
        &tenant,
        Signal::Metrics,
        request_id,
        ERASED_SUBJECT,
        TEST_NOW_NS,
    )
    .await;
    let done_key =
        keys::erasure_completion_key(&tenant, Signal::Metrics, request_id).expect("done key");
    (l0_two_commit, dreq_key, done_key)
}

/// One production erasure pass (`crate::maintain::run_erasure_pass`, the
/// rewrite, completion and `.dreq` sweep a tick runs) at `now_ns`.
async fn erasure_pass_at(
    store: &dyn ObjectStoreBackend,
    harness: &mut TickHarness,
    tenant: &TenantHash,
    now_ns: i64,
) {
    crate::maintain::run_erasure_pass(
        store,
        &ravel_maintain::FixedClock::new(now_ns),
        &harness.compactor,
        &ravel_maintain::NoLeases,
        tenant,
        Signal::Metrics,
        1,
        &mut harness.memo,
        &harness.safety,
    )
    .await;
}

/// One catalog fold of `(tenant, signal)` at `now_ns` over `store`, with the
/// server's catalog config. A request that has a rewrite outside a bucket
/// holding a retention tombstone completes only on a HEAD at a version
/// different from the one the erasure pass first read after it listed the
/// rewrite record (ADR-4747, the fold race amendment), so a test
/// that expects a completion folds between the pass that first lists the
/// record and the pass that completes. Asserts the fold published a HEAD.
pub(crate) async fn fold_once(
    store: Arc<dyn ObjectStoreBackend>,
    tenant: &TenantHash,
    signal: Signal,
    shard_count: u32,
    now_ns: i64,
) {
    let catalog = ravel_catalog::Catalog::new(
        store,
        ravel_catalog::CatalogConfig {
            shard_count,
            ..crate::query::server_catalog_config_base()
        },
    )
    .expect("catalog");
    let report = catalog
        .fold(tenant, signal, Uuid::from_u128(0xF01D), now_ns, &[], None)
        .await
        .expect("fold");
    assert!(!report.no_op, "the fold publishes a HEAD: {report:?}");
}

const COMPLETION_NOT_SERVED: &str =
    "erasure: a completion is written only when no pre-rewrite object is still served";
const COMPLETION_OPEN_BUCKETS_JUDGED: &str =
    "erasure: a completion is written only once every bucket open at its acknowledgement is judged";

/// CompletionImpliesNoPreRewriteExposure (ADR-4326), through the served-set
/// branch of the completion gate. Every completion attempt runs at a clock
/// where every in-scope bucket is sealed (hour 0 and the ack-open hour), so
/// the unsealed-bucket branch withholds nothing. The only thing that withholds
/// `.done` is a store-visible L0 input the catalog resolver still serves for
/// the subject: the second input, which the bucket's rewrite does not
/// supersede. Once that input's commit record and data object are gone, as a
/// sweep of a superseded input leaves them, hour 0 is still sealed, still
/// untombstoned and still read record by record, but the resolver finds
/// nothing serving the subject: that pass takes the rewrite record's first
/// sight, and after a fold the next pass writes `.done`. The
/// `complete-ignores-served-set` mutant arm writes `.done` on the first
/// attempt, and the property evaluates false.
#[tokio::test]
async fn completion_waits_for_the_served_set() {
    let mut harness = TickHarness::new();
    let sealed_ns = harness.ack_hour_sealed_ns(TEST_NOW_NS);
    let tenant_id = TenantId::new("acme");
    let tenant = tenant_id.hash();
    for hour in [0, (TEST_NOW_NS / NS_PER_HOUR) as u32] {
        assert!(
            ravel_maintain::Bucket::new(tenant, Signal::Metrics, 0, hour)
                .is_sealed(sealed_ns, &harness.compactor),
            "in-scope hour {hour} is sealed at every completion attempt"
        );
    }

    // --- Part A: the shipped served-set gate -----------------------------
    {
        let store = KeyCountingStore::new(Arc::new(MemoryStore::new()));
        let request_id = Uuid::from_u128(0x5E12);
        let (l0_two_commit, dreq_key, done_key) =
            served_set_fixture(&store, &tenant_id, request_id).await;
        let l0_two_gets = store.gets_of(&l0_two_commit);
        let rewrite_key = hour_zero_commit_keys(&store, &tenant)
            .await
            .into_iter()
            .find(|key| key.contains("/rw."))
            .expect("the forged rewrite record");
        assert!(
            rewrite_parts_present(&store, &rewrite_key).await,
            "the forged rewrite's parts are stored, so no pass below defers on an absent part"
        );
        let rewrite_gets = store.gets_of(&rewrite_key);

        erasure_pass_at(&store, &mut harness, &tenant, sealed_ns).await;
        let pass_one_rewrite_gets = store.gets_of(&rewrite_key) - rewrite_gets;
        assert_eq!(
            pass_one_rewrite_gets, 2,
            "pass 1 reads the rewrite record in the rewrite pass and the completion gate"
        );
        assert!(
            !object_exists(&store, &done_key).await,
            "the second L0 input still serves the subject, so the completion is withheld"
        );
        assert_eq!(store.puts_of(&done_key), 0, "no .done PUT is attempted");
        assert_eq!(
            store.gets_of(&l0_two_commit) - l0_two_gets,
            1,
            "the completion gate reads the still-served input's commit record once"
        );
        assert!(
            object_exists(&store, &dreq_key).await,
            "the request stays pending while the served set blocks it"
        );

        let l0_two_data = sweep_l0_input(&store, &l0_two_commit).await;
        assert!(!object_exists(&store, &l0_two_data).await);
        let hour_zero = hour_zero_commit_keys(&store, &tenant).await;
        assert!(
            !hour_zero.iter().any(|key| matches!(
                keys::partition_bucket_entry(key),
                Ok(keys::BucketEntry::Tombstone(_))
            )),
            "hour 0 carries no tombstone at pass 2: {hour_zero:?}"
        );
        assert!(
            !hour_zero.contains(&l0_two_commit),
            "the second input's commit record is gone"
        );
        // Pass 2 is the first whose served set leaves the request open, so it
        // gathers the chain and takes the rewrite record's first sight: the
        // tenant has no HEAD, which never completes a request with a rewrite
        // (ADR-4747, the fold race amendment).
        let rewrite_gets = store.gets_of(&rewrite_key);
        erasure_pass_at(&store, &mut harness, &tenant, sealed_ns).await;
        assert!(
            !object_exists(&store, &done_key).await,
            "pass 2 takes the first sight of the rewrite record and writes no .done"
        );
        assert_eq!(store.puts_of(&done_key), 0, "no .done PUT on pass 2");
        // The completion gate decodes the bucket's rewrite record as pass 1
        // did, so pass 2 went past the tombstone check. With the served set
        // clear, the HEAD check's chain gather reads it once more (pass 1's
        // served set blocked the request, so its check read nothing).
        assert_eq!(
            store.gets_of(&rewrite_key) - rewrite_gets,
            pass_one_rewrite_gets + 1,
            "pass 2 reads hour 0's rewrite record as pass 1 did, plus the HEAD check's gather"
        );

        // A fold publishes the HEAD version pass 3 completes on.
        fold_once(store.inner.clone(), &tenant, Signal::Metrics, 1, sealed_ns).await;
        let rewrite_gets = store.gets_of(&rewrite_key);
        erasure_pass_at(&store, &mut harness, &tenant, sealed_ns).await;
        assert!(
            object_exists(&store, &done_key).await,
            "once no in-scope bucket serves the subject and HEAD moved, the completion is written"
        );
        assert_eq!(store.puts_of(&done_key), 1, "exactly one .done PUT");
        // Pass 3 reads the record as pass 2 did, once more to fill the
        // completion's bucket_drops, and the invariants build's served-set
        // re-read runs both gate reads again.
        assert_eq!(
            store.gets_of(&rewrite_key) - rewrite_gets,
            pass_one_rewrite_gets + 1 + 1 + 2 * u64::from(ravel_invariant::EVALUATES),
            "pass 3 reads hour 0's rewrite record as pass 2 did, plus the bucket_drops read and \
             the evidence's re-read"
        );

        if capturing() {
            let found = evaluations(COMPLETION_NOT_SERVED, &request_id.to_string());
            assert_eq!(
                found.len(),
                1,
                "the one completion write is judged against the re-read served set: {found:?}"
            );
            assert!(
                found.iter().all(|(held, _)| *held),
                "CompletionImpliesNoPreRewriteExposure never evaluates false on the shipped \
                 gate: {found:?}"
            );
        }
    }

    // --- Part B: the complete-ignores-served-set mutant arm --------------
    // No-op in a default build, where `scoped_mutant` returns `None`.
    let Some(_mutant) = scoped_mutant("lifecycle/complete-ignores-served-set") else {
        return;
    };
    let store = MemoryStore::new();
    let request_id = Uuid::from_u128(0x5E13);
    let (_, _, done_key) = served_set_fixture(&store, &tenant_id, request_id).await;
    erasure_pass_at(&store, &mut harness, &tenant, sealed_ns).await;
    assert!(
        object_exists(&store, &done_key).await,
        "the complete-ignores-served-set mutant writes .done while the second input still serves \
         the subject"
    );
    if !capturing() {
        return;
    }
    let found = evaluations(COMPLETION_NOT_SERVED, &request_id.to_string());
    assert!(
        found.iter().any(|(held, _)| !held),
        "CompletionImpliesNoPreRewriteExposure must evaluate false under the mutant: {found:?}"
    );
}

/// The lifecycle-gc workload's situation for the `complete-ignores-served-set`
/// mutant (issue #4552). The subject's only record sits in the ingest hour open
/// at the request's acknowledgement, and the completion attempt runs before
/// that hour seals. The shipped gate withholds `.done`, because
/// `bucket_erasure_completion` blocks every request in scope of a bucket it may
/// not judge yet. The mutant drops that block with the rest of
/// `catalog_blocked` and writes `.done` while the record is still served, so
/// CompletionCoversEveryBucketOpenAtRequest must evaluate false, while
/// CompletionImpliesNoPreRewriteExposure, which judges only buckets the gate may
/// judge, holds (ADR-4326, the completion-mutant amendment).
#[tokio::test]
async fn mutant_completion_over_the_unsealed_ack_hour_is_judged() {
    let mut harness = TickHarness::new();
    let tenant_id = TenantId::new("acme");
    let tenant = tenant_id.hash();
    let ack_hour = (TEST_NOW_NS / NS_PER_HOUR) as u32;
    let ack_ns = TEST_NOW_NS + 60 * 1_000_000_000;
    let pass_ns = ack_ns + 20 * 1_000_000_000;
    assert!(
        !ravel_maintain::Bucket::new(tenant, Signal::Metrics, 0, ack_hour)
            .is_sealed(pass_ns, &harness.compactor),
        "the ack-open hour is unsealed at the completion attempt"
    );
    async fn fixture(
        store: &MemoryStore,
        tenant_id: &TenantId,
        request_id: Uuid,
        hour: u32,
        ack_ns: i64,
    ) -> String {
        let tenant = tenant_id.hash();
        publish_subject_l0_in(store, tenant_id, 1, hour).await;
        submit_erasure_request(
            store,
            &tenant,
            Signal::Metrics,
            request_id,
            ERASED_SUBJECT,
            ack_ns,
        )
        .await;
        keys::erasure_completion_key(&tenant, Signal::Metrics, request_id).expect("done key")
    }

    let shipped_id = Uuid::from_u128(0x4552_0001);
    let store = MemoryStore::new();
    let done_key = fixture(&store, &tenant_id, shipped_id, ack_hour, ack_ns).await;
    erasure_pass_at(&store, &mut harness, &tenant, pass_ns).await;
    assert!(
        !object_exists(&store, &done_key).await,
        "the shipped gate withholds .done while the ack-open hour is unsealed"
    );

    let Some(_mutant) = scoped_mutant("lifecycle/complete-ignores-served-set") else {
        return;
    };
    let mutant_id = Uuid::from_u128(0x4552_0002);
    let store = MemoryStore::new();
    let done_key = fixture(&store, &tenant_id, mutant_id, ack_hour, ack_ns).await;
    erasure_pass_at(&store, &mut harness, &tenant, pass_ns).await;
    assert!(
        object_exists(&store, &done_key).await,
        "the mutant writes .done while the ack-open hour still serves the subject"
    );
    if !capturing() {
        return;
    }
    let of_request = |message| evaluations(message, &mutant_id.to_string());
    let open = of_request(COMPLETION_OPEN_BUCKETS_JUDGED);
    assert_eq!(
        open.iter().map(|(held, _)| *held).collect::<Vec<_>>(),
        vec![false],
        "CompletionCoversEveryBucketOpenAtRequest judges the mutant's one .done write and \
         evaluates false: {open:?}"
    );
    // The split: the bucket the gate may not judge is left out of the
    // served-set evidence, so that property holds for the same write.
    let served = of_request(COMPLETION_NOT_SERVED);
    assert_eq!(
        served.iter().map(|(held, _)| *held).collect::<Vec<_>>(),
        vec![true],
        "CompletionImpliesNoPreRewriteExposure judges the same write and holds: {served:?}"
    );
}

/// The gate's scope at acknowledgement adds the clock-skew allowance, so a
/// bucket that opens within it after the ack blocks completion while it is
/// unsealed. Here the ack falls two minutes before its hour ends, the pass runs
/// once that hour has sealed, and the subject's record sits in the next hour,
/// which opened inside the allowance and is still unsealed. The shipped gate
/// withholds `.done`; under the mutant, CompletionCoversEveryBucketOpenAtRequest
/// must count that next hour and evaluate false.
#[tokio::test]
async fn mutant_completion_over_a_bucket_inside_the_skew_allowance_is_judged() {
    let mut harness = TickHarness::new();
    harness.compactor.clock_skew_allowance_ns = 300 * 1_000_000_000;
    let tenant_id = TenantId::new("acme");
    let tenant = tenant_id.hash();
    let ack_hour = (TEST_NOW_NS / NS_PER_HOUR) as u32;
    let next_hour = ack_hour + 1;
    let ack_ns = TEST_NOW_NS + NS_PER_HOUR - 120 * 1_000_000_000;
    let pass_ns = harness.ack_hour_sealed_ns(ack_ns);
    let bucket = |hour| ravel_maintain::Bucket::new(tenant, Signal::Metrics, 0, hour);
    assert!(
        bucket(ack_hour).is_sealed(pass_ns, &harness.compactor),
        "the ack hour is sealed at the completion attempt"
    );
    assert!(
        !bucket(next_hour).is_sealed(pass_ns, &harness.compactor),
        "the next hour is unsealed at the completion attempt"
    );
    assert!(
        bucket(next_hour).start_ns() > ack_ns
            && bucket(next_hour).start_ns() <= ack_ns + harness.compactor.clock_skew_allowance_ns,
        "the next hour opens after the ack, inside the clock-skew allowance"
    );

    let attempt = |request_id: Uuid| {
        let tenant_id = tenant_id.clone();
        async move {
            let store = MemoryStore::new();
            publish_subject_l0_in(&store, &tenant_id, 1, next_hour).await;
            submit_erasure_request(
                &store,
                &tenant,
                Signal::Metrics,
                request_id,
                ERASED_SUBJECT,
                ack_ns,
            )
            .await;
            let done_key = keys::erasure_completion_key(&tenant, Signal::Metrics, request_id)
                .expect("done key");
            (store, done_key)
        }
    };

    let shipped_id = Uuid::from_u128(0x4552_0003);
    let (store, done_key) = attempt(shipped_id).await;
    erasure_pass_at(&store, &mut harness, &tenant, pass_ns).await;
    assert!(
        !object_exists(&store, &done_key).await,
        "the shipped gate withholds .done while the next hour is unsealed and in scope"
    );

    let Some(_mutant) = scoped_mutant("lifecycle/complete-ignores-served-set") else {
        return;
    };
    let mutant_id = Uuid::from_u128(0x4552_0004);
    let (store, done_key) = attempt(mutant_id).await;
    erasure_pass_at(&store, &mut harness, &tenant, pass_ns).await;
    assert!(
        object_exists(&store, &done_key).await,
        "the mutant writes .done over the block"
    );
    if !capturing() {
        return;
    }
    let open: Vec<bool> = evaluations(COMPLETION_OPEN_BUCKETS_JUDGED, &mutant_id.to_string())
        .into_iter()
        .map(|(held, _)| held)
        .collect();
    assert_eq!(
        open,
        vec![false],
        "CompletionCoversEveryBucketOpenAtRequest counts the bucket inside the skew allowance"
    );
}

// === Metrics with key-index leaves and the label index on =================

/// The metrics chain again, with the fold building the ADR-3694 decision 2
/// `label_value` leaf: the erasure gate holds the leaf build while the request
/// is pending, the first fold after the `.dreq` sweep builds a leaf without the
/// erased values, and the catalog sweep reaps the stale leaf.
mod metrics_leaves {
    use super::*;
    use std::time::Duration;

    use ravel_catalog::{
        Catalog, CatalogConfig, KeyIndexLeafLimits, PartLimits, decode_head, decode_part,
        verify_key_index_leaf,
    };
    use ravel_proto::catalog::v1::SnapshotHead;
    use ravel_segment::{ReaderLimits, decode_catalog_v5, label_dict_strings, open_from_full};

    use crate::fold::RefoldQueue;

    const SHARD_COUNT: u32 = 2;
    /// The erasure subject's `instance`, and the one value its second series
    /// carries that no other series does.
    const ERASED_INSTANCE: &str = "instance-erased";
    const ERASED_ONLY_JOB: &str = "job-erased-only";
    /// The survivor differs from the subject's first series only in
    /// `instance`.
    const SURVIVING_INSTANCE: &str = "instance-kept";
    const SHARED_JOB: &str = "job-shared";
    /// The one series of the shard-1 object, which no erasure touches.
    const OTHER_INSTANCE: &str = "instance-other";
    /// Pseudo-random samples per series, so each object's data bytes keep
    /// its share of the leaf within the default 1% byte cap.
    const SAMPLES: usize = 10_000;
    /// The first sample: one minute into ingest hour 0.
    const BASE_TS_NS: i64 = 60_000_000_000;
    /// The instant every query reads at, inside every series' samples.
    const QUERY_TIME_S: i64 = BASE_TS_NS / 1_000_000_000 + 2;

    /// A published data object: its key and its content hash.
    struct Published {
        data_key: String,
        content_hash: [u8; 32],
    }

    /// `key8` of a `Str` key-index value (`ravel_codec::key_idx::key8_str`):
    /// the first 8 bytes of the unkeyed blake3.
    fn key8(value: &str) -> [u8; 8] {
        let mut out = [0u8; 8];
        out.copy_from_slice(&blake3::hash(value.as_bytes()).as_bytes()[..8]);
        out
    }

    fn labels(instance: &str, job: &str) -> LabelSet {
        LabelSet::new(vec![
            Label {
                name: "__name__".to_string(),
                value: METRIC_NAME.to_string(),
            },
            Label {
                name: "instance".to_string(),
                value: instance.to_string(),
            },
            Label {
                name: "job".to_string(),
                value: job.to_string(),
            },
        ])
        .expect("valid labels")
    }

    /// Publishes one sealed RSEG object into ingest hour 0 of `shard`, one
    /// series per `(instance, job)` pair, each with [`SAMPLES`] pseudo-random
    /// samples.
    async fn publish_object(
        store: &dyn ObjectStoreBackend,
        tenant: &TenantId,
        shard: u32,
        series: &[(&str, &str)],
    ) -> Published {
        publish_object_at(store, tenant, shard, 0, series).await
    }

    /// [`publish_object`] into ingest hour `hour`, its samples and ingest
    /// bounds `hour` hours later.
    async fn publish_object_at(
        store: &dyn ObjectStoreBackend,
        tenant: &TenantId,
        shard: u32,
        hour: u32,
        series: &[(&str, &str)],
    ) -> Published {
        let base_ts = BASE_TS_NS + i64::from(hour) * NS_PER_HOUR;
        let mut state = (u64::from(shard) + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        let mut inputs: Vec<SeriesInput> = series
            .iter()
            .map(|(instance, job)| {
                let labels = labels(instance, job);
                let samples = (0..SAMPLES)
                    .map(|i| {
                        state ^= state << 13;
                        state ^= state >> 7;
                        state ^= state << 17;
                        Sample {
                            ts_ns: base_ts + i as i64 * 1_000_000,
                            value: (state >> 11) as f64 / (1u64 << 53) as f64,
                        }
                    })
                    .collect();
                SeriesInput {
                    series_id: SeriesId::compute(tenant, METRIC_NAME, &labels).expect("series id"),
                    labels,
                    samples,
                }
            })
            .collect();
        inputs.sort_by_key(|s| s.series_id);
        let tenant_hash = tenant.hash();
        let writer_id = Uuid::from_u128(0x4147_0000 + u128::from(shard) + (u128::from(hour) << 32));
        let max_ts = base_ts + SAMPLES as i64 * 1_000_000;
        let written = SegmentWriter::write(
            inputs,
            SegmentIdentity {
                tenant_hash: tenant_hash.0,
                shard,
                writer_id: writer_id.to_string(),
                writer_epoch: 1,
                writer_seq: 1,
            },
            IngestBounds {
                min_ingest_ts_ns: base_ts,
                max_ingest_ts_ns: max_ts,
            },
        )
        .expect("write segment");
        let rec = record::build(NewCommitRecord {
            tenant_hash,
            signal: Signal::Metrics,
            shard,
            writer_id,
            writer_epoch: 1,
            writer_seq: 1,
            object_size: written.bytes.len() as u64,
            content_hash: written.summary.blake3,
            sample_count: written.summary.sample_count,
            series_count: written.summary.series_count,
            min_event_ts_ns: written.summary.min_event_ts_ns,
            max_event_ts_ns: written.summary.max_event_ts_ns,
            min_ingest_ts_ns: base_ts,
            max_ingest_ts_ns: max_ts,
            segment_format_version: 1,
            created_unix_ns: base_ts,
            ingest_hour_bucket: hour,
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
        Published {
            data_key,
            content_hash: written.summary.blake3,
        }
    }

    /// The catalog a server started with `--fold-key-index-leaves` folds
    /// with: the leaf switch parsed and validated by the server's own `Cli`,
    /// and the metrics label index on by default.
    fn leaf_catalog(store: Arc<dyn ObjectStoreBackend>) -> Catalog {
        let cli = Cli::parse_validated_from(["ravel-server", "--fold-key-index-leaves"])
            .expect("flags parse");
        assert!(cli.fold_key_index_leaves && !cli.maintain_fold.no_fold_metrics_label_index);
        Catalog::new(
            store,
            CatalogConfig {
                shard_count: SHARD_COUNT,
                build_key_index_leaves: cli.fold_key_index_leaves,
                metrics_label_index: !cli.maintain_fold.no_fold_metrics_label_index,
                ..crate::query::server_catalog_config_base()
            },
        )
        .expect("catalog")
    }

    /// One scheduled fold tick at `now_ns` ([`crate::fold::run_tick`]),
    /// reading `refold` as the running fold loop does. Asserts no tenant
    /// failed.
    async fn fold_at(
        catalog: &Catalog,
        store: &dyn ObjectStoreBackend,
        tenant: &TenantHash,
        harness: &TickHarness,
        refold: &RefoldQueue,
        now_ns: i64,
    ) -> crate::fold::FoldTickReport {
        let live_set = harness.worker.solo_live_set();
        let report = crate::fold::run_tick(
            catalog,
            store,
            Signal::Metrics,
            Some(&[*tenant]),
            Uuid::from_u128(0xF01D),
            Duration::ZERO,
            &harness.retention,
            &harness.worker,
            &live_set,
            &ravel_maintain::FixedClock::new(now_ns),
            refold,
        )
        .await
        .expect("fold tick");
        assert!(report.failed.is_empty(), "{report:?}");
        report
    }

    async fn read_head(store: &dyn ObjectStoreBackend, tenant: &TenantHash) -> SnapshotHead {
        let got = store
            .get(
                &crate::fold::head_key(tenant, Signal::Metrics),
                GetRange::Full,
            )
            .await
            .expect("HEAD");
        decode_head(&got.data).expect("decode HEAD")
    }

    /// Every `.kidx` key-index leaf object in the tenant's metrics catalog,
    /// sorted.
    async fn kidx_objects(store: &dyn ObjectStoreBackend, tenant: &TenantHash) -> Vec<String> {
        let prefix = format!(
            "t/{}/catalog/{}/idx/",
            tenant.to_hex(),
            Signal::Metrics.key_prefix()
        );
        let mut keys: Vec<String> = list_all(store, &prefix)
            .await
            .expect("list idx")
            .into_iter()
            .map(|meta| meta.key)
            .filter(|key| key.ends_with(".kidx"))
            .collect();
        keys.sort();
        keys
    }

    /// Every leaf key the HEAD's parts name, sorted.
    fn head_leaves(head: &SnapshotHead) -> Vec<String> {
        let mut keys: Vec<String> = head
            .parts
            .iter()
            .flat_map(|part| part.key_index.iter().map(|leaf| leaf.key.clone()))
            .collect();
        keys.sort();
        keys
    }

    /// How many entries of the leaf at `key` answer each of `values`.
    async fn leaf_hits(store: &dyn ObjectStoreBackend, key: &str, values: &[&str]) -> Vec<usize> {
        let got = store.get(key, GetRange::Full).await.expect("get leaf");
        let summary =
            verify_key_index_leaf(&got.data, &KeyIndexLeafLimits::default()).expect("valid leaf");
        values
            .iter()
            .map(|value| {
                let key8 = key8(value);
                summary.entries.iter().filter(|e| e.key8 == key8).count()
            })
            .collect()
    }

    /// The `(level, shard)` and content hash of every entry the HEAD's parts
    /// carry, sorted.
    async fn head_entries(
        store: &dyn ObjectStoreBackend,
        head: &SnapshotHead,
    ) -> Vec<(u32, u32, Vec<u8>)> {
        let mut out = Vec::new();
        for part in &head.parts {
            let got = store.get(&part.key, GetRange::Full).await.expect("part");
            let decoded = decode_part(&got.data, &PartLimits::default()).expect("decode part");
            out.extend(
                decoded
                    .entries
                    .into_iter()
                    .map(|e| (e.level, e.shard, e.content_hash)),
            );
        }
        out.sort();
        out
    }

    /// One routed instant query's answer: `(instance, job, value bits)` per
    /// series, sorted, with the objects the label index pruned and the
    /// keyIndex phase's GETs, wire bytes and cache-served bytes.
    #[derive(Debug, PartialEq)]
    struct Routed {
        series: Vec<(String, String, u64)>,
        pruned: u64,
        key_index: [u64; 3],
    }

    fn urlencode(raw: &str) -> String {
        raw.bytes()
            .map(|b| match b {
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                    (b as char).to_string()
                }
                other => format!("%{other:02X}"),
            })
            .collect()
    }

    /// `METRIC_NAME{label="value"}` at [`QUERY_TIME_S`] through a fresh
    /// server's `/api/v1/query`.
    async fn query(
        store: &Arc<dyn ObjectStoreBackend>,
        tenant: &TenantId,
        label: &str,
        value: &str,
    ) -> Routed {
        let cache = build_cache(
            &Cli::try_parse_from(["ravel-server"]).expect("cli"),
            crate::config::DEFAULT_CACHE_MAX_BYTES,
        )
        .expect("cache");
        let app = build_metrics_app(
            Arc::clone(store),
            cache,
            tenant,
            SHARD_COUNT,
            Arc::new(ravel_memory::MemoryBudget::unlimited()),
        );
        let selector = format!("{METRIC_NAME}{{{label}=\"{value}\"}}");
        let uri = format!(
            "/api/v1/query?query={}&time={QUERY_TIME_S}",
            urlencode(&selector)
        );
        let request = Request::builder()
            .method("GET")
            .uri(&uri)
            .header("authorization", "Bearer acme-token")
            .body(Body::empty())
            .expect("build request");
        let response = app.oneshot(request).await.expect("oneshot");
        assert_eq!(response.status(), StatusCode::OK, "{selector}");
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body");
        let json: Value = serde_json::from_slice(&bytes).expect("parse json");
        assert_eq!(json["status"], "success", "{json}");
        let mut series: Vec<(String, String, u64)> = json["data"]["result"]
            .as_array()
            .expect("result array")
            .iter()
            .map(|entry| {
                let value: f64 = entry["value"][1]
                    .as_str()
                    .expect("value string")
                    .parse()
                    .expect("f64");
                (
                    entry["metric"]["instance"]
                        .as_str()
                        .expect("instance")
                        .to_string(),
                    entry["metric"]["job"].as_str().expect("job").to_string(),
                    value.to_bits(),
                )
            })
            .collect();
        series.sort();
        let stats = &json["data"]["stats"];
        let key_index = stats["phases"]
            .as_array()
            .expect("phases")
            .iter()
            .find(|phase| phase["phase"] == "keyIndex")
            .unwrap_or_else(|| panic!("no keyIndex phase in {json}"));
        let figure = |field: &str| key_index[field].as_u64().expect("keyIndex figure");
        Routed {
            series,
            pruned: stats["segmentsPrunedByLabelIndex"]
                .as_u64()
                .expect("segmentsPrunedByLabelIndex"),
            key_index: [
                figure("s3GetRequests"),
                figure("s3GetWireBytes"),
                figure("cacheServedBytes"),
            ],
        }
    }

    /// Every RSEG data object under the tenant: its key and the label sets
    /// its catalog holds.
    async fn live_series(
        store: &dyn ObjectStoreBackend,
        tenant: &TenantHash,
    ) -> Vec<(String, Vec<LabelSet>)> {
        let limits = ReaderLimits::default();
        let mut out = Vec::new();
        for meta in list_all(store, &format!("t/{}/", tenant.to_hex()))
            .await
            .expect("list tenant")
        {
            if !meta.key.ends_with(".rseg") {
                continue;
            }
            let got = store.get(&meta.key, GetRange::Full).await.expect("rseg");
            let loc = open_from_full(&got.data, limits).expect("open rseg");
            let labels = decode_catalog_v5(&loc.footer, loc.version, &got.data, limits)
                .expect("decode catalog")
                .into_iter()
                .map(|entry| entry.entry.labels)
                .collect();
            out.push((meta.key, labels));
        }
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    }

    /// Every RSEG data object under the tenant whose decoded LABEL_DICT
    /// holds `value`. The section is stored compressed, so a scan of the
    /// object's raw bytes cannot see it.
    async fn label_dicts_holding(
        store: &dyn ObjectStoreBackend,
        tenant: &TenantHash,
        value: &str,
    ) -> Vec<String> {
        // `section_kind::LABEL_DICT` (docs/segment-format.md).
        const LABEL_DICT_KIND: u32 = 1;
        let limits = ReaderLimits::default();
        let mut out = Vec::new();
        for meta in list_all(store, &format!("t/{}/", tenant.to_hex()))
            .await
            .expect("list tenant")
        {
            if !meta.key.ends_with(".rseg") {
                continue;
            }
            let got = store.get(&meta.key, GetRange::Full).await.expect("rseg");
            let loc = open_from_full(&got.data, limits).expect("open rseg");
            let section = loc
                .footer
                .sections
                .iter()
                .find(|s| s.kind == LABEL_DICT_KIND)
                .expect("LABEL_DICT section");
            let start = usize::try_from(section.offset).expect("offset");
            let end = start + usize::try_from(section.len).expect("len");
            let strings = label_dict_strings(&loc.footer, &got.data[start..end], limits)
                .expect("decode LABEL_DICT");
            if strings.iter().any(|s| s == value) {
                out.push(meta.key);
            }
        }
        out.sort();
        out
    }

    /// Every `.kidx` leaf under the tenant, any signal, whose decoded
    /// buckets hold an entry for `key8`. The bucket frames are stored
    /// compressed, so a scan of the leaf's raw bytes cannot see it.
    async fn leaves_holding(
        store: &dyn ObjectStoreBackend,
        tenant: &TenantHash,
        key8: &[u8; 8],
    ) -> Vec<String> {
        let mut out = Vec::new();
        for meta in list_all(store, &format!("t/{}/", tenant.to_hex()))
            .await
            .expect("list tenant")
        {
            if !meta.key.ends_with(".kidx") {
                continue;
            }
            let got = store.get(&meta.key, GetRange::Full).await.expect("leaf");
            let summary = verify_key_index_leaf(&got.data, &KeyIndexLeafLimits::default())
                .expect("valid leaf");
            if summary.entries.iter().any(|e| &e.key8 == key8) {
                out.push(meta.key);
            }
        }
        out.sort();
        out
    }

    /// Every object under the tenant whose bytes hold `needle` verbatim.
    async fn objects_holding(
        store: &dyn ObjectStoreBackend,
        tenant: &TenantHash,
        needle: &[u8],
    ) -> Vec<String> {
        let mut out = Vec::new();
        for meta in list_all(store, &format!("t/{}/", tenant.to_hex()))
            .await
            .expect("list tenant")
        {
            let got = store.get(&meta.key, GetRange::Full).await.expect("get");
            if got.data.windows(needle.len()).any(|w| w == needle) {
                out.push(meta.key);
            }
        }
        out.sort();
        out
    }

    /// Issue #4147, the ADR-3694 Stage 1 erasure acceptance: a metrics
    /// erasure driven through the server's real fold and maintain ticks with
    /// `--fold-key-index-leaves` on and the metrics label index on by default.
    ///
    /// The subject (`instance="instance-erased"`) has two series in the
    /// shard-0 object: one that differs from the survivor only in `instance`,
    /// and one carrying `job="job-erased-only"`, a value nothing else holds.
    /// The shard-1 object holds one unrelated series. The order is the one the
    /// shipped chain forces: `.done` is withheld while a live HEAD names a
    /// superseded input (ADR-4747 decision (a)), and the erasure pass that
    /// finds HEAD naming them queues their hour for the fold of the pair, so
    /// the refold that drops them runs while the request is still pending,
    /// under the erasure gate, and writes no leaf. Every entry is in one UTC
    /// day, so its part is the tail, which the first fold after the `.dreq`
    /// sweep re-encodes with the new leaf.
    #[tokio::test]
    async fn metrics_erasure_rewrites_refolds_a_new_leaf_and_sweeps_the_stale_one() {
        let mem = Arc::new(MemoryStore::new());
        let store: Arc<dyn ObjectStoreBackend> = mem.clone();
        let tenant_id = TenantId::new("acme");
        let tenant = tenant_id.hash();
        // The store stamps each object's `last_modified` from this clock, so
        // the catalog sweep's age gate reads when each leaf was written.
        let set_clock = |now_ns: i64| mem.set_clock_ms(u64::try_from(now_ns / 1_000_000).unwrap());
        const MINUTE_NS: i64 = NS_PER_HOUR / 60;

        let s0 = publish_object(
            store.as_ref(),
            &tenant_id,
            0,
            &[
                (ERASED_INSTANCE, SHARED_JOB),
                (ERASED_INSTANCE, ERASED_ONLY_JOB),
                (SURVIVING_INSTANCE, SHARED_JOB),
            ],
        )
        .await;
        let s1 = publish_object(
            store.as_ref(),
            &tenant_id,
            1,
            &[(OTHER_INSTANCE, SHARED_JOB)],
        )
        .await;

        let catalog = leaf_catalog(Arc::clone(&store));
        let refold = RefoldQueue::default();
        let mut harness = TickHarness::new();
        let values = [
            ERASED_INSTANCE,
            ERASED_ONLY_JOB,
            SURVIVING_INSTANCE,
            SHARED_JOB,
            OTHER_INSTANCE,
        ];

        // 1. The fold builds one metrics leaf for the one part holding both
        //    objects, and it names each value's holders exactly.
        let t1 = TEST_NOW_NS;
        set_clock(t1);
        let report = fold_at(&catalog, store.as_ref(), &tenant, &harness, &refold, t1).await;
        assert_eq!(report.folded, vec![tenant], "{report:?}");
        let head = read_head(store.as_ref(), &tenant).await;
        assert_eq!(head.parts.len(), 1, "{head:?}");
        let stale_leaf = head_leaves(&head);
        assert_eq!(stale_leaf.len(), 1, "one leaf for the one part: {head:?}");
        let stale_leaf = stale_leaf[0].clone();
        assert_eq!(
            kidx_objects(store.as_ref(), &tenant).await,
            vec![stale_leaf.clone()]
        );
        assert_eq!(
            leaf_hits(store.as_ref(), &stale_leaf, &values).await,
            vec![1, 1, 1, 2, 1],
            "the pre-erasure leaf names the shard-0 object for each subject value"
        );
        // The positive control for the absence scans at the end: before the
        // erasure the same decoded scans find each erased value in the
        // shard-0 object's LABEL_DICT and its key8 in the leaf. The raw-byte
        // scan finds neither, because both sections are stored compressed.
        for value in [ERASED_INSTANCE, ERASED_ONLY_JOB] {
            assert_eq!(
                label_dicts_holding(store.as_ref(), &tenant, value).await,
                vec![s0.data_key.clone()],
                "the decoded scan sees {value} before the erasure"
            );
            assert_eq!(
                leaves_holding(store.as_ref(), &tenant, &key8(value)).await,
                vec![stale_leaf.clone()],
                "the decoded scan sees the key8 of {value} before the erasure"
            );
        }

        let erased_only_before = query(&store, &tenant_id, "job", ERASED_ONLY_JOB).await;
        assert_eq!(erased_only_before.series.len(), 1, "{erased_only_before:?}");
        assert_eq!(
            erased_only_before.pruned, 1,
            "the leaf routes the erased-only value to the shard-0 object alone"
        );
        let survivor_before = query(&store, &tenant_id, "instance", SURVIVING_INSTANCE).await;
        assert_eq!(survivor_before.series.len(), 1, "{survivor_before:?}");
        assert_eq!(survivor_before.pruned, 1, "{survivor_before:?}");
        let other_before = query(&store, &tenant_id, "instance", OTHER_INSTANCE).await;
        assert_eq!(other_before.series.len(), 1, "{other_before:?}");

        // 2. While the request is pending the router prunes nothing and reads
        //    no leaf, though HEAD still names one.
        let request_id = Uuid::from_u128(0x4147);
        let dreq_key = submit_erasure_request_on(
            store.as_ref(),
            &tenant,
            Signal::Metrics,
            request_id,
            "instance",
            ERASED_INSTANCE,
            t1,
        )
        .await;
        let done_key =
            keys::erasure_completion_key(&tenant, Signal::Metrics, request_id).expect("done key");
        // The raw-byte scan's positive control: it sees the subject value in
        // the request object, which stores it uncompressed.
        assert_eq!(
            objects_holding(store.as_ref(), &tenant, ERASED_INSTANCE.as_bytes()).await,
            vec![dreq_key.clone()]
        );

        assert_eq!(
            query(&store, &tenant_id, "job", ERASED_ONLY_JOB).await,
            Routed {
                series: Vec::new(),
                pruned: 0,
                key_index: [0, 0, 0],
            }
        );
        assert_eq!(
            query(&store, &tenant_id, "instance", SURVIVING_INSTANCE).await,
            Routed {
                pruned: 0,
                key_index: [0, 0, 0],
                series: survivor_before.series.clone(),
            }
        );

        // The rewrite lands at t1. A windowless request rewrites every bucket
        // it overlaps, the zero-drop shard-1 one included (ADR-0064 §4).
        harness
            .tick_with_refold(store.as_ref(), &tenant, t1, SHARD_COUNT, &refold)
            .await;
        let records = rewrite_records(store.as_ref(), &tenant, Signal::Metrics, 0, 0).await;
        assert_eq!(records.len(), 1, "one rewrite in the shard-0 bucket");
        assert_eq!(
            records[0]
                .drops
                .iter()
                .map(|d| d.dropped_count)
                .collect::<Vec<_>>(),
            vec![2 * SAMPLES as u64],
            "both subject series' samples are dropped"
        );
        assert_eq!(
            rewritten_metric_labels(store.as_ref(), &records[0]).await,
            vec![labels(SURVIVING_INSTANCE, SHARED_JOB)]
        );
        let other_records = rewrite_records(store.as_ref(), &tenant, Signal::Metrics, 1, 0).await;
        assert_eq!(other_records.len(), 1);
        assert_eq!(
            other_records[0]
                .drops
                .iter()
                .map(|d| d.dropped_count)
                .collect::<Vec<_>>(),
            vec![0]
        );
        assert_eq!(
            rewritten_metric_labels(store.as_ref(), &other_records[0]).await,
            vec![labels(OTHER_INSTANCE, SHARED_JOB)]
        );
        assert!(!object_exists(store.as_ref(), &done_key).await);

        // The t1 tick's erasure pass read HEAD (folded at t1, before the
        // rewrite) naming both superseded inputs of hour 0 and queued the
        // hour for the fold of the pair. The fold a minute later re-lists it
        // while the request is pending and drops the inputs from HEAD,
        // re-encoding the part under the erasure gate: no leaf, and the stale
        // one is unreferenced.
        let t2 = t1 + MINUTE_NS;
        set_clock(t2);
        let report = fold_at(&catalog, store.as_ref(), &tenant, &harness, &refold, t2).await;
        assert_eq!(report.folded, vec![tenant], "{report:?}");
        assert!(report.no_op.is_empty(), "{report:?}");
        assert_eq!(report.refold_hours_reconciled, 1, "{report:?}");
        let head = read_head(store.as_ref(), &tenant).await;
        assert_eq!(head_leaves(&head), Vec::<String>::new());
        assert_eq!(
            kidx_objects(store.as_ref(), &tenant).await,
            vec![stale_leaf.clone()]
        );

        // 3. Completion. The ack-open hour seals, the served set is clear and
        //    HEAD no longer names a superseded input, so this tick writes
        //    `.done`. The stale leaf, written less than a horizon ago, the
        //    inputs and the `.dreq` are kept.
        let t3 = harness.ack_hour_sealed_ns(t1);
        set_clock(t3);
        harness
            .tick_with_refold(store.as_ref(), &tenant, t3, SHARD_COUNT, &refold)
            .await;
        assert!(object_exists(store.as_ref(), &done_key).await);
        let done = ravel_commit::erasure::decode_completion(
            &store
                .get(&done_key, GetRange::Full)
                .await
                .expect("get .done")
                .data,
        )
        .expect("decode .done");
        assert_eq!(
            done.completed_unix_ns, t3,
            ".done is written by the tick at the ack hour's seal"
        );
        assert_eq!(
            kidx_objects(store.as_ref(), &tenant).await,
            vec![stale_leaf.clone()]
        );
        assert!(object_exists(store.as_ref(), &dreq_key).await);
        assert!(object_exists(store.as_ref(), &s0.data_key).await);
        assert!(object_exists(store.as_ref(), &s1.data_key).await);

        // One horizon after `.done`, the `.dreq`, the inputs and the
        // unreferenced stale leaf go.
        let t4 = t3 + harness.protection_horizon_ns() + 1;
        set_clock(t4);
        harness
            .tick_with_refold(store.as_ref(), &tenant, t4, SHARD_COUNT, &refold)
            .await;
        assert!(!object_exists(store.as_ref(), &dreq_key).await);
        assert!(object_exists(store.as_ref(), &done_key).await);
        assert!(!object_exists(store.as_ref(), &s0.data_key).await);
        assert!(!object_exists(store.as_ref(), &s1.data_key).await);
        assert_eq!(
            kidx_objects(store.as_ref(), &tenant).await,
            Vec::<String>::new(),
            "the stale leaf is swept"
        );

        // The fold after completion: HEAD names one new leaf with no key8 of
        // an erased value that still names each survivor's holder.
        let t5 = t4 + MINUTE_NS;
        set_clock(t5);
        let report = fold_at(&catalog, store.as_ref(), &tenant, &harness, &refold, t5).await;
        assert_eq!(report.folded, vec![tenant], "{report:?}");
        assert_eq!(report.refold_hours_reconciled, 0, "{report:?}");
        let head = read_head(store.as_ref(), &tenant).await;
        let current_leaf = head_leaves(&head);
        assert_eq!(
            current_leaf.len(),
            1,
            "the fold after the erasure completes names one metrics leaf: {head:?}"
        );
        let current_leaf = current_leaf[0].clone();
        assert_ne!(current_leaf, stale_leaf);
        assert_eq!(
            kidx_objects(store.as_ref(), &tenant).await,
            vec![current_leaf.clone()]
        );
        assert_eq!(
            leaf_hits(store.as_ref(), &current_leaf, &values).await,
            vec![0, 0, 1, 2, 1],
            "the new leaf holds no key8 of an erased value and still names each \
             survivor's holder"
        );

        let erased_only = query(&store, &tenant_id, "job", ERASED_ONLY_JOB).await;
        assert!(erased_only.series.is_empty(), "{erased_only:?}");
        assert_eq!(
            erased_only.pruned, 2,
            "the new leaf proves the erased-only value absent from both objects"
        );
        let erased = query(&store, &tenant_id, "instance", ERASED_INSTANCE).await;
        assert!(erased.series.is_empty(), "{erased:?}");
        assert_eq!(erased.pruned, 2, "{erased:?}");
        let survivor_after = query(&store, &tenant_id, "instance", SURVIVING_INSTANCE).await;
        assert_eq!(
            survivor_after.series, survivor_before.series,
            "the survivor's samples are unchanged, bit for bit"
        );
        assert_eq!(survivor_after.pruned, 1, "{survivor_after:?}");
        let other_after = query(&store, &tenant_id, "instance", OTHER_INSTANCE).await;
        assert_eq!(other_after.series, other_before.series);

        // 4. The catalog sweep past the current leaf's horizon keeps it and
        //    leaves the stale one gone.
        let t6 = t5 + harness.protection_horizon_ns() + 1;
        set_clock(t6);
        harness
            .tick_with_refold(store.as_ref(), &tenant, t6, SHARD_COUNT, &refold)
            .await;
        assert_eq!(
            kidx_objects(store.as_ref(), &tenant).await,
            vec![current_leaf.clone()],
            "the stale leaf stays swept and the current one is kept"
        );
        let head = read_head(store.as_ref(), &tenant).await;
        assert_eq!(head_leaves(&head), vec![current_leaf.clone()]);

        // No part carries an erased-hour input over: HEAD holds the two
        // rewrite outputs alone.
        let entries = head_entries(store.as_ref(), &head).await;
        assert_eq!(
            entries
                .iter()
                .map(|(level, shard, _)| (*level, *shard))
                .collect::<Vec<_>>(),
            vec![(1, 0), (1, 1)],
            "{entries:?}"
        );
        let mut rewrite_hashes: Vec<Vec<u8>> = records[0]
            .parts
            .iter()
            .chain(&other_records[0].parts)
            .map(|part| part.content_hash.clone())
            .collect();
        rewrite_hashes.sort();
        let mut entry_hashes: Vec<Vec<u8>> =
            entries.iter().map(|(_, _, hash)| hash.clone()).collect();
        entry_hashes.sort();
        assert_eq!(entry_hashes, rewrite_hashes);
        assert!(
            entry_hashes
                .iter()
                .all(|hash| hash[..] != s0.content_hash[..] && hash[..] != s1.content_hash[..])
        );

        // No live object holds the subject: the two live RSEG objects carry
        // the survivors alone, no decoded LABEL_DICT holds an erased value,
        // no decoded leaf holds its key8, and no object under the tenant
        // holds either verbatim. The decoded scans are the ones step 1 shows
        // seeing both before the erasure.
        let live = live_series(store.as_ref(), &tenant).await;
        assert_eq!(live.len(), 2, "{live:?}");
        let mut live_labels: Vec<LabelSet> =
            live.iter().flat_map(|(_, sets)| sets.clone()).collect();
        live_labels.sort_by_key(|labels| format!("{labels:?}"));
        let mut expected = vec![
            labels(SURVIVING_INSTANCE, SHARED_JOB),
            labels(OTHER_INSTANCE, SHARED_JOB),
        ];
        expected.sort_by_key(|labels| format!("{labels:?}"));
        assert_eq!(live_labels, expected);
        for value in [ERASED_INSTANCE, ERASED_ONLY_JOB] {
            assert_eq!(
                label_dicts_holding(store.as_ref(), &tenant, value).await,
                Vec::<String>::new(),
                "{value} survives in a LABEL_DICT"
            );
            assert_eq!(
                leaves_holding(store.as_ref(), &tenant, &key8(value)).await,
                Vec::<String>::new(),
                "the key8 of {value} survives in a leaf"
            );
            assert_eq!(
                objects_holding(store.as_ref(), &tenant, value.as_bytes()).await,
                Vec::<String>::new(),
                "{value} survives verbatim"
            );
            assert_eq!(
                objects_holding(store.as_ref(), &tenant, &key8(value)).await,
                Vec::<String>::new(),
                "the key8 of {value} survives"
            );
        }
    }

    /// Issue #4747, ADR-4747 decision (a) rule 1: the erasure pass asks for
    /// the refold itself. From the fixture of
    /// [`metrics_erasure_rewrites_refolds_a_new_leaf_and_sweeps_the_stale_one`]
    /// through its t1 tick (a fold at t1 names both inputs of hour 0, then
    /// the request and the rewrite at t1), the t1 tick queues exactly hour 0;
    /// one scheduled fold a minute later re-lists it and moves HEAD to a
    /// version that names neither input; and the tick at the ack hour's seal
    /// writes `.done`, inside the protection horizon of the rewrite.
    ///
    /// Against the pass that sends nothing, the queue is empty after the t1
    /// tick (the superseded-input sweep queues nothing before the horizon).
    #[tokio::test]
    async fn a_blocked_request_completes_after_the_refold_without_the_horizon() {
        let mem = Arc::new(MemoryStore::new());
        let store: Arc<dyn ObjectStoreBackend> = mem.clone();
        let tenant_id = TenantId::new("acme");
        let tenant = tenant_id.hash();
        let set_clock = |now_ns: i64| mem.set_clock_ms(u64::try_from(now_ns / 1_000_000).unwrap());
        const MINUTE_NS: i64 = NS_PER_HOUR / 60;

        let s0 = publish_object(
            store.as_ref(),
            &tenant_id,
            0,
            &[
                (ERASED_INSTANCE, SHARED_JOB),
                (ERASED_INSTANCE, ERASED_ONLY_JOB),
                (SURVIVING_INSTANCE, SHARED_JOB),
            ],
        )
        .await;
        let s1 = publish_object(
            store.as_ref(),
            &tenant_id,
            1,
            &[(OTHER_INSTANCE, SHARED_JOB)],
        )
        .await;
        let catalog = leaf_catalog(Arc::clone(&store));
        let refold = RefoldQueue::default();
        let mut harness = TickHarness::new();
        let head_version = |store: Arc<dyn ObjectStoreBackend>| async move {
            store
                .get(
                    &crate::fold::head_key(&tenant, Signal::Metrics),
                    GetRange::Full,
                )
                .await
                .expect("HEAD")
                .version
        };

        let t1 = TEST_NOW_NS;
        set_clock(t1);
        let report = fold_at(&catalog, store.as_ref(), &tenant, &harness, &refold, t1).await;
        assert_eq!(report.folded, vec![tenant], "{report:?}");
        let v1 = head_version(Arc::clone(&store)).await;
        let request_id = Uuid::from_u128(0x4747_00B0);
        submit_erasure_request_on(
            store.as_ref(),
            &tenant,
            Signal::Metrics,
            request_id,
            "instance",
            ERASED_INSTANCE,
            t1,
        )
        .await;
        let done_key =
            keys::erasure_completion_key(&tenant, Signal::Metrics, request_id).expect("done key");
        harness
            .tick_with_refold(store.as_ref(), &tenant, t1, SHARD_COUNT, &refold)
            .await;
        assert_eq!(
            rewrite_records(store.as_ref(), &tenant, Signal::Metrics, 0, 0)
                .await
                .len(),
            1
        );
        assert!(!object_exists(store.as_ref(), &done_key).await);
        assert_eq!(
            refold
                .peek(&tenant, Signal::Metrics, usize::MAX)
                .hours()
                .collect::<Vec<_>>(),
            vec![0],
            "the t1 tick queues the hour whose HEAD entries block the request"
        );

        let t2 = t1 + MINUTE_NS;
        set_clock(t2);
        let report = fold_at(&catalog, store.as_ref(), &tenant, &harness, &refold, t2).await;
        assert_eq!(report.folded, vec![tenant], "{report:?}");
        assert!(report.no_op.is_empty(), "an entry changed: {report:?}");
        assert_eq!(report.refold_hours_reconciled, 1, "{report:?}");
        assert_ne!(head_version(Arc::clone(&store)).await, v1);
        let entries = head_entries(store.as_ref(), &read_head(store.as_ref(), &tenant).await).await;
        assert!(
            entries
                .iter()
                .all(|(_, _, hash)| hash[..] != s0.content_hash[..]
                    && hash[..] != s1.content_hash[..]),
            "HEAD names neither input: {entries:?}"
        );
        assert_eq!(refold.pending_len(), 0);

        let t3 = harness.ack_hour_sealed_ns(t1);
        assert!(t3 < t1 + harness.protection_horizon_ns());
        set_clock(t3);
        harness
            .tick_with_refold(store.as_ref(), &tenant, t3, SHARD_COUNT, &refold)
            .await;
        let done = ravel_commit::erasure::decode_completion(
            &store
                .get(&done_key, GetRange::Full)
                .await
                .expect("get .done")
                .data,
        )
        .expect("decode .done");
        assert_eq!(done.completed_unix_ns, t3);
        let dones: Vec<String> =
            list_all(store.as_ref(), &keys::del_prefix(&tenant, Signal::Metrics))
                .await
                .expect("list del/")
                .into_iter()
                .map(|meta| meta.key)
                .filter(|key| key.ends_with(".done"))
                .collect();
        assert_eq!(dones, vec![done_key], "exactly one .done");
    }

    /// The tenant's metrics catalog keys under `snap/` and `idx/` that HEAD
    /// does not name, by the catalog sweep's reference set: each part's key,
    /// its column-statistics key and its key-index leaf keys, and the
    /// postings key.
    async fn unnamed_catalog_keys(
        store: &dyn ObjectStoreBackend,
        tenant: &TenantHash,
    ) -> std::collections::BTreeSet<String> {
        let head = read_head(store, tenant).await;
        let mut named: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        for part in &head.parts {
            named.insert(part.key.clone());
            named.extend(part.column_stats.iter().map(|stats| stats.key.clone()));
            named.extend(part.key_index.iter().map(|leaf| leaf.key.clone()));
        }
        named.extend(head.postings.iter().map(|postings| postings.key.clone()));
        let mut unnamed = std::collections::BTreeSet::new();
        for dir in ["snap", "idx"] {
            let prefix = format!(
                "t/{}/catalog/{}/{dir}/",
                tenant.to_hex(),
                Signal::Metrics.key_prefix()
            );
            for meta in list_all(store, &prefix).await.expect("list catalog") {
                if !named.contains(&meta.key) {
                    unnamed.insert(meta.key);
                }
            }
        }
        unnamed
    }

    /// ADR-4747 decision (c), test row (c): a legal hold on the tenant's
    /// catalog prefix pauses neither the rewrite, the refold nor `.done`,
    /// and keeps every catalog object HEAD stops naming, the erased part's
    /// and those two routine folds leave, out of the catalog sweep until it
    /// clears; the sweep's held count is their number.
    ///
    /// The steps through `.done` are those of
    /// [`a_blocked_request_completes_after_the_refold_without_the_horizon`],
    /// with the hold written before the t1 fold. Two routine folds then each
    /// fold one new object outside bucket (shard 0, hour 0). Past the
    /// horizon of the last of them the sweep deletes nothing and the gauge
    /// reads every unnamed key; once the hold clears the sweep deletes them
    /// all and the gauge reads 0.
    ///
    /// Against `bucket_is_held` widened to catalog keys, the t1 tick
    /// publishes no rewrite record.
    #[tokio::test]
    async fn a_catalog_hold_keeps_stale_objects_and_does_not_defer_done() {
        let mem = Arc::new(MemoryStore::new());
        let store: Arc<dyn ObjectStoreBackend> = mem.clone();
        let tenant_id = TenantId::new("acme");
        let tenant = tenant_id.hash();
        let set_clock = |now_ns: i64| mem.set_clock_ms(u64::try_from(now_ns / 1_000_000).unwrap());
        const MINUTE_NS: i64 = NS_PER_HOUR / 60;
        let catalog_deletes = |safety: &MaintenanceSafetyMetrics| -> u64 {
            ravel_maintain::sweep::CatalogObjectKind::ALL
                .iter()
                .map(|kind| safety.catalog_objects_deleted(*kind))
                .sum()
        };

        let s0 = publish_object(
            store.as_ref(),
            &tenant_id,
            0,
            &[
                (ERASED_INSTANCE, SHARED_JOB),
                (ERASED_INSTANCE, ERASED_ONLY_JOB),
                (SURVIVING_INSTANCE, SHARED_JOB),
            ],
        )
        .await;
        let s1 = publish_object(
            store.as_ref(),
            &tenant_id,
            1,
            &[(OTHER_INSTANCE, SHARED_JOB)],
        )
        .await;
        let catalog = leaf_catalog(Arc::clone(&store));
        let refold = RefoldQueue::default();
        let mut harness = TickHarness::new();
        let horizon = harness.protection_horizon_ns();
        let head_version = |store: Arc<dyn ObjectStoreBackend>| async move {
            store
                .get(
                    &crate::fold::head_key(&tenant, Signal::Metrics),
                    GetRange::Full,
                )
                .await
                .expect("HEAD")
                .version
        };

        let t1 = TEST_NOW_NS;
        set_clock(t1);
        let scope = format!("t/{}/catalog/", tenant.to_hex());
        ravel_maintain::write_hold_set(
            store.as_ref(),
            &tenant,
            Uuid::from_u128(0x4747_0C01),
            t1,
            &scope,
            "catalog hold",
        )
        .await
        .expect("place the catalog hold");
        let report = fold_at(&catalog, store.as_ref(), &tenant, &harness, &refold, t1).await;
        assert_eq!(report.folded, vec![tenant], "{report:?}");
        let v1 = head_version(Arc::clone(&store)).await;
        let request_id = Uuid::from_u128(0x4747_00C0);
        submit_erasure_request_on(
            store.as_ref(),
            &tenant,
            Signal::Metrics,
            request_id,
            "instance",
            ERASED_INSTANCE,
            t1,
        )
        .await;
        let done_key =
            keys::erasure_completion_key(&tenant, Signal::Metrics, request_id).expect("done key");
        harness
            .tick_with_refold(store.as_ref(), &tenant, t1, SHARD_COUNT, &refold)
            .await;
        assert_eq!(
            rewrite_records(store.as_ref(), &tenant, Signal::Metrics, 0, 0)
                .await
                .len(),
            1,
            "the catalog hold does not pause the rewrite"
        );
        assert!(!object_exists(store.as_ref(), &done_key).await);
        assert_eq!(
            refold
                .peek(&tenant, Signal::Metrics, usize::MAX)
                .hours()
                .collect::<Vec<_>>(),
            vec![0],
            "the t1 tick queues the hour whose HEAD entries block the request"
        );

        let t2 = t1 + MINUTE_NS;
        set_clock(t2);
        let report = fold_at(&catalog, store.as_ref(), &tenant, &harness, &refold, t2).await;
        assert_eq!(report.folded, vec![tenant], "{report:?}");
        assert!(report.no_op.is_empty(), "an entry changed: {report:?}");
        assert_eq!(report.refold_hours_reconciled, 1, "{report:?}");
        assert_ne!(head_version(Arc::clone(&store)).await, v1);
        let entries = head_entries(store.as_ref(), &read_head(store.as_ref(), &tenant).await).await;
        assert!(
            entries
                .iter()
                .all(|(_, _, hash)| hash[..] != s0.content_hash[..]
                    && hash[..] != s1.content_hash[..]),
            "HEAD names neither input: {entries:?}"
        );
        assert_eq!(refold.pending_len(), 0);

        let t3 = harness.ack_hour_sealed_ns(t1);
        assert!(t3 < t1 + horizon);
        set_clock(t3);
        harness
            .tick_with_refold(store.as_ref(), &tenant, t3, SHARD_COUNT, &refold)
            .await;
        let done = ravel_commit::erasure::decode_completion(
            &store
                .get(&done_key, GetRange::Full)
                .await
                .expect("the catalog hold does not defer .done")
                .data,
        )
        .expect("decode .done");
        assert_eq!(done.completed_unix_ns, t3);
        let dones: Vec<String> =
            list_all(store.as_ref(), &keys::del_prefix(&tenant, Signal::Metrics))
                .await
                .expect("list del/")
                .into_iter()
                .map(|meta| meta.key)
                .filter(|key| key.ends_with(".done"))
                .collect();
        assert_eq!(dones, vec![done_key], "exactly one .done");
        let n0 = unnamed_catalog_keys(store.as_ref(), &tenant).await;

        // Two routine folds, each of one new object in shard 0 at an hour
        // the scheduled fold folds then.
        let t4 = t3 + MINUTE_NS;
        let t5 = harness.ack_hour_sealed_ns(t3) + MINUTE_NS;
        for (now, hour) in [(t4, t1 / NS_PER_HOUR), (t5, t3 / NS_PER_HOUR)] {
            set_clock(now - MINUTE_NS);
            publish_object_at(
                store.as_ref(),
                &tenant_id,
                0,
                u32::try_from(hour).unwrap(),
                &[(OTHER_INSTANCE, SHARED_JOB)],
            )
            .await;
            set_clock(now);
            let before = head_version(Arc::clone(&store)).await;
            let report = fold_at(&catalog, store.as_ref(), &tenant, &harness, &refold, now).await;
            assert_eq!(report.folded, vec![tenant], "{report:?}");
            assert!(report.no_op.is_empty(), "an entry changed: {report:?}");
            assert_ne!(head_version(Arc::clone(&store)).await, before);
        }
        let unnamed = unnamed_catalog_keys(store.as_ref(), &tenant).await;
        assert!(
            n0.is_subset(&unnamed) && unnamed.len() > n0.len(),
            "routine folds left more unnamed objects: {n0:?} then {unnamed:?}"
        );
        assert_eq!(unnamed.len(), 7, "{n0:?} then {unnamed:?}");

        // Past the last fold's horizon every unnamed object is old enough to
        // sweep, and the hold keeps them all.
        let t6 = t5 + horizon + MINUTE_NS;
        set_clock(t6);
        let deletes = catalog_deletes(&harness.safety);
        harness.safety.begin_scan_cycle();
        harness
            .tick_with_refold(store.as_ref(), &tenant, t6, SHARD_COUNT, &refold)
            .await;
        harness.safety.publish_scan_cycle();
        assert_eq!(catalog_deletes(&harness.safety), deletes);
        for key in &unnamed {
            assert!(object_exists(store.as_ref(), key).await, "{key} is held");
        }
        assert_eq!(
            harness
                .safety
                .catalog_objects_held_by_legal_hold(Signal::Metrics),
            unnamed.len() as u64
        );
        assert_eq!(
            harness
                .safety
                .catalog_objects_held_by_legal_hold(Signal::Metrics),
            7
        );

        // The hold clears: the next sweep deletes every one of them.
        ravel_maintain::write_hold_clear(
            store.as_ref(),
            &tenant,
            Uuid::from_u128(0x4747_0C02),
            t6,
            &scope,
        )
        .await
        .expect("clear the catalog hold");
        let t7 = t6 + MINUTE_NS;
        set_clock(t7);
        harness.safety.begin_scan_cycle();
        harness
            .tick_with_refold(store.as_ref(), &tenant, t7, SHARD_COUNT, &refold)
            .await;
        harness.safety.publish_scan_cycle();
        assert_eq!(
            catalog_deletes(&harness.safety),
            deletes + unnamed.len() as u64
        );
        assert_eq!(
            unnamed_catalog_keys(store.as_ref(), &tenant).await,
            std::collections::BTreeSet::new()
        );
        assert_eq!(
            harness
                .safety
                .catalog_objects_held_by_legal_hold(Signal::Metrics),
            0
        );
    }

    /// Put a `.done` for the metrics request `request_id`, completed at
    /// `completed_ns`, as a release with no HEAD condition writes it. Returns
    /// its key.
    async fn put_done(
        store: &dyn ObjectStoreBackend,
        tenant: &TenantHash,
        request_id: Uuid,
        completed_ns: i64,
    ) -> String {
        let completion = ravel_proto::commit::v1::ErasureCompletion {
            format_version: ravel_commit::erasure::FORMAT_VERSION,
            tenant_hash: tenant.0.to_vec(),
            signal: ravel_commit::signal::to_proto(Signal::Metrics) as i32,
            request_id: request_id.to_string(),
            predicate_hash: vec![0x11; 32],
            bucket_drops: Vec::new(),
            requested_unix_ns: completed_ns,
            completed_unix_ns: completed_ns,
            deferral_cause: 0,
        };
        ravel_commit::erasure::validate_completion(&completion).expect("valid .done");
        let key = keys::erasure_completion_key_for(&completion).expect("done key");
        store
            .put(
                &key,
                ravel_commit::erasure::encode_completion(&completion),
                PutOptions::create_if_absent(),
            )
            .await
            .expect("put .done, which no tick wrote");
        key
    }

    /// Issue #4747, ADR-4747 "A `.done` already written": a `.dreq` kept
    /// because HEAD names an object its rewrites superseded queues its own
    /// hour, and goes once the refold and a deleting sweep have both run.
    ///
    /// R1 is rewritten at t1 under a HEAD naming its input, and its `.done`
    /// put at t1. R2 is rewritten at t2, past R1's horizon, superseding R1's
    /// record, and its `.done` put at t2. At t3 a fresh queue holds exactly
    /// [0]: no request is pending and the deleting sweep walks no chain whose
    /// live record is inside its horizon, so only the `.dreq` sweep sends it,
    /// and it is sent again on a later pass because nothing remembers it. The
    /// fold at t3 + 1 min re-lists hour 0 and writes a HEAD naming neither of
    /// R1's inputs. At t3 + 2 min the `.dreq` is still kept, now for the
    /// pinned-query window (no deleting sweep has written the chain's
    /// unnamed-since marker), and nothing is queued. At R2's horizon the
    /// deleting sweep walks the chain and the `.dreq` goes; both `.done`
    /// records stay.
    ///
    /// Against the tick that sends only the completion hours, the queue is
    /// empty at t3.
    #[tokio::test]
    async fn a_kept_dreq_is_swept_after_the_refold_it_queued() {
        let mem = Arc::new(MemoryStore::new());
        let store: Arc<dyn ObjectStoreBackend> = mem.clone();
        let tenant_id = TenantId::new("acme");
        let tenant = tenant_id.hash();
        let set_clock = |now_ns: i64| mem.set_clock_ms(u64::try_from(now_ns / 1_000_000).unwrap());
        const MINUTE_NS: i64 = NS_PER_HOUR / 60;

        let s0 = publish_object(
            store.as_ref(),
            &tenant_id,
            0,
            &[
                (ERASED_INSTANCE, SHARED_JOB),
                (ERASED_INSTANCE, ERASED_ONLY_JOB),
                (SURVIVING_INSTANCE, SHARED_JOB),
            ],
        )
        .await;
        publish_object(
            store.as_ref(),
            &tenant_id,
            1,
            &[(OTHER_INSTANCE, SHARED_JOB)],
        )
        .await;
        let catalog = leaf_catalog(Arc::clone(&store));
        let mut harness = TickHarness::new();
        let horizon = harness.protection_horizon_ns();
        let queued = |refold: &RefoldQueue| {
            refold
                .peek(&tenant, Signal::Metrics, usize::MAX)
                .hours()
                .collect::<Vec<_>>()
        };

        let t1 = TEST_NOW_NS;
        set_clock(t1);
        let report = fold_at(
            &catalog,
            store.as_ref(),
            &tenant,
            &harness,
            &RefoldQueue::default(),
            t1,
        )
        .await;
        assert_eq!(report.folded, vec![tenant], "{report:?}");
        let r1 = Uuid::from_u128(0x4747_00E1);
        let r1_dreq = submit_erasure_request_on(
            store.as_ref(),
            &tenant,
            Signal::Metrics,
            r1,
            "instance",
            ERASED_INSTANCE,
            t1,
        )
        .await;
        harness
            .tick_with_refold(
                store.as_ref(),
                &tenant,
                t1,
                SHARD_COUNT,
                &RefoldQueue::default(),
            )
            .await;
        assert_eq!(
            rewrite_records(store.as_ref(), &tenant, Signal::Metrics, 0, 0)
                .await
                .len(),
            1
        );
        let r1_done = put_done(store.as_ref(), &tenant, r1, t1).await;

        let t2 = t1 + horizon + MINUTE_NS;
        set_clock(t2);
        let r2 = Uuid::from_u128(0x4747_00E2);
        submit_erasure_request_on(
            store.as_ref(),
            &tenant,
            Signal::Metrics,
            r2,
            "instance",
            SURVIVING_INSTANCE,
            t2,
        )
        .await;
        harness
            .tick_with_refold(
                store.as_ref(),
                &tenant,
                t2,
                SHARD_COUNT,
                &RefoldQueue::default(),
            )
            .await;
        let records = rewrite_records(store.as_ref(), &tenant, Signal::Metrics, 0, 0).await;
        assert_eq!(records.len(), 2);
        assert_eq!(
            records
                .iter()
                .filter(|r| !r.superseded_record_key.is_empty())
                .count(),
            1,
            "R2's record supersedes R1's"
        );
        let r2_done = put_done(store.as_ref(), &tenant, r2, t2).await;

        let t3 = t2 + MINUTE_NS;
        set_clock(t3);
        let refold = RefoldQueue::default();
        harness
            .tick_with_refold(store.as_ref(), &tenant, t3, SHARD_COUNT, &refold)
            .await;
        assert_eq!(queued(&refold), vec![0], "the .dreq sweep sends hour 0");
        assert_eq!(refold.pending_len(), 1);

        set_clock(t3 + MINUTE_NS);
        let report = fold_at(
            &catalog,
            store.as_ref(),
            &tenant,
            &harness,
            &refold,
            t3 + MINUTE_NS,
        )
        .await;
        assert_eq!(report.folded, vec![tenant], "{report:?}");
        assert!(report.no_op.is_empty(), "an entry changed: {report:?}");
        assert_eq!(report.refold_hours_reconciled, 1, "{report:?}");
        let entries = head_entries(store.as_ref(), &read_head(store.as_ref(), &tenant).await).await;
        assert!(
            entries
                .iter()
                .all(|(_, _, hash)| hash[..] != s0.content_hash[..]),
            "HEAD names neither of R1's inputs: {entries:?}"
        );
        assert_eq!(refold.pending_len(), 0);

        let held = harness
            .safety
            .dreq_held_by_superseded_inputs(Signal::Metrics);
        set_clock(t3 + 2 * MINUTE_NS);
        harness
            .tick_with_refold(
                store.as_ref(),
                &tenant,
                t3 + 2 * MINUTE_NS,
                SHARD_COUNT,
                &refold,
            )
            .await;
        assert!(
            object_exists(store.as_ref(), &r1_dreq).await,
            "the refold does not release the .dreq"
        );
        assert_eq!(refold.pending_len(), 0, "nothing queued after the refold");
        assert_eq!(
            harness
                .safety
                .dreq_held_by_superseded_inputs(Signal::Metrics),
            held + 1,
            "R1's .dreq held for the pinned-query window"
        );

        let t4 = t2 + horizon + MINUTE_NS;
        set_clock(t4);
        harness
            .tick_with_refold(store.as_ref(), &tenant, t4, SHARD_COUNT, &refold)
            .await;
        assert!(
            !object_exists(store.as_ref(), &r1_dreq).await,
            "R1's .dreq is gone"
        );
        assert!(object_exists(store.as_ref(), &r1_done).await);
        assert!(object_exists(store.as_ref(), &r2_done).await);
    }
}

// === Logs: full HTTP e2e chain (SQL surface) ==============================

#[cfg(feature = "sql")]
mod logs {
    use super::*;
    use axum::http::header;
    use ravel_logseg::writer::ObjectIdentity;
    use ravel_logseg::{AttrValue, LogRecord, RlogConfig, RlogWriter, stream_attrs_bytes};
    use ravel_types::logstream::log_stream_id;

    /// The subject's and bystander's log bodies, the query-visible witnesses.
    const SUBJECT_BODY: &str = "subject-log-line";
    const SURVIVOR_BODY: &str = "bystander-log-line";
    /// Every log event's timestamp: inside ingest-hour bucket 0 and inside the
    /// query window below.
    const LOG_TS_NS: i64 = 100;
    /// The query clock, frozen four hours past the epoch so the `start: 0`
    /// window resolves to an ordinary span rather than tripping the
    /// window-cost ceiling (mirrors `tests/cache_attachment_logs.rs`). Wholly
    /// independent of the tick clock, which runs at [`TEST_NOW_NS`].
    const LOG_QUERY_NOW_NS: i64 = 4 * NS_PER_HOUR;

    struct FixedQueryClock;
    impl ravel_ingest::Clock for FixedQueryClock {
        fn now_ns(&self) -> i64 {
            LOG_QUERY_NOW_NS
        }
    }

    fn log_record(user_id: &str, body: &str) -> LogRecord {
        // One shared stream (same resource) so the subject and bystander land in
        // the same bucket; the subject is named by a PER-RECORD attribute, which
        // is what the logs erasure filter matches against the merged view.
        let resource = vec![(
            "service.name".to_string(),
            AttrValue::Str("checkout".to_string()),
        )];
        LogRecord {
            stream_id: log_stream_id(&resource, "scope", "1.0", &[]),
            stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
            ts_ns: LOG_TS_NS,
            observed_ts_ns: LOG_TS_NS,
            severity_num: 9,
            severity_text: "INFO".into(),
            body: body.into(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: vec![(SUBJECT_KEY.to_string(), AttrValue::Str(user_id.to_string()))],
        }
    }

    /// Publish one sealed RLOG bucket (ingest hour 0, shard 0) holding the
    /// subject and bystander records. Returns the input data object key.
    async fn publish_logs_bucket(store: &dyn ObjectStoreBackend, tenant: &TenantId) -> String {
        let tenant_hash = tenant.hash();
        let records = [
            log_record(ERASED_SUBJECT, SUBJECT_BODY),
            log_record(SURVIVING_SUBJECT, SURVIVOR_BODY),
        ];
        let mut min_ts = i64::MAX;
        let mut max_ts = i64::MIN;
        let mut streams = std::collections::HashSet::new();
        for rec in &records {
            min_ts = min_ts.min(rec.ts_ns);
            max_ts = max_ts.max(rec.ts_ns);
            streams.insert(rec.stream_id);
        }

        let writer_id = Uuid::from_u128(0x1_0000);
        let mut writer = RlogWriter::new(
            RlogConfig::default(),
            ObjectIdentity {
                tenant_hash: tenant_hash.0,
                shard: 0,
                writer_id: writer_id.into_bytes(),
                writer_epoch: 1,
                writer_seq: 1,
            },
        );
        for rec in &records {
            writer.push(rec.clone()).expect("push log record");
        }
        let bytes = writer.finish().expect("finish rlog object");
        let content_hash: [u8; 32] = *blake3::hash(&bytes).as_bytes();

        let rec = record::build(NewCommitRecord {
            tenant_hash,
            signal: Signal::Logs,
            shard: 0,
            writer_id,
            writer_epoch: 1,
            writer_seq: 1,
            object_size: bytes.len() as u64,
            content_hash,
            sample_count: records.len() as u64,
            series_count: streams.len() as u64,
            min_event_ts_ns: min_ts,
            max_event_ts_ns: max_ts,
            min_ingest_ts_ns: min_ts,
            max_ingest_ts_ns: max_ts,
            // The version the writer above actually stamped. A commit record
            // that names another one is refused before any GET is issued
            // (ADR-0892 decision 4), so this cannot be a placeholder.
            segment_format_version: u32::from(ravel_logseg::footer::VERSION),
            created_unix_ns: 10,
            ingest_hour_bucket: 0,
        })
        .expect("valid log commit record");

        let data_key = keys::reconstruct_data_key(&rec).expect("data key");
        store
            .put(&data_key, bytes::Bytes::from(bytes), PutOptions::default())
            .await
            .expect("put log data object");
        publish::publish(store, &rec, &RetryPolicy::default())
            .await
            .expect("publish log commit");
        data_key
    }

    fn build_logs_app(
        store: Arc<dyn ObjectStoreBackend>,
        cache: ReadCache,
        tenant: &TenantId,
    ) -> Router {
        let cli = Cli::try_parse_from(["ravel-server"]).expect("default flags parse");
        let flush_cadence = cli.resolve_flush_cadence().expect("flush cadence resolves");
        let catalog = build_catalog(
            Arc::clone(&store),
            1,
            cli.cache.disable_cache,
            crate::config::DEFAULT_CACHE_MAX_BYTES,
            cli.cache.cache_dir.clone(),
            cli.cache.catalog_resolve_concurrency,
            None,
            flush_cadence.max_flush_delay,
        )
        .expect("catalog");
        let mut tokens = std::collections::HashMap::new();
        tokens.insert("acme-token".to_string(), tenant.clone());
        let mut sql_state = crate::query::build_sql_state(
            catalog,
            store,
            Arc::new(StaticBearerTokenResolver::new(tokens)),
            Some(cache),
            ravel_query::EngineConfig::default(),
            Arc::new(ravel_query::GetLimiter::new(8).expect("nonzero permits")),
            ravel_sql::DEFAULT_MAX_QUERY_BYTES,
            crate::query::DEFAULT_MAX_TENANT_BYTES,
            false,
            Arc::new(crate::metrics::QueryAccountingMetrics::new(
                std::collections::HashSet::new(),
            )),
            ravel_query::QueryAdmissionController::shared(
                ravel_query::QueryConcurrencyLimit::Unlimited,
            ),
            None,
            Arc::new(ravel_memory::MemoryBudget::unlimited()),
        )
        .expect("sql state");
        sql_state.clock = Arc::new(FixedQueryClock);
        crate::sql::router(sql_state)
    }

    /// `SELECT body FROM logs`, returning the bodies it yields, sorted.
    async fn query_log_bodies(app: &Router) -> Vec<String> {
        let payload = serde_json::json!({
            "query": "SELECT body FROM logs ORDER BY body",
            "start": 0.0,
            "end": LOG_QUERY_NOW_NS as f64 / 1_000_000_000.0,
        })
        .to_string();
        let request = Request::builder()
            .method("POST")
            .uri("/api/v1/sql")
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::AUTHORIZATION, "Bearer acme-token")
            .body(Body::from(payload))
            .expect("build request");
        let response = app.clone().oneshot(request).await.expect("oneshot");
        assert_eq!(response.status(), StatusCode::OK, "sql query must succeed");
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read body");
        let json: Value = serde_json::from_slice(&bytes).expect("parse json");
        assert_eq!(json["status"], "success", "sql status: {json}");
        let mut bodies: Vec<String> = json["data"]["rows"]
            .as_array()
            .expect("rows is an array")
            .iter()
            .map(|row| row[0].as_str().expect("body string").to_string())
            .collect();
        bodies.sort();
        bodies
    }

    /// The logs end-to-end acceptance, through the real `/api/v1/sql` surface:
    /// warm-cache immediate exclusion, a real tick's rewrite, `.dreq` sweep past
    /// the horizon, and physical absence of the input from durable storage.
    ///
    /// Non-vacuous flip: delete the `submit_erasure_request` call. The post-erase
    /// query then returns `SUBJECT_BODY` again (the exclusion assertion fires) and
    /// the input is never superseded (the physical-absence assertion fires).
    #[tokio::test]
    async fn logs_erasure_reaches_query_cache_rewrite_and_physical_absence() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant_id = TenantId::new("acme");
        let tenant = tenant_id.hash();

        let data_key = publish_logs_bucket(store.as_ref(), &tenant_id).await;

        let cache = build_cache(
            &Cli::try_parse_from(["ravel-server"]).expect("cli"),
            crate::config::DEFAULT_CACHE_MAX_BYTES,
        )
        .expect("cache enabled by default");
        // Default CLI: no --cache-dir, so the RAM-only variant; hold its concrete
        // `Cache` handle to assert warming (is_empty / hit counters).
        let ReadCache::Ram(ram) = cache.clone() else {
            unreachable!("default CLI has no --cache-dir, so build_cache returns ReadCache::Ram");
        };
        let app = build_logs_app(Arc::clone(&store), cache, &tenant_id);

        // Pre-erase: both bodies reachable; the query warms the read cache.
        let before = query_log_bodies(&app).await;
        assert_eq!(
            before,
            vec![SURVIVOR_BODY.to_string(), SUBJECT_BODY.to_string()],
            "pre-erase, both the subject and the bystander log lines are reachable"
        );
        assert!(
            !ram.is_empty(),
            "the pre-erase logs query must have warmed the read cache with the RLOG bytes"
        );

        // Submit the erasure request. THIS is the flip line.
        let request_id = Uuid::from_u128(0xE7B0);
        let dreq_key = submit_erasure_request(
            store.as_ref(),
            &tenant,
            Signal::Logs,
            request_id,
            ERASED_SUBJECT,
            TEST_NOW_NS,
        )
        .await;
        let done_key =
            keys::erasure_completion_key(&tenant, Signal::Logs, request_id).expect("done key");

        // Immediate exclusion from the warm cache while the input still holds
        // the subject's bytes. Snapshot the hit counter first so the assertion
        // proves the exclusion held ON A CACHE HIT: the post-erase SQL query
        // served the RLOG bytes from the warm cache (not a re-fetch) and STILL
        // filtered the subject, direct evidence the scan-time filter runs
        // post-cache.
        let hits_before = ram.metrics().snapshot().hits;
        let after = query_log_bodies(&app).await;
        assert!(
            ram.metrics().snapshot().hits > hits_before,
            "the post-erase SQL query must be served FROM the warm cache (a cache hit), not \
             re-fetched from store: only then does its exclusion of the subject prove the \
             scan-time filter runs post-cache"
        );
        assert_eq!(
            after,
            vec![SURVIVOR_BODY.to_string()],
            "post-erase, the SQL query excludes the subject's log line from the warm cache"
        );
        assert!(
            object_exists(store.as_ref(), &data_key).await,
            "the durable RLOG input still holds the subject's bytes: exclusion was logical"
        );

        // A real tick at TEST_NOW_NS: ingest hour 0 is long sealed, so the logs
        // bucket is rewritten. But TEST_NOW_NS is the opening instant of ingest
        // hour 10_000, the hour open at this request's ack, and that hour is
        // still unsealed here, so ADR-0064 (issue #1290) blocks completion.
        let mut harness = TickHarness::new();
        harness.tick(store.as_ref(), &tenant, TEST_NOW_NS, 1).await;

        let records = rewrite_records(store.as_ref(), &tenant, Signal::Logs, 0, 0).await;
        assert_eq!(records.len(), 1, "the tick publishes one RewriteRecord");
        assert_eq!(
            records[0].drops.len(),
            1,
            "the one pending request is applied"
        );
        assert_eq!(records[0].drops[0].request_id, request_id.to_string());
        assert_eq!(
            records[0].drops[0].dropped_count, 1,
            "exactly the subject's one log record is dropped"
        );
        assert!(
            !object_exists(store.as_ref(), &done_key).await,
            "the ack-open ingest hour 10_000 is unsealed at TEST_NOW_NS, so completion is blocked: \
             the rewrite landed but no .done is written this tick (ADR-0064, #1290)"
        );
        assert!(
            object_exists(store.as_ref(), &dreq_key).await,
            "the request stays pending on the unsealed ack-open hour, so its .dreq survives"
        );

        // A fold publishes the tenant's first HEAD, the newer HEAD version the
        // rewritten bucket waits for (ADR-4747, the fold race amendment). Then
        // advance past the ack-open hour's seal bound; the request now completes.
        fold_once(store.clone(), &tenant, Signal::Logs, 1, TEST_NOW_NS).await;
        let ack_sealed_ns = harness.ack_hour_sealed_ns(TEST_NOW_NS);
        harness
            .tick(store.as_ref(), &tenant, ack_sealed_ns, 1)
            .await;
        assert!(
            object_exists(store.as_ref(), &done_key).await,
            "once the ack-open hour seals, every in-scope bucket carries the request, so the tick \
             writes .done"
        );
        assert!(
            object_exists(store.as_ref(), &dreq_key).await,
            ".dreq survives until protection_horizon has elapsed"
        );

        // Past the horizon: `.dreq` swept, input physically gone.
        let past_horizon = ack_sealed_ns + harness.protection_horizon_ns() + 1;
        harness.tick(store.as_ref(), &tenant, past_horizon, 1).await;

        assert!(
            object_exists(store.as_ref(), &done_key).await,
            ".done is permanent erasure evidence"
        );
        assert!(
            !object_exists(store.as_ref(), &dreq_key).await,
            ".dreq must be swept once its .done is older than protection_horizon"
        );
        assert!(
            !object_exists(store.as_ref(), &data_key).await,
            "physical absence: the pre-rewrite RLOG input is superseded and swept"
        );

        // Post-sweep, `.dreq` gone: exclusion rests purely on the physical
        // rewrite, and the bystander's line survives.
        let cold_cache = build_cache(
            &Cli::try_parse_from(["ravel-server"]).expect("cli"),
            crate::config::DEFAULT_CACHE_MAX_BYTES,
        )
        .expect("cache");
        let fresh_app = build_logs_app(Arc::clone(&store), cold_cache, &tenant_id);
        let post_sweep = query_log_bodies(&fresh_app).await;
        assert_eq!(
            post_sweep,
            vec![SURVIVOR_BODY.to_string()],
            "after the .dreq is swept, the subject stays excluded on the physical rewrite alone \
             and the bystander survives"
        );
    }
}

// === Spans: scan-layer query exclusion + full physical rewrite/sweep ======
//
// Spans have no ravel-server query endpoint (the SQL executor routes only
// `logs` and `samples`), so the immediate-exclusion link is driven through the
// two functions the shipped span scan (`ravel_sql::spans_scan::prepare_partition`)
// itself calls -- `ravel_query::snapshot_erasure_predicates` over a snapshot the
// real `Catalog::resolve` produced (which reads the `.dreq`), then
// `ravel_query::erasure::is_erased_span` per decoded RSPAN row -- rather than
// through DataFusion, which would require adding datafusion as a dev-dependency
// only to re-run the same two functions. The physical rewrite/sweep/absence link
// runs through the real production `run_tick`, exactly as for metrics and logs.
mod spans {
    use super::*;
    use ravel_rspan::{RspanConfig, RspanReader, RspanWriter, SpanQuery, SpanRecord, StatusCode};
    use ravel_types::TimeRange;

    const SUBJECT_NAME: &str = "subject-span";
    const SURVIVOR_NAME: &str = "bystander-span";
    const TRACE_ID: [u8; 16] = [0x11; 16];

    fn span_record(span_id: u8, name: &str, user_id: &str, start: i64) -> SpanRecord {
        SpanRecord {
            trace_id: TRACE_ID,
            span_id: [span_id; 8],
            parent_span_id: None,
            name: name.to_string(),
            start_ts_ns: start,
            end_ts_ns: start + 10,
            status_code: StatusCode::Ok,
            status_message: None,
            attrs: vec![(SUBJECT_KEY.to_string(), user_id.to_string())],
        }
    }

    /// Publish one sealed RSPAN bucket (ingest hour 0, shard 0) holding the
    /// subject and bystander spans. Returns the input data object key.
    async fn publish_spans_bucket(store: &dyn ObjectStoreBackend, tenant: &TenantId) -> String {
        let tenant_hash = tenant.hash();
        let records = [
            span_record(0, SUBJECT_NAME, ERASED_SUBJECT, 100),
            span_record(1, SURVIVOR_NAME, SURVIVING_SUBJECT, 200),
        ];
        let min_ts = records
            .iter()
            .map(|r| r.start_ts_ns)
            .min()
            .expect("nonempty");
        let max_ts = records.iter().map(|r| r.end_ts_ns).max().expect("nonempty");

        let writer_id = Uuid::from_u128(0x2_0000);
        let mut writer = RspanWriter::new(
            RspanConfig::default(),
            ravel_rspan::ObjectIdentity {
                tenant_hash: tenant_hash.0,
                shard: 0,
                writer_id: writer_id.into_bytes(),
                writer_epoch: 1,
                writer_seq: 1,
            },
        );
        for rec in &records {
            writer.push(rec.clone());
        }
        let bytes = writer.finish().expect("finish rspan object");
        let content_hash: [u8; 32] = *blake3::hash(&bytes).as_bytes();

        let rec = record::build(NewCommitRecord {
            tenant_hash,
            signal: Signal::Spans,
            shard: 0,
            writer_id,
            writer_epoch: 1,
            writer_seq: 1,
            object_size: bytes.len() as u64,
            content_hash,
            sample_count: records.len() as u64,
            series_count: 1,
            min_event_ts_ns: min_ts,
            max_event_ts_ns: max_ts,
            min_ingest_ts_ns: min_ts,
            max_ingest_ts_ns: max_ts,
            segment_format_version: 1,
            created_unix_ns: 10,
            ingest_hour_bucket: 0,
        })
        .expect("valid span commit record");

        let data_key = keys::reconstruct_data_key(&rec).expect("data key");
        store
            .put(&data_key, bytes::Bytes::from(bytes), PutOptions::default())
            .await
            .expect("put span data object");
        publish::publish(store, &rec, &RetryPolicy::default())
            .await
            .expect("publish span commit");
        data_key
    }

    /// The span names a query would return, computed exactly as the shipped span
    /// scan does: resolve the `Signal::Spans` snapshot through the real catalog
    /// (which reads the `.dreq` into `pending_erasure`), derive the scan
    /// predicates with `snapshot_erasure_predicates`, decode every RSPAN row in
    /// the snapshot's segments, and drop the rows `is_erased_span` matches.
    async fn query_span_names(
        store: &Arc<dyn ObjectStoreBackend>,
        tenant: &TenantHash,
    ) -> Vec<String> {
        let cli = Cli::try_parse_from(["ravel-server"]).expect("cli");
        let flush_cadence = cli.resolve_flush_cadence().expect("flush cadence resolves");
        let catalog = build_catalog(
            Arc::clone(store),
            1,
            cli.cache.disable_cache,
            crate::config::DEFAULT_CACHE_MAX_BYTES,
            cli.cache.cache_dir.clone(),
            cli.cache.catalog_resolve_concurrency,
            None,
            flush_cadence.max_flush_delay,
        )
        .expect("catalog");
        let snapshot = catalog
            .resolve(
                tenant,
                Signal::Spans,
                TimeRange {
                    start_ns: 0,
                    end_ns: TEST_NOW_NS,
                },
                &[],
                TEST_NOW_NS,
            )
            .await
            .expect("resolve spans snapshot");
        let erasure = ravel_query::snapshot_erasure_predicates(&snapshot);

        let mut names = Vec::new();
        for segment in &snapshot.segments {
            let bytes = store
                .get(&segment.data_object_key, GetRange::Full)
                .await
                .expect("get span object")
                .data;
            let reader =
                RspanReader::new(&bytes, &RspanConfig::default()).expect("open rspan object");
            let (rows, _stats) = reader
                .scan(&SpanQuery::ts_range(i64::MIN, i64::MAX))
                .expect("scan");
            for row in rows {
                if !ravel_query::erasure::is_erased_span(&row.attrs, row.start_ts_ns, &erasure) {
                    names.push(row.name);
                }
            }
        }
        names.sort();
        names
    }

    /// The spans end-to-end acceptance: the shipped scan-decision functions
    /// exclude the subject the instant its `.dreq` is durable (while the durable
    /// RSPAN input still holds its bytes), and a real tick then rewrites, sweeps
    /// the `.dreq`, and physically removes the input.
    ///
    /// Non-vacuous flip: delete the `submit_erasure_request` call. The post-erase
    /// resolve then carries no pending erasure, so `is_erased_span` matches
    /// nothing and the subject span reappears (the exclusion assertion fires),
    /// and no input is superseded (the physical-absence assertion fires).
    #[tokio::test]
    async fn spans_erasure_reaches_scan_exclusion_rewrite_and_physical_absence() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant_id = TenantId::new("acme");
        let tenant = tenant_id.hash();

        let data_key = publish_spans_bucket(store.as_ref(), &tenant_id).await;

        // Pre-erase: both spans reachable through the real resolve + scan
        // decision.
        let before = query_span_names(&store, &tenant).await;
        assert_eq!(
            before,
            vec![SURVIVOR_NAME.to_string(), SUBJECT_NAME.to_string()],
            "pre-erase, both the subject and the bystander span are reachable"
        );

        // Submit the erasure request. THIS is the flip line.
        let request_id = Uuid::from_u128(0xE7C0);
        let dreq_key = submit_erasure_request(
            store.as_ref(),
            &tenant,
            Signal::Spans,
            request_id,
            ERASED_SUBJECT,
            TEST_NOW_NS,
        )
        .await;
        let done_key =
            keys::erasure_completion_key(&tenant, Signal::Spans, request_id).expect("done key");

        // Immediate exclusion: the resolve reads the `.dreq`, the scan drops the
        // subject, yet the durable RSPAN input still holds its bytes.
        let after = query_span_names(&store, &tenant).await;
        assert_eq!(
            after,
            vec![SURVIVOR_NAME.to_string()],
            "post-erase, the span scan excludes the subject the instant its .dreq is durable"
        );
        assert!(
            object_exists(store.as_ref(), &data_key).await,
            "the durable RSPAN input still holds the subject's bytes: exclusion was logical"
        );

        // A real tick at TEST_NOW_NS: ingest hour 0 is long sealed, so the spans
        // bucket is rewritten. But TEST_NOW_NS is the opening instant of ingest
        // hour 10_000, the hour open at this request's ack, and that hour is
        // still unsealed here, so ADR-0064 (issue #1290) blocks completion.
        let mut harness = TickHarness::new();
        harness.tick(store.as_ref(), &tenant, TEST_NOW_NS, 1).await;

        let records = rewrite_records(store.as_ref(), &tenant, Signal::Spans, 0, 0).await;
        assert_eq!(
            records.len(),
            1,
            "the tick publishes one RewriteRecord for spans"
        );
        assert_eq!(
            records[0].drops.len(),
            1,
            "the one pending request is applied"
        );
        assert_eq!(records[0].drops[0].request_id, request_id.to_string());
        assert_eq!(
            records[0].drops[0].dropped_count, 1,
            "exactly the subject's one span is dropped"
        );
        assert!(
            !object_exists(store.as_ref(), &done_key).await,
            "the ack-open ingest hour 10_000 is unsealed at TEST_NOW_NS, so completion is blocked: \
             the rewrite landed but no .done is written this tick (ADR-0064, #1290)"
        );
        assert!(
            object_exists(store.as_ref(), &dreq_key).await,
            "the request stays pending on the unsealed ack-open hour, so its .dreq survives"
        );

        // A fold publishes the tenant's first HEAD, the newer HEAD version the
        // rewritten bucket waits for (ADR-4747, the fold race amendment). Then
        // advance past the ack-open hour's seal bound; the request now completes.
        fold_once(store.clone(), &tenant, Signal::Spans, 1, TEST_NOW_NS).await;
        let ack_sealed_ns = harness.ack_hour_sealed_ns(TEST_NOW_NS);
        harness
            .tick(store.as_ref(), &tenant, ack_sealed_ns, 1)
            .await;
        assert!(
            object_exists(store.as_ref(), &done_key).await,
            "once the ack-open hour seals, every in-scope bucket carries the request, so the tick \
             writes .done"
        );
        assert!(
            object_exists(store.as_ref(), &dreq_key).await,
            ".dreq survives until protection_horizon has elapsed"
        );

        // Past the horizon: `.dreq` swept, input physically gone.
        let past_horizon = ack_sealed_ns + harness.protection_horizon_ns() + 1;
        harness.tick(store.as_ref(), &tenant, past_horizon, 1).await;

        assert!(
            object_exists(store.as_ref(), &done_key).await,
            ".done is permanent erasure evidence"
        );
        assert!(
            !object_exists(store.as_ref(), &dreq_key).await,
            ".dreq must be swept once its .done is older than protection_horizon"
        );
        assert!(
            !object_exists(store.as_ref(), &data_key).await,
            "physical absence: the pre-rewrite RSPAN input is superseded and swept"
        );

        // Post-sweep, `.dreq` gone: the resolve carries no pending erasure, so
        // exclusion now rests purely on the physical rewrite, and the bystander
        // span survives in the rewrite output.
        let post_sweep = query_span_names(&store, &tenant).await;
        assert_eq!(
            post_sweep,
            vec![SURVIVOR_NAME.to_string()],
            "after the .dreq is swept, the subject stays excluded on the physical rewrite alone \
             and the bystander survives"
        );
    }
}

// === Failure path: a faulted rewrite-record publish is safe ===============

mod fault {
    use super::*;
    use ravel_object_store::fault::{
        FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
    };

    /// A fault during the rewrite-record publish must leave the system in a safe
    /// state: the rewrite does not complete, so no `.done` is written and the
    /// `.dreq` is kept (never removed without its `.done`), and -- critically for
    /// an irreversible operation -- the pre-rewrite input is NOT deleted (no
    /// partial erasure), so the subject's data is fully recoverable. A later
    /// fault-free tick completes the erasure and, past the horizon, physically
    /// removes the input.
    ///
    /// The fault targets the FIRST `Put` whose key contains `/rw.` -- the
    /// selective-erasure rewrite record. Its output parts may land, but with no
    /// live rewrite record naming them the input stays live and the request stays
    /// pending, exactly the state the ordering guarantee promises.
    #[tokio::test]
    async fn a_faulted_rewrite_publish_deletes_nothing_and_completes_on_retry() {
        let inner = Arc::new(MemoryStore::new());
        let tenant_id = TenantId::new("acme");
        let tenant = tenant_id.hash();
        let data_key = publish_metrics_bucket(&inner, &tenant_id, 0, "a").await;

        let request_id = Uuid::from_u128(0xE7D0);
        let dreq_key = submit_erasure_request(
            &inner,
            &tenant,
            Signal::Metrics,
            request_id,
            ERASED_SUBJECT,
            TEST_NOW_NS,
        )
        .await;
        let done_key =
            keys::erasure_completion_key(&tenant, Signal::Metrics, request_id).expect("done key");

        // Fault the FIRST publish of a rewrite record (`/rw.`) and nothing else,
        // so the recovery ticks run against an otherwise untouched store.
        let plan = FaultPlan::empty().with_rule(
            Rule::new(
                Op::Put,
                ScriptedFault::Transient("rewrite record publish unavailable".into()),
            )
            .with_key_contains("/rw.")
            .with_occurrence(Occurrence::Nth(1)),
        );
        let store = FaultStore::new(inner.clone(), plan);

        let mut harness = TickHarness::new();

        // Tick 1 under the fault: the rewrite publish fails.
        harness.tick(&store, &tenant, TEST_NOW_NS, 1).await;

        assert_eq!(
            store.fault_count(Op::Put, FaultKind::Transient),
            1,
            "the injected rewrite-publish fault must actually have fired"
        );
        assert!(
            rewrite_records(&store, &tenant, Signal::Metrics, 0, 0)
                .await
                .is_empty(),
            "a faulted rewrite publishes no live rewrite record"
        );
        assert!(
            !object_exists(&store, &done_key).await,
            "no rewrite completed, so no .done may be written"
        );
        assert!(
            object_exists(&store, &dreq_key).await,
            "the .dreq is kept: it is never removed without its .done"
        );
        assert!(
            object_exists(&store, &data_key).await,
            "no partial deletion: the pre-rewrite input still holds the subject's bytes, so the \
             erasure is fully recoverable after the fault"
        );

        // Tick 2, past the one-shot fault but still at TEST_NOW_NS: the rewrite
        // publish now succeeds, so the record lands. Completion is a separate
        // gate: the ack-open ingest hour 10_000 is unsealed at TEST_NOW_NS, so
        // ADR-0064 (issue #1290) still blocks the `.done`. The retry proves the
        // fault cleared (record published); the missing `.done` proves the seal
        // gate, not the fault, now holds the request pending.
        harness.tick(&store, &tenant, TEST_NOW_NS, 1).await;
        assert_eq!(
            rewrite_records(&store, &tenant, Signal::Metrics, 0, 0)
                .await
                .len(),
            1,
            "the fault-free retry publishes the rewrite record"
        );
        assert!(
            !object_exists(&store, &done_key).await,
            "the ack-open ingest hour 10_000 is unsealed at TEST_NOW_NS, so completion is blocked: \
             the retry republished the rewrite but no .done is written this tick (ADR-0064, #1290)"
        );
        assert!(
            object_exists(&store, &dreq_key).await,
            "the request stays pending on the unsealed ack-open hour, so its .dreq survives"
        );

        // A fold publishes the tenant's first HEAD, the newer HEAD version the
        // rewritten bucket waits for (ADR-4747, the fold race amendment). Tick
        // 3, past the ack-open hour's seal bound: the request completes.
        fold_once(inner.clone(), &tenant, Signal::Metrics, 1, TEST_NOW_NS).await;
        let ack_sealed_ns = harness.ack_hour_sealed_ns(TEST_NOW_NS);
        harness.tick(&store, &tenant, ack_sealed_ns, 1).await;
        assert!(
            object_exists(&store, &done_key).await,
            "once the ack-open hour seals, the fault-free retry completes the request"
        );
        assert!(
            object_exists(&store, &dreq_key).await,
            ".dreq is kept until protection_horizon elapses past .done"
        );

        // Tick 4, past the horizon: the request is swept and the input physically
        // removed -- the erasure the fault deferred is now durably complete.
        let past_horizon = ack_sealed_ns + harness.protection_horizon_ns() + 1;
        harness.tick(&store, &tenant, past_horizon, 1).await;
        assert!(
            object_exists(&store, &done_key).await,
            ".done is permanent erasure evidence"
        );
        assert!(
            !object_exists(&store, &dreq_key).await,
            ".dreq is swept once its .done is older than protection_horizon"
        );
        assert!(
            !object_exists(&store, &data_key).await,
            "physical absence: the input the fault preserved is now superseded and swept"
        );
    }
}

/// ADR-4747, the fold race amendment, through the server's own erasure pass
/// ([`crate::maintain::run_erasure_pass`]): a request that has a rewrite
/// completes only on a HEAD read at a version different from the first sight
/// this process took of each of its rewrite records.
mod fold_race {
    use super::*;
    use std::collections::{BTreeMap, BTreeSet};
    use std::ops::Range;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};

    use ravel_catalog::{Catalog, CatalogConfig, FoldReport};
    use ravel_maintain::erasure_rewrite::FirstSight;
    use ravel_maintain::scan::MaintainMemo;
    use ravel_maintain::{FixedClock, NoLeases};
    use ravel_object_store::{
        Capabilities, DelimitedList, GetOutcome, ListPage, MultipartUpload, ObjectMeta, PageToken,
        Pin, PinnedRead, PutOutcome, StoreError,
    };
    use tokio::sync::Notify;

    /// The ingest hour row 1 erases.
    const H: u32 = 495_000;
    /// The pair's shards; every pass walks both.
    const SHARDS: u32 = 2;
    const REQUEST: u128 = 0x4747;

    fn tenant_id() -> TenantId {
        TenantId::new("acme")
    }

    fn tenant() -> TenantHash {
        tenant_id().hash()
    }

    fn hour_ns(hour: u32) -> i64 {
        i64::from(hour) * NS_PER_HOUR
    }

    /// A clock at which every hour through `last` is sealed and plannable for
    /// the erasure and sealed for a fold, whose watermark is then `last`.
    fn sealed_after(last: u32) -> i64 {
        hour_ns(last) + 3 * NS_PER_HOUR
    }

    fn head_key() -> String {
        crate::fold::head_key(&tenant(), Signal::Metrics)
    }

    // --- the logging store ------------------------------------------------

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Actor {
        Fold,
        Erasure,
    }

    /// One request as a [`Logged`] store forwarded it.
    #[derive(Clone, Debug)]
    struct Event {
        actor: Actor,
        op: &'static str,
        key: String,
    }

    type Log = Arc<Mutex<Vec<Event>>>;

    /// A fold's HEAD PUT hold: `reached` fires when the PUT arrives, which is
    /// forwarded only once `release` fires. Only the first HEAD PUT is held.
    struct Hold {
        reached: Notify,
        release: Notify,
        used: AtomicBool,
    }

    impl Hold {
        fn new() -> Arc<Self> {
            Arc::new(Hold {
                reached: Notify::new(),
                release: Notify::new(),
                used: AtomicBool::new(false),
            })
        }
    }

    /// A store over a shared one that appends every request to one ordered
    /// log under its actor and, with a [`Hold`], holds the first HEAD PUT.
    struct Logged {
        inner: Arc<dyn ObjectStoreBackend>,
        actor: Actor,
        log: Log,
        hold: Option<Arc<Hold>>,
    }

    impl Logged {
        fn record(&self, op: &'static str, key: &str) {
            self.log.lock().expect("log lock").push(Event {
                actor: self.actor,
                op,
                key: key.to_string(),
            });
        }
    }

    #[async_trait::async_trait]
    impl ObjectStoreBackend for Logged {
        async fn put(
            &self,
            key: &str,
            data: bytes::Bytes,
            opts: PutOptions,
        ) -> Result<PutOutcome, StoreError> {
            if key == head_key()
                && let Some(hold) = &self.hold
                && !hold.used.swap(true, Ordering::SeqCst)
            {
                hold.reached.notify_one();
                hold.release.notified().await;
            }
            self.record("put", key);
            self.inner.put(key, data, opts).await
        }

        async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
            self.record("get", key);
            self.inner.get(key, range).await
        }

        async fn get_pinned(
            &self,
            key: &str,
            range: GetRange,
            pin: &Pin,
        ) -> Result<PinnedRead, StoreError> {
            self.record("get", key);
            self.inner.get_pinned(key, range, pin).await
        }

        async fn get_with_pin(&self, key: &str, range: GetRange) -> Result<PinnedRead, StoreError> {
            self.record("get", key);
            self.inner.get_with_pin(key, range).await
        }

        async fn pin_of(&self, key: &str) -> Result<(ObjectMeta, Pin), StoreError> {
            self.record("head", key);
            self.inner.pin_of(key).await
        }

        async fn put_multipart<'a>(
            &'a self,
            key: &str,
        ) -> Result<Box<dyn MultipartUpload + 'a>, StoreError> {
            self.record("put_multipart", key);
            self.inner.put_multipart(key).await
        }

        async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
            self.record("head", key);
            self.inner.head(key).await
        }

        async fn list(
            &self,
            prefix: &str,
            page: Option<PageToken>,
        ) -> Result<ListPage, StoreError> {
            self.record("list", prefix);
            self.inner.list(prefix, page).await
        }

        async fn list_after(
            &self,
            prefix: &str,
            start_after: Option<&str>,
            page: Option<PageToken>,
        ) -> Result<ListPage, StoreError> {
            self.record("list", prefix);
            self.inner.list_after(prefix, start_after, page).await
        }

        async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
            self.record("list_delimited", prefix);
            self.inner.list_delimited(prefix).await
        }

        async fn delete(&self, key: &str) -> Result<(), StoreError> {
            self.record("delete", key);
            self.inner.delete(key).await
        }

        fn capabilities(&self) -> Capabilities {
            self.inner.capabilities()
        }

        fn observed_store_time_ns(&self) -> Option<i64> {
            self.inner.observed_store_time_ns()
        }
    }

    // --- the rig ----------------------------------------------------------

    /// The shared store and the one ordered log.
    struct Rig {
        base: Arc<dyn ObjectStoreBackend>,
        log: Log,
    }

    impl Rig {
        fn new() -> Self {
            Rig {
                base: Arc::new(MemoryStore::new()),
                log: Arc::default(),
            }
        }

        /// The erasure side's store, logged as [`Actor::Erasure`].
        fn erasure(&self) -> Logged {
            self.erasure_over(self.base.clone())
        }

        /// The erasure side's store over `inner` (a fault store over
        /// [`Rig::base`], say).
        fn erasure_over(&self, inner: Arc<dyn ObjectStoreBackend>) -> Logged {
            Logged {
                inner,
                actor: Actor::Erasure,
                log: self.log.clone(),
                hold: None,
            }
        }

        /// A catalog whose requests are logged as [`Actor::Fold`], holding its
        /// first HEAD PUT on `hold`.
        fn catalog(&self, hold: Option<Arc<Hold>>) -> Catalog {
            Catalog::new(
                Arc::new(Logged {
                    inner: self.base.clone(),
                    actor: Actor::Fold,
                    log: self.log.clone(),
                    hold,
                }),
                CatalogConfig {
                    shard_count: SHARDS,
                    ..crate::query::server_catalog_config_base()
                },
            )
            .expect("catalog")
        }

        /// One fold at `now_ns`, not held. Asserts it published a HEAD.
        async fn fold(&self, now_ns: i64, folder: u128) -> FoldReport {
            let report = self
                .catalog(None)
                .fold(
                    &tenant(),
                    Signal::Metrics,
                    Uuid::from_u128(folder),
                    now_ns,
                    &[],
                    None,
                )
                .await
                .expect("fold");
            assert!(!report.no_op, "the fold publishes a HEAD: {report:?}");
            report
        }

        fn log(&self) -> Vec<Event> {
            self.log.lock().expect("log lock").clone()
        }

        fn mark(&self) -> usize {
            self.log.lock().expect("log lock").len()
        }

        /// The log indexes of `actor` doing `op` on exactly `key`.
        fn positions(&self, actor: Actor, op: &str, key: &str) -> Vec<usize> {
            self.log()
                .iter()
                .enumerate()
                .filter(|(_, e)| e.actor == actor && e.op == op && e.key == key)
                .map(|(i, _)| i)
                .collect()
        }

        /// The erasure side's HEAD GETs inside `span`.
        fn head_gets(&self, span: &Range<usize>) -> usize {
            self.positions(Actor::Erasure, "get", &head_key())
                .into_iter()
                .filter(|i| span.contains(i))
                .count()
        }
    }

    /// The compactor config every [`TickHarness`] uses.
    fn compactor() -> ravel_maintain::CompactorConfig {
        TickHarness::new().compactor
    }

    /// One production erasure pass at `now_ns` over [`SHARDS`] shards.
    async fn pass(store: &dyn ObjectStoreBackend, memo: &mut MaintainMemo, now_ns: i64) {
        crate::maintain::run_erasure_pass(
            store,
            &FixedClock::new(now_ns),
            &compactor(),
            &NoLeases,
            &tenant(),
            Signal::Metrics,
            SHARDS,
            memo,
            &MaintenanceSafetyMetrics::default(),
        )
        .await;
    }

    /// One L0 input holding the subject in `(shard, hour)`, as writer
    /// sequence `seq`, and a bystander beside it when `bystander`, so a
    /// rewrite keeps a part. Returns its data key.
    async fn seed(
        store: &dyn ObjectStoreBackend,
        shard: u32,
        seq: u64,
        hour: u32,
        bystander: bool,
    ) -> String {
        seed_for(store, &tenant_id(), shard, seq, hour, bystander).await
    }

    /// [`seed`] for `tenant`.
    async fn seed_for(
        store: &dyn ObjectStoreBackend,
        tenant: &TenantId,
        shard: u32,
        seq: u64,
        hour: u32,
        bystander: bool,
    ) -> String {
        let (_, commit) = publish_subject_l0_on(store, tenant, shard, seq, hour, bystander).await;
        let got = store
            .get(&commit, GetRange::Full)
            .await
            .expect("commit record");
        keys::reconstruct_data_key(&record::decode(&got.data).expect("decode commit record"))
            .expect("data key")
    }

    /// A request erasing the subject over the event times of hours `first`
    /// through `last`, acknowledged inside `first`. Returns its `.done` key.
    async fn submit(store: &dyn ObjectStoreBackend, id: Uuid, first: u32, last: u32) -> String {
        submit_for(store, &tenant(), id, first, last).await
    }

    /// [`submit`] for `tenant`.
    async fn submit_for(
        store: &dyn ObjectStoreBackend,
        tenant: &TenantHash,
        id: Uuid,
        first: u32,
        last: u32,
    ) -> String {
        let request = ravel_proto::commit::v1::ErasureRequest {
            format_version: ravel_commit::erasure::FORMAT_VERSION,
            tenant_hash: tenant.0.to_vec(),
            signal: ravel_commit::signal::to_proto(Signal::Metrics) as i32,
            request_id: id.to_string(),
            created_unix_ns: hour_ns(first) + 1,
            predicate: vec![ravel_proto::commit::v1::ErasurePredicateMatcher {
                key: SUBJECT_KEY.to_string(),
                value: ERASED_SUBJECT.to_string(),
            }],
            window_start_ns: hour_ns(first),
            window_end_ns: hour_ns(last + 1),
            reason: "dsar".to_string(),
        };
        ravel_commit::erasure::validate_request(&request).expect("valid request");
        let key = keys::erasure_request_key(tenant, Signal::Metrics, id).expect("dreq key");
        store
            .put(
                &key,
                ravel_commit::erasure::encode_request(&request),
                PutOptions::create_if_absent(),
            )
            .await
            .expect("submit .dreq");
        keys::erasure_completion_key(tenant, Signal::Metrics, id).expect("done key")
    }

    async fn exists(store: &dyn ObjectStoreBackend, key: &str) -> bool {
        store.get(key, GetRange::Full).await.is_ok()
    }

    /// The `.done` keys of the tenant's metrics.
    async fn done_keys(store: &dyn ObjectStoreBackend) -> Vec<String> {
        list_all(store, &keys::del_prefix(&tenant(), Signal::Metrics))
            .await
            .expect("list del/")
            .into_iter()
            .map(|m| m.key)
            .filter(|k| k.ends_with(".done"))
            .collect()
    }

    async fn head_version(store: &dyn ObjectStoreBackend) -> ravel_object_store::Version {
        store
            .get(&head_key(), GetRange::Full)
            .await
            .expect("HEAD present")
            .version
    }

    /// Every data-object key the current HEAD names in `(shard, hour)`.
    async fn head_named(store: &dyn ObjectStoreBackend, shard: u32, hour: u32) -> BTreeSet<String> {
        let got = store.get(&head_key(), GetRange::Full).await.expect("HEAD");
        let head = ravel_catalog::decode_head(&got.data).expect("HEAD decodes");
        let limits = ravel_catalog::PartLimits {
            max_snapshot_part_bytes: ravel_catalog::DEFAULT_MAX_SNAPSHOT_PART_BYTES,
        };
        let mut out = BTreeSet::new();
        for part_ref in &head.parts {
            let bytes = store
                .get(&part_ref.key, GetRange::Full)
                .await
                .expect("part")
                .data;
            let part = ravel_catalog::decode_part(&bytes, &limits).expect("part decodes");
            for entry in &part.entries {
                if entry.ingest_hour_bucket != hour || entry.shard != shard {
                    continue;
                }
                let content_hash: [u8; 32] = entry.content_hash.as_slice().try_into().unwrap();
                let key = if entry.level == 0 {
                    let writer_id: [u8; 16] = entry.writer_id.as_slice().try_into().unwrap();
                    keys::data_key(
                        &tenant(),
                        Signal::Metrics,
                        entry.shard,
                        Uuid::from_bytes(writer_id),
                        entry.writer_epoch,
                        entry.writer_seq,
                        &content_hash,
                    )
                    .unwrap()
                } else {
                    let input_set_hash: [u8; 32] = entry.writer_id.as_slice().try_into().unwrap();
                    keys::l1_part_key(
                        &tenant(),
                        Signal::Metrics,
                        entry.shard,
                        entry.ingest_hour_bucket,
                        &hex::encode(&input_set_hash[..8]),
                        u32::try_from(entry.writer_epoch).unwrap(),
                        &hex::encode(&content_hash[..8]),
                    )
                    .unwrap()
                };
                out.insert(key);
            }
        }
        out
    }

    /// The keys of the rewrite records in `(shard, hour)`, sorted.
    async fn rewrite_record_keys(
        store: &dyn ObjectStoreBackend,
        shard: u32,
        hour: u32,
    ) -> Vec<String> {
        let prefix = keys::commit_shard_hour_prefix(&tenant(), Signal::Metrics, shard, hour)
            .expect("hour prefix");
        let mut out: Vec<String> = list_all(store, &prefix)
            .await
            .expect("list hour")
            .into_iter()
            .map(|m| m.key)
            .filter(|k| k.contains("/rw."))
            .collect();
        out.sort();
        out
    }

    /// The part keys of the one rewrite record of `(shard, hour)`, with its
    /// key.
    async fn the_rewrite(
        store: &dyn ObjectStoreBackend,
        shard: u32,
        hour: u32,
    ) -> (String, BTreeSet<String>) {
        let found = rewrite_record_keys(store, shard, hour).await;
        assert_eq!(found.len(), 1, "one rewrite record: {found:?}");
        let got = store.get(&found[0], GetRange::Full).await.expect("record");
        let record = ravel_commit::erasure::decode_rewrite(&got.data).expect("decode rewrite");
        let parts: BTreeSet<String> = record
            .parts
            .iter()
            .map(|p| keys::reconstruct_rewrite_part_key(&record, p).expect("part key"))
            .collect();
        assert!(!parts.is_empty());
        (found[0].clone(), parts)
    }

    fn hour_prefix(shard: u32, hour: u32) -> String {
        keys::commit_shard_hour_prefix(&tenant(), Signal::Metrics, shard, hour)
            .expect("hour prefix")
    }

    // --- A: row 1 through the server's pass ---------------------------------

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum HeadAtStart {
        /// A fold one hour earlier published HEAD with watermark `H - 1`, so
        /// `H` is above it and the held fold writes conditional on that HEAD.
        Present,
        /// No fold ran: the held fold creates HEAD.
        Absent,
    }

    /// Row 1 of `erasure_done_before_fold_publish.rs` with the server's
    /// erasure pass in place of the crate's: one input in `H - 1` (outside the
    /// request's window) and two in `H`, all holding the subject. A fold
    /// lists `H` and is held at its HEAD PUT; the pass rewrites `H`; passes 1
    /// and 2 write no `.done`; the released HEAD names exactly the two
    /// superseded inputs; pass 3 writes no `.done`; a refold one hour later
    /// names the rewrite's parts; pass 4 writes exactly one `.done`.
    ///
    /// Rules out the served set and the HEAD check alone (the server before
    /// the first-sight condition): pass 1 reads the HEAD the held fold is
    /// about to replace, finds nothing named in `H`, and writes `.done` before
    /// the held HEAD PUT. With HEAD absent it also rules out an absent HEAD
    /// read as a completing read.
    async fn done_waits_for_a_newer_head(start: HeadAtStart) {
        let rig = Rig::new();
        let base = rig.base.as_ref();
        let now = sealed_after(H);
        seed(base, 0, 1, H - 1, true).await;
        let inputs = BTreeSet::from([
            seed(base, 0, 2, H, true).await,
            seed(base, 0, 3, H, true).await,
        ]);
        let id = Uuid::from_u128(REQUEST);
        let done = submit(base, id, H, H).await;
        if start == HeadAtStart::Present {
            let earlier = rig.fold(now - NS_PER_HOUR, 1).await;
            assert_eq!(earlier.watermark_hour, Some(H - 1), "{earlier:?}");
            assert!(head_named(base, 0, H).await.is_empty());
        }

        let erasure = rig.erasure();
        let mut memo = MaintainMemo::with_default_interval();
        let hold = Hold::new();
        let catalog = rig.catalog(Some(hold.clone()));
        let held_tenant = tenant();
        let held = catalog.fold(
            &held_tenant,
            Signal::Metrics,
            Uuid::from_u128(2),
            now,
            &[],
            None,
        );
        let passes = async {
            hold.reached.notified().await;
            let one = rig.mark();
            pass(&erasure, &mut memo, now).await;
            let one = one..rig.mark();
            let done_after_one = exists(base, &done).await;
            let two = rig.mark();
            pass(&erasure, &mut memo, now).await;
            let two = two..rig.mark();
            let done_after_two = exists(base, &done).await;
            hold.release.notify_one();
            (one, done_after_one, two, done_after_two)
        };
        let (released, (one, done_after_one, two, done_after_two)) = tokio::join!(held, passes);
        assert!(
            !done_after_one,
            "{start:?}: pass 1 writes no .done while the fold that listed H before the \
             rewrite is held at its HEAD PUT"
        );
        assert!(!done_after_two, "{start:?}: pass 2 writes no .done");
        let released = released.expect("the released fold returns Ok");
        assert!(!released.no_op, "{released:?}");
        assert_eq!(released.watermark_hour, Some(H), "{released:?}");
        assert_eq!(
            head_named(base, 0, H).await,
            inputs,
            "{start:?}: the released HEAD names exactly the two superseded inputs of H"
        );
        let held_put = rig.mark();

        let three = rig.mark();
        pass(&erasure, &mut memo, now).await;
        let three = three..rig.mark();
        assert!(
            !exists(base, &done).await,
            "{start:?}: pass 3 writes no .done"
        );

        let refold_start = rig.mark();
        let refold = rig.fold(now + NS_PER_HOUR, 3).await;
        assert_eq!(refold.watermark_hour, Some(H + 1), "{refold:?}");
        let refold_span = refold_start..rig.mark();
        let (record_key, parts) = the_rewrite(base, 0, H).await;
        assert_eq!(
            head_named(base, 0, H).await,
            parts,
            "{start:?}: the refold's HEAD names exactly the rewrite's parts"
        );

        let four = rig.mark();
        pass(&erasure, &mut memo, now).await;
        let four = four..rig.mark();
        assert_eq!(
            done_keys(base).await,
            vec![done.clone()],
            "{start:?}: pass 4 writes exactly one .done"
        );

        // The order, each step once.
        let fold_lists: Vec<usize> = rig
            .positions(Actor::Fold, "list", &hour_prefix(0, H))
            .into_iter()
            .filter(|i| *i < held_put)
            .collect();
        assert_eq!(fold_lists.len(), 1, "{start:?}: the held fold lists H once");
        let record_puts = rig.positions(Actor::Erasure, "put", &record_key);
        assert_eq!(record_puts.len(), 1, "{start:?}: one rewrite record PUT");
        let pass_one_gets: Vec<usize> = rig
            .positions(Actor::Erasure, "get", &head_key())
            .into_iter()
            .filter(|i| one.contains(i))
            .collect();
        assert_eq!(pass_one_gets.len(), 1, "{start:?}: pass 1 reads HEAD once");
        let held_puts: Vec<usize> = rig
            .positions(Actor::Fold, "put", &head_key())
            .into_iter()
            .filter(|i| (two.end..held_put).contains(i))
            .collect();
        assert_eq!(held_puts.len(), 1, "{start:?}: the released HEAD PUT");
        let refold_puts: Vec<usize> = rig
            .positions(Actor::Fold, "put", &head_key())
            .into_iter()
            .filter(|i| refold_span.contains(i))
            .collect();
        assert_eq!(refold_puts.len(), 1, "{start:?}: the refold's HEAD PUT");
        let done_puts = rig.positions(Actor::Erasure, "put", &done);
        assert_eq!(done_puts.len(), 1, "{start:?}: one .done PUT");
        let order = [
            fold_lists[0],
            record_puts[0],
            pass_one_gets[0],
            held_puts[0],
            refold_puts[0],
            done_puts[0],
        ];
        assert!(
            order.windows(2).all(|w| w[0] < w[1]),
            "{start:?}: fold LIST of H < rewrite record PUT < pass 1 HEAD GET < released \
             HEAD PUT < refold HEAD PUT < .done PUT, got {order:?}"
        );
        assert!(four.contains(&done_puts[0]));

        // One HEAD GET a pass; the completing pass adds the invariant
        // evidence's own read in a capture build.
        for (n, span) in [(1, &one), (2, &two), (3, &three)] {
            assert_eq!(
                rig.head_gets(span),
                1,
                "{start:?}: pass {n} reads HEAD once"
            );
        }
        assert_eq!(
            rig.head_gets(&four),
            1 + usize::from(ravel_invariant::EVALUATES),
            "{start:?}: pass 4 reads HEAD once, plus once for the evidence when it evaluates"
        );
    }

    #[tokio::test]
    async fn done_waits_for_a_head_newer_than_the_rewrite() {
        done_waits_for_a_newer_head(HeadAtStart::Present).await;
    }

    #[tokio::test]
    async fn done_waits_for_a_head_newer_than_the_rewrite_on_a_first_fold() {
        done_waits_for_a_newer_head(HeadAtStart::Absent).await;
    }

    // --- B: what one pass costs ---------------------------------------------

    /// The kind of each key a pass touches: the catalog HEAD, another catalog
    /// object, or the first directory under the tenant's metrics prefix
    /// (`c`, `l0`, `l1`, `del`, ...).
    fn kind_of(key: &str) -> String {
        if key == head_key() {
            return "catalog HEAD".to_string();
        }
        let tenant_prefix = format!("t/{}/", tenant().to_hex());
        let rest = key.strip_prefix(&tenant_prefix).unwrap_or(key);
        if rest.starts_with("catalog/") {
            return "catalog".to_string();
        }
        let signal_prefix = format!("{}/", Signal::Metrics.key_prefix());
        let rest = rest.strip_prefix(&signal_prefix).unwrap_or(rest);
        rest.split('/').next().unwrap_or("").to_string()
    }

    /// `(op, kind)` request counts of the erasure side in `span`, catalog
    /// keys left out.
    fn data_figures(rig: &Rig, span: &Range<usize>) -> BTreeMap<(String, String), usize> {
        let mut out = BTreeMap::new();
        for event in &rig.log()[span.clone()] {
            let kind = kind_of(&event.key);
            if event.actor != Actor::Erasure || kind.starts_with("catalog") {
                continue;
            }
            *out.entry((event.op.to_string(), kind)).or_default() += 1;
        }
        out
    }

    /// GETs of each catalog key other than HEAD in `span`.
    fn part_gets(rig: &Rig, span: &Range<usize>) -> BTreeMap<String, usize> {
        let mut out = BTreeMap::new();
        for event in &rig.log()[span.clone()] {
            if event.actor == Actor::Erasure
                && event.op == "get"
                && kind_of(&event.key) == "catalog"
            {
                *out.entry(event.key.clone()).or_default() += 1;
            }
        }
        out
    }

    /// Three hours by two shards, one input each, holding only the subject
    /// (so each rewrite publishes a record with no part); one request over
    /// the three hours. Returns the rig and the `.done` key.
    async fn six_buckets() -> (Rig, String) {
        let rig = Rig::new();
        let base = rig.base.as_ref();
        for shard in 0..SHARDS {
            for hour in H..H + 3 {
                seed(
                    base,
                    shard,
                    u64::from(1 + shard * 3 + (hour - H)),
                    hour,
                    false,
                )
                .await;
            }
        }
        let done = submit(base, Uuid::from_u128(REQUEST), H, H + 2).await;
        (rig, done)
    }

    /// B. One request over three hours by two shards, HEAD present and naming
    /// every input. Pass 1 rewrites all six buckets and is blocked by HEAD;
    /// after a refold, pass 2 writes the `.done`. Each pass reads HEAD once
    /// and each part HEAD names once (once more each, on the completing pass,
    /// for the invariant evidence in a capture build), lists no `maint/unn/`,
    /// and issues exactly the LISTs and GETs of every data prefix the pass
    /// issued before the first-sight condition.
    ///
    /// Rules out a fresh cache per bucket (six HEAD GETs a pass, the server
    /// before this change) and a judge interleaved with the rewrites through
    /// one shared cache (the later buckets' first sights would need a fresh
    /// HEAD GET each, as the cache's read predates their gather).
    #[tokio::test]
    async fn a_pass_reads_head_once_for_six_buckets() {
        let (rig, done) = six_buckets().await;
        let base = rig.base.as_ref();
        let now = sealed_after(H + 2);
        let folded = rig.fold(now, 1).await;
        assert_eq!(folded.watermark_hour, Some(H + 2), "{folded:?}");
        let erasure = rig.erasure();
        let mut memo = MaintainMemo::with_default_interval();

        let one = rig.mark();
        pass(&erasure, &mut memo, now).await;
        let one = one..rig.mark();
        assert!(!exists(base, &done).await, "pass 1 is blocked by HEAD");
        for shard in 0..SHARDS {
            for hour in H..H + 3 {
                assert_eq!(rewrite_record_keys(base, shard, hour).await.len(), 1);
            }
        }

        rig.fold(now + NS_PER_HOUR, 2).await;
        let two = rig.mark();
        pass(&erasure, &mut memo, now).await;
        let two = two..rig.mark();
        assert_eq!(
            done_keys(base).await,
            vec![done.clone()],
            "pass 2 completes"
        );

        let evidence = usize::from(ravel_invariant::EVALUATES);
        let figures = [
            (
                "pass 1",
                rig.head_gets(&one),
                part_gets(&rig, &one),
                data_figures(&rig, &one),
            ),
            (
                "pass 2",
                rig.head_gets(&two),
                part_gets(&rig, &two),
                data_figures(&rig, &two),
            ),
        ];
        // The figures of the pass before the first-sight condition, over this
        // fixture: pass 1 rewrites six buckets (one LIST of the shard's hours
        // and one rewrite record PUT a shard and a bucket), pass 2 writes the
        // `.done` after one GET of each bucket's rewrite record for its
        // `bucket_drops`; the capture build's evidence lists and reads each
        // bucket again on pass 2.
        let figure = |op: &str, kind: &str, n: usize| ((op.to_string(), kind.to_string()), n);
        let expected_data: [BTreeMap<(String, String), usize>; 2] = [
            BTreeMap::from([
                figure("get", "c", 30),
                figure("get", "del", 1),
                figure("get", "l0", 30),
                figure("list", "c", 24),
                figure("list", "del", 2),
                figure("list_delimited", "c", 2),
                figure("put", "c", 6),
            ]),
            BTreeMap::from([
                figure("get", "c", 30 + 6 + 24 * evidence),
                figure("get", "del", 2),
                figure("list", "c", 18 + 12 * evidence),
                figure("list", "del", 2),
                figure("list_delimited", "c", 2 + 4 * evidence),
                figure("put", "del", 1),
            ]),
        ];
        for (n, (name, head_gets, parts, data)) in figures.iter().enumerate() {
            let completes = n == 1;
            assert_eq!(
                *head_gets,
                1 + if completes { evidence } else { 0 },
                "{name}: HEAD GETs"
            );
            assert!(!parts.is_empty(), "{name}: HEAD names at least one part");
            for (key, gets) in parts {
                assert_eq!(
                    *gets,
                    1 + if completes { evidence } else { 0 },
                    "{name}: GETs of {key}"
                );
            }
            assert!(
                !data.keys().any(|(_, kind)| kind == "maint"),
                "{name}: no maint/ request: {data:?}"
            );
            assert_eq!(
                *data, expected_data[n],
                "{name}: data-prefix LISTs and GETs"
            );
        }
    }

    // --- shared by C to F -----------------------------------------------------

    /// The number of first sights `memo` holds for the tenant's metrics, or
    /// `None` when it holds no state for the pair.
    fn sights(memo: &MaintainMemo) -> Option<usize> {
        memo.erasure_first_sights(tenant(), Signal::Metrics)
            .map(|s| s.len())
    }

    /// The first sight `memo` holds for the record at `key`.
    fn sight_of(memo: &MaintainMemo, key: &str) -> Option<FirstSight> {
        memo.erasure_first_sights(tenant(), Signal::Metrics)
            .and_then(|s| s.get(key).cloned())
    }

    /// The `.done` objects of the tenant's metrics.
    async fn dones(rig: &Rig) -> usize {
        done_keys(rig.base.as_ref()).await.len()
    }

    /// A fold at `now_ns` that moves HEAD to a new version. Returns it.
    async fn new_head(rig: &Rig, now_ns: i64, folder: u128) -> ravel_object_store::Version {
        let before = rig
            .base
            .get(&head_key(), GetRange::Full)
            .await
            .ok()
            .map(|got| got.version);
        rig.fold(now_ns, folder).await;
        let after = head_version(rig.base.as_ref()).await;
        assert_ne!(before, Some(after.clone()), "the fold moved HEAD");
        after
    }

    /// A store over the rig's base failing the first LIST under shard 1's
    /// commit prefix: the pass's scan-hour listing of that shard.
    fn failing_shard_one_listing(
        rig: &Rig,
    ) -> Arc<ravel_object_store::fault::FaultStore<Arc<dyn ObjectStoreBackend>>> {
        use ravel_object_store::fault::{
            FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
        };
        let shard_one = keys::commit_shard_prefix(&tenant(), Signal::Metrics, 1).expect("prefix");
        Arc::new(FaultStore::new(
            rig.base.clone(),
            FaultPlan::empty().with_rule(
                Rule::new(
                    Op::List,
                    ScriptedFault::Transient("shard 1 listing unavailable".into()),
                )
                .with_key_contains(shard_one)
                .with_occurrence(Occurrence::Nth(1)),
            ),
        ))
    }

    /// A store over the rig's base failing the second LIST under the commit
    /// prefix of `(shard, hour)`. On a pass whose rewrite of the bucket is
    /// already applied, the first is the rewrite's own LIST and the second the
    /// gather's served-set LIST, so the gather of that bucket fails.
    fn failing_bucket_gather(
        rig: &Rig,
        shard: u32,
        hour: u32,
    ) -> Arc<ravel_object_store::fault::FaultStore<Arc<dyn ObjectStoreBackend>>> {
        use ravel_object_store::fault::{
            FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
        };
        Arc::new(FaultStore::new(
            rig.base.clone(),
            FaultPlan::empty().with_rule(
                Rule::new(
                    Op::List,
                    ScriptedFault::Transient("bucket gather unavailable".into()),
                )
                .with_key_contains(hour_prefix(shard, hour))
                .with_occurrence(Occurrence::Nth(2)),
            ),
        ))
    }

    /// Delete every object under the commit prefix of `(shard, hour)`.
    async fn delete_bucket(store: &dyn ObjectStoreBackend, shard: u32, hour: u32) {
        let listed = list_all(store, &hour_prefix(shard, hour))
            .await
            .expect("list the bucket");
        assert!(!listed.is_empty(), "the bucket holds objects to delete");
        for meta in listed {
            store.delete(&meta.key).await.expect("delete");
        }
        assert!(
            list_all(store, &hour_prefix(shard, hour))
                .await
                .expect("list the bucket")
                .is_empty()
        );
    }

    fn list_faults(
        store: &ravel_object_store::fault::FaultStore<Arc<dyn ObjectStoreBackend>>,
    ) -> u64 {
        use ravel_object_store::fault::{FaultKind, Op};
        store.fault_count(Op::List, FaultKind::Transient)
    }

    /// The rewrite record keys of `shard` over the three hours of
    /// [`six_buckets`].
    async fn shard_records(store: &dyn ObjectStoreBackend, shard: u32) -> Vec<String> {
        let mut out = Vec::new();
        for hour in H..H + 3 {
            out.extend(rewrite_record_keys(store, shard, hour).await);
        }
        out
    }

    // --- C: a restart -----------------------------------------------------------

    /// C. Pass 1 takes the first sight of the rewrite record (HEAD absent) and
    /// holds the request. The process restarts: a fresh memo. A fold moves
    /// HEAD; the new memo's first pass takes its own first sight at that
    /// version and writes 0 `.done`; after the next HEAD version, its next
    /// pass writes exactly one. The durable memo snapshot is the same bytes
    /// with and without first sights, and a memo seeded from it holds none.
    ///
    /// Rules out a missing first sight read as different (the new process's
    /// first pass completes) and first sights carried in the durable memo.
    #[tokio::test]
    async fn a_restart_takes_its_own_first_sight() {
        use ravel_maintain::worker_set::MaintainRecordKeys;
        let rig = Rig::new();
        let base = rig.base.as_ref();
        let now = sealed_after(H);
        seed(base, 0, 1, H, true).await;
        let done = submit(base, Uuid::from_u128(REQUEST), H, H).await;
        let erasure = rig.erasure();

        let mut old = MaintainMemo::with_default_interval();
        pass(&erasure, &mut old, now).await;
        let (record, _) = the_rewrite(base, 0, H).await;
        let old_sight = sight_of(&old, &record);
        assert!(!exists(base, &done).await, "pass 1 holds the request");

        // The durable snapshot carries no first sight.
        let pid = Uuid::from_u128(0x5EED);
        let keys = MaintainRecordKeys::from_file_keys(&[[0x4D; 32]]).expect("one key");
        let with_sights = old.snapshot_body();
        let framed = old.encode_snapshot(now, &pid, &keys);
        old.drop_erasure_first_sights(tenant(), Signal::Metrics);
        assert_eq!(sights(&old), None);
        assert_eq!(
            with_sights,
            old.snapshot_body(),
            "the snapshot body is byte-identical with and without first sights"
        );
        let mut seeded = MaintainMemo::with_default_interval();
        seeded
            .seed_from_snapshot(
                &ravel_maintain::VerifiedSnapshot::verify(pid, framed, &keys).expect("verifies"),
                ravel_maintain::MemoSnapshotLimits::DEFAULT,
                now,
                0,
                |_, _, _| true,
            )
            .expect("seeds");
        assert_eq!(sights(&seeded), None, "a seeded memo holds no first sight");

        // The new process.
        let mut fresh = MaintainMemo::with_default_interval();
        let v1 = new_head(&rig, now, 1).await;
        pass(&erasure, &mut fresh, now).await;
        assert_eq!(
            dones(&rig).await,
            0,
            "the new process's first pass writes no .done"
        );
        assert_eq!(sight_of(&fresh, &record), Some(FirstSight::Version(v1)));
        assert_eq!(
            old_sight,
            Some(FirstSight::Absent),
            "the old process's first sight"
        );
        new_head(&rig, now + NS_PER_HOUR, 2).await;
        pass(&erasure, &mut fresh, now).await;
        assert_eq!(
            done_keys(base).await,
            vec![done],
            "the pass after the next HEAD version writes exactly one .done"
        );
    }

    // --- D: an ownership move -------------------------------------------------

    /// A tenant whose metrics shard 0 `owner_wanted` owns under `live`.
    fn tenant_owned_by(owner_wanted: Uuid, live: &[Uuid], skip: &str) -> TenantId {
        (0..1_000)
            .map(|n| TenantId::new(format!("move-{n}")))
            .find(|t| {
                t.as_str() != skip
                    && ravel_maintain::owner(
                        &ravel_maintain::unit_key(&t.hash(), Signal::Metrics, 0),
                        live,
                    ) == Some(owner_wanted)
            })
            .expect("a tenant with that owner")
    }

    /// One maintain tick of `tenant` by `worker` under `live`, as the
    /// scheduled loop runs it.
    async fn tick_as(
        store: &dyn ObjectStoreBackend,
        worker: &ravel_maintain::WorkerSet,
        live: &[Uuid],
        tenant: &TenantHash,
        memo: &mut MaintainMemo,
        now_ns: i64,
    ) {
        crate::maintain::run_tick_with_refold(
            &FixedClock::new(now_ns),
            store,
            tenant,
            &compactor(),
            &ravel_maintain::RetentionConfig::default(),
            SHARDS,
            memo,
            &MaintenanceSafetyMetrics::default(),
            &MaintenanceOwnershipMetrics::new(STALLED_AFTER_INTERVALS),
            worker,
            live,
            None,
        )
        .await;
    }

    /// D. Process A ticks two tenants and takes a first sight in each (HEAD
    /// absent). Under a live set where process B owns shard 0 of the first
    /// tenant's metrics, A's tick leaves A's state for that pair `None`, while
    /// the second tenant, which A still owns, keeps its first sight. A fold
    /// moves the first tenant's HEAD; ownership returns to A, whose first
    /// pass back writes 0 `.done` and, after the next HEAD version, the next
    /// writes exactly one.
    ///
    /// Rules out state kept across ownership loss (A's first pass back
    /// compares the new HEAD with its old "absent" and completes) and state
    /// dropped for every pair (the second tenant's state is gone).
    #[tokio::test]
    async fn a_move_of_shard_zero_drops_only_that_pairs_first_sights() {
        let rig = Rig::new();
        let base = rig.base.as_ref();
        let now = sealed_after(H);
        let a = Uuid::from_u128(0xA);
        let b = Uuid::from_u128(0xB);
        let both = [a, b];
        let worker = ravel_maintain::WorkerSet::with_defaults(0).with_process_id(a);
        let alone = worker.solo_live_set();
        let moved = tenant_owned_by(b, &both, "");
        let kept = tenant_owned_by(a, &both, moved.as_str());
        let mut done = BTreeMap::new();
        for (n, t) in [&moved, &kept].into_iter().enumerate() {
            seed_for(base, t, 0, 1, H, true).await;
            let id = Uuid::from_u128(REQUEST + n as u128);
            done.insert(
                t.as_str().to_string(),
                submit_for(base, &t.hash(), id, H, H).await,
            );
        }
        let erasure = rig.erasure();
        let state = |memo: &MaintainMemo, t: &TenantId| {
            memo.erasure_first_sights(t.hash(), Signal::Metrics)
                .map(|s| s.len())
        };

        let mut memo = MaintainMemo::with_default_interval();
        for t in [&moved, &kept] {
            tick_as(&erasure, &worker, &alone, &t.hash(), &mut memo, now).await;
            assert_eq!(
                state(&memo, t),
                Some(1),
                "{}: A takes a first sight",
                t.as_str()
            );
        }

        // B owns shard 0 of `moved`; A still owns it of `kept`.
        for t in [&moved, &kept] {
            tick_as(&erasure, &worker, &both, &t.hash(), &mut memo, now).await;
        }
        assert_eq!(
            state(&memo, &moved),
            None,
            "A drops the pair it no longer owns"
        );
        assert_eq!(
            state(&memo, &kept),
            Some(1),
            "A keeps the pair it still owns"
        );

        // HEAD moves while B owns the pair; ownership returns to A.
        fold_once(
            rig.base.clone(),
            &moved.hash(),
            Signal::Metrics,
            SHARDS,
            now,
        )
        .await;
        tick_as(&erasure, &worker, &alone, &moved.hash(), &mut memo, now).await;
        assert_eq!(state(&memo, &moved), Some(1));
        assert!(
            !exists(base, &done[moved.as_str()]).await,
            "A's first pass back takes a new first sight and writes no .done"
        );
        fold_once(
            rig.base.clone(),
            &moved.hash(),
            Signal::Metrics,
            SHARDS,
            now + NS_PER_HOUR,
        )
        .await;
        tick_as(&erasure, &worker, &alone, &moved.hash(), &mut memo, now).await;
        assert!(
            exists(base, &done[moved.as_str()]).await,
            "the pass after the next HEAD version writes the .done"
        );
        assert!(!exists(base, &done[kept.as_str()]).await);
    }

    // --- E: deferral ------------------------------------------------------------

    /// E1. The scan-hour LIST of shard 1 fails once: the pass defers and
    /// writes 0 `.done`, but still judges the shard-0 buckets it gathered, so
    /// each shard-0 rewrite record has its first sight.
    ///
    /// Rules out judging only on passes that did not defer (no first sight).
    #[tokio::test]
    async fn a_deferred_pass_takes_the_first_sights_it_gathered() {
        let (rig, _done) = six_buckets().await;
        let now = sealed_after(H + 2);
        let fault = failing_shard_one_listing(&rig);
        let erasure = rig.erasure_over(fault.clone());
        let mut memo = MaintainMemo::with_default_interval();
        pass(&erasure, &mut memo, now).await;
        assert_eq!(
            list_faults(&fault),
            1,
            "the shard 1 listing fault fired once"
        );
        assert_eq!(dones(&rig).await, 0);
        let shard_zero = shard_records(rig.base.as_ref(), 0).await;
        assert_eq!(shard_zero.len(), 3);
        assert!(shard_records(rig.base.as_ref(), 1).await.is_empty());
        for key in &shard_zero {
            assert_eq!(sight_of(&memo, key), Some(FirstSight::Absent), "{key}");
        }
        assert_eq!(sights(&memo), Some(3));
    }

    /// E2. The judge's HEAD GET fails once: the pass defers, writes 0 `.done`,
    /// issues exactly one HEAD GET and takes no first sight; the next pass
    /// takes them.
    ///
    /// Rules out judging on after a HEAD error (a second bucket's judge reads
    /// HEAD again: two attempts).
    #[tokio::test]
    async fn a_failed_head_read_stops_the_judge_and_takes_no_first_sight() {
        use ravel_object_store::fault::{
            FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
        };
        let (rig, _done) = six_buckets().await;
        let now = sealed_after(H + 2);
        let fault = Arc::new(FaultStore::new(
            rig.base.clone(),
            FaultPlan::empty().with_rule(
                Rule::new(Op::Get, ScriptedFault::Transient("HEAD unavailable".into()))
                    .with_key_contains(head_key())
                    .with_occurrence(Occurrence::Nth(1)),
            ),
        ));
        let erasure = rig.erasure_over(fault.clone());
        let mut memo = MaintainMemo::with_default_interval();
        let one = rig.mark();
        pass(&erasure, &mut memo, now).await;
        let one = one..rig.mark();
        assert_eq!(fault.fault_count(Op::Get, FaultKind::Transient), 1);
        assert_eq!(rig.head_gets(&one), 1, "exactly one HEAD GET attempt");
        assert_eq!(dones(&rig).await, 0);
        assert_eq!(sights(&memo), Some(0), "no first sight after a HEAD error");

        pass(&erasure, &mut memo, now).await;
        assert_eq!(
            sights(&memo),
            Some(6),
            "the next pass takes every first sight"
        );
        assert_eq!(dones(&rig).await, 0);
    }

    // --- F: the state's bound ---------------------------------------------------

    /// F1. A pass over six live records holds exactly six first sights; once
    /// the request completes, a pass that gathers none of them (nothing is
    /// pending) leaves exactly 0.
    ///
    /// Rules out a state that never prunes (6 after the last pass).
    #[tokio::test]
    async fn first_sights_of_records_no_pass_gathers_are_dropped() {
        let (rig, done) = six_buckets().await;
        let now = sealed_after(H + 2);
        let erasure = rig.erasure();
        let mut memo = MaintainMemo::with_default_interval();
        pass(&erasure, &mut memo, now).await;
        assert_eq!(sights(&memo), Some(6));
        new_head(&rig, now, 1).await;
        pass(&erasure, &mut memo, now).await;
        assert_eq!(done_keys(rig.base.as_ref()).await, vec![done]);
        pass(&erasure, &mut memo, now).await;
        assert_eq!(sights(&memo), Some(0), "nothing pending, nothing kept");
    }

    /// F2. Pass 1 takes six first sights (HEAD absent); a fold moves HEAD to
    /// v1; pass 2 cannot list shard 1, defers, writes 0 `.done` and keeps all
    /// six first sights, each still absent; pass 3, with no HEAD write since
    /// v1, writes exactly one `.done`.
    ///
    /// Rules out a prune on every pass: pass 2 keeps only shard 0's three,
    /// pass 3 takes v1 as shard 1's first sights and holds, and the `.done`
    /// waits for a second HEAD version.
    #[tokio::test]
    async fn a_deferred_pass_keeps_every_first_sight() {
        let (rig, done) = six_buckets().await;
        let base = rig.base.as_ref();
        let now = sealed_after(H + 2);
        let erasure = rig.erasure();
        let mut memo = MaintainMemo::with_default_interval();
        let mut after_each = Vec::new();
        pass(&erasure, &mut memo, now).await;
        after_each.push(dones(&rig).await);
        assert_eq!(sights(&memo), Some(6));
        let v1 = new_head(&rig, now, 1).await;

        let fault = failing_shard_one_listing(&rig);
        pass(&rig.erasure_over(fault.clone()), &mut memo, now).await;
        after_each.push(dones(&rig).await);
        let after_pass_two = sights(&memo);
        let mut records = shard_records(base, 0).await;
        records.extend(shard_records(base, 1).await);
        let absent_after_pass_two = records
            .iter()
            .filter(|key| sight_of(&memo, key) == Some(FirstSight::Absent))
            .count();

        pass(&erasure, &mut memo, now).await;
        after_each.push(dones(&rig).await);
        assert_eq!(
            after_each,
            vec![0, 0, 1],
            ".done objects after passes 1 to 3 (first sights after pass 2: \
             {after_pass_two:?})"
        );
        assert_eq!(head_version(base).await, v1, "no HEAD write since v1");
        assert_eq!(
            list_faults(&fault),
            1,
            "the shard 1 listing fault fired once"
        );
        assert_eq!(records.len(), 6);
        assert_eq!(after_pass_two, Some(6), "pass 2 keeps every first sight");
        assert_eq!(absent_after_pass_two, 6, "each still absent");
        assert_eq!(done_keys(base).await, vec![done]);
    }

    /// F3. A request gathered on every pass, with a new HEAD version before
    /// passes 2 and 3: exactly one `.done`, written by pass 2.
    ///
    /// Rules out a prune that drops the first sights of records still
    /// gathered: every pass takes them again and holds, 0 `.done` across all
    /// three passes.
    #[tokio::test]
    async fn first_sights_of_records_still_gathered_are_kept() {
        let (rig, done) = six_buckets().await;
        let now = sealed_after(H + 2);
        let erasure = rig.erasure();
        let mut memo = MaintainMemo::with_default_interval();
        let mut after_each = Vec::new();
        pass(&erasure, &mut memo, now).await;
        after_each.push(dones(&rig).await);
        new_head(&rig, now, 1).await;
        pass(&erasure, &mut memo, now).await;
        after_each.push(dones(&rig).await);
        new_head(&rig, now + NS_PER_HOUR, 2).await;
        pass(&erasure, &mut memo, now).await;
        after_each.push(dones(&rig).await);
        assert_eq!(
            after_each,
            vec![0, 1, 1],
            ".done objects after passes 1, 2 and 3"
        );
        assert_eq!(done_keys(rig.base.as_ref()).await, vec![done]);
    }

    /// F4. A bucket whose gather fails on every second pass. Pass 1 is clean
    /// and takes six first sights (HEAD absent). Then three rounds of: a fold
    /// that moves HEAD, a pass whose gather of `(1, H)` fails once, and a
    /// clean pass. The first faulted pass defers and keeps all six first
    /// sights, and the clean pass after it writes the `.done`. Nothing is
    /// pending after pass 3, so the later faulted passes gather nothing and
    /// their fault never fires.
    ///
    /// Rules out a prune on every pass: each faulted pass drops `(1, H)`'s
    /// first sight (5 entries after pass 2), each clean pass takes it again
    /// from the HEAD the fold just wrote, and no pass of the seven completes.
    #[tokio::test]
    async fn a_gather_failing_every_second_pass_still_completes() {
        let (rig, done) = six_buckets().await;
        let now = sealed_after(H + 2);
        let erasure = rig.erasure();
        let mut memo = MaintainMemo::with_default_interval();
        let mut after_each = Vec::new();
        let mut faults = Vec::new();
        let mut after_pass_two = None;
        pass(&erasure, &mut memo, now).await;
        after_each.push(dones(&rig).await);
        assert_eq!(sights(&memo), Some(6));
        for round in 0..3u32 {
            new_head(
                &rig,
                now + i64::from(round) * NS_PER_HOUR,
                u128::from(round) + 1,
            )
            .await;
            let fault = failing_bucket_gather(&rig, 1, H);
            pass(&rig.erasure_over(fault.clone()), &mut memo, now).await;
            faults.push(list_faults(&fault));
            after_each.push(dones(&rig).await);
            if round == 0 {
                after_pass_two = sights(&memo);
            }
            pass(&erasure, &mut memo, now).await;
            after_each.push(dones(&rig).await);
        }
        assert_eq!(
            after_each,
            vec![0, 0, 1, 1, 1, 1, 1],
            ".done objects after passes 1 to 7 (first sights after pass 2: \
             {after_pass_two:?}, faults per faulted pass: {faults:?})"
        );
        assert_eq!(faults, vec![1, 0, 0], "faults per faulted pass");
        assert_eq!(after_pass_two, Some(6), "pass 2 keeps every first sight");
        assert_eq!(done_keys(rig.base.as_ref()).await, vec![done]);
    }

    /// F5. Pass 1 takes six first sights and holds the request (HEAD absent).
    /// Every object under the commit prefixes of `(1, H)` and `(1, H + 2)` is
    /// then deleted, as a retention sweep finally does: `H` stays a derived
    /// hour (the request's ack hour) and is gathered with an empty listing,
    /// `H + 2` is not gathered at all. Pass 2 does not defer and still holds
    /// the request: exactly 4 first sights, the four records still present.
    /// The judge drops `(1, H)`'s entry (a listing with no rewrite record
    /// determines the bucket's heads) and the complete pass's prune drops
    /// `(1, H + 2)`'s.
    ///
    /// Rules out no pass-level prune (5) and a bucket with no rewrite record
    /// classed as undetermined (6: no judge drop and no complete pass).
    #[tokio::test]
    async fn a_complete_pass_drops_the_first_sights_of_deleted_records() {
        let (rig, _done) = six_buckets().await;
        let base = rig.base.as_ref();
        let now = sealed_after(H + 2);
        let erasure = rig.erasure();
        let mut memo = MaintainMemo::with_default_interval();
        pass(&erasure, &mut memo, now).await;
        assert_eq!(sights(&memo), Some(6));
        let mut kept = shard_records(base, 0).await;
        kept.extend(rewrite_record_keys(base, 1, H + 1).await);
        assert_eq!(kept.len(), 4);
        delete_bucket(base, 1, H).await;
        delete_bucket(base, 1, H + 2).await;

        pass(&erasure, &mut memo, now).await;
        assert_eq!(dones(&rig).await, 0, "pass 2 holds the request");
        assert!(!exists(base, &head_key()).await, "HEAD is absent");
        assert_eq!(sights(&memo), Some(4));
        for key in &kept {
            assert_eq!(sight_of(&memo, key), Some(FirstSight::Absent), "{key}");
        }
    }

    /// F6. As F5, but `(0, H)` holds a retention tombstone and only
    /// `(1, H + 2)` is deleted. Pass 2 does not defer, and it gathers `(0, H)`
    /// without determining its heads (it passes a tombstoned bucket before it
    /// reads HEAD), so it is not a complete pass and drops nothing: exactly 6
    /// first sights. After a fold to v1, pass 3 writes exactly one `.done`,
    /// so a tombstoned bucket defers nothing.
    ///
    /// Rules out a complete pass that leaves out the gathered buckets'
    /// determination: the prune drops `(0, H)`'s and `(1, H + 2)`'s entries
    /// (4).
    #[tokio::test]
    async fn an_undetermined_bucket_makes_a_pass_incomplete() {
        use prost::Message as _;
        let (rig, done) = six_buckets().await;
        let base = rig.base.as_ref();
        let now = sealed_after(H + 2);
        let erasure = rig.erasure();
        let mut memo = MaintainMemo::with_default_interval();
        pass(&erasure, &mut memo, now).await;
        assert_eq!(sights(&memo), Some(6));
        let tombstone = ravel_proto::commit::v1::RetentionTombstone {
            format_version: 1,
            tenant_hash: tenant().0.to_vec(),
            signal: ravel_commit::signal::to_proto(Signal::Metrics).into(),
            shard: 0,
            ingest_hour_bucket: H,
            retired_at_ns: 0,
            retention_window_ns: 0,
            record_count_observed: 0,
        };
        base.put(
            &keys::retention_tombstone_key_for(&tombstone).expect("tombstone key"),
            bytes::Bytes::from(tombstone.encode_to_vec()),
            PutOptions::create_if_absent(),
        )
        .await
        .expect("put the retention tombstone");
        delete_bucket(base, 1, H + 2).await;

        pass(&erasure, &mut memo, now).await;
        assert_eq!(dones(&rig).await, 0, "pass 2 holds the request");
        assert_eq!(sights(&memo), Some(6));
        for key in rewrite_record_keys(base, 0, H).await {
            assert_eq!(sight_of(&memo, &key), Some(FirstSight::Absent), "{key}");
        }

        new_head(&rig, now, 1).await;
        pass(&erasure, &mut memo, now).await;
        assert_eq!(done_keys(base).await, vec![done]);
    }

    // --- G: the catalog-wait series (ADR-4747 decision point 6) -------------------

    /// One production erasure pass of `tenant` at `now_ns` over [`SHARDS`]
    /// shards, recording into `safety`. The caller brackets the cycle.
    async fn pass_of(
        store: &dyn ObjectStoreBackend,
        memo: &mut MaintainMemo,
        now_ns: i64,
        tenant: &TenantHash,
        safety: &MaintenanceSafetyMetrics,
    ) -> crate::maintain::ErasurePassOutcome {
        crate::maintain::run_erasure_pass(
            store,
            &FixedClock::new(now_ns),
            &compactor(),
            &NoLeases,
            tenant,
            Signal::Metrics,
            SHARDS,
            memo,
            safety,
        )
        .await
    }

    /// One maintenance cycle holding one pass of the tenant: `safety`'s
    /// cycle opened, the pass, and the cycle published.
    async fn counted(
        store: &dyn ObjectStoreBackend,
        memo: &mut MaintainMemo,
        now_ns: i64,
        safety: &MaintenanceSafetyMetrics,
    ) -> crate::maintain::ErasurePassOutcome {
        safety.begin_scan_cycle();
        let outcome = pass_of(store, memo, now_ns, &tenant(), safety).await;
        safety.publish_scan_cycle();
        outcome
    }

    /// The published metrics gauges: (blocked by HEAD, waiting for a newer
    /// HEAD, first sights).
    fn waits(safety: &MaintenanceSafetyMetrics) -> (u64, u64, u64) {
        (
            safety.erasure_requests_blocked_by_head(Signal::Metrics),
            safety.erasure_requests_waiting_for_newer_head(Signal::Metrics),
            safety.erasure_first_sights(Signal::Metrics),
        )
    }

    /// The erasure side's PUTs and DELETEs, and its LISTs under `maint/unn/`,
    /// inside `span`.
    fn erasure_writes_and_unn_lists(rig: &Rig, span: &Range<usize>) -> Vec<String> {
        rig.log()[span.clone()]
            .iter()
            .filter(|e| e.actor == Actor::Erasure)
            .filter(|e| {
                e.op == "put"
                    || e.op == "delete"
                    || (e.op.starts_with("list") && e.key.contains("/maint/unn/"))
            })
            .map(|e| format!("{} {}", e.op, e.key))
            .collect()
    }

    /// One request per entry of `requests`, each over the hour of its
    /// `(shard, hour)`, and one L0 input in each distinct bucket named there,
    /// holding the subject beside a bystander, so each rewrite keeps a part.
    /// With `fold_first` a fold publishes HEAD before any rewrite, so
    /// the first pass's rewrites leave HEAD naming the inputs they supersede.
    /// Without it a pass of a process that then restarts rewrites every
    /// bucket and a fold then covers the hours, so HEAD names nothing the
    /// rewrites superseded. Returns the `.done` keys.
    async fn catalog_wait_fixture(
        rig: &Rig,
        now_ns: i64,
        requests: &[(u32, u32)],
        fold_first: bool,
    ) -> Vec<String> {
        let base = rig.base.as_ref();
        let mut done = Vec::new();
        let mut seeded = BTreeSet::new();
        for (n, &(shard, hour)) in requests.iter().enumerate() {
            if seeded.insert((shard, hour)) {
                seed(base, shard, n as u64 + 1, hour, true).await;
            }
            done.push(submit(base, Uuid::from_u128(REQUEST + n as u128), hour, hour).await);
        }
        let buckets = seeded;
        if fold_first {
            new_head(rig, now_ns, 1).await;
        } else {
            pass(
                &rig.erasure(),
                &mut MaintainMemo::with_default_interval(),
                now_ns,
            )
            .await;
            new_head(rig, now_ns, 1).await;
        }
        for (shard, hour) in buckets {
            assert_eq!(
                rewrite_record_keys(base, shard, hour).await.len(),
                usize::from(!fold_first),
                "({shard}, {hour}) rewritten before the measured passes"
            );
        }
        done
    }

    /// The four catalog-wait samples of each maintained signal, as `/metrics`
    /// renders them for `safety`.
    fn rendered_catalog_waits(safety: &MaintenanceSafetyMetrics) -> Vec<String> {
        let snapshot = crate::metrics::MaintenanceSafetySnapshot::from_metrics(safety, 0);
        let body = crate::metrics::render(
            crate::config::Mode::Maintain,
            &crate::metrics::StoreFamilySnapshot::default(),
            &[],
            &crate::metrics::CatalogCountersSnapshot::default(),
            None,
            Some(&snapshot),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            &crate::metrics::AdmissionCountersSnapshot::default(),
            &[],
            0,
            crate::metrics::IngestBufferBudgetSnapshot::default(),
            crate::metrics::PendingStrictAckSnapshot::default(),
            None,
            None,
            &[],
            None,
            crate::mem_stats::AllocatorStats::Other { name: "test" },
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            crate::metrics::MemoryBudgetSnapshot::default(),
            false,
        );
        body.lines()
            .filter(|l| {
                [
                    "ravel_maintain_erasure_requests_blocked_by_head{",
                    "ravel_maintain_erasure_requests_waiting_for_newer_head{",
                    "ravel_maintain_erasure_requests_without_refold_route_total{",
                    "ravel_maintain_erasure_first_sights{",
                ]
                .iter()
                .any(|name| l.starts_with(name))
            })
            .map(str::to_string)
            .collect()
    }

    /// ADR-4747 test row 8. HEAD covers the hour and names nothing the
    /// rewrite superseded, and the first sight is taken at that HEAD (a
    /// restart after the rewrite and the fold). Three passes write 0 `.done`
    /// and the waiting gauge reads exactly 1 after each, blocked 0; pass 1
    /// issues at most two HEAD GETs, passes 2 and 3 exactly one each, and no
    /// pass writes or lists `maint/unn/`. One fold that moves HEAD and one
    /// pass: exactly one `.done`, waiting 0. Through the maintain tick, the
    /// same shape counts the request on the no-route counter once a tick
    /// with no refold queue (1, 2, 3) and never with one, and `/metrics`
    /// renders exactly the cycle's figures.
    ///
    /// Rules out a wait that counts nothing (waiting 0), an escape that
    /// completes after unchanged passes (a `.done` by pass 3), and a counter
    /// that ignores the route (3 with a queue).
    #[tokio::test]
    async fn a_request_waiting_for_a_newer_head_is_counted() {
        let now = sealed_after(H);

        // The pass half.
        let rig = Rig::new();
        let done = catalog_wait_fixture(&rig, now, &[(0, H)], false).await;
        let erasure = rig.erasure();
        let safety = MaintenanceSafetyMetrics::default();
        let mut memo = MaintainMemo::with_default_interval();
        let mut figures = Vec::new();
        let mut head_gets = Vec::new();
        for _ in 0..3 {
            let span = rig.mark();
            counted(&erasure, &mut memo, now, &safety).await;
            let span = span..rig.mark();
            figures.push((dones(&rig).await, waits(&safety)));
            head_gets.push(rig.head_gets(&span));
            assert_eq!(
                erasure_writes_and_unn_lists(&rig, &span),
                Vec::<String>::new()
            );
        }
        assert_eq!(
            figures,
            vec![(0, (0, 1, 1)), (0, (0, 1, 1)), (0, (0, 1, 1))],
            ".done objects and (blocked, waiting, first sights) after passes 1 to 3"
        );
        assert!(head_gets[0] <= 2, "pass 1 HEAD GETs: {head_gets:?}");
        assert_eq!(head_gets[1..], [1, 1], "HEAD GETs of passes 2 and 3");
        new_head(&rig, now + NS_PER_HOUR, 2).await;
        counted(&erasure, &mut memo, now, &safety).await;
        assert_eq!(done_keys(rig.base.as_ref()).await, done);
        assert_eq!(waits(&safety).1, 0, "nothing waits after the .done");

        // The tick half: the no-route counter by route.
        let mut by_route = Vec::new();
        for queue in [None, Some(crate::fold::RefoldQueue::default())] {
            let rig = Rig::new();
            catalog_wait_fixture(&rig, now, &[(0, H)], false).await;
            let mut harness = TickHarness::new();
            let mut counts = Vec::new();
            for _ in 0..3 {
                harness.safety.begin_scan_cycle();
                match &queue {
                    None => {
                        harness
                            .tick(rig.base.as_ref(), &tenant(), now, SHARDS)
                            .await
                    }
                    Some(queue) => {
                        harness
                            .tick_with_refold(rig.base.as_ref(), &tenant(), now, SHARDS, queue)
                            .await
                    }
                }
                harness.safety.publish_scan_cycle();
                counts.push((
                    harness
                        .safety
                        .erasure_requests_without_refold_route(Signal::Metrics),
                    waits(&harness.safety),
                    dones(&rig).await,
                ));
            }
            if queue.is_none() {
                let mut expected = Vec::new();
                for (name, metrics) in [
                    ("ravel_maintain_erasure_requests_blocked_by_head", 0),
                    ("ravel_maintain_erasure_requests_waiting_for_newer_head", 1),
                    (
                        "ravel_maintain_erasure_requests_without_refold_route_total",
                        3,
                    ),
                    ("ravel_maintain_erasure_first_sights", 1),
                ] {
                    for (signal, value) in [("metrics", metrics), ("logs", 0), ("spans", 0)] {
                        expected.push(format!(
                            "{name}{{mode=\"maintain\",signal=\"{signal}\"}} {value}"
                        ));
                    }
                }
                assert_eq!(rendered_catalog_waits(&harness.safety), expected);
            }
            by_route.push(counts);
        }
        assert_eq!(
            by_route,
            vec![
                vec![(1, (0, 1, 1), 0), (2, (0, 1, 1), 0), (3, (0, 1, 1), 0)],
                vec![(0, (0, 1, 1), 0), (0, (0, 1, 1), 0), (0, (0, 1, 1), 0)],
            ],
            "(no-route counter, (blocked, waiting, first sights), .done objects) after \
             ticks 1 to 3, with no refold queue and with one"
        );
    }

    /// HEAD folded before the rewrite names the input it supersedes: blocked
    /// 1, waiting 0, and the no-route counter rises by 1 a tick with no
    /// refold queue and stays 0 with one. Two requests over the same hour:
    /// blocked 2, and the counter rises by 2 a tick.
    ///
    /// Rules out a blocked gauge that counts nothing, a counter that ignores
    /// the route, and a counter or gauge of pairs (1 for two requests).
    #[tokio::test]
    async fn a_request_blocked_by_head_is_counted() {
        let now = sealed_after(H);
        let mut figures = Vec::new();
        for requests in [vec![(0, H)], vec![(0, H), (0, H)]] {
            for queue in [None, Some(crate::fold::RefoldQueue::default())] {
                let rig = Rig::new();
                catalog_wait_fixture(&rig, now, &requests, true).await;
                let mut harness = TickHarness::new();
                for _ in 0..2 {
                    harness.safety.begin_scan_cycle();
                    match &queue {
                        None => {
                            harness
                                .tick(rig.base.as_ref(), &tenant(), now, SHARDS)
                                .await
                        }
                        Some(queue) => {
                            harness
                                .tick_with_refold(rig.base.as_ref(), &tenant(), now, SHARDS, queue)
                                .await
                        }
                    }
                    harness.safety.publish_scan_cycle();
                    let (blocked, waiting, _) = waits(&harness.safety);
                    figures.push((
                        requests.len(),
                        queue.is_some(),
                        blocked,
                        waiting,
                        harness
                            .safety
                            .erasure_requests_without_refold_route(Signal::Metrics),
                        dones(&rig).await,
                    ));
                }
            }
        }
        assert_eq!(
            figures,
            vec![
                (1, false, 1, 0, 1, 0),
                (1, false, 1, 0, 2, 0),
                (1, true, 1, 0, 0, 0),
                (1, true, 1, 0, 0, 0),
                (2, false, 2, 0, 2, 0),
                (2, false, 2, 0, 4, 0),
                (2, true, 2, 0, 0, 0),
                (2, true, 2, 0, 0, 0),
            ],
            "(requests, queue, blocked, waiting, no-route counter, .done objects) after \
             each of two ticks"
        );
    }

    /// One request over hours H and H + 1. A pass rewrites `(0, H)` before
    /// `(1, H + 1)` exists; a fold after `(1, H + 1)` is seeded covers the
    /// first rewrite's output and names the second bucket's input. The
    /// request is then held for a newer HEAD in `(0, H)` and blocked by HEAD
    /// in `(1, H + 1)`. Two passes: blocked is exactly the request, waiting
    /// is empty, the gauges read (1, 0) and no `.done` is written. Two
    /// ticks with no refold queue: the no-route counter reads 1 then 2.
    ///
    /// Rules out a waiting set that keeps a request some bucket blocked by
    /// HEAD (waiting 1, and the counter 2 then 4).
    #[tokio::test]
    async fn a_request_held_in_one_bucket_and_blocked_by_head_in_another_is_counted_once() {
        let now = sealed_after(H + 1);
        let id = Uuid::from_u128(REQUEST).to_string();
        let two_buckets = || async {
            let rig = Rig::new();
            let base = rig.base.as_ref();
            seed(base, 0, 1, H, true).await;
            submit(base, Uuid::from_u128(REQUEST), H, H + 1).await;
            pass(
                &rig.erasure(),
                &mut MaintainMemo::with_default_interval(),
                now,
            )
            .await;
            assert_eq!(
                rewrite_record_keys(base, 0, H).await.len(),
                1,
                "(0, H) rewritten before (1, H + 1) exists"
            );
            seed(base, 1, 2, H + 1, true).await;
            new_head(&rig, now, 1).await;
            assert_eq!(
                rewrite_record_keys(base, 1, H + 1).await,
                Vec::<String>::new(),
                "(1, H + 1) not rewritten before the fold"
            );
            rig
        };

        // The pass half.
        let rig = two_buckets().await;
        let erasure = rig.erasure();
        let safety = MaintenanceSafetyMetrics::default();
        let mut memo = MaintainMemo::with_default_interval();
        for n in 0..2 {
            let outcome = counted(&erasure, &mut memo, now, &safety).await;
            if n == 0 {
                assert_eq!(
                    rewrite_record_keys(rig.base.as_ref(), 1, H + 1).await.len(),
                    1,
                    "the first pass rewrites (1, H + 1)"
                );
            }
            assert_eq!(
                outcome.blocked_by_head,
                BTreeSet::from([id.clone()]),
                "blocked by HEAD after pass {}",
                n + 1
            );
            assert_eq!(
                outcome.waiting_for_newer_head,
                BTreeSet::new(),
                "waiting for a newer HEAD after pass {}",
                n + 1
            );
            let (blocked, waiting, _) = waits(&safety);
            assert_eq!(
                (blocked, waiting),
                (1, 0),
                "(blocked, waiting) after pass {}",
                n + 1
            );
            assert_eq!(dones(&rig).await, 0, ".done objects after pass {}", n + 1);
        }

        // The tick half, with no refold queue.
        let rig = two_buckets().await;
        let mut harness = TickHarness::new();
        let mut figures = Vec::new();
        for _ in 0..2 {
            harness.safety.begin_scan_cycle();
            harness
                .tick(rig.base.as_ref(), &tenant(), now, SHARDS)
                .await;
            harness.safety.publish_scan_cycle();
            let (blocked, waiting, _) = waits(&harness.safety);
            figures.push((
                harness
                    .safety
                    .erasure_requests_without_refold_route(Signal::Metrics),
                (blocked, waiting),
                dones(&rig).await,
            ));
        }
        assert_eq!(
            figures,
            vec![(1, (1, 0), 0), (2, (1, 0), 0)],
            "(no-route counter, (blocked, waiting), .done objects) after ticks 1 and 2"
        );
    }

    /// Two tenants with one request each held for a newer HEAD (HEAD absent),
    /// both passes in one cycle: waiting 2, first sights 2.
    ///
    /// Rules out a per-pair store where the last tenant's pass wins (1).
    #[tokio::test]
    async fn waiting_requests_of_two_tenants_sum_in_one_cycle() {
        let rig = Rig::new();
        let base = rig.base.as_ref();
        let now = sealed_after(H);
        let tenants = [tenant_id(), TenantId::new("globex")];
        for (n, t) in tenants.iter().enumerate() {
            seed_for(base, t, 0, 1, H, true).await;
            submit_for(base, &t.hash(), Uuid::from_u128(REQUEST + n as u128), H, H).await;
        }
        let erasure = rig.erasure();
        let safety = MaintenanceSafetyMetrics::default();
        let mut memo = MaintainMemo::with_default_interval();
        safety.begin_scan_cycle();
        let mut per_pass = Vec::new();
        for t in &tenants {
            let outcome = pass_of(&erasure, &mut memo, now, &t.hash(), &safety).await;
            per_pass.push(outcome.waiting_for_newer_head.len());
        }
        safety.publish_scan_cycle();
        assert_eq!(per_pass, vec![1, 1]);
        assert_eq!(waits(&safety), (0, 2, 2));
        assert_eq!(dones(&rig).await, 0);
    }

    /// Two requests of one pair, P rewritten on shard 0 and Q on shard 1.
    /// Three cycles, the second failing the scan-hour LIST of shard 1 once.
    /// With HEAD naming nothing the rewrites superseded: waiting 2, 1, 2; with
    /// HEAD folded before the rewrites: blocked 2, 1, 2. Each faulted pass
    /// returns exactly one request id across its two sets, and no cycle
    /// writes a `.done`.
    ///
    /// Rules out a gauge zeroed on a deferred pass, a blocked gauge recorded
    /// only where the HEAD-blocked INFO line is logged (0 in the middle), and
    /// a value kept from the last complete pass (2 in the middle).
    #[tokio::test]
    async fn a_deferred_pass_counts_the_requests_it_judged() {
        let now = sealed_after(H + 1);
        let mut figures = Vec::new();
        for fold_first in [false, true] {
            let rig = Rig::new();
            catalog_wait_fixture(&rig, now, &[(0, H), (1, H + 1)], fold_first).await;
            let erasure = rig.erasure();
            let safety = MaintenanceSafetyMetrics::default();
            let mut memo = MaintainMemo::with_default_interval();
            for cycle in 0..3 {
                let (outcome, faults) = if cycle == 1 {
                    let fault = failing_shard_one_listing(&rig);
                    let outcome =
                        counted(&rig.erasure_over(fault.clone()), &mut memo, now, &safety).await;
                    (outcome, Some(list_faults(&fault)))
                } else {
                    (counted(&erasure, &mut memo, now, &safety).await, None)
                };
                let (blocked, waiting, _) = waits(&safety);
                figures.push((
                    fold_first,
                    blocked,
                    waiting,
                    outcome.blocked_by_head.len() + outcome.waiting_for_newer_head.len(),
                    faults,
                    dones(&rig).await,
                ));
            }
        }
        assert_eq!(
            figures,
            vec![
                (false, 0, 2, 2, None, 0),
                (false, 0, 1, 1, Some(1), 0),
                (false, 0, 2, 2, None, 0),
                (true, 2, 0, 2, None, 0),
                (true, 1, 0, 1, Some(1), 0),
                (true, 2, 0, 2, None, 0),
            ],
            "(fold first, blocked, waiting, ids the pass returned, shard 1 listing \
             faults, .done objects) after cycles 1 to 3"
        );
    }

    /// The first-sight gauge follows the state, on [`six_buckets`]: 6 after
    /// pass 1; 6 after pass 2, which defers on a failed shard 1 listing; 4
    /// after a complete pass once `(1, H)` and `(1, H + 2)` are deleted; 4
    /// after pass 4, whose pending-request listing fails once; after a fold
    /// the next pass writes the `.done`, and the pass after it, with nothing
    /// pending, reads 0. Each figure equals the memo's state. The request
    /// gauges read blocked 0, waiting 1 after pass 3 (no HEAD yet), and
    /// blocked 0, waiting 0 after pass 4.
    ///
    /// Rules out counting only what a pass gathered (3 after pass 2), a
    /// gauge not cleared per cycle (12 after pass 2), a gauge recorded
    /// only while requests are listed pending (0 after pass 4), and a
    /// request gauge that keeps its last figure through a pass that lists
    /// nothing (waiting 1 after pass 4).
    #[tokio::test]
    async fn erasure_first_sights_gauge_follows_the_state() {
        let (rig, done) = six_buckets().await;
        let base = rig.base.as_ref();
        let now = sealed_after(H + 2);
        let erasure = rig.erasure();
        let safety = MaintenanceSafetyMetrics::default();
        let mut memo = MaintainMemo::with_default_interval();
        let mut figures = Vec::new();
        let gauge =
            |safety: &MaintenanceSafetyMetrics| safety.erasure_first_sights(Signal::Metrics);

        let outcome = counted(&erasure, &mut memo, now, &safety).await;
        figures.push((gauge(&safety), sights(&memo), outcome.first_sights));
        let fault = failing_shard_one_listing(&rig);
        let outcome = counted(&rig.erasure_over(fault.clone()), &mut memo, now, &safety).await;
        figures.push((gauge(&safety), sights(&memo), outcome.first_sights));
        assert_eq!(
            list_faults(&fault),
            1,
            "the shard 1 listing fault fired once"
        );
        delete_bucket(base, 1, H).await;
        delete_bucket(base, 1, H + 2).await;
        let outcome = counted(&erasure, &mut memo, now, &safety).await;
        figures.push((gauge(&safety), sights(&memo), outcome.first_sights));
        assert_eq!(dones(&rig).await, 0, "the request is still held");
        let (blocked, waiting, _) = waits(&safety);
        assert_eq!(
            (blocked, waiting),
            (0, 1),
            "(blocked, waiting) after pass 3"
        );
        let pending_fault = failing_pending_listing(&rig);
        let outcome = counted(
            &rig.erasure_over(pending_fault.clone()),
            &mut memo,
            now,
            &safety,
        )
        .await;
        figures.push((gauge(&safety), sights(&memo), outcome.first_sights));
        assert_eq!(
            list_faults(&pending_fault),
            1,
            "the pending listing fault fired once"
        );
        let (blocked, waiting, _) = waits(&safety);
        assert_eq!(
            (blocked, waiting),
            (0, 0),
            "(blocked, waiting) after pass 4"
        );
        new_head(&rig, now, 1).await;
        counted(&erasure, &mut memo, now, &safety).await;
        assert_eq!(done_keys(base).await, vec![done], "the pass after the fold");
        let outcome = counted(&erasure, &mut memo, now, &safety).await;
        figures.push((gauge(&safety), sights(&memo), outcome.first_sights));
        assert_eq!(
            figures,
            vec![
                (6, Some(6), 6),
                (6, Some(6), 6),
                (4, Some(4), 4),
                (4, Some(4), 4),
                (0, Some(0), 0),
            ],
            "(gauge, state, pass outcome) after passes 1, 2, 3, 4 and 6"
        );
    }

    /// A store over the rig's base failing the first LIST under the
    /// tenant's metrics `del/` prefix: the pass's pending-request listing.
    fn failing_pending_listing(
        rig: &Rig,
    ) -> Arc<ravel_object_store::fault::FaultStore<Arc<dyn ObjectStoreBackend>>> {
        use ravel_object_store::fault::{
            FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
        };
        Arc::new(FaultStore::new(
            rig.base.clone(),
            FaultPlan::empty().with_rule(
                Rule::new(
                    Op::List,
                    ScriptedFault::Transient("pending listing unavailable".into()),
                )
                .with_key_contains(keys::del_prefix(&tenant(), Signal::Metrics))
                .with_occurrence(Occurrence::Nth(1)),
            ),
        ))
    }
}
