//! Issue #4819: the PromQL diagnostic record a query leaves is kept by the
//! server `ravel_server::start` builds and served by
//! `GET /api/v1/query_diagnostics/{query_id}` on the same listener.
//!
//! The first leg holds the query's first segment GET open, so the request
//! can end only on its own 5 s deadline, and reads the record of that
//! timed-out query back by the id the client sent, before the held GET is
//! released, and checks the one diagnostic log line that query left: its ten
//! fields, and a `record` field equal to the record the route serves. Still
//! before the release it scrapes `GET /metrics` on the same listener:
//! `ravel_query_stage_seconds` holds that query's eight stage figures under
//! `outcome="timeout"`, and a stage it did not reach as one observation of 0.
//! The second leg starts a server whose `QueryBudgets` set a one-slot
//! ring and a zero slow threshold, and shows both values reached the sink
//! `start` installed: the first of two records is evicted, and each ok query
//! logs one line.
//!
//! Determinism: the held GET never completes, so nothing but the deadline
//! can end the first request. A host that stalls for the whole 5 s budget
//! before the first segment GET fails the "ended first" assertion, never
//! passes it. No wall-clock band is asserted.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::HashMap;
use std::io;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{keys, publish, record};
use ravel_object_store::fault::{FaultPlan, FaultStore, Occurrence, Op};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, PutOptions};
use ravel_segment::{IngestBounds, SegmentIdentity, SegmentWriter, SeriesInput};
use ravel_server::config::QueryDiagnosticsConfig;
use ravel_server::{FoldTaskConfig, Mode, QueryBudgets, Running, ServerConfig};
use ravel_types::{Label, LabelSet, Sample, SeriesId, Signal, TenantId};
use serde_json::Value;
use tracing_subscriber::fmt::MakeWriter;

const ACME_TOKEN: &str = "acme-token";
const BETA_TOKEN: &str = "beta-token";
const METRIC: &str = "m";
/// `1 + 1`, percent-encoded: a bare `+` decodes to a space.
const ONE_PLUS_ONE: &str = "1%20%2B%201";
const TIMED_OUT_ID: &str = "4819e1e1000000000000000000000001";
const NEVER_USED_ID: &str = "4819e1e10000000000000000000000ff";
const ID_A: &str = "4819e1e1000000000000000000000a0a";
const ID_B: &str = "4819e1e1000000000000000000000b0b";

const STAGE_FAMILY: &str = "ravel_query_stage_seconds";
const STAGES: [&str; 8] = [
    "admission",
    "resolve",
    "fetch",
    "fold",
    "evaluate",
    "audit",
    "encode",
    "other",
];
/// Each finite bucket's `le` text and its bound in milliseconds.
const STAGE_BUCKETS: [(&str, u64); 12] = [
    ("0.005", 5),
    ("0.025", 25),
    ("0.1", 100),
    ("0.25", 250),
    ("0.5", 500),
    ("1", 1000),
    ("2.5", 2500),
    ("5", 5000),
    ("10", 10000),
    ("30", 30000),
    ("60", 60000),
    ("120", 120000),
];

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

/// One real RSEG segment of `m` plus its commit record for `tenant`, as
/// `tests/distributed_query_e2e.rs` publishes it.
async fn publish_segment(store: &dyn ObjectStoreBackend, tenant: &TenantId, base_ns: i64) {
    let tenant_hash = tenant.hash();
    let label_set = LabelSet::new(vec![Label {
        name: "__name__".to_string(),
        value: METRIC.to_string(),
    }])
    .expect("valid labels");
    let series = vec![SeriesInput {
        series_id: SeriesId::compute(tenant, METRIC, &label_set).expect("series id"),
        labels: label_set,
        samples: vec![
            Sample {
                ts_ns: base_ns,
                value: 1.0,
            },
            Sample {
                ts_ns: base_ns + 3 * NS_PER_MIN,
                value: 2.5,
            },
        ],
    }];
    let writer_id = uuid::Uuid::from_u128(4_819);
    let identity = SegmentIdentity {
        tenant_hash: tenant_hash.0,
        shard: 0,
        writer_id: writer_id.to_string(),
        writer_epoch: 1,
        writer_seq: 1,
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
        created_unix_ns: base_ns + 4 * NS_PER_MIN,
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

async fn start_test_server(
    store: Arc<dyn ObjectStoreBackend>,
    query_budgets: QueryBudgets,
) -> Running {
    let mut tokens = HashMap::new();
    tokens.insert(ACME_TOKEN.to_string(), TenantId::new("acme"));
    tokens.insert(BETA_TOKEN.to_string(), TenantId::new("beta"));
    let tenant_resolver = ravel_server::tenant::build_resolver(tokens, false);
    let config = ServerConfig {
        emit_declared_stat_aggregates: true,
        strict_flush_policy: ravel_server::config::StrictFlushPolicy::Aged,
        default_ingest_mode: ravel_server::config::DefaultIngestMode::Buffered,
        audit_pipeline: Default::default(),
        audit_text: Default::default(),
        query_budgets,
        max_inflight_flushes: 1,
        max_inflight_flushes_per_tenant: None,
        flush_object_backstop_multiple: 4,
        max_queued_flushes: 8,
        adaptive_flush_delay: false,
        max_flush_delay: Duration::from_secs(2),
        max_flush_delay_idle: Duration::from_secs(40),
        min_flush_bytes: 256 * 1024,
        idle_flush_byte_floor: 0,
        mode: Mode::All,
        listen_http: "127.0.0.1:0".parse().expect("valid loopback addr"),
        listen_grpc: "127.0.0.1:0".parse().expect("valid loopback addr"),
        shard_count: 1,
        tenant_resolver,
        mtls_listener: None,
        fold_tenants: Vec::new(),
        fold: FoldTaskConfig {
            enabled: false,
            ..FoldTaskConfig::default()
        },
        maintain: ravel_server::MaintenanceTaskConfig::default(),
        alerting: ravel_server::AlertEvalConfig::default(),
        oidc_refresh: None,
        otap: false,
        otap_max_decoded_batch_bytes: ravel_server::config::DEFAULT_OTAP_MAX_DECODED_BATCH_BYTES,
        metrics_tenant_labels: false,
        limits: ravel_server::LimitsConfig::default(),
        max_ingest_lag: ravel_server::DEFAULT_MAX_INGEST_LAG,
        deployment_key: None,
        gc: ravel_maintain::GcConfigValues::maintain_defaults(),
        query_deadline: ravel_query::EngineConfig::default().deadline,
        store_probe_interval: ravel_server::store_probe::DEFAULT_STORE_PROBE_INTERVAL,
        admission_reconcile_interval: ravel_ingest::DEFAULT_ADMISSION_RECONCILE_INTERVAL,
        query_concurrency_limit: ravel_query::QueryConcurrencyLimit::Unlimited,
        max_s3_requests: ravel_query::EngineConfig::default().max_s3_requests,
        scrub_period: Duration::from_secs(7 * 86_400),
        indexed_fields: Default::default(),
        typed_attr_columns: Default::default(),
        parquet_profiles: None,
        disable_cache: true,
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
        remote_clusters: Vec::new(),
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
    .expect("server starts")
}

/// GET the diagnostics route for `query_id` with `token`: status, content
/// type and body bytes.
async fn fetch_record(
    client: &reqwest::Client,
    base: &str,
    token: &str,
    query_id: &str,
) -> (u16, Option<String>, Vec<u8>) {
    let response = client
        .get(format!("{base}/api/v1/query_diagnostics/{query_id}"))
        .header("authorization", format!("Bearer {token}"))
        .send()
        .await
        .expect("diagnostics request completes");
    let status = response.status().as_u16();
    let content_type = response
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let body = response.bytes().await.expect("diagnostics body").to_vec();
    (status, content_type, body)
}

#[tokio::test]
async fn a_timed_out_query_leaves_a_record_its_tenant_can_fetch() {
    const HANG_CEILING: Duration = Duration::from_secs(30);
    let acme = TenantId::new("acme");
    let base_ns = now_ns() - 10 * NS_PER_MIN;
    let store = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
    publish_segment(store.as_ref(), &acme, base_ns).await;
    let store_dyn: Arc<dyn ObjectStoreBackend> = store.clone();
    // The test runs on tokio's current-thread runtime, so the handler's
    // events reach this thread's default subscriber.
    let buffer = CapturedLog(Arc::new(Mutex::new(Vec::new())));
    let log_guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_writer(buffer.clone())
            .with_max_level(tracing::Level::INFO)
            .without_time()
            .with_ansi(false)
            .finish(),
    );
    let running = start_test_server(store_dyn, QueryBudgets::default()).await;
    // Armed after start: a gate counts from its registration, so the
    // server's startup reads are not held.
    let gate = store.hold(Op::Get, Some(".rseg".to_string()), Occurrence::Nth(1));
    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();

    let time_s = (base_ns + NS_PER_MIN) / NS_PER_SEC;
    let request_client = client.clone();
    let request_base = base.clone();
    let mut request = tokio::spawn(async move {
        let response = request_client
            .get(format!(
                "{request_base}/api/v1/query?query={METRIC}&time={time_s}&timeout=5"
            ))
            .header("authorization", format!("Bearer {ACME_TOKEN}"))
            .header("x-ravel-query-id", TIMED_OUT_ID)
            .send()
            .await
            .expect("query request completes");
        let status = response.status().as_u16();
        let id_header = response
            .headers()
            .get("x-ravel-query-id")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let body: Value = response.json().await.expect("query body is JSON");
        (status, id_header, body)
    });

    let ended_early = tokio::time::timeout(HANG_CEILING, async {
        tokio::select! {
            () = gate.wait_until_held(1) => None,
            finished = &mut request => Some(finished),
        }
    })
    .await
    .expect("the query's first segment GET must reach the store within the hang ceiling");
    assert!(
        ended_early.is_none(),
        "the request ended before its segment GET was held, so nothing held it open: \
         {ended_early:?}"
    );
    assert_eq!(gate.held_count(), 1);

    let (status, id_header, body) = tokio::time::timeout(HANG_CEILING, &mut request)
        .await
        .expect("the 5 s deadline must end the request while its GET is held")
        .expect("request task joins");
    assert_eq!(status, 504, "{body}");
    assert_eq!(body["errorType"], "timeout", "{body}");
    assert_eq!(id_header.as_deref(), Some(TIMED_OUT_ID));

    // Read before the held GET is released.
    let (status, content_type, bytes) =
        fetch_record(&client, &base, ACME_TOKEN, TIMED_OUT_ID).await;
    let text = String::from_utf8_lossy(&bytes).to_string();
    println!("timed-out record: {text}");
    assert_eq!(status, 200, "{text}");
    assert_eq!(content_type.as_deref(), Some("application/json"));
    let found: Value = serde_json::from_slice(&bytes).expect("record body is JSON");
    assert_eq!(found["status"], "success", "{text}");
    let data = &found["data"];
    assert_eq!(data["queryId"], TIMED_OUT_ID, "{text}");
    assert_eq!(data["timings"]["queryId"], TIMED_OUT_ID, "{text}");
    assert_eq!(data["status"], "timeout", "{text}");
    assert_eq!(data["errorType"], "timeout", "{text}");
    assert_eq!(data["inFlightStage"], "fetch", "{text}");
    assert_eq!(data["endpoint"], "query", "{text}");
    assert_eq!(data["tenant"], acme.hash().to_hex().as_str(), "{text}");
    assert_eq!(data["timings"]["route"], "local", "{text}");
    assert_eq!(gate.held_count(), 1, "the GET is still held");

    // The timed-out query logs exactly one line, with the ten fields and
    // the record the route serves.
    let text = String::from_utf8(buffer.0.lock().expect("log buffer").clone()).expect("utf-8");
    let lines: Vec<&str> = text
        .lines()
        .filter(|line| line.contains("promql query diagnostic"))
        .collect();
    println!("timed-out line: {lines:?}");
    assert_eq!(lines.len(), 1, "exactly one line: {lines:?}");
    let line = lines[0];
    let got = fields(line);
    let mut names: Vec<&str> = got.keys().map(String::as_str).collect();
    names.sort_unstable();
    assert_eq!(
        names,
        vec![
            "endpoint",
            "error_type",
            "in_flight_ms",
            "in_flight_stage",
            "query_id",
            "record",
            "status",
            "suppressed",
            "tenant",
            "wall_ms",
        ],
        "{line}"
    );
    assert_eq!(got["query_id"], TIMED_OUT_ID, "{line}");
    assert_eq!(got["tenant"], acme.hash().to_hex(), "{line}");
    assert_eq!(got["endpoint"], "query", "{line}");
    assert_eq!(got["status"], "timeout", "{line}");
    assert_eq!(got["error_type"], "timeout", "{line}");
    assert_eq!(got["in_flight_stage"], "fetch", "{line}");
    assert_eq!(got["suppressed"], "0", "{line}");
    for name in ["in_flight_ms", "wall_ms"] {
        let ms: f64 = got[name]
            .parse()
            .unwrap_or_else(|e| panic!("{name} is not a number ({e}): {line}"));
        assert!(ms.is_finite() && ms > 0.0, "{name}: {line}");
    }
    let (_, logged) = line.split_once(" record=").expect("record field");
    let logged: Value = serde_json::from_str(logged).expect("logged record is JSON");
    assert_eq!(&logged, data, "the logged record is the served record");

    // The sink `start` installed feeds `ravel_query_stage_seconds` on
    // `GET /metrics`: the timed-out query observed each stage once, at the
    // figure its record holds.
    let response = client
        .get(format!("{base}/metrics"))
        .send()
        .await
        .expect("metrics request completes");
    assert_eq!(response.status().as_u16(), 200);
    let metrics = response.text().await.expect("metrics body readable");
    let count = |line: &str| metrics.lines().filter(|l| *l == line).count();
    let labels = |stage: &str, outcome: &str| {
        format!("mode=\"all\",stage=\"{stage}\",outcome=\"{outcome}\"")
    };
    assert_eq!(
        STAGE_BUCKETS.map(|(_, ms)| ms),
        ravel_server::query_diagnostics::QUERY_STAGE_BUCKET_BOUNDS_MS
    );
    for stage in STAGES {
        println!(
            "stage {stage} timeout lines:\n{}",
            metrics
                .lines()
                .filter(|line| line.starts_with(STAGE_FAMILY)
                    && line.contains(&labels(stage, "timeout")))
                .collect::<Vec<_>>()
                .join("\n")
        );
        let ns = (stage_figure_ms(data, stage) * 1_000_000.0).round() as u64;
        let timeout = labels(stage, "timeout");
        let mut expected = vec![
            format!("{STAGE_FAMILY}_count{{{timeout}}} 1"),
            format!("{STAGE_FAMILY}_sum{{{timeout}}} {}", ns as f64 / 1e9),
            format!("{STAGE_FAMILY}_bucket{{{timeout},le=\"+Inf\"}} 1"),
        ];
        for (le, bound_ms) in STAGE_BUCKETS {
            let within = u64::from(ns <= bound_ms * 1_000_000);
            expected.push(format!(
                "{STAGE_FAMILY}_bucket{{{timeout},le=\"{le}\"}} {within}"
            ));
        }
        for outcome in ["ok", "error", "canceled"] {
            expected.push(format!(
                "{STAGE_FAMILY}_count{{{}}} 0",
                labels(stage, outcome)
            ));
        }
        for line in expected {
            assert_eq!(count(&line), 1, "{line}\n{metrics}");
        }
    }
    // A stage the query did not reach observes 0; the stage in flight carries
    // its time.
    for stage in ["fold", "evaluate", "encode"] {
        let ms = stage_figure_ms(data, stage);
        assert_eq!(ms.to_bits(), 0.0f64.to_bits(), "{stage}: {data}");
        let timeout = labels(stage, "timeout");
        for line in [
            format!("{STAGE_FAMILY}_sum{{{timeout}}} 0"),
            format!("{STAGE_FAMILY}_bucket{{{timeout},le=\"0.005\"}} 1"),
        ] {
            assert_eq!(count(&line), 1, "{line}\n{metrics}");
        }
    }
    assert!(stage_figure_ms(data, "fetch") > 0.0, "{data}");

    let theirs = fetch_record(&client, &base, BETA_TOKEN, TIMED_OUT_ID).await;
    let never = fetch_record(&client, &base, BETA_TOKEN, NEVER_USED_ID).await;
    assert_eq!(theirs.0, 404);
    assert_eq!(
        theirs, never,
        "another tenant's id answers as an unknown id"
    );

    let held = gate.held_details();
    assert_eq!(held.len(), 1, "{held:?}");
    assert!(gate.release(held[0].0));
    running.shutdown().await.expect("graceful shutdown");
    drop(log_guard);
}

/// The record's milliseconds for `stage`: `timings.otherMs` for `other`,
/// else `timings.stages.<stage>Ms`.
fn stage_figure_ms(record: &Value, stage: &str) -> f64 {
    let timings = &record["timings"];
    let figure = if stage == "other" {
        &timings["otherMs"]
    } else {
        &timings["stages"][format!("{stage}Ms")]
    };
    figure
        .as_f64()
        .unwrap_or_else(|| panic!("{stage} figure is a number: {record}"))
}

/// `name=value` fields of one log line, by name.
fn fields(line: &str) -> HashMap<String, String> {
    line.split(' ')
        .filter_map(|token| token.split_once('='))
        .filter(|(name, _)| {
            !name.is_empty() && name.bytes().all(|b| b.is_ascii_lowercase() || b == b'_')
        })
        .map(|(name, value)| (name.to_string(), value.to_string()))
        .collect()
}

#[derive(Clone)]
struct CapturedLog(Arc<Mutex<Vec<u8>>>);

impl io::Write for CapturedLog {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.lock().expect("log buffer").extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for CapturedLog {
    type Writer = CapturedLog;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

/// `QueryBudgets` with a one-slot ring and a zero slow threshold, through
/// `start`. The subscriber is this thread's default, and the test runs on
/// tokio's current-thread runtime, so the handler's events reach it.
#[tokio::test]
async fn the_flags_reach_the_ring_through_start() {
    let buffer = CapturedLog(Arc::new(Mutex::new(Vec::new())));
    let subscriber = tracing_subscriber::fmt()
        .with_writer(buffer.clone())
        .with_max_level(tracing::Level::INFO)
        .without_time()
        .with_ansi(false)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let running = start_test_server(
        store,
        QueryBudgets {
            query_diagnostics: QueryDiagnosticsConfig {
                max_bytes: 16_384,
                slow_threshold: Duration::ZERO,
            },
            ..Default::default()
        },
    )
    .await;
    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();
    for query_id in [ID_A, ID_B] {
        let response = client
            .get(format!("{base}/api/v1/query?query={ONE_PLUS_ONE}"))
            .header("authorization", format!("Bearer {ACME_TOKEN}"))
            .header("x-ravel-query-id", query_id)
            .send()
            .await
            .expect("query completes");
        assert_eq!(response.status().as_u16(), 200, "{query_id}");
    }
    assert_eq!(
        fetch_record(&client, &base, ACME_TOKEN, ID_A).await.0,
        404,
        "one slot: B evicted A"
    );
    assert_eq!(fetch_record(&client, &base, ACME_TOKEN, ID_B).await.0, 200);
    running.shutdown().await.expect("graceful shutdown");

    let text = String::from_utf8(buffer.0.lock().expect("log buffer").clone()).expect("utf-8");
    let lines: Vec<&str> = text
        .lines()
        .filter(|line| line.contains("promql query diagnostic"))
        .collect();
    for query_id in [ID_A, ID_B] {
        let mine: Vec<&&str> = lines
            .iter()
            .filter(|line| line.contains(&format!("query_id={query_id} ")))
            .collect();
        assert_eq!(mine.len(), 1, "one line for {query_id}: {lines:?}");
        assert!(mine[0].contains(" status=ok "), "{}", mine[0]);
    }
}
