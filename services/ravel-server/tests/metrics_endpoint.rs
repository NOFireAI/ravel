//! `GET /metrics` is served on the HTTP listener in every mode, including
//! `Mode::Maintain`, the same regression shape as
//! `health_endpoints.rs`'s maintain-mode guard.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use ravel_commit::{keys, record};
use ravel_object_store::fault::{FaultKind, FaultPlan, FaultStore, Op, Rule, ScriptedFault};
use ravel_object_store::instrument::{
    InstrumentedStore, LATENCY_BUCKET_BOUNDS_MICROS, StoreErrorClass, StoreMetricsSnapshot, StoreOp,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError, StoreMetrics, StoreTask, list_all,
};
use ravel_proto::commit::v1::{CompactionPart, CompactionRecord, RetentionTombstone};
use ravel_server::health_listener::{HEARTBEAT_INTERVAL, HealthListener, Heartbeat};
use ravel_server::{FoldTaskConfig, Mode, ServerConfig};
use ravel_types::{Signal, TenantHash, TenantId};

const TOKEN: &str = "testtoken";

/// The maintain-worker record keys `--mode maintain` requires (ADR-3130),
/// under a fixed test key; `None` in every other mode.
fn maintain_record_keys(mode: Mode) -> Option<ravel_maintain::worker_set::MaintainRecordKeys> {
    matches!(mode, Mode::Maintain).then(|| {
        ravel_maintain::worker_set::MaintainRecordKeys::from_file_keys(&[[0x5C; 32]])
            .expect("one maintain key")
    })
}

/// Mirrors `health_endpoints.rs`'s helper: an in-process server backed by
/// `MemoryStore`, parameterized by mode and by whether it spawns a fold task.
async fn start_test_server(
    mode: Mode,
    process_memory_budget_bytes: u64,
    fold_enabled: bool,
) -> ravel_server::Running {
    start_test_server_with(mode, process_memory_budget_bytes, fold_enabled, None).await
}

/// [`start_test_server`], started through `start_with_heartbeat` with the
/// caller's heartbeat when one is given, the way `main` starts a
/// `--listen-health` process.
async fn start_test_server_with(
    mode: Mode,
    process_memory_budget_bytes: u64,
    fold_enabled: bool,
    heartbeat: Option<Heartbeat>,
) -> ravel_server::Running {
    start_test_server_with_store_metrics(
        mode,
        process_memory_budget_bytes,
        fold_enabled,
        heartbeat,
        Arc::new(StoreMetrics::default()),
    )
    .await
}

/// [`start_test_server_with`], serving the caller's `store_metrics` at
/// `/metrics` so a test can move its counters and read them back scraped.
async fn start_test_server_with_store_metrics(
    mode: Mode,
    process_memory_budget_bytes: u64,
    fold_enabled: bool,
    heartbeat: Option<Heartbeat>,
    store_metrics: Arc<StoreMetrics>,
) -> ravel_server::Running {
    let store = Arc::new(MemoryStore::new());
    let config = test_server_config(mode, process_memory_budget_bytes, fold_enabled);
    match heartbeat {
        Some(heartbeat) => ravel_server::start_with_heartbeat(
            config,
            store.clone(),
            store.clone(),
            store_metrics,
            None,
            heartbeat,
        )
        .await
        .expect("server starts"),
        None => ravel_server::start(config, store.clone(), store.clone(), store_metrics, None)
            .await
            .expect("server starts"),
    }
}

/// The configuration [`start_test_server_with_store_metrics`] starts: one
/// shard, `TOKEN` resolving to tenant `acme`.
fn test_server_config(
    mode: Mode,
    process_memory_budget_bytes: u64,
    fold_enabled: bool,
) -> ServerConfig {
    let mut tokens = HashMap::new();
    tokens.insert(TOKEN.to_string(), TenantId::new("acme"));
    let tenant_resolver = ravel_server::tenant::build_resolver(tokens, false);
    ServerConfig {
        emit_declared_stat_aggregates: true,
        audit_pipeline: Default::default(),
        audit_text: Default::default(),
        query_budgets: Default::default(),
        max_inflight_flushes: 1,
        max_inflight_flushes_per_tenant: None,
        flush_object_backstop_multiple: 4,
        max_queued_flushes: 8,
        adaptive_flush_delay: false,
        max_flush_delay: std::time::Duration::from_secs(2),
        max_flush_delay_idle: std::time::Duration::from_secs(40),
        min_flush_bytes: 256 * 1024,
        idle_flush_byte_floor: 0,
        mode,
        listen_http: "127.0.0.1:0".parse().expect("valid loopback addr"),
        listen_grpc: "127.0.0.1:0".parse().expect("valid loopback addr"),
        shard_count: 1,
        tenant_resolver,
        mtls_listener: None,
        fold_tenants: Vec::new(),
        fold: FoldTaskConfig {
            enabled: fold_enabled,
            ..FoldTaskConfig::default()
        },
        maintain: ravel_server::MaintenanceTaskConfig {
            worker_record_keys: maintain_record_keys(mode),
            ..ravel_server::MaintenanceTaskConfig::default()
        },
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
        scrub_period: std::time::Duration::from_secs(7 * 86_400),
        indexed_fields: Default::default(),
        typed_attr_columns: Default::default(),
        parquet_profiles: None,
        disable_cache: false,
        cache_max_bytes: 256 * 1024 * 1024,
        catalog_cache_max_bytes: 256 * 1024 * 1024,
        process_memory_budget_bytes,
        process_memory_budget_is_fallback: false,
        cache_dir: None,
        catalog_resolve_concurrency: None,
        cpu_gate_permits: ravel_server::config::CpuGatePermits {
            read: 3,
            write: 2,
            ..Default::default()
        },
        ingest_hold: Default::default(),
        max_pending_strict_acks: 8_192,
        ingest_buffer_budget_limit: ravel_server::IngestByteBudgetLimit::Unlimited,
        idle_tenant_state_ttl: std::time::Duration::from_secs(3600),
        distrib: None,
        remote_clusters: Vec::new(),
        shutdown_timeout: ravel_server::DEFAULT_SHUTDOWN_TIMEOUT,
        drain_settle_interval: std::time::Duration::ZERO,
        ingest_concurrency_limit: ravel_server::ingest_concurrency::IngestConcurrencyLimit::Bounded(
            1024,
        ),
        strict_flush_policy: ravel_server::config::StrictFlushPolicy::Aged,
        default_ingest_mode: ravel_server::config::DefaultIngestMode::Buffered,
    }
}

/// `/metrics` must be served in every mode, maintain included, alongside
/// `/healthz` and `/readyz`.
#[tokio::test]
async fn metrics_served_in_every_mode() {
    for mode in [Mode::All, Mode::Gateway, Mode::Query, Mode::Maintain] {
        let running = start_test_server(mode, u64::MAX, false).await;
        let base = format!("http://{}", running.http_addr);
        let client = reqwest::Client::new();

        let response = client
            .get(format!("{base}/metrics"))
            .send()
            .await
            .expect("metrics request completes");
        assert_eq!(
            response.status(),
            200,
            "metrics must be 200 in mode {mode:?}"
        );

        let content_type = response
            .headers()
            .get("content-type")
            .expect("content-type header present")
            .to_str()
            .expect("content-type is ASCII");
        assert!(
            content_type.starts_with("text/plain"),
            "metrics content-type should be text/plain, got {content_type}"
        );

        let body = response.text().await.expect("metrics body is text");
        assert!(
            body.contains("ravel_store_calls_total"),
            "metrics body missing store family in mode {mode:?}:\n{body}"
        );
        assert!(
            body.contains("ravel_catalog_interlock_violations_total"),
            "metrics body missing catalog family in mode {mode:?}:\n{body}"
        );
        for name in [
            "ravel_catalog_column_stats_decode_refusals_total",
            "ravel_catalog_column_stats_decode_panics_total",
        ] {
            assert!(
                body.contains(&format!("{name}{{mode=")),
                "metrics body missing {name} in mode {mode:?}:\n{body}"
            );
        }

        running.shutdown().await.expect("graceful shutdown");
    }
}

/// `Mode::All` and `Mode::Gateway` build ingest routers; `Mode::Query` and
/// `Mode::Maintain` do not. The ingest metric families must appear exactly
/// where the routers exist, not be zero-padded in modes that build none.
#[tokio::test]
async fn metrics_ingest_family_present_only_in_ingest_modes() {
    for (mode, expect_ingest) in [
        (Mode::All, true),
        (Mode::Gateway, true),
        (Mode::Query, false),
        (Mode::Maintain, false),
    ] {
        let running = start_test_server(mode, u64::MAX, false).await;
        let base = format!("http://{}", running.http_addr);
        let client = reqwest::Client::new();

        let body = client
            .get(format!("{base}/metrics"))
            .send()
            .await
            .expect("metrics request completes")
            .text()
            .await
            .expect("metrics body is text");

        assert_eq!(
            body.contains("ravel_ingest_flushes_by_size_total"),
            expect_ingest,
            "mode {mode:?} ingest family presence should be {expect_ingest}:\n{body}"
        );

        running.shutdown().await.expect("graceful shutdown");
    }
}

/// `ravel_query_stage_seconds` (issue #4819) renders only in `Mode::All` and
/// `Mode::Query`, the modes that install the PromQL diagnostic sink; there it
/// renders once, every (stage, outcome) pair with 15 samples each.
#[tokio::test]
async fn the_query_stage_family_renders_only_in_query_modes() {
    for (mode, label, expected) in [
        (Mode::All, "all", true),
        (Mode::Query, "query", true),
        (Mode::Gateway, "gateway", false),
        (Mode::Maintain, "maintain", false),
    ] {
        let running = start_test_server(mode, u64::MAX, false).await;
        let base = format!("http://{}", running.http_addr);
        let client = reqwest::Client::new();

        let body = client
            .get(format!("{base}/metrics"))
            .send()
            .await
            .expect("metrics request completes")
            .text()
            .await
            .expect("metrics body is text");

        let headers = usize::from(expected);
        let samples = if expected { 8 * 4 * 15 } else { 0 };
        let type_lines = body
            .lines()
            .filter(|line| *line == "# TYPE ravel_query_stage_seconds histogram")
            .count();
        assert_eq!(
            type_lines, headers,
            "mode {label}: TYPE lines of ravel_query_stage_seconds"
        );
        let help_lines = body
            .lines()
            .filter(|line| line.starts_with("# HELP ravel_query_stage_seconds "))
            .count();
        assert_eq!(
            help_lines, headers,
            "mode {label}: HELP lines of ravel_query_stage_seconds"
        );
        let sample_lines = body
            .lines()
            .filter(|line| line.starts_with("ravel_query_stage_seconds"))
            .count();
        assert_eq!(
            sample_lines, samples,
            "mode {label}: sample lines of ravel_query_stage_seconds"
        );
        let stage_lines: Vec<&str> = body
            .lines()
            .filter(|line| line.contains("{stage=\"") || line.contains(",stage=\""))
            .collect();
        assert_eq!(
            stage_lines.len(),
            samples,
            "mode {label}: lines carrying the stage label key"
        );
        let mode_label = format!("mode=\"{label}\"");
        for line in &stage_lines {
            assert!(
                line.contains(&mode_label),
                "mode {label}: a stage line lacks {mode_label}: {line}"
            );
        }

        running.shutdown().await.expect("graceful shutdown");
    }
}

/// The queued-flush cap (issue #1740) is only operable if the two figures it
/// moves are readable on the surface an operator actually scrapes.
/// `--max-queued-flushes`' help tells an operator to watch
/// `ravel_ingest_flush_trigger_deferred_total` for refusals and
/// `ravel_ingest_queued_flushes` for the queue depth those refusals bound, so
/// both families must render on `/metrics`, with a sample per ingest signal,
/// wherever an ingest router exists.
///
/// Counted, not merely tested for presence: a family emitted twice is a
/// duplicate series a scrape rejects and reads the same as a single one to
/// `contains`. Asserted zero in the modes that build no router, so a family
/// hardcoded into the exposition regardless of the routers would fail here
/// rather than read as coverage.
#[tokio::test]
async fn metrics_render_queued_flush_families_named_by_the_flag_help() {
    for (mode, mode_label, expect_ingest) in [
        (Mode::All, "all", true),
        (Mode::Gateway, "gateway", true),
        (Mode::Query, "query", false),
        (Mode::Maintain, "maintain", false),
    ] {
        let running = start_test_server(mode, u64::MAX, false).await;
        let base = format!("http://{}", running.http_addr);
        let client = reqwest::Client::new();

        let body = client
            .get(format!("{base}/metrics"))
            .send()
            .await
            .expect("metrics request completes")
            .text()
            .await
            .expect("metrics body is text");

        for (family, metric_type) in [
            ("ravel_ingest_queued_flushes", "gauge"),
            ("ravel_ingest_flush_trigger_deferred_total", "counter"),
            ("ravel_ingest_deferral_cap_refused_total", "counter"),
            ("ravel_ingest_hand_back_failures_total", "counter"),
            ("ravel_ingest_teardown_unscanned_writes_total", "counter"),
            (
                "ravel_ingest_generation_mismatch_in_place_writes_total",
                "counter",
            ),
        ] {
            assert_eq!(
                body.matches(&format!("# TYPE {family} {metric_type}"))
                    .count(),
                usize::from(expect_ingest),
                "mode {mode:?} must declare {family} exactly {} time(s):\n{body}",
                usize::from(expect_ingest)
            );
            for signal in ["metrics", "logs", "spans"] {
                assert_eq!(
                    body.matches(&format!(
                        "{family}{{mode=\"{mode_label}\",signal=\"{signal}\"}} "
                    ))
                    .count(),
                    usize::from(expect_ingest),
                    "mode {mode:?} must render {family} for signal {signal} exactly {} \
                     time(s):\n{body}",
                    usize::from(expect_ingest)
                );
            }
        }

        running.shutdown().await.expect("graceful shutdown");
    }
}

/// ADR-2708 D3: a flush granted its permit past its pinned hour's bound is
/// abandoned and counted, and that count is only an operator signal if it
/// reaches a scrape. One declaration and one zero sample per ingest signal
/// wherever an ingest router exists, none elsewhere.
#[tokio::test]
async fn metrics_render_abandoned_hour_bound_family_per_signal() {
    assert_zero_per_ingest_signal("ravel_ingest_abandoned_hour_bound_total").await;
}

/// Issue #4363: a buffer dropped on a spent untrusted-view hold loses
/// acknowledged rows, so its counter reaches a scrape for every ingest signal
/// wherever an ingest router exists, none elsewhere.
#[tokio::test]
async fn metrics_render_abandoned_stale_provisioning_family_per_signal() {
    assert_zero_per_ingest_signal("ravel_ingest_abandoned_stale_provisioning_total").await;
}

/// ADR-5479 decision 5: before any write, every ingest signal renders all
/// eleven causes and one gauge at zero in the modes that run an ingest router,
/// 33 and 3 samples in all, and query mode renders neither family.
#[tokio::test]
async fn acknowledged_row_families_render_every_cause_from_zero() {
    const LOST: &str = "ravel_ingest_acknowledged_rows_lost_total";
    const UNWRITTEN: &str = "ravel_ingest_acknowledged_rows_unwritten";
    const CAUSES: [&str; 11] = [
        "retry_exhausted",
        "queue_deadline",
        "hour_bound",
        "stale_provisioning",
        "input_rejected",
        "gate_fault",
        "shutdown_residue",
        "format_floor",
        "compat_refused",
        "shutdown_overrun",
        "merge_refused",
    ];
    for (mode, expect_ingest) in [
        (Mode::All, true),
        (Mode::Gateway, true),
        (Mode::Query, false),
    ] {
        let running = start_test_server(mode, u64::MAX, false).await;
        let body = scrape(&running).await;
        let label = match mode {
            Mode::All => "all",
            _ => "gateway",
        };
        let mut lost = Vec::new();
        let mut unwritten = Vec::new();
        if expect_ingest {
            for signal in ["metrics", "logs", "spans"] {
                for cause in CAUSES {
                    lost.push(format!(
                        "{LOST}{{mode=\"{label}\",signal=\"{signal}\",cause=\"{cause}\"}} 0"
                    ));
                }
                unwritten.push(format!(
                    "{UNWRITTEN}{{mode=\"{label}\",signal=\"{signal}\"}} 0"
                ));
            }
            assert_eq!((lost.len(), unwritten.len()), (33, 3));
        }
        for (family, metric_type, expected) in
            [(LOST, "counter", lost), (UNWRITTEN, "gauge", unwritten)]
        {
            let samples: Vec<&str> = body
                .lines()
                .filter(|line| line.starts_with(family))
                .collect();
            assert_eq!(samples, expected, "mode {mode:?}, {family}");
            assert_eq!(
                body.matches(&format!("# TYPE {family} {metric_type}\n"))
                    .count(),
                usize::from(expect_ingest),
                "mode {mode:?}, {family}"
            );
        }
        running.shutdown().await.expect("graceful shutdown");
    }
}

/// The flush triggers as the data-PUT families spell them (ADR-5559 decision 3).
const DATA_PUT_TRIGGERS: [&str; 6] = [
    "by_size",
    "by_age",
    "by_age_adaptive",
    "by_age_floor",
    "by_arrival",
    "manual",
];

/// Every sample line of the data-PUT families in a scrape.
fn data_put_samples(body: &str) -> BTreeSet<&str> {
    body.lines()
        .filter(|line| line.starts_with("ravel_ingest_data_put"))
        .collect()
}

/// The 36 data-PUT samples of an ingest process, twelve families by three
/// signals: zero, but for the (count, bytes) `by_arrival` gives a signal.
fn expected_data_put_samples(mode: &str, by_arrival: &[(&str, u64, u64)]) -> BTreeSet<String> {
    let mut samples = BTreeSet::new();
    for trigger in DATA_PUT_TRIGGERS {
        for signal in ["metrics", "logs", "spans"] {
            let moved = by_arrival
                .iter()
                .find(|(moved, _, _)| *moved == signal && trigger == "by_arrival");
            let (puts, bytes) = moved.map_or((0, 0), |(_, puts, bytes)| (*puts, *bytes));
            for (measure, value) in [("puts", puts), ("put_bytes", bytes)] {
                samples.insert(format!(
                    "ravel_ingest_data_{measure}_{trigger}_total\
                     {{mode=\"{mode}\",signal=\"{signal}\"}} {value}"
                ));
            }
        }
    }
    assert_eq!(samples.len(), 36);
    samples
}

fn assert_data_put_samples(body: &str, expected: &BTreeSet<String>) {
    let expected: BTreeSet<&str> = expected.iter().map(String::as_str).collect();
    assert_eq!(data_put_samples(body), expected);
}

/// ADR-5559 decision 3: the twelve data-PUT families are declared once and
/// render every signal from zero in the modes that run an ingest router, 36
/// series in all, and none in query mode.
#[tokio::test]
async fn data_put_families_render_every_signal_from_zero() {
    for (mode, ingest_label) in [
        (Mode::All, Some("all")),
        (Mode::Gateway, Some("gateway")),
        (Mode::Query, None),
    ] {
        let running = start_test_server(mode, u64::MAX, false).await;
        let body = scrape(&running).await;
        running.shutdown().await.expect("graceful shutdown");
        let expected =
            ingest_label.map_or_else(BTreeSet::new, |mode| expected_data_put_samples(mode, &[]));
        assert_data_put_samples(&body, &expected);
        for trigger in DATA_PUT_TRIGGERS {
            for measure in ["puts", "put_bytes"] {
                let family = format!("ravel_ingest_data_{measure}_{trigger}_total");
                for line in [
                    format!("# TYPE {family} counter\n"),
                    format!("# HELP {family} "),
                ] {
                    assert_eq!(
                        body.matches(&line).count(),
                        usize::from(ingest_label.is_some()),
                        "mode {mode:?}, {line:?}"
                    );
                }
            }
        }
    }
}

/// One strict-arrival write per signal through the server's OTLP endpoints
/// moves that signal's arrival pair to one PUT and the size of the data object
/// in the store, and leaves the other 30 samples at zero.
#[tokio::test]
async fn data_put_families_move_with_a_write_of_each_signal() {
    use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
    use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
    use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
    use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};

    let store = Arc::new(MemoryStore::new());
    let running = ravel_server::start(
        test_server_config(Mode::All, u64::MAX, false),
        store.clone(),
        store.clone(),
        Arc::new(StoreMetrics::default()),
        None,
    )
    .await
    .expect("server starts");

    let now_ns = admission_now_ns();
    let logs = ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            scope_logs: vec![ScopeLogs {
                log_records: vec![LogRecord {
                    time_unix_nano: now_ns as u64,
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    let traces = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: vec![Span {
                    trace_id: vec![7; 16],
                    span_id: vec![7; 8],
                    name: "checkout".to_string(),
                    start_time_unix_nano: now_ns as u64,
                    end_time_unix_nano: now_ns as u64 + 1_000,
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    let tenant = TenantId::new("acme").hash().to_hex();
    let mut moved = Vec::new();
    for (signal, key_segment, path, body) in [
        (
            "metrics",
            "m",
            "metrics",
            export_request(1, now_ns).encode_to_vec(),
        ),
        ("logs", "l", "logs", logs.encode_to_vec()),
        ("spans", "s", "traces", traces.encode_to_vec()),
    ] {
        let written = reqwest::Client::new()
            .post(format!("http://{}/v1/{path}", running.http_addr))
            .header("x-ravel-ingest-mode", "strict-arrival")
            .header("authorization", format!("Bearer {TOKEN}"))
            .header("content-type", "application/x-protobuf")
            .body(body)
            .send()
            .await
            .expect("export request completes");
        assert_eq!(written.status(), 200, "{signal}");
        let objects = list_all(store.as_ref(), &format!("t/{tenant}/{key_segment}/l0/"))
            .await
            .expect("list data objects");
        assert_eq!(objects.len(), 1, "{signal}: {objects:?}");
        assert!(objects[0].size > 0);
        moved.push((signal, 1, objects[0].size));
        assert_data_put_samples(
            &scrape(&running).await,
            &expected_data_put_samples("all", &moved),
        );
    }
    running.shutdown().await.expect("graceful shutdown");
}

/// `ravel_ingest_collisions_total` counts a write refused because one series
/// has both value kinds, and its HELP line says so, so that a producer's
/// migration to histograms is not read as a hash collision.
#[tokio::test]
async fn the_collisions_help_names_the_value_kind_mismatch_it_counts() {
    use opentelemetry_proto::tonic::metrics::v1::{
        AggregationTemporality, ExponentialHistogram, ExponentialHistogramDataPoint,
    };

    let running = start_test_server(Mode::All, u64::MAX, false).await;
    let now_ns = admission_now_ns();
    let mut request = export_request(1, now_ns);
    let metrics = &mut request.resource_metrics[0].scope_metrics[0].metrics;
    let mut histogram = metrics[0].clone();
    histogram.data = Some(MetricData::ExponentialHistogram(ExponentialHistogram {
        data_points: vec![ExponentialHistogramDataPoint {
            time_unix_nano: now_ns as u64,
            ..Default::default()
        }],
        aggregation_temporality: AggregationTemporality::Cumulative as i32,
    }));
    metrics.push(histogram);
    let refused = reqwest::Client::new()
        .post(format!("http://{}/v1/metrics", running.http_addr))
        .header("x-ravel-ingest-mode", "strict-arrival")
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("content-type", "application/x-protobuf")
        .body(request.encode_to_vec())
        .send()
        .await
        .expect("export request completes");
    assert_eq!(refused.status(), 400);

    let body = scrape(&running).await;
    let help = "# HELP ravel_ingest_collisions_total Batches rejected for a series or stream \
                identity collision, or because one series had points of two value kinds in one \
                shard buffer (signal=\"metrics\"), by signal.";
    let rendered: Vec<&str> = body
        .lines()
        .filter(|line| line.contains("ravel_ingest_collisions_total"))
        .collect();
    assert_eq!(
        rendered,
        [
            help,
            "# TYPE ravel_ingest_collisions_total counter",
            "ravel_ingest_collisions_total{mode=\"all\",signal=\"metrics\"} 1",
            "ravel_ingest_collisions_total{mode=\"all\",signal=\"logs\"} 0",
        ]
    );
    running.shutdown().await.expect("graceful shutdown");
}

/// `ravel_ingest_delta_timestamp_collisions_total` is on the scrape of a
/// running server with its HELP line, for metrics only: logs and spans have no
/// temporality. It reads 0, since this server received no delta point.
#[tokio::test]
async fn the_delta_timestamp_collisions_family_renders_for_metrics_only() {
    let running = start_test_server(Mode::All, u64::MAX, false).await;
    let body = scrape(&running).await;
    let rendered: Vec<&str> = body
        .lines()
        .filter(|line| line.contains("ravel_ingest_delta_timestamp_collisions_total"))
        .collect();
    assert_eq!(
        rendered,
        [
            "# HELP ravel_ingest_delta_timestamp_collisions_total Delta-temporality points \
             written at a timestamp where the same shard buffer already held a different value \
             for the series; a query serves one of them. An identical point does not count, \
             and a collision across two flushes is not seen (signal=\"metrics\").",
            "# TYPE ravel_ingest_delta_timestamp_collisions_total counter",
            "ravel_ingest_delta_timestamp_collisions_total{mode=\"all\",signal=\"metrics\"} 0",
        ]
    );
    running.shutdown().await.expect("graceful shutdown");
}

/// One declaration of counter `family` and one zero sample per ingest signal
/// in the modes that run an ingest router, none in query mode.
async fn assert_zero_per_ingest_signal(family: &str) {
    for (mode, mode_label, expect_ingest) in [
        (Mode::All, "all", true),
        (Mode::Gateway, "gateway", true),
        (Mode::Query, "query", false),
    ] {
        let running = start_test_server(mode, u64::MAX, false).await;
        let body = scrape(&running).await;
        let expected = usize::from(expect_ingest);
        assert_eq!(
            body.matches(&format!("# TYPE {family} counter")).count(),
            expected,
            "mode {mode:?} must declare {family} exactly {expected} time(s):\n{body}"
        );
        for signal in ["metrics", "logs", "spans"] {
            assert_eq!(
                body.matches(&format!(
                    "{family}{{mode=\"{mode_label}\",signal=\"{signal}\"}} 0\n"
                ))
                .count(),
                expected,
                "mode {mode:?} must render {family} for signal {signal} at 0 exactly \
                 {expected} time(s):\n{body}"
            );
        }
        running.shutdown().await.expect("graceful shutdown");
    }
}

/// Issue #3533: the logs flush-phase and strict-ack histograms reach the real
/// `/metrics` body of a started server with a logs router, declared once as
/// histograms, with every phase series present for `signal="logs"` before any
/// write and none for the other signals.
#[tokio::test]
async fn metrics_render_logs_latency_histograms_per_phase() {
    let running = start_test_server(Mode::Gateway, u64::MAX, false).await;
    let body = scrape(&running).await;
    let families = [
        (
            "ravel_ingest_flush_phase_seconds",
            &[
                "permit_wait",
                "resolve",
                "encode",
                "data_put",
                "commit_build",
                "commit_publish",
                "total",
            ][..],
        ),
        (
            "ravel_ingest_strict_ack_seconds",
            &["queued", "request", "shard_skew"][..],
        ),
    ];
    for (family, phases) in families {
        assert_eq!(
            body.matches(&format!("# TYPE {family} histogram\n"))
                .count(),
            1,
            "{family} must be declared once as a histogram:\n{body}"
        );
        for phase in phases {
            let labels = format!("{{mode=\"gateway\",signal=\"logs\",phase=\"{phase}\"");
            for line in [
                format!("{family}_bucket{labels},le=\"+Inf\"}} 0\n"),
                format!("{family}_count{labels}}} 0\n"),
            ] {
                assert_eq!(body.matches(&line).count(), 1, "missing {line:?}:\n{body}");
            }
        }
        for signal in ["metrics", "spans"] {
            assert!(
                !body.contains(&format!(
                    "{family}_count{{mode=\"gateway\",signal=\"{signal}\""
                )),
                "{family} is logs only:\n{body}"
            );
        }
    }
    running.shutdown().await.expect("graceful shutdown");
}

/// ADR-1702: a flush whose write gate encode returns no result drops its rows
/// without dying or abandoning, and `ravel_ingest_flush_gate_faults_total` is
/// the only signal it leaves. One declaration and one zero sample per ingest
/// signal wherever an ingest router exists, none elsewhere.
#[tokio::test]
async fn metrics_render_flush_gate_faults_family_per_signal() {
    let family = "ravel_ingest_flush_gate_faults_total";
    for (mode, mode_label, expect_ingest) in [
        (Mode::All, "all", true),
        (Mode::Gateway, "gateway", true),
        (Mode::Query, "query", false),
    ] {
        let running = start_test_server(mode, u64::MAX, false).await;
        let body = scrape(&running).await;
        let expected = usize::from(expect_ingest);
        assert_eq!(
            body.matches(&format!("# TYPE {family} counter")).count(),
            expected,
            "mode {mode:?} must declare {family} exactly {expected} time(s):\n{body}"
        );
        for signal in ["metrics", "logs", "spans"] {
            assert_eq!(
                body.matches(&format!(
                    "{family}{{mode=\"{mode_label}\",signal=\"{signal}\"}} 0\n"
                ))
                .count(),
                expected,
                "mode {mode:?} must render {family} for signal {signal} at 0 exactly \
                 {expected} time(s):\n{body}"
            );
        }
        running.shutdown().await.expect("graceful shutdown");
    }
}

/// Issue #2600: the hand-back count split by reason and the in-place mismatch
/// writes reach a real scrape, each series at exactly `0` on an idle process,
/// wherever an ingest router exists, and nowhere else. The reason split
/// replaces the family's one series per signal: no sample without a `reason`
/// label remains.
#[tokio::test]
async fn metrics_render_hand_back_reason_and_in_place_writes_from_zero() {
    for (mode, mode_label, expect_ingest) in [
        (Mode::All, "all", true),
        (Mode::Gateway, "gateway", true),
        (Mode::Query, "query", false),
        (Mode::Maintain, "maintain", false),
    ] {
        let running = start_test_server(mode, u64::MAX, false).await;
        let base = format!("http://{}", running.http_addr);
        let body = reqwest::Client::new()
            .get(format!("{base}/metrics"))
            .send()
            .await
            .expect("metrics request completes")
            .text()
            .await
            .expect("metrics body is text");

        let mut expected_rerouted = Vec::new();
        let mut expected_in_place = Vec::new();
        if expect_ingest {
            for signal in ["metrics", "logs", "spans"] {
                for reason in ["retired_index", "generation_mismatch"] {
                    expected_rerouted.push(format!(
                        "ravel_ingest_rerouted_flushes_total{{mode=\"{mode_label}\",signal=\"{signal}\",reason=\"{reason}\"}} 0"
                    ));
                }
                expected_in_place.push(format!(
                    "ravel_ingest_generation_mismatch_in_place_writes_total{{mode=\"{mode_label}\",signal=\"{signal}\"}} 0"
                ));
            }
        }
        assert_eq!(
            mode_only_samples(&body, "ravel_ingest_rerouted_flushes_total"),
            expected_rerouted,
            "mode {mode:?}:\n{body}"
        );
        assert_eq!(
            mode_only_samples(
                &body,
                "ravel_ingest_generation_mismatch_in_place_writes_total"
            ),
            expected_in_place,
            "mode {mode:?}:\n{body}"
        );
        for family in [
            "ravel_ingest_rerouted_flushes_total",
            "ravel_ingest_generation_mismatch_in_place_writes_total",
        ] {
            assert_eq!(
                body.matches(&format!("# TYPE {family} counter\n")).count(),
                usize::from(expect_ingest),
                "mode {mode:?} declares {family}:\n{body}"
            );
        }

        running.shutdown().await.expect("graceful shutdown");
    }
}

/// Issue #1728: the store-probe liveness gauge must reach a real HTTP scrape,
/// not just the in-process atomic `store_probe::probe_last_run_unix_ns`
/// reads directly, since an operator's monitoring only ever sees the rendered
/// body. Exactly one series, with its `gauge` TYPE header, in every mode: the
/// family is unconditional (ADR-0050 section 7 reachability is meaningful
/// even in `Mode::Maintain`, which runs no ingest router).
#[tokio::test]
async fn metrics_store_probe_last_run_gauge_on_rendered_metrics() {
    for (mode, mode_label) in [
        (Mode::All, "all"),
        (Mode::Gateway, "gateway"),
        (Mode::Query, "query"),
        (Mode::Maintain, "maintain"),
    ] {
        let running = start_test_server(mode, u64::MAX, false).await;
        let base = format!("http://{}", running.http_addr);
        let client = reqwest::Client::new();

        let body = client
            .get(format!("{base}/metrics"))
            .send()
            .await
            .expect("metrics request completes")
            .text()
            .await
            .expect("metrics body is text");

        assert_eq!(
            body.matches("# TYPE ravel_store_probe_last_run_timestamp_seconds gauge")
                .count(),
            1,
            "mode {mode:?} must declare the store-probe last-run gauge exactly once:\n{body}"
        );
        assert_eq!(
            body.matches(&format!(
                "ravel_store_probe_last_run_timestamp_seconds{{mode=\"{mode_label}\"}} "
            ))
            .count(),
            1,
            "mode {mode:?} must render the store-probe last-run gauge exactly once:\n{body}"
        );

        running.shutdown().await.expect("graceful shutdown");
    }
}

/// ADR-4233 hazard H6: the unknown-section hold reaches a maintain process's
/// scrape as its own counter, apart from the out-of-window hold, each with
/// one `mode="maintain"` series that reads its own library counter.
#[tokio::test]
async fn metrics_render_the_unknown_section_hold_apart_from_out_of_window() {
    let running = start_test_server(Mode::Maintain, u64::MAX, false).await;
    let body = scrape(&running).await;
    for (family, value) in [
        (
            "ravel_maintain_buckets_held_unknown_section_total",
            ravel_maintain::buckets_held_unknown_section_total(),
        ),
        (
            "ravel_maintain_buckets_held_out_of_window_total",
            ravel_maintain::buckets_held_out_of_window_total(),
        ),
    ] {
        assert_eq!(
            body.matches(&format!("# HELP {family} ")).count(),
            1,
            "{family} HELP once:\n{body}"
        );
        assert_eq!(
            body.matches(&format!("# TYPE {family} counter\n")).count(),
            1,
            "{family} TYPE once:\n{body}"
        );
        let series = format!("{family}{{mode=\"maintain\"}} {value}\n");
        assert_eq!(body.matches(&series).count(), 1, "{series}:\n{body}");
        assert_eq!(
            body.matches(&format!("\n{family}{{")).count(),
            1,
            "{family} renders one series:\n{body}"
        );
    }
    running.shutdown().await.expect("graceful shutdown");
}

/// ADR-5060 decision 5.1: the AllInputsLate bucket counter reaches a maintain
/// process's scrape with its HELP and TYPE once and one `mode="maintain"`
/// sample per maintained signal, each reading its own library counter.
#[tokio::test]
async fn metrics_render_the_all_inputs_late_bucket_counter_per_signal() {
    let running = start_test_server(Mode::Maintain, u64::MAX, false).await;
    let body = scrape(&running).await;
    let family = "ravel_maintain_all_inputs_late_buckets_total";
    let help = format!(
        "# HELP {family} Buckets a maintenance pass did not compact because every commit \
         record in them, at least the compaction minimum, is stamped at or after the bucket's \
         late-commit cutoff (outcome AllInputsLate), by signal, counted each time a pass plans \
         such a bucket, since process start (ADR-4561, ADR-5060 decision 5.1). The maintain \
         loop plans an hour outside the head and retention-tail zones again once \
         --maintain-interior-reverify (6 h by default) has passed since its last plan, or \
         sooner after a restart or an erasure on it, so such a bucket is counted on the first \
         pass and then about once per re-verify interval."
    );
    assert_eq!(
        body.matches(&help).count(),
        1,
        "{family} HELP once:\n{body}"
    );
    assert_eq!(
        body.matches(&format!("# TYPE {family} counter\n")).count(),
        1,
        "{family} TYPE once:\n{body}"
    );
    for (signal, label) in [
        (ravel_types::Signal::Metrics, "metrics"),
        (ravel_types::Signal::Logs, "logs"),
        (ravel_types::Signal::Spans, "spans"),
    ] {
        let value = ravel_maintain::all_inputs_late_buckets_total(signal);
        let series = format!("{family}{{mode=\"maintain\",signal=\"{label}\"}} {value}\n");
        assert_eq!(body.matches(&series).count(), 1, "{series}:\n{body}");
    }
    assert_eq!(
        body.matches(&format!("\n{family}{{")).count(),
        3,
        "{family} renders one series per maintained signal:\n{body}"
    );
    running.shutdown().await.expect("graceful shutdown");
}

/// Refuses LISTs under `cidx/` the way a role without the count-index grant
/// does. `FaultStore` scripts no access-denied fault, so this reports its
/// `Permanent` one as [`StoreError::AccessDenied`], the class the S3 backend
/// maps a 403 to. Once `granted` is set, LISTs go to `mem`, the store under it.
struct RefusesCountIndexLists {
    refusing: FaultStore<Arc<MemoryStore>>,
    mem: Arc<MemoryStore>,
    granted: AtomicBool,
}

#[async_trait::async_trait]
impl ObjectStoreBackend for RefusesCountIndexLists {
    async fn put(
        &self,
        key: &str,
        data: bytes::Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.refusing.put(key, data, opts).await
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        self.refusing.get(key, range).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.refusing.head(key).await
    }

    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        if self.granted.load(Ordering::SeqCst) {
            return self.mem.list(prefix, page).await;
        }
        self.refusing
            .list(prefix, page)
            .await
            .map_err(|err| match err {
                StoreError::Permanent(msg) => StoreError::AccessDenied(msg),
                other => other,
            })
    }

    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        self.refusing.list_delimited(prefix).await
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.refusing.delete(key).await
    }

    fn capabilities(&self) -> Capabilities {
        self.refusing.capabilities()
    }
}

/// PUT a logs compaction record of `hour` with one part, and that part's
/// object. Returns both keys.
async fn put_logs_compaction(
    store: &MemoryStore,
    tenant: &TenantHash,
    hour: u32,
    max_event_ts_ns: i64,
) -> [String; 2] {
    let record = CompactionRecord {
        format_version: 1,
        tenant_hash: tenant.0.to_vec(),
        signal: ravel_commit::signal::to_proto(Signal::Logs).into(),
        shard: 0,
        ingest_hour_bucket: hour,
        input_set_hash: vec![0x54; 32],
        parts: vec![CompactionPart {
            part_index: 0,
            content_hash: vec![0x64; 32],
            object_size: 6,
            min_event_ts_ns: max_event_ts_ns,
            max_event_ts_ns,
            ..Default::default()
        }],
        created_unix_ns: max_event_ts_ns,
        ..Default::default()
    };
    let record_key = keys::compaction_record_key_for(&record).expect("record key");
    let part_key = keys::reconstruct_l1_part_key(&record, &record.parts[0]).expect("part key");
    for (key, body) in [
        (&record_key, record::encode_compaction(&record)),
        (&part_key, bytes::Bytes::from_static(b"object")),
    ] {
        store
            .put(key, body, PutOptions::default())
            .await
            .expect("seed object");
    }
    [record_key, part_key]
}

/// The keys of `wanted` still in `store` once none is left, or after 30 s.
async fn left_after_wait(store: &MemoryStore, wanted: &[String]) -> Vec<String> {
    let mut left = wanted.to_vec();
    for _ in 0..300 {
        let present: Vec<String> = list_all(store, "t/")
            .await
            .expect("list tenant objects")
            .into_iter()
            .map(|meta| meta.key)
            .collect();
        left.retain(|key| present.contains(key));
        if left.is_empty() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    left
}

/// Issue #5464: a maintain server whose store refuses every `cidx/` LIST still
/// deletes a tombstoned logs bucket's data and sweeps an unreferenced L1 part
/// from its own maintenance loop, and its `/metrics` counts the refusals by
/// site. It keeps the bucket's tombstone and stray count index until the LIST
/// is allowed, then deletes both without a restart.
///
/// Every tick visits the kept bucket and sweeps the shard, so both sites only
/// have a floor.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_maintain_server_deletes_logs_and_counts_refused_count_index_lists() {
    const NS_PER_HOUR: i64 = 3_600_000_000_000;
    let tenant = TenantId::new("acme").hash();
    let mem = Arc::new(MemoryStore::new());
    let now_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock after epoch")
        .as_nanos() as i64;
    let now_hour = (now_ns / NS_PER_HOUR) as u32;

    // A bucket tombstoned 200 h ago, past its protection horizon, whose
    // unnamed-since marker is past the pinned-query window.
    let retired_hour = now_hour - 400;
    let retired_at_ns = now_ns - 200 * NS_PER_HOUR;
    let mut doomed = put_logs_compaction(
        &mem,
        &tenant,
        retired_hour,
        i64::from(retired_hour) * NS_PER_HOUR,
    )
    .await
    .to_vec();
    let tombstone = RetentionTombstone {
        format_version: 1,
        tenant_hash: tenant.0.to_vec(),
        signal: ravel_commit::signal::to_proto(Signal::Logs) as i32,
        shard: 0,
        ingest_hour_bucket: retired_hour,
        retired_at_ns,
        retention_window_ns: 1,
        record_count_observed: 1,
    };
    let tombstone_key = keys::retention_tombstone_key_for(&tombstone).expect("tombstone key");
    let put = mem
        .put(
            &tombstone_key,
            record::encode_tombstone(&tombstone),
            PutOptions::default(),
        )
        .await
        .expect("seed tombstone");
    let marker = ravel_maintain::UnnamedMarker {
        observed_unix_ns: retired_at_ns,
        anchor: ravel_maintain::MarkerAnchor {
            kind: ravel_maintain::MarkerKind::Retention,
            key: tombstone_key.clone(),
            anchor_unix_ns: retired_at_ns,
            version: put.version.0,
        },
        head_version: String::new(),
    };
    let marker_key =
        keys::retention_unnamed_marker_key(&tenant, Signal::Logs, 0, retired_hour).expect("key");
    mem.put(&marker_key, marker.encode().into(), PutOptions::default())
        .await
        .expect("seed marker");
    let stray = format!(
        "t/{}/l/cidx/0000/{}/{}.{}.cidx",
        tenant.to_hex(),
        keys::ingest_hour_string(retired_hour),
        "54".repeat(8),
        "74".repeat(8),
    );
    mem.put(
        &stray,
        bytes::Bytes::from_static(b"index"),
        PutOptions::default(),
    )
    .await
    .expect("seed stray index");
    let kept = [tombstone_key, stray];

    // A live compacted bucket beside a part no record names, past the age
    // gate by the memory store's own zero clock.
    let live_hour = now_hour - 5;
    let live =
        put_logs_compaction(&mem, &tenant, live_hour, i64::from(live_hour) * NS_PER_HOUR).await;
    let orphan = live[1].replace(&"64".repeat(8), &"65".repeat(8));
    assert_ne!(orphan, live[1], "the orphan is another part key");
    mem.put(
        &orphan,
        bytes::Bytes::from_static(b"object"),
        PutOptions::default(),
    )
    .await
    .expect("seed orphan part");
    doomed.push(orphan);

    let store = Arc::new(RefusesCountIndexLists {
        refusing: FaultStore::new(
            Arc::clone(&mem),
            FaultPlan::empty().with_rule(
                Rule::new(Op::List, ScriptedFault::Permanent("no cidx/ grant".into()))
                    .with_key_contains("/cidx/"),
            ),
        ),
        mem: Arc::clone(&mem),
        granted: AtomicBool::new(false),
    });
    let mut config = test_server_config(Mode::Maintain, u64::MAX, false);
    config.maintain.enabled = true;
    config.maintain.interval = std::time::Duration::from_secs(1);
    config.maintain.shard_count = 1;
    config.maintain.retention = ravel_maintain::RetentionConfig::from_policy(
        ravel_maintain::RetentionPolicy {
            default: Some(100 * NS_PER_HOUR),
            tenants: Vec::new(),
        },
        &ravel_maintain::CompactorConfig::default(),
        ravel_maintain::config::DEFAULT_MAX_INGEST_LAG_NS,
    )
    .expect("valid retention policy");
    let running = ravel_server::start(
        config,
        store.clone(),
        store.clone(),
        Arc::new(StoreMetrics::default()),
        None,
    )
    .await
    .expect("server starts");

    assert_eq!(
        left_after_wait(&mem, &doomed).await,
        Vec::<String>::new(),
        "the maintenance loop deletes these"
    );
    for key in live.iter().chain(&kept) {
        mem.head(key)
            .await
            .expect("the live output, the tombstone and the stray index stay");
    }
    assert!(
        store.refusing.fault_count(Op::List, FaultKind::Permanent) >= 3,
        "retention's two cidx/ LISTs and the sweep's were refused"
    );

    let body = scrape(&running).await;
    let family = "ravel_maintain_count_index_list_refused_total";
    for line in [
        format!("# HELP {family} "),
        format!("# TYPE {family} counter\n"),
    ] {
        assert_eq!(body.matches(&line).count(), 1, "{line}:\n{body}");
    }
    let samples: Vec<(&str, u64)> = body
        .lines()
        .filter_map(|line| line.strip_prefix(family)?.split_once(' '))
        .map(|(labels, value)| (labels, value.parse().expect("integer sample")))
        .collect();
    let [(retention, retired), (sweep, swept), (gc_label, gc)] = samples[..] else {
        panic!("one sample per site: {samples:?}");
    };
    assert_eq!(
        [retention, sweep, gc_label],
        [
            "{mode=\"maintain\",signal=\"logs\",site=\"retention\"}",
            "{mode=\"maintain\",signal=\"logs\",site=\"sweep\"}",
            "{mode=\"maintain\",signal=\"logs\",site=\"gc\"}",
        ]
    );
    assert!(retired >= 1 && swept >= 1, "{samples:?}");
    assert_eq!(gc, 0, "{samples:?}");

    store.granted.store(true, Ordering::SeqCst);
    assert_eq!(
        left_after_wait(&mem, &kept).await,
        Vec::<String>::new(),
        "the grant lets the loop delete the stray index and the tombstone"
    );
    for key in &live {
        mem.head(key).await.expect("the live output stays");
    }

    running.shutdown().await.expect("graceful shutdown");
}

/// Issue #3853: both compaction backlog gauges reach a maintain process's
/// scrape, each with one HELP and one gauge TYPE line and one
/// `{mode="maintain",signal}` sample per maintained signal. The store is
/// empty, so every sample reads 0.
#[tokio::test]
async fn metrics_render_the_compaction_backlog_gauges_per_signal() {
    let running = start_test_server(Mode::Maintain, u64::MAX, false).await;
    let body = scrape(&running).await;
    for family in [
        "ravel_maintain_compaction_backlog_buckets",
        "ravel_maintain_compaction_backlog_oldest_age_seconds",
    ] {
        assert_eq!(
            body.matches(&format!("# HELP {family} ")).count(),
            1,
            "{family} HELP once:\n{body}"
        );
        assert_eq!(
            body.matches(&format!("# TYPE {family} gauge\n")).count(),
            1,
            "{family} TYPE once:\n{body}"
        );
        for label in ["metrics", "logs", "spans"] {
            let series = format!("{family}{{mode=\"maintain\",signal=\"{label}\"}} 0\n");
            assert_eq!(body.matches(&series).count(), 1, "{series}:\n{body}");
        }
        assert_eq!(
            body.matches(&format!("\n{family}{{")).count(),
            3,
            "{family} renders one series per maintained signal:\n{body}"
        );
    }
    running.shutdown().await.expect("graceful shutdown");
}

/// The held catalog object gauge's HELP line says which legal holds pause an
/// erasure: a hold scoped to catalog keys only pauses neither the rewrite, the
/// refold nor the request's `.done`, and a hold that also covers the bucket's
/// commit records pauses the rewrite and the `.done`. Exactly this line, once.
#[tokio::test]
async fn the_catalog_hold_gauge_help_says_which_holds_pause_an_erasure() {
    let running = start_test_server(Mode::Maintain, u64::MAX, false).await;
    let body = scrape(&running).await;
    let help = "# HELP ravel_maintain_catalog_objects_held_by_legal_hold Catalog objects \
                (snapshot parts and index objects under the catalog's snap/ and idx/ \
                prefixes) that the catalog HEAD does not name, older than the protection \
                horizon, that the catalog sweep kept because of a legal hold, by signal, \
                summed over the (tenant, signal) pairs swept in this process's most recent \
                completed maintenance cycle: sum across maintain replicas for the fleet. A \
                pair with no catalog HEAD adds 0. A pair whose sweep failed, or whose tick \
                did not reach the sweep (a failed legal-hold refresh), adds nothing that \
                cycle. A hold scoped to catalog keys only pauses neither the erasure \
                rewrite, the refold nor the request's .done; a hold that also covers the \
                bucket's commit records, as a whole-tenant scope does, pauses the rewrite \
                and the .done. The sweep's INFO line gives the figure per tenant.";
    assert_eq!(
        body.lines().filter(|line| *line == help).count(),
        1,
        "the gauge's HELP line, exactly and once:\n{body}"
    );
    running.shutdown().await.expect("graceful shutdown");
}

/// Declared-column statistics each record-cache fixture record carries, which
/// puts its cache charge inside the band
/// `metrics_render_the_record_cache_counter_families` asserts: the server's
/// per-tenant ceiling and its process-budget floor are each at least
/// 9,000,000 bytes per cache, so only records this large reach either bound
/// in a handful.
const FAT_RECORD_STATS: usize = 30_000;

/// [`FAT_RECORD_STATS`] valid `I64` statistics, encoded for the wire.
fn fat_declared_stats() -> Vec<ravel_proto::commit::v1::DeclaredColumnMinMax> {
    use ravel_types::declared_stats::{DeclaredColumnStat, DeclaredStatType, DeclaredStatValue};
    let stats: Vec<DeclaredColumnStat> = (0..FAT_RECORD_STATS)
        .map(|i| {
            DeclaredColumnStat::new(
                format!("c{i:05}"),
                DeclaredStatType::I64,
                Some(DeclaredStatValue::I64(0)),
                Some(DeclaredStatValue::I64(1)),
                0,
            )
            .expect("valid stat")
        })
        .collect();
    ravel_commit::declared_stats::encode_all(&stats)
}

const NS_PER_HOUR: i64 = 3_600_000_000_000;

/// Publish `l0s` metrics commit records for `tenant` in ingest hour `hour`,
/// unfolded, each carrying `stats`, and an L1 compaction record over the first
/// of them whose one part carries `stats` too. Every event time sits in the
/// hour's first minute.
async fn publish_fat_bucket(
    store: &MemoryStore,
    tenant: ravel_types::TenantHash,
    hour: u32,
    l0s: u64,
    stats: &[ravel_proto::commit::v1::DeclaredColumnMinMax],
) {
    use prost::Message as _;
    use ravel_commit::publish::{self, RetryPolicy};
    use ravel_commit::record::{self, NewCommitRecord};
    use ravel_object_store::{ObjectStoreBackend as _, PutOptions};
    use ravel_proto::commit::v1::{CompactionInputIdentity, CompactionPart, CompactionRecord};

    let start = i64::from(hour) * NS_PER_HOUR;
    let mut first = None;
    for seq in 1..=l0s {
        let created = start + 1_000 * i64::try_from(seq).expect("seq");
        let writer_id = uuid::Uuid::new_v4();
        let payload = format!("segment-{hour}-{seq}-{writer_id}").into_bytes();
        let mut commit = record::build(NewCommitRecord {
            tenant_hash: tenant,
            signal: ravel_types::Signal::Metrics,
            shard: 0,
            writer_id,
            writer_epoch: 1,
            writer_seq: seq,
            object_size: payload.len() as u64,
            content_hash: *blake3::hash(&payload).as_bytes(),
            sample_count: 1,
            series_count: 1,
            min_event_ts_ns: created - 500,
            max_event_ts_ns: created,
            min_ingest_ts_ns: created - 500,
            max_ingest_ts_ns: created,
            segment_format_version: 1,
            created_unix_ns: created,
            ingest_hour_bucket: hour,
        })
        .expect("valid commit record");
        commit.declared_column_stats = stats.to_vec();
        publish::publish(store, &commit, &RetryPolicy::default())
            .await
            .expect("publish commit record");
        first.get_or_insert(commit);
    }
    let input = first.expect("at least one commit record");
    let compaction = CompactionRecord {
        format_version: 1,
        tenant_hash: tenant.0.to_vec(),
        signal: ravel_commit::signal::to_proto(ravel_types::Signal::Metrics) as i32,
        shard: 0,
        ingest_hour_bucket: hour,
        level: 1,
        inputs: vec![CompactionInputIdentity {
            writer_id: input.writer_id.clone(),
            writer_epoch: input.writer_epoch,
            writer_seq: input.writer_seq,
        }],
        input_set_hash: vec![0x3c; 32],
        parts: vec![CompactionPart {
            part_index: 0,
            first_series_id: vec![0u8; 16],
            last_series_id: vec![0xff; 16],
            content_hash: vec![0x5d; 32],
            object_size: 4096,
            sample_count: 1,
            series_count: 1,
            run_count: 1,
            min_event_ts_ns: input.min_event_ts_ns,
            max_event_ts_ns: input.max_event_ts_ns,
            segment_format_version: 1,
            declared_column_stats: stats.to_vec(),
        }],
        created_unix_ns: start + 60_000_000_000,
        superseded_record_key: String::new(),
        count_index: None,
    };
    let key =
        ravel_commit::keys::compaction_record_key_for(&compaction).expect("compaction record key");
    store
        .put(
            &key,
            compaction.encode_to_vec().into(),
            PutOptions::create_if_absent(),
        )
        .await
        .expect("put compaction record");
}

/// An instant PromQL query for `fixture_metric` with `token` at minute 59 of
/// ingest hour `hour`: its five-minute lookback lists the hour's bucket and
/// overlaps none of [`publish_fat_bucket`]'s records, so it answers 200 with
/// no series and fetches no data object.
async fn query_fat_hour(running: &ravel_server::Running, token: &str, hour: u32) {
    let time_s = i64::from(hour) * 3_600 + 59 * 60;
    let response = reqwest::Client::new()
        .get(format!("http://{}/api/v1/query", running.http_addr))
        .header("authorization", format!("Bearer {token}"))
        .query(&[
            ("query", "fixture_metric"),
            ("time", time_s.to_string().as_str()),
        ])
        .send()
        .await
        .expect("query request completes");
    let status = response.status().as_u16();
    let body: serde_json::Value = response.json().await.expect("JSON body");
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["data"]["result"], serde_json::json!([]), "{body}");
}

/// The served `ravel_catalog_record_cache_{hits,misses,evictions}_total`
/// sample lines, in the order the body carries them.
fn record_cache_counter_lines(body: &str) -> Vec<String> {
    body.lines()
        .filter(|line| {
            [
                "ravel_catalog_record_cache_hits_total{",
                "ravel_catalog_record_cache_misses_total{",
                "ravel_catalog_record_cache_evictions_total{",
            ]
            .iter()
            .any(|prefix| line.starts_with(prefix))
        })
        .map(str::to_string)
        .collect()
}

/// The sample lines [`record_cache_counter_lines`] should read, for each
/// cache's `[hits, misses, tenant_ceiling evictions, process_budget
/// evictions]`.
fn expected_record_cache_counters(commit: [u64; 4], compaction: [u64; 4]) -> Vec<String> {
    let caches = [("commit", commit), ("compaction", compaction)];
    let mut lines = Vec::new();
    for (family, at) in [("hits", 0), ("misses", 1)] {
        for (cache, values) in caches {
            lines.push(format!(
                "ravel_catalog_record_cache_{family}_total{{mode=\"query\",cache=\"{cache}\"}} {}",
                values[at]
            ));
        }
    }
    for (cache, values) in caches {
        for (reason, at) in [("tenant_ceiling", 2), ("process_budget", 3)] {
            lines.push(format!(
                "ravel_catalog_record_cache_evictions_total{{mode=\"query\",cache=\"{cache}\",\
                 reason=\"{reason}\"}} {}",
                values[at]
            ));
        }
    }
    lines
}

/// ADR-3513, process-wide budget amendment: a query process's served
/// `/metrics` renders the record caches' hit, miss and eviction counters as
/// PromQL queries drive them through the catalog the server builds. Within
/// each cache the four samples differ, and each family's two caches differ,
/// so a sample read off the wrong counter, the wrong cache or the wrong
/// reason does not match.
///
/// The server runs with a 36,000,000-byte per-tenant ceiling (each cache of
/// each tenant held to 18,000,000 bytes) and a process budget of 4.5 commit
/// entries and 4 compaction entries; process-budget eviction never takes a
/// cache below the server's 9,000,000-byte floor. Every fixture record is
/// charged between 3,600,000 and 4,500,000 bytes, so a cache holds 4
/// records, and a cache can give one up to the budget only while it holds 4.
/// With no ingest lag a query lists no hour before its own, and each hour is
/// published just before its first query, so each query lists one bucket of
/// one tenant. It looks every listed commit record up once and every
/// compaction record up twice; on a cold bucket the second lookup is a hit.
///
/// - Tenant `acme`, hour 1: 5 commit records and a compaction record. Commit:
///   5 misses, 1 eviction to the ceiling. Compaction: 1 miss, 1 hit.
/// - `acme`, hours 2 to 6: 1 commit record and a compaction record each hour.
///   Commit: 1 miss and 1 ceiling eviction an hour. Compaction: 1 miss and 1
///   hit an hour, and from hour 5 on a fifth record evicts the oldest to the
///   ceiling.
/// - `acme`, hour 6 again: 1 commit hit, 2 compaction hits.
/// - Tenant `beta`: 4 commit records and a compaction record. Commit: 4
///   misses; the admissions evict, to the budget, `acme`'s oldest commit
///   record, then `acme`'s oldest compaction record (`acme`'s commit cache is
///   down to 3), then `beta`'s own oldest commit record. Compaction: 1 miss
///   and 1 hit, and its admission evicts nothing, since no cache holds 4.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metrics_render_the_record_cache_counter_families() {
    const PER_TENANT_CEILING: u64 = 36_000_000;
    const BETA_TOKEN: &str = "betatoken";
    let acme = TenantId::new("acme").hash();
    let beta = TenantId::new("beta").hash();
    let stats = fat_declared_stats();
    let store = Arc::new(MemoryStore::new());
    let now_hour = u32::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock after epoch")
            .as_secs()
            / 3_600,
    )
    .expect("hour fits u32");
    let first = now_hour - 10;
    let last = first + 5;

    // What one fixture commit entry and one compaction entry are charged,
    // read off a scratch catalog's totals after it caches one of each.
    let scratch = TenantId::new("scratch").hash();
    publish_fat_bucket(&store, scratch, now_hour - 12, 1, &stats).await;
    let sizing = ravel_catalog::Catalog::new(
        Arc::clone(&store) as _,
        ravel_catalog::CatalogConfig {
            shard_count: 1,
            max_ingest_lag_ns: 0,
            ..ravel_catalog::CatalogConfig::default()
        },
    )
    .expect("sizing catalog");
    let hour_ns = i64::from(now_hour - 12) * NS_PER_HOUR;
    sizing
        .resolve(
            &scratch,
            ravel_types::Signal::Metrics,
            ravel_types::TimeRange {
                start_ns: hour_ns,
                end_ns: hour_ns + NS_PER_HOUR - 1,
            },
            &[],
            hour_ns + 2 * NS_PER_HOUR,
        )
        .await
        .expect("sizing resolve");
    let commit_entry = sizing.commit_record_cache_totals();
    let compaction_entry = sizing.compaction_record_cache_totals();
    assert_eq!((commit_entry.entries, compaction_entry.entries), (1, 1));
    let (c, x) = (commit_entry.charged_bytes, compaction_entry.charged_bytes);
    let share = ravel_catalog::derive_cache_capacity_per_tenant_within(
        1,
        std::time::Duration::from_secs(2),
        PER_TENANT_CEILING,
    ) as u64
        * ravel_catalog::RECORD_CACHE_ENTRY_BYTES;
    let floor = ravel_catalog::RECORD_CACHE_FLOOR_BYTES_PER_CACHE;
    assert_eq!((share, floor), (18_000_000, 9_000_000));
    for charge in [c, x] {
        assert!(
            4 * charge <= share && 5 * charge > share,
            "a cache holds 4 records: {charge}"
        );
        assert!(
            3 * charge >= floor && 2 * charge < floor,
            "a cache gives one up to the budget only at 4: {charge}"
        );
    }

    let mut tokens = HashMap::new();
    tokens.insert(TOKEN.to_string(), TenantId::new("acme"));
    tokens.insert(BETA_TOKEN.to_string(), TenantId::new("beta"));
    let mut config = test_server_config(Mode::Query, u64::MAX, false);
    config.tenant_resolver = ravel_server::tenant::build_resolver(tokens, false);
    config.max_ingest_lag = std::time::Duration::ZERO;
    config.query_budgets.record_cache_max_bytes_per_tenant = Some(PER_TENANT_CEILING);
    config.query_budgets.record_cache_max_bytes = Some(4 * c + 4 * x + c / 2);
    let running = ravel_server::start(
        config,
        store.clone(),
        store.clone(),
        Arc::new(StoreMetrics::default()),
        None,
    )
    .await
    .expect("server starts");

    let body = scrape(&running).await;
    assert_eq!(
        record_cache_counter_lines(&body),
        expected_record_cache_counters([0; 4], [0; 4]),
        "{body}"
    );

    publish_fat_bucket(&store, acme, first, 5, &stats).await;
    query_fat_hour(&running, TOKEN, first).await;
    for hour in first + 1..=last {
        publish_fat_bucket(&store, acme, hour, 1, &stats).await;
        query_fat_hour(&running, TOKEN, hour).await;
    }
    let body = scrape(&running).await;
    assert_eq!(
        record_cache_counter_lines(&body),
        expected_record_cache_counters([0, 10, 6, 0], [6, 6, 2, 0]),
        "{body}"
    );
    for (cache, held) in [("commit", 4 * c), ("compaction", 4 * x)] {
        let line = format!(
            "ravel_catalog_record_cache_held_bytes{{mode=\"query\",cache=\"{cache}\"}} {held}"
        );
        assert_eq!(body.lines().filter(|l| *l == line).count(), 1, "{line}");
    }

    query_fat_hour(&running, TOKEN, last).await;
    let body = scrape(&running).await;
    assert_eq!(
        record_cache_counter_lines(&body),
        expected_record_cache_counters([1, 10, 6, 0], [8, 6, 2, 0]),
        "{body}"
    );

    publish_fat_bucket(&store, beta, last, 4, &stats).await;
    query_fat_hour(&running, BETA_TOKEN, last).await;
    let body = scrape(&running).await;
    assert_eq!(
        record_cache_counter_lines(&body),
        expected_record_cache_counters([1, 14, 6, 2], [9, 7, 2, 1]),
        "{body}"
    );
    for family in [
        "ravel_catalog_record_cache_hits_total",
        "ravel_catalog_record_cache_misses_total",
        "ravel_catalog_record_cache_evictions_total",
        "ravel_catalog_record_cache_declined_total",
    ] {
        let header = format!("# TYPE {family} counter");
        assert_eq!(
            body.lines().filter(|l| *l == header).count(),
            1,
            "{header} exactly once"
        );
    }
    // The server's unlimited process budget never refuses an admission.
    for cache in ["commit", "compaction"] {
        let line = format!(
            "ravel_catalog_record_cache_declined_total{{mode=\"query\",cache=\"{cache}\"}} 0"
        );
        assert_eq!(body.lines().filter(|l| *l == line).count(), 1, "{line}");
    }
    running.shutdown().await.expect("graceful shutdown");
}

/// Bodies a versioned, locked, compliant bucket answers the control plane's
/// three server-side GETs with.
fn fake_bucket_body(subresource: &str) -> &'static str {
    match subresource {
        "versioning" => {
            "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"
        }
        "lifecycle" => {
            "<LifecycleConfiguration><Rule><ID>ravel</ID><Status>Enabled</Status><Filter/>\
             <NoncurrentVersionExpiration><NoncurrentDays>30</NoncurrentDays>\
             </NoncurrentVersionExpiration>\
             <Expiration><ExpiredObjectDeleteMarker>true</ExpiredObjectDeleteMarker></Expiration>\
             <AbortIncompleteMultipartUpload><DaysAfterInitiation>7</DaysAfterInitiation>\
             </AbortIncompleteMultipartUpload></Rule></LifecycleConfiguration>"
        }
        "object-lock" => {
            "<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled>\
             </ObjectLockConfiguration>"
        }
        other => panic!("unexpected subresource {other:?}"),
    }
}

/// A fake S3 endpoint over [`fake_bucket_body`], returning its base URL and
/// the count of requests and body bytes it served.
async fn spawn_fake_bucket() -> (
    String,
    Arc<std::sync::atomic::AtomicU64>,
    Arc<std::sync::atomic::AtomicU64>,
) {
    use std::sync::atomic::{AtomicU64, Ordering};
    let served = Arc::new(AtomicU64::new(0));
    let served_bytes = Arc::new(AtomicU64::new(0));
    let (requests, bytes) = (Arc::clone(&served), Arc::clone(&served_bytes));
    let app = axum::Router::new().fallback(move |uri: axum::http::Uri| {
        let (requests, bytes) = (Arc::clone(&requests), Arc::clone(&bytes));
        async move {
            let query = uri.query().unwrap_or("");
            let subresource = query.split(['=', '&']).next().unwrap_or("");
            let body = fake_bucket_body(subresource);
            requests.fetch_add(1, Ordering::Relaxed);
            bytes.fetch_add(body.len() as u64, Ordering::Relaxed);
            body
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), served, served_bytes)
}

/// An `S3Store` on `endpoint` recording into `metrics`.
fn s3_store_on(endpoint: String, metrics: &Arc<StoreMetrics>) -> ravel_object_store::s3::S3Store {
    ravel_object_store::s3::S3Store::with_metrics(
        ravel_object_store::s3::S3Config {
            bucket: "ravel-test".to_string(),
            region: "us-east-1".to_string(),
            endpoint: Some(endpoint),
            access_key_id: "test".to_string(),
            secret_access_key: "test".to_string(),
            allow_http: true,
            force_path_style: true,
            kms_key_id: None,
            session_token: None,
            credentials_file: None,
            auth: Default::default(),
            instance_metadata_endpoint: None,
        },
        Arc::clone(metrics),
    )
    .expect("store")
}

/// The one sample line of the unlabelled-but-`mode` family `name`. The same
/// body as `family_samples` in `src/metrics.rs`'s test module; keep the two in
/// step.
fn mode_only_samples<'a>(body: &'a str, name: &str) -> Vec<&'a str> {
    body.lines()
        .filter(|line| {
            line.strip_prefix(name)
                .is_some_and(|rest| rest.starts_with('{') || rest.starts_with(' '))
        })
        .collect()
}

/// The unverified-read counter, the unaddressable-listing counter (ADR-2637)
/// and the three bucket-protection control-plane counters on a live scrape,
/// read from the `StoreMetrics` handle the server was started with. The
/// control-plane counts are moved by real probes: one `S3Store` against a
/// fake bucket (three GETs answered, 568 body bytes) and one against a closed
/// port (three GETs sent, none answered), both recording into that handle, so
/// `requests`, `calls` and `response_bytes` all differ and a family rendering
/// the wrong field fails. None of it reaches the per-op `ravel_store_*`
/// families.
#[tokio::test]
async fn metrics_render_get_unverified_and_control_plane_counters() {
    use std::sync::atomic::Ordering;

    use ravel_object_store::conformance::{BucketControlPlane, BucketProtectionParams};
    use ravel_object_store::instrument::ControlPlaneMetricsSnapshot;

    let metrics: Arc<StoreMetrics> = Arc::default();
    for _ in 0..4 {
        metrics.record_get_unverified();
    }
    metrics.record_list_unaddressable(7);

    let (endpoint, served, served_bytes) = spawn_fake_bucket().await;
    s3_store_on(endpoint, &metrics)
        .bucket_protection_report(&BucketProtectionParams::default())
        .await;
    assert_eq!(served.load(Ordering::Relaxed), 3);
    assert_eq!(served_bytes.load(Ordering::Relaxed), 568);

    let closed_base = format!("http://{}", refused_addr::refused_addr());
    s3_store_on(closed_base, &metrics)
        .bucket_protection_report(&BucketProtectionParams::default())
        .await;

    assert_eq!(
        metrics.control_plane(),
        ControlPlaneMetricsSnapshot {
            requests: 6,
            calls: 3,
            response_bytes: 568,
        }
    );

    let running =
        start_test_server_with_store_metrics(Mode::Query, u64::MAX, false, None, metrics).await;
    let body = scrape(&running).await;
    running.shutdown().await.expect("graceful shutdown");

    for (name, value) in [
        ("ravel_store_get_unverified_total", 4),
        ("ravel_store_list_unaddressable_total", 7),
        ("ravel_store_control_plane_requests_total", 6),
        ("ravel_store_control_plane_calls_total", 3),
        ("ravel_store_control_plane_response_bytes_total", 568),
    ] {
        assert_eq!(
            body.matches(&format!("# TYPE {name} counter\n")).count(),
            1,
            "{name} TYPE line:\n{body}"
        );
        assert_eq!(
            mode_only_samples(&body, name),
            vec![format!("{name}{{mode=\"query\"}} {value}")],
            "{name} sample:\n{body}"
        );
    }
    assert!(
        !body
            .lines()
            .any(|line| line.contains("control_plane") && line.contains("op=\"")),
        "no control-plane series under an op label:\n{body}"
    );
}

/// ADR-0873's three observability families on a live `/metrics` scrape.
///
/// The per-carrier drop tally renders in every mode: its four carriers are
/// read by four different subsystems, and `compaction-part` is observed in
/// exactly the mode that compacts, so gating it on folding would hide a
/// defect signal where it is most likely to appear. The fold stamp-coverage
/// pair renders where a fold can run AT ALL, by either route
/// (`ServerConfig::folds_in_process`): the scheduled task, spawned in
/// `Mode::Maintain` and `Mode::All` and only when `--disable-fold` is absent,
/// or the on-demand `POST /api/v1/admin/fold` route, mounted in `all` and
/// `query` whatever `--disable-fold` says. So `--mode all --disable-fold`
/// renders the pair (an operator can still fold it, and that fold moves the
/// totals), while every `gateway` process and `--mode maintain
/// --disable-fold` omit it: they can fold by neither route.
///
/// Each family is counted, not merely tested for presence: a family emitted
/// twice is a duplicate series a scrape rejects, and a duplicate reads the
/// same as a single one to `contains`.
#[tokio::test]
async fn metrics_declared_stats_families_render_once_where_the_fold_runs() {
    for (mode, mode_label, fold_enabled, expect_fold) in [
        (Mode::All, "all", true, true),
        // The on-demand route is mounted here, so this process can fold.
        (Mode::All, "all", false, true),
        // Gateway runs no scheduled fold and mounts no on-demand route, so
        // `--disable-fold` changes nothing: it can fold by neither route
        // either way.
        (Mode::Gateway, "gateway", true, false),
        (Mode::Gateway, "gateway", false, false),
        (Mode::Query, "query", true, true),
        (Mode::Query, "query", false, true),
        // Maintain runs the scheduled fold over the units it owns, and has no
        // on-demand route, so `--disable-fold` is what decides it here.
        (Mode::Maintain, "maintain", true, true),
        (Mode::Maintain, "maintain", false, false),
    ] {
        let running = start_test_server(mode, u64::MAX, fold_enabled).await;
        let base = format!("http://{}", running.http_addr);
        let client = reqwest::Client::new();

        let body = client
            .get(format!("{base}/metrics"))
            .send()
            .await
            .expect("metrics request completes")
            .text()
            .await
            .expect("metrics body is text");

        assert_eq!(
            body.matches("# TYPE ravel_declared_stats_drops_observed_total counter")
                .count(),
            1,
            "mode {mode:?} must declare the drop tally exactly once:\n{body}"
        );
        for carrier in [
            "commit-record",
            "compaction-part",
            "snapshot-entry",
            "cstat",
        ] {
            assert_eq!(
                body.matches(&format!(
                    "ravel_declared_stats_drops_observed_total{{mode=\"{mode_label}\",carrier=\"{carrier}\"}} "
                ))
                .count(),
                1,
                "mode {mode:?} must render the {carrier} drop series exactly once:\n{body}"
            );
        }

        for family in [
            "ravel_catalog_fold_stamped_records_total",
            "ravel_catalog_fold_stamped_entries_total",
        ] {
            assert_eq!(
                body.matches(&format!("# TYPE {family} counter")).count(),
                usize::from(expect_fold),
                "mode {mode:?} fold_enabled={fold_enabled} family {family} header \
                 count should be {}:\n{body}",
                usize::from(expect_fold)
            );
            assert_eq!(
                body.matches(&format!("{family}{{mode=\"{mode_label}\"}} "))
                    .count(),
                usize::from(expect_fold),
                "mode {mode:?} fold_enabled={fold_enabled} family {family} sample \
                 count should be {}:\n{body}",
                usize::from(expect_fold)
            );
        }

        running.shutdown().await.expect("graceful shutdown");
    }
}

/// ADR-1170 decision 4: the three process memory budget gauges must render
/// with real values read from the same `MemoryBudget` the server was started
/// with, not zeroed placeholders. `component="fetch"` reads `0` because the
/// server is idle: no fetch reservation is held when the body is scraped.
#[tokio::test]
async fn metrics_memory_budget_family_reflects_configured_budget() {
    const BUDGET_BYTES: u64 = 123_456_789;
    let running = start_test_server(Mode::All, BUDGET_BYTES, false).await;
    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();

    let body = client
        .get(format!("{base}/metrics"))
        .send()
        .await
        .expect("metrics request completes")
        .text()
        .await
        .expect("metrics body is text");

    assert!(
        body.contains(&format!(
            "ravel_memory_budget_bytes{{mode=\"all\"}} {BUDGET_BYTES}"
        )),
        "metrics body missing budget gauge at the configured value:\n{body}"
    );
    assert!(
        body.contains("ravel_memory_reserved_bytes{mode=\"all\",component=\"sql\"} 0"),
        "metrics body missing sql reserved gauge:\n{body}"
    );
    assert!(
        body.contains("ravel_memory_reserved_bytes{mode=\"all\",component=\"fetch\"} 0"),
        "metrics body missing fetch reserved gauge (must be 0 while no fetch is in flight):\n{body}"
    );
    assert!(
        body.contains("ravel_memory_handoff_overlap_bytes{mode=\"all\"} 0"),
        "metrics body missing handoff overlap gauge:\n{body}"
    );

    running.shutdown().await.expect("graceful shutdown");
}

/// ADR-1702 decision 11: a scrape in every mode carries each CPU gate and
/// tokio runtime family exactly once, with the permit counts the server was
/// started with (`start_test_server` sets read 3, write 2). Counted rather
/// than tested with `contains`, so a family rendered twice fails too.
#[tokio::test]
async fn metrics_render_cpu_gate_and_runtime_families_once() {
    for (mode, mode_label) in [
        (Mode::All, "all"),
        (Mode::Gateway, "gateway"),
        (Mode::Query, "query"),
        (Mode::Maintain, "maintain"),
    ] {
        let running = start_test_server(mode, u64::MAX, false).await;
        let base = format!("http://{}", running.http_addr);
        let body = reqwest::Client::new()
            .get(format!("{base}/metrics"))
            .send()
            .await
            .expect("metrics request completes")
            .text()
            .await
            .expect("metrics body is text");

        for (family, kind) in [
            ("ravel_cpu_gate_permits", "gauge"),
            ("ravel_cpu_gate_running", "gauge"),
            ("ravel_cpu_gate_queued", "gauge"),
            ("ravel_cpu_gate_wait_seconds", "summary"),
            ("ravel_cpu_gate_run_seconds", "summary"),
            ("ravel_cpu_gate_abandoned_total", "counter"),
            ("ravel_cpu_gate_jobs_total", "counter"),
            ("ravel_cpu_gate_inline_total", "counter"),
            ("ravel_cpu_gate_handoff_seconds", "summary"),
            ("ravel_cpu_gate_return_seconds", "summary"),
            ("ravel_runtime_workers", "gauge"),
            ("ravel_runtime_alive_tasks", "gauge"),
            ("ravel_runtime_global_queue_depth", "gauge"),
            ("ravel_runtime_worker_busy_seconds_total", "counter"),
        ] {
            let header = format!("# TYPE {family} {kind}\n");
            assert_eq!(
                body.matches(&header).count(),
                1,
                "mode {mode:?}: {header:?} must appear exactly once:\n{body}"
            );
        }
        for (gate, permits) in [("read", 3), ("write", 2)] {
            let line = format!(
                "ravel_cpu_gate_permits{{mode=\"{mode_label}\",gate=\"{gate}\"}} {permits}"
            );
            assert_eq!(
                body.lines().filter(|rendered| *rendered == line).count(),
                1,
                "mode {mode:?}: {line:?} must render exactly once:\n{body}"
            );
        }
        let workers_line = body
            .lines()
            .find(|line| line.starts_with("ravel_runtime_workers{"))
            .expect("runtime workers sample");
        let workers: usize = workers_line
            .rsplit(' ')
            .next()
            .and_then(|value| value.parse().ok())
            .expect("runtime workers value");
        assert!(workers >= 1, "the scraping runtime has at least one worker");
        assert_eq!(
            body.lines()
                .filter(|line| line.starts_with("ravel_runtime_worker_busy_seconds_total{"))
                .count(),
            workers,
            "one busy sample per runtime worker"
        );

        running.shutdown().await.expect("graceful shutdown");
    }
}

/// `ravel_auth_subject_dropped_total` (ADR-3541 decision 3) renders one HELP
/// line, one TYPE line and one sample per (source, reason) pair in every mode
/// that serves routes behind the auth resolver, zeros included, and carries a
/// recorded drop as its exact count. The first scrape runs before any drop,
/// so the family is present from start. Maintain serves no such route and
/// renders no family. Nothing else in this binary records a subject drop, so
/// every figure is exact. Flip to watch it fail: render the family only once
/// a count is nonzero in `render_auth_subject_family`, or drop the
/// `Label::AuthSubjectDropReason` label from its sample.
#[tokio::test]
async fn auth_subject_dropped_family_renders_each_source_and_reason_once() {
    use ravel_tenant_resolve::{SubjectDropReason, SubjectSource};

    let running = start_test_server(Mode::All, u64::MAX, false).await;
    assert_auth_subject_family(&scrape(&running).await, "all", 0);
    running.shutdown().await.expect("graceful shutdown");

    for _ in 0..3 {
        ravel_server::tenant::subject_drop_counters()
            .record(SubjectSource::Mtls, SubjectDropReason::TooLong);
    }
    for (mode, mode_label) in [
        (Mode::All, "all"),
        (Mode::Gateway, "gateway"),
        (Mode::Query, "query"),
    ] {
        let running = start_test_server(mode, u64::MAX, false).await;
        assert_auth_subject_family(&scrape(&running).await, mode_label, 3);
        running.shutdown().await.expect("graceful shutdown");
    }

    let running = start_test_server(Mode::Maintain, u64::MAX, false).await;
    let body = scrape(&running).await;
    assert!(
        !body.contains(AUTH_SUBJECT_DROPPED),
        "maintain renders no family:\n{body}"
    );
    running.shutdown().await.expect("graceful shutdown");
}

const AUTH_SUBJECT_DROPPED: &str = "ravel_auth_subject_dropped_total";

/// Asserts `body` holds the subject-drop family's HELP and TYPE lines once
/// and exactly one sample per (source, reason) pair, each 0 except
/// `(mtls, too_long)`, which is `mtls_too_long`.
fn assert_auth_subject_family(body: &str, mode_label: &str, mtls_too_long: u64) {
    let family = AUTH_SUBJECT_DROPPED;
    assert_eq!(
        body.matches(&format!("# HELP {family} ")).count(),
        1,
        "mode {mode_label}: one HELP line:\n{body}"
    );
    assert_eq!(
        body.matches(&format!("# TYPE {family} counter\n")).count(),
        1,
        "mode {mode_label}: one TYPE line:\n{body}"
    );
    let mut expected = 0;
    for source in ["static_token", "oidc", "mtls"] {
        for reason in ["missing", "not_string", "empty", "too_long", "charset"] {
            let count = if (source, reason) == ("mtls", "too_long") {
                mtls_too_long
            } else {
                0
            };
            let line = format!(
                "{family}{{mode=\"{mode_label}\",source=\"{source}\",reason=\"{reason}\"}} {count}"
            );
            assert_eq!(
                body.lines().filter(|rendered| *rendered == line).count(),
                1,
                "mode {mode_label}: {line:?} must render exactly once:\n{body}"
            );
            expected += 1;
        }
    }
    assert_eq!(
        body.lines()
            .filter(|line| line.starts_with(&format!("{family}{{")))
            .count(),
        expected,
        "mode {mode_label}: one sample per pair and no others"
    );
}

/// Scrapes `/metrics` once and returns the body.
async fn scrape(running: &ravel_server::Running) -> String {
    reqwest::Client::new()
        .get(format!("http://{}/metrics", running.http_addr))
        .send()
        .await
        .expect("metrics request completes")
        .text()
        .await
        .expect("metrics body is text")
}

/// Asserts `ravel_health_heartbeat_age_seconds` renders exactly once and that
/// its value is under one heartbeat interval plus one more tick: an idle main
/// runtime beats every [`HEARTBEAT_INTERVAL`], so a larger age means the
/// heartbeat task is not running.
fn assert_heartbeat_age_rendered(body: &str, context: &str) {
    let header = "# TYPE ravel_health_heartbeat_age_seconds gauge\n";
    assert_eq!(
        body.matches(header).count(),
        1,
        "{context}: {header:?} must appear exactly once:\n{body}"
    );
    let samples: Vec<&str> = body
        .lines()
        .filter(|line| line.starts_with("ravel_health_heartbeat_age_seconds{"))
        .collect();
    assert_eq!(samples.len(), 1, "{context}: one sample:\n{body}");
    let age: f64 = samples[0]
        .rsplit(' ')
        .next()
        .and_then(|value| value.parse().ok())
        .expect("heartbeat age value");
    let bound = (HEARTBEAT_INTERVAL * 2).as_secs_f64();
    assert!(
        (0.0..bound).contains(&age),
        "{context}: heartbeat age {age} s on an idle server, want under {bound} s"
    );
}

/// ADR-1702 decision 11: the heartbeat age renders in every mode without
/// `--listen-health`, from the heartbeat `start` builds and beats itself.
#[tokio::test]
async fn metrics_render_heartbeat_age_without_listen_health() {
    for mode in [Mode::All, Mode::Gateway, Mode::Query, Mode::Maintain] {
        let running = start_test_server(mode, u64::MAX, false).await;
        let body = scrape(&running).await;
        assert_heartbeat_age_rendered(&body, &format!("mode {mode:?}"));
        running.shutdown().await.expect("graceful shutdown");
    }
}

/// `start` must run the heartbeat task, not only build the heartbeat: a
/// heartbeat is stamped at construction, so a first scrape reads a small age
/// whether or not anything beats it. The second scrape comes after a real
/// wait past the bound, which only a running task keeps the age under. The
/// wait is on the wall clock because `start` beats a `SystemClock` heartbeat
/// the test cannot step.
#[tokio::test]
async fn metrics_heartbeat_age_stays_bounded_while_start_beats() {
    let running = start_test_server(Mode::All, u64::MAX, false).await;
    assert_heartbeat_age_rendered(&scrape(&running).await, "first scrape");
    tokio::time::sleep(HEARTBEAT_INTERVAL * 5 / 2).await;
    assert_heartbeat_age_rendered(
        &scrape(&running).await,
        "scrape 2.5 heartbeat intervals later",
    );
    running.shutdown().await.expect("graceful shutdown");
}

/// A clock that moves only when the test sets it.
struct SteppedClock(std::sync::atomic::AtomicI64);

impl ravel_ingest::Clock for SteppedClock {
    fn now_ns(&self) -> i64 {
        self.0.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// `start_with_heartbeat` must render the caller's heartbeat, the same one
/// the health listener reads, and leave the listener's verdict on it alone.
/// The heartbeat is never spawned, so only the stepped clock moves its age:
/// at 45 s `/metrics` reads exactly 45, `/readyz` (30 s bound) fails and
/// `/healthz` (60 s bound) still passes.
#[tokio::test]
async fn metrics_and_health_listener_read_the_same_heartbeat() {
    const BASE_NS: i64 = 1_800_000_000_000_000_000;
    let clock = Arc::new(SteppedClock(std::sync::atomic::AtomicI64::new(BASE_NS)));
    let heartbeat = Heartbeat::new(clock.clone());
    let listener = HealthListener::bind(
        "127.0.0.1:0".parse().expect("valid loopback addr"),
        heartbeat.clone(),
    )
    .expect("health listener binds");
    let running = start_test_server_with(Mode::All, u64::MAX, false, Some(heartbeat)).await;
    listener.attach_readiness(running.readiness());
    let health = |route: &str| format!("http://{}{route}", listener.local_addr());
    let client = reqwest::Client::new();
    let status = |url: String| {
        let client = client.clone();
        async move {
            client
                .get(url)
                .send()
                .await
                .expect("health listener request completes")
                .status()
                .as_u16()
        }
    };

    assert_eq!(
        status(health("/readyz")).await,
        200,
        "/readyz at heartbeat age 0 s, so a later 503 is the heartbeat's"
    );

    clock.0.store(
        BASE_NS + 45 * 1_000_000_000,
        std::sync::atomic::Ordering::SeqCst,
    );
    let body = scrape(&running).await;
    let samples: Vec<&str> = body
        .lines()
        .filter(|line| line.starts_with("ravel_health_heartbeat_age_seconds{"))
        .collect();
    assert_eq!(
        samples,
        ["ravel_health_heartbeat_age_seconds{mode=\"all\"} 45"],
        "/metrics must read the heartbeat passed to start_with_heartbeat:\n{body}"
    );
    assert_eq!(status(health("/readyz")).await, 503, "/readyz at 45 s");
    assert_eq!(status(health("/healthz")).await, 200, "/healthz at 45 s");

    running.shutdown().await.expect("graceful shutdown");
    tokio::task::spawn_blocking(move || listener.shutdown())
        .await
        .expect("health listener shutdown task")
        .expect("health listener stops");
}

/// With `--listen-health`, `main` builds the heartbeat, spawns its task and
/// binds the listener before `start_with_heartbeat`; `/metrics` renders the
/// age of that same heartbeat, once.
#[tokio::test]
async fn metrics_render_heartbeat_age_with_listen_health() {
    for mode in [Mode::All, Mode::Gateway, Mode::Query, Mode::Maintain] {
        let heartbeat = Heartbeat::new(Arc::new(ravel_ingest::SystemClock));
        let heartbeat_task = heartbeat.spawn();
        let listener = HealthListener::bind(
            "127.0.0.1:0".parse().expect("valid loopback addr"),
            heartbeat.clone(),
        )
        .expect("health listener binds");
        let running = start_test_server_with(mode, u64::MAX, false, Some(heartbeat)).await;
        listener.attach_readiness(running.readiness());

        let body = scrape(&running).await;
        assert_heartbeat_age_rendered(&body, &format!("mode {mode:?} with --listen-health"));

        running.shutdown().await.expect("graceful shutdown");
        heartbeat_task.abort();
        tokio::task::spawn_blocking(move || listener.shutdown())
            .await
            .expect("health listener shutdown task")
            .expect("health listener stops");
    }
}

// --- ADR-0051 section 6: the /metrics admission family ---

use std::time::{SystemTime, UNIX_EPOCH};

use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value::Value as AnyValueVariant;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue};
use opentelemetry_proto::tonic::metrics::v1::metric::Data as MetricData;
use opentelemetry_proto::tonic::metrics::v1::number_data_point::Value as NumberValue;
use opentelemetry_proto::tonic::metrics::v1::{
    Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use prost::Message;
use ravel_ingest::{AdmissionLimits, CountLimit, RateLimit};
use ravel_server::LimitsConfig;

/// One admission scenario: a distinct tenant, its bearer token, the limit
/// override that shapes what its request hits, and the rejection reason (if
/// any) that override forces onto the `/metrics` admission family.
struct Scenario {
    tenant: &'static str,
    token: &'static str,
    limits: AdmissionLimits,
    /// Distinct series in the one request this tenant sends. More than
    /// `max_active_series` forces per-series cap rejections; a fresh-series
    /// count over the creation-rate burst forces a whole-request rejection.
    series: usize,
    /// The `reason` label this scenario must produce, or `None` for the
    /// clean-admit tenant.
    expect_reason: Option<&'static str>,
}

/// Four tenants, one per admission outcome: a clean admit plus each of the
/// three rejection reasons the admission counters distinguish (byte_rate,
/// series_rate, series_cap). Every non-overridden limit stays at this
/// service's generous shipped defaults so exactly the intended layer fires.
fn admission_scenarios() -> Vec<Scenario> {
    let tight = |per_sec, burst| RateLimit::Bounded { per_sec, burst };
    vec![
        Scenario {
            tenant: "adm-admit",
            token: "tok-admit",
            limits: AdmissionLimits::default(),
            series: 2,
            expect_reason: None,
        },
        Scenario {
            tenant: "adm-cap",
            token: "tok-cap",
            limits: AdmissionLimits {
                max_active_series: CountLimit::Bounded(1),
                ..AdmissionLimits::default()
            },
            series: 4,
            expect_reason: Some("series_cap"),
        },
        Scenario {
            tenant: "adm-byte",
            token: "tok-byte",
            limits: AdmissionLimits {
                ingest_byte_rate: tight(1, 1),
                ..AdmissionLimits::default()
            },
            series: 2,
            expect_reason: Some("byte_rate"),
        },
        Scenario {
            tenant: "adm-srate",
            token: "tok-srate",
            limits: AdmissionLimits {
                series_creation_rate: tight(1, 1),
                ..AdmissionLimits::default()
            },
            series: 4,
            expect_reason: Some("series_rate"),
        },
    ]
}

fn admission_now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before epoch")
        .as_nanos() as i64
}

/// An `ExportMetricsServiceRequest` with `count` distinct series (distinct
/// `__name__`), each one gauge point, mirroring `admission_e2e.rs`.
fn export_request(count: usize, ts_ns: i64) -> ExportMetricsServiceRequest {
    let metrics = (0..count)
        .map(|i| Metric {
            name: format!("adm_series_{i}"),
            data: Some(MetricData::Gauge(Gauge {
                data_points: vec![NumberDataPoint {
                    time_unix_nano: ts_ns as u64,
                    value: Some(NumberValue::AsDouble(1.0)),
                    ..Default::default()
                }],
            })),
            ..Default::default()
        })
        .collect();
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: Some(Resource {
                attributes: vec![KeyValue {
                    key: "service.name".to_string(),
                    value: Some(AnyValue {
                        value: Some(AnyValueVariant::StringValue("adm".to_string())),
                    }),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            scope_metrics: vec![ScopeMetrics {
                metrics,
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
}

/// Starts a server in `Mode::All` with every scenario's tenant token and
/// per-tenant limit override installed, and `--metrics-tenant-labels` set to
/// `tenant_labels`.
async fn start_admission_server(tenant_labels: bool) -> ravel_server::Running {
    let scenarios = admission_scenarios();
    let mut tokens = HashMap::new();
    let mut tenants = HashMap::new();
    for s in &scenarios {
        tokens.insert(s.token.to_string(), TenantId::new(s.tenant));
        tenants.insert(TenantId::new(s.tenant), s.limits);
    }
    let tenant_resolver = ravel_server::tenant::build_resolver(tokens, false);
    let store = Arc::new(MemoryStore::new());
    let config = ServerConfig {
        emit_declared_stat_aggregates: true,
        audit_pipeline: Default::default(),
        audit_text: Default::default(),
        query_budgets: Default::default(),
        max_inflight_flushes: 1,
        max_inflight_flushes_per_tenant: None,
        flush_object_backstop_multiple: 4,
        max_queued_flushes: 8,
        adaptive_flush_delay: false,
        max_flush_delay: std::time::Duration::from_secs(2),
        max_flush_delay_idle: std::time::Duration::from_secs(40),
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
        metrics_tenant_labels: tenant_labels,
        deployment_key: None,
        gc: ravel_maintain::GcConfigValues::maintain_defaults(),
        query_deadline: ravel_query::EngineConfig::default().deadline,
        store_probe_interval: ravel_server::store_probe::DEFAULT_STORE_PROBE_INTERVAL,
        admission_reconcile_interval: ravel_ingest::DEFAULT_ADMISSION_RECONCILE_INTERVAL,
        query_concurrency_limit: ravel_query::QueryConcurrencyLimit::Unlimited,
        max_s3_requests: ravel_query::EngineConfig::default().max_s3_requests,
        scrub_period: std::time::Duration::from_secs(7 * 86_400),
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
        idle_tenant_state_ttl: std::time::Duration::from_secs(3600),
        distrib: None,
        remote_clusters: Vec::new(),
        shutdown_timeout: ravel_server::DEFAULT_SHUTDOWN_TIMEOUT,
        drain_settle_interval: std::time::Duration::ZERO,
        ingest_concurrency_limit: ravel_server::ingest_concurrency::IngestConcurrencyLimit::Bounded(
            1024,
        ),
        max_ingest_lag: ravel_server::DEFAULT_MAX_INGEST_LAG,
        limits: LimitsConfig {
            defaults: ravel_server::config::limits::shipped_defaults(),
            tenants,
            ..LimitsConfig::default()
        },
        strict_flush_policy: ravel_server::config::StrictFlushPolicy::Aged,
        default_ingest_mode: ravel_server::config::DefaultIngestMode::Buffered,
    };
    ravel_server::start(
        config,
        store.clone(),
        store.clone(),
        Arc::new(StoreMetrics::default()),
        None,
    )
    .await
    .expect("server starts")
}

/// Drives every scenario's one export request against `base`, generating the
/// admission activity the `/metrics` family then reports.
async fn drive_admission_activity(base: &str) {
    let client = reqwest::Client::new();
    for s in admission_scenarios() {
        let request = export_request(s.series, admission_now_ns());
        client
            .post(format!("{base}/v1/metrics"))
            .header("x-ravel-ingest-mode", "strict")
            .header("authorization", format!("Bearer {}", s.token))
            .header("content-type", "application/x-protobuf")
            .body(request.encode_to_vec())
            .send()
            .await
            .expect("export request completes");
    }
}

/// Distinct `tenant_hash` label values across every `ravel_admission_*`
/// sample line in an exposition body.
fn admission_tenant_hashes(body: &str) -> std::collections::HashSet<String> {
    let mut out = std::collections::HashSet::new();
    for line in body.lines() {
        if !line.starts_with("ravel_admission_") {
            continue;
        }
        let Some(brace) = line.find('{') else {
            continue;
        };
        let close = line.find('}').expect("closed label block");
        for pair in line[brace + 1..close].split(',') {
            if let Some(value) = pair.strip_prefix("tenant_hash=\"") {
                out.insert(value.trim_end_matches('"').to_string());
            }
        }
    }
    out
}

/// The acceptance test for per-tenant admission labels (ADR-0051 section 6). N tenants each
/// generate admission activity (one admitted, three rejected by distinct
/// reasons). Scraped with `--metrics-tenant-labels` off, every
/// `ravel_admission_*` series collapses to `tenant_hash="other"`, so the
/// exposition's cardinality does not grow with tenant count. Scraped with it
/// on, N distinct real `tenant_hash` values appear, and all three rejection
/// reasons are present and distinguishable.
#[tokio::test]
async fn admission_family_tenant_labels_bounded() {
    let scenarios = admission_scenarios();
    let tenant_count = scenarios.len();
    let expected_hashes: std::collections::HashSet<String> = scenarios
        .iter()
        .map(|s| TenantId::new(s.tenant).hash().to_hex())
        .collect();
    let expected_reasons: Vec<&str> = scenarios.iter().filter_map(|s| s.expect_reason).collect();
    let client = reqwest::Client::new();

    // --- Flag off: everything folds to tenant_hash="other". ---
    let running = start_admission_server(false).await;
    let base = format!("http://{}", running.http_addr);
    drive_admission_activity(&base).await;
    let body_off = client
        .get(format!("{base}/metrics"))
        .send()
        .await
        .expect("metrics request completes")
        .text()
        .await
        .expect("metrics body is text");
    running.shutdown().await.expect("graceful shutdown");

    let hashes_off = admission_tenant_hashes(&body_off);
    assert_eq!(
        hashes_off,
        std::collections::HashSet::from(["other".to_string()]),
        "with --metrics-tenant-labels off, {tenant_count} tenants must collapse to exactly \
         tenant_hash=\"other\", so /metrics cardinality never grows with tenant count:\n{body_off}"
    );
    // Even folded, the admission family itself must be present and populated.
    assert!(
        body_off.contains("ravel_admission_admitted_total{"),
        "the admission family must render even when folded:\n{body_off}"
    );

    // --- Flag on: each tenant keeps its own hash; all reasons distinguishable. ---
    let running = start_admission_server(true).await;
    let base = format!("http://{}", running.http_addr);
    drive_admission_activity(&base).await;
    let body_on = client
        .get(format!("{base}/metrics"))
        .send()
        .await
        .expect("metrics request completes")
        .text()
        .await
        .expect("metrics body is text");
    running.shutdown().await.expect("graceful shutdown");

    let hashes_on = admission_tenant_hashes(&body_on);
    assert_eq!(
        hashes_on.len(),
        tenant_count,
        "with --metrics-tenant-labels on, exactly {tenant_count} distinct tenant hashes must \
         appear (one per active tenant), got {hashes_on:?}:\n{body_on}"
    );
    assert_eq!(
        hashes_on, expected_hashes,
        "the rendered hashes must be exactly the active tenants' real hashes, not \"other\":\n\
         {body_on}"
    );
    assert!(
        !hashes_on.contains("other"),
        "no tenant may fold to \"other\" with labels on:\n{body_on}"
    );

    // Each rejection reason is exercised and distinguishable by its own series.
    for reason in expected_reasons {
        assert!(
            body_on.contains(&format!("reason=\"{reason}\"}}"))
                && body_on
                    .lines()
                    .any(|l| l.starts_with("ravel_admission_rejected_total")
                        && l.contains(&format!("reason=\"{reason}\""))
                        && l.rsplit(' ').next().is_some_and(|v| v != "0")),
            "rejection reason {reason:?} must appear with a nonzero count:\n{body_on}"
        );
    }
}

// --- ADR-0076 decision 2 / #146: the /metrics PUT attribution family ---

const ATTR_CONFIGURED_TENANT: &str = "attr-configured";
const ATTR_CONFIGURED_TOKEN: &str = "attr-configured-token";
const ATTR_OTHER_TENANT: &str = "attr-unconfigured";
const ATTR_OTHER_TOKEN: &str = "attr-unconfigured-token";

/// Starts a server in `Mode::All` with both attribution-test tenants' tokens
/// installed and `--metrics-tenant-labels` on, but only
/// `ATTR_CONFIGURED_TENANT` present in `limits.tenants` -- the allowlist the
/// attribution family folds against, the same set and gate
/// `query_accounting` uses.
async fn start_attribution_server() -> ravel_server::Running {
    let mut tokens = HashMap::new();
    tokens.insert(
        ATTR_CONFIGURED_TOKEN.to_string(),
        TenantId::new(ATTR_CONFIGURED_TENANT),
    );
    tokens.insert(
        ATTR_OTHER_TOKEN.to_string(),
        TenantId::new(ATTR_OTHER_TENANT),
    );
    let mut tenants = HashMap::new();
    tenants.insert(
        TenantId::new(ATTR_CONFIGURED_TENANT),
        AdmissionLimits::default(),
    );
    let tenant_resolver = ravel_server::tenant::build_resolver(tokens, false);
    let store = Arc::new(MemoryStore::new());
    let config = ServerConfig {
        emit_declared_stat_aggregates: true,
        audit_pipeline: Default::default(),
        audit_text: Default::default(),
        query_budgets: Default::default(),
        max_inflight_flushes: 1,
        max_inflight_flushes_per_tenant: None,
        flush_object_backstop_multiple: 4,
        max_queued_flushes: 8,
        adaptive_flush_delay: false,
        max_flush_delay: std::time::Duration::from_secs(2),
        max_flush_delay_idle: std::time::Duration::from_secs(40),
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
        metrics_tenant_labels: true,
        deployment_key: None,
        gc: ravel_maintain::GcConfigValues::maintain_defaults(),
        query_deadline: ravel_query::EngineConfig::default().deadline,
        store_probe_interval: ravel_server::store_probe::DEFAULT_STORE_PROBE_INTERVAL,
        admission_reconcile_interval: ravel_ingest::DEFAULT_ADMISSION_RECONCILE_INTERVAL,
        query_concurrency_limit: ravel_query::QueryConcurrencyLimit::Unlimited,
        max_s3_requests: ravel_query::EngineConfig::default().max_s3_requests,
        scrub_period: std::time::Duration::from_secs(7 * 86_400),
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
        idle_tenant_state_ttl: std::time::Duration::from_secs(3600),
        distrib: None,
        remote_clusters: Vec::new(),
        shutdown_timeout: ravel_server::DEFAULT_SHUTDOWN_TIMEOUT,
        drain_settle_interval: std::time::Duration::ZERO,
        ingest_concurrency_limit: ravel_server::ingest_concurrency::IngestConcurrencyLimit::Bounded(
            1024,
        ),
        max_ingest_lag: ravel_server::DEFAULT_MAX_INGEST_LAG,
        limits: LimitsConfig {
            defaults: ravel_server::config::limits::shipped_defaults(),
            tenants,
            ..LimitsConfig::default()
        },
        strict_flush_policy: ravel_server::config::StrictFlushPolicy::Aged,
        default_ingest_mode: ravel_server::config::DefaultIngestMode::Buffered,
    };
    ravel_server::start(
        config,
        store.clone(),
        store.clone(),
        Arc::new(StoreMetrics::default()),
        None,
    )
    .await
    .expect("server starts")
}

/// Drives one clean-admit metrics export per attribution tenant. Strict mode
/// (the request sends `x-ravel-ingest-mode: strict`) blocks the response until
/// the flush's commit-token ack, so a completed POST already guarantees
/// `record_flush` -- and therefore this tenant's `TenantPutAttribution` entry
/// -- has fired; no sleep or poll is needed to observe it on the next scrape.
async fn drive_attribution_activity(base: &str) {
    let client = reqwest::Client::new();
    for token in [ATTR_CONFIGURED_TOKEN, ATTR_OTHER_TOKEN] {
        let request = export_request(2, admission_now_ns());
        let response = client
            .post(format!("{base}/v1/metrics"))
            .header("x-ravel-ingest-mode", "strict")
            .header("authorization", format!("Bearer {token}"))
            .header("content-type", "application/x-protobuf")
            .body(request.encode_to_vec())
            .send()
            .await
            .expect("export request completes");
        assert_eq!(
            response.status(),
            200,
            "clean-admit attribution scenario must be admitted, not rejected"
        );
    }
}

/// Distinct `tenant_hash` label values across every
/// `ravel_ingest_attribution_puts_total` sample line for `signal="metrics"`.
fn attribution_tenant_hashes(body: &str) -> std::collections::HashSet<String> {
    let mut out = std::collections::HashSet::new();
    for line in body.lines() {
        if !line.starts_with("ravel_ingest_attribution_puts_total{") {
            continue;
        }
        if !line.contains("signal=\"metrics\"") {
            continue;
        }
        let brace = line.find('{').expect("attribution sample carries labels");
        let close = line.find('}').expect("closed label block");
        for pair in line[brace + 1..close].split(',') {
            if let Some(value) = pair.strip_prefix("tenant_hash=\"") {
                out.insert(value.trim_end_matches('"').to_string());
            }
        }
    }
    out
}

/// The soundness test for ADR-0076 decision 2 / #146: a tenant outside the
/// `--metrics-tenant-labels` allowlist must never get its own `tenant_hash`
/// series on the per-tenant PUT attribution family, no matter how much ingest
/// traffic it drives through the real router -- it must fold into
/// `tenant_hash="other"`, the same bounded-cardinality contract
/// `query_accounting` and the admission family already hold on this
/// unauthenticated route. This is written to fail against a naive
/// unbounded-label implementation: an `attribution_rows` that always keeps
/// `Some(entry.tenant)` regardless of `allowlist` would render
/// `ATTR_OTHER_TENANT`'s real hash here instead of folding it, and the
/// "no unlisted hash" assertion below would catch it.
#[tokio::test]
async fn attribution_family_folds_unconfigured_tenant_to_other() {
    let running = start_attribution_server().await;
    let base = format!("http://{}", running.http_addr);
    drive_attribution_activity(&base).await;

    let client = reqwest::Client::new();
    let body = client
        .get(format!("{base}/metrics"))
        .send()
        .await
        .expect("metrics request completes")
        .text()
        .await
        .expect("metrics body is text");
    running.shutdown().await.expect("graceful shutdown");

    assert!(
        body.contains("ravel_ingest_attribution_puts_total{"),
        "attribution family must be present once ingest has flushed:\n{body}"
    );

    let hashes = attribution_tenant_hashes(&body);
    let configured_hash = TenantId::new(ATTR_CONFIGURED_TENANT).hash().to_hex();
    assert!(
        hashes.contains(&configured_hash),
        "the configured tenant must render its real hash:\n{body}"
    );
    assert!(
        hashes.iter().all(|h| h == &configured_hash || h == "other"),
        "an unconfigured tenant must never get its own tenant_hash series, only fold into \
         \"other\", got {hashes:?}:\n{body}"
    );
    assert!(
        hashes.contains("other"),
        "the unconfigured tenant's traffic must actually appear folded into \"other\" -- \
         without this, the two asserts above pass vacuously if the unconfigured tenant's \
         PUTs never rendered at all, got {hashes:?}:\n{body}"
    );
}

/// The three bucket-protection gauges reach a live scrape, each declared once
/// with one sample. No test in this binary turns on
/// `--require-bucket-protection`, so each reads the flag-off value 0.
#[tokio::test]
async fn bucket_protection_gauges_render_zero_with_the_flag_off() {
    let running = start_test_server(Mode::All, u64::MAX, false).await;
    let body = scrape(&running).await;
    running.shutdown().await.expect("graceful shutdown");

    for name in [
        "ravel_bucket_protection_unknown",
        "ravel_bucket_protection_conditions_failed",
        "ravel_bucket_protection_conditions_unknown",
    ] {
        assert_eq!(
            body.matches(&format!("# TYPE {name} gauge\n")).count(),
            1,
            "{name} must be declared exactly once:\n{body}"
        );
        assert_eq!(
            mode_only_samples(&body, name),
            vec![format!("{name}{{mode=\"all\"}} 0")],
            "{name} must render one sample at 0:\n{body}"
        );
    }
}

/// Issue #1742: both new families must actually reach a live `GET /metrics`
/// scrape, not just the in-process `render()` unit tests in
/// `services/ravel-server/src/metrics.rs`. `ravel_ingest_flush_all_residue_tenants_total`
/// is checked once per ingest signal, `ravel_shutdown_drain_overrun_total`
/// once with no `signal` label (it is process-wide, not per pipeline). Counted
/// exactly, not merely `contains`, for the same reason as the queued-flush
/// test above: a family or sample emitted twice is a duplicate series a
/// scrape rejects, and `contains` cannot tell a duplicate from a single line.
///
/// This test does not drive a real residue or overrun value (that is pinned,
/// with exact distinct-per-signal numbers, by
/// `flush_all_residue_renders_distinctly_for_every_signal` in `metrics.rs`
/// and by `drain_overrun_counter_increments_exactly_once_on_a_real_overrun`
/// in `graceful_shutdown_e2e.rs`); it only proves the rendering path a real
/// scrape actually uses exposes both families at all, over HTTP, in the mode
/// where the ingest families exist.
#[tokio::test]
async fn drain_overrun_and_residue_families_render() {
    let running = start_test_server(Mode::All, u64::MAX, false).await;
    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();

    let body = client
        .get(format!("{base}/metrics"))
        .send()
        .await
        .expect("metrics request completes")
        .text()
        .await
        .expect("metrics body is text");

    assert_eq!(
        body.matches("# TYPE ravel_ingest_flush_all_residue_tenants_total counter")
            .count(),
        1,
        "residue family must be declared exactly once:\n{body}"
    );
    for signal in ["metrics", "logs", "spans"] {
        assert_eq!(
            body.matches(&format!(
                "ravel_ingest_flush_all_residue_tenants_total{{mode=\"all\",signal=\"{signal}\"}} "
            ))
            .count(),
            1,
            "residue family must render exactly one sample for signal {signal}:\n{body}"
        );
    }

    assert_eq!(
        body.matches("# TYPE ravel_shutdown_drain_overrun_total counter")
            .count(),
        1,
        "overrun family must be declared exactly once:\n{body}"
    );
    assert_eq!(
        body.matches("ravel_shutdown_drain_overrun_total{mode=\"all\"} ")
            .count(),
        1,
        "overrun family must render exactly one sample, with no signal label:\n{body}"
    );

    running.shutdown().await.expect("graceful shutdown");
}

// --- ADR-2793 decision 3: the arrival trigger's two counters ---

#[path = "support/strict_flush.rs"]
mod strict_flush;

#[path = "support/refused_addr.rs"]
mod refused_addr;

fn spawn_strict_export(
    server: &strict_flush::PolicyServer,
) -> tokio::task::JoinHandle<reqwest::Response> {
    let client = server.client.clone();
    let url = format!("{}/v1/metrics", server.base);
    tokio::spawn(async move {
        client
            .post(url)
            .header("x-ravel-ingest-mode", "strict")
            .header("authorization", format!("Bearer {}", strict_flush::TOKEN))
            .header("content-type", "application/x-protobuf")
            .body(export_request(1, admission_now_ns()).encode_to_vec())
            .send()
            .await
            .expect("export request completes")
    })
}

/// Under `--strict-flush-policy arrival`, the first write opens a flush whose
/// data PUT the gate holds, so the second write finds it in flight and
/// coalesces; the reap of the first then opens the second's arrival flush.
/// The exposition carries both counters at those exact values, not zeros.
#[tokio::test]
async fn arrival_counters_render_non_zero_values() {
    use ravel_server::config::StrictFlushPolicy;
    use strict_flush::{Signal, release_until, sample};

    let server = strict_flush::start_with(StrictFlushPolicy::Arrival, Signal::Metrics, |config| {
        config.max_inflight_flushes = 3
    })
    .await;

    let first = spawn_strict_export(&server);
    server.wait_for_data_put().await;
    let second = spawn_strict_export(&server);
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        while server.counter("ravel_ingest_arrival_coalesced_total").await < 1 {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the second write coalesces behind the held flush");

    // ADR-5567: the held flush is open on the one shard, and its row is the
    // oldest unwritten one; the other two signals have nothing.
    let held = server.scrape().await;
    for (signal, open) in [("metrics", 1), ("logs", 0), ("spans", 0)] {
        let labels = format!("{{mode=\"all\",signal=\"{signal}\"}}");
        for line in [
            format!("ravel_ingest_queued_flushes{labels} {open}"),
            format!("ravel_ingest_flush_permits{labels} 3"),
        ] {
            assert_eq!(held.matches(&format!("{line}\n")).count(), 1, "{line}");
        }
        let oldest: f64 = held
            .lines()
            .find_map(|line| {
                line.strip_prefix(&format!("ravel_ingest_unwritten_oldest_seconds{labels} "))
            })
            .expect("one age per signal")
            .parse()
            .expect("the age is a number");
        assert_eq!(oldest > 0.0, open == 1, "{signal}: {oldest}");
    }
    let shard = "ravel_ingest_shard_open_flushes{mode=\"all\",signal=\"metrics\",shard=\"0\"} 1\n";
    assert_eq!(held.matches(shard).count(), 1, "{shard}");

    let (first, second) = release_until(&server.gate, async {
        (
            first.await.expect("export task"),
            second.await.expect("export task"),
        )
    })
    .await;
    assert_eq!(first.status(), 200, "first strict export should succeed");
    assert_eq!(second.status(), 200, "second strict export should succeed");

    let body = server.scrape().await;
    for family in [
        "ravel_ingest_flushes_by_arrival_total",
        "ravel_ingest_arrival_coalesced_total",
    ] {
        assert_eq!(
            body.matches(&format!("# TYPE {family} counter")).count(),
            1,
            "{family} must be declared exactly once:\n{body}"
        );
    }
    assert_eq!(
        sample(&body, "ravel_ingest_flushes_by_arrival_total", "metrics"),
        2,
        "one arrival flush per write: the first's own, then the reap's"
    );
    assert_eq!(
        sample(&body, "ravel_ingest_arrival_coalesced_total", "metrics"),
        1,
        "the second write found the first's flush in flight"
    );
    assert_eq!(
        sample(&body, "ravel_ingest_flushes_by_age_total", "metrics"),
        0,
        "neither write waited for the age threshold"
    );

    server.shutdown().await;
}

/// Label pairs of one sample line and its value.
type StoreSample = (Vec<(String, String)>, f64);

/// Every sample of `name` on a scrape, its labels in the order rendered.
fn store_samples(body: &str, name: &str) -> Vec<StoreSample> {
    body.lines()
        .filter_map(|line| line.strip_prefix(name)?.strip_prefix('{'))
        .map(|rest| {
            let (labels, value) = rest.split_once("} ").expect("a label set and a value");
            let labels = labels
                .split(',')
                .map(|pair| {
                    let (key, value) = pair.split_once('=').expect("key=value");
                    (key.to_string(), value.trim_matches('"').to_string())
                })
                .collect();
            (labels, value.parse().expect("a numeric value"))
        })
        .collect()
}

/// `name` has one sample per operation, task and value of `split` (the label
/// after `task`, `None` for no fourth label), and no other. Each split's sum
/// over task is `total`, none of it under `unattributed`: every store handle
/// of the server carries a task (ADR-5559 decision 1).
fn assert_store_family(
    body: &str,
    name: &str,
    split: impl Fn(StoreOp) -> Vec<Option<(&'static str, String)>>,
    total: impl Fn(StoreOp, usize) -> f64,
) {
    let samples = store_samples(body, name);
    let mut expected_samples = 0;
    for op in StoreOp::ALL {
        for (i, split) in split(op).into_iter().enumerate() {
            let mut sum = 0.0;
            for task in StoreTask::ALL {
                let mut labels = vec![
                    ("mode".to_string(), "all".to_string()),
                    ("op".to_string(), op.name().to_string()),
                    ("task".to_string(), task.name().to_string()),
                ];
                labels.extend(split.clone().map(|(key, value)| (key.to_string(), value)));
                let values: Vec<f64> = samples
                    .iter()
                    .filter(|(got, _)| *got == labels)
                    .map(|(_, value)| *value)
                    .collect();
                assert_eq!(values.len(), 1, "{name} {labels:?}:\n{body}");
                if task == StoreTask::Unattributed {
                    assert_eq!(values[0], 0.0, "{name} {labels:?}");
                }
                sum += values[0];
                expected_samples += 1;
            }
            assert_eq!(sum, total(op, i), "{name} {} {split:?}", op.name());
        }
    }
    assert_eq!(
        samples.len(),
        expected_samples,
        "{name} has a series outside op, task and its split:\n{body}"
    );
}

/// The latency histogram has the series of each operation and no other, none
/// with a `task` label, and its count per operation is the sum of the rendered
/// calls over task.
fn assert_store_latency(body: &str, totals: &StoreMetricsSnapshot) {
    let bounds: Vec<String> = LATENCY_BUCKET_BOUNDS_MICROS
        .iter()
        .map(|bound| (*bound as f64 / 1e6).to_string())
        .chain(["+Inf".to_string()])
        .collect();
    let calls = store_samples(body, "ravel_store_calls_total");
    let [mut buckets, mut sums, mut counts] = [const { Vec::<StoreSample>::new() }; 3];
    for op in StoreOp::ALL {
        let labels = vec![
            ("mode".to_string(), "all".to_string()),
            ("op".to_string(), op.name().to_string()),
        ];
        let block = totals.op(op);
        let mut cumulative = 0;
        for (le, n) in bounds.iter().zip(block.latency_micros_buckets) {
            cumulative += n;
            let mut labels = labels.clone();
            labels.push(("le".to_string(), le.clone()));
            buckets.push((labels, cumulative as f64));
        }
        sums.push((labels.clone(), block.latency_nanos_total as f64 / 1e9));
        let calls_over_task = calls
            .iter()
            .filter(|(got, _)| got.contains(&labels[1]))
            .map(|(_, value)| value)
            .sum();
        counts.push((labels, calls_over_task));
    }
    for (suffix, expected) in [("bucket", buckets), ("sum", sums), ("count", counts)] {
        let name = format!("ravel_store_latency_seconds_{suffix}");
        assert_eq!(store_samples(body, &name), expected, "{name}");
    }
}

/// Every per-operation family the memory store renders, against the store's own
/// totals, by [`assert_store_family`].
fn assert_store_families(body: &str, totals: &StoreMetricsSnapshot) {
    let whole = |_: StoreOp| vec![None];
    assert_store_family(body, "ravel_store_calls_total", whole, |op, _| {
        totals.op(op).calls as f64
    });
    assert_store_family(body, "ravel_store_ok_total", whole, |op, _| {
        totals.op(op).ok as f64
    });
    assert_store_family(body, "ravel_store_bytes_total", whole, |op, _| {
        totals.op(op).bytes as f64
    });
    assert_store_family(
        body,
        "ravel_store_errors_total",
        |_| {
            StoreErrorClass::ALL
                .iter()
                .map(|class| Some(("error_kind", class.name().to_string())))
                .collect()
        },
        |op, i| totals.op(op).errors[i] as f64,
    );
    assert_store_latency(body, totals);
    // The memory store sends no HTTP request, so each of these is a zero.
    assert_store_family(
        body,
        "ravel_store_attempts_total",
        |op| {
            let kinds: &[&str] = match op {
                StoreOp::Get => &["whole", "range"],
                StoreOp::Put => &[
                    "whole",
                    "multipart_create",
                    "multipart_part",
                    "multipart_complete",
                    "multipart_abort",
                ],
                _ => &["whole"],
            };
            kinds
                .iter()
                .map(|kind| Some(("kind", kind.to_string())))
                .collect()
        },
        |op, _| totals.op(op).attempts as f64,
    );
    assert_store_family(body, "ravel_store_cancelled_total", whole, |op, _| {
        totals
            .billed
            .op(op)
            .cancelled
            .counted()
            .expect("an instrumented store counts cancelled calls") as f64
    });
}

/// A scrape and the store's totals at that scrape. Background loops share the
/// store, so the totals must read the same on both sides of it.
async fn settled_scrape(
    running: &ravel_server::Running,
    metrics: &StoreMetrics,
) -> (StoreMetricsSnapshot, String) {
    for _ in 0..50 {
        let before = metrics.snapshot();
        let body = scrape(running).await;
        if metrics.snapshot() == before {
            return (before, body);
        }
    }
    panic!("no scrape without a store call beside it");
}

/// `ravel_store_calls_total` of a scrape by (task, operation), without zeros.
fn calls_by_task(body: &str) -> BTreeMap<(String, String), u64> {
    store_samples(body, "ravel_store_calls_total")
        .into_iter()
        .filter(|(_, calls)| *calls > 0.0)
        .map(|(labels, calls)| {
            let label = |name: &str| {
                let found = labels.iter().find(|(key, _)| key == name);
                found.expect("a task and an op label").1.clone()
            };
            ((label("task"), label("op")), calls as u64)
        })
        .collect()
}

/// The object-store families on the scrape of a server that took a write and
/// answered a query over the memory store (ADR-5559 decisions 1 and 2): every
/// per-operation counter has a series per task that sums to the store's own
/// total with nothing under `unattributed`, the latency histogram has none,
/// cancelled calls are rendered, and retries and wire bytes, which the memory
/// store does not count, have no series.
#[tokio::test]
async fn store_families_split_every_total_by_task_after_a_write_and_a_query() {
    let store = Arc::new(InstrumentedStore::new(MemoryStore::new()));
    let metrics = store.metrics();
    let running = ravel_server::start(
        test_server_config(Mode::All, u64::MAX, false),
        store.clone(),
        store,
        Arc::clone(&metrics),
        None,
    )
    .await
    .expect("server starts");
    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();

    let now_ns = admission_now_ns();
    let written = client
        .post(format!("{base}/v1/metrics"))
        .header("x-ravel-ingest-mode", "strict")
        .header("authorization", format!("Bearer {TOKEN}"))
        .header("content-type", "application/x-protobuf")
        .body(export_request(1, now_ns).encode_to_vec())
        .send()
        .await
        .expect("export request completes");
    assert_eq!(written.status(), 200);
    let time_s = (now_ns / 1_000_000_000 + 1).to_string();
    let answered: serde_json::Value = client
        .get(format!("{base}/api/v1/query"))
        .header("authorization", format!("Bearer {TOKEN}"))
        .query(&[("query", "adm_series_0"), ("time", time_s.as_str())])
        .send()
        .await
        .expect("query request completes")
        .json()
        .await
        .expect("JSON body");
    assert_eq!(
        answered["data"]["result"].as_array().map(Vec::len),
        Some(1),
        "the query reads the written series: {answered}"
    );

    let (totals, body) = settled_scrape(&running, &metrics).await;
    running.shutdown().await.expect("graceful shutdown");
    assert!(totals.put.calls > 0, "the write put objects: {totals:?}");
    assert!(totals.get.calls > 0, "the query read objects: {totals:?}");
    let tasks: BTreeSet<String> = calls_by_task(&body)
        .into_keys()
        .map(|(task, _)| task)
        .collect();
    // The written object is small, so the query's planning GET reads it whole.
    assert_eq!(
        Vec::from_iter(&tasks),
        ["control", "ingest", "plan", "resolve"],
        "the tasks with a call"
    );

    assert_store_families(&body, &totals);

    for name in [
        "ravel_store_retries_total",
        "ravel_store_wire_bytes_sent_total",
        "ravel_store_wire_bytes_received_total",
    ] {
        assert!(
            body.contains(&format!("# TYPE {name} counter\n")),
            "{name} TYPE line:\n{body}"
        );
        assert_eq!(mode_only_samples(&body, name), Vec::<&str>::new(), "{name}");
    }
}

/// The number of series each per-operation store family renders in one process,
/// for a store with no HTTP connector and for one with it, and the number left
/// once `task` and `kind` are summed away, which is what the families that had
/// an `op` label before `task` (ADR-5559 decision 2) rendered then. A changed
/// figure here changes what every scraped process costs.
#[tokio::test]
async fn store_families_render_a_pinned_number_of_series() {
    let memory = InstrumentedStore::new(MemoryStore::new()).metrics();
    let http: Arc<StoreMetrics> = Arc::default();
    let s3 = s3_store_on("http://127.0.0.1:1".to_string(), &http);
    let http = InstrumentedStore::with_metrics(s3, http).metrics();

    // Family, series over the memory store, over the HTTP store, and without
    // `task` and `kind` (0 for a family added with the label or after it).
    let families = [
        ("ravel_store_calls_total", 66, 66, 6),
        ("ravel_store_attempts_total", 121, 121, 6),
        ("ravel_store_ok_total", 66, 66, 6),
        ("ravel_store_errors_total", 660, 660, 60),
        ("ravel_store_bytes_total", 66, 66, 6),
        ("ravel_store_latency_seconds_bucket", 78, 78, 78),
        ("ravel_store_latency_seconds_sum", 6, 6, 6),
        ("ravel_store_latency_seconds_count", 6, 6, 6),
        ("ravel_store_attempt_seconds_bucket", 234, 234, 0),
        ("ravel_store_attempt_seconds_sum", 18, 18, 0),
        ("ravel_store_attempt_seconds_count", 18, 18, 0),
        ("ravel_store_retries_total", 0, 66, 0),
        ("ravel_store_cancelled_total", 66, 66, 0),
        ("ravel_store_wire_bytes_sent_total", 0, 66, 0),
        ("ravel_store_wire_bytes_received_total", 0, 66, 0),
    ];
    for (store, metrics, total) in [("memory", memory, 1_405), ("http", http, 1_603)] {
        let running =
            start_test_server_with_store_metrics(Mode::Query, u64::MAX, false, None, metrics).await;
        let body = scrape(&running).await;
        running.shutdown().await.expect("graceful shutdown");

        let (mut rendered, mut without_task) = (0, 0);
        for (name, over_memory, over_http, unsplit) in families {
            let samples = store_samples(&body, name);
            let expected = if store == "http" {
                over_http
            } else {
                over_memory
            };
            assert_eq!(samples.len(), expected, "{name} over the {store} store");
            rendered += samples.len();
            if unsplit > 0 {
                let label_sets: BTreeSet<Vec<(String, String)>> = samples
                    .into_iter()
                    .map(|(mut labels, _)| {
                        labels.retain(|(key, _)| key != "task" && key != "kind");
                        labels
                    })
                    .collect();
                assert_eq!(label_sets.len(), unsplit, "{name} without task and kind");
                without_task += unsplit;
            }
        }
        assert_eq!(rendered, total, "{store}");
        assert_eq!(without_task, 174, "{store}");
        let with_op = body
            .lines()
            .filter(|line| line.starts_with("ravel_store_") && line.contains(",op=\""))
            .count();
        assert_eq!(with_op, total, "a family missing from the table: {store}");
    }
}

/// The retries, wire bytes and request kinds of an S3 store on a live scrape,
/// under the tasks of the handles that made the requests: an `ingest` put of 5
/// bytes sent twice because the endpoint refused it once, and a `scan` get
/// answered with 7 bytes. Every other operation and task renders a zero.
#[tokio::test]
async fn retries_and_wire_bytes_of_an_http_store_render_by_task() {
    use axum::http::{Method, StatusCode, header};
    use axum::response::IntoResponse;
    use ravel_object_store::ForTask;

    let refused = Arc::new(AtomicBool::new(false));
    let app = axum::Router::new().fallback(move |method: Method| {
        let refused = Arc::clone(&refused);
        async move {
            let stamps = [
                (header::ETAG, "\"e\""),
                (header::LAST_MODIFIED, "Thu, 01 Jan 2026 00:00:00 GMT"),
            ];
            if method == Method::GET {
                (stamps, "7 bytes").into_response()
            } else if refused.swap(true, Ordering::SeqCst) {
                stamps.into_response()
            } else {
                StatusCode::SERVICE_UNAVAILABLE.into_response()
            }
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let endpoint = format!("http://{}", listener.local_addr().expect("addr"));
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let metrics: Arc<StoreMetrics> = Arc::default();
    let s3 = Arc::new(s3_store_on(endpoint, &metrics));
    s3.for_task(StoreTask::Ingest)
        .put("k", b"5byte".as_slice().into(), PutOptions::default())
        .await
        .expect("the retried put succeeds");
    s3.for_task(StoreTask::Scan)
        .get("k", GetRange::Full)
        .await
        .expect("the get succeeds");

    let running =
        start_test_server_with_store_metrics(Mode::Query, u64::MAX, false, None, metrics).await;
    let body = scrape(&running).await;
    running.shutdown().await.expect("graceful shutdown");

    let ingest_put = "mode=\"query\",op=\"put\",task=\"ingest\"";
    let scan_get = "mode=\"query\",op=\"get\",task=\"scan\"";
    for (name, nonzero) in [
        ("ravel_store_retries_total", format!("{{{ingest_put}}} 1")),
        (
            "ravel_store_wire_bytes_sent_total",
            format!("{{{ingest_put}}} 10"),
        ),
        (
            "ravel_store_wire_bytes_received_total",
            format!("{{{scan_get}}} 7"),
        ),
    ] {
        let samples = mode_only_samples(&body, name);
        assert_eq!(
            samples.len(),
            StoreOp::ALL.len() * StoreTask::ALL.len(),
            "{name}:\n{body}"
        );
        let rendered: Vec<&str> = samples
            .into_iter()
            .filter(|line| !line.ends_with(" 0"))
            .collect();
        assert_eq!(rendered, [format!("{name}{nonzero}")]);
    }
    let attempts: Vec<&str> = mode_only_samples(&body, "ravel_store_attempts_total")
        .into_iter()
        .filter(|line| !line.ends_with(" 0"))
        .collect();
    assert_eq!(
        attempts,
        [
            format!("ravel_store_attempts_total{{{ingest_put},kind=\"whole\"}} 2"),
            format!("ravel_store_attempts_total{{{scan_get},kind=\"whole\"}} 1"),
        ]
    );
}

/// The calls [`ParkedPasses`] holds back, by what issues them: every pass of
/// the maintain loop that runs the interval work starts with the LIST of the
/// query worker reap,
/// every other pass of it and every tick of the three fold loops with the
/// tenant discovery's, a cycle of the store probe is one GET, and a flush of
/// the metadata sink starts with the GET of a tenant's metadata record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PassStart {
    Reap,
    Discovery,
    Probe,
    Metadata,
}

impl PassStart {
    fn of(key: &str) -> Option<Self> {
        match key {
            ravel_fleet::query_workers::QUERY_WORKERS_PREFIX => Some(PassStart::Reap),
            "t/" => Some(PassStart::Discovery),
            ravel_server::tenancy::TENANCY_MARKER_KEY => Some(PassStart::Probe),
            _ if key.starts_with("t/") && key.ends_with("/m/meta") => Some(PassStart::Metadata),
            _ => None,
        }
    }
}

#[derive(Default)]
struct Parked {
    /// Set at the end of the test, so the loops can finish and be joined.
    open: bool,
    /// Calls of each kind that go through instead of being parked.
    admitted: Vec<PassStart>,
    waiting: Vec<(PassStart, tokio::sync::oneshot::Sender<()>)>,
}

/// Holds the first call of each background pass until the test admits it, so
/// that a pass runs once, and alone, however long the machine takes. A parked
/// call has not reached the counting store, so it is in no count.
struct ParkedPasses {
    inner: Arc<InstrumentedStore<MemoryStore>>,
    parked: std::sync::Mutex<Parked>,
}

impl ParkedPasses {
    async fn turn(&self, key: &str) {
        let turn = {
            let mut parked = self.parked.lock().unwrap();
            let Some(start) = PassStart::of(key).filter(|_| !parked.open) else {
                return;
            };
            if let Some(i) = parked.admitted.iter().position(|kind| *kind == start) {
                parked.admitted.remove(i);
                return;
            }
            let (tx, rx) = tokio::sync::oneshot::channel();
            parked.waiting.push((start, tx));
            rx
        };
        let _ = turn.await;
    }

    /// Let the next call of `start` through without parking it.
    fn admit(&self, start: PassStart) {
        self.parked.lock().unwrap().admitted.push(start);
    }

    /// Resume every call of `start` parked by now.
    fn resume(&self, start: PassStart) {
        let mut parked = self.parked.lock().unwrap();
        for (_, turn) in parked.waiting.extract_if(.., |(kind, _)| *kind == start) {
            let _ = turn.send(());
        }
    }

    fn open(&self) {
        let mut parked = self.parked.lock().unwrap();
        parked.open = true;
        parked.waiting.clear();
    }

    /// Wait until `passes` reap and discovery calls and `probes` probe calls
    /// are parked. A parked metadata flush is left out: whether the sink's
    /// 30 s window has ended depends on the machine.
    async fn until_parked(&self, what: &str, passes: usize, probes: usize) {
        for _ in 0..2_400 {
            {
                let parked = self.parked.lock().unwrap();
                let count = |kinds: &[PassStart]| {
                    let waiting = parked.waiting.iter();
                    waiting.filter(|(start, _)| kinds.contains(start)).count()
                };
                let loops = count(&[PassStart::Reap, PassStart::Discovery]);
                if (loops, count(&[PassStart::Probe])) == (passes, probes) {
                    return;
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        panic!("{what}: not reached in 60 s");
    }
}

#[async_trait::async_trait]
impl ObjectStoreBackend for ParkedPasses {
    async fn put(
        &self,
        key: &str,
        data: bytes::Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.turn(key).await;
        self.inner.put(key, data, opts).await
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        self.turn(key).await;
        self.inner.get(key, range).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.turn(key).await;
        self.inner.head(key).await
    }

    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        self.turn(prefix).await;
        self.inner.list(prefix, page).await
    }

    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        self.turn(prefix).await;
        self.inner.list_delimited(prefix).await
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.turn(key).await;
        self.inner.delete(key).await
    }

    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }
}

/// Publish `inputs` L0 logs objects of one record each into shard 0 of `hour`.
async fn publish_log_inputs(store: &MemoryStore, tenant: &TenantHash, hour: u32, inputs: u32) {
    const NS_PER_HOUR: i64 = 3_600_000_000_000;
    let hour_start_ns = i64::from(hour) * NS_PER_HOUR;
    for input in 0..inputs {
        let resource = vec![(
            "service.name".to_string(),
            ravel_logseg::AttrValue::Str("svc".into()),
        )];
        let ts_ns = hour_start_ns + 1_000_000_000 + i64::from(input);
        let writer_id = uuid::Uuid::from_u128(u128::from(input) + 1);
        let mut writer = ravel_logseg::RlogWriter::new(
            ravel_logseg::RlogConfig::default(),
            ravel_logseg::ObjectIdentity {
                tenant_hash: tenant.0,
                shard: 0,
                writer_id: writer_id.into_bytes(),
                writer_epoch: 1,
                writer_seq: 1,
            },
        );
        writer
            .push(ravel_logseg::LogRecord {
                stream_id: ravel_types::logstream::log_stream_id(&resource, "scope", "1", &[]),
                stream_attrs: ravel_logseg::stream_attrs_bytes(&resource, "scope", "1", &[]),
                ts_ns,
                observed_ts_ns: ts_ns,
                severity_num: 9,
                severity_text: "INFO".into(),
                body: format!("in{input}"),
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs: Vec::new(),
            })
            .expect("push log record");
        let bytes = writer.finish().expect("finish log object");
        let created_unix_ns = hour_start_ns + 2_000_000_000;
        let commit = record::build(record::NewCommitRecord {
            tenant_hash: *tenant,
            signal: Signal::Logs,
            shard: 0,
            writer_id,
            writer_epoch: 1,
            writer_seq: 1,
            object_size: bytes.len() as u64,
            content_hash: *blake3::hash(&bytes).as_bytes(),
            sample_count: 1,
            series_count: 1,
            min_event_ts_ns: ts_ns,
            max_event_ts_ns: ts_ns,
            min_ingest_ts_ns: created_unix_ns,
            max_ingest_ts_ns: created_unix_ns,
            segment_format_version: u32::from(ravel_ingest::LOG_SEGMENT_FORMAT_VERSION),
            created_unix_ns,
            ingest_hour_bucket: hour,
        })
        .expect("valid commit record");
        store
            .put(
                &keys::reconstruct_data_key(&commit).expect("data key"),
                bytes.into(),
                PutOptions::default(),
            )
            .await
            .expect("put log data object");
        ravel_commit::publish::publish(
            store,
            &commit,
            &ravel_commit::publish::RetryPolicy::default(),
        )
        .await
        .expect("publish log commit");
    }
}

/// Every store call of a running server counts on `/metrics` under the task that
/// issued it (ADR-5559 decision 1), and none under `unattributed`: the exact
/// calls of the start, of one strict write and its flush, of one maintain pass
/// that retires one bucket and compacts another, of one tick of the three fold
/// loops, of one query, and of one series listing. Every task has a call here
/// but `harness`, which no server path uses.
///
/// The one flush of the metadata sink that can start here parks on its GET, so
/// neither that GET nor the PUT after it is in any stage.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn store_calls_are_attributed_to_their_task() {
    const NS_PER_HOUR: i64 = 3_600_000_000_000;
    const HOUR: std::time::Duration = std::time::Duration::from_secs(3_600);
    /// L0 objects of the logs bucket the maintain pass compacts.
    const INPUTS: u32 = 3;
    /// Enough series that their object is past the size the engine reads whole
    /// and its catalog is past the footer read, so that the query probes and
    /// scans.
    const SERIES: usize = 8_192;

    /// The token of the tenant the series listing reads.
    const LISTED_TOKEN: &str = "listedtoken";

    let tenant = TenantId::new("acme").hash();
    let mem = MemoryStore::new();
    let now_ns = admission_now_ns();
    let now_hour = (now_ns / NS_PER_HOUR) as u32;
    publish_log_inputs(&mem, &tenant, now_hour - 5, INPUTS).await;
    // Past the retention window below.
    publish_log_inputs(&mem, &tenant, now_hour - 400, 1).await;

    let counted = Arc::new(InstrumentedStore::new(mem));
    let metrics = counted.metrics();
    let store = Arc::new(ParkedPasses {
        inner: counted,
        parked: Default::default(),
    });
    let mut config = test_server_config(Mode::All, u64::MAX, true);
    config.fold_tenants = vec![tenant];
    config.tenant_resolver = ravel_server::tenant::build_resolver(
        HashMap::from([
            (TOKEN.to_string(), TenantId::new("acme")),
            (LISTED_TOKEN.to_string(), TenantId::new("listed")),
        ]),
        false,
    );
    config.store_probe_interval = std::time::Duration::from_millis(200);
    config.admission_reconcile_interval = HOUR;
    config.fold.fold_interval = std::time::Duration::from_secs(1);
    config.maintain.enabled = true;
    config.maintain.shard_count = 1;
    config.maintain.interval = std::time::Duration::from_secs(1);
    config.maintain.heartbeat_interval = HOUR;
    config.maintain.compactor.geometry_floor_decoded_rows = 0;
    config.maintain.retention = ravel_maintain::RetentionConfig::from_policy(
        ravel_maintain::RetentionPolicy {
            default: Some(200 * NS_PER_HOUR),
            ..Default::default()
        },
        &config.maintain.compactor,
        0,
    )
    .expect("retention config");
    // The probe's first cycle runs; every later one is parked.
    store.admit(PassStart::Probe);
    let running = ravel_server::start(config, store.clone(), store.clone(), metrics.clone(), None)
        .await
        .expect("server starts");

    let mut seen = BTreeMap::new();
    // Assert the calls since the previous stage.
    let mut stage = async |name: &str, expected: &[(&str, &str, u64)]| {
        let body = scrape(&running).await;
        let now = calls_by_task(&body);
        let moved: Vec<(&str, &str, u64)> = now
            .iter()
            .map(|(series, calls)| {
                let before = seen.get(series).copied().unwrap_or(0);
                (series.0.as_str(), series.1.as_str(), calls - before)
            })
            .filter(|(_, _, calls)| *calls > 0)
            .collect();
        let expected = Vec::from_iter(expected.iter().copied().filter(|(_, _, calls)| *calls > 0));
        assert_eq!(moved, expected, "{name}");
        seen = now;
    };

    const SIGNALS: u64 = 3;
    let inputs = u64::from(INPUTS);
    let evaluates = u64::from(ravel_invariant::EVALUATES);

    store.until_parked("the first passes", 4, 1).await;
    stage(
        "start",
        &[
            // The address-policy marker, one provisioning record per signal,
            // and the store probe.
            ("control", "get", 1 + SIGNALS + 1),
            // The worker live set and the memo snapshots.
            ("control", "list", 1 + 1),
            // The worker heartbeat.
            ("control", "put", 1),
        ],
    )
    .await;

    let base = format!("http://{}", running.http_addr);
    let client = reqwest::Client::new();
    let mut export = export_request(SERIES, now_ns);
    for (i, metric) in export.resource_metrics[0].scope_metrics[0]
        .metrics
        .iter_mut()
        .enumerate()
    {
        let Some(MetricData::Gauge(gauge)) = &mut metric.data else {
            panic!("export_request writes gauges");
        };
        // Text that does not compress.
        gauge.data_points[0].attributes.push(KeyValue {
            key: "pad".to_string(),
            value: Some(AnyValue {
                value: Some(AnyValueVariant::StringValue(
                    blake3::hash(&i.to_le_bytes()).to_hex().to_string(),
                )),
            }),
            ..Default::default()
        });
    }
    let export = export.encode_to_vec();
    let write = async |token: &str| {
        let written = client
            .post(format!("{base}/v1/metrics"))
            .header("x-ravel-ingest-mode", "strict")
            .header("authorization", format!("Bearer {token}"))
            .header("content-type", "application/x-protobuf")
            .body(export.clone())
            .send()
            .await
            .expect("export request completes");
        assert_eq!(written.status(), 200);
    };
    // The calls of the first write of a tenant.
    let write_and_flush = [
        // The provisioning record, before and after it is written.
        ("ingest", "get", 2),
        // A build that evaluates the invariants looks for the data object
        // of the commit and for the commit record of the acked token.
        ("ingest", "head", 2 * evaluates),
        // Whether the tenant already has data: its objects, its commits.
        ("ingest", "list_delimited", 2),
        // The provisioning record, the data object, the commit record.
        ("ingest", "put", 1 + 1 + 1),
    ];
    write(TOKEN).await;
    stage("write and flush", &write_and_flush).await;

    // The maintain loop's discovery goes through with its reap; the three fold
    // loops stay parked on theirs. It is done when it parks on its next pass.
    store.admit(PassStart::Discovery);
    store.resume(PassStart::Reap);
    store.until_parked("the second maintain pass", 4, 1).await;
    stage(
        "compaction and retention",
        &[
            // Per input its commit record and the tail and the head of its
            // object, and the cursor of the query-audit shard. A build that
            // evaluates the invariants reads the compaction record back.
            ("compaction", "get", 3 * inputs + 1 + evaluates),
            // The bucket, before the merge and before the publish.
            ("compaction", "list", 2),
            // The hours of the query-audit shard.
            ("compaction", "list_delimited", 1),
            // The claim, one part, the compaction record, the claim's release.
            ("compaction", "put", 4),
            // The memo snapshot.
            ("control", "put", 1),
            // The tenant config, once for the tenant and once per signal; the
            // provisioning record twice and the catalog HEAD once per signal;
            // the commit records of the retired and of the compacted bucket;
            // the new compaction record in two sweeps; the alert state.
            (
                "maintenance",
                "get",
                (1 + SIGNALS) + 2 * SIGNALS + SIGNALS + (1 + inputs) + 2 + 1,
            ),
            // Seven per swept shard (one per signal and the query audit's);
            // the catalog's snapshots and postings and the erasure requests,
            // twice, per signal; the idempotency markers of logs and spans;
            // the count indexes of logs; three of alerts; the two buckets; the
            // query-audit shard's two; the reaps of query worker and of
            // gateway records.
            (
                "maintenance",
                "list",
                7 * (SIGNALS + 1) + 2 * SIGNALS + 2 * SIGNALS + 2 + 1 + 3 + 2 + 2 + (1 + 1),
            ),
            // The tenants; the hours of each signal; and for logs and spans,
            // with no provisioning record, whether they have data.
            ("maintenance", "list_delimited", 1 + SIGNALS + 2 * 2),
            // The provisioning record of logs and the retention tombstone.
            ("maintenance", "put", 1 + 1),
        ],
    )
    .await;

    store.resume(PassStart::Discovery);
    store.until_parked("the second fold ticks", 4, 1).await;
    stage(
        "fold",
        &[
            // Per signal the tenant config twice, the HEAD twice and the
            // provisioning record; for logs the compaction record, the commit
            // records of its inputs and its part. A build that evaluates the
            // invariants reads each written HEAD back.
            ("fold", "get", (5 + evaluates) * SIGNALS + (1 + inputs + 1)),
            // The two hours of logs.
            ("fold", "list", 2),
            // Per signal the tenants and the hours.
            ("fold", "list_delimited", 2 * SIGNALS),
            // Per signal the snapshot part and the HEAD, and the postings of
            // metrics and spans.
            ("fold", "put", 2 * SIGNALS + 2),
        ],
    )
    .await;

    // Six hours back reaches the hours the fold sealed, whatever the minute.
    let query = "last_over_time(adm_series_0[6h])";
    let time_s = (now_ns / 1_000_000_000 + 1).to_string();
    let answered: serde_json::Value = client
        .get(format!("{base}/api/v1/query"))
        .header("authorization", format!("Bearer {TOKEN}"))
        .query(&[("query", query), ("time", time_s.as_str())])
        .send()
        .await
        .expect("query request completes")
        .json()
        .await
        .expect("JSON body");
    assert_eq!(
        answered["data"]["result"].as_array().map(Vec::len),
        Some(1),
        "the query reads the written series: {answered}"
    );
    stage(
        "query",
        &[
            // The first footer read of the object.
            ("plan", "get", 1),
            ("probe", "get", 2),
            // The provisioning record twice, the HEAD, the snapshot part, its
            // postings, and the commit record of the write.
            ("resolve", "get", 2 + 1 + 1 + 1 + 1),
            // The commits past the snapshot and the erasure requests.
            ("resolve", "list", 1 + 1),
            // The pages of the one matching series.
            ("scan", "get", 1),
        ],
    )
    .await;

    // A tenant no request has read yet: the catalog holds a HEAD, or its
    // absence, for 30 s, so a second read of `acme` would cost one GET more or
    // less by how long the machine took.
    write(LISTED_TOKEN).await;
    stage("the listed tenant's write and flush", &write_and_flush).await;
    // `/labels` and `/label/{name}/values` read through the same function.
    let listed: serde_json::Value = client
        .get(format!("{base}/api/v1/series"))
        .header("authorization", format!("Bearer {LISTED_TOKEN}"))
        .query(&[
            ("match[]", "adm_series_0"),
            ("start", &(now_ns / 1_000_000_000 - 3_600).to_string()),
            ("end", time_s.as_str()),
        ])
        .send()
        .await
        .expect("series request completes")
        .json()
        .await
        .expect("JSON body");
    assert_eq!(
        listed["data"].as_array().map(Vec::len),
        Some(1),
        "the listing finds the written series: {listed}"
    );
    stage(
        "series",
        &[
            // The footer read of the one object.
            ("plan", "get", 1),
            // Its catalog sections, which the footer read does not reach.
            ("probe", "get", 1),
            // The provisioning record twice, the absent HEAD, and the commit
            // record of the write.
            ("resolve", "get", 2 + 1 + 1),
            // The commits and the erasure requests.
            ("resolve", "list", 1 + 1),
        ],
    )
    .await;

    let (totals, body) = settled_scrape(&running, &metrics).await;
    assert_store_families(&body, &totals);
    store.open();
    running.shutdown().await.expect("graceful shutdown");
}

/// The lines of `source` that hold a spawn, outside comments and outside the
/// top-level items marked `#[cfg(test)]`. Such an item ends at the first
/// unindented `}` or `;`, as rustfmt lays it out.
fn spawn_lines(source: &str) -> Vec<(usize, &str)> {
    let mut in_test_item = false;
    let mut found = Vec::new();
    for (i, line) in source.lines().enumerate() {
        if in_test_item {
            let ends = line.starts_with('}') || line.ends_with(';');
            in_test_item = !ends || line.starts_with(char::is_whitespace);
            continue;
        }
        if line == "#[cfg(test)]" {
            in_test_item = true;
            continue;
        }
        let code = line.split("//").next().unwrap_or_default();
        if code.contains("spawn") || code.contains("JoinSet") {
            found.push((i + 1, line));
        }
    }
    found
}

/// `Catalog::with_fold_store` picks the fold's handle by a task-local, which a
/// spawned task does not see: its calls would count under the task of the
/// query handle. `Catalog::store`, which makes the choice, is private to
/// `ravel-catalog`, so this reads that crate's source (ADR-5559 decision 1).
///
/// The rollup builder has the one spawn: it takes `Catalog::store_handle`
/// before it and moves the handle in. That its requests count under the fold is
/// pinned by `every_request_of_a_pass_goes_through_the_fold_handle` there.
#[test]
fn the_catalog_spawns_no_task() {
    let sample = "\
// tokio::spawn in a comment
#[cfg(test)]
mod tests {
    use x;
    fn f() { tokio::spawn(g()); }
}
fn h() {
    tokio::spawn(g());
}
fn i(set: JoinSet<()>) {}
";
    let lines: Vec<usize> = spawn_lines(sample).iter().map(|(line, _)| *line).collect();
    assert_eq!(lines, [8, 10]);

    let root =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../crates/ravel-catalog/src");
    let mut dirs = vec![root];
    let mut found = Vec::new();
    let mut picks_the_handle = 0;
    let mut enters_a_fold = 0;
    let mut takes_its_handle_along = 0;
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).expect("read the source directory") {
            let path = entry.expect("directory entry").path();
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            if path.is_dir() {
                if name != "tests" {
                    dirs.push(path);
                }
                continue;
            }
            if !name.ends_with(".rs") || name.ends_with("tests.rs") {
                continue;
            }
            let source = std::fs::read_to_string(&path).expect("read a source file");
            picks_the_handle += source.matches("IN_FOLD.try_with(").count();
            enters_a_fold += source.matches("as_fold(self").count();
            for (line, text) in spawn_lines(&source) {
                if name == "rollup_builder.rs" && text.contains("spawn_blocking(") {
                    takes_its_handle_along += 1;
                    continue;
                }
                found.push(format!("{}:{line}: {}", path.display(), text.trim()));
            }
        }
    }
    // The scan reached the file that picks the handle, borrowed and owned, and
    // the two that enter a fold.
    assert_eq!((picks_the_handle, enters_a_fold), (2, 3));
    assert_eq!(
        takes_its_handle_along, 1,
        "a second spawn needs its own proof"
    );
    assert_eq!(
        found,
        Vec::<String>::new(),
        "a spawned task leaves the fold"
    );
}
