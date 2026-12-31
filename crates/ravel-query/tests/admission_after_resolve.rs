//! Segment admission runs right after a statement's catalog resolve and
//! before anything else is checked (ADR-0118 rule 13, issue #5858).
//!
//! [`RECORDED`] holds what every statement kind answered at and around its
//! `max_segments` limit when admission still ran inside the resolve, recorded
//! at b20a2415a: the refusal's status and full text, each phase's requests and
//! bytes, and the segment counts. A change to where admission runs, to what it
//! counts, or to what a refused statement has spent changes a row.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::fmt::Write as _;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use ravel_catalog::{
    Catalog, CatalogConfig, DEFAULT_CLOCK_SKEW_ALLOWANCE_NS, DEFAULT_FOLD_SAFETY_MARGIN_NS,
    DEFAULT_MAX_FLUSH_LIFETIME_NS,
};
use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{keys, publish, record};
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{AttrValue, LogRecord, RlogConfig, RlogWriter, stream_attrs_bytes};
use ravel_maintain::NoopQueryAuditSink;
use ravel_object_store::ObjectStoreBackend;
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
};
use ravel_object_store::memory::MemoryStore;
use ravel_promql::{LabelMatcher, Value};
use ravel_query::http::{
    ApiError, InstantRequest, MetadataRequest, QueryControls, QueryUsageSink, RangeRequest,
    UsageStatus, service,
};
use ravel_query::{
    ByteLimit, EngineConfig, LiveQueryAccounting, PhaseAccountingSnapshot,
    QueryAdmissionController, QueryConcurrencyLimit, QueryEngine, QueryError, QueryPhase,
    QueryStats, QueryTrace, RequestLimit,
};
use ravel_segment::{IngestBounds, SegmentIdentity, SegmentWriter, SeriesInput, VERSION_V7};
use ravel_types::accounting::{CostEstimate, NoopQueryCostRecorder, QueryAccountingSnapshot};
use ravel_types::{
    Label, LabelSet, METRIC_NAME_LABEL, Sample, SeriesId, Signal, TenantHash, TenantId, TimeRange,
};
use uuid::Uuid;

const NS_PER_SEC: i64 = 1_000_000_000;
const NS_PER_MIN: i64 = 60 * NS_PER_SEC;
const NS_PER_HOUR: i64 = 3_600 * NS_PER_SEC;
const MARGIN_NS: i64 =
    DEFAULT_MAX_FLUSH_LIFETIME_NS + DEFAULT_CLOCK_SKEW_ALLOWANCE_NS + DEFAULT_FOLD_SAFETY_MARGIN_NS;
const DEADLINE: Duration = Duration::from_secs(30);

/// The hour whose segments a fold at [`now_at_seal`] of it seals.
const SEALED_HOUR: u32 = 9_001;
/// The hour after it, still listed live at that instant.
const RECENT_HOUR: u32 = SEALED_HOUR + 1;

/// First instant at which `hour` is sealed.
fn now_at_seal(hour: u32) -> i64 {
    (i64::from(hour) + 1) * NS_PER_HOUR + MARGIN_NS
}

fn hour_start(hour: u32) -> i64 {
    i64::from(hour) * NS_PER_HOUR
}

/// Every statement's window: both hours.
fn window() -> TimeRange {
    TimeRange {
        start_ns: hour_start(SEALED_HOUR),
        end_ns: hour_start(RECENT_HOUR + 1),
    }
}

fn tenant() -> TenantId {
    TenantId::new("acme".to_string())
}

/// Publishes one RSEG segment holding a sample of `m{job="api"}` and one of
/// `n{job="api"}`, and returns its data object key. Every id is derived from
/// `seq`, so an object's size does not move between runs.
async fn publish_metrics(store: &dyn ObjectStoreBackend, seq: u64, hour: u32) -> String {
    let tid = tenant();
    let writer_id = Uuid::from_bytes([4; 16]);
    let ts_ns = hour_start(hour) + i64::try_from(seq).expect("seq") * NS_PER_MIN;
    let series = ["m", "n"]
        .iter()
        .map(|metric| {
            let labels = LabelSet::new(vec![
                Label {
                    name: METRIC_NAME_LABEL.to_string(),
                    value: (*metric).to_string(),
                },
                Label {
                    name: "job".to_string(),
                    value: "api".to_string(),
                },
            ])
            .expect("valid labels");
            SeriesInput {
                series_id: SeriesId::compute(&tid, metric, &labels).expect("series id"),
                labels,
                samples: vec![Sample {
                    ts_ns,
                    value: seq as f64,
                }],
            }
        })
        .collect();
    let written = SegmentWriter::write(
        series,
        SegmentIdentity {
            tenant_hash: tid.hash().0,
            shard: 0,
            writer_id: writer_id.to_string(),
            writer_epoch: 1,
            writer_seq: seq,
        },
        IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
        },
    )
    .expect("write segment");
    publish_record(
        store,
        NewCommitRecord {
            tenant_hash: tid.hash(),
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
            min_ingest_ts_ns: ts_ns,
            max_ingest_ts_ns: ts_ns,
            segment_format_version: u32::from(VERSION_V7),
            created_unix_ns: ts_ns,
            ingest_hour_bucket: hour,
        },
        written.bytes,
    )
    .await
}

/// Publishes one RLOG object holding one `service.name="api"` record.
async fn publish_logs(store: &dyn ObjectStoreBackend, seq: u64, hour: u32) -> String {
    let writer_id = Uuid::from_bytes([3; 16]);
    let ts_ns = hour_start(hour) + i64::try_from(seq).expect("seq") * NS_PER_MIN;
    let resource = [(
        "service.name".to_string(),
        AttrValue::Str("api".to_string()),
    )];
    let mut writer = RlogWriter::new(
        RlogConfig::default(),
        ObjectIdentity {
            tenant_hash: tenant().hash().0,
            shard: 0,
            writer_id: *writer_id.as_bytes(),
            writer_epoch: 1,
            writer_seq: seq,
        },
    );
    writer
        .push(LogRecord {
            stream_id: ravel_types::logstream::log_stream_id(&resource, "scope", "1.0", &[]),
            stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
            ts_ns,
            observed_ts_ns: ts_ns,
            severity_num: 9,
            severity_text: "ERROR".into(),
            body: "x".into(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: Vec::new(),
        })
        .expect("push log record");
    let object = Bytes::from(writer.finish().expect("finish rlog"));
    publish_record(
        store,
        NewCommitRecord {
            tenant_hash: tenant().hash(),
            signal: Signal::Logs,
            shard: 0,
            writer_id,
            writer_epoch: 1,
            writer_seq: seq,
            object_size: object.len() as u64,
            content_hash: *blake3::hash(&object).as_bytes(),
            sample_count: 1,
            series_count: 1,
            min_event_ts_ns: ts_ns,
            max_event_ts_ns: ts_ns,
            min_ingest_ts_ns: ts_ns,
            max_ingest_ts_ns: ts_ns,
            segment_format_version: u32::from(ravel_logseg::footer::VERSION),
            created_unix_ns: ts_ns,
            ingest_hour_bucket: hour,
        },
        object,
    )
    .await
}

async fn publish_record(
    store: &dyn ObjectStoreBackend,
    new: NewCommitRecord,
    object: Bytes,
) -> String {
    let rec = record::build(new).expect("valid commit record");
    let data_key = keys::reconstruct_data_key(&rec).expect("data key");
    publish::put_data_object(store, &data_key, object)
        .await
        .expect("put data object");
    publish::publish(store, &rec, &RetryPolicy::default())
        .await
        .expect("publish");
    data_key
}

async fn fold(store: &Arc<dyn ObjectStoreBackend>, signal: Signal, hour: u32) {
    Catalog::new(Arc::clone(store), CatalogConfig::default())
        .expect("catalog")
        .fold(
            &tenant().hash(),
            signal,
            Uuid::from_bytes([7; 16]),
            now_at_seal(hour),
            &[],
            None,
        )
        .await
        .expect("fold");
}

/// Which side of the fold watermark the fixture's segments sit on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Segments {
    /// 3 metrics and 4 log segments, all sealed.
    Sealed,
    /// 2 metrics and 2 log segments, all recent.
    Recent,
    /// The two sets together.
    Both,
}

async fn fixture(segments: Segments) -> Arc<dyn ObjectStoreBackend> {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    if segments != Segments::Recent {
        for seq in 1..=3 {
            publish_metrics(store.as_ref(), seq, SEALED_HOUR).await;
        }
        for seq in 1..=4 {
            publish_logs(store.as_ref(), seq, SEALED_HOUR).await;
        }
        fold(&store, Signal::Metrics, SEALED_HOUR).await;
        fold(&store, Signal::Logs, SEALED_HOUR).await;
    }
    if segments != Segments::Sealed {
        for seq in 11..=12 {
            publish_metrics(store.as_ref(), seq, RECENT_HOUR).await;
            publish_logs(store.as_ref(), seq, RECENT_HOUR).await;
        }
    }
    store
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Statement {
    Instant,
    Range,
    TwoSelectors,
    Mixed,
    Series,
    Labels,
    LabelValues,
}

impl Statement {
    /// The PromQL text, for the four statements that have one.
    fn promql(self) -> &'static str {
        match self {
            Statement::Instant => "count_over_time(m[2h])",
            Statement::Range => "count_over_time(m[1h])",
            Statement::TwoSelectors => "count_over_time(m[2h]) + count_over_time(n[2h])",
            Statement::Mixed => {
                r#"count_over_time(m[2h]) or count_over_time(ravel_log_lines{job="api"}[2h])"#
            }
            Statement::Series | Statement::Labels | Statement::LabelValues => "",
        }
    }

    /// The `match[]` metric, for the two metadata statements that send one.
    fn selector(self) -> Option<&'static str> {
        match self {
            Statement::Series => Some("m"),
            Statement::LabelValues => Some("n"),
            _ => None,
        }
    }
}

/// One run's three budgets; `None` keeps the engine default.
#[derive(Debug, Clone, Copy, Default)]
struct Limits {
    segments: usize,
    requests: Option<u64>,
    bytes: Option<u64>,
}

impl Limits {
    fn segments(segments: usize) -> Self {
        Limits {
            segments,
            ..Limits::default()
        }
    }

    fn config(self) -> EngineConfig {
        let defaults = EngineConfig::default();
        EngineConfig {
            max_segments: self.segments,
            max_s3_requests: self
                .requests
                .map_or(defaults.max_s3_requests, RequestLimit::Bounded),
            max_bytes_scanned: self
                .bytes
                .map_or(defaults.max_bytes_scanned, ByteLimit::Bounded),
            // One fetch at a time, so a refusal inside the fetch stops at the
            // same object on every run.
            fetch_concurrency: 1,
            ..defaults
        }
    }
}

fn engine(store: &Arc<dyn ObjectStoreBackend>, limits: Limits) -> QueryEngine {
    let catalog = Catalog::new(Arc::clone(store), CatalogConfig::default()).expect("catalog");
    QueryEngine::new(Arc::new(catalog), Arc::clone(store), limits.config())
}

/// Keeps every usage record, the figure a finished query is billed by.
#[derive(Default)]
struct UsageLog(Mutex<Vec<(UsageStatus, QueryAccountingSnapshot)>>);

impl QueryUsageSink for UsageLog {
    fn record_usage(
        &self,
        _tenant_hash: TenantHash,
        status: UsageStatus,
        accounting: &QueryAccountingSnapshot,
        _estimate: &CostEstimate,
    ) {
        self.0.lock().expect("lock").push((status, *accounting));
    }
}

/// What a caller of the service layer sees: the HTTP status and message of a
/// refusal, or nothing for an answer, and the usage record it left.
struct Served {
    refusal: Option<(u16, String)>,
    usage: (UsageStatus, QueryAccountingSnapshot),
}

/// Runs `statement` through the service function its endpoint calls.
async fn serve(engine: &QueryEngine, statement: Statement) -> Served {
    let usage = Arc::new(UsageLog::default());
    let controls = QueryControls {
        admission: QueryAdmissionController::shared(QueryConcurrencyLimit::Unlimited),
        cost_recorder: Arc::new(NoopQueryCostRecorder),
        usage_sink: usage.clone(),
        audit_sink: Arc::new(NoopQueryAuditSink),
        requested_budgets: None,
    };
    let th = tenant().hash();
    let now_ns = now_at_seal(SEALED_HOUR);
    let end_ms = window().end_ns / 1_000_000;
    let metadata = MetadataRequest {
        selectors: statement
            .selector()
            .map(str::to_string)
            .into_iter()
            .collect(),
        window: window(),
        min_tokens: Vec::new(),
        deadline: DEADLINE,
        allow_partial: false,
        now_ns,
        budgets: None,
    };
    let outcome: Result<(), ApiError> = match statement {
        Statement::Instant | Statement::TwoSelectors | Statement::Mixed => service::promql_instant(
            &controls,
            engine,
            th,
            None,
            &InstantRequest {
                query: statement.promql().to_string(),
                time_ms: end_ms,
                min_tokens: Vec::new(),
                deadline: DEADLINE,
                allow_partial: false,
                now_ns,
                budgets: None,
            },
        )
        .await
        .map(drop),
        Statement::Range => service::promql_range(
            &controls,
            engine,
            th,
            None,
            &RangeRequest {
                query: statement.promql().to_string(),
                start_ms: end_ms - 60 * 60 * 1_000,
                end_ms,
                step_ms: 30 * 60 * 1_000,
                min_tokens: Vec::new(),
                deadline: DEADLINE,
                allow_partial: false,
                now_ns,
                budgets: None,
            },
        )
        .await
        .map(drop),
        Statement::Series => service::series(&controls, engine, th, None, &metadata)
            .await
            .map(drop),
        Statement::Labels => service::labels(&controls, engine, th, None, &metadata)
            .await
            .map(drop),
        Statement::LabelValues => {
            service::label_values(&controls, engine, th, None, &metadata, "job", false)
                .await
                .map(drop)
        }
    };
    let records = usage.0.lock().expect("lock").clone();
    assert_eq!(records.len(), 1, "one usage record per request");
    Served {
        refusal: outcome.err().map(|err| {
            let parts = err.into_parts();
            (parts.status.as_u16(), parts.message)
        }),
        usage: records[0],
    }
}

/// Runs `statement` on the engine itself, the call its service function makes.
async fn run(engine: &QueryEngine, statement: Statement) -> Result<QueryStats, QueryError> {
    let th = tenant().hash();
    let now_ns = now_at_seal(SEALED_HOUR);
    let end_ms = window().end_ns / 1_000_000;
    match statement {
        Statement::Instant | Statement::TwoSelectors | Statement::Mixed => engine
            .instant_with_stats(th, statement.promql(), end_ms, &[], now_ns, DEADLINE)
            .await
            .map(|(_, stats)| stats),
        Statement::Range => engine
            .range_with_stats(
                th,
                statement.promql(),
                end_ms - 60 * 60 * 1_000,
                end_ms,
                30 * 60 * 1_000,
                &[],
                now_ns,
                DEADLINE,
            )
            .await
            .map(|(_, stats)| stats),
        Statement::Series | Statement::Labels | Statement::LabelValues => {
            let matchers: Vec<LabelMatcher> = statement
                .selector()
                .map(|metric| LabelMatcher::equal(METRIC_NAME_LABEL, metric))
                .into_iter()
                .collect();
            engine
                .resolve_series_with_stats(th, &matchers, window(), &[], now_ns, DEADLINE)
                .await
                .map(|(_, stats)| stats)
        }
    }
}

/// One statement under one set of limits, as one line.
async fn observe(
    store: &Arc<dyn ObjectStoreBackend>,
    segments: Segments,
    statement: Statement,
    limits: Limits,
) -> String {
    let served = serve(&engine(store, limits), statement).await;

    // A second engine with a cold catalog, for the figures the service layer
    // does not hand back: each phase's spend and the segment counts, both
    // readable after a refusal too.
    let live = LiveQueryAccounting::new();
    let cold = engine(store, limits);
    let trace = QueryTrace::start(&cold);
    let outcome = run(
        &cold.with_live_usage(&live).with_timings(&trace.timings),
        statement,
    )
    .await;
    let phases = live.phase_snapshot();
    let counts = trace.timings.snapshot();

    assert_eq!(
        served.refusal.as_ref().map(|(_, text)| text.clone()),
        outcome.as_ref().err().map(ToString::to_string),
        "the endpoint reports the engine's own text"
    );
    let pooled = phases.pooled();
    assert_eq!(
        (
            served.usage.1.total_s3_requests(),
            served.usage.1.total_s3_bytes()
        ),
        (pooled.total_s3_requests(), pooled.total_s3_bytes()),
        "the usage record carries every phase's spend"
    );

    let mut line = format!("{statement:?} {segments:?} segments<={}", limits.segments);
    if let Some(requests) = limits.requests {
        write!(line, " requests<={requests}").expect("write");
    }
    if let Some(bytes) = limits.bytes {
        write!(line, " bytes<={bytes}").expect("write");
    }
    match &served.refusal {
        None => line.push_str(": 200"),
        Some((status, text)) => write!(line, ": {status} {text}").expect("write"),
    }
    write!(line, " |{}", phase_figures(&phases)).expect("write");
    let count = |value: Option<u64>| value.map_or_else(|| "-".to_string(), |v| v.to_string());
    write!(
        line,
        " | l0={} predicted={} opened={}",
        count(counts.l0_segments),
        count(counts.segments_predicted),
        count(counts.segments_opened)
    )
    .expect("write");
    if let Ok(stats) = &outcome {
        write!(
            line,
            " fetched={} pruned={}",
            stats.segments_fetched, stats.segments_pruned
        )
        .expect("write");
    }
    line
}

/// ` phase=requests/bytes` for every phase that issued a request.
fn phase_figures(phases: &PhaseAccountingSnapshot) -> String {
    QueryPhase::ALL
        .into_iter()
        .map(|phase| (phase.name(), phases.phase(phase)))
        .filter(|(_, spend)| spend.total_s3_requests() > 0)
        .fold(String::new(), |mut out, (name, spend)| {
            write!(
                out,
                " {name}={}/{}",
                spend.total_s3_requests(),
                spend.total_s3_bytes()
            )
            .expect("write");
            out
        })
}

/// The limits each statement runs under: values around the counts the checks
/// compare to `max_segments`, on both sides of each point where a refusal
/// starts, then the pairs where a second budget is exceeded too, which pin the
/// order the checks run in.
fn cases(segments: Segments, statement: Statement) -> Vec<Limits> {
    let mixed = statement == Statement::Mixed;
    let counts: &[usize] = match (segments, mixed) {
        // The sealed count is 3 on the metrics lane.
        (Segments::Sealed | Segments::Both, false) => &[2, 3, 4],
        // No sealed segment: the limit is under, at and over the recent 2.
        (Segments::Recent, false) => &[0, 1, 2, 3],
        // 3 and 4 sealed on the two lanes, 7 together.
        (Segments::Sealed, true) => &[2, 3, 4, 5, 6, 7, 8],
        // 2 and 2 recent, 4 together.
        (Segments::Recent, true) => &[0, 3, 4, 5],
        // 3 of 5 and 4 of 6 sealed, 11 together.
        (Segments::Both, true) => &[2, 3, 4, 5, 10, 11, 12],
    };
    let mut cases: Vec<Limits> = counts.iter().copied().map(Limits::segments).collect();
    if segments == Segments::Both {
        for segments in [2, 3] {
            cases.push(Limits {
                segments,
                requests: Some(1),
                bytes: None,
            });
            cases.push(Limits {
                segments,
                requests: None,
                bytes: Some(1),
            });
        }
        if mixed {
            // Exactly what the metrics lane spends, so the log lane's resolve
            // is the first spend past the budget.
            for segments in [3, 10, 11] {
                cases.push(Limits {
                    segments,
                    requests: Some(METRICS_LANE_REQUESTS),
                    bytes: None,
                });
                cases.push(Limits {
                    segments,
                    requests: None,
                    bytes: Some(METRICS_LANE_BYTES),
                });
            }
        }
    }
    cases
}

/// The whole spend of the `Instant Both segments<=3` row, which is the mixed
/// statement's metrics lane.
const METRICS_LANE_REQUESTS: u64 = 12;
const METRICS_LANE_BYTES: u64 = 3_213;

const RECORDED: &str = "\
Instant Sealed segments<=2: 422 query matched 3 segments, exceeding the limit of 2 | resolve=5/714 | l0=- predicted=- opened=-
Instant Sealed segments<=3: 200 | resolve=5/714 plan=3/1155 | l0=3 predicted=3 opened=3 fetched=3 pruned=0
Instant Sealed segments<=4: 200 | resolve=5/714 plan=3/1155 | l0=3 predicted=3 opened=3 fetched=3 pruned=0
Range Sealed segments<=2: 422 query matched 3 segments, exceeding the limit of 2 | resolve=5/714 | l0=- predicted=- opened=-
Range Sealed segments<=3: 200 | resolve=5/714 plan=3/1155 | l0=3 predicted=3 opened=3 fetched=3 pruned=0
Range Sealed segments<=4: 200 | resolve=5/714 plan=3/1155 | l0=3 predicted=3 opened=3 fetched=3 pruned=0
TwoSelectors Sealed segments<=2: 422 query matched 3 segments, exceeding the limit of 2 | resolve=4/603 | l0=- predicted=- opened=-
TwoSelectors Sealed segments<=3: 200 | resolve=4/603 plan=6/2310 | l0=3 predicted=3 opened=6 fetched=3 pruned=0
TwoSelectors Sealed segments<=4: 200 | resolve=4/603 plan=6/2310 | l0=3 predicted=3 opened=6 fetched=3 pruned=0
Mixed Sealed segments<=2: 422 query matched 3 segments, exceeding the limit of 2 | resolve=5/714 | l0=- predicted=- opened=-
Mixed Sealed segments<=3: 422 query matched 4 segments, exceeding the limit of 3 | resolve=9/1213 plan=3/1155 | l0=3 predicted=3 opened=3
Mixed Sealed segments<=4: 422 query matched 7 segments, exceeding the limit of 4 | resolve=9/1213 plan=3/1155 | l0=3 predicted=3 opened=3
Mixed Sealed segments<=5: 422 query matched 7 segments, exceeding the limit of 5 | resolve=9/1213 plan=3/1155 | l0=3 predicted=3 opened=3
Mixed Sealed segments<=6: 422 query matched 7 segments, exceeding the limit of 6 | resolve=9/1213 plan=3/1155 | l0=3 predicted=3 opened=3
Mixed Sealed segments<=7: 200 | resolve=9/1213 plan=7/3222 scan=4/2067 | l0=3 predicted=3 opened=3 fetched=7 pruned=0
Mixed Sealed segments<=8: 200 | resolve=9/1213 plan=7/3222 scan=4/2067 | l0=3 predicted=3 opened=3 fetched=7 pruned=0
Series Sealed segments<=2: 422 query matched 3 segments, exceeding the limit of 2 | resolve=5/714 | l0=- predicted=- opened=-
Series Sealed segments<=3: 200 | resolve=5/714 plan=3/1155 | l0=3 predicted=3 opened=3 fetched=3 pruned=0
Series Sealed segments<=4: 200 | resolve=5/714 plan=3/1155 | l0=3 predicted=3 opened=3 fetched=3 pruned=0
Labels Sealed segments<=2: 422 query matched 3 segments, exceeding the limit of 2 | resolve=4/603 | l0=- predicted=- opened=-
Labels Sealed segments<=3: 200 | resolve=4/603 plan=3/1155 | l0=3 predicted=3 opened=3 fetched=3 pruned=0
Labels Sealed segments<=4: 200 | resolve=4/603 plan=3/1155 | l0=3 predicted=3 opened=3 fetched=3 pruned=0
LabelValues Sealed segments<=2: 422 query matched 3 segments, exceeding the limit of 2 | resolve=5/714 | l0=- predicted=- opened=-
LabelValues Sealed segments<=3: 200 | resolve=5/714 plan=3/1155 | l0=3 predicted=3 opened=3 fetched=3 pruned=0
LabelValues Sealed segments<=4: 200 | resolve=5/714 plan=3/1155 | l0=3 predicted=3 opened=3 fetched=3 pruned=0
Instant Recent segments<=0: 200 | resolve=5/574 plan=2/770 | l0=2 predicted=2 opened=2 fetched=2 pruned=0
Instant Recent segments<=1: 200 | resolve=5/574 plan=2/770 | l0=2 predicted=2 opened=2 fetched=2 pruned=0
Instant Recent segments<=2: 200 | resolve=5/574 plan=2/770 | l0=2 predicted=2 opened=2 fetched=2 pruned=0
Instant Recent segments<=3: 200 | resolve=5/574 plan=2/770 | l0=2 predicted=2 opened=2 fetched=2 pruned=0
Range Recent segments<=0: 200 | resolve=5/574 plan=2/770 | l0=2 predicted=2 opened=2 fetched=2 pruned=0
Range Recent segments<=1: 200 | resolve=5/574 plan=2/770 | l0=2 predicted=2 opened=2 fetched=2 pruned=0
Range Recent segments<=2: 200 | resolve=5/574 plan=2/770 | l0=2 predicted=2 opened=2 fetched=2 pruned=0
Range Recent segments<=3: 200 | resolve=5/574 plan=2/770 | l0=2 predicted=2 opened=2 fetched=2 pruned=0
TwoSelectors Recent segments<=0: 200 | resolve=5/574 plan=4/1540 | l0=2 predicted=2 opened=4 fetched=2 pruned=0
TwoSelectors Recent segments<=1: 200 | resolve=5/574 plan=4/1540 | l0=2 predicted=2 opened=4 fetched=2 pruned=0
TwoSelectors Recent segments<=2: 200 | resolve=5/574 plan=4/1540 | l0=2 predicted=2 opened=4 fetched=2 pruned=0
TwoSelectors Recent segments<=3: 200 | resolve=5/574 plan=4/1540 | l0=2 predicted=2 opened=4 fetched=2 pruned=0
Mixed Recent segments<=0: 422 query matched 4 segments, exceeding the limit of 0 | resolve=10/1148 plan=2/770 | l0=2 predicted=2 opened=2
Mixed Recent segments<=3: 422 query matched 4 segments, exceeding the limit of 3 | resolve=10/1148 plan=2/770 | l0=2 predicted=2 opened=2
Mixed Recent segments<=4: 200 | resolve=10/1148 plan=4/1806 scan=2/1036 | l0=2 predicted=2 opened=2 fetched=4 pruned=0
Mixed Recent segments<=5: 200 | resolve=10/1148 plan=4/1806 scan=2/1036 | l0=2 predicted=2 opened=2 fetched=4 pruned=0
Series Recent segments<=0: 200 | resolve=5/574 plan=2/770 | l0=2 predicted=2 opened=2 fetched=2 pruned=0
Series Recent segments<=1: 200 | resolve=5/574 plan=2/770 | l0=2 predicted=2 opened=2 fetched=2 pruned=0
Series Recent segments<=2: 200 | resolve=5/574 plan=2/770 | l0=2 predicted=2 opened=2 fetched=2 pruned=0
Series Recent segments<=3: 200 | resolve=5/574 plan=2/770 | l0=2 predicted=2 opened=2 fetched=2 pruned=0
Labels Recent segments<=0: 200 | resolve=5/574 plan=2/770 | l0=2 predicted=2 opened=2 fetched=2 pruned=0
Labels Recent segments<=1: 200 | resolve=5/574 plan=2/770 | l0=2 predicted=2 opened=2 fetched=2 pruned=0
Labels Recent segments<=2: 200 | resolve=5/574 plan=2/770 | l0=2 predicted=2 opened=2 fetched=2 pruned=0
Labels Recent segments<=3: 200 | resolve=5/574 plan=2/770 | l0=2 predicted=2 opened=2 fetched=2 pruned=0
LabelValues Recent segments<=0: 200 | resolve=5/574 plan=2/770 | l0=2 predicted=2 opened=2 fetched=2 pruned=0
LabelValues Recent segments<=1: 200 | resolve=5/574 plan=2/770 | l0=2 predicted=2 opened=2 fetched=2 pruned=0
LabelValues Recent segments<=2: 200 | resolve=5/574 plan=2/770 | l0=2 predicted=2 opened=2 fetched=2 pruned=0
LabelValues Recent segments<=3: 200 | resolve=5/574 plan=2/770 | l0=2 predicted=2 opened=2 fetched=2 pruned=0
Instant Both segments<=2: 422 query matched 3 segments, exceeding the limit of 2 | resolve=7/1288 | l0=- predicted=- opened=-
Instant Both segments<=3: 200 | resolve=7/1288 plan=5/1925 | l0=5 predicted=5 opened=5 fetched=5 pruned=0
Instant Both segments<=4: 200 | resolve=7/1288 plan=5/1925 | l0=5 predicted=5 opened=5 fetched=5 pruned=0
Instant Both segments<=2 requests<=1: 422 query matched 3 segments, exceeding the limit of 2 | resolve=7/1288 | l0=- predicted=- opened=-
Instant Both segments<=2 bytes<=1: 422 query matched 3 segments, exceeding the limit of 2 | resolve=7/1288 | l0=- predicted=- opened=-
Instant Both segments<=3 requests<=1: 422 query issued 7 S3 requests, exceeding the budget of 1 | resolve=7/1288 | l0=- predicted=- opened=-
Instant Both segments<=3 bytes<=1: 422 query scanned 1673 bytes, exceeding the budget of 1 | resolve=7/1288 plan=1/385 | l0=5 predicted=5 opened=1
Range Both segments<=2: 422 query matched 3 segments, exceeding the limit of 2 | resolve=7/1288 | l0=- predicted=- opened=-
Range Both segments<=3: 200 | resolve=7/1288 plan=5/1925 | l0=5 predicted=5 opened=5 fetched=5 pruned=0
Range Both segments<=4: 200 | resolve=7/1288 plan=5/1925 | l0=5 predicted=5 opened=5 fetched=5 pruned=0
Range Both segments<=2 requests<=1: 422 query matched 3 segments, exceeding the limit of 2 | resolve=7/1288 | l0=- predicted=- opened=-
Range Both segments<=2 bytes<=1: 422 query matched 3 segments, exceeding the limit of 2 | resolve=7/1288 | l0=- predicted=- opened=-
Range Both segments<=3 requests<=1: 422 query issued 7 S3 requests, exceeding the budget of 1 | resolve=7/1288 | l0=- predicted=- opened=-
Range Both segments<=3 bytes<=1: 422 query scanned 1673 bytes, exceeding the budget of 1 | resolve=7/1288 plan=1/385 | l0=5 predicted=5 opened=1
TwoSelectors Both segments<=2: 422 query matched 3 segments, exceeding the limit of 2 | resolve=6/1177 | l0=- predicted=- opened=-
TwoSelectors Both segments<=3: 200 | resolve=6/1177 plan=10/3850 | l0=5 predicted=5 opened=10 fetched=5 pruned=0
TwoSelectors Both segments<=4: 200 | resolve=6/1177 plan=10/3850 | l0=5 predicted=5 opened=10 fetched=5 pruned=0
TwoSelectors Both segments<=2 requests<=1: 422 query matched 3 segments, exceeding the limit of 2 | resolve=6/1177 | l0=- predicted=- opened=-
TwoSelectors Both segments<=2 bytes<=1: 422 query matched 3 segments, exceeding the limit of 2 | resolve=6/1177 | l0=- predicted=- opened=-
TwoSelectors Both segments<=3 requests<=1: 422 query issued 6 S3 requests, exceeding the budget of 1 | resolve=6/1177 | l0=- predicted=- opened=-
TwoSelectors Both segments<=3 bytes<=1: 422 query scanned 1562 bytes, exceeding the budget of 1 | resolve=6/1177 plan=2/770 | l0=5 predicted=5 opened=2
Mixed Both segments<=2: 422 query matched 3 segments, exceeding the limit of 2 | resolve=7/1288 | l0=- predicted=- opened=-
Mixed Both segments<=3: 422 query matched 4 segments, exceeding the limit of 3 | resolve=13/2361 plan=5/1925 | l0=5 predicted=5 opened=5
Mixed Both segments<=4: 422 query matched 11 segments, exceeding the limit of 4 | resolve=13/2361 plan=5/1925 | l0=5 predicted=5 opened=5
Mixed Both segments<=5: 422 query matched 11 segments, exceeding the limit of 5 | resolve=13/2361 plan=5/1925 | l0=5 predicted=5 opened=5
Mixed Both segments<=10: 422 query matched 11 segments, exceeding the limit of 10 | resolve=13/2361 plan=5/1925 | l0=5 predicted=5 opened=5
Mixed Both segments<=11: 200 | resolve=13/2361 plan=11/5028 scan=6/3103 | l0=5 predicted=5 opened=5 fetched=11 pruned=0
Mixed Both segments<=12: 200 | resolve=13/2361 plan=11/5028 scan=6/3103 | l0=5 predicted=5 opened=5 fetched=11 pruned=0
Mixed Both segments<=2 requests<=1: 422 query matched 3 segments, exceeding the limit of 2 | resolve=7/1288 | l0=- predicted=- opened=-
Mixed Both segments<=2 bytes<=1: 422 query matched 3 segments, exceeding the limit of 2 | resolve=7/1288 | l0=- predicted=- opened=-
Mixed Both segments<=3 requests<=1: 422 query issued 7 S3 requests, exceeding the budget of 1 | resolve=7/1288 | l0=- predicted=- opened=-
Mixed Both segments<=3 bytes<=1: 422 query scanned 1673 bytes, exceeding the budget of 1 | resolve=7/1288 plan=1/385 | l0=5 predicted=5 opened=1
Mixed Both segments<=3 requests<=12: 422 query matched 4 segments, exceeding the limit of 3 | resolve=13/2361 plan=5/1925 | l0=5 predicted=5 opened=5
Mixed Both segments<=3 bytes<=3213: 422 query matched 4 segments, exceeding the limit of 3 | resolve=13/2361 plan=5/1925 | l0=5 predicted=5 opened=5
Mixed Both segments<=10 requests<=12: 422 query issued 18 S3 requests, exceeding the budget of 12 | resolve=13/2361 plan=5/1925 | l0=5 predicted=5 opened=5
Mixed Both segments<=10 bytes<=3213: 422 query matched 11 segments, exceeding the limit of 10 | resolve=13/2361 plan=5/1925 | l0=5 predicted=5 opened=5
Mixed Both segments<=11 requests<=12: 422 query issued 18 S3 requests, exceeding the budget of 12 | resolve=13/2361 plan=5/1925 | l0=5 predicted=5 opened=5
Mixed Both segments<=11 bytes<=3213: 422 query scanned 2109 bytes, exceeding the budget of 0 | resolve=13/2361 plan=6/2443 scan=1/518 | l0=5 predicted=5 opened=5
Series Both segments<=2: 422 query matched 3 segments, exceeding the limit of 2 | resolve=7/1288 | l0=- predicted=- opened=-
Series Both segments<=3: 200 | resolve=7/1288 plan=5/1925 | l0=5 predicted=5 opened=5 fetched=5 pruned=0
Series Both segments<=4: 200 | resolve=7/1288 plan=5/1925 | l0=5 predicted=5 opened=5 fetched=5 pruned=0
Series Both segments<=2 requests<=1: 422 query matched 3 segments, exceeding the limit of 2 | resolve=7/1288 | l0=- predicted=- opened=-
Series Both segments<=2 bytes<=1: 422 query matched 3 segments, exceeding the limit of 2 | resolve=7/1288 | l0=- predicted=- opened=-
Series Both segments<=3 requests<=1: 422 query issued 7 S3 requests, exceeding the budget of 1 | resolve=7/1288 | l0=- predicted=- opened=-
Series Both segments<=3 bytes<=1: 422 query scanned 1673 bytes, exceeding the budget of 1 | resolve=7/1288 plan=1/385 | l0=5 predicted=5 opened=1
Labels Both segments<=2: 422 query matched 3 segments, exceeding the limit of 2 | resolve=6/1177 | l0=- predicted=- opened=-
Labels Both segments<=3: 200 | resolve=6/1177 plan=5/1925 | l0=5 predicted=5 opened=5 fetched=5 pruned=0
Labels Both segments<=4: 200 | resolve=6/1177 plan=5/1925 | l0=5 predicted=5 opened=5 fetched=5 pruned=0
Labels Both segments<=2 requests<=1: 422 query matched 3 segments, exceeding the limit of 2 | resolve=6/1177 | l0=- predicted=- opened=-
Labels Both segments<=2 bytes<=1: 422 query matched 3 segments, exceeding the limit of 2 | resolve=6/1177 | l0=- predicted=- opened=-
Labels Both segments<=3 requests<=1: 422 query issued 6 S3 requests, exceeding the budget of 1 | resolve=6/1177 | l0=- predicted=- opened=-
Labels Both segments<=3 bytes<=1: 422 query scanned 1562 bytes, exceeding the budget of 1 | resolve=6/1177 plan=1/385 | l0=5 predicted=5 opened=1
LabelValues Both segments<=2: 422 query matched 3 segments, exceeding the limit of 2 | resolve=7/1288 | l0=- predicted=- opened=-
LabelValues Both segments<=3: 200 | resolve=7/1288 plan=5/1925 | l0=5 predicted=5 opened=5 fetched=5 pruned=0
LabelValues Both segments<=4: 200 | resolve=7/1288 plan=5/1925 | l0=5 predicted=5 opened=5 fetched=5 pruned=0
LabelValues Both segments<=2 requests<=1: 422 query matched 3 segments, exceeding the limit of 2 | resolve=7/1288 | l0=- predicted=- opened=-
LabelValues Both segments<=2 bytes<=1: 422 query matched 3 segments, exceeding the limit of 2 | resolve=7/1288 | l0=- predicted=- opened=-
LabelValues Both segments<=3 requests<=1: 422 query issued 7 S3 requests, exceeding the budget of 1 | resolve=7/1288 | l0=- predicted=- opened=-
LabelValues Both segments<=3 bytes<=1: 422 query scanned 1673 bytes, exceeding the budget of 1 | resolve=7/1288 plan=1/385 | l0=5 predicted=5 opened=1
";

#[tokio::test]
async fn admission_after_resolve_refuses_exactly_what_it_refused_before() {
    let mut observed = String::new();
    for segments in [Segments::Sealed, Segments::Recent, Segments::Both] {
        let store = fixture(segments).await;
        for statement in [
            Statement::Instant,
            Statement::Range,
            Statement::TwoSelectors,
            Statement::Mixed,
            Statement::Series,
            Statement::Labels,
            Statement::LabelValues,
        ] {
            for limits in cases(segments, statement) {
                let line = observe(&store, segments, statement, limits).await;
                writeln!(observed, "{line}").expect("write");
            }
        }
    }
    for (row, (was, is)) in RECORDED.lines().zip(observed.lines()).enumerate() {
        assert_eq!(is, was, "row {row}");
    }
    assert_eq!(
        observed.lines().count(),
        RECORDED.lines().count(),
        "every recorded row is observed, and nothing else:\n{observed}"
    );
}

/// The one instant answer's value: how many samples of `m` it counted.
fn counted(value: &Value) -> f64 {
    match value {
        Value::Vector(samples) => {
            assert_eq!(samples.len(), 1);
            samples[0].value
        }
        other => panic!("expected an instant vector, got {other:?}"),
    }
}

/// A statement admission refuses is billed for the resolve it ran: the
/// refused run's usage record equals the resolve phase of the same statement
/// when it is admitted, and nothing else. On the mixed statement the log
/// lane's refusal bills the whole metrics lane and the log lane's resolve.
#[tokio::test]
async fn a_refused_statement_still_reports_its_resolve_spend() {
    let store = fixture(Segments::Both).await;
    let admitted_phases = |statement: Statement| {
        let store = Arc::clone(&store);
        async move {
            let live = LiveQueryAccounting::new();
            run(
                &engine(&store, Limits::segments(100)).with_live_usage(&live),
                statement,
            )
            .await
            .expect("admitted");
            live.phase_snapshot()
        }
    };
    for statement in [
        Statement::Instant,
        Statement::Range,
        Statement::TwoSelectors,
        Statement::Series,
        Statement::Labels,
        Statement::LabelValues,
    ] {
        let resolve = *admitted_phases(statement).await.phase(QueryPhase::Resolve);
        let refused = serve(&engine(&store, Limits::segments(2)), statement).await;
        assert_eq!(
            refused.refusal,
            Some((
                422,
                "query matched 3 segments, exceeding the limit of 2".to_string()
            )),
            "{statement:?}"
        );
        let (status, spend) = refused.usage;
        assert_eq!(status, UsageStatus::Error, "{statement:?}");
        assert!(spend.total_s3_requests() > 0, "{statement:?}");
        assert!(spend.total_s3_bytes() > 0, "{statement:?}");
        assert_eq!(
            (spend.total_s3_requests(), spend.total_s3_bytes()),
            (resolve.total_s3_requests(), resolve.total_s3_bytes()),
            "{statement:?}"
        );
    }

    let metrics_lane = admitted_phases(Statement::Instant).await.pooled();
    let both_resolves = *admitted_phases(Statement::Mixed)
        .await
        .phase(QueryPhase::Resolve);
    let metrics_resolve = *admitted_phases(Statement::Instant)
        .await
        .phase(QueryPhase::Resolve);
    let refused = serve(&engine(&store, Limits::segments(3)), Statement::Mixed).await;
    assert_eq!(
        refused.refusal,
        Some((
            422,
            "query matched 4 segments, exceeding the limit of 3".to_string()
        )),
        "the log lane's own admission"
    );
    let log_resolve_requests =
        both_resolves.total_s3_requests() - metrics_resolve.total_s3_requests();
    let log_resolve_bytes = both_resolves.total_s3_bytes() - metrics_resolve.total_s3_bytes();
    assert!(log_resolve_requests > 0);
    assert_eq!(
        (
            refused.usage.1.total_s3_requests(),
            refused.usage.1.total_s3_bytes()
        ),
        (
            metrics_lane.total_s3_requests() + log_resolve_requests,
            metrics_lane.total_s3_bytes() + log_resolve_bytes
        )
    );
}

/// Runs the instant statement while its first resolve goes stale: 2 of the 5
/// segments are sealed when it resolves, the first GET of a sealed segment is
/// held, a fold seals the other 3, and the held GET then finds nothing.
async fn stale_run(
    max_segments: usize,
    not_found: Occurrence,
) -> (
    Result<(Value, QueryStats), QueryError>,
    PhaseAccountingSnapshot,
    u64,
) {
    let memory = Arc::new(MemoryStore::new());
    let mut sealed_key = String::new();
    for seq in 1..=2 {
        sealed_key = publish_metrics(memory.as_ref(), seq, SEALED_HOUR).await;
    }
    for seq in 11..=13 {
        publish_metrics(memory.as_ref(), seq, RECENT_HOUR).await;
    }
    // Folded before the fault plan exists, so the fold's own GETs count
    // toward no occurrence.
    let unfaulted: Arc<dyn ObjectStoreBackend> = memory.clone();
    fold(&unfaulted, Signal::Metrics, SEALED_HOUR).await;
    drop(unfaulted);
    let memory = Arc::try_unwrap(memory)
        .ok()
        .expect("the fold kept no store handle");
    let faulty = Arc::new(FaultStore::new(
        memory,
        FaultPlan::empty().with_rule(
            Rule::new(Op::Get, ScriptedFault::NotFoundBlip)
                .with_key_contains(sealed_key.clone())
                .with_occurrence(not_found),
        ),
    ));
    let store: Arc<dyn ObjectStoreBackend> = faulty.clone();
    let gate = faulty.hold(Op::Get, Some(sealed_key), Occurrence::Nth(1));

    let catalog = Catalog::new(
        Arc::clone(&store),
        CatalogConfig {
            // The second resolve reads the HEAD the second fold wrote.
            head_cache_ttl_ns: 0,
            ..CatalogConfig::default()
        },
    )
    .expect("catalog");
    let live = LiveQueryAccounting::new();
    let engine = QueryEngine::new(
        Arc::new(catalog),
        Arc::clone(&store),
        Limits::segments(max_segments).config(),
    )
    .with_live_usage(&live);
    let mut query = tokio::spawn(async move {
        engine
            .instant_with_stats(
                tenant().hash(),
                Statement::Instant.promql(),
                window().end_ns / 1_000_000,
                &[],
                now_at_seal(RECENT_HOUR),
                DEADLINE,
            )
            .await
    });
    let blips = || faulty.fault_count(Op::Get, FaultKind::NotFoundBlip);
    let outcome = tokio::select! {
        refused_before_any_fetch = &mut query => refused_before_any_fetch,
        () = gate.wait_until_held(1) => {
            fold(&store, Signal::Metrics, RECENT_HOUR).await;
            assert_eq!(blips(), 0, "the second fold took no fault");
            for id in gate.held() {
                assert!(gate.release(id));
            }
            query.await
        }
    }
    .expect("query task");
    (outcome, live.phase_snapshot(), blips())
}

/// A resolve whose snapshot went stale is followed by a second resolve, and
/// each is admitted on its own segments: the first on its 2 sealed ones before
/// any object is opened, the second on the 5 sealed by then.
#[tokio::test]
async fn a_stale_snapshot_is_resolved_again_and_admitted_once_per_resolve() {
    let refusal = |outcome: Result<(Value, QueryStats), QueryError>| {
        outcome.expect_err("refused").to_string()
    };
    let resolve_requests =
        |phases: &PhaseAccountingSnapshot| phases.phase(QueryPhase::Resolve).total_s3_requests();
    let opened = |phases: &PhaseAccountingSnapshot| {
        phases.pooled().total_s3_requests() - resolve_requests(phases)
    };

    // Under the first resolve's count: refused there, with no segment opened,
    // so nothing goes stale and nothing is resolved again.
    let (outcome, first_only, blips) = stale_run(1, Occurrence::Nth(1)).await;
    assert_eq!(
        refusal(outcome),
        "query matched 2 segments, exceeding the limit of 1"
    );
    assert_eq!((blips, opened(&first_only)), (0, 0));

    // Admits the first resolve and not the second: the refusal counts the
    // second resolve's segments, and both resolves are paid for.
    let (outcome, both, blips) = stale_run(2, Occurrence::Nth(1)).await;
    assert_eq!(
        refusal(outcome),
        "query matched 5 segments, exceeding the limit of 2"
    );
    assert_eq!(blips, 1);
    assert!(resolve_requests(&both) > resolve_requests(&first_only));
    let opened_before_the_blip = opened(&both);

    // Admits both: the answer is the second attempt's, over all 5 segments,
    // and its stats leave the first attempt's spend to the live view.
    let (outcome, all, blips) = stale_run(5, Occurrence::Nth(1)).await;
    let (value, stats) = outcome.expect("admitted twice");
    assert_eq!(counted(&value).to_bits(), 5.0f64.to_bits());
    assert_eq!(stats.segments_fetched, 5);
    assert_eq!(blips, 1);
    assert_eq!(resolve_requests(&all), resolve_requests(&both));
    assert_eq!(
        resolve_requests(&stats.phase_accounting),
        resolve_requests(&all) - resolve_requests(&first_only),
        "exactly one resolve per attempt"
    );
    assert!(opened(&all) > opened_before_the_blip);

    // The object stays gone: two attempts, two blips, no third resolve.
    let (outcome, gone, blips) = stale_run(5, Occurrence::Always).await;
    assert!(matches!(outcome, Err(QueryError::SnapshotInvalidated)));
    assert_eq!(blips, 2);
    assert_eq!(resolve_requests(&gone), resolve_requests(&all));
}
