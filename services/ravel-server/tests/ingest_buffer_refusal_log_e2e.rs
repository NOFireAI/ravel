//! A running server writes `ingest buffer refusing requests` after it refused
//! an HTTP write for `--max-ingest-buffer-bytes`, with the readings of all
//! three routers, and `ingest buffer refusals ended` 10 s later (ADR-5567
//! decision 4).
#![allow(clippy::expect_used)]

use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::AnyValue;
use opentelemetry_proto::tonic::common::v1::any_value::Value as AnyValueKind;
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};
use prost::Message;
use ravel_object_store::ObjectStoreBackend;
use ravel_object_store::fault::{FaultPlan, FaultStore, Occurrence, Op};
use ravel_object_store::memory::MemoryStore;
use ravel_server::{IngestByteBudgetLimit, Mode, ServerConfig};
use tracing_subscriber::fmt::MakeWriter;

#[path = "support/delta_ingest.rs"]
mod support;

const REFUSING: &str = "ingest buffer refusing requests";
const ENDED: &str = "ingest buffer refusals ended";
const LIMIT: u64 = 16_384;
/// Ends a wait that would otherwise hang the test.
const GIVE_UP: Duration = Duration::from_secs(30);

/// The lines written on this thread, where the test's runtime runs the server.
#[derive(Clone, Default)]
struct CapturedLog(Arc<Mutex<Vec<u8>>>);

impl CapturedLog {
    fn lines(&self, message: &str) -> Vec<String> {
        let bytes = self.0.lock().expect("log buffer").clone();
        let text = String::from_utf8(bytes).expect("utf-8");
        let lines = text.lines().filter(|line| line.contains(message));
        lines.map(str::to_string).collect()
    }
}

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

fn now_ns() -> u64 {
    support::base_s() as u64 * 1_000_000_000
}

fn metrics_body(points: i64) -> Vec<u8> {
    let points: Vec<(i64, f64)> = (0..points).map(|i| (support::base_s() + i, 1.0)).collect();
    support::request(vec![support::gauge("g", &points)]).encode_to_vec()
}

fn logs_body(rows: u64, body_bytes: usize) -> Vec<u8> {
    let log_records = (0..rows).map(|row| LogRecord {
        time_unix_nano: now_ns() + row,
        body: Some(AnyValue {
            value: Some(AnyValueKind::StringValue("x".repeat(body_bytes))),
        }),
        ..Default::default()
    });
    let scope_logs = vec![ScopeLogs {
        log_records: log_records.collect(),
        ..Default::default()
    }];
    let resource_logs = vec![ResourceLogs {
        scope_logs,
        ..Default::default()
    }];
    ExportLogsServiceRequest { resource_logs }.encode_to_vec()
}

fn traces_body(spans: u8) -> Vec<u8> {
    let spans = (1..=spans).map(|id| Span {
        trace_id: vec![id; 16],
        span_id: vec![id; 8],
        name: "work".to_string(),
        start_time_unix_nano: now_ns(),
        end_time_unix_nano: now_ns() + 1_000,
        ..Default::default()
    });
    let scope_spans = vec![ScopeSpans {
        spans: spans.collect(),
        ..Default::default()
    }];
    let resource_spans = vec![ResourceSpans {
        scope_spans,
        ..Default::default()
    }];
    ExportTraceServiceRequest { resource_spans }.encode_to_vec()
}

async fn post(base: &str, signal: &str, body: Vec<u8>) -> u16 {
    let response = reqwest::Client::new()
        .post(format!("{base}/v1/{signal}"))
        .header("authorization", format!("Bearer {}", support::TOKEN))
        .header("content-type", "application/x-protobuf")
        .header("x-ravel-ingest-mode", "buffered")
        .body(body)
        .send()
        .await
        .expect("export completes");
    response.status().as_u16()
}

/// The value of one `/metrics` sample.
async fn sample(base: &str, name: &str) -> u64 {
    let page = reqwest::get(format!("{base}/metrics"))
        .await
        .expect("metrics request completes")
        .text()
        .await
        .expect("metrics body is text");
    let series = format!("{name}{{mode=\"gateway\"}} ");
    let value = page.lines().find_map(|line| line.strip_prefix(&series));
    let value = value.unwrap_or_else(|| panic!("no sample {name}"));
    value.parse().expect("a whole number")
}

/// Moves tokio's clock `seconds` ticks on, letting the watch run after each.
/// No request is open meanwhile.
async fn tick(seconds: u32) {
    tokio::time::pause();
    for _ in 0..seconds {
        tokio::time::advance(Duration::from_secs(1)).await;
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
    }
    tokio::time::resume();
}

fn field<'a>(line: &'a str, name: &str) -> &'a str {
    let mut values = line
        .split(' ')
        .filter_map(|word| word.strip_prefix(name)?.strip_prefix('='));
    let value = values.next().unwrap_or_else(|| panic!("{name}: {line}"));
    assert_eq!(values.next(), None, "{name} is there once: {line}");
    value
}

/// Sends the log lines of this thread to `log` until the guard is dropped.
fn capture(log: &CapturedLog) -> tracing::subscriber::DefaultGuard {
    tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_writer(log.clone())
            .with_max_level(tracing::Level::INFO)
            .with_ansi(false)
            .finish(),
    )
}

/// The watch ends with the server: a period that is open at a graceful shutdown
/// gets no closing line. The test below shows that the line comes within the
/// same 12 ticks while the server runs.
#[tokio::test]
async fn shutdown_ends_the_watch() {
    for mode in [Mode::Gateway, Mode::All] {
        let log = CapturedLog::default();
        let _guard = capture(&log);
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let config = ServerConfig {
            ingest_buffer_budget_limit: IngestByteBudgetLimit::Bounded(LIMIT),
            ..support::config(mode)
        };
        let running = support::start(&store, config).await;
        let base = format!("http://{}", running.http_addr);

        assert_eq!(post(&base, "logs", logs_body(1, 20_000)).await, 429);
        tick(1).await;
        assert_eq!(log.lines(REFUSING).len(), 1, "{mode:?}: a period is open");
        support::stop(running).await;
        tick(12).await;
        assert_eq!(log.lines(ENDED), [] as [&str; 0], "{mode:?}");
    }
}

#[tokio::test]
async fn a_refused_http_write_writes_the_pair_of_lines() {
    let log = CapturedLog::default();
    let _guard = capture(&log);
    let faults = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
    let commits = faults.hold(Op::Put, Some("/c/".to_string()), Occurrence::Always);
    let store: Arc<dyn ObjectStoreBackend> = faults.clone();
    let config = ServerConfig {
        ingest_buffer_budget_limit: IngestByteBudgetLimit::Bounded(LIMIT),
        ..support::config(Mode::Gateway)
    };
    let running = support::start(&store, config).await;
    let base = format!("http://{}", running.http_addr);

    // One flush of each signal stays open on shard 0, its commit record held.
    assert_eq!(post(&base, "metrics", metrics_body(2)).await, 200);
    assert_eq!(post(&base, "logs", logs_body(5, 1_000)).await, 200);
    assert_eq!(post(&base, "traces", traces_body(3)).await, 200);
    tokio::time::timeout(GIVE_UP, commits.wait_until_held(3))
        .await
        .expect("each signal reaches its commit record PUT");
    let held = sample(&base, "ravel_ingest_buffer_bytes").await;
    tick(1).await;
    assert_eq!(log.lines(REFUSING), [] as [&str; 0], "nothing refused yet");

    assert_eq!(post(&base, "logs", logs_body(1, 16_000)).await, 429);
    assert_eq!(sample(&base, "ravel_ingest_buffer_shed_total").await, 1);
    tick(1).await;
    let lines = log.lines(REFUSING);
    assert_eq!(lines.len(), 1, "{lines:?}");
    let line = &lines[0];
    assert!(line.contains(" WARN "), "{line}");
    let number = |name: &str| field(line, name).parse::<u64>().expect("a whole number");
    assert_eq!(number("refused"), 1);
    assert_eq!(number("buffer_bytes"), held);
    assert!((held..=LIMIT).contains(&number("buffer_peak_bytes")));
    assert_eq!(number("limit_bytes"), LIMIT);
    for (signal, rows) in [("metrics", 2), ("logs", 5), ("spans", 3)] {
        assert_eq!(number(&format!("{signal}_unwritten_rows")), rows);
        assert_eq!(field(line, &format!("{signal}_open_flushes")), "0:1");
        number(&format!("{signal}_oldest_unwritten_ms"));
    }
    for name in [support::TENANT, "tenant", "t/"] {
        assert!(!line.contains(name), "{name:?} is in {line}");
    }

    tick(12).await;
    let ended = log.lines(ENDED);
    assert_eq!(ended.len(), 1, "{ended:?}");
    assert!(ended[0].contains(" INFO "), "{ended:?}");
    assert_eq!(field(&ended[0], "refused"), "1");
    assert_eq!(field(&ended[0], "duration_ms"), "0");
    assert_eq!(log.lines(REFUSING).len(), 1, "one pair");

    for (id, _, _) in commits.held_details() {
        commits.release(id);
    }
    support::stop(running).await;
}
