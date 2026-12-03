//! Tests for `metricsbench_flight_sql` and its library,
//! `ravel_bench::metrics_flight_sql` (issue #4820, ADR-4802 task B1), behind
//! the `flight-lane` feature.
//!
//! The client exists to send one statement with the metadata ravel-sql's
//! Flight service reads (`x-ravel-query-id`, `x-ravel-start`, `x-ravel-end`)
//! and to report how it ended, so these tests serve ravel-sql's real
//! [`RavelFlightSqlService`] on a `tonic` listener on `127.0.0.1:0` over a
//! `MemoryStore` tenant, as `sql_latency_flight_smoke.rs` does, and capture
//! the service's statement figures line with a subscriber, as ravel-sql's
//! `flight_statement_figures.rs` does.
//!
//! The dataset's records land in ingest-hour bucket 0 near the epoch and the
//! service's clock is frozen at 4 hours, so a window of 0 to 14400 seconds
//! holds every record, while 7200 to 10800 seconds and the server's default
//! window (the hour before its clock) hold none. That difference is what
//! shows the window metadata reached the server.
//!
//! The real service fails a statement only at `GetFlightInfo` for the cases
//! these tests can provoke, so F7 serves a fake Flight SQL service that fails
//! at `DoGet` or while its stream is drained, and records every call's
//! metadata.
#![cfg(feature = "flight-lane")]
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::HashMap;
use std::io;
use std::path::Path;
use std::process::{Command, Output};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::error::FlightError;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::sql::server::FlightSqlService;
use arrow_flight::sql::{CommandStatementQuery, ProstMessageExt, SqlInfo, TicketStatementQuery};
use arrow_flight::{FlightData, FlightDescriptor, FlightEndpoint, FlightInfo, Ticket};
use datafusion::arrow::array::{ArrayRef, Int64Array, RecordBatch};
use futures::{Stream, StreamExt};
use prost::Message;
use ravel_bench::metrics_flight_sql::{
    FlightStatement, FlightStatementResult, Outcome, Phase, SCHEMA, run_flight_statement,
    valid_query_id,
};
use ravel_bench::sql_corpus::{CorpusEntry, Modification};
use ravel_bench::sql_latency::{GenerateConfig, run_generated};
use ravel_object_store::ObjectStoreBackend;
use ravel_object_store::memory::MemoryStore;
use ravel_query::{
    DEFAULT_FETCH_CONCURRENCY, LogSegmentFetcher, QueryAdmissionController, QueryConcurrencyLimit,
    SegmentFetcher,
};
use ravel_sql::{
    DEFAULT_MAX_QUERY_BYTES, FlightAuth, FlightClock, FlightSqlConfig, RavelFlightSqlService,
    SpanSegmentFetcher, SqlConfig, SqlExecutor,
};
use ravel_types::accounting::NoopQueryCostRecorder;
use ravel_types::cost_profile::StoreCostProfile;
use ravel_types::{TenantHash, TenantId};
use tonic::metadata::MetadataMap;
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;
use tracing::Level;
use tracing_subscriber::fmt::MakeWriter;

/// The service's frozen clock: 4 hours past the epoch.
const NOW_NS: i64 = 4 * 3_600_000_000_000;

/// The bearer credential the served tenant answers to.
const TOKEN: &str = "metricsbench-flight-token-4820";

/// The environment variable the bin reads the credential from.
const TOKEN_ENV: &str = "METRICSBENCH_FLIGHT_SQL_TEST_TOKEN";

/// Records written, split across three RLOG objects.
const RECORDS: usize = 60;
const RECORDS_PER_OBJECT: usize = 20;

/// The figures line's target as the text formatter prints it.
const FIGURES: &str = " ravel_sql::flight::figures: ";

/// The out file's keys, in the order the bin writes them.
const KEYS: [&str; 11] = [
    "schema",
    "query_id",
    "outcome",
    "phase",
    "do_get_sent",
    "grpc_code",
    "message",
    "rows",
    "batches",
    "endpoints",
    "client_elapsed_ms",
];

// ---------------------------------------------------------------------------
// The two deployment-owned traits, as fixed test doubles
// ---------------------------------------------------------------------------

/// A tenant resolver over a fixed `Bearer <token>` map, deny by default.
struct FixedAuth(HashMap<String, TenantHash>);

impl FlightAuth for FixedAuth {
    fn tenant(&self, metadata: &MetadataMap) -> Result<TenantHash, tonic::Status> {
        let raw = metadata
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .ok_or_else(|| tonic::Status::unauthenticated("missing tenant credentials"))?;
        self.0
            .get(raw)
            .copied()
            .ok_or_else(|| tonic::Status::unauthenticated("invalid tenant credentials"))
    }

    fn min_commit_tokens(
        &self,
        _metadata: &MetadataMap,
    ) -> Result<Vec<ravel_sql::MinCommitToken>, tonic::Status> {
        Ok(Vec::new())
    }

    fn audit_subject(
        &self,
        _metadata: &MetadataMap,
    ) -> Result<Option<ravel_sql::flight::AuditSubject>, tonic::Status> {
        Ok(None)
    }
}

/// A clock frozen at the dataset's query clock, so ticket expiry and the
/// default window are deterministic.
struct FrozenClock(i64);

impl FlightClock for FrozenClock {
    fn now_ns(&self) -> i64 {
        self.0
    }
}

// ---------------------------------------------------------------------------
// Log capture
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct CapturedLog(Arc<Mutex<Vec<u8>>>);

impl io::Write for CapturedLog {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0
            .lock()
            .expect("log buffer lock")
            .extend_from_slice(buf);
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

impl CapturedLog {
    fn new() -> Self {
        CapturedLog(Arc::new(Mutex::new(Vec::new())))
    }

    /// The figures lines captured so far.
    fn figures_lines(&self) -> Vec<String> {
        let bytes = self.0.lock().expect("log buffer lock").clone();
        String::from_utf8(bytes)
            .expect("utf-8 log")
            .lines()
            .filter(|line| line.contains(FIGURES))
            .map(str::to_string)
            .collect()
    }

    /// The figures lines for `id`.
    fn lines_for(&self, id: &str) -> Vec<String> {
        self.figures_lines()
            .into_iter()
            .filter(|line| line.contains(&format!("query_id={id} ")))
            .collect()
    }

    fn subscriber(&self) -> impl tracing::Subscriber + Send + Sync + 'static {
        tracing_subscriber::fmt()
            .with_writer(self.clone())
            .with_max_level(Level::INFO)
            .with_ansi(false)
            .without_time()
            .finish()
    }
}

/// Wait, bounded, until the server has logged a figures line for `id`, and
/// return every line it logged for that id. The line is written when the
/// server drops the statement's stream, which can trail the client's end of
/// stream by a scheduler turn.
async fn settled_lines(log: &CapturedLog, id: &str) -> Vec<String> {
    for _ in 0..500 {
        let lines = log.lines_for(id);
        if !lines.is_empty() {
            // One more turn, so a second line written just after the first
            // would be seen too.
            tokio::time::sleep(Duration::from_millis(20)).await;
            return log.lines_for(id);
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    log.lines_for(id)
}

// ---------------------------------------------------------------------------
// Fixture
// ---------------------------------------------------------------------------

/// Publish a three-object logs dataset for one tenant by running the
/// generated lane over a throwaway one-statement corpus, and return the tenant
/// it minted.
async fn publish_dataset(store: Arc<dyn ObjectStoreBackend>) -> TenantId {
    let report = run_generated(&GenerateConfig {
        store,
        store_backend: "memory".to_string(),
        region: "n/a".to_string(),
        endpoint: "n/a".to_string(),
        entries: vec![CorpusEntry {
            id: "seed".to_string(),
            sql: "SELECT count(*) FROM logs".to_string(),
            constructs: vec!["count".to_string()],
            expected_rows: Some(1),
            upstream_id: None,
            modified: Modification::Verbatim,
            required_declarations: Vec::new(),
            class: None,
        }],
        runs: 1,
        records: RECORDS,
        records_per_object: RECORDS_PER_OBJECT,
        extra_attrs: 2,
        max_query_bytes: DEFAULT_MAX_QUERY_BYTES,
        cache_bytes: 0,
        deadline: Duration::from_secs(30),
        continue_on_error: false,
        fetch_concurrency: DEFAULT_FETCH_CONCURRENCY,
        sql_partition_count: None,
        store_get_concurrency: None,
        progress_jsonl: None,
        tenant_max_bytes: ravel_bench::sql_latency::DEFAULT_TENANT_MAX_BYTES,
        parallel_final_aggregation: false,
        max_segments: ravel_query::DEFAULT_MAX_SEGMENTS,
        explain_dir: None,
        warm_catalog: false,
        logs_suffix_len: None,
        logs_request_cost_bytes: None,
        logs_fetch_policy: ravel_query::LogsFetchPolicy::ByteMinimal,
        logs_block_range_threshold: None,
        store_cost_profile: StoreCostProfile::reference(),
    })
    .await
    .expect("generated lane publishes the dataset");
    assert_eq!(
        report.dataset.object_count, 3,
        "{RECORDS} records at {RECORDS_PER_OBJECT} per object is 3 objects"
    );
    assert_eq!(
        report.dataset.rows, RECORDS as u64,
        "every record is durable"
    );
    TenantId::new(report.provenance.dataset_id)
}

/// Serve ravel-sql's Flight SQL service over `store` for `tenant` on an
/// ephemeral loopback port. Returns the bound address; the server task is
/// detached and dies with its runtime.
async fn serve_flight(
    store: Arc<dyn ObjectStoreBackend>,
    tenant: &TenantId,
) -> std::net::SocketAddr {
    let catalog = Arc::new(
        ravel_catalog::Catalog::new(Arc::clone(&store), ravel_catalog::CatalogConfig::default())
            .expect("catalog"),
    );
    let executor = Arc::new(SqlExecutor::new(
        catalog,
        SegmentFetcher::new(Arc::clone(&store)),
        LogSegmentFetcher::new(Arc::clone(&store)),
        SpanSegmentFetcher::new(Arc::clone(&store)),
        SqlConfig::default(),
        1 << 30,
    ));
    let mut tenants = HashMap::new();
    tenants.insert(format!("Bearer {TOKEN}"), tenant.hash());
    let service = RavelFlightSqlService::new(
        executor,
        Arc::new(FixedAuth(tenants)),
        Arc::new(FrozenClock(NOW_NS)),
        FlightSqlConfig {
            max_deadline: Duration::from_secs(30),
            ..FlightSqlConfig::default()
        },
        Arc::new(NoopQueryCostRecorder),
        QueryAdmissionController::shared(QueryConcurrencyLimit::Unlimited),
    );

    let incoming =
        TcpIncoming::bind("127.0.0.1:0".parse().expect("loopback addr")).expect("bind listener");
    let addr = incoming.local_addr().expect("listener local addr");
    tokio::spawn(async move {
        Server::builder()
            .add_service(arrow_flight::flight_service_server::FlightServiceServer::new(service))
            .serve_with_incoming(incoming)
            .await
            .expect("serve Flight SQL");
    });
    addr
}

/// Publish the dataset and serve it from a runtime on its own thread, with
/// `log` as that thread's default subscriber, so a blocking child-process call
/// on the test thread cannot stall the server. The thread is detached and
/// ends with the test process.
fn serve_on_thread(log: CapturedLog) -> std::net::SocketAddr {
    let (sent, received) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        tracing::subscriber::with_default(log.subscriber(), || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("server runtime");
            rt.block_on(async move {
                let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
                let tenant = publish_dataset(Arc::clone(&store)).await;
                let addr = serve_flight(store, &tenant).await;
                sent.send(addr).expect("hand the address back");
                std::future::pending::<()>().await;
            });
        });
    });
    received
        .recv_timeout(Duration::from_secs(120))
        .expect("the server thread publishes and binds")
}

fn id(n: u8) -> String {
    format!("{:032x}", 0x4820_0000_u128 + u128::from(n))
}

fn statement(
    addr: std::net::SocketAddr,
    sql: &str,
    query_id: &str,
    window: Option<(&str, &str)>,
) -> FlightStatement {
    FlightStatement {
        endpoint: format!("http://{addr}"),
        token: TOKEN.to_string(),
        sql: sql.to_string(),
        query_id: query_id.to_string(),
        window: window.map(|(start, end)| (start.to_string(), end.to_string())),
        timeout: Duration::from_secs(60),
    }
}

/// The keys of a JSON object, in document order.
fn keys_in_order(json: &str) -> Vec<String> {
    struct Keys(Vec<String>);
    impl<'de> serde::de::Visitor<'de> for &mut Keys {
        type Value = ();
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.write_str("a JSON object")
        }
        fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
            while let Some((key, _)) = map.next_entry::<String, serde::de::IgnoredAny>()? {
                self.0.push(key);
            }
            Ok(())
        }
    }
    let mut keys = Keys(Vec::new());
    let mut de = serde_json::Deserializer::from_str(json);
    serde::Deserializer::deserialize_map(&mut de, &mut keys).expect("a JSON object");
    keys.0
}

fn bin() -> Command {
    Command::new(env!("CARGO_BIN_EXE_metricsbench_flight_sql"))
}

fn run_bin(args: &[String], token: Option<&str>) -> Output {
    let mut cmd = bin();
    cmd.args(args).env_remove(TOKEN_ENV);
    if let Some(token) = token {
        cmd.env(TOKEN_ENV, token);
    }
    cmd.output().expect("run metricsbench_flight_sql")
}

fn bin_args(
    endpoint: &str,
    query_file: &Path,
    query_id: &str,
    out: &Path,
    window: &[&str],
) -> Vec<String> {
    let mut args: Vec<String> = [
        "--endpoint",
        endpoint,
        "--bearer-token-env",
        TOKEN_ENV,
        "--query-file",
        query_file.to_str().expect("utf-8 path"),
        "--query-id",
        query_id,
        "--timeout-secs",
        "60",
        "--out",
        out.to_str().expect("utf-8 path"),
    ]
    .iter()
    .map(|arg| (*arg).to_string())
    .collect();
    args.extend(window.iter().map(|arg| (*arg).to_string()));
    args
}

// ---------------------------------------------------------------------------
// F1
// ---------------------------------------------------------------------------

#[test]
fn a_statement_carries_its_query_id_and_window() {
    let log = CapturedLog::new();
    tracing::subscriber::with_default(log.subscriber(), || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("current-thread runtime");
        rt.block_on(f1_legs(&log));
    });
}

async fn f1_legs(log: &CapturedLog) {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let tenant = publish_dataset(Arc::clone(&store)).await;
    let addr = serve_flight(Arc::clone(&store), &tenant).await;

    // Leg 1: the window that holds every record.
    let first = id(1);
    let result = run_flight_statement(&statement(
        addr,
        "SELECT body FROM logs",
        &first,
        Some(("0", "14400")),
    ))
    .await;
    assert_eq!(result.outcome, Outcome::Ok, "{result:?}");
    assert_eq!(result.phase, Phase::Done, "{result:?}");
    assert_eq!(result.rows, Some(RECORDS as u64), "{result:?}");
    assert!(result.batches.unwrap_or(0) >= 1, "{result:?}");
    assert!(result.do_get_sent, "{result:?}");
    assert!(result.endpoints.unwrap_or(0) >= 1, "{result:?}");
    assert_eq!(result.grpc_code, None, "{result:?}");
    assert_eq!(result.message, None, "{result:?}");
    assert_eq!(result.query_id, first);
    assert_eq!(result.schema, SCHEMA);
    let lines = settled_lines(log, &first).await;
    assert_eq!(
        lines.len(),
        1,
        "exactly one figures line for leg 1: {lines:?}"
    );
    assert!(lines[0].contains(" outcome=ok "), "{}", lines[0]);

    // Leg 2: a window past the records.
    let second = id(2);
    let result = run_flight_statement(&statement(
        addr,
        "SELECT body FROM logs",
        &second,
        Some(("7200", "10800")),
    ))
    .await;
    assert_eq!(result.outcome, Outcome::Ok, "{result:?}");
    assert_eq!(result.rows, Some(0), "{result:?}");

    // Leg 3: no window, so the server's default hour before its 4 h clock.
    let third = id(3);
    let result =
        run_flight_statement(&statement(addr, "SELECT body FROM logs", &third, None)).await;
    assert_eq!(result.outcome, Outcome::Ok, "{result:?}");
    assert_eq!(result.rows, Some(0), "{result:?}");

    // Leg 4: a second statement under another id.
    let fourth = id(4);
    let result = run_flight_statement(&statement(
        addr,
        "SELECT severity_text FROM logs",
        &fourth,
        Some(("0", "14400")),
    ))
    .await;
    assert_eq!(result.outcome, Outcome::Ok, "{result:?}");
    assert_eq!(result.rows, Some(RECORDS as u64), "{result:?}");

    for leg in [&first, &second, &third, &fourth] {
        let lines = settled_lines(log, leg).await;
        assert_eq!(
            lines.len(),
            1,
            "exactly one figures line for {leg}: {lines:?}"
        );
    }
    assert_eq!(
        log.figures_lines().len(),
        4,
        "one line per statement: {:?}",
        log.figures_lines()
    );
}

// ---------------------------------------------------------------------------
// F2
// ---------------------------------------------------------------------------

#[test]
fn a_malformed_query_id_is_refused_before_sending() {
    let good = id(20);
    assert!(valid_query_id(&good));
    assert!(!valid_query_id("ABCDEF0123456789abcdef0123456789"));
    assert!(!valid_query_id(&good[..31]));
    assert!(!valid_query_id(&format!("{good}0")));
    assert!(!valid_query_id("0123e456-e89b-12d3-a456-426614174000"));
    assert!(!valid_query_id("0123456789abcdef0123456789abcdeg"));
    assert!(!valid_query_id(""));

    let log = CapturedLog::new();
    let addr = serve_on_thread(log.clone());
    let dir = tempfile::tempdir().expect("temp dir");
    let query = dir.path().join("query.sql");
    std::fs::write(&query, "SELECT body FROM logs").expect("write the statement");
    let endpoint = format!("http://{addr}");

    let bad = "ABCDEF0123456789abcdef0123456789";
    let out = dir.path().join("refused.json");
    let output = run_bin(
        &bin_args(
            &endpoint,
            &query,
            bad,
            &out,
            &["--start", "0", "--end", "14400"],
        ),
        Some(TOKEN),
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(64), "stderr: {stderr}");
    assert!(stderr.contains("--query-id"), "names the flag: {stderr}");
    assert_eq!(stderr.lines().count(), 1, "one line: {stderr}");
    assert!(!out.exists(), "no --out for a refused id");

    // The capture is live: the same run with a valid id logs its line, and
    // the refused id never reached the server.
    let out = dir.path().join("accepted.json");
    let output = run_bin(
        &bin_args(
            &endpoint,
            &query,
            &good,
            &out,
            &["--start", "0", "--end", "14400"],
        ),
        Some(TOKEN),
    );
    assert_eq!(
        output.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let lines = rt.block_on(settled_lines(&log, &good));
    assert_eq!(lines.len(), 1, "the valid id's line: {lines:?}");
    let all = log.figures_lines();
    assert_eq!(all.len(), 1, "no line for the refused id: {all:?}");
    assert!(
        !all.iter()
            .any(|line| line.to_lowercase().contains(&bad.to_lowercase())),
        "{all:?}"
    );
}

// ---------------------------------------------------------------------------
// F3
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_transport_failure_is_an_error_result() {
    // Bind and immediately drop, so the port is known-closed.
    let closed = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        listener.local_addr().expect("addr")
    };
    let result = run_flight_statement(&statement(
        closed,
        "SELECT body FROM logs",
        &id(30),
        Some(("0", "14400")),
    ))
    .await;
    assert_eq!(result.outcome, Outcome::Error, "{result:?}");
    assert_eq!(result.phase, Phase::GetFlightInfo, "{result:?}");
    assert!(!result.do_get_sent, "{result:?}");
    assert_eq!(result.rows, None, "{result:?}");
    assert_eq!(result.batches, None, "{result:?}");
    assert_eq!(result.endpoints, None, "{result:?}");
    assert!(result.grpc_code.is_some(), "{result:?}");
    assert!(
        result.message.as_deref().is_some_and(|m| !m.is_empty()),
        "{result:?}"
    );
    assert!(
        result.message.as_deref().unwrap_or("").chars().count() <= 500,
        "{result:?}"
    );
    assert!(result.client_elapsed_ms.is_some(), "{result:?}");
}

// ---------------------------------------------------------------------------
// F4
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_statement_that_does_not_answer_times_out() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    // Accept and hold every connection, writing nothing.
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            held.push(socket);
        }
    });
    let mut silent = statement(addr, "SELECT body FROM logs", &id(40), Some(("0", "14400")));
    silent.timeout = Duration::from_millis(200);
    let result = run_flight_statement(&silent).await;
    assert_eq!(result.outcome, Outcome::Timeout, "{result:?}");
    assert_eq!(result.phase, Phase::GetFlightInfo, "{result:?}");
    assert!(!result.do_get_sent, "{result:?}");
    assert_eq!(result.rows, None, "{result:?}");
    assert_eq!(result.batches, None, "{result:?}");
    assert_eq!(result.endpoints, None, "{result:?}");
    // A lower bound only: the clock is read before the tokio timer is armed
    // and that timer never fires before its duration, so the bound holds on
    // any machine however loaded.
    assert!(
        result.client_elapsed_ms.is_some_and(|ms| ms >= 200.0),
        "{result:?}"
    );
}

// ---------------------------------------------------------------------------
// F5
// ---------------------------------------------------------------------------

#[test]
fn the_bin_writes_its_result_and_hides_the_token() {
    let log = CapturedLog::new();
    let addr = serve_on_thread(log.clone());
    let dir = tempfile::tempdir().expect("temp dir");
    let query = dir.path().join("query.sql");
    std::fs::write(&query, "SELECT body FROM logs").expect("write the statement");
    let endpoint = format!("http://{addr}");
    let query_id = id(50);

    let out = dir.path().join("result.json");
    let args = bin_args(
        &endpoint,
        &query,
        &query_id,
        &out,
        &["--start", "0", "--end", "14400"],
    );
    assert!(
        args.iter().all(|arg| !arg.contains(TOKEN)),
        "the token is not in argv: {args:?}"
    );
    let output = run_bin(&args, Some(TOKEN));
    let stderr = String::from_utf8_lossy(&output.stderr).to_string();
    assert_eq!(output.status.code(), Some(0), "stderr: {stderr}");
    assert!(!stderr.contains(TOKEN), "the token is not on stderr");
    assert!(
        !String::from_utf8_lossy(&output.stdout).contains(TOKEN),
        "the token is not on stdout"
    );

    let text = std::fs::read_to_string(&out).expect("--out is written");
    assert!(!text.contains(TOKEN), "the token is not in --out: {text}");
    assert_eq!(keys_in_order(&text), KEYS, "{text}");
    let value: serde_json::Value = serde_json::from_str(&text).expect("--out is JSON");
    assert_eq!(value["schema"], "metricsbench-flight-sql/1", "{text}");
    assert_eq!(value["query_id"], query_id.as_str(), "{text}");
    assert_eq!(value["outcome"], "ok", "{text}");
    assert_eq!(value["phase"], "done", "{text}");
    assert_eq!(value["do_get_sent"], true, "{text}");
    assert_eq!(value["rows"], RECORDS as u64, "{text}");
    assert!(value["client_elapsed_ms"].is_f64(), "{text}");
    let parsed: FlightStatementResult = serde_json::from_str(&text).expect("the result type");
    assert_eq!(parsed.outcome, Outcome::Ok);
    let leftovers: Vec<_> = std::fs::read_dir(dir.path())
        .expect("list the temp dir")
        .map(|entry| entry.expect("entry").file_name())
        .collect();
    assert_eq!(leftovers.len(), 2, "query and result only: {leftovers:?}");

    // The token variable unset.
    let unset_out = dir.path().join("unset.json");
    let output = run_bin(
        &bin_args(&endpoint, &query, &query_id, &unset_out, &[]),
        None,
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(64), "stderr: {stderr}");
    assert!(stderr.contains("--bearer-token-env"), "{stderr}");
    assert!(!unset_out.exists());

    // The token variable empty.
    let output = run_bin(
        &bin_args(&endpoint, &query, &query_id, &unset_out, &[]),
        Some(""),
    );
    assert_eq!(output.status.code(), Some(64));
    assert!(!unset_out.exists());

    // --start without --end, and the reverse.
    let half_out = dir.path().join("half.json");
    for half in [["--start", "0"], ["--end", "14400"]] {
        let output = run_bin(
            &bin_args(&endpoint, &query, &query_id, &half_out, &half),
            Some(TOKEN),
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(64), "{half:?}: {stderr}");
        assert!(stderr.contains(half[0]), "names the flag: {stderr}");
        assert!(!half_out.exists());
    }

    // A seconds value that is not a finite number.
    for bad in ["inf", "NaN", "soon"] {
        let output = run_bin(
            &bin_args(
                &endpoint,
                &query,
                &query_id,
                &half_out,
                &["--start", bad, "--end", "14400"],
            ),
            Some(TOKEN),
        );
        assert_eq!(output.status.code(), Some(64), "{bad}");
        assert!(!half_out.exists());
    }

    // An empty query file, and one that does not exist.
    let empty = dir.path().join("empty.sql");
    std::fs::write(&empty, "").expect("write the empty statement");
    for query_file in [empty.clone(), dir.path().join("missing.sql")] {
        let output = run_bin(
            &bin_args(&endpoint, &query_file, &query_id, &half_out, &[]),
            Some(TOKEN),
        );
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(64), "{stderr}");
        assert!(stderr.contains("--query-file"), "{stderr}");
        assert!(!half_out.exists());
    }

    // A timeout outside 1 to 86400.
    for timeout in ["0", "86401"] {
        let mut args = bin_args(&endpoint, &query, &query_id, &half_out, &[]);
        let at = args
            .iter()
            .position(|arg| arg == "--timeout-secs")
            .expect("the flag");
        args[at + 1] = timeout.to_string();
        let output = run_bin(&args, Some(TOKEN));
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(64), "{timeout}: {stderr}");
        assert!(stderr.contains("--timeout-secs"), "{stderr}");
        assert!(!half_out.exists());
    }

    // --out in a directory that does not exist.
    let output = run_bin(
        &bin_args(
            &endpoint,
            &query,
            &id(51),
            &dir.path().join("absent").join("out.json"),
            &["--start", "0", "--end", "14400"],
        ),
        Some(TOKEN),
    );
    assert_eq!(output.status.code(), Some(70));
}

// ---------------------------------------------------------------------------
// Failure runs of the bin, shared by F6 and F7
// ---------------------------------------------------------------------------

/// One run of the bin that reaches the point of writing its out file.
struct BinRun<'a> {
    /// Names the query and out files inside the temp dir.
    name: &'a str,
    endpoint: String,
    sql: &'a str,
    query_id: &'a str,
    /// The value of the token environment variable.
    token: &'a str,
    timeout_secs: &'a str,
    window: &'a [&'a str],
}

/// Run the bin and check what every run that writes its out file shows:
/// exit 0, nothing on stdout or stderr, exactly one line in the out file
/// with the schema's keys in order and the id sent, and neither [`TOKEN`]
/// nor the run's token anywhere. Returns the out file's value.
fn run_to_out(dir: &Path, run: &BinRun<'_>) -> serde_json::Value {
    let query = dir.join(format!("{}.sql", run.name));
    std::fs::write(&query, run.sql).expect("write the statement");
    let out = dir.join(format!("{}.json", run.name));
    let mut args = bin_args(&run.endpoint, &query, run.query_id, &out, run.window);
    let at = args
        .iter()
        .position(|arg| arg == "--timeout-secs")
        .expect("the flag");
    args[at + 1] = run.timeout_secs.to_string();
    assert!(
        args.iter()
            .all(|arg| !arg.contains(TOKEN) && !arg.contains(run.token)),
        "the token is not in argv: {args:?}"
    );

    let output = run_bin(&args, Some(run.token));
    let stdout = String::from_utf8_lossy(&output.stdout).to_string();
    let stderr = String::from_utf8_lossy(&output.stderr).to_string();
    let name = run.name;
    assert_eq!(output.status.code(), Some(0), "{name}: stderr: {stderr}");
    assert!(stdout.is_empty(), "{name}: stdout: {stdout}");
    assert!(stderr.is_empty(), "{name}: stderr: {stderr}");

    let text = std::fs::read_to_string(&out).expect("--out is written");
    println!("{name}: {text}");
    for secret in [TOKEN, run.token] {
        assert!(!text.contains(secret), "{name}: the token is in --out");
        assert!(!stdout.contains(secret), "{name}: the token is on stdout");
        assert!(!stderr.contains(secret), "{name}: the token is on stderr");
    }
    assert!(text.ends_with('\n'), "{name}: {text}");
    assert_eq!(text.matches('\n').count(), 1, "{name}: one line: {text}");
    assert_eq!(keys_in_order(&text), KEYS, "{name}: {text}");
    let value: serde_json::Value = serde_json::from_str(&text).expect("--out is JSON");
    assert_eq!(value["schema"], SCHEMA, "{name}: {text}");
    assert_eq!(value["query_id"], run.query_id, "{name}: {text}");
    value
}

// ---------------------------------------------------------------------------
// F6
// ---------------------------------------------------------------------------

#[test]
fn the_bin_writes_one_line_on_every_failure() {
    let log = CapturedLog::new();
    let addr = serve_on_thread(log.clone());
    let dir = tempfile::tempdir().expect("temp dir");
    let endpoint = format!("http://{addr}");
    let window = ["--start", "0", "--end", "14400"];

    // (a) A closed port: bind and immediately drop.
    let closed = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        listener.local_addr().expect("addr")
    };
    let closed_id = id(60);
    let value = run_to_out(
        dir.path(),
        &BinRun {
            name: "closed",
            endpoint: format!("http://{closed}"),
            sql: "SELECT body FROM logs",
            query_id: &closed_id,
            token: TOKEN,
            timeout_secs: "60",
            window: &window,
        },
    );
    assert_eq!(value["outcome"], "error", "{value}");
    assert_eq!(value["phase"], "get_flight_info", "{value}");
    assert_eq!(value["do_get_sent"], false, "{value}");
    assert_eq!(value["grpc_code"], "Unavailable", "{value}");
    assert!(value["rows"].is_null(), "{value}");
    assert!(value["batches"].is_null(), "{value}");
    assert!(value["endpoints"].is_null(), "{value}");
    assert!(value["client_elapsed_ms"].is_f64(), "{value}");

    // (b) Writing statements with the right token: the server refuses each at
    // GetFlightInfo, before any DoGet.
    for (name, sql, n) in [
        ("insert", "INSERT INTO logs (body) VALUES ('x')", 61),
        ("drop", "DROP TABLE logs", 62),
    ] {
        let query_id = id(n);
        let value = run_to_out(
            dir.path(),
            &BinRun {
                name,
                endpoint: endpoint.clone(),
                sql,
                query_id: &query_id,
                token: TOKEN,
                timeout_secs: "60",
                window: &window,
            },
        );
        assert_eq!(value["outcome"], "error", "{name}: {value}");
        assert_eq!(value["phase"], "get_flight_info", "{name}: {value}");
        assert_eq!(value["do_get_sent"], false, "{name}: {value}");
        assert_eq!(value["grpc_code"], "InvalidArgument", "{name}: {value}");
        assert!(value["endpoints"].is_null(), "{name}: {value}");
        assert!(value["rows"].is_null(), "{name}: {value}");
        assert!(value["batches"].is_null(), "{name}: {value}");
    }

    // (c) The right statement under a wrong token.
    let wrong = "metricsbench-wrong-token-4820";
    let wrong_id = id(63);
    let value = run_to_out(
        dir.path(),
        &BinRun {
            name: "wrong-token",
            endpoint: endpoint.clone(),
            sql: "SELECT body FROM logs",
            query_id: &wrong_id,
            token: wrong,
            timeout_secs: "60",
            window: &window,
        },
    );
    assert_eq!(value["outcome"], "error", "{value}");
    assert_eq!(value["phase"], "get_flight_info", "{value}");
    assert_eq!(value["do_get_sent"], false, "{value}");
    assert_eq!(value["grpc_code"], "Unauthenticated", "{value}");
    let message = value["message"].as_str().expect("a message");
    assert!(
        !message.contains(TOKEN) && !message.contains(wrong),
        "{message}"
    );

    // (d) The positive control: the right statement and token.
    let ok_id = id(64);
    let value = run_to_out(
        dir.path(),
        &BinRun {
            name: "ok",
            endpoint,
            sql: "SELECT body FROM logs",
            query_id: &ok_id,
            token: TOKEN,
            timeout_secs: "60",
            window: &window,
        },
    );
    assert_eq!(value["outcome"], "ok", "{value}");
    assert_eq!(value["rows"], RECORDS as u64, "{value}");

    // Only the statement that reached DoGet logged a figures line.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let lines = rt.block_on(settled_lines(&log, &ok_id));
    assert_eq!(lines.len(), 1, "the control's line: {lines:?}");
    let all = log.figures_lines();
    assert_eq!(all.len(), 1, "no line for a refused case: {all:?}");
    assert!(all[0].contains(&format!("query_id={ok_id} ")), "{all:?}");
}

// ---------------------------------------------------------------------------
// F7: a fake Flight SQL service that fails after GetFlightInfo
// ---------------------------------------------------------------------------

/// How the fake's `DoGet` ends.
#[derive(Clone, Copy, Debug)]
enum FakeMode {
    /// `DeadlineExceeded` before any stream.
    Deadline,
    /// One batch, then `Internal`.
    Break,
    /// One batch, then a stream that never yields.
    Hang,
}

/// Every call the fake answered: its RPC name and its request metadata.
type Calls = Arc<Mutex<Vec<(String, HashMap<String, String>)>>>;

struct FakeFlight {
    mode: FakeMode,
    calls: Calls,
}

impl FakeFlight {
    fn record(&self, rpc: &str, metadata: &MetadataMap) {
        let headers = metadata.clone().into_headers();
        let map = headers
            .iter()
            .filter_map(|(name, value)| {
                let value = value.to_str().ok()?;
                Some((name.as_str().to_string(), value.to_string()))
            })
            .collect();
        self.calls
            .lock()
            .expect("call record lock")
            .push((rpc.to_string(), map));
    }
}

/// Five `Int64` rows in one batch, encoded as Flight data.
fn one_batch() -> impl Stream<Item = Result<FlightData, tonic::Status>> + Send + 'static {
    let column: ArrayRef = Arc::new(Int64Array::from(vec![1_i64, 2, 3, 4, 5]));
    let batch = RecordBatch::try_from_iter([("v", column)]).expect("one batch");
    FlightDataEncoderBuilder::new()
        .build(futures::stream::iter([Ok::<_, FlightError>(batch)]))
        .map(|item| item.map_err(|err| tonic::Status::internal(err.to_string())))
}

#[tonic::async_trait]
impl FlightSqlService for FakeFlight {
    type FlightService = Self;

    async fn get_flight_info_statement(
        &self,
        _query: CommandStatementQuery,
        request: tonic::Request<FlightDescriptor>,
    ) -> Result<tonic::Response<FlightInfo>, tonic::Status> {
        self.record("get_flight_info", request.metadata());
        let ticket = Ticket::new(
            TicketStatementQuery {
                statement_handle: b"fake-statement-4820".to_vec().into(),
            }
            .as_any()
            .encode_to_vec(),
        );
        Ok(tonic::Response::new(
            FlightInfo::new().with_endpoint(FlightEndpoint::new().with_ticket(ticket)),
        ))
    }

    async fn do_get_statement(
        &self,
        _ticket: TicketStatementQuery,
        request: tonic::Request<Ticket>,
    ) -> Result<tonic::Response<<Self as FlightService>::DoGetStream>, tonic::Status> {
        self.record("do_get", request.metadata());
        let stream: <Self as FlightService>::DoGetStream = match self.mode {
            FakeMode::Deadline => {
                return Err(tonic::Status::deadline_exceeded("fake deadline"));
            }
            FakeMode::Break => Box::pin(one_batch().chain(futures::stream::once(async {
                Err(tonic::Status::internal("fake break"))
            }))),
            FakeMode::Hang => Box::pin(one_batch().chain(futures::stream::pending())),
        };
        Ok(tonic::Response::new(stream))
    }

    async fn register_sql_info(&self, _id: i32, _result: &SqlInfo) {}
}

/// Serve a fake in `mode` on an ephemeral loopback port from a runtime on its
/// own thread, as [`serve_on_thread`] does. Returns the address and the call
/// record.
fn serve_fake(mode: FakeMode) -> (std::net::SocketAddr, Calls) {
    let calls: Calls = Arc::default();
    let service = FakeFlight {
        mode,
        calls: Arc::clone(&calls),
    };
    let (sent, received) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("fake runtime");
        rt.block_on(async move {
            let incoming = TcpIncoming::bind("127.0.0.1:0".parse().expect("loopback addr"))
                .expect("bind listener");
            sent.send(incoming.local_addr().expect("listener local addr"))
                .expect("hand the address back");
            Server::builder()
                .add_service(FlightServiceServer::new(service))
                .serve_with_incoming(incoming)
                .await
                .expect("serve the fake");
        });
    });
    let addr = received
        .recv_timeout(Duration::from_secs(120))
        .expect("the fake binds");
    (addr, calls)
}

/// The fake answered exactly `GetFlightInfo` then `DoGet`, each carrying the
/// token, the id and, when given, the window, and neither an
/// `x-ravel-timeout`.
fn assert_calls(calls: &Calls, query_id: &str, window: Option<(&str, &str)>) {
    let calls = calls.lock().expect("call record lock").clone();
    let names: Vec<&str> = calls.iter().map(|(rpc, _)| rpc.as_str()).collect();
    assert_eq!(names, ["get_flight_info", "do_get"], "{names:?}");
    let bearer = format!("Bearer {TOKEN}");
    for (rpc, metadata) in &calls {
        assert_eq!(
            metadata.get("authorization"),
            Some(&bearer),
            "{rpc}: authorization"
        );
        assert_eq!(
            metadata.get("x-ravel-query-id").map(String::as_str),
            Some(query_id),
            "{rpc}"
        );
        match window {
            Some((start, end)) => {
                assert_eq!(
                    metadata.get("x-ravel-start").map(String::as_str),
                    Some(start),
                    "{rpc}"
                );
                assert_eq!(
                    metadata.get("x-ravel-end").map(String::as_str),
                    Some(end),
                    "{rpc}"
                );
            }
            None => {
                assert!(!metadata.contains_key("x-ravel-start"), "{rpc}");
                assert!(!metadata.contains_key("x-ravel-end"), "{rpc}");
            }
        }
        assert!(!metadata.contains_key("x-ravel-timeout"), "{rpc}");
    }
}

#[test]
fn the_bin_reports_each_failure_at_its_phase() {
    let dir = tempfile::tempdir().expect("temp dir");
    let window = ["--start", "0", "--end", "14400"];

    // Deadline at DoGet, before any stream.
    let (addr, calls) = serve_fake(FakeMode::Deadline);
    let deadline_id = id(70);
    let value = run_to_out(
        dir.path(),
        &BinRun {
            name: "deadline",
            endpoint: format!("http://{addr}"),
            sql: "SELECT v FROM fake",
            query_id: &deadline_id,
            token: TOKEN,
            timeout_secs: "5",
            window: &window,
        },
    );
    assert_eq!(value["outcome"], "error", "{value}");
    assert_eq!(value["phase"], "do_get", "{value}");
    assert_eq!(value["do_get_sent"], true, "{value}");
    assert_eq!(value["grpc_code"], "DeadlineExceeded", "{value}");
    assert_eq!(value["message"], "fake deadline", "{value}");
    assert_eq!(value["endpoints"], 1, "{value}");
    assert!(value["rows"].is_null(), "{value}");
    assert!(value["batches"].is_null(), "{value}");
    assert_calls(&calls, &deadline_id, Some(("0", "14400")));

    // A stream that breaks after one batch of five rows.
    let (addr, calls) = serve_fake(FakeMode::Break);
    let break_id = id(71);
    let value = run_to_out(
        dir.path(),
        &BinRun {
            name: "break",
            endpoint: format!("http://{addr}"),
            sql: "SELECT v FROM fake",
            query_id: &break_id,
            token: TOKEN,
            timeout_secs: "5",
            window: &window,
        },
    );
    assert_eq!(value["outcome"], "error", "{value}");
    assert_eq!(value["phase"], "decode", "{value}");
    assert_eq!(value["do_get_sent"], true, "{value}");
    assert_eq!(value["grpc_code"], "Internal", "{value}");
    assert_eq!(value["endpoints"], 1, "{value}");
    assert!(value["rows"].is_null(), "{value}");
    assert!(value["batches"].is_null(), "{value}");
    assert_calls(&calls, &break_id, Some(("0", "14400")));

    // A stream that hangs after one batch, cut by the one-second client
    // timeout.
    let (addr, calls) = serve_fake(FakeMode::Hang);
    let hang_id = id(72);
    let value = run_to_out(
        dir.path(),
        &BinRun {
            name: "hang",
            endpoint: format!("http://{addr}"),
            sql: "SELECT v FROM fake",
            query_id: &hang_id,
            token: TOKEN,
            timeout_secs: "1",
            window: &window,
        },
    );
    assert_eq!(value["outcome"], "timeout", "{value}");
    assert_eq!(value["phase"], "decode", "{value}");
    assert_eq!(value["do_get_sent"], true, "{value}");
    assert!(value["grpc_code"].is_null(), "{value}");
    assert!(value["message"].is_null(), "{value}");
    assert_eq!(value["endpoints"], 1, "{value}");
    assert!(value["rows"].is_null(), "{value}");
    assert!(value["batches"].is_null(), "{value}");
    // A lower bound only: the bin reads its clock before it arms the tokio
    // timer and that timer never fires before its duration, so the bound
    // holds on any machine however loaded.
    assert!(
        value["client_elapsed_ms"]
            .as_f64()
            .is_some_and(|ms| ms >= 1000.0),
        "{value}"
    );
    assert_calls(&calls, &hang_id, Some(("0", "14400")));

    // No window: neither window key on either call.
    let (addr, calls) = serve_fake(FakeMode::Deadline);
    let bare_id = id(73);
    let value = run_to_out(
        dir.path(),
        &BinRun {
            name: "no-window",
            endpoint: format!("http://{addr}"),
            sql: "SELECT v FROM fake",
            query_id: &bare_id,
            token: TOKEN,
            timeout_secs: "5",
            window: &[],
        },
    );
    assert_eq!(value["grpc_code"], "DeadlineExceeded", "{value}");
    assert_calls(&calls, &bare_id, None);
}
