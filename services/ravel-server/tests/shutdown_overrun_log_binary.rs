//! ADR-3853 F2 on the shipped binary: after a graceful shutdown that overran
//! `--shutdown-timeout`, the ERROR line that reports the overrun, logged just
//! before the process exits, still reaches stdout, and so does the line that
//! counts the rows the overrun left unwritten (ADR-5479 decision 5).
//!
//! The overrun is real: the object store stops answering while a buffered row
//! waits for its flush. The timeout is the default 25 s, at which the drain of
//! the log queue has its full 1 s after an overrun.
#![cfg(unix)]
#![allow(clippy::expect_used)]

#[allow(clippy::expect_used, dead_code)]
#[path = "../../ravel-cli/src/fake_s3.rs"]
mod fake_s3;

use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use clap::Parser;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::metrics::v1::metric::Data;
use opentelemetry_proto::tonic::metrics::v1::number_data_point::Value;
use opentelemetry_proto::tonic::metrics::v1::{
    Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics,
};
use prost::Message;
use ravel_object_store::PutOptions;
use ravel_object_store::conformance::{
    CONFORMANCE_SUITE_VERSION, QUALIFICATION_KEY, QualificationRecord, s3_backend_identity,
};
use ravel_server::config::Cli;

const BINARY: &str = env!("CARGO_BIN_EXE_ravel-server");
const BUCKET: &str = "shutdown-overrun";

/// Turns a hang into a failure on a loaded host; nothing is measured by it.
const DEADLINE: Duration = Duration::from_secs(120);

fn server_args(endpoint: &str) -> Vec<String> {
    [
        "--mode",
        "gateway",
        "--store",
        "s3",
        "--s3-bucket",
        BUCKET,
        "--s3-endpoint",
        endpoint,
        "--s3-access-key",
        "test",
        "--s3-secret-key",
        "test",
        "--tenant-hash-unkeyed",
        "--tenant-token",
        "token=acme",
        "--listen-http",
        "127.0.0.1:0",
        "--listen-grpc",
        "127.0.0.1:0",
    ]
    .map(str::to_string)
    .to_vec()
}

async fn qualified_bucket() -> String {
    let (endpoint, _) = fake_s3::spawn(fake_s3::Echo::Stored, &[]).await;
    let mut argv = vec!["ravel-server".to_string()];
    argv.extend(server_args(&endpoint));
    let cli = Cli::try_parse_from(argv).expect("flags parse");
    let store =
        ravel_server::store::build_store(&cli, ravel_server::config::DEFAULT_CACHE_MAX_BYTES)
            .await
            .expect("build the S3 store")
            .foreground;
    let record = QualificationRecord {
        suite_version: CONFORMANCE_SUITE_VERSION,
        backend_identity: s3_backend_identity(Some(BUCKET), Some(&endpoint)),
        qualified_unix_ns: 1,
        passed_properties: Vec::new(),
    };
    store
        .put(
            QUALIFICATION_KEY,
            Bytes::from(serde_json::to_vec(&record).expect("encode qualification")),
            PutOptions::default(),
        )
        .await
        .expect("seed the qualification record");
    endpoint
}

fn one_row() -> Vec<u8> {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock after epoch");
    let point = NumberDataPoint {
        time_unix_nano: now.as_nanos() as u64,
        value: Some(Value::AsDouble(1.0)),
        ..Default::default()
    };
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![Metric {
                    name: "held".to_string(),
                    data: Some(Data::Gauge(Gauge {
                        data_points: vec![point],
                    })),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec()
}

/// Kills the child if an assertion unwinds first.
struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn the_error_line_of_an_overrun_shutdown_reaches_stdout() {
    // The store has a runtime of its own. Once `stall` returns from `block_on`
    // nothing drives it: its sockets stay open and no request is answered.
    let (endpoint_tx, endpoint_rx) = mpsc::channel();
    let (stall, stalled) = tokio::sync::oneshot::channel::<()>();
    let store = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("store runtime");
        let endpoint = runtime.block_on(qualified_bucket());
        endpoint_tx.send(endpoint).expect("test waits");
        let _ = runtime.block_on(stalled);
        runtime
    });
    let endpoint = endpoint_rx.recv_timeout(DEADLINE).expect("store starts");

    let mut server = Server(
        Command::new(BINARY)
            .args(server_args(&endpoint))
            .env("NO_COLOR", "1")
            .env("RUST_LOG", "info")
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("the built binary must be runnable"),
    );
    let stdout = BufReader::new(server.0.stdout.take().expect("stdout is piped"));
    let (line_tx, lines) = mpsc::channel();
    std::thread::spawn(move || {
        for line in stdout.lines().map_while(Result::ok) {
            if line_tx.send(line).is_err() {
                return;
            }
        }
    });
    let address = loop {
        let line = lines.recv_timeout(DEADLINE).expect("the server must start");
        if line.contains("ravel-server listening") {
            break line
                .split_whitespace()
                .find_map(|field| field.strip_prefix("http="))
                .expect("an http= field")
                .to_string();
        }
    };

    let accepted = tokio::runtime::Runtime::new()
        .expect("client runtime")
        .block_on(async {
            reqwest::Client::new()
                .post(format!("http://{address}/v1/metrics"))
                .header("authorization", "Bearer token")
                .header("content-type", "application/x-protobuf")
                .header("x-ravel-ingest-mode", "buffered")
                .body(one_row())
                .timeout(DEADLINE)
                .send()
                .await
        })
        .expect("the export is answered");
    assert_eq!(accepted.status(), 200);

    drop(stall);
    let store_runtime = store.join().expect("store thread");
    let term = Command::new("kill")
        .args(["-TERM", &server.0.id().to_string()])
        .status()
        .expect("`kill` must be runnable");
    assert!(term.success());

    // Ends when the process closes stdout.
    let limit = Instant::now() + DEADLINE;
    let mut after_term = Vec::new();
    loop {
        match lines.recv_timeout(limit.saturating_duration_since(Instant::now())) {
            Ok(line) => after_term.push(line),
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
            Err(mpsc::RecvTimeoutError::Timeout) => panic!("the server never exited"),
        }
    }
    let status = server.0.wait().expect("wait for the server");
    drop(store_runtime);

    assert_eq!(status.code(), Some(1), "{status:?}");
    // Not always the last line: a store retry of the abandoned flush can log
    // while the queue drains.
    let parts = [
        "ERROR",
        "graceful shutdown did not complete cleanly",
        "exceeded --shutdown-timeout (25s) before the ingest flush completed",
    ];
    let reports = after_term
        .iter()
        .filter(|line| parts.iter().all(|part| line.contains(part)))
        .count();
    assert_eq!(reports, 1, "lines after SIGTERM: {after_term:#?}");
    let losses: Vec<&String> = after_term
        .iter()
        .filter(|line| line.contains("shutdown_overrun"))
        .collect();
    assert_eq!(losses.len(), 1, "lines after SIGTERM: {after_term:#?}");
    for part in [
        "ERROR",
        "signal=Metrics",
        "cause=\"shutdown_overrun\"",
        "rows=1",
    ] {
        assert!(losses[0].contains(part), "{part} missing: {}", losses[0]);
    }
}
