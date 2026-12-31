//! ADR-5812 decision 2 on the shipped binary: SIGTERM to a `--mode maintain`
//! process leaves its registry record with the drained stamp.
//!
//! The bucket is the fake S3 endpoint ravel-cli's tests use, since a memory
//! store ends with the process.
#![cfg(unix)]
#![allow(clippy::expect_used)]

#[allow(clippy::expect_used, dead_code)]
#[path = "../../ravel-cli/src/fake_s3.rs"]
mod fake_s3;
#[path = "support/released_heartbeat.rs"]
mod released;

use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, mpsc};
use std::time::Duration;

use bytes::Bytes;
use clap::Parser;
use prost::Message as _;
use ravel_object_store::conformance::{
    CONFORMANCE_SUITE_VERSION, QUALIFICATION_KEY, QualificationRecord, s3_backend_identity,
};
use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions, list_all};
use ravel_proto::sys::v1::WorkerHeartbeat;
use ravel_server::config::Cli;
use uuid::Uuid;

const BINARY: &str = env!("CARGO_BIN_EXE_ravel-server");
const BUCKET: &str = "drained-stamp";
const WORKERS_PREFIX: &str = "sys/maintain/workers/";
const KEY: [u8; 32] = [0x5a; 32];

/// Turns a hang into a failure on a loaded host; nothing is measured by it.
const DEADLINE: Duration = Duration::from_secs(120);

/// Kills the child if an assertion unwinds first.
struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn server_args(endpoint: &str, key_file: &str) -> Vec<String> {
    [
        "--mode",
        "maintain",
        "--maintain-key-file",
        key_file,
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
        "--listen-http",
        "127.0.0.1:0",
        "--listen-grpc",
        "127.0.0.1:0",
        // The write of the stamp gets a tenth of it.
        "--shutdown-timeout",
        "100s",
    ]
    .map(str::to_string)
    .to_vec()
}

/// The registry's records as `(process id, object bytes)`.
async fn records(store: &dyn ObjectStoreBackend) -> Vec<(Uuid, Bytes)> {
    let mut records = Vec::new();
    for meta in list_all(store, WORKERS_PREFIX).await.expect("list") {
        let id = meta.key.trim_start_matches(WORKERS_PREFIX);
        let object = store.get(&meta.key, GetRange::Full).await.expect("get");
        records.push((id.parse().expect("a process id"), object.data));
    }
    records
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sigterm_leaves_the_registry_record_drained() {
    let (endpoint, _) = fake_s3::spawn(fake_s3::Echo::Stored, &[]).await;
    let dir = tempfile::tempdir().expect("temp dir");
    let key_file = dir.path().join("maintain.key");
    std::fs::write(&key_file, "5a".repeat(32)).expect("write the key file");
    let args = server_args(&endpoint, &key_file.display().to_string());
    let argv = [vec!["ravel-server".to_string()], args.clone()].concat();
    let cli = Cli::try_parse_from(argv).expect("flags parse");
    let store: Arc<dyn ObjectStoreBackend> =
        ravel_server::store::build_store(&cli, ravel_server::config::DEFAULT_CACHE_MAX_BYTES)
            .await
            .expect("build the S3 store")
            .foreground;
    let qualified = QualificationRecord {
        suite_version: CONFORMANCE_SUITE_VERSION,
        backend_identity: s3_backend_identity(Some(BUCKET), Some(&endpoint)),
        qualified_unix_ns: 1,
        passed_properties: Vec::new(),
    };
    let qualified = serde_json::to_vec(&qualified).expect("encode qualification");
    store
        .put(QUALIFICATION_KEY, qualified.into(), PutOptions::default())
        .await
        .expect("seed the qualification record");

    let mut server = Server(
        Command::new(BINARY)
            .args(&args)
            .env("NO_COLOR", "1")
            .env("RUST_LOG", "info")
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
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
    let next_line = || tokio::task::block_in_place(|| lines.recv_timeout(DEADLINE));
    loop {
        let line = next_line().expect("the server must start");
        if line.contains("ravel-server listening") {
            break;
        }
    }
    let mut live = Vec::new();
    for _ in 0..1_200 {
        live = records(store.as_ref()).await;
        if !live.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(live.len(), 1, "one process wrote one record");
    let (id, bytes) = &live[0];
    let heartbeat = released::admitted(bytes, id.as_bytes(), &KEY).expect("a signed heartbeat");
    assert!(heartbeat.heartbeat_unix_ns > 0, "live before the signal");

    let term = Command::new("kill")
        .args(["-TERM", &server.0.id().to_string()])
        .status()
        .expect("`kill` must be runnable");
    assert!(term.success());
    let mut after_term = Vec::new();
    loop {
        match next_line() {
            Ok(line) => after_term.push(line),
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
            Err(mpsc::RecvTimeoutError::Timeout) => panic!("the server never exited"),
        }
    }
    let status = server.0.wait().expect("wait for the server");
    assert_eq!(status.code(), Some(0), "{after_term:#?}");

    let drained = records(store.as_ref()).await;
    assert_eq!(drained.len(), 1);
    assert_eq!(drained[0].0, *id, "the same record");
    let stamped =
        released::admitted(&drained[0].1, id.as_bytes(), &KEY).expect("signed as a heartbeat is");
    assert_eq!(stamped.heartbeat_unix_ns, i64::MIN);
    assert_eq!(stamped.started_unix_ns, heartbeat.started_unix_ns);
    let block = |bytes: &Bytes| {
        let record = WorkerHeartbeat::decode(bytes.clone()).expect("a heartbeat");
        record.info.expect("an information block")
    };
    assert_eq!(block(&drained[0].1), block(bytes), "the same block");
}
