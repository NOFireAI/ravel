//! The reports that carry store request counts split them by issuing task
//! (ADR-5559 decision 1), read from the output of the real binary.
//!
//! The bucket is the fake S3 endpoint this crate's tests use, since a memory
//! store starts empty in every process.

#![allow(clippy::expect_used, clippy::unwrap_used)]

#[allow(clippy::expect_used, dead_code)]
#[path = "../src/fake_s3.rs"]
mod fake_s3;

use std::process::Command;

use clap::Parser;
use ravel_cli::store;
use serde_json::{Value, json};

const TENANT: &str = "acme";
/// An ingest hour in 2021, sealed against the binary's real wall clock. The
/// fake endpoint stamps every object in 2020, so neither commit record is late.
const HOUR: u32 = 450_000;

/// A fake S3 bucket holding two L0 logs objects in shard 0 of `HOUR`, and the
/// tenant's key-epoch record when `key_arn` is given.
async fn seeded_bucket(key_arn: Option<&str>) -> Vec<String> {
    let (endpoint, _fake) = fake_s3::spawn(fake_s3::Echo::Stored, &[]).await;
    let flags: Vec<String> = [
        "--store",
        "s3",
        "--s3-bucket",
        "ravel-test",
        "--s3-endpoint",
        &endpoint,
        "--s3-access-key",
        "test",
        "--s3-secret-key",
        "test",
    ]
    .map(str::to_string)
    .to_vec();
    let argv = std::iter::once("ravel-cli".to_string()).chain(flags.clone());
    let args = store::StoreArgs::try_parse_from(argv).expect("store flags parse");
    let plain = store::build_store(&args).expect("plain store").harness();
    fake_s3::seed::two_l0_logs(plain.as_ref(), TENANT, 0, HOUR).await;
    if let Some(key_arn) = key_arn {
        fake_s3::seed::key_epochs(plain.as_ref(), TENANT, key_arn).await;
    }
    flags
}

async fn stdout(flags: &[String], command: &[&str]) -> String {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_ravel-cli"));
    cmd.args(flags)
        .arg("--tenant-hash-unkeyed")
        .args(command)
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .env_remove("RUST_LOG");
    let out = tokio::task::spawn_blocking(move || cmd.output())
        .await
        .expect("join")
        .expect("run ravel-cli");
    assert!(
        out.status.success(),
        "ravel-cli {command:?} failed\nstderr:\n{}",
        String::from_utf8_lossy(&out.stderr),
    );
    String::from_utf8(out.stdout).expect("utf-8 output")
}

fn calls(put: u64, get: u64, list: u64, list_delimited: u64) -> Value {
    json!({
        "put": put,
        "get": get,
        "head": 0,
        "list": list,
        "list_delimited": list_delimited,
        "delete": 0,
    })
}

/// The task lines a text report prints for `report`, the JSON form of it.
fn lines(report: &Value) -> Vec<String> {
    report
        .as_object()
        .expect("tasks")
        .iter()
        .map(|(task, ops)| {
            let ops: Vec<String> = ops
                .as_object()
                .expect("operations")
                .iter()
                .map(|(op, calls)| format!("{op}={calls}"))
                .collect();
            format!("store_calls_by_task: task={task} {}", ops.join(" "))
        })
        .collect()
}

/// Run `command` with and without `--json`, each over a bucket of its own on
/// which each command of `before` ran first, and check both reports carry
/// `expected` and nothing else under the key. Returns the JSON report.
async fn assert_split(before: &[&[&str]], command: &[&str], expected: Value) -> Value {
    assert_split_seeded(None, before, command, expected).await
}

/// [`assert_split`] over buckets that also hold [`TENANT`]'s key-epoch record
/// with `key_arn` current, when one is given.
async fn assert_split_seeded(
    key_arn: Option<&str>,
    before: &[&[&str]],
    command: &[&str],
    expected: Value,
) -> Value {
    let json_command: Vec<&str> = command.iter().copied().chain(["--json"]).collect();
    let run = async |command: &[&str]| {
        let flags = seeded_bucket(key_arn).await;
        for before in before {
            stdout(&flags, before).await;
        }
        stdout(&flags, command).await
    };
    let (json_out, text_out) = tokio::join!(run(&json_command), run(command));
    let report: Value = serde_json::from_str(&json_out).expect("one JSON document");
    assert_eq!(report["store_calls_by_task"], expected, "{command:?}");
    let printed: Vec<&str> = text_out
        .lines()
        .filter(|line| line.starts_with("store_calls_by_task"))
        .collect();
    assert_eq!(printed, lines(&expected), "{command:?}\n{text_out}");
    report
}

const FOLD: [&str; 8] = [
    "catalog", "fold", "--tenant", TENANT, "--shards", "1", "--signal", "logs",
];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn catalog_fold_prints_its_requests_by_task() {
    // PUT: one part and HEAD. GET: provisioning record, tenant config, HEAD,
    // two commit records and one data object. LIST: the sealed hour's commit
    // records, and the shard's hours. A build that evaluates the invariant
    // macros reads HEAD once more after it publishes.
    let get = 6 + u64::from(ravel_invariant::EVALUATES);
    assert_split(
        &[],
        &FOLD,
        json!({ "fold": calls(2, get, 1, 1), "unattributed": calls(0, 0, 0, 0) }),
    )
    .await;
}

/// The report leaves out what the command calls before it starts the count,
/// all of it under `control`: the `sys/tenancy` read, the `sys/compat` HEAD
/// before the KMS store is built, and the key-epoch read. That they are made is
/// pinned in src/store_task_tests.rs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn catalog_fold_leaves_out_the_calls_before_its_count() {
    const KEY: &str = "arn:aws:kms:us-east-1:111122223333:key/acme-key";
    let mut file = tempfile::NamedTempFile::new().expect("temp file");
    std::io::Write::write_all(
        &mut file,
        format!("[tenants]\n{TENANT} = \"{KEY}\"\n").as_bytes(),
    )
    .expect("write kms file");
    let path = file.path().to_str().expect("utf-8 path");
    let command: Vec<&str> = FOLD
        .into_iter()
        .chain(["--metrics-series-index", "--tenant-kms-config", path])
        .collect();
    // As the plain fold above, and the fold's own HEAD of `sys/compat`.
    let mut fold = calls(2, 6 + u64::from(ravel_invariant::EVALUATES), 1, 1);
    fold["head"] = json!(1);
    assert_split_seeded(
        Some(KEY),
        &[],
        &command,
        json!({ "fold": fold, "unattributed": calls(0, 0, 0, 0) }),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn maintain_backlog_prints_its_requests_by_task() {
    // GET: two commit records. LIST: the shard's commit records.
    let report = assert_split(
        &[],
        &[
            "maintain", "backlog", "--tenant", TENANT, "--signal", "logs",
        ],
        json!({ "harness": calls(0, 2, 1, 0), "unattributed": calls(0, 0, 0, 0) }),
    )
    .await;
    assert_eq!(
        (
            &report["requests"]["list_pages"],
            &report["requests"]["get"]
        ),
        (&json!(1), &json!(2)),
        "the pooled figures count the same calls"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copy_census_prints_its_requests_by_task() {
    // GET: two commit records, then for each of the two objects one read in
    // `census_catalog` and two in `census_exact`. LIST: the bucket.
    let report = assert_split(
        &[],
        &[
            "maintain",
            "copy-census",
            "--tenant",
            TENANT,
            "--signal",
            "logs",
            "--shard",
            "0",
            "--hour",
            "450000",
        ],
        json!({ "harness": calls(0, 8, 1, 0), "unattributed": calls(0, 0, 0, 0) }),
    )
    .await;
    let phase = |name: &str| report["requests"][name]["requests"].clone();
    let phases = ["list", "record_read", "census_catalog", "census_exact"].map(phase);
    assert_eq!(
        phases,
        [1, 2, 2, 4],
        "the per-phase split adds up to the calls"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn key_index_rebuild_prints_its_requests_by_task() {
    // GET: tenant config, HEAD, the one part and the footer of each of the two
    // objects. No object carries a key index, so the rebuild writes nothing.
    let rebuild: Vec<&str> = FOLD.into_iter().chain(["--rebuild-key-index"]).collect();
    assert_split(
        &[
            &FOLD,
            &[
                "typed-attr-column",
                "set",
                TENANT,
                "--index-trace-id",
                "true",
                "--readers-rolled-out",
            ],
        ],
        &rebuild,
        json!({ "fold": calls(0, 5, 0, 0), "unattributed": calls(0, 0, 0, 0) }),
    )
    .await;
}
