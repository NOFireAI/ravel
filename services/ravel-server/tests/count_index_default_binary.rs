//! The count-index defaults through the shipped binary (ADR-5255 decisions 6
//! and 12): started with no count-index flag over a store it has no compat
//! policy for, `main` runs with the build off, says why on one startup line,
//! and deducts nothing from the merge memory budget. The reads stay on.
//!
//! The keyed runs pin what `main` hands the gate: its deployment key and the
//! store it serves from. A memory store starts empty in every process, so the
//! run over a seeded `sys/compat` uses the in-process fake GCS endpoint.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

use ravel_catalog::compat::{
    COMPAT_FORMAT_VERSION, CompatKeys, FAMILY_COMPACTION_RECORD, FAMILY_DIDX,
    FAMILY_REWRITE_RECORD, create_compat,
};
use ravel_object_store::conformance::{
    CONFORMANCE_SUITE_VERSION, QUALIFICATION_KEY, QualificationRecord, gcs_backend_identity,
};
use ravel_object_store::gcs::GcsStore;
use ravel_object_store::gcs::fake::FakeGcs;
use ravel_proto::sys::v1::{CompatFamily, CompatRecord};

const BINARY: &str = env!("CARGO_BIN_EXE_ravel-server");

/// How long a run may take to log [`LISTENING`].
const STARTUP_DEADLINE: Duration = Duration::from_secs(30);

/// `main` logs this once the listeners are bound.
const LISTENING: &str = "ravel-server listening";

const OFF_LINE: &str = "count index build off: ";

const UNKEYED: &str = "--tenant-hash-unkeyed";

const DEPLOYMENT_KEY: [u8; 32] = [0x5d; 32];

/// The stdout lines the binary logs with `args` up to [`LISTENING`], when it
/// is killed, ANSI escapes stripped.
fn startup_lines(args: &[&str]) -> Vec<String> {
    let mut child = Command::new(BINARY)
        .args(args)
        .args([
            "--listen-http",
            "127.0.0.1:0",
            "--listen-grpc",
            "127.0.0.1:0",
        ])
        .env("RUST_LOG", "info")
        .env_remove("RAVEL_COUNT_INDEX_BUILD")
        .env_remove("RAVEL_COUNT_INDEX_READS")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap_or_else(|e| panic!("the built binary at {BINARY} must be runnable: {e}"));
    let stdout = child.stdout.take().expect("stdout is piped");
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || {
        let mut lines = Vec::new();
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            let line = strip_ansi(&line);
            let listening = line.contains(LISTENING);
            lines.push(line);
            if listening {
                let _ = sender.send(lines);
                return;
            }
        }
    });
    let lines = receiver.recv_timeout(STARTUP_DEADLINE);
    let _ = child.kill();
    let _ = child.wait();
    lines.unwrap_or_else(|e| panic!("ravel-server {args:?} did not log {LISTENING:?}: {e}"))
}

fn strip_ansi(text: &str) -> String {
    let mut plain = String::with_capacity(text.len());
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        if c == '\u{1b}' {
            for c in chars.by_ref() {
                if c.is_ascii_alphabetic() {
                    break;
                }
            }
        } else {
            plain.push(c);
        }
    }
    plain
}

/// Writes [`DEPLOYMENT_KEY`] into `dir` as a `--tenant-hash-key-file`.
fn key_file(dir: &Path) -> String {
    let path = dir.join("deployment.key");
    std::fs::write(&path, "5d".repeat(DEPLOYMENT_KEY.len())).expect("write the deployment key");
    path.display().to_string()
}

/// The one line of `lines` containing `needle`.
fn only<'a>(lines: &'a [String], needle: &str) -> &'a str {
    let found: Vec<&String> = lines.iter().filter(|l| l.contains(needle)).collect();
    assert_eq!(found.len(), 1, "{needle}: {found:#?}");
    found[0]
}

/// Fails against a `main` that resolves the compactor config without the
/// gate: no line says why, and the resolved line shows the build on.
#[test]
fn the_binary_names_why_the_default_build_is_off() {
    let lines = startup_lines(&[UNKEYED]);
    let off = only(&lines, OFF_LINE);
    assert!(off.contains(" INFO "), "{off}");
    assert!(
        off.ends_with(
            "count index build off: no compat policy: no deployment key \
             (--tenant-hash-key-file) to read sys/compat with"
        ),
        "{off}"
    );
    let resolved = only(&lines, "setting=\"rlog_l1_part_memory_target_bytes\"");
    assert!(resolved.contains(" count_index_build=false"), "{resolved}");
    assert!(
        resolved.contains(" count_index_deduction_bytes=0"),
        "{resolved}"
    );
    if cfg!(feature = "sql") {
        let reads = only(&lines, "SQL count-index reads for has_word counts");
        assert!(reads.contains("count_index_reads=true"), "{reads}");
    }
}

/// An operator's `=false` is not explained back to them, and it turns the
/// reads off.
#[test]
fn the_binary_takes_both_switches_off() {
    let lines = startup_lines(&[
        UNKEYED,
        "--count-index-build=false",
        "--count-index-reads=false",
    ]);
    assert!(!lines.iter().any(|l| l.contains(OFF_LINE)), "{lines:#?}");
    let resolved = only(&lines, "setting=\"rlog_l1_part_memory_target_bytes\"");
    assert!(resolved.contains(" count_index_build=false"), "{resolved}");
    if cfg!(feature = "sql") {
        let reads = only(&lines, "SQL count-index reads for has_word counts");
        assert!(reads.contains("count_index_reads=false"), "{reads}");
    }
}

/// A keyed server over a store with no `sys/compat` names that, not a missing
/// key.
///
/// Flip to watch it fail: in `main.rs`, pass `None` to
/// `count_index_build::gate` in place of `deployment_key.as_deref()`.
#[test]
fn the_keyed_binary_names_the_absent_compat_record() {
    let dir = tempfile::tempdir().expect("tempdir");
    let lines = startup_lines(&["--tenant-hash-key-file", &key_file(dir.path())]);
    let off = only(&lines, OFF_LINE);
    assert!(off.contains(" INFO "), "{off}");
    assert!(
        off.ends_with("count index build off: no compat policy: sys/compat is absent"),
        "{off}"
    );
    let resolved = only(&lines, "setting=\"rlog_l1_part_memory_target_bytes\"");
    assert!(resolved.contains(" count_index_build=false"), "{resolved}");
}

/// A keyed server over a store whose `sys/compat` has `didx` active at 1 and
/// `compaction-record` at 3 logs no off line, and resolves with the build on
/// and its memory deducted: 4 merges of 160 MiB.
///
/// Flips to watch it fail, all in the `count_index_build::gate` call of
/// `main.rs`: `None` or another key in place of `deployment_key.as_deref()`,
/// or a fresh `MemoryStore` in place of `store.as_ref()`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_keyed_binary_builds_where_an_index_can_be_published() {
    const BUCKET: &str = "count-index-default";
    let fake = FakeGcs::start(BUCKET).await.expect("fake GCS");
    let record = QualificationRecord {
        suite_version: CONFORMANCE_SUITE_VERSION,
        backend_identity: gcs_backend_identity(BUCKET, Some(fake.endpoint())),
        qualified_unix_ns: 1,
        passed_properties: Vec::new(),
    };
    fake.insert_object(
        QUALIFICATION_KEY,
        serde_json::to_vec(&record).expect("encode qualification"),
    );
    let family = |name: &str, version: u32| CompatFamily {
        family: name.to_string(),
        active_write_version: version,
        activated_epoch: 1,
        ..Default::default()
    };
    create_compat(
        &GcsStore::new(fake.config()).expect("GCS store"),
        &CompatKeys::from_file_keys(&[DEPLOYMENT_KEY]).expect("key"),
        CompatRecord {
            format_version: COMPAT_FORMAT_VERSION,
            compat_epoch: 1,
            families: vec![
                family(FAMILY_COMPACTION_RECORD, 3),
                family(FAMILY_REWRITE_RECORD, 2),
                family(FAMILY_DIDX, 1),
            ],
            ..Default::default()
        },
    )
    .await
    .expect("create sys/compat");

    let endpoint = fake.endpoint().to_string();
    let lines = tokio::task::spawn_blocking(move || {
        let dir = tempfile::tempdir().expect("tempdir");
        startup_lines(&[
            "--tenant-hash-key-file",
            &key_file(dir.path()),
            "--store",
            "gcs",
            "--gcs-bucket",
            BUCKET,
            "--gcs-endpoint",
            &endpoint,
            "--memory-budget-bytes",
            "51539607552",
            "--maintain-unit-concurrency",
            "4",
        ])
    })
    .await
    .expect("the binary run");
    let off: Vec<&String> = lines.iter().filter(|l| l.contains(OFF_LINE)).collect();
    assert!(off.is_empty(), "{off:#?}");
    let resolved = only(&lines, "setting=\"rlog_l1_part_memory_target_bytes\"");
    assert!(resolved.contains(" count_index_build=true"), "{resolved}");
    assert!(
        resolved.contains(" count_index_deduction_bytes=671088640"),
        "{resolved}"
    );
}
