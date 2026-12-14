//! `ravel-cli erase verify` through the binary: the subcommand parses, prints
//! its report, and exits with the documented code. A subprocess gets its own
//! empty `MemoryStore`, so the request has no records and the answer is
//! unknown (exit 3), never verified. The verdict logic itself is tested on
//! MemoryStore fixtures in `ravel_cli::erase::verify_tests`.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::process::Command;

const REQUEST_ID: &str = "00000000-0000-0000-0000-000000005069";

fn run(extra: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_ravel-cli"))
        .args([
            "--store",
            "memory",
            "erase",
            "verify",
            "--tenant",
            "acme",
            "--signal",
            "metrics",
            "--request-id",
            REQUEST_ID,
        ])
        .args(extra)
        .output()
        .expect("run ravel-cli")
}

#[test]
fn erase_verify_without_records_is_unknown_with_exit_3() {
    let output = run(&[]);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        output.status.code(),
        Some(3),
        "stdout: {stdout}\nstderr: {stderr}"
    );
    assert!(
        stdout.starts_with(&format!(
            "erase verify {REQUEST_ID} (tenant acme signal metrics): UNKNOWN\n"
        )),
        "{stdout}"
    );
    assert!(stdout.contains("  served set: not run"), "{stdout}");
    assert!(
        stdout.contains("there is no .dreq and no .done for this request id"),
        "{stdout}"
    );
}

#[test]
fn erase_verify_json_carries_the_same_fields() {
    let output = run(&["--json"]);
    assert_eq!(output.status.code(), Some(3));
    let value: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("stdout is one JSON document");
    assert_eq!(value["verdict"], "unknown");
    assert_eq!(value["exit_code"], 3);
    assert_eq!(value["request_id"], REQUEST_ID);
    assert_eq!(value["request"]["state"], "absent");
    assert_eq!(value["served_set"]["verdict"], "not_run");
    assert_eq!(value["head"]["verdict"], "not_run");
}

#[test]
fn erase_verify_help_documents_every_exit_code() {
    let output = Command::new(env!("CARGO_BIN_EXE_ravel-cli"))
        .args(["erase", "verify", "--help"])
        .output()
        .expect("run ravel-cli");
    assert!(output.status.success());
    let help = String::from_utf8_lossy(&output.stdout);
    for code in [
        "0 verified",
        "3 unknown",
        "4 failed",
        "5 pending",
        "6 could-not-read",
    ] {
        assert!(help.contains(code), "help lacks {code:?}: {help}");
    }
}
