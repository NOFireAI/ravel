//! `maintain compact-tenant --merge-cursor-budget-bytes` through the real
//! binary: the flag must reach the walk undivided, which only the report's
//! `merge_cursor_budget_bytes` line shows, and the report goes to the
//! process stdout.
#![allow(clippy::expect_used)]

use std::process::Command;

fn compact_tenant_stdout(extra: &[&str]) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_ravel-cli"))
        .args(["--store", "memory", "--tenant-hash-unkeyed"])
        .args(["maintain", "compact-tenant"])
        .args(["--tenant", "acme", "--signal", "logs", "--shards", "1"])
        .args(["--from-hour", "100", "--to-hour", "100"])
        .args(["--bucket-concurrency", "3"])
        .args(extra)
        .output()
        .expect("ravel-cli runs");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "compact-tenant failed:\n{stderr}");
    String::from_utf8(output.stdout).expect("stdout is utf-8")
}

fn budget_lines(stdout: &str) -> Vec<&str> {
    stdout
        .lines()
        .filter(|line| line.starts_with("merge_cursor_budget_bytes:"))
        .collect()
}

/// At three concurrent buckets the flag's value is printed undivided and
/// marked as the flag's; unset, the 20 GiB default is divided by three.
///
/// Red demonstration: drop `merge_cursor_budget_bytes` from the
/// `ScratchOptions` that `run_logged` builds for `CompactTenant`, and the
/// first assertion sees `(default 21474836480 / 3)` instead.
#[test]
fn flag_reaches_the_per_bucket_budget_undivided() {
    let flagged = compact_tenant_stdout(&["--merge-cursor-budget-bytes", "8700000000"]);
    assert_eq!(
        budget_lines(&flagged),
        vec!["merge_cursor_budget_bytes: 8700000000 (flag, per bucket)"]
    );
    let unset = compact_tenant_stdout(&[]);
    assert_eq!(
        budget_lines(&unset),
        vec!["merge_cursor_budget_bytes: 7158278826 (default 21474836480 / 3)"]
    );
}
