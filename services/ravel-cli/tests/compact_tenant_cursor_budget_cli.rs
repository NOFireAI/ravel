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

/// The per-bucket value the flag row asks for, and whether the host check
/// can run: with readable host memory, half of a third of
/// `host_memory_budget_bytes`, so three buckets together hold half the
/// budget and pass the host check on any host size; without it, a fixed
/// 1 GB, which the skipped host check cannot refuse.
fn flag_value_for_detected_memory() -> u64 {
    match ravel_maintain::detect_host_memory_total_bytes() {
        Some(total) => ravel_maintain::host_memory_budget_bytes(total) / 3 / 2,
        None => 1_000_000_000,
    }
}

/// At three concurrent buckets the flag's value is printed undivided and
/// marked as the flag's; unset, the 20 GiB default is divided by three. The
/// flag's value follows the detected host memory so the host check passes on
/// every host: about 2.3 GB on a 16 GB host, 1 GB on an 8 GB host, 5.1 GB on a
/// 32 GB host.
///
/// Red demonstration: drop `merge_cursor_budget_bytes` from the
/// `ScratchOptions` that `run_logged` builds for `CompactTenant`, and the
/// first assertion sees `(default 21474836480 / 3)` instead.
#[test]
fn flag_reaches_the_per_bucket_budget_undivided() {
    let per_bucket = flag_value_for_detected_memory();
    assert!(per_bucket > 0);
    let flagged = compact_tenant_stdout(&["--merge-cursor-budget-bytes", &per_bucket.to_string()]);
    assert_eq!(
        budget_lines(&flagged),
        vec![format!(
            "merge_cursor_budget_bytes: {per_bucket} (flag, per bucket)"
        )]
    );
    let unset = compact_tenant_stdout(&[]);
    assert_eq!(
        budget_lines(&unset),
        vec!["merge_cursor_budget_bytes: 7158278826 (default 21474836480 / 3)"]
    );
}
