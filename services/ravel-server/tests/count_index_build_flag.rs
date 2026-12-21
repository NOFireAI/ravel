//! `RAVEL_COUNT_INDEX_BUILD`, the environment spelling of
//! `--count-index-build` (ADR-5255 decision 7), reaches the
//! `CompactorConfig` `resolve_compactor_config` builds. clap reads the
//! variable from the process environment, and setting it in this process
//! would leak into every other test, so the resolution runs in a child
//! process (this same test binary, re-run with [`CHILD_ENV`] set) and the
//! parent reads the value the child printed.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::process::Command;

use clap::Parser;
use ravel_server::config::{Cli, HostProfile};

/// Set in the child's environment: the child resolves and prints instead of
/// spawning another child.
const CHILD_ENV: &str = "RAVEL_COUNT_INDEX_BUILD_FLAG_CHILD";

/// The child's output line, followed by the resolved value.
const MARKER: &str = "resolved count_index_build=";

/// The child test's name, which the parent passes to `--exact`.
const CHILD_TEST: &str = "child_prints_the_resolved_switch";

/// In the child, resolves the compactor config of a `ravel-server` started
/// with no flags under this process's environment and prints its
/// `count_index_build`, or `refused` when the parse refuses the environment;
/// outside the child it does nothing.
#[test]
fn child_prints_the_resolved_switch() {
    if std::env::var_os(CHILD_ENV).is_none() {
        return;
    }
    let cli = match Cli::try_parse_from(["ravel-server", "--mode", "maintain"]) {
        Ok(cli) => cli,
        Err(e) => {
            println!("{MARKER}refused");
            eprintln!("{e}");
            return;
        }
    };
    let host = HostProfile::new(16, Some(32 << 30), Some(32 << 30), None, None, None);
    let performance = cli.resolve_performance(host).expect("performance");
    let gc_runtime = cli
        .resolve_gc_runtime(performance.query_deadline)
        .expect("gc runtime");
    let config = cli
        .resolve_compactor_config(&gc_runtime, &performance)
        .expect("compactor config");
    println!("{MARKER}{}", config.count_index_build);
}

/// What the child resolved with `RAVEL_COUNT_INDEX_BUILD` set to `value`, or
/// removed for `None`: `true`, `false` or `refused`.
fn resolved_with(value: Option<&str>) -> String {
    let exe = std::env::current_exe().expect("test binary path");
    let mut command = Command::new(exe);
    command
        .args(["--exact", CHILD_TEST, "--nocapture", "--test-threads", "1"])
        .env(CHILD_ENV, "1");
    match value {
        Some(v) => command.env("RAVEL_COUNT_INDEX_BUILD", v),
        None => command.env_remove("RAVEL_COUNT_INDEX_BUILD"),
    };
    let output = command.output().expect("child runs");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "child failed: {}\n{stdout}\n{}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    // libtest prints the test's name on the line the child's output starts.
    let values: Vec<&str> = stdout
        .lines()
        .filter_map(|line| line.split_once(MARKER).map(|(_, value)| value.trim()))
        .collect();
    assert_eq!(values.len(), 1, "one resolved line:\n{stdout}");
    values[0].to_string()
}

/// Unset gives false, `true` gives true and `false` gives false; any other
/// value, `1` included, is refused at the parse.
#[test]
fn count_index_build_env_reaches_the_compactor() {
    if std::env::var_os(CHILD_ENV).is_some() {
        return;
    }
    assert_eq!(resolved_with(None), "false");
    assert_eq!(resolved_with(Some("true")), "true");
    assert_eq!(resolved_with(Some("false")), "false");
    assert_eq!(resolved_with(Some("1")), "refused");
}
