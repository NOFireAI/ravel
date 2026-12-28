//! `RAVEL_COUNT_INDEX_BUILD` and `RAVEL_COUNT_INDEX_READS`, the environment
//! spellings of `--count-index-build` and `--count-index-reads` (ADR-5255
//! decisions 7 and 12), reach the `CompactorConfig` `resolve_compactor_config`
//! builds and the `QueryBudgets` `query_budgets` builds. clap reads the
//! variables from the process environment, and setting one in this process
//! would leak into every other test, so the resolution runs in a child
//! process (this same test binary, re-run with [`CHILD_ENV`] set) and the
//! parent reads the values the child printed.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::process::Command;

use clap::Parser;
use ravel_server::config::{Cli, HostProfile};

/// Set in the child's environment: the child resolves and prints instead of
/// spawning another child.
const CHILD_ENV: &str = "RAVEL_COUNT_INDEX_FLAG_CHILD";

/// The child's output line, followed by the resolved values.
const MARKER: &str = "resolved count index switches: ";

/// The child test's name, which the parent passes to `--exact`.
const CHILD_TEST: &str = "child_prints_the_resolved_switches";

const BUILD: &str = "RAVEL_COUNT_INDEX_BUILD";
const READS: &str = "RAVEL_COUNT_INDEX_READS";

/// In the child, resolves the compactor config and the query budgets of a
/// `ravel-server` started with no flags under this process's environment and
/// prints both switches, or `refused` when the parse refuses the environment;
/// outside the child it does nothing.
#[test]
fn child_prints_the_resolved_switches() {
    if std::env::var_os(CHILD_ENV).is_none() {
        return;
    }
    let cli = match Cli::try_parse_from(["ravel-server"]) {
        Ok(cli) => cli,
        Err(e) => {
            println!("{MARKER}refused");
            eprintln!("{e}");
            return;
        }
    };
    let host = HostProfile::new(
        16,
        Some(32 << 30),
        Some(32 << 30),
        None,
        None,
        None,
        None,
        None,
        None,
    );
    let performance = cli.resolve_performance(&host).expect("performance");
    let gc_runtime = cli
        .resolve_gc_runtime(performance.query_deadline)
        .expect("gc runtime");
    let config = cli
        .resolve_compactor_config(&gc_runtime, &performance)
        .expect("compactor config");
    let budgets = cli.query_budgets(&performance).expect("query budgets");
    println!(
        "{MARKER}build={} reads={}",
        config.count_index_build, budgets.count_index_reads
    );
}

/// What the child resolved with `variable` set to `value`, or with neither
/// variable set for `None`.
fn resolved_with(setting: Option<(&str, &str)>) -> String {
    let exe = std::env::current_exe().expect("test binary path");
    let mut command = Command::new(exe);
    command
        .args(["--exact", CHILD_TEST, "--nocapture", "--test-threads", "1"])
        .env(CHILD_ENV, "1")
        .env_remove(BUILD)
        .env_remove(READS);
    if let Some((variable, value)) = setting {
        command.env(variable, value);
    }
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

/// With neither variable set both switches are on; each variable moves its
/// own switch alone, and any value but `true` and `false`, `1` included, is
/// refused at the parse.
#[test]
fn count_index_env_reaches_the_compactor_and_the_query_budgets() {
    if std::env::var_os(CHILD_ENV).is_some() {
        return;
    }
    assert_eq!(resolved_with(None), "build=true reads=true");
    for (setting, want) in [
        ((BUILD, "true"), "build=true reads=true"),
        ((BUILD, "false"), "build=false reads=true"),
        ((BUILD, "1"), "refused"),
        ((READS, "true"), "build=true reads=true"),
        ((READS, "false"), "build=true reads=false"),
        ((READS, "1"), "refused"),
    ] {
        assert_eq!(resolved_with(Some(setting)), want, "{setting:?}");
    }
}
