//! `RAVEL_MAINTAIN_UNIT_CPU_LOW_PRIORITY`, the environment spelling of
//! `--maintain-unit-cpu-low-priority` (issue #5417), reaches the
//! `CompactorConfig` `resolve_compactor_config` builds. clap reads the
//! variable from the process environment, and setting it in this process
//! would leak into every other test, so the resolution runs in a child
//! process (this same test binary, re-run with [`CHILD_ENV`] set) and the
//! parent reads what the child printed.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::process::Command;

use clap::Parser;
use ravel_server::config::{Cli, HostProfile};

/// Set in the child's environment to the child's command line, separated by
/// spaces: the child resolves it and prints instead of spawning another child.
const CHILD_ENV: &str = "RAVEL_UNIT_CPU_LOW_PRIORITY_CHILD";

/// The child's output line, followed by what it resolved.
const MARKER: &str = "resolved unit cpu mode: ";

/// The child test's name, which the parent passes to `--exact`.
const CHILD_TEST: &str = "child_prints_the_resolved_unit_cpu_mode";

const VARIABLE: &str = "RAVEL_MAINTAIN_UNIT_CPU_LOW_PRIORITY";

/// What a `ravel-server` given `flags` does under this process's environment:
/// the resolved modes, or which startup step refused.
fn outcome(flags: &str) -> String {
    let argv = std::iter::once("ravel-server").chain(flags.split_whitespace());
    let Ok(cli) = Cli::try_parse_from(argv) else {
        return "parse refused".to_string();
    };
    if let Err(e) = cli.validate() {
        eprintln!("{e:#}");
        return "validate refused".to_string();
    }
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
    match cli.resolve_compactor_config(&gc_runtime, &performance) {
        Ok(config) => format!(
            "low_priority={} budget={}",
            config.rlog_unit_cpu_low_priority, config.rlog_unit_cpu_budget
        ),
        Err(e) => {
            eprintln!("{e:#}");
            "config refused".to_string()
        }
    }
}

/// In the child, prints [`outcome`] of the flags in [`CHILD_ENV`]; outside
/// the child it does nothing.
#[test]
fn child_prints_the_resolved_unit_cpu_mode() {
    if let Ok(flags) = std::env::var(CHILD_ENV) {
        println!("{MARKER}{}", outcome(&flags));
    }
}

/// [`outcome`] of `flags` in a child with the variable set to `value`, or
/// unset for `None`.
fn outcome_with(value: Option<&str>, flags: &str) -> String {
    let exe = std::env::current_exe().expect("test binary path");
    let mut command = Command::new(exe);
    command
        .args(["--exact", CHILD_TEST, "--nocapture", "--test-threads", "1"])
        .env(CHILD_ENV, flags)
        .env_remove(VARIABLE);
    if let Some(value) = value {
        command.env(VARIABLE, value);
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

/// The variable sets what the flag sets, the flag wins over it, and startup
/// refuses it where it refuses the flag: `true` beside the budget and without
/// the maintenance loop, and any value but `true` and `false`.
#[test]
fn the_low_priority_env_reaches_the_compactor_config() {
    if std::env::var_os(CHILD_ENV).is_some() {
        return;
    }
    const ON: &str = "low_priority=true budget=false";
    const OFF: &str = "low_priority=false budget=false";
    const BUDGET: &str = "low_priority=false budget=true";
    for (value, flags, want) in [
        (None, "", ON),
        (Some("true"), "", ON),
        (Some("false"), "", OFF),
        (Some("1"), "", "parse refused"),
        (Some("false"), "--maintain-unit-cpu-low-priority", ON),
        (Some("true"), "--maintain-unit-cpu-low-priority=false", OFF),
        (None, "--maintain-unit-cpu-budget", BUDGET),
        (Some("false"), "--maintain-unit-cpu-budget", BUDGET),
        (Some("true"), "--maintain-unit-cpu-budget", "config refused"),
        (None, "--mode query", OFF),
        (Some("false"), "--mode query", OFF),
        (Some("true"), "--mode query", "validate refused"),
    ] {
        assert_eq!(outcome_with(value, flags), want, "{value:?} {flags:?}");
    }
}
