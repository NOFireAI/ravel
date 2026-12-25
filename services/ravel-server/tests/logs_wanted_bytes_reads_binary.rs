//! `--logs-wanted-bytes-reads` through the shipped binary (issue #5466): the
//! flag and `RAVEL_LOGS_WANTED_BYTES_READS` are read by `main`, and the
//! `logs fetch policy resolved` startup line reports the switch, off when
//! neither is set.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

const BINARY: &str = env!("CARGO_BIN_EXE_ravel-server");
const ENV: &str = "RAVEL_LOGS_WANTED_BYTES_READS";
const RESOLVED: &str = "logs fetch policy resolved";
const STARTUP_DEADLINE: Duration = Duration::from_secs(30);

/// The binary's [`RESOLVED`] line under `args` and `env`. The process is killed once it has logged it.
fn resolved_line(args: &[&str], env: Option<&str>) -> String {
    let mut command = Command::new(BINARY);
    command
        .args(args)
        .args([
            "--listen-http",
            "127.0.0.1:0",
            "--listen-grpc",
            "127.0.0.1:0",
            "--tenant-hash-unkeyed",
        ])
        .env("RUST_LOG", "info")
        .env("NO_COLOR", "1")
        .env_remove(ENV)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    if let Some(value) = env {
        command.env(ENV, value);
    }
    let mut child = command
        .spawn()
        .unwrap_or_else(|e| panic!("the built binary at {BINARY} must be runnable: {e}"));
    let stdout = child.stdout.take().expect("stdout is piped");
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || {
        let resolved = BufReader::new(stdout)
            .lines()
            .map_while(Result::ok)
            .find(|line| line.contains(RESOLVED));
        let _ = sender.send(resolved);
    });
    let line = receiver.recv_timeout(STARTUP_DEADLINE);
    let _ = child.kill();
    let _ = child.wait();
    line.ok()
        .flatten()
        .unwrap_or_else(|| panic!("ravel-server {args:?} {env:?} did not log {RESOLVED:?}"))
}

#[test]
fn the_binary_reads_the_switch_from_the_flag_and_the_environment() {
    for (args, env, on) in [
        (&[][..], None, false),
        (&["--logs-wanted-bytes-reads"][..], None, true),
        (&[][..], Some("true"), true),
        (
            &["--logs-wanted-bytes-reads=false"][..],
            Some("true"),
            false,
        ),
    ] {
        let line = resolved_line(args, env);
        assert!(
            line.contains(&format!("wanted_bytes_reads={on}")),
            "{args:?} {env:?}: {line}"
        );
    }
}
