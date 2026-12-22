//! `--default-ingest-mode` through the shipped binary (ADR-5361): the flag
//! and its environment variable are read by `main`, a value the flag does
//! not know refuses startup, and the process logs the effective default at
//! startup, naming the crash risk and the setting that removes it when the
//! default is buffered.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::io::{BufRead, BufReader, Read};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};

const BINARY: &str = env!("CARGO_BIN_EXE_ravel-server");

/// How long a run may take to either exit or log [`LISTENING`].
const STARTUP_DEADLINE: Duration = Duration::from_secs(30);

/// `main` logs this once the listeners are bound, after `start` has logged
/// the default ingest mode.
const LISTENING: &str = "ravel-server listening";

const ENV: &str = "RAVEL_DEFAULT_INGEST_MODE";

#[derive(Debug, PartialEq, Eq)]
enum Outcome {
    Exited(Option<i32>),
    Listening,
}

fn drain(mut pipe: impl Read + Send + 'static) -> std::thread::JoinHandle<String> {
    std::thread::spawn(move || {
        let mut bytes = Vec::new();
        let _ = pipe.read_to_end(&mut bytes);
        String::from_utf8_lossy(&bytes).into_owned()
    })
}

/// Runs the binary with `args` and `env` (and [`ENV`] removed otherwise)
/// until it exits or logs [`LISTENING`], when it is killed. Returns the
/// outcome with stdout and stderr, ANSI escapes stripped.
fn run(args: &[&str], env: Option<&str>) -> (Outcome, String, String) {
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
        .env_remove(ENV)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(value) = env {
        command.env(ENV, value);
    }
    let mut child = command
        .spawn()
        .unwrap_or_else(|e| panic!("the built binary at {BINARY} must be runnable: {e}"));
    let stderr = drain(child.stderr.take().expect("stderr is piped"));
    let stdout_pipe = child.stdout.take().expect("stdout is piped");
    let (listening_tx, listening_rx) = mpsc::channel();
    let stdout = std::thread::spawn(move || {
        let mut captured = String::new();
        for line in BufReader::new(stdout_pipe).lines() {
            let Ok(line) = line else { break };
            if line.contains(LISTENING) {
                let _ = listening_tx.send(());
            }
            captured.push_str(&line);
            captured.push('\n');
        }
        captured
    });

    let deadline = Instant::now() + STARTUP_DEADLINE;
    let outcome = loop {
        if let Some(status) = child.try_wait().expect("poll the child") {
            break Outcome::Exited(status.code());
        }
        if listening_rx.try_recv().is_ok() {
            let _ = child.kill();
            let _ = child.wait();
            break Outcome::Listening;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            let stderr = stderr.join().unwrap_or_default();
            panic!(
                "ravel-server {args:?} neither exited nor logged {LISTENING:?} within \
                 {STARTUP_DEADLINE:?}; stderr: {stderr}"
            );
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    (
        outcome,
        strip_ansi(&stdout.join().expect("stdout reader")),
        strip_ansi(&stderr.join().expect("stderr reader")),
    )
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

/// A value the flag does not know refuses startup with clap's usage exit
/// code, from the command line and from the environment alike.
#[test]
fn an_unknown_default_ingest_mode_refuses_startup() {
    for (args, env) in [
        (&["--default-ingest-mode", "bogus"][..], None),
        (&["--default-ingest-mode", "strict-aged"][..], None),
        (&[][..], Some("bogus")),
    ] {
        let (outcome, _stdout, stderr) = run(args, env);
        assert_eq!(outcome, Outcome::Exited(Some(2)), "{args:?} {env:?}");
        assert!(
            stderr.contains("--default-ingest-mode"),
            "{args:?} {env:?}: the refusal names the flag; stderr: {stderr}"
        );
    }
}

/// With nothing set the process starts buffered and says so at startup,
/// naming the crash risk and the value that removes it.
#[test]
fn the_buffered_default_is_logged_with_its_risk_and_the_flag() {
    let (outcome, stdout, stderr) = run(&[], None);
    assert_eq!(outcome, Outcome::Listening, "stderr: {stderr}");
    let line = stdout
        .lines()
        .find(|line| line.contains("default ingest mode is buffered"))
        .unwrap_or_else(|| panic!("no startup line for the default; stdout: {stdout}"));
    assert!(
        line.contains("a crash can lose acknowledged data"),
        "{line}"
    );
    assert!(line.contains("--default-ingest-mode strict"), "{line}");
    assert!(line.contains("RAVEL_DEFAULT_INGEST_MODE=strict"), "{line}");
}

/// `RAVEL_DEFAULT_INGEST_MODE=strict` and `--default-ingest-mode strict`
/// each reach the process: it logs the strict default at startup.
#[test]
fn the_strict_default_is_read_from_the_flag_and_the_environment() {
    for (args, env) in [
        (&[][..], Some("strict")),
        (&["--default-ingest-mode", "strict"][..], None),
    ] {
        let (outcome, stdout, stderr) = run(args, env);
        assert_eq!(outcome, Outcome::Listening, "{args:?} {env:?}: {stderr}");
        assert!(
            stdout.contains("default ingest mode is strict"),
            "{args:?} {env:?}: stdout: {stdout}"
        );
        assert!(
            !stdout.contains("default ingest mode is buffered"),
            "{args:?} {env:?}"
        );
    }
}
