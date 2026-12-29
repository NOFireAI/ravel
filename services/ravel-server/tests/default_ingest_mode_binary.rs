//! `--default-ingest-mode` (ADR-5361) and `--required-ingest-mode` (ADR-5479
//! decision 3) through the shipped binary: each flag
//! and its environment variable are read by `main`, a value the flag does
//! not know refuses startup, and the process logs the effective default at
//! startup, naming the crash risk and the setting that removes it when the
//! default is buffered, or the requirement when one is set.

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

const REQUIRED_ENV: &str = "RAVEL_REQUIRED_INGEST_MODE";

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

/// [`run_env`] with [`ENV`] set to `env`, if any.
fn run(args: &[&str], env: Option<&str>) -> (Outcome, String, String) {
    let env: Vec<_> = env.map(|value| (ENV, value)).into_iter().collect();
    run_env(args, &env)
}

/// Runs the binary with `args` and `env` ([`ENV`] and [`REQUIRED_ENV`] are
/// removed otherwise) until it exits or logs [`LISTENING`], when it is
/// killed. Returns the outcome with stdout and stderr, ANSI escapes stripped.
fn run_env(args: &[&str], env: &[(&str, &str)]) -> (Outcome, String, String) {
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
        .env_remove(REQUIRED_ENV)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command.envs(env.iter().copied());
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
        // The state `--required-ingest-mode strict` sets is not a value of
        // this flag.
        (&["--default-ingest-mode", "required-strict"][..], None),
        (&["--default-ingest-mode", "strict-required"][..], None),
        (
            &["--default-ingest-mode", "required-strict-over-buffered"][..],
            None,
        ),
        (
            &["--default-ingest-mode", "required-strict-over-strict"][..],
            None,
        ),
        (&[][..], Some("required-strict")),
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
        line.contains("a crash or a storage outage can lose acknowledged data"),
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

/// `--required-ingest-mode` takes `none` and `strict` only. Any other value
/// refuses startup, and an empty `RAVEL_REQUIRED_INGEST_MODE` is refused too,
/// not read as `none`.
///
/// Flip to watch it fail: give the flag a `value_parser` that maps `""` to
/// `RequiredIngestMode::None`.
#[test]
fn an_empty_or_unknown_required_ingest_mode_refuses_startup() {
    for (args, env) in [
        (&[][..], &[(REQUIRED_ENV, "")][..]),
        (&["--required-ingest-mode", ""][..], &[]),
        (&["--required-ingest-mode="][..], &[]),
        (&[][..], &[(REQUIRED_ENV, "bogus")][..]),
        (&["--required-ingest-mode", "buffered"][..], &[]),
        (&["--required-ingest-mode", "strict-aged"][..], &[]),
    ] {
        let (outcome, _stdout, stderr) = run_env(args, env);
        assert_eq!(outcome, Outcome::Exited(Some(2)), "{args:?} {env:?}");
        assert!(
            stderr.contains("--required-ingest-mode"),
            "{args:?} {env:?}: the refusal names the flag; stderr: {stderr}"
        );
    }
}

/// A required strict mode is valid beside `--default-ingest-mode buffered`,
/// from the flag and the environment alike: the process starts and its start
/// line says strict is required and what that overrides. Beside a strict
/// default the line is the same. `none` leaves the default's own line.
#[test]
fn a_required_strict_mode_starts_beside_a_buffered_default_and_is_logged() {
    for (args, env) in [
        (
            &[
                "--required-ingest-mode",
                "strict",
                "--default-ingest-mode",
                "buffered",
            ][..],
            &[][..],
        ),
        (&[][..], &[(REQUIRED_ENV, "strict"), (ENV, "buffered")][..]),
        (&[][..], &[(REQUIRED_ENV, "strict"), (ENV, "strict")][..]),
    ] {
        let (outcome, stdout, stderr) = run_env(args, env);
        assert_eq!(outcome, Outcome::Listening, "{args:?} {env:?}: {stderr}");
        let line = stdout
            .lines()
            .find(|line| line.contains("strict ingest mode is required"))
            .unwrap_or_else(|| panic!("no start line for the requirement; stdout: {stdout}"));
        assert!(
            line.contains(
                "overrides --default-ingest-mode and a request's x-ravel-ingest-mode: buffered \
                 header"
            ),
            "{line}"
        );
        assert!(line.contains("required-strict"), "{line}");
        assert!(!stdout.contains("default ingest mode is"), "{stdout}");
    }

    let (outcome, stdout, stderr) = run_env(&["--required-ingest-mode", "none"], &[]);
    assert_eq!(outcome, Outcome::Listening, "stderr: {stderr}");
    assert!(
        stdout.contains("default ingest mode is buffered"),
        "{stdout}"
    );
}
