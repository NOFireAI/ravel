//! ADR-3853 F2 on the shipped binary: with the reader of its stdout stalled,
//! `ravel-server` keeps answering, renders its dropped-line counter on
//! `/metrics`, and still exits by itself, after a refused startup too. With a reader that recovers,
//! a clean exit writes every queued line first.
#![cfg(unix)]
#![allow(clippy::expect_used)]

use std::io::{BufRead, BufReader, Read as _, Write as _};
use std::net::TcpStream;
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::process::{Child, ChildStdout, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

const BINARY: &str = env!("CARGO_BIN_EXE_ravel-server");

/// Turns a hang into a failure on a loaded host; nothing is measured by it.
const DEADLINE: Duration = Duration::from_secs(60);

/// A server whose stdout nobody reads past the line that names its address.
struct StalledServer {
    child: Child,
    address: String,
    stdout: Option<BufReader<ChildStdout>>,
}

/// Kills the child if an assertion unwinds first.
impl Drop for StalledServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl StalledServer {
    async fn start(shutdown_timeout: &str) -> Self {
        let mut child = Command::new(BINARY)
            .args(["--mode", "gateway"])
            .args(["--listen-http", "127.0.0.1:0"])
            .args(["--listen-grpc", "127.0.0.1:0"])
            .args(["--shutdown-timeout", shutdown_timeout])
            .arg("--tenant-hash-unkeyed")
            .env("RUST_LOG", "trace")
            .env("NO_COLOR", "1")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("the built binary must be runnable");
        let mut stdout = BufReader::new(child.stdout.take().expect("stdout is piped"));
        let mut server = Self {
            child,
            address: String::new(),
            stdout: None,
        };
        let (address_tx, address_rx) = tokio::sync::oneshot::channel();
        std::thread::spawn(move || {
            let mut line = String::new();
            while stdout.read_line(&mut line).is_ok_and(|read| read > 0) {
                if line.contains("ravel-server listening") {
                    let address = line
                        .split_whitespace()
                        .find_map(|field| field.strip_prefix("http="))
                        .map(str::to_string);
                    let _ = address_tx.send((address, stdout));
                    return;
                }
                line.clear();
            }
        });
        let (address, stdout) = tokio::time::timeout(DEADLINE, address_rx)
            .await
            .expect("the server must start in time")
            .expect("the server must log its address");
        server.address = address.expect("an http= field");
        server.stdout = Some(stdout);
        server
    }

    /// At `trace` the server logs one line for each accepted connection. The
    /// peer addresses those lines name, in order.
    async fn log_lines(&self, count: usize) -> Vec<String> {
        let address = self.address.clone();
        tokio::task::spawn_blocking(move || {
            (0..count)
                .map(|_| {
                    TcpStream::connect(&address)
                        .and_then(|connection| connection.local_addr())
                        .expect("the server must keep accepting")
                        .to_string()
                })
                .collect()
        })
        .await
        .expect("connect loop")
    }

    /// The value of the process's one `ravel_log_lines_dropped_total` sample,
    /// from `/metrics`.
    async fn dropped(&self) -> u64 {
        let response = reqwest::Client::new()
            .get(format!("http://{}/metrics", self.address))
            .timeout(DEADLINE)
            .send()
            .await
            .expect("the server must keep answering");
        let body = response.text().await.expect("metrics body");
        let samples: Vec<&str> = body
            .lines()
            .filter_map(|line| line.strip_prefix("ravel_log_lines_dropped_total"))
            .collect();
        assert_eq!(samples.len(), 1, "one sample: {samples:?}");
        samples[0]
            .strip_prefix("{mode=\"gateway\"} ")
            .expect("the mode label alone")
            .parse()
            .expect("a counter value")
    }

    fn terminate(&self) {
        let term = Command::new("kill")
            .args(["-TERM", &self.child.id().to_string()])
            .status()
            .expect("`kill` must be runnable");
        assert!(term.success());
    }

    async fn wait(&mut self) -> ExitStatus {
        let limit = Instant::now() + DEADLINE;
        loop {
            if let Some(status) = self.child.try_wait().expect("poll the child") {
                return status;
            }
            assert!(Instant::now() < limit, "the server never exited");
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }
}

/// Connections logged after the address line, with nobody reading stdout.
/// Each logs one line of more than 64 bytes at `trace`, so together they are
/// several times the 64 KiB a pipe holds and the writer thread is blocked on
/// the pipe well before the last one.
const STALLING_CONNECTIONS: usize = 4_000;

/// The exit code is not asserted: a 3 s drain after this many connections can
/// overrun on a loaded host, and the claim is that the process ends by itself.
/// Neither is the dropped count: filling the queue's 16,384 lines one
/// connection at a time depends on the host's speed, and
/// `a_blocked_diagnostic_sink_leaves_a_required_audit_write_untouched` reads
/// the count on a real `/metrics` with a sink it controls.
#[tokio::test]
async fn a_stalled_stdout_reader_neither_blocks_the_server_nor_its_exit() {
    let mut server = StalledServer::start("3s").await;
    server.log_lines(STALLING_CONNECTIONS).await;
    // The server still answers with its log writer blocked.
    let _ = server.dropped().await;
    server.terminate();
    let status = server.wait().await;
    assert!(status.code().is_some(), "ended by a signal: {status:?}");
}

/// A stdout with no room for one more byte, and the end that would have to be
/// read to make room.
fn full_stdout() -> (Stdio, UnixStream) {
    let (mut stdout, reader) = UnixStream::pair().expect("socket pair");
    stdout.set_nonblocking(true).expect("nonblocking");
    for chunk in [4096, 1] {
        let refused = loop {
            if let Err(err) = stdout.write(&vec![b'.'; chunk]) {
                break err;
            }
        };
        assert_eq!(refused.kind(), std::io::ErrorKind::WouldBlock);
    }
    stdout.set_nonblocking(false).expect("blocking");
    (Stdio::from(OwnedFd::from(stdout)), reader)
}

/// A refused startup does not wait `--shutdown-timeout` for a stalled stdout.
/// The timeout is an hour, so only the short budget ends this inside
/// [`DEADLINE`].
#[tokio::test]
async fn a_refused_startup_exits_soon_with_stdout_stalled() {
    let (stdout, _unread) = full_stdout();
    let child = Command::new(BINARY)
        .args(["--mode", "gateway"])
        .args(["--listen-http", "127.0.0.1:0"])
        .args(["--listen-grpc", "127.0.0.1:0"])
        .args(["--shutdown-timeout", "1h"])
        .arg("--tenant-hash-unkeyed")
        // Parsed after the startup has logged its resolved settings.
        .args(["--store-probe-interval", "0s"])
        .env("RUST_LOG", "info")
        .stdin(Stdio::null())
        .stdout(stdout)
        .stderr(Stdio::piped())
        .spawn()
        .expect("the built binary must be runnable");
    let mut server = StalledServer {
        child,
        address: String::new(),
        stdout: None,
    };
    let status = server.wait().await;
    let mut refusal = String::new();
    let mut stderr = server.child.stderr.take().expect("stderr is piped");
    stderr.read_to_string(&mut refusal).expect("read stderr");
    assert_eq!(status.code(), Some(1), "{status:?}: {refusal}");
    assert!(refusal.contains("--store-probe-interval"), "{refusal}");
}

/// The lines are several times a pipe's 64 KiB and well under the queue's
/// bounds, so at the SIGTERM most of them are in the queue.
#[tokio::test]
async fn a_clean_exit_writes_every_queued_line() {
    const LINES: usize = 5_000;
    let mut server = StalledServer::start("60s").await;
    let connected = server.log_lines(LINES).await;
    assert_eq!(server.dropped().await, 0);
    server.terminate();

    // Resume reading only once the shutdown has nothing left but the queue. A
    // server that does not wait for it has exited by then; one that does
    // passes however long this takes.
    let limit = Instant::now() + DEADLINE;
    while TcpStream::connect(&server.address).is_ok() {
        assert!(Instant::now() < limit, "the listener never closed");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let exited = server.child.try_wait().expect("poll the child");
    assert_eq!(exited, None, "exited with lines still queued");

    let mut stdout = server.stdout.take().expect("the unread stdout");
    let text = tokio::task::spawn_blocking(move || {
        let mut text = String::new();
        stdout.read_to_string(&mut text).map(|_| text)
    })
    .await
    .expect("reader thread")
    .expect("read stdout to its end");
    let status = server.wait().await;
    assert_eq!(status.code(), Some(0), "{status:?}");

    // The scrape and the probes above connected after these.
    let accepted: Vec<&str> = text
        .lines()
        .filter_map(|line| {
            let (_, rest) = line.split_once("axum::serve: connection ")?;
            rest.strip_suffix(" accepted")
        })
        .take(LINES)
        .collect();
    assert_eq!(accepted, connected);
    // The queue is written in order, so this line proves the ones before it.
    // A background task may still log after it.
    let complete = text
        .lines()
        .filter(|line| line.ends_with("shutdown complete"))
        .count();
    let tail: Vec<&str> = text.lines().rev().take(5).collect();
    assert_eq!(complete, 1, "last lines, newest first: {tail:?}");
}
