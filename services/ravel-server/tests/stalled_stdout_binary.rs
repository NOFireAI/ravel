//! ADR-3853 F2 on the shipped binary: with the reader of its stdout stalled,
//! `ravel-server` keeps answering, counts the lines it drops on `/metrics`,
//! and still exits inside `--shutdown-timeout` after a SIGTERM.
#![cfg(unix)]
#![allow(clippy::expect_used)]

use std::io::{BufRead, BufReader};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const BINARY: &str = env!("CARGO_BIN_EXE_ravel-server");

/// Turns a hang into a failure on a loaded host; nothing is measured by it.
const DEADLINE: Duration = Duration::from_secs(60);

/// Kills the child if an assertion unwinds first.
struct KillOnDrop(Child);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The value of the process's one `ravel_log_lines_dropped_total` sample.
fn dropped(body: &str) -> u64 {
    let samples: Vec<&str> = body
        .lines()
        .filter_map(|line| line.strip_prefix("ravel_log_lines_dropped_total{mode=\"gateway\"} "))
        .collect();
    assert_eq!(samples.len(), 1, "one sample with the mode label alone");
    samples[0].parse().expect("a counter value")
}

#[tokio::test]
async fn a_stalled_stdout_reader_neither_blocks_the_server_nor_its_exit() {
    let mut child = KillOnDrop(
        Command::new(BINARY)
            .args(["--mode", "gateway"])
            .args(["--listen-http", "127.0.0.1:0"])
            .args(["--listen-grpc", "127.0.0.1:0"])
            .args(["--shutdown-timeout", "3s"])
            .arg("--tenant-hash-unkeyed")
            .env("RUST_LOG", "trace")
            .env("NO_COLOR", "1")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("the built binary must be runnable"),
    );

    // Read up to the line that names the address, then stop reading and keep
    // the pipe open.
    let mut stdout = BufReader::new(child.0.stdout.take().expect("stdout is piped"));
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
    let (address, _unread_stdout) = tokio::time::timeout(DEADLINE, address_rx)
        .await
        .expect("the server must start in time")
        .expect("the server must log its address");
    let address = address.expect("an http= field");
    let url = format!("http://{address}/metrics");

    let client = reqwest::Client::new();
    let scrape = || async {
        let response = client.get(&url).timeout(DEADLINE).send().await;
        let response = response.expect("the server must keep answering");
        response.text().await.expect("metrics body")
    };
    let limit = Instant::now() + DEADLINE;
    while dropped(&scrape().await) == 0 {
        assert!(Instant::now() < limit, "the queue never filled");
        // At `trace` the server logs one line for each accepted connection.
        let address = address.clone();
        tokio::task::spawn_blocking(move || {
            for _ in 0..1_000 {
                TcpStream::connect(&address).expect("the server must keep accepting");
            }
        })
        .await
        .expect("connect loop");
    }

    let term = Command::new("kill")
        .args(["-TERM", &child.0.id().to_string()])
        .status()
        .expect("`kill` must be runnable");
    assert!(term.success());
    let limit = Instant::now() + DEADLINE;
    let status = loop {
        if let Some(status) = child.0.try_wait().expect("poll the child") {
            break status;
        }
        assert!(
            Instant::now() < limit,
            "the exit waited on the stalled stdout"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    assert_eq!(status.code(), Some(0), "{status:?}");
}
