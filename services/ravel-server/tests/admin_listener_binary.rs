//! `--admin-listener` through the shipped binary (ADR-5647 decision 1): the
//! equal-address refusals, the startup line, and that `main` hands the address
//! and `--advertise-address` to the server.

#![allow(clippy::expect_used)]

#[path = "support/fragment_tls.rs"]
mod fragment_tls;

use std::io::{BufRead, BufReader};
use std::net::{SocketAddr, TcpListener};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const BINARY: &str = env!("CARGO_BIN_EXE_ravel-server");
const EXIT_DEADLINE: Duration = Duration::from_secs(30);

/// Runs the binary with `args`, which it must refuse, and returns its exit
/// code, stdout and stderr. A process still running at [`EXIT_DEADLINE`] is
/// killed and fails the test.
fn refused(args: &[&str]) -> (Option<i32>, String, String) {
    let mut child = Command::new(BINARY)
        .args(args)
        .arg("--tenant-hash-unkeyed")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("the built binary runs");
    let deadline = Instant::now() + EXIT_DEADLINE;
    while child.try_wait().expect("poll the child").is_none() {
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("ravel-server {args:?} started instead of refusing");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    let output = child.wait_with_output().expect("collect the output");
    (
        output.status.code(),
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

/// The address is held by this test, so a process that got as far as binding
/// it would fail with an address-in-use error rather than the one asserted.
#[test]
fn the_binary_refuses_an_admin_listener_equal_to_another_listener() {
    let taken = TcpListener::bind("127.0.0.1:0").expect("reserve an address");
    let shared = taken.local_addr().expect("address").to_string();
    let dir = tempfile::tempdir().expect("temp dir");
    let write = |name: &str, text: &str| {
        let path = dir.path().join(name);
        std::fs::write(&path, text).expect("write a file");
        path.display().to_string()
    };
    let key = write("record.key", &"5a".repeat(32));
    let cert = write("tls.crt", fragment_tls::TEST_FRAGMENT_CERT_PEM);
    let tls_key = write("tls.key", fragment_tls::TEST_FRAGMENT_KEY_PEM);
    let ca = write("ca.crt", fragment_tls::TEST_FRAGMENT_CA_PEM);

    let free = [
        "--listen-http",
        "127.0.0.1:0",
        "--listen-grpc",
        "127.0.0.1:0",
    ];
    let cases: [(&str, Vec<&str>); 5] = [
        ("--listen-http", vec!["--listen-grpc", "127.0.0.1:0"]),
        ("--listen-grpc", vec!["--listen-http", "127.0.0.1:0"]),
        ("--mtls-listener", [&free[..], &["--mtls-enabled"]].concat()),
        (
            "--fragment-listener",
            [
                &free[..],
                &[
                    "--distributed-query",
                    "--fragment-key-file",
                    &key,
                    "--sql-ticket-key-file",
                    &key,
                    "--fragment-tls-cert",
                    &cert,
                    "--fragment-tls-key",
                    &tls_key,
                    "--fragment-tls-ca",
                    &ca,
                ],
            ]
            .concat(),
        ),
        ("--listen-health", free.to_vec()),
    ];
    for (flag, others) in cases {
        let mut args = vec!["--admin-listener", shared.as_str(), flag, shared.as_str()];
        args.extend(others);
        let (code, stdout, stderr) = refused(&args);
        assert_eq!(code, Some(1), "{flag}: {stderr}");
        assert!(stdout.is_empty(), "{flag}: {stdout}");
        let expected = format!("--admin-listener '{shared}' must not equal {flag} '{shared}'");
        assert!(stderr.contains(&expected), "{flag}: {stderr}");
    }
}

/// One GET over a plain socket: the status line and the rest of the response.
fn get(addr: SocketAddr, path: &str) -> String {
    use std::io::{Read, Write};
    let mut stream = std::net::TcpStream::connect(addr).expect("connect");
    write!(
        stream,
        "GET {path} HTTP/1.1\r\nHost: admin\r\nConnection: close\r\n\r\n"
    )
    .expect("send");
    let mut response = String::new();
    stream.read_to_string(&mut response).expect("read");
    response
}

#[test]
fn the_binary_serves_the_route_and_says_it_takes_no_credential() {
    let mut child = Command::new(BINARY)
        // Equal to the two below: port 0 collides with nothing.
        .args(["--admin-listener", "127.0.0.1:0"])
        .args(["--listen-http", "127.0.0.1:0"])
        .args(["--listen-grpc", "127.0.0.1:0"])
        .args(["--mode", "gateway", "--tenant-hash-unkeyed"])
        .args(["--advertise-address", "gateway-0.internal:4320"])
        .env("RUST_LOG", "info")
        .env("NO_COLOR", "1")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("the built binary runs");
    let stdout = child.stdout.take().expect("stdout is piped");
    let (sender, lines) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            if sender.send(line).is_err() {
                return;
            }
        }
    });
    let mut admin_lines = Vec::new();
    let deadline = Instant::now() + EXIT_DEADLINE;
    while let Ok(line) = lines.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
        if line.contains("admin listener bound") {
            admin_lines.push(line.clone());
        }
        if line.contains("ravel-server listening") {
            break;
        }
    }
    let answer = admin_lines.first().and_then(|line| {
        let addr = line.split("admin=").nth(1)?.split_whitespace().next()?;
        let port = addr.parse::<SocketAddr>().ok()?.port();
        let addr = SocketAddr::from(([127, 0, 0, 1], port));
        Some(get(addr, "/api/v1/admin/cluster"))
    });
    let _ = child.kill();
    let _ = child.wait();

    assert_eq!(admin_lines.len(), 1, "{admin_lines:#?}");
    let line = &admin_lines[0];
    assert!(line.contains(" INFO "), "{line}");
    assert!(
        line.contains("/api/v1/admin/cluster takes no credential"),
        "{line}"
    );
    let answer = answer.expect("the line names the bound address");
    assert!(answer.starts_with("HTTP/1.1 200 OK\r\n"), "{answer}");
    assert!(answer.contains("\"mode\":\"gateway\""), "{answer}");
    assert!(
        answer.contains("\"advertised_address\":\"gateway-0.internal:4320\""),
        "{answer}"
    );
}
