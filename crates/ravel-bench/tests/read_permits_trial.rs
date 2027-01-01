//! The `read_permits_trial` bin as two processes (issues #5966 and #5985).
//! Linux only, as the bin is; its tests need cores 0 and 1 and one more.
#![cfg(target_os = "linux")]
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::path::Path;
use std::process::Command;

use ravel_bench::read_permits_trial::fixture::{FixtureConfig, ensure_fixture};
use ravel_bench::read_permits_trial::report::{METRICS, WRITE_METRICS};
use ravel_bench::read_permits_trial::server::ServerProcess;

const BIN: &str = env!("CARGO_BIN_EXE_read_permits_trial");

#[test]
fn a_tiny_trial_emits_every_figure_once() {
    let dir = tempfile::tempdir().unwrap();
    let out = Command::new(BIN)
        .arg("--smoke")
        .arg("--fixture-dir")
        .arg(dir.path())
        .output()
        .unwrap();
    let (stdout, stderr) = (
        String::from_utf8(out.stdout).unwrap(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    );
    // 3: every figure is there, and the rule's other cells are not.
    assert_eq!(out.status.code(), Some(3), "{stderr}");
    let doc: serde_json::Value = serde_json::from_str(&stdout).expect("one JSON document");
    let cells = doc["cells"].as_array().unwrap();
    let names: Vec<_> = cells.iter().map(|c| c["cell"].as_str().unwrap()).collect();
    assert_eq!(names, ["p1/c1/strict", "p2/c1/strict"]);
    for metric in METRICS.iter().chain(&WRITE_METRICS) {
        assert_eq!(
            stdout.matches(&format!("\"{metric}\":{{")).count(),
            2,
            "{metric}: once in each of two cells"
        );
    }
    for cell in cells {
        let pooled = |metric: &str| cell[metric]["pooled"].as_f64().unwrap();
        // 5 writes a second over the measured window, which a busy host opens
        // late. Counting the 0.5 s warm-up too would add 2 or 3. The window is
        // read after it ends, so on a busy host it can read long by a write.
        let extra = pooled("write_count") - 5.0 * pooled("window_s");
        assert!((-2.0..=1.01).contains(&extra), "{extra} in {cell}");
        assert_eq!(pooled("write_failed") + pooled("write_refused"), 0.0);
        assert_eq!(pooled("query_failed"), 0.0);
        assert!(pooled("query_count") >= 1.0);
        // Two parts: two gated decodes to a query, none inline.
        assert_eq!(
            pooled("read_gate_decode_jobs"),
            2.0 * pooled("read_gate_queries")
        );
        assert_eq!(pooled("read_gate_decode_inline"), 0.0);
        assert!(pooled("server_cpu_s") > 0.0);
        assert!(pooled("rss_peak_mib") >= pooled("rss_at_start_mib"));
        for probe in ["health_healthz", "health_readyz", "main_healthz"] {
            assert!(pooled(&format!("{probe}_sent")) >= 1.0);
        }
    }
    assert_eq!(doc["stamp"]["server"]["cores"], 2);
    assert_eq!(doc["verdict"]["answer"], "could_not_measure");
}

#[test]
fn a_tiny_logs_trial_emits_every_figure_once() {
    let dir = tempfile::tempdir().unwrap();
    let out = Command::new(BIN)
        .args(["--smoke", "--signal", "logs"])
        .arg("--fixture-dir")
        .arg(dir.path())
        .output()
        .unwrap();
    let (stdout, stderr) = (
        String::from_utf8(out.stdout).unwrap(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    );
    // 3: every figure is there, and the rule's other cells are not.
    assert_eq!(out.status.code(), Some(3), "{stderr}");
    let doc: serde_json::Value = serde_json::from_str(&stdout).expect("one JSON document");
    assert_eq!(doc["stamp"]["signal"], "logs");
    let fixture = &doc["stamp"]["fixture"];
    assert_eq!(
        (&fixture["rows"], &fixture["blocks"]),
        (&16_384.into(), &2.into())
    );
    assert_eq!(fixture["blocks_at_or_above_the_inline_floor"], 2);
    let bytes = |name: &str| fixture[name].as_u64().unwrap();
    assert!(bytes("stored_bytes") < bytes("body_bytes"));
    assert!(bytes("body_bytes") < bytes("uncompressed_bytes"));
    let cells = doc["cells"].as_array().unwrap();
    let names: Vec<_> = cells.iter().map(|c| c["cell"].as_str().unwrap()).collect();
    assert_eq!(names, ["p1/c1/strict", "p2/c1/strict"]);
    for metric in METRICS.iter().chain(&WRITE_METRICS) {
        assert_eq!(
            stdout.matches(&format!("\"{metric}\":{{")).count(),
            2,
            "{metric}: once in each of two cells"
        );
    }
    for cell in cells {
        let pooled = |metric: &str| cell[metric]["pooled"].as_f64().unwrap();
        // The window the cell reports, not the 3 s asked for: see the metrics
        // trial above.
        let extra = pooled("write_count") - 5.0 * pooled("window_s");
        assert!((-2.0..=1.01).contains(&extra), "{extra} in {cell}");
        assert_eq!(pooled("write_failed") + pooled("write_refused"), 0.0);
        assert_eq!(pooled("query_failed"), 0.0, "{stderr}");
        assert!(pooled("query_count") >= 1.0);
        // Two blocks: two gated decodes to a query, none inline.
        assert_eq!(
            pooled("read_gate_decode_jobs"),
            2.0 * pooled("read_gate_queries")
        );
        assert_eq!(pooled("read_gate_decode_inline"), 0.0);
        assert!(pooled("server_cpu_s") > 0.0);
        assert!(pooled("rss_peak_mib") >= pooled("rss_at_start_mib"));
        for probe in ["health_healthz", "health_readyz", "main_healthz"] {
            assert!(pooled(&format!("{probe}_sent")) >= 1.0);
        }
    }
    let lines: Vec<_> = doc["rules"]
        .as_array()
        .unwrap()
        .iter()
        .map(|l| l["line"].as_str().unwrap())
        .collect();
    // The logs rule reads no strict acknowledgement.
    assert!(lines.contains(&"write_ack_p99@c1/buffered"));
    assert!(!lines.contains(&"write_ack_p99@c1/strict"));
    assert_eq!(doc["verdict"]["answer"], "could_not_measure");
}

/// A part always runs one cell, so two parts too short for any run the smoke
/// trial's two cells, and only the second one reports.
#[test]
fn a_trial_in_parts_goes_on_where_the_last_part_stopped() {
    let dir = tempfile::tempdir().unwrap();
    let part = |write_rate: &str| {
        Command::new(BIN)
            .args(["--smoke", "--part-minutes", "0.001"])
            .args(["--write-rate", write_rate])
            .arg("--fixture-dir")
            .arg(dir.path().join("fixture"))
            .arg("--progress-file")
            .arg(dir.path().join("progress"))
            .output()
            .unwrap()
    };
    let first = part("5");
    let stderr = String::from_utf8_lossy(&first.stderr).into_owned();
    assert_eq!(first.status.code(), Some(4), "{stderr}");
    assert!(first.stdout.is_empty());
    let other = part("6");
    assert_eq!(other.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&other.stderr).contains("other settings"));
    let second = part("5");
    let stderr = String::from_utf8_lossy(&second.stderr).into_owned();
    assert_eq!(second.status.code(), Some(3), "{stderr}");
    let doc: serde_json::Value = serde_json::from_slice(&second.stdout).unwrap();
    let names: Vec<_> = doc["cells"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| (c["cell"].as_str().unwrap(), c["repetitions"].as_u64()))
        .collect();
    assert_eq!(
        names,
        [("p1/c1/strict", Some(1)), ("p2/c1/strict", Some(1))]
    );
    assert_eq!(doc["stamp"]["invocations"], 2);
}

fn small_fixture(dir: &Path) {
    let config = FixtureConfig {
        parts: 1,
        series: 50,
        flushes_per_part: 400,
        ..FixtureConfig::PRODUCTION
    };
    let runtime = tokio::runtime::Runtime::new().unwrap();
    ensure_fixture(dir, &config, &runtime).expect("fixture");
}

#[test]
fn the_server_process_sees_two_cores() {
    let dir = tempfile::tempdir().unwrap();
    small_fixture(dir.path());
    let server = ServerProcess::start(Path::new(BIN), 2, dir.path()).expect("server");
    assert_eq!((server.ready.cores, server.ready.workers), (2, 2));
    // The write gate keeps its default for two cores.
    assert_eq!(
        (server.ready.read_permits, server.ready.write_permits),
        (2, 1)
    );
    let status = std::fs::read_to_string(format!("/proc/{}/status", server.pid())).unwrap();
    assert!(
        status
            .lines()
            .any(|l| l.split_whitespace().eq(["Cpus_allowed_list:", "0-1"])),
        "{status}"
    );
    server.stop().expect("clean stop");

    // Without the limit the process refuses, unless the host has two cores.
    if std::thread::available_parallelism().unwrap().get() != 2 {
        let out = Command::new(BIN)
            .args(["server", "--read-permits", "1", "--fixture-dir"])
            .arg(dir.path())
            .stdin(std::process::Stdio::null())
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(2));
        assert!(String::from_utf8_lossy(&out.stderr).contains("cores, expected 2"));
    }
}
