//! Thread CPU per record of the RLOG writer over the bloom staging fixture
//! (issue #4943), through the row path and the columnar path, with token
//! blooms on and off so the staging share can be read off. Ignored: run it in
//! release, alternating binaries built from the two trees being compared,
//!
//! ```sh
//! cargo test --release -p ravel-logseg --test bloom_staging_probe -- \
//!     --ignored --nocapture staging_throughput_probe
//! ```
//!
//! It prints one line per arm and the object's length and FNV-1a digest, so
//! two trees that should write the same bytes can be compared by eye.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use ravel_logseg::ColumnarLogBatch;

#[path = "support/bloom_fixture.rs"]
mod support;
use support::{RECORDS, fixture_records, write_columnar, write_rows};

/// Inner repetitions per arm; the minimum is reported.
const INNER: usize = 5;

/// This thread's on-CPU time in nanoseconds, from the first field of
/// `/proc/thread-self/schedstat`.
fn thread_cpu_ns() -> u64 {
    let s = std::fs::read_to_string("/proc/thread-self/schedstat").expect("schedstat");
    s.split_whitespace()
        .next()
        .and_then(|f| f.parse().ok())
        .expect("schedstat first field")
}

fn loadavg() -> String {
    let s = std::fs::read_to_string("/proc/loadavg").expect("loadavg");
    s.split_whitespace().take(3).collect::<Vec<_>>().join(" ")
}

fn fnv1a(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |h, b| {
        (h ^ u64::from(*b)).wrapping_mul(0x0100_0000_01b3)
    })
}

/// Minimum thread CPU per record over `INNER` runs of `write`, and the last
/// object written.
fn time_arm(mut write: impl FnMut() -> Vec<u8>) -> (f64, Vec<u8>) {
    let mut best = u64::MAX;
    let mut object = Vec::new();
    for _ in 0..INNER {
        let t0 = thread_cpu_ns();
        object = write();
        best = best.min(thread_cpu_ns() - t0);
    }
    (best as f64 / RECORDS as f64, object)
}

#[test]
#[ignore = "timing probe; run in release with --ignored --nocapture"]
fn staging_throughput_probe() {
    let records = fixture_records(RECORDS);
    let batch = ColumnarLogBatch::from_records(&records);
    let before = loadavg();
    let mut objects = Vec::new();
    let mut line = Vec::new();
    for (name, blooms) in [("on", true), ("off", false)] {
        // Inputs are cloned outside the timed region: both paths consume them.
        let mut row_inputs: Vec<_> = (0..INNER).map(|_| records.clone()).collect();
        let (row, row_object) = time_arm(|| write_rows(row_inputs.pop().unwrap(), blooms));
        let mut col_inputs: Vec<_> = (0..INNER).map(|_| batch.clone()).collect();
        let (col, col_object) = time_arm(|| write_columnar(col_inputs.pop().unwrap(), blooms));
        assert_eq!(
            row_object, col_object,
            "the two paths write the same object"
        );
        line.push(format!("row_{name}={row:.1} col_{name}={col:.1}"));
        objects.push(row_object);
    }
    let on = &objects[0];
    println!(
        "probe ns/record: {} | loadavg before {before} after {} | object {} bytes fnv {:016x}",
        line.join(" "),
        loadavg(),
        on.len(),
        fnv1a(on),
    );
}
