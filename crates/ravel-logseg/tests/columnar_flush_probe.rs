//! Timing probe for the columnar writer's block loop (issue #4969), on one
//! 8,192-row flush of the ingest shape (`benches/common/ingest_shape.rs`),
//! which fits one block. Fixture only: it reports a time, it asserts none.
//!
//! The timed region is `RlogWriter::finish` after one `push_columnar`: the
//! whole columnar object build, block loop included. Building the records
//! and the batch is outside it. With the `stage-timing` feature the probe
//! also reports the writer's own bloom construction time
//! (`WriteStats::bloom_total_ns`) per row.
//!
//! Run with
//! `cargo test --release -p ravel-logseg --features stage-timing --test columnar_flush_probe -- --ignored --nocapture`.

#![allow(clippy::expect_used, clippy::unwrap_used)]

#[allow(dead_code)]
#[path = "../benches/common/ingest_shape.rs"]
mod ingest_shape;

use std::hint::black_box;
use std::time::Instant;

use ravel_logseg::{ColumnarLogBatch, ObjectIdentity, RlogConfig, RlogWriter};

const ROWS: usize = 8_192;
const REPS: usize = 9;

fn identity() -> ObjectIdentity {
    ObjectIdentity {
        tenant_hash: [0u8; 16],
        shard: 0,
        writer_id: [0u8; 16],
        writer_epoch: 0,
        writer_seq: 0,
    }
}

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(f64::total_cmp);
    v[v.len() / 2]
}

#[test]
#[ignore = "timing probe; run by hand in release"]
fn columnar_flush_ns_per_row() {
    let records = ingest_shape::ingest_records(ROWS);
    let batch = ColumnarLogBatch::try_from_records(&records).expect("batch");
    let mut total = Vec::with_capacity(REPS);
    let mut bloom = Vec::with_capacity(REPS);
    for rep in 0..=REPS {
        let mut w = RlogWriter::new(RlogConfig::default(), identity());
        w.push_columnar(batch.clone()).expect("push_columnar");
        let start = Instant::now();
        let (object, stats) = w.finish_with_stats().expect("finish");
        let ns = start.elapsed().as_nanos() as f64 / ROWS as f64;
        black_box(object);
        // The first flush warms caches and the allocator; it is not counted.
        if rep == 0 {
            continue;
        }
        total.push(ns);
        #[cfg(feature = "stage-timing")]
        bloom.push(stats.bloom_total_ns as f64 / ROWS as f64);
        #[cfg(not(feature = "stage-timing"))]
        let _ = (&stats, &mut bloom);
    }
    let bloom = if bloom.is_empty() {
        "n/a (no stage-timing)".to_string()
    } else {
        format!("{:.0}", median(bloom))
    };
    println!(
        "columnar flush, {ROWS} ingest-shape rows: finish median {:.0} ns/row, min {:.0} ns/row, \
         bloom median {bloom} ns/row ({REPS} reps)",
        median(total.clone()),
        total.iter().copied().fold(f64::INFINITY, f64::min),
    );
}
