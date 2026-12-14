//! Bloom section time per record of a many-block columnar part (issue
//! #3853), over three record shapes at 16 blocks each, so a block's shared
//! keys were mostly staged by an earlier block: the cluster request shape
//! (`support/cluster_fixture.rs`, several fresh values per line), the ingest
//! flush shape (`benches/common/ingest_shape.rs`) and the bloom staging
//! fixture (`support/bloom_fixture.rs`, a sixteen-word vocabulary). Fixture
//! only: it reports times and each part's staging counts, it asserts none.
//! Ignored: run it in release, alternating binaries built from the two trees
//! being compared,
//!
//! ```sh
//! cargo test --release -p ravel-logseg --test bloom_reuse_probe -- \
//!     --ignored --nocapture
//! ```
//!
//! It prints each object's length and FNV-1a digest, so two trees that should
//! write the same bytes can be compared by eye.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use ravel_logseg::{ColumnarLogBatch, LogRecord, RlogConfig, RlogWriter};

#[path = "support/cluster_fixture.rs"]
mod cluster;

#[allow(dead_code)]
#[path = "../benches/common/ingest_shape.rs"]
mod ingest_shape;

#[path = "support/bloom_fixture.rs"]
mod staging;

const BLOCKS: usize = 16;
const RECORDS: usize = BLOCKS * 8192;
const REPS: usize = 7;
/// The cluster shape's string fields that take a fresh value on every line.
const FRESH_FIELDS: [&str; 4] = ["request_id", "trace_id", "path", "user_id"];

fn loadavg() -> String {
    let s = std::fs::read_to_string("/proc/loadavg").expect("loadavg");
    s.split_whitespace().take(3).collect::<Vec<_>>().join(" ")
}

fn fnv1a(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |h, b| {
        (h ^ u64::from(*b)).wrapping_mul(0x0100_0000_01b3)
    })
}

/// The smallest and the median of `v`, per record.
fn per_record(v: &[u64]) -> (f64, f64) {
    let mut v = v.to_vec();
    v.sort_unstable();
    (
        v[0] as f64 / RECORDS as f64,
        v[v.len() / 2] as f64 / RECORDS as f64,
    )
}

fn probe(shape: &str, records: &[LogRecord]) {
    let batch = ColumnarLogBatch::from_records(records);
    let before = loadavg();
    let mut bloom_ns = Vec::with_capacity(REPS);
    let mut encode_ns = Vec::with_capacity(REPS);
    let mut last = None;
    // The first encode warms caches and the allocator; it is not counted.
    for rep in 0..=REPS {
        let mut w = RlogWriter::new(RlogConfig::default(), cluster::identity());
        w.push_columnar(batch.clone()).expect("push_columnar");
        let (object, _, stats) = w
            .finish_compacted_with_encode_stats(1, vec![7u8; 32], 0)
            .expect("finish_compacted_with_encode_stats");
        if rep > 0 {
            bloom_ns.push(stats.sections.bloom_ns);
            encode_ns.push(stats.sections.total_ns());
        }
        last = Some((object, stats.bloom));
    }
    let (object, bloom) = last.expect("at least one encode");
    let (bloom_min, bloom_median) = per_record(&bloom_ns);
    let (encode_min, encode_median) = per_record(&encode_ns);
    println!(
        "probe {shape} ns/record over {RECORDS} records ({REPS} reps): \
         bloom section min {bloom_min:.0} median {bloom_median:.0}, \
         all sections min {encode_min:.0} median {encode_median:.0} | \
         keys {} cached {} probes {} staged {} hashed {} | \
         loadavg before {before} after {} | object {} bytes fnv {:016x}",
        bloom.keys,
        bloom.keys_cached,
        bloom.probes,
        bloom.staged,
        bloom.hashed,
        loadavg(),
        object.len(),
        fnv1a(&object),
    );
}

#[test]
#[ignore = "timing probe; run in release with --ignored --nocapture"]
fn bloom_section_ns_per_record_over_many_block_parts() {
    let cluster = cluster::cluster_records(RECORDS);
    probe("cluster", &cluster);
    probe("ingest", &ingest_shape::ingest_records(RECORDS));
    probe("staging", &staging::fixture_records(RECORDS));
    // The cluster shape without its four fresh-per-line string fields: what
    // is left repeats from block to block.
    let repeating: Vec<LogRecord> = cluster
        .into_iter()
        .map(|mut r| {
            r.attrs
                .retain(|(name, _)| !FRESH_FIELDS.contains(&name.as_str()));
            r
        })
        .collect();
    probe("cluster-repeating", &repeating);
}
