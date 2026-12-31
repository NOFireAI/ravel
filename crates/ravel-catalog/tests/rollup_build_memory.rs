//! `build_rollup_day` does not hold a day's decoded samples: a day of 1,000
//! series and 2 million samples, 32 MB decoded, is built under a memory budget
//! and a heap peak of a fraction of that.
//!
//! dhat's heap maximum is process-wide, so this binary holds one test.

#![allow(clippy::expect_used)]

use std::sync::Arc;

use ravel_catalog::{RollupBuildLimits, RollupDayBuild, build_rollup_day};
use ravel_commit::keys;
use ravel_memory::MemoryBudget;
use ravel_object_store::ObjectStoreBackend;
use ravel_object_store::memory::MemoryStore;
use ravel_proto::catalog::v1::{SnapshotEntry, SnapshotPartRef};
use ravel_segment::{
    CompactionMetaV4, IngestBounds, RunInputV7, SampleProvenance, SegmentIdentity, SegmentWriter,
    SeriesInputV7, SeriesValues, ValueKind, encode_run_v4,
};
use ravel_types::{Label, LabelSet, Sample, SeriesId, Signal, TenantHash};
use uuid::Uuid;

#[global_allocator]
static ALLOC: dhat::Alloc = dhat::Alloc;

const DAY: u32 = 20_000;
const DAY_NS: i64 = DAY as i64 * 24 * 3_600_000_000_000;
const TENANT: TenantHash = TenantHash([0x5a; 16]);
const SERIES: usize = 1_000;
const SOURCES: usize = 10;
/// Samples of one series in one source: a scrape every 15 s over 50 minutes.
const RUN_SAMPLES: usize = 200;
/// The day's samples decoded, at 16 bytes each.
const DECODED_BYTES: u64 = (SERIES * SOURCES * RUN_SAMPLES * 16) as u64;
/// The budget the build runs under, and the ceiling of its heap peak.
const BOUND: u64 = 8 << 20;

/// A compacted object with one run of each series. Every tenth series has a
/// provenance column.
fn source(n: usize) -> (SnapshotEntry, String, bytes::Bytes) {
    let series = (0..SERIES).map(|s| {
        let mut id = [0; 16];
        id[..8].copy_from_slice(&(s as u64).to_be_bytes());
        let samples = (0..RUN_SAMPLES).map(|i| Sample {
            ts_ns: DAY_NS + (n * RUN_SAMPLES + i + 1) as i64 * 15_000_000_000,
            value: (s * 7 + n * RUN_SAMPLES + i) as f64,
        });
        let values = SeriesValues::Scalar(samples.collect());
        let write = |i: usize| (i % 4) as u64;
        let column = (0..RUN_SAMPLES).map(|i| SampleProvenance {
            created_unix_ns: 1_000 + write(i) as i64,
            writer_epoch: 1,
            writer_seq: write(i),
            in_page_index: (i / 4) as u32,
        });
        SeriesInputV7 {
            series_id: SeriesId(id),
            labels: LabelSet::new(vec![
                Label {
                    name: "__name__".to_string(),
                    value: "requests".to_string(),
                },
                Label {
                    name: "series".to_string(),
                    value: format!("s{s}"),
                },
            ])
            .expect("labels"),
            value_kind: ValueKind::Scalar,
            runs: vec![RunInputV7 {
                run: encode_run_v4(&SeriesId(id), 1_000, 1, n as u64, &values).expect("run"),
                provenance: (s % 10 == 0).then(|| column.collect()),
            }],
        }
    });
    let hour = DAY * 24 + n as u32;
    let inputs = [n as u8; 32];
    let written = SegmentWriter::write_v7_with_provenance(
        series.collect(),
        SegmentIdentity {
            tenant_hash: TENANT.0,
            shard: 0,
            writer_id: Uuid::nil().to_string(),
            writer_epoch: 0,
            writer_seq: 0,
        },
        IngestBounds {
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
        },
        CompactionMetaV4 {
            ingest_hour_bucket: hour,
            input_set_hash: inputs,
            part_index: 0,
            level: 1,
        },
        Vec::new(),
    )
    .expect("write");
    let hash = written.summary.blake3;
    let (inputs_hex, hash_hex) = (hex::encode(&inputs[..8]), hex::encode(&hash[..8]));
    let key = keys::l1_part_key(&TENANT, Signal::Metrics, 0, hour, &inputs_hex, 0, &hash_hex);
    let entry = SnapshotEntry {
        level: 1,
        ingest_hour_bucket: hour,
        writer_id: inputs.to_vec(),
        content_hash: hash.to_vec(),
        object_size: written.bytes.len() as u64,
        min_event_ts_ns: written.summary.min_event_ts_ns,
        max_event_ts_ns: written.summary.max_event_ts_ns,
        ..SnapshotEntry::default()
    };
    (entry, key.expect("key"), written.bytes)
}

#[tokio::test]
async fn a_day_is_never_materialised() {
    let store = MemoryStore::new();
    let mut entries = Vec::new();
    for n in 0..SOURCES {
        let (entry, key, bytes) = source(n);
        store
            .put(&key, bytes, Default::default())
            .await
            .expect("put");
        entries.push(entry);
    }
    let object_bytes: u64 = entries.iter().map(|e| e.object_size).sum();
    let part = SnapshotPartRef::default();
    let budget = Arc::new(MemoryBudget::new(BOUND));
    let limits = RollupBuildLimits {
        max_part_bytes: 64 << 10,
        max_fetched_bytes: BOUND,
    };

    let _profiler = dhat::Profiler::builder().testing().build();
    let parts = [(&part, entries.as_slice())];
    let built = build_rollup_day(&store, &budget, &TENANT, DAY, parts, limits).await;
    // The store hands out the bytes it holds, so the heap peak lacks them.
    let peak = dhat::HeapStats::get().max_bytes as u64 + object_bytes;

    let built = match built.expect("within the budget") {
        RollupDayBuild::Built(built) => built,
        RollupDayBuild::NotBuilt { reason, .. } => panic!("not built: {reason}"),
    };
    assert_eq!(built.cost.samples_decoded, 2_000_000);
    assert_eq!(built.cost.series, 1_000);
    println!(
        "peak {peak} bytes with {object_bytes} object bytes; bound {BOUND}; \
         the samples decoded take {DECODED_BYTES}"
    );
    assert!(peak <= BOUND, "heap peak {peak}");
    const { assert!(BOUND * 3 < DECODED_BYTES) };
}
