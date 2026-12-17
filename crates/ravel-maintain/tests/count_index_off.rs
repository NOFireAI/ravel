//! With `count_index_build` off, RLOG compaction publishes the parts it
//! published before the count-index builder existed
//! (docs/adrs/5255-persistent-count-index.md decision 7): the content hashes
//! below were computed by this fixture on the tree the builder was added to.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use common::*;
use ravel_maintain::{
    CompactionOutcome, CompactorConfig, CountIndexReport, CountIndexResult, FixedClock,
    MergeMemoryTracker, compact_bucket,
};
use ravel_object_store::memory::MemoryStore;
use uuid::Uuid;

const WORDS: [&str; 12] = [
    "error", "disk", "full", "retry", "timeout", "user", "login", "GET", "POST", "cache", "miss",
    "ok",
];

async fn seeded() -> MemoryStore {
    let store = MemoryStore::new();
    for input in 0..3u32 {
        let records: Vec<_> = (0..400u32)
            .map(|i| {
                let n = input * 400 + i;
                let body = (0..3 + n % 5)
                    .map(|w| WORDS[((n * 7 + w * 3) % 12) as usize])
                    .chain(std::iter::once(format!("id{}", n % 97).leak() as &str))
                    .collect::<Vec<_>>()
                    .join(" ");
                log_record(i % 5, 1_000 + i64::from(n) * 10, &body)
            })
            .collect();
        seed_rlog_input(
            &store,
            Uuid::from_u128(u128::from(input) + 1),
            1,
            u64::from(input) + 1,
            &records,
        )
        .await;
    }
    store
}

/// The output's part content hashes, hex, in record order.
async fn compact(config: &CompactorConfig) -> Vec<String> {
    let store = seeded().await;
    let clock = FixedClock::new(sealed_now_ns());
    let outcome = compact_bucket(&store, &clock, config, &logs_bucket())
        .await
        .expect("compact");
    assert!(
        matches!(outcome, CompactionOutcome::Compacted { .. }),
        "{outcome:?}"
    );
    let record = fetch_compaction_record(&store, &logs_bucket()).await;
    record
        .parts
        .iter()
        .map(|p| hex::encode(&p.content_hash))
        .collect()
}

fn probing() -> CompactorConfig {
    CompactorConfig {
        rlog_l1_part_memory_target_bytes: Some(96 * 1024),
        rlog_max_l1_part_bytes: Some(2_000),
        ..CompactorConfig::default()
    }
}

/// The parts' content hashes on the tree before the builder (9257302), for
/// [`probing`].
const BEFORE: [&str; 5] = [
    "82131b72281130f7e7274298770a52f4c88c270fa6ee04bd8040523fb6e83822",
    "bc3a127b1e95dd1178ca892ac8e3ce1d45b1e5ac228137c9a5c548e72e97cc7f",
    "433068f19e0d07bc36976b246fb4c3622ae3f6ee76427d85915108d7075a9b62",
    "cbbf1b61513efeb7e533189be474bd4e7bbd30dab5a1f7d6e62cbb891d17498f",
    "ac605363c418f22d0e64675c7f16d274a85aa657341dc6488fa9e25b2ed7c95e",
];

/// With the build off the parts are the bytes the tree before the builder
/// published, some closed by the stored-target probe and some by the closing
/// encode, and an installed report receives nothing: no builder, sink or
/// staging ran. With it on, the parts do not move either.
#[tokio::test]
async fn index_off_is_unchanged() {
    let report = CountIndexReport::new();
    let tracker = MergeMemoryTracker::new();
    let off = CompactorConfig {
        count_index_report: Some(report.clone()),
        merge_memory_tracker: Some(tracker.clone()),
        ..probing()
    };
    assert!(!off.count_index_build, "off by default");
    assert_eq!(compact(&off).await, BEFORE);
    assert!(report.take_outputs().is_empty());
    let closed = tracker.stored_target_flushes();
    assert!(
        closed > 0 && closed < BEFORE.len() as u64,
        "{closed} of {} parts closed by the probe",
        BEFORE.len()
    );

    let on = CompactorConfig {
        count_index_build: true,
        ..off
    };
    assert_eq!(compact(&on).await, BEFORE);
    let outputs = report.take_outputs();
    assert!(
        matches!(outputs.as_slice(), [CountIndexResult::Built(out)] if out.abandoned.is_none()),
        "{outputs:?}"
    );
}
