//! The heap a merge takes to fill 64 body paths for every row stays inside the
//! part memory target (ADR-5699 decision 7). The only test in its binary:
//! dhat's heap maximum is process-wide.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use std::sync::Arc;

use common::*;
use ravel_logseg::{BodyPathColumn, BodyPathType, LogRecord, WriteVersion, footer};
use ravel_maintain::{CompactionOutcome, CompactorConfig, FixedClock, compact_bucket};
use ravel_object_store::memory::MemoryStore;
use uuid::Uuid;

#[global_allocator]
static ALLOC: dhat::Alloc = dhat::Alloc;

const PATHS: i64 = 64;
const INPUTS: i64 = 4;
const ROWS: i64 = 5_000;
const TARGET: u64 = 20 << 20;

/// Whether the figures are asserted: not in a build whose features allocate on
/// the write path themselves.
const ASSERTED: bool = !cfg!(feature = "stage-timing") && !ravel_invariant::EVALUATES;

/// A record whose body has every path.
fn record(ts: i64) -> LogRecord {
    let members: Vec<String> = (0..PATHS)
        .map(|p| format!(r#""k{p:02}":{}"#, ts % (p + 2)))
        .collect();
    log_record(0, ts, &format!("{{{}}}", members.join(",")))
}

/// Compacts four inputs of [`ROWS`] records, one listing `paths` paths, and
/// returns the heap maximum above what was live before, and the rows per part.
async fn peak(paths: i64) -> (u64, Vec<u64>) {
    let store = Arc::new(MemoryStore::new());
    for input in 0..INPUTS {
        let records: Vec<_> = (0..ROWS).map(|n| record(n * INPUTS + input)).collect();
        let listed: Vec<BodyPathColumn> = (0..paths * i64::from(input == 0))
            .map(|p| BodyPathColumn {
                path: vec![format!("k{p:02}")],
                ty: BodyPathType::I64,
                postings: false,
                key_index: false,
            })
            .collect();
        seed_rlog_input_from(
            store.as_ref(),
            Uuid::from_u128(input as u128 + 1),
            10,
            input as u64 + 1,
            HOUR,
            &records,
            6,
            |w| {
                w.with_write_version(WriteVersion::new(6).expect("in the window"))
                    .with_body_paths(listed)
            },
        )
        .await;
    }
    activate_rlog(store.as_ref(), 6).await;
    let config = CompactorConfig {
        rlog_l1_part_memory_target_bytes: Some(TARGET),
        rlog_max_l1_part_bytes: Some(TARGET),
        rlog_scatter_route: false,
        ..compat_config(store.clone()).await
    };
    let clock = FixedClock::new(sealed_now_ns());
    let profiler = dhat::Profiler::builder().testing().build();
    let outcome = compact_bucket(store.as_ref(), &clock, &config, &logs_bucket())
        .await
        .expect("compact");
    let peak = dhat::HeapStats::get().max_bytes as u64;
    drop(profiler);
    assert!(
        matches!(outcome, CompactionOutcome::Compacted { .. }),
        "{outcome:?}"
    );
    let rec = fetch_compaction_record(store.as_ref(), &logs_bucket()).await;
    for part in &rec.parts {
        let key = ravel_commit::keys::reconstruct_l1_part_key(&rec, part).expect("key");
        let object = get_full(store.as_ref(), &key).await;
        let listed = footer::open(&object).expect("open").body_paths.len();
        assert_eq!(listed as i64, paths);
    }
    (peak, rec.parts.iter().map(|p| p.sample_count).collect())
}

#[tokio::test]
async fn filling_64_i64_paths_stays_inside_the_part_memory_target() {
    let (plain, plain_rows) = peak(0).await;
    let (listed, listed_rows) = peak(PATHS).await;
    println!("plain {plain} {plain_rows:?} listed {listed} {listed_rows:?}");
    // The paths' cells are paid for in rows per part, not in heap.
    assert_eq!(plain_rows, [ROWS as u64 * INPUTS as u64]);
    assert_eq!(listed_rows.iter().sum::<u64>(), plain_rows[0]);
    assert!(listed_rows.len() >= 5, "{listed_rows:?}");
    if ASSERTED {
        assert!(
            listed <= plain + TARGET / 4,
            "{listed} bytes with {PATHS} paths against {plain} without"
        );
    }
}
