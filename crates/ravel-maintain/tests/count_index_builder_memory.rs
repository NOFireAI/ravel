//! The count-index builder stays inside its budget inside compaction
//! (docs/adrs/5255-persistent-count-index.md decision 7, "Memory").
//!
//! It measures peak live bytes through `stats_alloc`'s instrumented global
//! allocator with a sampler thread, which counts every thread, so this
//! binary holds this one test only.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use std::alloc::System;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;

use common::*;
use ravel_catalog::compat::{
    COMPAT_FORMAT_VERSION, CompatClock, CompatKeys, CompatView, FAMILY_COMPACTION_RECORD,
    FAMILY_DIDX, create_compat,
};
use ravel_logseg::LogRecord;
use ravel_maintain::{
    CompactionOutcome, CompactorConfig, CountIndexPublication, CountIndexReport, CountIndexResult,
    DEFAULT_COUNT_INDEX_BUILDER_BUDGET_BYTES, FixedClock, MaintainCompatPolicy, MergeMemoryTracker,
    RequestLedger, compact_bucket,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, PutOptions, list_all};
use ravel_proto::sys::v1 as sysproto;
use stats_alloc::{INSTRUMENTED_SYSTEM, StatsAlloc};
use uuid::Uuid;

#[global_allocator]
static GLOBAL: &StatsAlloc<System> = &INSTRUMENTED_SYSTEM;

const INPUTS: u32 = 12;
const PER_INPUT: u32 = 1_400;
const STREAMS: u32 = 64;
/// Tokens each row holds that no other row holds. 806,400 of them: at the
/// default budget one builder tracks about 417,000 terms of this corpus, so
/// every builder evicts.
const UNIQUE_PER_ROW: u32 = 48;
/// Every row also holds one of this many recurring tokens, each seen in
/// about `INPUTS * PER_INPUT / RECURRING` rows, so an evicted one comes back
/// and the filter refuses it. They sort before the unique tokens (`r` before
/// `z`), so at equal density they are evicted first.
const RECURRING: u32 = 4_201;

const WORDS: [&str; 8] = [
    "error", "disk", "full", "retry", "timeout", "login", "cache", "miss",
];

/// Distinct body terms of the corpus: the unique tokens, the recurring ones
/// and the words.
const DISTINCT_TERMS: u64 =
    (INPUTS * PER_INPUT * UNIQUE_PER_ROW) as u64 + RECURRING as u64 + WORDS.len() as u64;

/// splitmix64's finalizer, a bijection: distinct inputs give distinct
/// tokens, and the tokens compress about as poorly as hex does, so the
/// stored-target probe converges in a few encodes per part.
fn mix(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

fn body(n: u32) -> String {
    let mut b = String::with_capacity(17 * (UNIQUE_PER_ROW as usize + 2));
    b.push_str(WORDS[(n % 8) as usize]);
    b.push_str(&format!(" r{}", n % RECURRING));
    for k in 0..UNIQUE_PER_ROW {
        let id = u64::from(n) * u64::from(UNIQUE_PER_ROW) + u64::from(k);
        b.push_str(&format!(" z{:016x}", mix(id)));
    }
    b
}

fn inputs() -> Vec<Vec<LogRecord>> {
    (0..INPUTS)
        .map(|input| {
            (0..PER_INPUT)
                .map(|i| {
                    let n = input * PER_INPUT + i;
                    log_record(i % STREAMS, 1_000 + i64::from(n) * 10, &body(n))
                })
                .collect()
        })
        .collect()
}

async fn seeded(inputs: &[Vec<LogRecord>]) -> MemoryStore {
    let store = MemoryStore::new();
    for (input, records) in (0u32..).zip(inputs) {
        seed_rlog_input(
            &store,
            Uuid::from_u128(u128::from(input) + 1),
            1,
            u64::from(input) + 1,
            records,
        )
        .await;
    }
    store
}

/// A fresh store holding `template`'s objects.
async fn copy_of(template: &MemoryStore) -> MemoryStore {
    let store = MemoryStore::new();
    for meta in list_all(template, "").await.expect("list") {
        let got = template.get(&meta.key, GetRange::Full).await.expect("get");
        store
            .put(&meta.key, got.data, PutOptions::default())
            .await
            .expect("put");
    }
    store
}

/// Peak live bytes above the bytes live at the call while `f` runs.
fn measure_peak<R>(f: impl FnOnce() -> R) -> (R, usize) {
    let stop = Arc::new(AtomicBool::new(false));
    let peak = Arc::new(AtomicUsize::new(0));
    let base = INSTRUMENTED_SYSTEM.stats();
    let (s2, p2) = (stop.clone(), peak.clone());
    let handle = thread::spawn(move || {
        loop {
            // stats_alloc folds a realloc's growth into bytes_allocated, so
            // bytes_reallocated is not added.
            let cur = INSTRUMENTED_SYSTEM.stats();
            let live = (cur.bytes_allocated as i64 - base.bytes_allocated as i64)
                - (cur.bytes_deallocated as i64 - base.bytes_deallocated as i64);
            if live > 0 {
                p2.fetch_max(live as usize, Ordering::Relaxed);
            }
            if s2.load(Ordering::Relaxed) {
                break;
            }
            std::hint::spin_loop();
        }
    });
    let r = f();
    stop.store(true, Ordering::Relaxed);
    handle.join().unwrap();
    (r, peak.load(Ordering::Relaxed))
}

fn scratch(name: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "ravel-count-index-memory-{}-{name}",
        std::process::id()
    ));
    match std::fs::remove_dir_all(&dir) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => panic!("clear {}: {e}", dir.display()),
    }
    dir
}

/// A fixed compat clock, at the instant `sys/compat` is read.
struct AtT0;

const T0: i64 = 1_800_000_000_000_000_000;

impl CompatClock for AtT0 {
    fn now_unix_ns(&self) -> i64 {
        T0
    }
}

/// A policy over a `sys/compat` with `compaction-record` active at 3 and
/// `didx` at 1, so a finished index is published (ADR-5255 decision 6).
fn didx_active(rt: &tokio::runtime::Runtime) -> MaintainCompatPolicy {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let keys = CompatKeys::from_file_keys(&[[7; 32]]).expect("one key");
    let family = |name: &str, version: u32| sysproto::CompatFamily {
        family: name.to_string(),
        active_write_version: version,
        ..Default::default()
    };
    rt.block_on(create_compat(
        store.as_ref(),
        &keys,
        sysproto::CompatRecord {
            format_version: COMPAT_FORMAT_VERSION,
            baseline_release_major: 0,
            baseline_release_minor: 34,
            families: vec![family(FAMILY_COMPACTION_RECORD, 3), family(FAMILY_DIDX, 1)],
            max_publish_lifetime_ns: 3_600_000_000_000,
            ..Default::default()
        },
    ))
    .expect("create sys/compat");
    let clock = Arc::new(AtT0);
    let view = CompatView::new(store, keys, clock.clone());
    rt.block_on(view.refresh()).expect("refresh the view");
    MaintainCompatPolicy::new(view, clock)
}

struct Run {
    peak: usize,
    parts: u64,
    /// The record's format version and whether it carries field 12.
    record: (u32, bool),
    stored_flushes: u64,
    report: ravel_maintain::RunRequestReport,
}

fn compact(rt: &tokio::runtime::Runtime, template: &MemoryStore, config: &CompactorConfig) -> Run {
    let store = rt.block_on(copy_of(template));
    let tracker = MergeMemoryTracker::new();
    let ledger = RequestLedger::new();
    let config = CompactorConfig {
        merge_memory_tracker: Some(tracker.clone()),
        request_ledger: Some(ledger.clone()),
        ..config.clone()
    };
    let clock = FixedClock::new(sealed_now_ns());
    let (outcome, peak) = measure_peak(|| {
        rt.block_on(compact_bucket(&store, &clock, &config, &logs_bucket()))
            .expect("compact")
    });
    assert!(
        matches!(outcome, CompactionOutcome::Compacted { .. }),
        "{outcome:?}"
    );
    let record = rt.block_on(fetch_compaction_record(&store, &logs_bucket()));
    Run {
        peak,
        parts: record.parts.len() as u64,
        record: (record.format_version, record.count_index.is_some()),
        stored_flushes: tracker.stored_target_flushes(),
        report: ledger.report(),
    }
}

/// A two-level merge of the corpus whose parts close on the stored target:
/// the memory target is never reached first, so every part but each range's
/// last closes with the bytes of a probe. Level 2 splits the ceiling between
/// its workers, so more workers take a larger one; neither lets the merge run
/// in one level.
fn two_level(level2_workers: usize, name: &str) -> CompactorConfig {
    CompactorConfig {
        merge_resident_ceiling_bytes: Some(if level2_workers == 1 {
            10 << 20
        } else {
            16 << 20
        }),
        rlog_run_memory_target_bytes: 1 << 20,
        scratch_dir: Some(scratch(name)),
        geometry_floor_decoded_rows: 0,
        rlog_scatter_route: false,
        level1_workers: Some(1),
        level2_workers: Some(level2_workers),
        rlog_range_records: 3_000,
        rlog_run_token_blooms: false,
        rlog_run_block_target_records: 128,
        rlog_l1_part_memory_target_bytes: Some(512 << 10),
        rlog_max_l1_part_bytes: Some(128 << 10),
        ..CompactorConfig::default()
    }
}

fn within_budget(
    rt: &tokio::runtime::Runtime,
    template: &MemoryStore,
    workers: usize,
    policy: &MaintainCompatPolicy,
) {
    let budget = DEFAULT_COUNT_INDEX_BUILDER_BUDGET_BYTES;
    let off_config = CompactorConfig {
        compat_policy: Some(policy.clone()),
        ..two_level(workers, &format!("off-{workers}"))
    };
    assert!(!off_config.count_index_build);
    assert_eq!(off_config.count_index_builder_budget_bytes, budget);
    let off = compact(rt, template, &off_config);
    let report = CountIndexReport::new();
    let on_config = CompactorConfig {
        count_index_build: true,
        count_index_report: Some(report.clone()),
        compat_policy: Some(policy.clone()),
        ..two_level(workers, &format!("on-{workers}"))
    };
    let on = compact(rt, template, &on_config);
    let outputs = report.take_outputs();
    let [CountIndexResult::Built(out)] = outputs.as_slice() else {
        panic!("{outputs:?}");
    };
    let extra = on.peak as i64 - off.peak as i64;
    eprintln!(
        "workers={workers}: peak off {} B, on {} B, difference {extra} B, budget {budget} B; \
         distinct terms {DISTINCT_TERMS}; parts {} ({} closed by the probe), ranges {}, \
         level1 groups {}, level2 workers {}; stats {:?}; terms {}",
        off.peak,
        on.peak,
        on.parts,
        on.stored_flushes,
        on.report.level2_ranges,
        on.report.level1_groups,
        on.report.level2_workers,
        out.stats,
        out.terms.len()
    );
    assert!(
        extra <= budget as i64,
        "the index added {extra} B to the peak, over its {budget} B budget"
    );
    assert!(on.report.level1_groups > 1, "{:?}", on.report);
    assert_eq!(on.report.level2_workers, workers as u64, "{:?}", on.report);
    for run in [&off, &on] {
        assert_eq!(run.parts, on.parts);
        assert!(
            run.stored_flushes > 0 && run.parts - run.stored_flushes <= run.report.level2_ranges,
            "every part but each range's last closed by the probe: {} of {} over {} ranges",
            run.stored_flushes,
            run.parts,
            run.report.level2_ranges
        );
    }
    assert!(out.abandoned.is_none(), "{:?}", out.abandoned);
    // Decision 7: the run that stayed in its budget published the index,
    // encode included, and its record names it.
    assert_eq!(on.record, (3, true));
    assert_eq!(off.record, (1, false));
    let publications = report.take_publications();
    assert!(
        matches!(
            publications.as_slice(),
            [CountIndexPublication::Published { reput: false, .. }]
        ),
        "{publications:?}"
    );
    assert_eq!(report.count_index_abandoned(), 0);
    assert!(out.stats.evictions > 0, "{:?}", out.stats);
    assert!(out.stats.filter_refusals > 0, "{:?}", out.stats);
    // The workers' shares split the budget, each rounded down.
    assert!(
        out.stats.share_bytes <= budget && out.stats.share_bytes > budget - workers as u64,
        "{:?}",
        out.stats
    );
}

/// Decision 7, "Memory": a two-level compaction whose parts close through
/// the stored-target probe, over a corpus with more distinct body terms than
/// the default budget holds, peaks at most the budget above the same
/// compaction with the index off, and still finishes an index that evicted
/// and refused terms rather than abandoning it, then encodes and publishes
/// it: the record carries field 12. Once with one level-2 worker and once
/// with three, whose builders split the budget.
#[test]
fn count_index_builder_memory_within_budget() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("runtime");
    let template = rt.block_on(seeded(&inputs()));
    let policy = didx_active(&rt);
    within_budget(&rt, &template, 1, &policy);
    within_budget(&rt, &template, 3, &policy);
}
