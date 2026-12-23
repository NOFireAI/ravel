//! The load of a compaction unit's input catalogs (issue #5420), driven
//! through `compact_bucket` over a store that answers the inputs' GETs out of
//! input order on tokio's paused clock.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use std::collections::BTreeMap;
use std::time::Duration;

use bytes::Bytes;
use common::*;
use ravel_maintain::{
    Bucket, CompactionOutcome, CompactorConfig, FixedClock, MergeMemoryTracker, PublishOutcome,
    compact_bucket,
};
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, list_all};
use ravel_types::Signal;
use uuid::Uuid;

const SIGNALS: [Signal; 3] = [Signal::Logs, Signal::Metrics, Signal::Spans];

/// The writer of input `index` in canonical order.
fn writer(index: u64) -> Uuid {
    Uuid::from_u128(1 + u128::from(index))
}

/// What only the data object key of input `index` holds.
fn data_key_part(index: u64) -> String {
    format!("/l0/{SHARD:04}/{}.", writer(index))
}

/// The input a data object key belongs to.
fn input_of(key: &str) -> Option<u64> {
    (0..16).find(|i| key.contains(&data_key_part(*i)))
}

/// Seed `inputs` inputs that all carry the same series, stream or trace at the
/// same timestamps with different contents, so what the merge writes depends on
/// which input it takes for which.
async fn seed_ties(store: &dyn ObjectStoreBackend, signal: Signal, inputs: u64) -> Bucket {
    for i in 0..inputs {
        let (writer, seq) = (writer(i), i + 1);
        match signal {
            Signal::Logs => {
                let body = format!("input {i}");
                let records = [log_record(0, 10, &body), log_record(1, 10, &body)];
                seed_rlog_input(store, writer, 10, seq, &records).await;
            }
            Signal::Metrics => {
                let series = vec![
                    raw_series("m", &[("k", "a")], &[(10, i as f64), (20 + i as i64, 1.0)]),
                    raw_series("m", &[("k", "b")], &[(10, i as f64)]),
                ];
                seed_input(store, &InputSpec::new(writer, 10, seq, series)).await;
            }
            _ => {
                let records = [span_record(0, i as u8, 10, 20 + i as i64)];
                seed_rspan_input(store, writer, 10, seq, &records).await;
            }
        }
    }
    match signal {
        Signal::Logs => logs_bucket(),
        Signal::Metrics => bucket(),
        _ => spans_bucket(),
    }
}

async fn compact(store: &dyn ObjectStoreBackend, bucket: &Bucket, config: &CompactorConfig) {
    let outcome = compact_bucket(store, &FixedClock::new(sealed_now_ns()), config, bucket)
        .await
        .expect("compact");
    assert!(
        matches!(
            outcome,
            CompactionOutcome::Compacted {
                publish: PublishOutcome::Published,
                ..
            }
        ),
        "{outcome:?}"
    );
}

/// Every object in the store but the inputs' data, by key.
async fn written(store: &dyn ObjectStoreBackend) -> BTreeMap<String, Bytes> {
    let mut out = BTreeMap::new();
    for meta in list_all(store, "").await.expect("list") {
        if !meta.key.contains("/l0/") {
            let bytes = get_full(store, &meta.key).await;
            out.insert(meta.key, bytes);
        }
    }
    out
}

/// While the first input's GET is pending, the GETs of the other inputs keep
/// `input_read_concurrency` in flight: every other input is read before the
/// first one is, and each read issued after the first wave fills the last free
/// slot.
///
/// Fails against `buffered`, which issues only the first wave of four while
/// the first input's GET is pending.
#[tokio::test(start_paused = true)]
async fn a_slow_first_input_keeps_the_other_reads_at_the_cap() {
    const INPUTS: u64 = 12;
    for signal in SIGNALS {
        // Each other input takes its own number of milliseconds, so no two
        // reads finish together.
        let schedule = |key: &str| {
            Duration::from_millis(match input_of(key) {
                Some(0) => 60_000,
                Some(i) => 10 + i,
                None => 0,
            })
        };
        let store = ScheduledStore::new(MemoryStore::new(), Box::new(schedule));
        let bucket = seed_ties(&store.inner, signal, INPUTS).await;
        let config = CompactorConfig {
            input_read_concurrency: 4,
            ..CompactorConfig::default()
        };
        compact(&store, &bucket, &config).await;

        let gets = store.data_gets();
        let head = gets
            .iter()
            .find(|g| input_of(&g.key) == Some(0))
            .expect("the first input is read");
        // Each load's first GET, in the order the loads began. A metrics load
        // issues more than one.
        let mut behind: Vec<_> = gets.iter().filter(|g| g.done < head.done).collect();
        behind.sort_by_key(|g| g.issued);
        let mut begun = std::collections::BTreeSet::new();
        behind.retain(|g| begun.insert(input_of(&g.key)));
        assert_eq!(begun, (1..INPUTS).map(Some).collect(), "{signal:?}");
        let later: Vec<usize> = behind
            .iter()
            .filter(|g| g.issued > head.issued)
            .map(|g| g.in_flight)
            .collect();
        assert_eq!(later, vec![4; 8], "{signal:?}");
    }
}

/// A unit whose catalog reads finish in reverse and in a scrambled order writes
/// the objects, record included, that a unit reading one catalog at a time
/// writes, and for metrics holds the same label heap.
///
/// Fails against a fan-out that returns the catalogs in completion order.
#[tokio::test(start_paused = true)]
async fn the_unit_writes_the_same_objects_in_any_completion_order() {
    const INPUTS: u64 = 9;
    for signal in SIGNALS {
        let mut runs = Vec::new();
        for (concurrency, order) in [(1usize, 0u64), (4, 8), (9, 8), (4, 4), (9, 4)] {
            // Input i waits (i * order) mod 9 steps: 8 reverses the inputs, 4
            // scrambles them and 0 answers them all alike.
            let schedule = move |key: &str| {
                Duration::from_millis(input_of(key).map_or(0, |i| 5 + (i * order) % INPUTS))
            };
            let store = ScheduledStore::new(MemoryStore::new(), Box::new(schedule));
            let bucket = seed_ties(&store.inner, signal, INPUTS).await;
            let tracker = MergeMemoryTracker::new();
            let config = CompactorConfig {
                input_read_concurrency: concurrency,
                merge_memory_tracker: Some(tracker.clone()),
                ..CompactorConfig::default()
            };
            compact(&store, &bucket, &config).await;
            let mut finished: Vec<_> = store.data_gets().iter().map(|g| input_of(&g.key)).collect();
            finished.dedup();
            assert_eq!(
                finished[..2] == [Some(0), Some(1)],
                order == 0,
                "{signal:?}: {finished:?}"
            );
            let labels = tracker.phase_peaks().catalog_label_heap_bytes;
            assert_eq!(labels > 0, signal == Signal::Metrics, "{signal:?}");
            runs.push((written(&store.inner).await, labels));
        }
        for run in &runs[1..] {
            assert!(run == &runs[0], "{signal:?}: a run wrote other objects");
        }
    }
}

/// One input's catalog read that fails fails the unit with that error, and the
/// unit writes nothing.
#[tokio::test(start_paused = true)]
async fn a_failed_catalog_read_fails_the_unit() {
    for signal in SIGNALS {
        let store = FaultStore::new(
            MemoryStore::new(),
            FaultPlan::empty().with_rule(
                Rule::new(Op::Get, ScriptedFault::Permanent("injected".to_string()))
                    .with_key_contains(data_key_part(5))
                    .with_occurrence(Occurrence::Always),
            ),
        );
        let bucket = seed_ties(store.inner(), signal, 9).await;
        let before = written(store.inner()).await;
        let err = compact_bucket(
            &store,
            &FixedClock::new(sealed_now_ns()),
            &CompactorConfig::default(),
            &bucket,
        )
        .await
        .expect_err("the sixth input's GET fails");
        assert!(err.to_string().contains("injected"), "{signal:?}: {err}");
        assert_eq!(store.fault_count(Op::Get, FaultKind::Permanent), 1);
        assert!(written(store.inner()).await == before, "{signal:?}");
    }
}
