//! `accepted_points_per_sec` of the ingest bench and the end-to-end bench is
//! accepted points over the time from the start of dispatch to the last
//! acknowledgement, whatever the visibility checks after an acknowledgement
//! cost, and a token those checks cannot resolve fails the run.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use ravel_bench::e2e::{self, E2eConfig};
use ravel_bench::ingest::{self, FlushDelayPolicy, IngestBenchConfig};
use ravel_bench::visibility_check::{Granularity, MissingVisibility};
use ravel_ingest::IngestConfig;
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{InstrumentedStore, ObjectStoreBackend, StoreOp, StoreTask, list_all};
use serde_json::Value;

/// 200 series at 4 samples each.
const POINTS: u64 = 800;
const SHARDS: u32 = 2;

/// How long each LIST is held.
const LIST_DELAY: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, Copy)]
enum Bench {
    Ingest,
    EndToEnd,
}

impl Bench {
    /// One run of `POINTS` points in one second, as the JSON the binary prints.
    async fn run(
        self,
        store: Arc<dyn ObjectStoreBackend>,
        shards: u32,
        batch_size: u64,
    ) -> Result<Value, MissingVisibility> {
        let max_flush_lifetime = IngestConfig::default().max_flush_lifetime;
        let batch_size = batch_size as usize;
        let json = match self {
            Bench::Ingest => serde_json::to_value(
                ingest::run(&IngestBenchConfig {
                    store,
                    store_label: "memory".to_string(),
                    shards,
                    target_series: 200,
                    points_per_sec: POINTS,
                    duration_secs: 1,
                    batch_size,
                    ack_timeout_secs: 30,
                    max_inflight_flushes: 1,
                    flush_delay_policy: FlushDelayPolicy::Fixed,
                    max_flush_lifetime,
                })
                .await?,
            ),
            Bench::EndToEnd => serde_json::to_value(
                e2e::run(&E2eConfig {
                    store,
                    store_label: "memory".to_string(),
                    shards,
                    target_series: 200,
                    points_per_sec: POINTS,
                    duration_secs: 1,
                    batch_size,
                    ack_timeout_secs: 30,
                    query: "bench_gauge".to_string(),
                    query_count: 0,
                    max_flush_lifetime,
                })
                .await?,
            ),
        };
        Ok(json.expect("report serializes"))
    }
}

/// The rate and the time to the last acknowledgement, once their product is
/// the accepted points.
fn rate_and_time(report: &Value) -> (f64, f64) {
    assert_eq!(report["accepted_points"], POINTS);
    let time = report["time_to_last_ack_secs"].as_f64().unwrap();
    let rate = report["accepted_points_per_sec"].as_f64().unwrap();
    assert!(
        (rate * time - POINTS as f64).abs() < 1e-6,
        "{rate} x {time}"
    );
    (rate, time)
}

/// The longest write of the run, submit to acknowledgement, in seconds.
fn longest_ack_secs(report: &Value) -> f64 {
    report["ack_latency_ms"]["max"].as_f64().unwrap() / 1e3
}

/// Four batches are dispatched 250 ms apart. Every write starts after dispatch
/// does and is acknowledged no later than the last one, so the divisor is no
/// shorter than the longest write. A clock started after the dispatch loop
/// misses the 750 ms the first batch had already waited.
async fn rate_covers_dispatch(bench: Bench) {
    let report = bench
        .run(Arc::new(MemoryStore::new()), SHARDS, POINTS / 4)
        .await
        .expect("every token visible");
    let (_, time) = rate_and_time(&report);
    let longest = longest_ack_secs(&report);
    assert!(time >= longest, "{bench:?}: {time} against {longest}");
    assert!(report["after_last_ack_secs"].as_f64().unwrap() > 0.0);
}

/// Every LIST of a run with one batch is held for `LIST_DELAY`. The router
/// lists nothing, so only harness calls are held, and the one receipt's check
/// holds at least one LIST after the only acknowledgement. A divisor that
/// covered the check would exceed the one write by at least `LIST_DELAY`.
async fn rate_ignores_slow_checks(bench: Bench) {
    let store = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
    let gate = store.hold(Op::List, None, Occurrence::Always);
    let released = Arc::new(AtomicU64::new(0));
    let releaser = tokio::spawn({
        let released = Arc::clone(&released);
        async move {
            loop {
                gate.wait_until_held(1).await;
                let held = gate.held();
                tokio::time::sleep(LIST_DELAY).await;
                for id in held {
                    released.fetch_add(1, Ordering::SeqCst);
                    assert!(gate.release(id));
                }
            }
        }
    });
    let counted = Arc::new(InstrumentedStore::new(store));
    let metrics = counted.metrics();
    let report = bench
        .run(counted, 1, POINTS)
        .await
        .expect("every token visible");
    releaser.abort();

    let lists = |task| metrics.task_snapshot(task).op(StoreOp::List).calls;
    assert!(lists(StoreTask::Harness) > 0);
    assert_eq!(
        released.load(Ordering::SeqCst),
        lists(StoreTask::Harness),
        "every harness LIST was held"
    );
    assert_eq!(lists(StoreTask::Ingest), 0);

    let delay = LIST_DELAY.as_secs_f64();
    let after = report["after_last_ack_secs"].as_f64().unwrap();
    assert!(after >= delay, "{bench:?}: the check took {after}");
    let (rate, time) = rate_and_time(&report);
    let slowed = longest_ack_secs(&report) + delay;
    assert!(time < slowed, "{bench:?}: {time} covers the check");
    assert!(rate > POINTS as f64 / slowed, "{bench:?}: {rate}");
}

/// The misses of a failed run over one receipt of two tokens: both tokens,
/// each for `reason`.
fn assert_both_tokens_missed(bench: Bench, missing: &MissingVisibility, reason: &str) {
    assert_eq!(missing.count(Granularity::PerToken), 2, "{missing}");
    assert_eq!(missing.misses.len(), 2);
    for miss in &missing.misses {
        assert!(miss.reason.contains(reason), "{bench:?}: {}", miss.reason);
    }
}

/// Every resolve lists `del/`, and every one of those LISTs fails.
async fn failed_resolve_fails_the_run(bench: Bench) {
    let rule = Rule::new(Op::List, ScriptedFault::Permanent("refused".to_string()))
        .with_key_contains("/del/");
    let store = Arc::new(FaultStore::new(
        MemoryStore::new(),
        FaultPlan::empty().with_rule(rule),
    ));
    let missing = bench
        .run(store.clone(), SHARDS, POINTS)
        .await
        .expect_err("no resolve succeeds");
    // One per token, and one per round of the poll that got to run.
    assert!(store.fault_count(Op::List, FaultKind::Permanent) >= 2);
    assert_both_tokens_missed(bench, &missing, "refused");
}

/// The store loses the commit records after the acknowledgement: each harness
/// LIST is held while they are deleted, so no catalog ever sees one.
async fn missing_visibility_fails_the_run(bench: Bench) {
    let store = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
    let gate = store.hold(Op::List, None, Occurrence::Always);
    let deleted = Arc::new(AtomicU64::new(0));
    let releaser = tokio::spawn({
        let (store, deleted) = (store.clone(), deleted.clone());
        async move {
            loop {
                gate.wait_until_held(1).await;
                let held = gate.held();
                for object in list_all(store.inner(), "").await.expect("list objects") {
                    if object.key.contains("/m/c/") {
                        store.inner().delete(&object.key).await.expect("delete");
                        deleted.fetch_add(1, Ordering::SeqCst);
                    }
                }
                for id in held {
                    assert!(gate.release(id));
                }
            }
        }
    });
    let missing = bench
        .run(store, SHARDS, POINTS)
        .await
        .expect_err("no token has a commit record");
    releaser.abort();
    assert_eq!(deleted.load(Ordering::SeqCst), u64::from(SHARDS));
    assert_both_tokens_missed(bench, &missing, "min_token unsatisfiable");
}

macro_rules! for_each_bench {
    ($($check:ident),+ $(,)?) => {
        mod ingest_bench {
            $(#[tokio::test(flavor = "multi_thread")]
            async fn $check() {
                super::$check(super::Bench::Ingest).await;
            })+
        }
        mod e2e_bench {
            $(#[tokio::test(flavor = "multi_thread")]
            async fn $check() {
                super::$check(super::Bench::EndToEnd).await;
            })+
        }
    };
}

for_each_bench!(
    rate_covers_dispatch,
    rate_ignores_slow_checks,
    failed_resolve_fails_the_run,
    missing_visibility_fails_the_run,
);
