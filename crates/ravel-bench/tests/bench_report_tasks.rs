//! The per-task request split of the three ingest benches (ADR-5559 decision
//! 5). `bench_report` is driven as the weekly bench-s3 job drives it, through
//! the binary and the JSON file it writes, on a `MemoryStore`.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use ravel_bench::e2e::{self, E2eConfig};
use ravel_bench::ingest::{self, FlushDelayPolicy, IngestBenchConfig};
use ravel_ingest::IngestConfig;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{InstrumentedStore, StoreMetrics, StoreOp, StoreTask};
use serde_json::{Value, json};

const SHARDS: u64 = 4;
/// One resolve lists each shard's commit prefix and the tenant's `del/`
/// prefix, one page each at this size.
const PREFIXES_PER_RESOLVE: u64 = SHARDS + 1;

/// 200 series at 4 samples each, 200 points a batch.
const POINTS: u64 = 800;
const BATCH: u64 = 200;
const BATCHES: u64 = POINTS / BATCH;
/// 200 series reach every shard in every batch.
const TOKENS_PER_RECEIPT: u64 = SHARDS;
/// One cold query and three warm ones.
const QUERIES: u64 = 4;

/// The four batches are dispatched 250 ms apart and the flush delay is 1.5 s,
/// so each shard flushes once.
const FLUSHES: u64 = SHARDS;

fn calls(report: &Value, task: &str, op: &str) -> u64 {
    report["requests_by_task"][task][op]["calls"]
        .as_u64()
        .unwrap_or_else(|| panic!("no calls for {task} {op}"))
}

#[test]
fn bench_report_writes_the_exact_split_per_task_and_op() {
    let dir = tempfile::tempdir().expect("tempdir");
    let out = dir.path().join("report.json");
    let run = Command::new(env!("CARGO_BIN_EXE_bench_report"))
        .args(["--store", "memory", "--duration-secs", "1"])
        .args(["--shards", &SHARDS.to_string()])
        .args(["--target-series", "200"])
        .args(["--points-per-sec", &POINTS.to_string()])
        .args(["--batch-size", &BATCH.to_string()])
        .args(["--warm-query-count", &(QUERIES - 1).to_string()])
        .args(["--max-flush-delay-ms", "1500"])
        .arg("--out")
        .arg(&out)
        .output()
        .expect("run bench_report");
    assert!(run.status.success(), "{run:?}");
    let text = std::fs::read_to_string(&out).expect("report written");
    let report: Value = serde_json::from_str(&text).expect("report is JSON");

    assert_eq!(report["ingest"]["accepted_points"], json!(POINTS));
    assert!(report["query"]["matched_series"].as_u64().unwrap() > 0);

    // Per token: batches x tokens per receipt x prefixes per resolve,
    // 4 x 4 x 5 = 80. Per receipt: batches x prefixes per resolve, 4 x 5 = 20.
    let checks = &report["verification"];
    assert_eq!(checks["receipts"], json!(BATCHES));
    assert_eq!(checks["tokens"], json!(BATCHES * TOKENS_PER_RECEIPT));
    let per_token = &checks["per_token"];
    assert_eq!(per_token["resolves"], json!(BATCHES * TOKENS_PER_RECEIPT));
    assert_eq!(
        per_token["list_calls"],
        json!(BATCHES * TOKENS_PER_RECEIPT * PREFIXES_PER_RESOLVE)
    );
    assert_eq!(per_token["list_calls"], json!(80));
    let per_receipt = &checks["per_receipt"];
    assert_eq!(per_receipt["resolves"], json!(BATCHES));
    assert_eq!(
        per_receipt["list_calls"],
        json!(BATCHES * PREFIXES_PER_RESOLVE)
    );
    assert_eq!(per_receipt["list_calls"], json!(20));

    // The poll runs once a second until every segment is listed, so its round
    // count depends on the clock and its LISTs are exact per round.
    let polls = checks["listing_poll"]["resolves"].as_u64().unwrap();
    assert!(polls >= 1);
    let poll_lists = checks["listing_poll"]["list_calls"].as_u64().unwrap();
    assert_eq!(poll_lists, polls * PREFIXES_PER_RESOLVE);

    // Everything the three groups of checks sent is under `harness`, and
    // nothing else is.
    let gets = |group: &str| checks[group]["get_calls"].as_u64().unwrap();
    // Each group resolves through a catalog of its own. A token costs one GET
    // of its commit record, and a catalog reads the HEAD and the four commit
    // records once, unless batches checked at the same time each read them
    // before any has cached them: 16 + 5 to 16 + 4 x 5. The binary checks each
    // batch in a task of its own, so how many find the cache cold is up to the
    // scheduler and the figure cannot be exact. The poll names no token and its
    // rounds follow each other, so its figure is.
    let cold = FLUSHES + 1;
    let tokens = BATCHES * TOKENS_PER_RECEIPT;
    for group in ["per_token", "per_receipt"] {
        let band = tokens + cold..=tokens + BATCHES * cold;
        assert!(band.contains(&gets(group)), "{group}: {}", gets(group));
    }
    assert_eq!(gets("listing_poll"), cold);
    assert_eq!(calls(&report, "harness", "list"), 80 + 20 + poll_lists);
    assert_eq!(
        calls(&report, "harness", "get"),
        gets("per_token") + gets("per_receipt") + gets("listing_poll")
    );
    assert_eq!(calls(&report, "harness", "put"), 0);

    // One data object and one commit record per flush.
    assert_eq!(calls(&report, "ingest", "put"), 2 * FLUSHES);
    assert_eq!(calls(&report, "ingest", "list"), 0);
    // The provisioning record of the bench's one tenant.
    assert_eq!(calls(&report, "ingest", "get"), 1);
    // A build that evaluates the invariants looks for the data object of each
    // commit and for the commit record of each acked token: 4 + 4 x 4. Any
    // other build sends no HEAD. Which of the two this is depends on features of
    // `ravel-invariant`, which this crate does not depend on, so the test
    // accepts either figure and nothing between them.
    let evidence = FLUSHES + BATCHES * TOKENS_PER_RECEIPT;
    let ingest_heads = calls(&report, "ingest", "head");
    assert!([0, evidence].contains(&ingest_heads), "{ingest_heads}");
    // Four queries read a footer from each of the four segments.
    assert_eq!(calls(&report, "plan", "get"), QUERIES * FLUSHES);

    // The query catalog's own calls, which run in the resolve phase. Each query
    // lists the resolve prefixes; the first also reads the four commit records
    // and the catalog HEAD.
    assert_eq!(
        calls(&report, "resolve", "list"),
        QUERIES * PREFIXES_PER_RESOLVE
    );
    assert_eq!(calls(&report, "resolve", "list"), 20);
    assert_eq!(calls(&report, "resolve", "get"), FLUSHES + 1);
    assert_eq!(calls(&report, "unattributed", "list"), 0);
    assert_eq!(calls(&report, "unattributed", "get"), 0);
    assert_eq!(text.matches("\"unattributed\":").count(), 1);

    // Every task and op is in the file, the ones named above hold every call,
    // and the split adds up to the undivided figures.
    let named = [
        ("harness", "list"),
        ("harness", "get"),
        ("ingest", "put"),
        ("ingest", "get"),
        ("ingest", "head"),
        ("plan", "get"),
        ("resolve", "list"),
        ("resolve", "get"),
    ];
    let mut by_op = std::collections::HashMap::new();
    for task in StoreTask::ALL {
        for op in StoreOp::ALL {
            let count = calls(&report, task.name(), op.name());
            if !named.contains(&(task.name(), op.name())) {
                assert_eq!(count, 0, "{} {}", task.name(), op.name());
            }
            *by_op.entry(op.name()).or_insert(0) += count;
        }
    }
    let total = &report["s3_requests"];
    assert_eq!(total["put"], json!(by_op["put"]));
    assert_eq!(total["get"], json!(by_op["get"]));
    assert_eq!(
        total["list"],
        json!(by_op["list"] + by_op["list_delimited"])
    );

    // The last flush cannot open before the last batch, 750 ms in.
    let to_last_ack = report["ingest"]["time_to_last_ack_secs"].as_f64().unwrap();
    assert!(to_last_ack >= 0.75, "{to_last_ack}");
    let rate = report["ingest"]["accepted_points_per_sec"]
        .as_f64()
        .unwrap();
    assert!((rate * to_last_ack - POINTS as f64).abs() < 1e-6);
    assert!(checks["after_last_ack_secs"].as_f64().unwrap() > 0.0);
}

fn counted_store() -> (Arc<InstrumentedStore<MemoryStore>>, Arc<StoreMetrics>) {
    let store = Arc::new(InstrumentedStore::new(MemoryStore::new()));
    let metrics = store.metrics();
    (store, metrics)
}

fn task_calls(metrics: &StoreMetrics, task: StoreTask) -> [u64; 6] {
    let snapshot = metrics.task_snapshot(task);
    StoreOp::ALL.map(|op| snapshot.op(op).calls)
}

/// LISTs left under `harness` once `tokens` per-token resolves and the one
/// listing of the written objects are taken out: whole rounds of the poll.
fn assert_harness_lists(metrics: &StoreMetrics, tokens: u64) {
    let lists = metrics
        .task_snapshot(StoreTask::Harness)
        .op(StoreOp::List)
        .calls;
    let poll = lists
        .checked_sub(tokens * PREFIXES_PER_RESOLVE + 1)
        .expect("checks and the final listing are under harness");
    assert!(poll >= PREFIXES_PER_RESOLVE, "{poll}");
    assert_eq!(poll % PREFIXES_PER_RESOLVE, 0, "{poll}");
}

#[tokio::test(flavor = "multi_thread")]
async fn ingest_bench_leaves_nothing_unattributed() {
    let (store, metrics) = counted_store();
    let report = ingest::run(&IngestBenchConfig {
        store,
        store_label: "memory".to_string(),
        shards: SHARDS as u32,
        target_series: 200,
        points_per_sec: POINTS,
        duration_secs: 1,
        batch_size: BATCH as usize,
        ack_timeout_secs: 5,
        max_inflight_flushes: 1,
        flush_delay_policy: FlushDelayPolicy::Fixed,
        max_flush_lifetime: IngestConfig::default().max_flush_lifetime,
    })
    .await
    .expect("every token visible");
    assert_eq!(report.accepted_points, POINTS);
    assert_eq!(task_calls(&metrics, StoreTask::Unattributed), [0; 6]);
    assert_eq!(
        metrics
            .task_snapshot(StoreTask::Ingest)
            .op(StoreOp::Put)
            .calls,
        report.estimated_put_count
    );
    assert_harness_lists(&metrics, BATCHES * TOKENS_PER_RECEIPT);
}

#[tokio::test(flavor = "multi_thread")]
async fn e2e_bench_counts_the_query_catalog_under_resolve() {
    let (store, metrics) = counted_store();
    let report = e2e::run(&E2eConfig {
        store,
        store_label: "memory".to_string(),
        shards: SHARDS as u32,
        target_series: 200,
        points_per_sec: POINTS,
        duration_secs: 1,
        batch_size: BATCH as usize,
        ack_timeout_secs: 5,
        query: "bench_gauge".to_string(),
        query_count: 3,
        max_flush_lifetime: Duration::from_secs(3_600),
    })
    .await
    .expect("every token visible");
    assert_eq!(report.accepted_points, POINTS);
    let puts = metrics
        .task_snapshot(StoreTask::Ingest)
        .op(StoreOp::Put)
        .calls;
    assert_eq!(puts, report.estimated_put_count);
    let segments = puts / 2;
    // The same calls as in `bench_report`, for three queries.
    let resolve = metrics.task_snapshot(StoreTask::Resolve);
    assert_eq!(resolve.op(StoreOp::List).calls, 3 * PREFIXES_PER_RESOLVE);
    assert_eq!(resolve.op(StoreOp::Get).calls, segments + 1);
    assert_eq!(resolve.op(StoreOp::Put).calls, 0);
    assert_eq!(task_calls(&metrics, StoreTask::Unattributed), [0; 6]);
    assert_harness_lists(&metrics, BATCHES * TOKENS_PER_RECEIPT);
}
