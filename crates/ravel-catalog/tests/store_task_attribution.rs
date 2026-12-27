//! ADR-5559 decision 1: one catalog serves a process's queries and its folds,
//! and the calls of each count under their own store task.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::Arc;

use bytes::Bytes;
use ravel_catalog::{
    Catalog, CatalogConfig, DEFAULT_CLOCK_SKEW_ALLOWANCE_NS, DEFAULT_FOLD_SAFETY_MARGIN_NS,
    DEFAULT_MAX_FLUSH_LIFETIME_NS,
};
use ravel_commit::keys;
use ravel_commit::publish::{self, RetryPolicy};
use ravel_commit::record::{self, NewCommitRecord};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    ForTask, InstrumentedStore, ObjectStoreBackend, StoreMetrics, StoreOp, StoreTask,
};
use ravel_types::{Signal, TenantHash, TimeRange};
use uuid::Uuid;

const NS_PER_HOUR: i64 = 3_600_000_000_000;
const HOUR: u32 = 1000;
const TENANT: TenantHash = TenantHash([0x55; 16]);

async fn publish_one(store: &dyn ObjectStoreBackend) {
    let event_ts_ns = i64::from(HOUR) * NS_PER_HOUR;
    let payload = Bytes::from_static(b"segment");
    let record = record::build(NewCommitRecord {
        tenant_hash: TENANT,
        signal: Signal::Metrics,
        shard: 0,
        writer_id: Uuid::from_u128(1),
        writer_epoch: 1,
        writer_seq: 1,
        object_size: payload.len() as u64,
        content_hash: *blake3::hash(&payload).as_bytes(),
        sample_count: 1,
        series_count: 1,
        min_event_ts_ns: event_ts_ns,
        max_event_ts_ns: event_ts_ns,
        min_ingest_ts_ns: event_ts_ns,
        max_ingest_ts_ns: event_ts_ns,
        segment_format_version: 1,
        created_unix_ns: event_ts_ns,
        ingest_hour_bucket: HOUR,
    })
    .expect("valid record");
    let data_key = keys::reconstruct_data_key(&record).expect("data key");
    publish::put_data_object(store, &data_key, payload)
        .await
        .expect("put data object");
    publish::publish(store, &record, &RetryPolicy::default())
        .await
        .expect("publish");
}

/// The tasks with a call, each with its number of calls of any operation.
fn tasks(metrics: &StoreMetrics) -> Vec<(StoreTask, u64)> {
    StoreTask::ALL
        .into_iter()
        .map(|task| {
            let row = metrics.task_snapshot(task);
            let calls = StoreOp::ALL.iter().map(|op| row.op(*op).calls).sum();
            (task, calls)
        })
        .filter(|(_, calls)| *calls > 0)
        .collect()
}

/// A fold counts under the task of the handle `with_fold_store` installs, and
/// a resolve on the same catalog under `resolve`, for LISTs and GETs alike.
/// Without a fold handle both would use the catalog's own, and with no phase
/// around the resolve its calls would count under `unattributed`.
#[tokio::test]
async fn a_fold_and_a_resolve_of_one_catalog_count_under_their_own_tasks() {
    let store = Arc::new(InstrumentedStore::new(MemoryStore::new()));
    publish_one(store.inner()).await;
    let metrics = store.metrics();
    let catalog = Catalog::new(store.for_query(), CatalogConfig::default())
        .expect("catalog")
        .with_fold_store(store.for_task(StoreTask::Fold));

    let margin_ns = DEFAULT_MAX_FLUSH_LIFETIME_NS
        + DEFAULT_CLOCK_SKEW_ALLOWANCE_NS
        + DEFAULT_FOLD_SAFETY_MARGIN_NS;
    let now_ns = i64::from(HOUR + 1) * NS_PER_HOUR + margin_ns;
    let folded = catalog
        .fold(
            &TENANT,
            Signal::Metrics,
            Uuid::from_u128(2),
            now_ns,
            &[],
            None,
        )
        .await
        .expect("fold");
    assert_eq!(folded.watermark_hour, Some(HOUR));
    let after_fold = tasks(&metrics);
    let [(StoreTask::Fold, fold_calls)] = after_fold[..] else {
        panic!("a fold's calls are all under fold: {after_fold:?}");
    };

    let range = TimeRange {
        start_ns: i64::from(HOUR) * NS_PER_HOUR,
        end_ns: now_ns,
    };
    let snapshot = catalog
        .resolve(&TENANT, Signal::Metrics, range, &[], now_ns)
        .await
        .expect("resolve");
    assert_eq!(snapshot.segments.len(), 1);
    let after_resolve = tasks(&metrics);
    let [(StoreTask::Fold, same), (StoreTask::Resolve, _)] = after_resolve[..] else {
        panic!("a resolve's calls are all under resolve: {after_resolve:?}");
    };
    assert_eq!(same, fold_calls, "the resolve moves no fold count");
    let resolve = metrics.task_snapshot(StoreTask::Resolve);
    assert!(resolve.op(StoreOp::List).calls > 0, "{resolve:?}");
    assert!(resolve.op(StoreOp::Get).calls > 0, "{resolve:?}");
}
