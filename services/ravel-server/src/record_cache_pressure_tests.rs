//! ADR-3513, record-cache charge amendment, decision C3: the record caches
//! charge the process memory budget the pressure evictor is registered on,
//! and the evictor never asks them for bytes. Kept out of
//! `pressure_evictor.rs`, which the amendment leaves unchanged.

#![allow(clippy::expect_used)]

use std::sync::Arc;
use std::sync::mpsc;
use std::time::Duration;

use bytes::Bytes;
use ravel_catalog::{Catalog, CatalogConfig};
use ravel_commit::keys;
use ravel_commit::publish::{self, RetryPolicy};
use ravel_commit::record::{self, NewCommitRecord};
use ravel_memory::MemoryBudget;
use ravel_object_store::memory::MemoryStore;
use ravel_types::{Signal, TenantHash, TimeRange};
use uuid::Uuid;

use crate::pressure_evictor::PressureEvictor;

const LIMIT: u64 = 4 << 30;
const NS_PER_HOUR: i64 = 3_600 * 1_000_000_000;
const HOUR: u32 = 500_000;
const RECORDS_PER_TENANT: u64 = 20;
const TENANTS: u8 = 8;

/// Publishes `RECORDS_PER_TENANT` unfolded metric commit records for
/// `tenant` in [`HOUR`].
async fn publish_records(store: &MemoryStore, tenant: TenantHash) {
    let created = i64::from(HOUR) * NS_PER_HOUR + 60_000_000_000;
    for seq in 1..=RECORDS_PER_TENANT {
        let writer_id = Uuid::new_v4();
        let payload = format!("segment-{seq}-{writer_id}").into_bytes();
        let rec = record::build(NewCommitRecord {
            tenant_hash: tenant,
            signal: Signal::Metrics,
            shard: 0,
            writer_id,
            writer_epoch: 1,
            writer_seq: seq,
            object_size: payload.len() as u64,
            content_hash: *blake3::hash(&payload).as_bytes(),
            sample_count: 1,
            series_count: 1,
            min_event_ts_ns: created - 1_000,
            max_event_ts_ns: created,
            min_ingest_ts_ns: created - 1_000,
            max_ingest_ts_ns: created,
            segment_format_version: 1,
            created_unix_ns: created,
            ingest_hour_bucket: HOUR,
        })
        .expect("valid record");
        let data_key = keys::reconstruct_data_key(&rec).expect("data key");
        publish::put_data_object(store, &data_key, Bytes::from(payload))
            .await
            .expect("put data object");
        publish::publish(store, &rec, &RetryPolicy::default())
            .await
            .expect("publish");
    }
}

async fn resolve(catalog: &Catalog, tenant: TenantHash) -> usize {
    let start_ns = i64::from(HOUR) * NS_PER_HOUR;
    catalog
        .resolve(
            &tenant,
            Signal::Metrics,
            TimeRange {
                start_ns,
                end_ns: start_ns + NS_PER_HOUR - 1,
            },
            &[],
            start_ns + 30 * 60_000_000_000,
        )
        .await
        .expect("resolve")
        .segments
        .len()
}

fn tenant(i: u8) -> TenantHash {
    TenantHash([0x60 + i; 16])
}

/// With the pressure evictor installed on the budget the record caches
/// charge, refused `try_reserve` calls on another thread, each of which runs
/// the evictor, evict no record-cache entry while one thread admits entries
/// for seven more tenants, and neither thread deadlocks: both finish inside
/// the timeout. Every admitted entry stays held and charged.
///
/// RED: without the record-cache charge the caches reserve nothing, so the
/// budget holds 0 bytes and the first `try_reserve(LIMIT)` is admitted; an
/// evictor that took record-cache entries for pressure leaves fewer than
/// the 160 entries held.
#[test]
fn a_refused_reservation_evicts_no_record_cache_entry_and_nothing_deadlocks() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let store = Arc::new(MemoryStore::new());
    runtime.block_on(async {
        for i in 0..TENANTS {
            publish_records(&store, tenant(i)).await;
        }
    });
    let budget = Arc::new(MemoryBudget::new(LIMIT));
    let catalog = Arc::new(
        Catalog::new(
            store,
            CatalogConfig {
                shard_count: 1,
                max_ingest_lag_ns: 0,
                ..CatalogConfig::default()
            },
        )
        .expect("catalog")
        .with_memory_budget(Arc::clone(&budget)),
    );
    let _evictor = PressureEvictor::install(&budget, Arc::downgrade(&catalog)).expect("install");
    assert_eq!(
        runtime.block_on(resolve(&catalog, tenant(0))),
        RECORDS_PER_TENANT as usize
    );
    let held = catalog.commit_record_cache_totals();
    assert_eq!(held.entries, RECORDS_PER_TENANT);
    assert!(held.charged_bytes > 0);
    assert_eq!(budget.reserved(), held.charged_bytes);

    let (done, finished) = mpsc::channel();
    let admitting = {
        let catalog = Arc::clone(&catalog);
        let done = done.clone();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime");
            for i in 1..TENANTS {
                assert_eq!(
                    runtime.block_on(resolve(&catalog, tenant(i))),
                    RECORDS_PER_TENANT as usize
                );
            }
            done.send("admitting").expect("report");
        })
    };
    let refusing = {
        let budget = Arc::clone(&budget);
        std::thread::spawn(move || {
            for _ in 0..200 {
                assert!(
                    budget.try_reserve(LIMIT).is_err(),
                    "the budget holds the record caches' bytes, so the whole limit never fits"
                );
            }
            done.send("refusing").expect("report");
        })
    };
    let mut reported = Vec::new();
    while reported.len() < 2 {
        match finished.recv_timeout(Duration::from_secs(60)) {
            Ok(name) => reported.push(name),
            // Both threads exited, one without reporting: the joins below
            // surface its panic.
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                panic!("deadlock: only {reported:?} finished within 60 s")
            }
        }
    }
    admitting.join().expect("admitting thread");
    refusing.join().expect("refusing thread");
    assert_eq!(reported.len(), 2);

    let totals = catalog.commit_record_cache_totals();
    assert_eq!(totals.entries, u64::from(TENANTS) * RECORDS_PER_TENANT);
    let counters = catalog.commit_record_cache_counters();
    assert_eq!(counters.evictions_process_budget, 0);
    assert_eq!(counters.evictions_tenant_ceiling, 0);
    assert_eq!(catalog.commit_record_cache_declined(), 0);
    assert_eq!(budget.reserved(), totals.charged_bytes);
    assert_eq!(budget.accounted_refusals(), 200);
    assert_eq!(catalog.decoded_cache_memory_evictions(), 0);
}
