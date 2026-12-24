//! A logs bucket whose `cidx/` LIST the store refuses, through the
//! maintenance scan, the fold and the resolver (issue #5464): the retention
//! tombstone the pass keeps hides the bucket from queries, and the scan
//! reports the bucket as retired.
#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

use std::collections::BTreeSet;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use common::*;
use ravel_commit::keys;
use ravel_logseg::{Predicate, RlogConfig, RlogReader};
use ravel_maintain::config::DEFAULT_MAX_INGEST_LAG_NS;
use ravel_maintain::scan::{MaintainReport, scan_and_maintain};
use ravel_maintain::{
    Clock, CompactionOutcome, CompactorConfig, FixedClock, NoLeases, RetentionConfig,
    RetentionPolicy, compact_bucket,
};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{
    Capabilities, DelimitedList, GetOutcome, GetRange, ListPage, ObjectMeta, ObjectStoreBackend,
    PageToken, PutOptions, PutOutcome, StoreError, list_all,
};
use ravel_types::{Signal, TimeRange};
use uuid::Uuid;

/// Refuses every LIST under `cidx/` the way a role without the count-index
/// grant does.
struct NoCidxGrant(Arc<MemoryStore>);

#[async_trait]
impl ObjectStoreBackend for NoCidxGrant {
    async fn put(
        &self,
        key: &str,
        data: Bytes,
        opts: PutOptions,
    ) -> Result<PutOutcome, StoreError> {
        self.0.put(key, data, opts).await
    }

    async fn get(&self, key: &str, range: GetRange) -> Result<GetOutcome, StoreError> {
        self.0.get(key, range).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        self.0.head(key).await
    }

    async fn list(&self, prefix: &str, page: Option<PageToken>) -> Result<ListPage, StoreError> {
        if prefix.contains("/cidx/") {
            return Err(StoreError::AccessDenied("no cidx/ grant".into()));
        }
        self.0.list(prefix, page).await
    }

    async fn list_delimited(&self, prefix: &str) -> Result<DelimitedList, StoreError> {
        self.0.list_delimited(prefix).await
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.0.delete(key).await
    }

    fn capabilities(&self) -> Capabilities {
        self.0.capabilities()
    }
}

/// The pinned-query window (ADR-1133) zeroed, so the unnamed-since marker
/// clears in the pass that writes it.
fn cfg() -> CompactorConfig {
    CompactorConfig {
        max_query_duration_ns: 0,
        head_cache_ttl_ns: 0,
        clock_skew_allowance_ns: 0,
        ..CompactorConfig::default()
    }
}

fn retention(config: &CompactorConfig) -> RetentionConfig {
    RetentionConfig::from_policy(
        RetentionPolicy {
            default: Some(config.retention_floor_ns(DEFAULT_MAX_INGEST_LAG_NS)),
            tenants: Vec::new(),
        },
        config,
        DEFAULT_MAX_INGEST_LAG_NS,
    )
    .expect("valid retention config")
}

fn catalog(store: &Arc<MemoryStore>) -> ravel_catalog::Catalog {
    ravel_catalog::Catalog::new(
        Arc::clone(store) as Arc<dyn ObjectStoreBackend>,
        ravel_catalog::CatalogConfig {
            shard_count: SHARD + 1,
            ..Default::default()
        },
    )
    .expect("catalog")
}

async fn fold(store: &Arc<MemoryStore>, now_ns: i64) {
    catalog(store)
        .fold(
            &tenant_hash(),
            Signal::Logs,
            Uuid::new_v4(),
            now_ns,
            &[],
            None,
        )
        .await
        .expect("fold");
}

/// The log rows a query over [`HOUR`] and the fixture's event times reads:
/// every row of every segment the resolver names.
async fn rows(store: &Arc<MemoryStore>, now_ns: i64) -> usize {
    let range = TimeRange {
        start_ns: 0,
        end_ns: (i64::from(HOUR) + 1) * NS_PER_HOUR,
    };
    let snapshot = catalog(store)
        .resolve(&tenant_hash(), Signal::Logs, range, &[], now_ns)
        .await
        .expect("resolve");
    let mut rows = 0;
    for segment in &snapshot.segments {
        let bytes = store
            .get(&segment.data_object_key, GetRange::Full)
            .await
            .expect("a resolved segment is present")
            .data;
        let reader = RlogReader::new(&bytes, &RlogConfig::default()).expect("open segment");
        rows += reader
            .scan(&Predicate::And(Vec::new()))
            .expect("scan")
            .0
            .len();
    }
    rows
}

async fn logs_keys(store: &Arc<MemoryStore>) -> BTreeSet<String> {
    list_all(store.as_ref(), &format!("t/{}/l/", tenant_hash().to_hex()))
        .await
        .expect("list")
        .into_iter()
        .map(|meta| meta.key)
        .collect()
}

async fn scan(store: &dyn ObjectStoreBackend, clock: &FixedClock) -> MaintainReport {
    let config = cfg();
    scan_and_maintain(
        store,
        clock,
        &config,
        &retention(&config),
        &NoLeases,
        tenant_hash(),
        Signal::Logs,
        SHARD,
    )
    .await
    .expect("a maintenance pass over the shard succeeds")
}

/// A compacted logs bucket expires, and the role has no `cidx/` grant. Each
/// pass without the grant succeeds and leaves only the tombstone, the bucket's
/// unnamed-since marker and the stray index; a query over the hour reads no row, with and without a HEAD, and
/// after a fold over the kept tombstone. The pass reports the bucket as retired
/// and its retention lag still growing, with no compaction backlog. The first pass with the grant
/// empties the bucket.
///
/// Rules out a pass that strands the index by deleting the tombstone, one that
/// never lists `cidx/` again after the first refusal, and one that offers the
/// kept bucket to compaction.
#[tokio::test]
async fn a_kept_tombstone_hides_the_hour_and_reads_as_retired() {
    for folded in [false, true] {
        let mem = Arc::new(MemoryStore::new());
        let created = sealed_now_ns();
        let clock = FixedClock::new(created);
        let bucket = seed_rlog_two_inputs(mem.as_ref()).await;
        assert_eq!(rows(&mem, created).await, 4, "folded={folded}");
        let compacted = compact_bucket(mem.as_ref(), &clock, &cfg(), &bucket)
            .await
            .expect("compact");
        assert!(
            matches!(compacted, CompactionOutcome::Compacted { .. }),
            "{compacted:?}"
        );
        let stray = format!(
            "t/{}/l/cidx/{SHARD:04}/{}/{}.{}.cidx",
            tenant_hash().to_hex(),
            keys::ingest_hour_string(HOUR),
            "11".repeat(8),
            "22".repeat(8),
        );
        mem.put(&stray, Bytes::from_static(b"index"), PutOptions::default())
            .await
            .expect("seed index");
        if folded {
            fold(&mem, created).await;
        }
        assert_eq!(rows(&mem, created).await, 4, "folded={folded}");

        let denied = NoCidxGrant(Arc::clone(&mem));
        assert_eq!(scan(&denied, &clock).await.retired, 1, "tombstoned");
        let tombstone =
            keys::retention_tombstone_key(&tenant_hash(), Signal::Logs, SHARD, HOUR).unwrap();
        assert!(logs_keys(&mem).await.contains(&tombstone));
        let marker =
            keys::retention_unnamed_marker_key(&tenant_hash(), Signal::Logs, SHARD, HOUR).unwrap();
        let kept = BTreeSet::from([tombstone, marker, stray]);
        clock.set(created + cfg().protection_horizon_ns + 1);
        if folded {
            fold(&mem, clock.now_ns()).await;
        }

        // The first pass deletes both commit records, both L0 objects, the
        // compaction record and its part; the second has nothing to delete.
        let mut lag_ns = None;
        for deleted in [6, 0] {
            let report = scan(&denied, &clock).await;
            assert_eq!(report.retention_objects_deleted, deleted);
            assert_eq!(report.retired, 1);
            assert_eq!(report.blocked_by_snapshot, 0);
            assert_eq!(report.compacted, 0);
            assert_eq!(report.compaction_backlog_buckets, 0);
            assert_eq!(report.l0_records_pending, 0);
            assert!(report.retention_lag_ns > 0, "{report:?}");
            if let Some(earlier) = lag_ns.replace(report.retention_lag_ns) {
                assert_eq!(report.retention_lag_ns, earlier + NS_PER_HOUR);
            }
            assert_eq!(logs_keys(&mem).await, kept);
            assert_eq!(rows(&mem, clock.now_ns()).await, 0, "folded={folded}");
            if folded {
                fold(&mem, clock.now_ns()).await;
                assert_eq!(rows(&mem, clock.now_ns()).await, 0);
            }
            clock.set(clock.now_ns() + NS_PER_HOUR);
        }

        let report = scan(mem.as_ref(), &clock).await;
        assert_eq!(report.retired, 1);
        assert_eq!(report.retention_objects_deleted, 2);
        assert_eq!(report.retention_lag_ns, 0);
        assert_eq!(logs_keys(&mem).await, BTreeSet::new());
        assert_eq!(rows(&mem, clock.now_ns()).await, 0);
    }
}
