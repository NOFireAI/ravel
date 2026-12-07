//! Issue #4957: the declared-column statistics fold runs once per flush, over
//! the columnar batch the flush writes, and only when the tenant declares a
//! stamp-eligible (I64 or BOOL) column. A buffered write folds nothing.
//!
//! `LogIngestMetrics::declared_stat_fold_cells` counts every attribute cell the
//! fold reads, so these tests pin both halves of that claim exactly: zero cells
//! for a tenant with no eligible declared column, zero cells across merges for
//! any tenant, and, after a flush, exactly the declared column's cells in that
//! flush's object. The declared set is the one the flush resolves (ADR-0873:
//! "a column declared after flush open is missing from that object's stamps").

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use ravel_catalog::{
    DeclaredColumnType, DeclaredTypedColumn, TenantConfig, TenantLifecycleState, set_tenant_config,
};
use ravel_commit::declared_stats::read_commit_record;
use ravel_commit::record;
use ravel_ingest::{IngestConfig, LogIngestRouter, PendingAckBudget, WriteMode};
use ravel_logseg::{ColumnarLogBatch, LogRecord};
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, list_all};
use ravel_otlp::logs_normalize::NormalizedLogRecord;
use ravel_proto::commit::v1::CommitRecord;
use ravel_types::declared_stats::DeclaredStatValue;
use ravel_types::logstream::{AttrValue, log_stream_id};
use ravel_types::{TenantHash, TenantId};

mod common;
use common::TestClock;

const COL: &str = "EventDate";
const BASE_NS: i64 = 1_700_000_000_000_000_000;

fn tenant() -> TenantId {
    TenantId::new("hits")
}

fn tenant_hash() -> TenantHash {
    tenant().hash()
}

/// Nothing flushes until `flush_all`, so every write below is a merge into the
/// tenant's buffer and the test decides where each object's rows end.
fn never_flush() -> IngestConfig {
    IngestConfig {
        shard_count: 1,
        target_bytes: usize::MAX,
        max_flush_delay: Duration::from_secs(3600),
        flush_tick: Duration::from_millis(20),
        ..IngestConfig::default()
    }
}

#[derive(Clone, Copy, Debug)]
enum WritePath {
    Rows,
    Columnar,
}

/// A record carrying `EventDate = value` (absent when `None`) beside two
/// undeclared attributes, on a stream whose resource set holds only
/// `service.name`.
fn record(ts_ns: i64, value: Option<i64>) -> NormalizedLogRecord {
    let res: Vec<(String, AttrValue)> = vec![(
        "service.name".to_string(),
        AttrValue::Str("api".to_string()),
    )];
    let scope_attrs: Vec<(String, AttrValue)> = Vec::new();
    let stream_id = log_stream_id(&res, "scope", "", &scope_attrs);
    let stream_attrs = ravel_logseg::stream_attrs_bytes(&res, "scope", "", &scope_attrs);
    let mut attrs = vec![
        ("URL".to_string(), AttrValue::Str("/x".to_string())),
        ("RegionID".to_string(), AttrValue::I64(ts_ns % 7)),
    ];
    if let Some(v) = value {
        attrs.push((COL.to_string(), AttrValue::I64(v)));
    }
    NormalizedLogRecord {
        stream_id,
        stream_attrs: stream_attrs.into(),
        ts_ns,
        observed_ts_ns: ts_ns,
        severity_num: 9,
        severity_text: "INFO".to_string(),
        body: "row".to_string(),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs,
    }
}

fn records(start: i64, values: &[Option<i64>]) -> Vec<NormalizedLogRecord> {
    values
        .iter()
        .enumerate()
        .map(|(i, v)| record(BASE_NS + start + i as i64, *v))
        .collect()
}

fn columnar(records: &[NormalizedLogRecord]) -> ColumnarLogBatch {
    let rows: Vec<LogRecord> = records
        .iter()
        .map(|r| LogRecord {
            stream_id: r.stream_id,
            stream_attrs: r.stream_attrs.to_vec(),
            ts_ns: r.ts_ns,
            observed_ts_ns: r.observed_ts_ns,
            severity_num: r.severity_num,
            severity_text: r.severity_text.clone(),
            body: r.body.clone(),
            trace_id: r.trace_id,
            span_id: r.span_id,
            flags: r.flags,
            attrs: r.attrs.clone(),
        })
        .collect();
    ColumnarLogBatch::from_records(&rows)
}

async fn declare(store: &dyn ObjectStoreBackend, columns: Vec<DeclaredTypedColumn>, at_ns: i64) {
    set_tenant_config(
        store,
        &tenant_hash(),
        &TenantConfig {
            typed_attr_columns: Some(columns),
            ..TenantConfig::new(TenantLifecycleState::Active)
        },
        at_ns,
    )
    .await
    .expect("set tenant config");
}

fn column(key: &str, ty: DeclaredColumnType) -> DeclaredTypedColumn {
    DeclaredTypedColumn {
        key: key.to_string(),
        ty,
    }
}

fn new_router(store: &Arc<dyn ObjectStoreBackend>) -> LogIngestRouter {
    LogIngestRouter::new(
        never_flush(),
        Arc::clone(store),
        TestClock::new(BASE_NS),
        Arc::new(PendingAckBudget::new(0)),
    )
}

/// One buffered (merge-only) write through `path`.
async fn buffered_write(router: &LogIngestRouter, path: WritePath, rows: Vec<NormalizedLogRecord>) {
    let receipt = match path {
        WritePath::Rows => {
            router
                .write(tenant(), rows, WriteMode::Buffered, Duration::from_secs(5))
                .await
        }
        WritePath::Columnar => {
            router
                .write_columnar(
                    tenant(),
                    columnar(&rows),
                    WriteMode::Buffered,
                    Duration::from_secs(5),
                )
                .await
        }
    };
    receipt.expect("buffered write accepted");
}

/// Every commit record in the store, ordered by `sample_count` (the tests give
/// each flush a distinct row count).
async fn commit_records(store: &dyn ObjectStoreBackend) -> Vec<CommitRecord> {
    let objects = list_all(store, "t/").await.expect("list");
    let mut commits = Vec::new();
    for meta in objects.iter().filter(|o| o.key.contains("/c/")) {
        let raw = store
            .get(&meta.key, GetRange::Full)
            .await
            .expect("get commit record")
            .data;
        commits.push(record::decode(&raw).expect("decode commit record"));
    }
    commits.sort_by_key(|c| c.sample_count);
    commits
}

/// A tenant with no stamp-eligible declared column: three merges and a flush
/// read zero cells, and the commit record carries no declared stamp. The STR
/// declaration on the same name proves the gate is eligibility, not presence.
#[tokio::test]
async fn no_eligible_declared_column_reads_no_cell_at_merge_or_flush() {
    for path in [WritePath::Rows, WritePath::Columnar] {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        declare(
            store.as_ref(),
            vec![column(COL, DeclaredColumnType::Str)],
            BASE_NS,
        )
        .await;
        let router = new_router(&store);
        let metrics = router.metrics_handle();
        buffered_write(&router, path, records(0, &[Some(1), Some(2)])).await;
        buffered_write(&router, path, records(2, &[Some(3), None])).await;
        buffered_write(&router, path, records(4, &[Some(0)])).await;
        assert_eq!(
            metrics.declared_stat_fold_cells(),
            0,
            "{path:?}: merges fold nothing"
        );
        router.flush_all().await;
        router.shutdown().await;
        assert_eq!(
            metrics.declared_stat_fold_cells(),
            0,
            "{path:?}: a flush with no eligible declared column folds nothing"
        );
        let commits = commit_records(store.as_ref()).await;
        assert_eq!(commits.len(), 1, "{path:?}");
        assert_eq!(commits[0].sample_count, 5, "{path:?}");
        assert!(
            read_commit_record(&commits[0]).column(COL).is_none(),
            "{path:?}: no stamp"
        );
    }
}

/// Several merges into one buffer fold nothing; the flush then reads exactly
/// the declared column's cells in that object (four non-null `EventDate`
/// cells, none of the eight undeclared ones) and stamps exactly those rows. A
/// second object stamps only its own rows and adds only its own cells.
#[tokio::test]
async fn a_multi_write_buffer_stamps_exactly_its_objects_rows() {
    for path in [WritePath::Rows, WritePath::Columnar] {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        declare(
            store.as_ref(),
            vec![column(COL, DeclaredColumnType::I64)],
            BASE_NS,
        )
        .await;
        let router = new_router(&store);
        let metrics = router.metrics_handle();
        buffered_write(&router, path, records(0, &[Some(10), Some(20)])).await;
        buffered_write(&router, path, records(2, &[Some(-5), None])).await;
        buffered_write(&router, path, records(4, &[Some(7)])).await;
        assert_eq!(
            metrics.declared_stat_fold_cells(),
            0,
            "{path:?}: merges fold nothing, even with a declared column"
        );
        router.flush_all().await;
        assert_eq!(
            metrics.declared_stat_fold_cells(),
            4,
            "{path:?}: the flush reads the object's four EventDate cells once"
        );

        buffered_write(&router, path, records(5, &[Some(1000), Some(2000)])).await;
        router.flush_all().await;
        router.shutdown().await;
        assert_eq!(
            metrics.declared_stat_fold_cells(),
            6,
            "{path:?}: the second flush adds only its own two cells"
        );

        let commits = commit_records(store.as_ref()).await;
        assert_eq!(commits.len(), 2, "{path:?}");
        let second = &commits[0];
        let first = &commits[1];
        assert_eq!(first.sample_count, 5, "{path:?}");
        assert_eq!(second.sample_count, 2, "{path:?}");

        let s1 = read_commit_record(first);
        let ev1 = s1.column(COL).expect("first stamp");
        assert_eq!(ev1.min(), Some(DeclaredStatValue::I64(-5)), "{path:?}");
        assert_eq!(ev1.max(), Some(DeclaredStatValue::I64(20)), "{path:?}");
        assert_eq!(ev1.null_count(), 1, "{path:?}");
        assert_eq!(ev1.sum(), Some(32), "{path:?}: 10 + 20 - 5 + 7");
        assert_eq!(ev1.zero_count(), Some(0), "{path:?}");

        let s2 = read_commit_record(second);
        let ev2 = s2.column(COL).expect("second stamp");
        assert_eq!(ev2.min(), Some(DeclaredStatValue::I64(1000)), "{path:?}");
        assert_eq!(ev2.max(), Some(DeclaredStatValue::I64(2000)), "{path:?}");
        assert_eq!(ev2.null_count(), 0, "{path:?}");
        assert_eq!(ev2.sum(), Some(3000), "{path:?}: the second object only");
    }
}

/// The declared set the flush resolves decides the stamps, whatever was
/// declared when the rows were written (ADR-0873: the flush learns the
/// declared columns through the bounded-staleness config read, and a column
/// declared after flush open is missing from that object's stamps). Declared
/// after the write and before the flush: the flush stamps every row. Removed
/// after the write and before the flush: no stamp and no cell read.
#[tokio::test]
async fn the_declared_set_the_flush_resolves_decides_the_stamps() {
    for path in [WritePath::Rows, WritePath::Columnar] {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        declare(store.as_ref(), Vec::new(), BASE_NS).await;
        let router = new_router(&store);
        let metrics = router.metrics_handle();
        buffered_write(&router, path, records(0, &[Some(3), Some(4), None])).await;
        declare(
            store.as_ref(),
            vec![column(COL, DeclaredColumnType::I64)],
            BASE_NS + 1,
        )
        .await;
        router.flush_all().await;
        router.shutdown().await;
        assert_eq!(metrics.declared_stat_fold_cells(), 2, "{path:?}");
        let commits = commit_records(store.as_ref()).await;
        assert_eq!(commits.len(), 1, "{path:?}");
        let stamps = read_commit_record(&commits[0]);
        let ev = stamps
            .column(COL)
            .expect("declared before the flush: stamped");
        assert_eq!(ev.min(), Some(DeclaredStatValue::I64(3)), "{path:?}");
        assert_eq!(ev.max(), Some(DeclaredStatValue::I64(4)), "{path:?}");
        assert_eq!(ev.null_count(), 1, "{path:?}");

        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        declare(
            store.as_ref(),
            vec![column(COL, DeclaredColumnType::I64)],
            BASE_NS,
        )
        .await;
        let router = new_router(&store);
        let metrics = router.metrics_handle();
        buffered_write(&router, path, records(0, &[Some(3), Some(4), None])).await;
        declare(store.as_ref(), Vec::new(), BASE_NS + 1).await;
        router.flush_all().await;
        router.shutdown().await;
        assert_eq!(
            metrics.declared_stat_fold_cells(),
            0,
            "{path:?}: removed before the flush, so nothing is folded"
        );
        let commits = commit_records(store.as_ref()).await;
        assert_eq!(commits.len(), 1, "{path:?}");
        assert!(
            read_commit_record(&commits[0]).column(COL).is_none(),
            "{path:?}: removed before the flush: no stamp"
        );
    }
}

/// A flush whose encode fails counts no fold cell, even when the fold already
/// read the object's cells. Two writes share a stream id under different
/// `stream_attrs` blobs, so `RlogWriter::finish` refuses the object as a
/// stream-id collision. On the columnar path the fold has read both batches'
/// `EventDate` cells by then; on the row path the collision check refuses the
/// rows before the fold runs. Either way the counter stays at zero.
#[tokio::test]
async fn a_failed_encode_counts_no_fold_cell() {
    for path in [WritePath::Rows, WritePath::Columnar] {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        declare(
            store.as_ref(),
            vec![column(COL, DeclaredColumnType::I64)],
            BASE_NS,
        )
        .await;
        let router = new_router(&store);
        let metrics = router.metrics_handle();
        buffered_write(&router, path, records(0, &[Some(1), Some(2)])).await;
        let mut colliding = records(2, &[Some(3)]);
        colliding[0].stream_attrs = b"deliberately-different-attrs".as_slice().into();
        buffered_write(&router, path, colliding).await;
        router.flush_all().await;
        router.shutdown().await;
        assert_eq!(
            metrics.snapshot().stream_id_collisions,
            1,
            "{path:?}: the encode was refused"
        );
        assert_eq!(
            metrics.declared_stat_fold_cells(),
            0,
            "{path:?}: a refused object counts no fold cell"
        );
        assert!(
            commit_records(store.as_ref()).await.is_empty(),
            "{path:?}: nothing committed"
        );
    }
}
