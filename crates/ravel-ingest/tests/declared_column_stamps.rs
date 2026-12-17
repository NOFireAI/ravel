//! ADR-0873 wave 5a end-to-end acceptance (issue #1022): a tenant loaded
//! through the real log-ingest path answers `MIN`/`MAX`/`COUNT` over a declared
//! column from the flush's own commit-record stamps, with zero data GETs and no
//! `LogsScanExec`. This replaces the hand-stamped `SegmentRef` fixture as the
//! proof the feature is real: the stamps here are the ones `LogIngestRouter`
//! actually wrote, carried onto `SegmentRef` by ordinary snapshot resolution.
//!
//! It also pins the write-side properties that do not need the query engine:
//! that every stamp a flush emits round-trips the wave-2 reader with an empty
//! `dropped()` set (a flush never emits a stamp its own reader would drop), and
//! that two flushes of one shard each stamp from their own buffer, not a
//! cumulative one. ADR-4628's sum and zero count are pinned the same way, on
//! the row write and on `write_columnar`, with and without the producer
//! opt-out.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::Arc;

use datafusion::arrow::array::{Array, Int64Array};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::physical_plan::{collect, displayable};
use datafusion::prelude::SessionContext;

use ravel_catalog::{
    Catalog, CatalogConfig, DeclaredColumnType, DeclaredTypedColumn, TenantConfig,
    TenantLifecycleState, set_tenant_config,
};
use ravel_commit::declared_stats::read_commit_record;
use ravel_commit::keys;
use ravel_commit::record;
use ravel_ingest::{IngestConfig, LogIngestRouter, PendingAckBudget, WriteMode};
use ravel_object_store::instrument::InstrumentedStore;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{GetRange, ObjectStoreBackend, list_all};
use ravel_otlp::logs_normalize::NormalizedLogRecord;
use ravel_proto::commit::v1::CommitRecord;
use ravel_query::{LogSegmentFetcher, PhaseAccounting};
use ravel_sql::{
    DeclaredColumn, DeclaredType, LogsTableProvider, SessionTable, SpillDecision, SqlConfig,
    TenantMemoryAccountant, build_session,
};
use ravel_types::accounting::QueryAccounting;
use ravel_types::logstream::{AttrValue, log_stream_id};
use ravel_types::{CommitToken, Signal, TenantHash, TenantId, TimeRange};

mod common;
use common::TestClock;

fn tenant() -> TenantId {
    TenantId::new("hits")
}
fn tenant_hash() -> TenantHash {
    tenant().hash()
}
const COL: &str = "EventDate";
const BOOL_COL: &str = "IsRefresh";
const BASE_NS: i64 = 1_700_000_000_000_000_000;

/// Flushes on the first write (`target_bytes: 1`) and never on age, so each
/// strict write drives exactly one complete flush inline.
fn flush_on_first() -> IngestConfig {
    IngestConfig {
        shard_count: 1,
        target_bytes: 1,
        max_flush_delay: std::time::Duration::from_secs(3600),
        flush_tick: std::time::Duration::from_millis(20),
        ..IngestConfig::default()
    }
}

/// One log record under a fixed stream, carrying whichever declared attributes
/// `attrs` names (absent when the list omits the key: a NULL for that column).
fn record(ts_ns: i64, attrs: Vec<(&str, AttrValue)>) -> NormalizedLogRecord {
    record_on(&[], ts_ns, attrs)
}

/// The same, on a stream whose resource attributes carry `res_extra` beyond the
/// fixed `service.name`. A declared key placed there is the stream-level half of
/// the merged attribute view: it is what a record that does not set the key
/// reads.
fn record_on(
    res_extra: &[(&str, AttrValue)],
    ts_ns: i64,
    attrs: Vec<(&str, AttrValue)>,
) -> NormalizedLogRecord {
    let mut res: Vec<(String, AttrValue)> = vec![(
        "service.name".to_string(),
        AttrValue::Str("api".to_string()),
    )];
    res.extend(
        res_extra
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect::<Vec<_>>(),
    );
    let scope_attrs: Vec<(String, AttrValue)> = Vec::new();
    let stream_id = log_stream_id(&res, "scope", "", &scope_attrs);
    let stream_attrs = ravel_logseg::stream_attrs_bytes(&res, "scope", "", &scope_attrs);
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
        attrs: attrs.into_iter().map(|(k, v)| (k.to_string(), v)).collect(),
    }
}

/// The same as [`record_on`], but the stream's SCOPE attributes also carry
/// `scope_extra` beyond an otherwise-empty scope set, so a declared column's
/// stream-level fallback can be exercised on either half of the merged view
/// in one stream (issue #1057 finding 1: a List/Map resource occurrence must
/// not shadow a matching-typed scope occurrence behind it).
fn record_on_scoped(
    res_extra: &[(&str, AttrValue)],
    scope_extra: &[(&str, AttrValue)],
    ts_ns: i64,
    attrs: Vec<(&str, AttrValue)>,
) -> NormalizedLogRecord {
    let mut res: Vec<(String, AttrValue)> = vec![(
        "service.name".to_string(),
        AttrValue::Str("api".to_string()),
    )];
    res.extend(
        res_extra
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect::<Vec<_>>(),
    );
    let scope_attrs: Vec<(String, AttrValue)> = scope_extra
        .iter()
        .map(|(k, v)| (k.to_string(), v.clone()))
        .collect();
    let stream_id = log_stream_id(&res, "scope", "", &scope_attrs);
    let stream_attrs = ravel_logseg::stream_attrs_bytes(&res, "scope", "", &scope_attrs);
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
        attrs: attrs.into_iter().map(|(k, v)| (k.to_string(), v)).collect(),
    }
}

/// Write the tenant's declared typed columns so the flush's config read resolves
/// them and stamps their extrema.
async fn declare_columns(store: &dyn ObjectStoreBackend, columns: Vec<DeclaredTypedColumn>) {
    set_tenant_config(
        store,
        &tenant_hash(),
        &TenantConfig {
            typed_attr_columns: Some(columns),
            ..TenantConfig::new(TenantLifecycleState::Active)
        },
        BASE_NS,
    )
    .await
    .expect("set tenant config");
}

/// Decode the single L0 commit record the shard published for `token`.
async fn commit_record_for(store: &dyn ObjectStoreBackend, token: &CommitToken) -> CommitRecord {
    let commit_key =
        keys::commit_key_for_token(&tenant_hash(), Signal::Logs, token).expect("commit key");
    let bytes = store
        .get(&commit_key, GetRange::Full)
        .await
        .expect("get commit record")
        .data;
    record::decode(&bytes).expect("decode commit record")
}

fn i64_col_decl() -> Vec<DeclaredTypedColumn> {
    vec![DeclaredTypedColumn {
        key: COL.to_string(),
        ty: DeclaredColumnType::I64,
    }]
}

fn single_i64_value(batches: &[RecordBatch], col: usize) -> Option<i64> {
    for batch in batches {
        if batch.num_rows() == 0 {
            continue;
        }
        let arr = batch
            .column(col)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("int64 aggregate");
        return if arr.is_null(0) {
            None
        } else {
            Some(arr.value(0))
        };
    }
    None
}

fn logs_session(provider: LogsTableProvider) -> SessionContext {
    let config = SqlConfig::default();
    let tenant = TenantMemoryAccountant::new(1 << 30);
    let (pool, _breach) = config.query_pool(tenant, QueryAccounting::new());
    build_session(
        &config,
        pool,
        SessionTable::Logs(Arc::new(provider)),
        false,
        SpillDecision::Disabled,
        &ravel_sql::SessionPrincipal::without_capabilities(ravel_types::TenantHash([0u8; 16])),
    )
    .expect("build session")
}

/// The acceptance test: load `N` known records through the real ingest path,
/// then answer `MIN`/`MAX` and `COUNT` over the declared column from the
/// resolved snapshot's stamps, asserting the exact answers, zero data GETs, and
/// no `LogsScanExec`.
#[tokio::test]
async fn min_max_count_answered_from_ingest_stamps_with_zero_gets() {
    let store = Arc::new(InstrumentedStore::new(MemoryStore::new()));
    let backend: Arc<dyn ObjectStoreBackend> = Arc::clone(&store) as Arc<dyn ObjectStoreBackend>;
    let clock = TestClock::new(BASE_NS);

    declare_columns(backend.as_ref(), i64_col_decl()).await;

    // Ten records: EventDate present in eight, absent in two. Known extrema and
    // null count.
    let values = [17_100, 19_400, -5, 0, i64::MAX, i64::MIN, 42, 100];
    let mut records: Vec<NormalizedLogRecord> = values
        .iter()
        .enumerate()
        .map(|(i, v)| record(BASE_NS + i as i64, vec![(COL, AttrValue::I64(*v))]))
        .collect();
    records.push(record(BASE_NS + 100, vec![]));
    records.push(record(BASE_NS + 101, vec![]));
    let sample_count = records.len() as u64;
    let expected_min = *values.iter().min().unwrap();
    let expected_max = *values.iter().max().unwrap();
    let expected_non_null = values.len() as i64;

    let router = LogIngestRouter::new(
        flush_on_first(),
        Arc::clone(&backend),
        clock.clone(),
        Arc::new(PendingAckBudget::new(0)),
    );
    let receipt = router
        .write(
            tenant(),
            records,
            WriteMode::Strict,
            std::time::Duration::from_secs(5),
        )
        .await
        .expect("strict write flushes");
    assert_eq!(receipt.tokens.len(), 1, "one object for one flush");
    router.shutdown().await;

    // The published commit record carries the stamp the flush computed, and its
    // own reader drops none of it.
    let commit = commit_record_for(backend.as_ref(), &receipt.tokens[0]).await;
    let read = read_commit_record(&commit);
    assert!(
        read.dropped().is_empty(),
        "the flush's own reader drops nothing it stamped"
    );
    let stamped = read.column(COL).expect("EventDate stamped");
    assert_eq!(
        stamped.min(),
        Some(ravel_types::declared_stats::DeclaredStatValue::I64(
            expected_min
        ))
    );
    assert_eq!(
        stamped.null_count(),
        sample_count - expected_non_null as u64
    );

    // Resolve the snapshot the way a query does; the GETs it costs happen before
    // the measured window below.
    let catalog =
        Arc::new(Catalog::new(Arc::clone(&backend), CatalogConfig::default()).expect("catalog"));
    let snapshot = catalog
        .resolve(
            &tenant_hash(),
            Signal::Logs,
            TimeRange {
                start_ns: 0,
                end_ns: i64::MAX,
            },
            &[],
            BASE_NS + 1_000,
        )
        .await
        .expect("resolve logs snapshot");

    let declared = vec![DeclaredColumn::new(COL, DeclaredType::I64)];
    let accounting = PhaseAccounting::new();
    let provider = LogsTableProvider::new(
        snapshot,
        tenant_hash(),
        LogSegmentFetcher::new(Arc::clone(&backend)),
        accounting.clone(),
    )
    .with_declared_columns(declared);
    let ctx = logs_session(provider);

    let gets_before = store.metrics().snapshot().get.calls;
    let sql = format!(r#"SELECT MIN("{COL}"), MAX("{COL}"), COUNT("{COL}") FROM logs"#);
    let plan = ctx
        .sql(&sql)
        .await
        .expect("plan")
        .create_physical_plan()
        .await
        .expect("physical plan");
    let plan_text = displayable(plan.as_ref()).indent(true).to_string();
    let batches = collect(Arc::clone(&plan), ctx.task_ctx())
        .await
        .expect("collect");
    let gets_after = store.metrics().snapshot().get.calls;

    assert_eq!(
        single_i64_value(&batches, 0),
        Some(expected_min),
        "MIN answered from the stamp"
    );
    assert_eq!(
        single_i64_value(&batches, 1),
        Some(expected_max),
        "MAX answered from the stamp"
    );
    assert_eq!(
        single_i64_value(&batches, 2),
        Some(expected_non_null),
        "COUNT answered from the stamp's null count"
    );
    assert!(
        !plan_text.contains("LogsScanExec"),
        "the scan must be elided, not pruned:\n{plan_text}"
    );
    assert_eq!(
        gets_after - gets_before,
        0,
        "a statement answered from stamps reads no data object"
    );
}

/// Extrema at the type edges, over BOTH stamp-eligible types, straight off a
/// real flush's commit record: negative and `i64::MIN`/`i64::MAX` for I64, and
/// `false`/`true` for BOOL, plus an all-null declared column stamping absent
/// extrema with `null_count == sample_count`.
#[tokio::test]
async fn edge_extrema_and_all_null_stamped_from_a_real_flush() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let clock = TestClock::new(BASE_NS);
    // Three declared columns: an I64 with edge values, a BOOL, and an I64 that
    // no record ever sets (all-null).
    declare_columns(
        store.as_ref(),
        vec![
            DeclaredTypedColumn {
                key: COL.to_string(),
                ty: DeclaredColumnType::I64,
            },
            DeclaredTypedColumn {
                key: BOOL_COL.to_string(),
                ty: DeclaredColumnType::Bool,
            },
            DeclaredTypedColumn {
                key: "NeverSet".to_string(),
                ty: DeclaredColumnType::I64,
            },
        ],
    )
    .await;

    let records = vec![
        record(
            BASE_NS,
            vec![
                (COL, AttrValue::I64(i64::MIN)),
                (BOOL_COL, AttrValue::Bool(false)),
            ],
        ),
        record(
            BASE_NS + 1,
            vec![(COL, AttrValue::I64(-1)), (BOOL_COL, AttrValue::Bool(true))],
        ),
        record(
            BASE_NS + 2,
            vec![
                (COL, AttrValue::I64(i64::MAX)),
                (BOOL_COL, AttrValue::Bool(false)),
            ],
        ),
    ];
    let sample_count = records.len() as u64;

    let router = LogIngestRouter::new(
        flush_on_first(),
        Arc::clone(&store),
        clock.clone(),
        Arc::new(PendingAckBudget::new(0)),
    );
    let receipt = router
        .write(
            tenant(),
            records,
            WriteMode::Strict,
            std::time::Duration::from_secs(5),
        )
        .await
        .expect("strict write flushes");
    router.shutdown().await;

    let commit = commit_record_for(store.as_ref(), &receipt.tokens[0]).await;
    let read = read_commit_record(&commit);
    assert!(read.dropped().is_empty(), "nothing dropped");

    use ravel_types::declared_stats::DeclaredStatValue;
    let ev = read.column(COL).expect("EventDate stamped");
    assert_eq!(ev.min(), Some(DeclaredStatValue::I64(i64::MIN)));
    assert_eq!(ev.max(), Some(DeclaredStatValue::I64(i64::MAX)));
    assert_eq!(ev.null_count(), 0);

    let refresh = read.column(BOOL_COL).expect("IsRefresh stamped");
    assert_eq!(refresh.min(), Some(DeclaredStatValue::Bool(false)));
    assert_eq!(refresh.max(), Some(DeclaredStatValue::Bool(true)));
    assert_eq!(refresh.null_count(), 0);

    // The declared column no record set: absent extrema, null_count == rows.
    let never = read
        .column("NeverSet")
        .expect("all-null column still stamped");
    assert_eq!(never.min(), None);
    assert_eq!(never.max(), None);
    assert_eq!(never.null_count(), sample_count);
}

/// Two flushes of one shard produce two commit records, each stamped from its
/// OWN buffer's figures, never a cumulative one.
#[tokio::test]
async fn two_flushes_stamp_from_their_own_buffers() {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let clock = TestClock::new(BASE_NS);
    declare_columns(store.as_ref(), i64_col_decl()).await;

    let router = LogIngestRouter::new(
        flush_on_first(),
        Arc::clone(&store),
        clock.clone(),
        Arc::new(PendingAckBudget::new(0)),
    );

    // First flush: EventDate in {10, 30}.
    let first = router
        .write(
            tenant(),
            vec![
                record(BASE_NS, vec![(COL, AttrValue::I64(10))]),
                record(BASE_NS + 1, vec![(COL, AttrValue::I64(30))]),
            ],
            WriteMode::Strict,
            std::time::Duration::from_secs(5),
        )
        .await
        .expect("first flush");
    // Second flush: EventDate in {100, 200}, disjoint from the first.
    let second = router
        .write(
            tenant(),
            vec![
                record(BASE_NS + 2, vec![(COL, AttrValue::I64(100))]),
                record(BASE_NS + 3, vec![(COL, AttrValue::I64(200))]),
            ],
            WriteMode::Strict,
            std::time::Duration::from_secs(5),
        )
        .await
        .expect("second flush");
    router.shutdown().await;

    use ravel_types::declared_stats::DeclaredStatValue;

    let c1 = commit_record_for(store.as_ref(), &first.tokens[0]).await;
    let s1 = read_commit_record(&c1);
    let ev1 = s1.column(COL).expect("first stamp");
    assert_eq!(ev1.min(), Some(DeclaredStatValue::I64(10)));
    assert_eq!(
        ev1.max(),
        Some(DeclaredStatValue::I64(30)),
        "not cumulative"
    );
    assert_eq!(c1.sample_count, 2);
    assert_eq!(ev1.null_count(), 0);
    assert_eq!(ev1.sum(), Some(40), "10 + 30, the first buffer only");
    assert_eq!(ev1.zero_count(), Some(0));

    let c2 = commit_record_for(store.as_ref(), &second.tokens[0]).await;
    let s2 = read_commit_record(&c2);
    let ev2 = s2.column(COL).expect("second stamp");
    assert_eq!(
        ev2.min(),
        Some(DeclaredStatValue::I64(100)),
        "second buffer only, the first buffer's 10 is gone"
    );
    assert_eq!(ev2.max(), Some(DeclaredStatValue::I64(200)));
    assert_eq!(c2.sample_count, 2);
    assert_eq!(
        ev2.sum(),
        Some(300),
        "100 + 200, the second buffer only, not 340"
    );
    assert_eq!(ev2.zero_count(), Some(0));

    // Two distinct data objects, one per flush.
    assert_ne!(
        c1.object_key, c2.object_key,
        "each flush wrote its own data object"
    );
    let objects = list_all(store.as_ref(), "t/").await.expect("list");
    assert!(
        objects.iter().any(|m| m.key == c1.object_key),
        "first flush's data object is durable"
    );
    assert!(
        objects.iter().any(|m| m.key == c2.object_key),
        "second flush's data object is durable"
    );
}

/// Write `records` through the real router, then answer
/// `MIN`/`MAX`/`COUNT` over `COL` from the resolved snapshot. Returns the
/// commit record of the single flush, the three answers, the plan text, and the
/// GETs the measured query window cost.
async fn stamped_min_max_count(
    records: Vec<NormalizedLogRecord>,
) -> (
    CommitRecord,
    (Option<i64>, Option<i64>, Option<i64>),
    String,
    u64,
) {
    let store = Arc::new(InstrumentedStore::new(MemoryStore::new()));
    let backend: Arc<dyn ObjectStoreBackend> = Arc::clone(&store) as Arc<dyn ObjectStoreBackend>;
    let clock = TestClock::new(BASE_NS);
    declare_columns(backend.as_ref(), i64_col_decl()).await;

    let router = LogIngestRouter::new(
        flush_on_first(),
        Arc::clone(&backend),
        clock.clone(),
        Arc::new(PendingAckBudget::new(0)),
    );
    let receipt = router
        .write(
            tenant(),
            records,
            WriteMode::Strict,
            std::time::Duration::from_secs(5),
        )
        .await
        .expect("strict write flushes");
    assert_eq!(receipt.tokens.len(), 1, "one object for one flush");
    router.shutdown().await;

    let commit = commit_record_for(backend.as_ref(), &receipt.tokens[0]).await;

    let catalog =
        Arc::new(Catalog::new(Arc::clone(&backend), CatalogConfig::default()).expect("catalog"));
    let snapshot = catalog
        .resolve(
            &tenant_hash(),
            Signal::Logs,
            TimeRange {
                start_ns: 0,
                end_ns: i64::MAX,
            },
            &[],
            BASE_NS + 1_000,
        )
        .await
        .expect("resolve logs snapshot");

    let provider = LogsTableProvider::new(
        snapshot,
        tenant_hash(),
        LogSegmentFetcher::new(Arc::clone(&backend)),
        PhaseAccounting::new(),
    )
    .with_declared_columns(vec![DeclaredColumn::new(COL, DeclaredType::I64)]);
    let ctx = logs_session(provider);

    let gets_before = store.metrics().snapshot().get.calls;
    let sql = format!(r#"SELECT MIN("{COL}"), MAX("{COL}"), COUNT("{COL}") FROM logs"#);
    let plan = ctx
        .sql(&sql)
        .await
        .expect("plan")
        .create_physical_plan()
        .await
        .expect("physical plan");
    let plan_text = displayable(plan.as_ref()).indent(true).to_string();
    let batches = collect(Arc::clone(&plan), ctx.task_ctx())
        .await
        .expect("collect");
    let gets = store.metrics().snapshot().get.calls - gets_before;

    let answers = (
        single_i64_value(&batches, 0),
        single_i64_value(&batches, 1),
        single_i64_value(&batches, 2),
    );
    (commit, answers, plan_text, gets)
}

/// Issue #1057, end to end: a declared column whose value lives on the stream's
/// RESOURCE attributes, set by no record, is the value every record reads. The
/// flush stamps it, and `MIN`/`MAX` answer with it off the stamp alone.
///
/// Prove-the-test: fold only the record's own attributes (drop the stream-level
/// fallback from `DeclaredStatAccum::build_stamps`) and the stamp becomes
/// `min == None, max == None, null_count == 3`, the affirmative all-NULL claim
/// issue #1057 is about. DataFusion's aggregate-statistics rule declines that
/// NULL min/max scalar, so `MIN`/`MAX` would still fall back to a scan and
/// answer correctly; only `COUNT` trusts the stamp outright and would answer
/// 0 against a true 3.
#[tokio::test]
async fn stream_level_declared_value_answers_min_max_end_to_end() {
    let records = (0..3)
        .map(|i| record_on(&[(COL, AttrValue::I64(7))], BASE_NS + i, vec![]))
        .collect::<Vec<_>>();

    let (commit, (min, max, count), plan_text, gets) = stamped_min_max_count(records).await;

    let read = read_commit_record(&commit);
    assert!(
        read.dropped().is_empty(),
        "the flush's own reader drops nothing it stamped"
    );
    assert_eq!(commit.sample_count, 3);
    let ev = read.column(COL).expect("EventDate stamped");
    assert_eq!(
        ev.min(),
        Some(ravel_types::declared_stats::DeclaredStatValue::I64(7)),
        "the resource attribute is the value all three rows read"
    );
    assert_eq!(
        ev.max(),
        Some(ravel_types::declared_stats::DeclaredStatValue::I64(7))
    );
    assert_eq!(
        ev.null_count(),
        0,
        "no row is NULL: the stream supplies the value"
    );

    assert_eq!(min, Some(7), "MIN answered from the stamp");
    assert_eq!(max, Some(7), "MAX answered from the stamp");
    assert_eq!(count, Some(3), "every row counts as non-NULL");
    assert!(
        !plan_text.contains("LogsScanExec"),
        "the scan is elided, which is what makes the answer exact:\n{plan_text}"
    );
    assert_eq!(gets, 0, "a statement answered from stamps reads no data");
}

/// The override half of the merged view, end to end: one record sets the
/// declared key itself, the other two read the stream's value. The extrema span
/// both.
///
/// Prove-the-test: count the stream-level value for every row instead of
/// `rows - overrides` and the answers stay `7`/`7`, losing the record's `2`.
#[tokio::test]
async fn record_override_of_a_stream_level_value_answers_end_to_end() {
    let stream_res = [(COL, AttrValue::I64(7))];
    let records = vec![
        record_on(&stream_res, BASE_NS, vec![]),
        record_on(&stream_res, BASE_NS + 1, vec![(COL, AttrValue::I64(2))]),
        record_on(&stream_res, BASE_NS + 2, vec![]),
    ];

    let (commit, (min, max, count), plan_text, gets) = stamped_min_max_count(records).await;

    let read = read_commit_record(&commit);
    assert!(read.dropped().is_empty(), "nothing dropped");
    assert_eq!(commit.sample_count, 3);
    let ev = read.column(COL).expect("EventDate stamped");
    assert_eq!(
        ev.min(),
        Some(ravel_types::declared_stats::DeclaredStatValue::I64(2)),
        "the record's own value wins for its row"
    );
    assert_eq!(
        ev.max(),
        Some(ravel_types::declared_stats::DeclaredStatValue::I64(7)),
        "the two rows that set nothing still read the stream's 7"
    );
    assert_eq!(ev.null_count(), 0);

    assert_eq!(min, Some(2), "MIN answered from the stamp");
    assert_eq!(max, Some(7), "MAX answered from the stamp");
    assert_eq!(count, Some(3));
    assert!(
        !plan_text.contains("LogsScanExec"),
        "the scan is elided:\n{plan_text}"
    );
    assert_eq!(gets, 0, "a statement answered from stamps reads no data");
}

/// Issue #1057 finding 1, end to end: a stream whose RESOURCE attributes carry
/// the declared column as a List (the shape `ravel_otlp::logs_normalize::
/// convert_attrs` produces from real OTLP input) and whose SCOPE attributes
/// carry it as a matching-typed I64 must answer from the scope value for the
/// rows that do not set the key themselves -- the List occurrence must not
/// shadow the scope occurrence behind it, exactly as the reader's decoder
/// (which never decodes a List entry at all) resolves it.
///
/// Prove-the-test: drop the `AttrValue::List(_) | AttrValue::Map(_)` skip from
/// `stream_state` (`crates/ravel-ingest/src/log_declared_stats.rs`) and this
/// answers `2, 2, 1` (the base's wrong answer, with a data scan needed to even
/// get COUNT right) instead of `2, 7, 3` with the scan elided and zero GETs.
#[tokio::test]
async fn list_resource_attribute_falls_back_to_scope_value_end_to_end() {
    let stream_res = [(COL, AttrValue::List(vec![AttrValue::I64(1)]))];
    let stream_scope = [(COL, AttrValue::I64(7))];
    let records = vec![
        record_on_scoped(
            &stream_res,
            &stream_scope,
            BASE_NS,
            vec![(COL, AttrValue::I64(2))],
        ),
        record_on_scoped(&stream_res, &stream_scope, BASE_NS + 1, vec![]),
        record_on_scoped(&stream_res, &stream_scope, BASE_NS + 2, vec![]),
    ];

    let (commit, (min, max, count), plan_text, gets) = stamped_min_max_count(records).await;

    let read = read_commit_record(&commit);
    assert!(
        read.dropped().is_empty(),
        "the flush's own reader drops nothing it stamped"
    );
    assert_eq!(commit.sample_count, 3);
    let ev = read.column(COL).expect("EventDate stamped");
    assert_eq!(
        ev.min(),
        Some(ravel_types::declared_stats::DeclaredStatValue::I64(2)),
        "the record's own value wins for its row"
    );
    assert_eq!(
        ev.max(),
        Some(ravel_types::declared_stats::DeclaredStatValue::I64(7)),
        "the two rows that set nothing read the scope's 7, not the List"
    );
    assert_eq!(ev.null_count(), 0);

    assert_eq!(min, Some(2), "MIN answered from the stamp");
    assert_eq!(max, Some(7), "MAX answered from the stamp");
    assert_eq!(count, Some(3), "every row counts as non-NULL");
    assert!(
        !plan_text.contains("LogsScanExec"),
        "the scan is elided:\n{plan_text}"
    );
    assert_eq!(gets, 0, "a statement answered from stamps reads no data");
}

/// The ADR-4628 producer cases, run end to end. Declared: `EventDate` (I64),
/// `IsRefresh` (BOOL) and `Total` (I64). The stream's resource set carries
/// `Total = i64::MAX` and `IsRefresh = false`.
///
/// | row | record attributes           | EventDate | IsRefresh  | Total         |
/// |-----|-----------------------------|-----------|------------|---------------|
/// | 1   | (none)                      | NULL      | false (fb) | i64::MAX (fb) |
/// | 2   | (none)                      | NULL      | false (fb) | i64::MAX (fb) |
/// | 3   | EventDate=0                 | 0         | false (fb) | i64::MAX (fb) |
/// | 4   | Total=-2, IsRefresh=true    | NULL      | true       | -2            |
/// | 5   | Total="x", EventDate=7      | 7         | false (fb) | NULL          |
const TOTAL_COL: &str = "Total";

fn aggregate_records() -> Vec<NormalizedLogRecord> {
    let res = [
        (TOTAL_COL, AttrValue::I64(i64::MAX)),
        (BOOL_COL, AttrValue::Bool(false)),
    ];
    vec![
        record_on(&res, BASE_NS, vec![]),
        record_on(&res, BASE_NS + 1, vec![]),
        record_on(&res, BASE_NS + 2, vec![(COL, AttrValue::I64(0))]),
        record_on(
            &res,
            BASE_NS + 3,
            vec![
                (TOTAL_COL, AttrValue::I64(-2)),
                (BOOL_COL, AttrValue::Bool(true)),
            ],
        ),
        record_on(
            &res,
            BASE_NS + 4,
            vec![
                (TOTAL_COL, AttrValue::Str("x".to_string())),
                (COL, AttrValue::I64(7)),
            ],
        ),
    ]
}

fn aggregate_decl() -> Vec<DeclaredTypedColumn> {
    vec![
        DeclaredTypedColumn {
            key: COL.to_string(),
            ty: DeclaredColumnType::I64,
        },
        DeclaredTypedColumn {
            key: BOOL_COL.to_string(),
            ty: DeclaredColumnType::Bool,
        },
        DeclaredTypedColumn {
            key: TOTAL_COL.to_string(),
            ty: DeclaredColumnType::I64,
        },
    ]
}

/// Which `LogIngestRouter` entry a flush is driven through: the row write the
/// OTLP path uses, or `write_columnar`, the bulk loader's entry.
#[derive(Clone, Copy, Debug)]
enum WritePath {
    Rows,
    Columnar,
}

/// Flush [`aggregate_records`] once through `path` under `config` and return
/// the commit record the flush published.
async fn flush_aggregate_records(config: IngestConfig, path: WritePath) -> CommitRecord {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let token = flush_aggregate_records_into(&store, config, path).await;
    let commit = commit_record_for(store.as_ref(), &token).await;
    assert_eq!(commit.sample_count, 5, "{path:?}");
    commit
}

/// Flush [`aggregate_records`] once through `path` under `config` into
/// `store` and return the flush's commit token.
async fn flush_aggregate_records_into(
    store: &Arc<dyn ObjectStoreBackend>,
    config: IngestConfig,
    path: WritePath,
) -> CommitToken {
    let clock = TestClock::new(BASE_NS);
    declare_columns(store.as_ref(), aggregate_decl()).await;
    let router = LogIngestRouter::new(
        config,
        Arc::clone(store),
        clock.clone(),
        Arc::new(PendingAckBudget::new(0)),
    );
    let records = aggregate_records();
    let receipt = match path {
        WritePath::Rows => {
            router
                .write(
                    tenant(),
                    records,
                    WriteMode::Strict,
                    std::time::Duration::from_secs(5),
                )
                .await
        }
        WritePath::Columnar => {
            let rows: Vec<ravel_logseg::LogRecord> = records
                .iter()
                .map(|r| ravel_logseg::LogRecord {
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
            router
                .write_columnar(
                    tenant(),
                    ravel_logseg::ColumnarLogBatch::from_records(&rows),
                    WriteMode::Strict,
                    std::time::Duration::from_secs(5),
                )
                .await
        }
    }
    .expect("strict write flushes");
    router.shutdown().await;
    assert_eq!(receipt.tokens.len(), 1, "{path:?}: one flush");
    receipt.tokens[0].clone()
}

fn raw_entry<'a>(
    commit: &'a CommitRecord,
    name: &str,
) -> &'a ravel_proto::commit::v1::DeclaredColumnMinMax {
    let mut matching = commit
        .declared_column_stats
        .iter()
        .filter(|e| e.name == name);
    let entry = matching.next().expect("raw entry present");
    assert!(matching.next().is_none(), "{name}: exactly one raw entry");
    entry
}

/// ADR-4628 test 8, producer half, through the real flush on both write
/// paths: the raw I64 commit-record entries carry field 6 or 7 and field 8
/// with the figures [`aggregate_records`] states, the BOOL entry carries its
/// min, max and null count and neither a sum nor a zero count (ADR-4628, BOOL
/// zero count amendment), the reader keeps every entry, and the drop metric
/// does not move. Against the opt-out run on the same rows, the BOOL entry is
/// identical and each I64 entry differs only by its sum and zero count.
#[tokio::test]
async fn flush_stamps_sum_and_zero_count_on_both_write_paths() {
    use ravel_commit::declared_stats::{StatCarrier, declared_stat_drops_observed};
    use ravel_types::declared_stats::DeclaredStatValue;
    let drops_before = declared_stat_drops_observed(StatCarrier::CommitRecord);
    // Three fallback rows of i64::MAX and the record's -2: past i64::MAX.
    let total_sum: i128 = 3 * i128::from(i64::MAX) - 2;

    for path in [WritePath::Rows, WritePath::Columnar] {
        let commit = flush_aggregate_records(flush_on_first(), path).await;

        let ev = raw_entry(&commit, COL);
        assert_eq!(ev.sum, Some(7), "{path:?}: 0 + 7 fits i64, field 6");
        assert!(ev.sum_wide.is_empty(), "{path:?}: no field 7 beside 6");
        assert_eq!(ev.zero_count, Some(1), "{path:?}: row 3");
        assert_eq!(ev.null_count, 3, "{path:?}");

        let total = raw_entry(&commit, TOTAL_COL);
        assert_eq!(total.sum, None, "{path:?}: past i64, no field 6");
        assert_eq!(
            total.sum_wide,
            total_sum.to_le_bytes().to_vec(),
            "{path:?}: field 7 holds 3 * i64::MAX - 2"
        );
        assert_eq!(total.zero_count, Some(0), "{path:?}");
        assert_eq!(total.null_count, 1, "{path:?}: row 5's Str");

        let refresh = raw_entry(&commit, BOOL_COL);
        assert_eq!(refresh.sum, None, "{path:?}: BOOL carries no sum");
        assert!(refresh.sum_wide.is_empty(), "{path:?}");
        // Four rows read false; the stamp states none of them.
        assert_eq!(
            refresh.zero_count, None,
            "{path:?}: BOOL carries no zero count"
        );
        assert_eq!(refresh.null_count, 0, "{path:?}");

        let read = read_commit_record(&commit);
        assert!(read.dropped().is_empty(), "{path:?}: reader drops nothing");
        assert_eq!(read.column(COL).expect("EventDate").sum(), Some(7));
        assert_eq!(read.column(COL).expect("EventDate").zero_count(), Some(1));
        assert_eq!(
            read.column(TOTAL_COL).expect("Total").sum(),
            Some(total_sum)
        );
        assert_eq!(read.column(TOTAL_COL).expect("Total").zero_count(), Some(0));
        let flag = read.column(BOOL_COL).expect("IsRefresh stamped");
        assert_eq!(flag.min(), Some(DeclaredStatValue::Bool(false)), "{path:?}");
        assert_eq!(flag.max(), Some(DeclaredStatValue::Bool(true)), "{path:?}");
        assert_eq!(flag.null_count(), 0, "{path:?}");
        assert_eq!(flag.sum(), None, "{path:?}");
        assert_eq!(flag.zero_count(), None, "{path:?}: IsRefresh zero count");

        let withheld = flush_aggregate_records(
            IngestConfig {
                emit_declared_stat_aggregates: false,
                ..flush_on_first()
            },
            path,
        )
        .await;
        assert_eq!(
            refresh,
            raw_entry(&withheld, BOOL_COL),
            "{path:?}: the BOOL entry equals its opt-out twin"
        );
        for name in [COL, TOTAL_COL] {
            let mut stripped = raw_entry(&commit, name).clone();
            assert!(
                stripped.zero_count.is_some(),
                "{path:?}: {name} has a zero count to strip"
            );
            stripped.sum = None;
            stripped.sum_wide.clear();
            stripped.zero_count = None;
            assert_eq!(
                &stripped,
                raw_entry(&withheld, name),
                "{path:?}: {name} differs from its opt-out twin only by sum and zero count"
            );
        }
    }
    assert_eq!(
        declared_stat_drops_observed(StatCarrier::CommitRecord),
        drops_before,
        "no stamp a flush wrote was dropped"
    );
}

/// ADR-4628 test 12, producer half: with `emit_declared_stat_aggregates`
/// false, the same rows through the same paths give entries with no sum and
/// no zero count, and min, max and null count equal to the emitting run's.
#[tokio::test]
async fn opt_out_flush_writes_no_sum_or_zero_count() {
    use ravel_commit::declared_stats::{StatCarrier, declared_stat_drops_observed};
    let drops_before = declared_stat_drops_observed(StatCarrier::CommitRecord);
    for path in [WritePath::Rows, WritePath::Columnar] {
        let emitted = flush_aggregate_records(flush_on_first(), path).await;
        let withheld = flush_aggregate_records(
            IngestConfig {
                emit_declared_stat_aggregates: false,
                ..flush_on_first()
            },
            path,
        )
        .await;
        assert_eq!(withheld.declared_column_stats.len(), 3, "{path:?}");
        for entry in &withheld.declared_column_stats {
            let name = &entry.name;
            assert_eq!(entry.sum, None, "{path:?}: {name} sum");
            assert!(entry.sum_wide.is_empty(), "{path:?}: {name} sum_wide");
            assert_eq!(entry.zero_count, None, "{path:?}: {name} zero_count");
            let on = raw_entry(&emitted, name);
            assert_eq!(entry.min, on.min, "{path:?}: {name} min");
            assert_eq!(entry.max, on.max, "{path:?}: {name} max");
            assert_eq!(entry.null_count, on.null_count, "{path:?}: {name} nulls");
        }
        assert!(read_commit_record(&withheld).dropped().is_empty());
    }
    assert_eq!(
        declared_stat_drops_observed(StatCarrier::CommitRecord),
        drops_before
    );
}

/// The zero count the 0.37.0 flush wrote on [`aggregate_records`]'s BOOL
/// column: four of its five non-null rows read false.
const V0_37_BOOL_ZERO_COUNT: u64 = 4;

/// ADR-4628, BOOL zero count amendment: the flush no longer writes field 8 on
/// a BOOL entry, but a record 0.37.0 wrote keeps it, so the reader and the
/// carriage still serve it. A real flush's commit record is rewritten in place
/// with the BOOL zero count 0.37.0 stated; the reader keeps the entry with
/// that count and drops nothing, and the unfolded snapshot resolves a
/// segment whose BOOL stamp still carries it.
#[tokio::test]
async fn bool_zero_count_written_by_0_37_still_decodes_and_carries() {
    use ravel_commit::declared_stats::{StatCarrier, declared_stat_drops_observed};
    use ravel_object_store::PutOptions;
    use ravel_types::declared_stats::DeclaredStatValue;

    let drops_before = declared_stat_drops_observed(StatCarrier::CommitRecord);
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    let token = flush_aggregate_records_into(&store, flush_on_first(), WritePath::Columnar).await;
    let commit_key =
        keys::commit_key_for_token(&tenant_hash(), Signal::Logs, &token).expect("commit key");

    let mut commit = commit_record_for(store.as_ref(), &token).await;
    let entry = commit
        .declared_column_stats
        .iter_mut()
        .find(|e| e.name == BOOL_COL)
        .expect("IsRefresh entry");
    assert_eq!(entry.zero_count, None, "this build writes no BOOL field 8");
    entry.zero_count = Some(V0_37_BOOL_ZERO_COUNT);
    store
        .put(&commit_key, record::encode(&commit), PutOptions::default())
        .await
        .expect("replace the commit record with its 0.37.0 shape");

    let stored = commit_record_for(store.as_ref(), &token).await;
    assert_eq!(
        raw_entry(&stored, BOOL_COL).zero_count,
        Some(V0_37_BOOL_ZERO_COUNT),
        "the stored record carries field 8 on its BOOL entry"
    );
    let read = read_commit_record(&stored);
    assert!(read.dropped().is_empty(), "the reader drops nothing");
    assert_eq!(read.covered().len(), 3, "every entry kept");
    let flag = read.column(BOOL_COL).expect("IsRefresh kept");
    assert_eq!(flag.min(), Some(DeclaredStatValue::Bool(false)));
    assert_eq!(flag.max(), Some(DeclaredStatValue::Bool(true)));
    assert_eq!(flag.null_count(), 0);
    assert_eq!(flag.zero_count(), Some(V0_37_BOOL_ZERO_COUNT));

    let catalog =
        Arc::new(Catalog::new(Arc::clone(&store), CatalogConfig::default()).expect("catalog"));
    let snapshot = catalog
        .resolve(
            &tenant_hash(),
            Signal::Logs,
            TimeRange {
                start_ns: 0,
                end_ns: i64::MAX,
            },
            &[],
            BASE_NS + 1_000,
        )
        .await
        .expect("resolve logs snapshot");
    assert_eq!(snapshot.segments.len(), 1, "one flushed segment");
    let carried = snapshot.segments[0]
        .declared_column_stats
        .column(BOOL_COL)
        .expect("IsRefresh carried onto the segment");
    assert_eq!(carried, flag, "the resolved stamp equals the decoded one");
    assert_eq!(carried.zero_count(), Some(V0_37_BOOL_ZERO_COUNT));

    assert_eq!(
        declared_stat_drops_observed(StatCarrier::CommitRecord),
        drops_before,
        "no BOOL zero count written by 0.37.0 is dropped"
    );
}
