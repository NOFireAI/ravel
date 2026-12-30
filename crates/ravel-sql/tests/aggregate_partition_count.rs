//! ADR-1195, aggregate partition amendment (issue #5398): an exact-typed
//! aggregate statement over `logs` plans at the count its caller passes, and
//! every other statement at `sql_partition_count`.
//!
//! The rule's reading of each statement shape is pinned beside the classifier
//! in `src/aggregate_partitions.rs`. These tests drive the executor over real
//! RLOG objects: which counts reach the physical plan, the stats and the I/O
//! shape, that a spill retry keeps the first attempt's count, and that the two
//! counts give the same bits.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::Arc;
use std::time::Duration;

use datafusion::arrow::util::display::array_value_to_string;
use datafusion::physical_plan::displayable;
use ravel_catalog::{Catalog, CatalogConfig};
use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{keys, publish, record};
use ravel_logseg::writer::ObjectIdentity;
use ravel_logseg::{LogRecord, RlogConfig, RlogWriter, stream_attrs_bytes};
use ravel_memory::MemoryBudget;
use ravel_object_store::memory::MemoryStore;
use ravel_object_store::{ObjectStoreBackend, PutOptions};
use ravel_query::{EngineConfig, LogSegmentFetcher, SegmentFetcher};
use ravel_sql::{
    DeclaredColumn, DeclaredType, LiveAccounting, ParquetPlan, PartitionOutcome, PinnedPlanInputs,
    SpanSegmentFetcher, SpillConfig, SqlCapabilities, SqlConfig, SqlExecutor, SqlOutcome,
    SqlRequest, StaticDeclaredColumns, TargetSignal,
};
use ravel_types::accounting::QueryAccounting;
use ravel_types::logstream::AttrValue;
use ravel_types::{Signal, TenantId, TimeRange};
use uuid::Uuid;

/// `sql_partition_count` of every executor here.
const BASE: usize = 4;
/// The aggregate count the raised runs pass.
const AGGREGATE: usize = 12;
/// RLOG objects in the fixture: enough that a scan of `BASE` partitions reads
/// them in more batches than one of `AGGREGATE`.
const OBJECTS: i64 = 12;
const ROWS_PER_OBJECT: i64 = 400;
/// Distinct `gid` values, each spread over every object.
const GROUPS: i64 = 50;
/// Every row's `n`: one group's sum of them is past 2^53, where a float
/// accumulator would round.
const BIG: i64 = 1_000_000_000_000_001;

const GROUPED_SQL: &str = "SELECT gid, count(*) AS c, sum(n) AS s, min(ts) AS lo, max(ts) AS hi \
                           FROM logs GROUP BY gid";
const COUNT_SQL: &str = "SELECT count(*) AS c FROM logs WHERE gid > 10";
const TOPK_SQL: &str = "SELECT ts, gid FROM logs ORDER BY ts DESC LIMIT 100";
/// Spill-eligible, with a hash table wide enough to be refused first.
const SPILL_SQL: &str = "SELECT ts, gid, count(*) AS c FROM logs GROUP BY ts, gid \
                         ORDER BY c DESC, ts, gid LIMIT 10";

fn tenant() -> TenantId {
    TenantId::new("aggregate-partitions-5398".to_string())
}

fn log_record(ts: i64) -> LogRecord {
    let resource = vec![(
        "service.name".to_string(),
        AttrValue::Str("api".to_string()),
    )];
    LogRecord {
        stream_id: ravel_types::logstream::log_stream_id(&resource, "scope", "1.0", &[]),
        stream_attrs: stream_attrs_bytes(&resource, "scope", "1.0", &[]),
        ts_ns: ts,
        observed_ts_ns: ts,
        severity_num: 9,
        severity_text: "INFO".into(),
        body: "req".into(),
        trace_id: None,
        span_id: None,
        flags: 0,
        attrs: vec![
            ("gid".to_string(), AttrValue::I64(ts % GROUPS)),
            ("n".to_string(), AttrValue::I64(BIG + ts)),
        ],
    }
}

/// Write object `seq` of `rows` records and publish its commit record.
async fn publish_object(store: &dyn ObjectStoreBackend, seq: i64, rows: i64) {
    let writer_seq = u64::try_from(seq).expect("nonnegative") + 1;
    let mut writer = RlogWriter::new(
        RlogConfig::default(),
        ObjectIdentity {
            tenant_hash: tenant().hash().0,
            shard: 0,
            writer_id: [5u8; 16],
            writer_epoch: 1,
            writer_seq,
        },
    );
    let (min, max) = (seq * rows + 1, (seq + 1) * rows);
    for ts in min..=max {
        writer.push(log_record(ts)).expect("push record");
    }
    let bytes = writer.finish().expect("finish rlog");
    let rec = record::build(NewCommitRecord {
        tenant_hash: tenant().hash(),
        signal: Signal::Logs,
        shard: 0,
        writer_id: Uuid::from_u128(5398),
        writer_epoch: 1,
        writer_seq,
        object_size: bytes.len() as u64,
        content_hash: [9u8; 32],
        sample_count: u64::try_from(rows).expect("nonnegative"),
        series_count: 1,
        min_event_ts_ns: min,
        max_event_ts_ns: max,
        min_ingest_ts_ns: min,
        max_ingest_ts_ns: max,
        segment_format_version: u32::from(ravel_logseg::footer::VERSION),
        created_unix_ns: 10,
        ingest_hour_bucket: 0,
    })
    .expect("valid logs commit record");
    let data_key = keys::reconstruct_data_key(&rec).expect("logs data key");
    store
        .put(&data_key, bytes::Bytes::from(bytes), PutOptions::default())
        .await
        .expect("put rlog object");
    publish::publish(store, &rec, &RetryPolicy::default())
        .await
        .expect("publish logs commit record");
}

async fn store_of(rows_per_object: i64) -> Arc<dyn ObjectStoreBackend> {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    for seq in 0..OBJECTS {
        publish_object(store.as_ref(), seq, rows_per_object).await;
    }
    store
}

/// `sql_partition_count` at [`BASE`] and the carried aggregate count at
/// [`AGGREGATE`], which no entry point applies unless its caller passes it.
fn config() -> SqlConfig {
    SqlConfig {
        engine: EngineConfig {
            sql_partition_count: Some(BASE),
            ..EngineConfig::default()
        },
        aggregate_partition_count: Some(AGGREGATE),
        ..SqlConfig::default()
    }
}

fn executor_over(store: &Arc<dyn ObjectStoreBackend>, config: SqlConfig) -> SqlExecutor {
    let catalog =
        Arc::new(Catalog::new(Arc::clone(store), CatalogConfig::default()).expect("catalog"));
    SqlExecutor::new(
        catalog,
        SegmentFetcher::new(Arc::clone(store)),
        LogSegmentFetcher::new(Arc::clone(store)),
        SpanSegmentFetcher::new(Arc::clone(store)),
        config,
        1 << 40,
    )
    .with_declared_column_source(Arc::new(StaticDeclaredColumns::new(vec![
        DeclaredColumn::new("gid", DeclaredType::I64),
        DeclaredColumn::new("n", DeclaredType::I64),
    ])))
}

async fn executor() -> SqlExecutor {
    executor_over(&store_of(ROWS_PER_OBJECT).await, config())
}

fn request(sql: &str) -> SqlRequest {
    SqlRequest {
        sql: sql.to_string(),
        window: TimeRange {
            start_ns: 0,
            end_ns: i64::MAX,
        },
        window_defaulted: false,
        min_tokens: Vec::new(),
        now_ns: 1_000_000,
        deadline: Duration::from_secs(120),
        row_window: false,
        max_rows: None,
        budgets: None,
    }
}

async fn run(executor: &SqlExecutor, sql: &str, aggregate: Option<usize>) -> SqlOutcome {
    let req = request(sql);
    executor
        .execute_accounted_aggregate(
            tenant().hash(),
            SqlCapabilities::default(),
            &req,
            req.now_ns,
            aggregate,
            &LiveAccounting::new(),
        )
        .await
        .expect("the statement answers")
}

async fn explain(executor: &SqlExecutor, sql: &str, aggregate: Option<usize>) -> String {
    executor
        .explain_accounted_aggregate(
            tenant().hash(),
            &request(sql),
            aggregate,
            &QueryAccounting::new(),
        )
        .await
        .expect("the statement explains")
        .plan_text
}

fn rows(outcome: &SqlOutcome) -> Vec<String> {
    let mut out = Vec::new();
    for batch in outcome.output.batches() {
        for row in 0..batch.num_rows() {
            let cells: Vec<String> = batch
                .columns()
                .iter()
                .map(|column| array_value_to_string(column, row).expect("renderable"))
                .collect();
            out.push(cells.join("|"));
        }
    }
    out
}

fn sorted_rows(outcome: &SqlOutcome) -> Vec<String> {
    let mut out = rows(outcome);
    out.sort();
    out
}

fn planned(outcome: &SqlOutcome) -> (usize, PartitionOutcome) {
    let partitions = outcome.stats.partitions;
    (partitions.planned, partitions.outcome)
}

/// The partition count each `LogsScanExec` of `plan` declares, and the target
/// count of each hash exchange.
fn counts_in(plan: &str) -> (Vec<usize>, Vec<usize>) {
    let leading = |text: &str| -> usize {
        text.chars()
            .take_while(char::is_ascii_digit)
            .collect::<String>()
            .parse()
            .expect("a count")
    };
    let mut scans = Vec::new();
    let mut exchanges = Vec::new();
    for line in plan.lines() {
        if let Some((_, rest)) = line.split_once("LogsScanExec: partitions=") {
            scans.push(leading(rest));
        }
        if let Some((_, rest)) = line.split_once("partitioning=Hash([") {
            let (_, count) = rest.split_once("], ").expect("a hash exchange's count");
            exchanges.push(leading(count));
        }
    }
    (scans, exchanges)
}

/// A raised statement plans its logs scan and its hash exchange at the
/// aggregate count; a held one, and any statement whose caller passes no
/// aggregate count, plans at `sql_partition_count`.
#[tokio::test]
async fn a_raised_statement_plans_its_scan_and_its_exchange_at_the_aggregate_count() {
    // The floor under the final exchange would widen it past `BASE` whatever
    // count the statement plans at.
    let executor = executor_over(
        &store_of(ROWS_PER_OBJECT).await,
        SqlConfig {
            first_attempt_min_partitions: 0,
            ..config()
        },
    );

    let raised = explain(&executor, GROUPED_SQL, Some(AGGREGATE)).await;
    assert_eq!(
        counts_in(&raised),
        (vec![AGGREGATE], vec![AGGREGATE]),
        "{raised}"
    );

    let unasked = explain(&executor, GROUPED_SQL, None).await;
    assert_eq!(counts_in(&unasked), (vec![BASE], vec![BASE]), "{unasked}");

    let held = explain(&executor, TOPK_SQL, Some(AGGREGATE)).await;
    assert_eq!(counts_in(&held), (vec![BASE], vec![]), "{held}");
    assert_eq!(held, explain(&executor, TOPK_SQL, None).await);
}

/// A constant key ahead of a grouped `ts` leaves the scan confirming a TopK on
/// `ts`, so each of these statements plans at `sql_partition_count`.
#[tokio::test]
async fn a_topk_behind_a_constant_sort_key_keeps_the_base_count() {
    let executor = executor().await;
    for sql in [
        "SELECT severity_num, ts, count(*) FROM logs WHERE severity_num = 9 \
         GROUP BY severity_num, ts ORDER BY severity_num, ts DESC LIMIT 100",
        "SELECT 'x' AS s, ts, count(*) FROM logs WHERE severity_num = 9 \
         GROUP BY s, ts ORDER BY s, ts DESC LIMIT 100",
        "SELECT severity_num, ts, count(*) FROM logs WHERE severity_num BETWEEN 9 AND 9 \
         GROUP BY severity_num, ts ORDER BY severity_num, ts DESC LIMIT 100",
        "SELECT severity_num, ts, count(*) FROM logs WHERE severity_num + 1 = 10 \
         GROUP BY severity_num, ts ORDER BY severity_num, ts DESC LIMIT 100",
        "SELECT ts, count(*) FROM logs GROUP BY ts HAVING count(*) = 1 \
         ORDER BY count(*), ts DESC LIMIT 100",
    ] {
        let plan = explain(&executor, sql, Some(AGGREGATE)).await;
        assert!(plan.contains("topk_threshold=ts DESC"), "{sql}\n{plan}");
        assert_eq!(counts_in(&plan).0, vec![BASE], "{sql}\n{plan}");
    }
}

/// The stats of an answered statement carry the count it planned at and the
/// rule's outcome. Equal counts change no plan and still report the outcome,
/// and the entry point that passes no count ignores the configured one.
#[tokio::test]
async fn an_answered_statement_reports_its_count_and_outcome() {
    let executor = executor().await;
    for (sql, aggregate, expected) in [
        (
            COUNT_SQL,
            Some(AGGREGATE),
            (AGGREGATE, PartitionOutcome::Aggregate),
        ),
        (COUNT_SQL, Some(BASE), (BASE, PartitionOutcome::Aggregate)),
        (COUNT_SQL, None, (BASE, PartitionOutcome::Aggregate)),
        (TOPK_SQL, Some(AGGREGATE), (BASE, PartitionOutcome::Held)),
        (TOPK_SQL, Some(BASE), (BASE, PartitionOutcome::Held)),
    ] {
        let outcome = run(&executor, sql, aggregate).await;
        assert_eq!(planned(&outcome), expected, "{sql} at {aggregate:?}");
    }
    assert_eq!(
        explain(&executor, COUNT_SQL, Some(BASE)).await,
        explain(&executor, COUNT_SQL, None).await,
        "equal counts plan the same"
    );

    let shared = executor
        .execute(tenant().hash(), &request(COUNT_SQL))
        .await
        .expect("the statement answers");
    assert_eq!(planned(&shared), (BASE, PartitionOutcome::Aggregate));
}

/// The classification needs the analyzed plan, which a deployment with
/// parallel final aggregation off and no spill does not otherwise build.
#[tokio::test]
async fn the_rule_applies_with_parallel_final_aggregation_off() {
    let executor = executor_over(
        &store_of(ROWS_PER_OBJECT).await,
        SqlConfig {
            parallel_final_aggregation: false,
            ..config()
        },
    )
    .with_declared_column_source(Arc::new(StaticDeclaredColumns::new(Vec::new())));
    let outcome = run(&executor, "SELECT count(*) FROM logs", Some(AGGREGATE)).await;
    assert_eq!(planned(&outcome), (AGGREGATE, PartitionOutcome::Aggregate));
}

/// The pinned entry point Flight SQL plans through keeps
/// `sql_partition_count` for an aggregate statement, with the aggregate count
/// configured on the executor. The aggregate variant, which `ravel-cli sql
/// explain --analyze` plans through, raises it.
#[tokio::test]
async fn the_pinned_path_raises_only_through_its_aggregate_variant() {
    let executor = executor().await;
    let accounting = QueryAccounting::new();
    let declared = executor
        .resolve_declared_columns(tenant().hash(), 1_000_000)
        .await;
    let (snapshot, _) = executor
        .resolve_snapshot(tenant().hash(), &request(GROUPED_SQL), &accounting)
        .await
        .expect("snapshot resolves");
    let pinned = executor
        .plan_pinned(
            tenant().hash(),
            snapshot.clone(),
            GROUPED_SQL,
            &accounting,
            &declared,
        )
        .await
        .expect("plans");
    assert_eq!(pinned.partitions().planned, BASE);
    let plan = pinned.create_physical_plan().await.expect("physical plan");
    let text = displayable(plan.as_ref()).indent(false).to_string();
    assert_eq!(counts_in(&text).0, vec![BASE], "{text}");

    let raised = executor
        .plan_pinned_lanes_aggregate(
            tenant().hash(),
            vec![(TargetSignal::Logs, snapshot)],
            GROUPED_SQL,
            &accounting,
            PinnedPlanInputs {
                declared,
                parquet: ParquetPlan::Unresolved,
                budgets: None,
            },
            Some(AGGREGATE),
        )
        .await
        .expect("plans");
    assert_eq!(raised.partitions().planned, AGGREGATE);
    let plan = raised.create_physical_plan().await.expect("physical plan");
    let text = displayable(plan.as_ref()).indent(false).to_string();
    assert_eq!(counts_in(&text).0, vec![AGGREGATE], "{text}");
}

/// The I/O shape divides the scan's objects by the count the statement planned
/// at: a raised statement reports what an executor whose
/// `sql_partition_count` is the aggregate count reports, and a held one what it
/// reports without the rule.
#[tokio::test]
async fn the_io_shape_fans_out_at_the_count_the_statement_planned_at() {
    let store = store_of(ROWS_PER_OBJECT).await;
    let subject = executor_over(&store, config());
    let mut wide = config();
    wide.engine.sql_partition_count = Some(AGGREGATE);
    let wide = executor_over(&store, wide);

    let raised = run(&subject, COUNT_SQL, Some(AGGREGATE)).await;
    let base = run(&subject, COUNT_SQL, None).await;
    let control = run(&wide, COUNT_SQL, None).await;
    assert_eq!(raised.io_shape, control.io_shape);
    assert!(
        raised.io_shape.service_batches < base.io_shape.service_batches,
        "{OBJECTS} objects take fewer batches at {AGGREGATE} than at {BASE}: {:?} and {:?}",
        raised.io_shape,
        base.io_shape
    );

    let held = run(&subject, TOPK_SQL, Some(AGGREGATE)).await;
    let held_base = run(&subject, TOPK_SQL, None).await;
    assert_eq!(held.io_shape, held_base.io_shape);
}

/// An exact-typed `GROUP BY` returns the same rows at the two counts, an
/// integer sum past 2^53 included. Several runs at the raised count, so a
/// merge-order dependence has a chance to show.
#[tokio::test]
async fn an_exact_typed_group_by_is_bit_identical_at_the_two_counts() {
    let executor = executor().await;
    let base = run(&executor, GROUPED_SQL, None).await;
    assert_eq!(planned(&base).0, BASE);
    let expected = sorted_rows(&base);

    let per_group = OBJECTS * ROWS_PER_OBJECT / GROUPS;
    let mut computed: Vec<String> = (0..GROUPS)
        .map(|gid| {
            let times: i64 = (1..=OBJECTS * ROWS_PER_OBJECT)
                .filter(|ts| ts % GROUPS == gid)
                .sum();
            let sum = per_group * BIG + times;
            assert!(sum > 1 << 53);
            format!("{gid}|{per_group}|{sum}")
        })
        .collect();
    computed.sort();
    let mut keys_and_sums: Vec<String> = expected
        .iter()
        .map(|row| row.split('|').take(3).collect::<Vec<_>>().join("|"))
        .collect();
    keys_and_sums.sort();
    assert_eq!(keys_and_sums, computed);

    for attempt in 0..5 {
        let raised = run(&executor, GROUPED_SQL, Some(AGGREGATE)).await;
        assert_eq!(planned(&raised), (AGGREGATE, PartitionOutcome::Aggregate));
        assert_eq!(sorted_rows(&raised), expected, "run {attempt}");
    }
}

/// A raised statement's spill retry plans at the count its first attempt
/// planned at. The stats hold the last attempt's figures, so the count here is
/// the retry's own.
#[tokio::test]
async fn a_spill_retry_plans_at_the_first_attempts_count() {
    let scratch = tempfile::tempdir().expect("scratch root");
    let store = store_of(4_000).await;
    let subject = |process: MemoryBudget| {
        executor_over(
            &store,
            SqlConfig {
                spill: Some(SpillConfig {
                    dir: scratch.path().to_path_buf(),
                    max_bytes: 512 * 1024 * 1024,
                    merge_fan_in: ravel_sql::DEFAULT_SPILL_MERGE_FAN_IN,
                }),
                ..config()
            },
        )
        .with_process_memory_budget(Arc::new(process))
    };
    let unlimited = run(
        &subject(MemoryBudget::unlimited()),
        SPILL_SQL,
        Some(AGGREGATE),
    )
    .await;
    assert_eq!(unlimited.stats.spill_retries, 0);
    let peak = unlimited.accounting.peak_intermediate_bytes;

    let req = request(SPILL_SQL);
    let mut tried = Vec::new();
    for tenths in [9u64, 8, 7, 6, 5, 4, 3] {
        let executor = subject(MemoryBudget::new(peak * tenths / 10));
        let outcome = executor
            .execute_accounted_aggregate(
                tenant().hash(),
                SqlCapabilities::default(),
                &req,
                req.now_ns,
                Some(AGGREGATE),
                &LiveAccounting::new(),
            )
            .await;
        match outcome {
            Ok(outcome) if outcome.stats.spill_retries == 1 => {
                assert_eq!(planned(&outcome), (AGGREGATE, PartitionOutcome::Aggregate));
                assert_eq!(rows(&outcome), rows(&unlimited));
                return;
            }
            Ok(_) => tried.push(format!("{tenths} tenths: answered first")),
            Err(e) => tried.push(format!("{tenths} tenths: {e}")),
        }
    }
    panic!(
        "no budget under the unlimited peak of {peak} bytes was answered on a spill retry:\n{}",
        tried.join("\n")
    );
}
