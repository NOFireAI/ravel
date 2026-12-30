//! `ravel-cli sql explain` (ADR-2867 change 7 item 3, issue #2881), driven
//! through the library entry point `main.rs` dispatches to, against logs
//! loaded by the real `load --parquet` path into a shared `MemoryStore`.

#![cfg(feature = "sql-explain")]
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{ArrayRef, Float64Array, Int64Array, StringArray};
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;

use ravel_catalog::{Catalog, CatalogConfig};
use ravel_cli::load;
use ravel_cli::sql_explain::{self, ExplainOptions, UNAUDITED_REQUIRED};
use ravel_cli::store::{StoreKind, StoreSelection};
use ravel_ingest::Clock;
use ravel_object_store::ObjectStoreBackend;
use ravel_object_store::fault::{
    FaultKind, FaultPlan, FaultStore, Occurrence, Op, Rule, ScriptedFault,
};
use ravel_object_store::memory::MemoryStore;
use ravel_query::{EngineConfigError, LogSegmentFetcher, SegmentFetcher};
use ravel_sql::{
    SpanSegmentFetcher, SqlConfig, SqlError, SqlExecutor, SqlRequest, ValidationError,
};
use ravel_types::{TenantId, TimeRange};

const CLOCK_NS: i64 = 1_700_000_000_000_000_000; // 2023-11-14T22:13:20Z
const NOW_NS: i64 = CLOCK_NS + 1_000;
const TENANT: &str = "sql-explain-2881";

/// Ten records over four bodies: `a` four times, `b` three, `c` two, `d`
/// once. Grouping by body gives four rows; keeping groups of more than one
/// gives three.
const BODIES: [&str; 10] = ["a", "b", "c", "a", "b", "a", "d", "c", "b", "a"];
const GROUPED: &str = "SELECT body, count(*) AS n FROM logs GROUP BY body";
const GROUPED_ROWS: usize = 4;
/// A single-partition final aggregate (`avg` is not exact-typed) fanned back
/// out to the session's partitions for the `HAVING` filter, the shape the
/// `CompactSlices` rule compacts (crates/ravel-sql/tests/compact_slices.rs).
const HAVING: &str = "SELECT body, count(*) AS n, min(CAST(ts AS VARCHAR)) AS s, \
                      avg(length(body)) AS a FROM logs GROUP BY body \
                      HAVING count(*) > 1 ORDER BY 2 DESC LIMIT 10";
const HAVING_ROWS: usize = 3;

struct FixedClock(i64);
impl Clock for FixedClock {
    fn now_ns(&self) -> i64 {
        self.0
    }
}

fn write_parquet(path: &Path, batch: &RecordBatch) {
    let file = std::fs::File::create(path).expect("create parquet");
    let mut writer = ArrowWriter::try_new(file, batch.schema(), None).expect("arrow writer");
    writer.write(batch).expect("write batch");
    writer.close().expect("close writer");
}

async fn loaded_store() -> Arc<dyn ObjectStoreBackend> {
    let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
    load_into(Arc::clone(&store)).await;
    store
}

/// Load the fixture's ten records into `store`.
async fn load_into(store: Arc<dyn ObjectStoreBackend>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let pq = dir.path().join("logs.parquet");
    let ts: ArrayRef = Arc::new(Int64Array::from(
        (0..BODIES.len() as i64)
            .map(|i| CLOCK_NS + i)
            .collect::<Vec<_>>(),
    ));
    let body: ArrayRef = Arc::new(StringArray::from(BODIES.to_vec()));
    let batch = RecordBatch::try_from_iter(vec![("ts", ts), ("body", body)]).expect("batch");
    write_parquet(&pq, &batch);
    let mapping = load::parse_mapping(
        r#"
ts_column = "ts"
ts_unit = "nanos"
body_column = "body"
"#,
    )
    .expect("mapping");
    let report = load::load(
        store,
        &pq,
        TENANT,
        &mapping,
        4,
        10_000,
        None,
        1,
        CLOCK_NS,
        Arc::new(FixedClock(CLOCK_NS)),
    )
    .await
    .expect("load succeeds");
    assert_eq!(report.rows_processed, BODIES.len() as u64);
}

fn options(sql: &str, analyze: bool) -> ExplainOptions {
    ExplainOptions {
        tenant: TENANT.to_string(),
        sql: sql.to_string(),
        analyze,
        unaudited: true,
        start_ns: None,
        end_ns: None,
        shards: 4,
        max_ingest_lag_ns: None,
        deadline: Duration::from_secs(30),
        max_rows: None,
        sql_partitions: None,
        sql_aggregate_partitions: None,
        sql_max_query_bytes: None,
    }
}

async fn explain(
    store: Arc<dyn ObjectStoreBackend>,
    opts: &ExplainOptions,
) -> anyhow::Result<String> {
    let mut out = Vec::new();
    sql_explain::run(
        store,
        StoreSelection::explicit(StoreKind::Memory),
        opts,
        NOW_NS,
        &mut out,
    )
    .await?;
    Ok(String::from_utf8(out).expect("utf-8 output"))
}

/// The value of `name=N` on `line`, when the line carries one.
fn metric(line: &str, name: &str) -> Option<usize> {
    let at = line.find(&format!("{name}="))? + name.len() + 1;
    let digits: String = line[at..]
        .chars()
        .take_while(char::is_ascii_digit)
        .collect();
    digits.parse().ok()
}

fn operator_line<'a>(output: &'a str, operator: &str) -> &'a str {
    output
        .lines()
        .find(|line| line.trim_start().starts_with(operator))
        .unwrap_or_else(|| panic!("no {operator} line:\n{output}"))
}

/// `--analyze` prints the executed plan: the final aggregate reports the
/// groups it produced as `output_rows` and its own `elapsed_compute`, and the
/// trailing line is the exact row count.
#[tokio::test]
async fn analyze_prints_per_operator_metrics_and_the_row_count() {
    let output = explain(loaded_store().await, &options(GROUPED, true))
        .await
        .expect("sql explain --analyze");

    let aggregate = operator_line(&output, "AggregateExec: mode=Final");
    assert_eq!(
        metric(aggregate, "output_rows"),
        Some(GROUPED_ROWS),
        "{output}"
    );
    assert!(
        aggregate.contains("elapsed_compute="),
        "the aggregate reports its own elapsed_compute:\n{output}"
    );
    assert_eq!(
        output.lines().last(),
        Some(format!("rows: {GROUPED_ROWS}").as_str()),
        "{output}"
    );
}

/// A plan that holds a `CompactSlicesExec` prints that node with its own
/// metrics, and the row count is the `HAVING` result's. Four partitions make
/// the planner fan the final aggregate's output back out for the filter.
#[tokio::test]
async fn analyze_prints_compact_slices_metrics() {
    let mut opts = options(HAVING, true);
    opts.sql_partitions = Some(4);
    let output = explain(loaded_store().await, &opts)
        .await
        .expect("sql explain --analyze");

    // The node's own counters account for every batch the aggregate below
    // it emitted: each one was either compacted or passed through.
    let compact = operator_line(&output, "CompactSlicesExec");
    assert!(compact.contains("metrics=["), "{output}");
    let compacted = metric(compact, "compacted_batches").expect("compacted_batches");
    let passed = metric(compact, "passed_through_batches").expect("passed_through_batches");
    let aggregate = operator_line(&output, "AggregateExec: mode=FinalPartitioned");
    assert_eq!(
        Some(compacted + passed),
        metric(aggregate, "output_batches"),
        "{output}"
    );
    assert!(compacted > 0, "{output}");
    assert_eq!(
        output.lines().last(),
        Some(format!("rows: {HAVING_ROWS}").as_str()),
        "{output}"
    );
}

/// Load three gauge samples at the same timestamps as the first three log
/// records, so `samples JOIN logs` on `ts` joins exactly three rows.
async fn load_samples_into(store: Arc<dyn ObjectStoreBackend>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let pq = dir.path().join("samples.parquet");
    let ts: ArrayRef = Arc::new(Int64Array::from(
        (0..3).map(|i| CLOCK_NS + i).collect::<Vec<_>>(),
    ));
    let value: ArrayRef = Arc::new(Float64Array::from(vec![1.0, 2.0, 3.0]));
    let batch = RecordBatch::try_from_iter(vec![("ts", ts), ("value", value)]).expect("batch");
    write_parquet(&pq, &batch);
    let mapping = load::parse_metrics_mapping(
        r#"
[metrics]
name = "explain_join_gauge"
value_column = "value"
ts_column = "ts"
ts_unit = "nanos"
kind = "gauge"
"#,
    )
    .expect("metrics mapping");
    let report = load::load_metrics(
        store,
        &pq,
        TENANT,
        &mapping,
        4,
        10_000,
        0,
        1,
        1,
        1,
        None,
        CLOCK_NS,
        Arc::new(FixedClock(CLOCK_NS)),
    )
    .await
    .expect("metrics load succeeds");
    assert_eq!(report.rows_processed, 3);
}

/// `--analyze` runs a statement naming two signal tables over one pinned
/// snapshot per table (ADR-2904): the join reports the three rows it
/// produced and the trailing line is the exact row count.
#[tokio::test]
async fn analyze_runs_a_statement_over_two_signal_tables() {
    let store = loaded_store().await;
    load_samples_into(Arc::clone(&store)).await;
    let sql = "SELECT s.ts FROM samples s JOIN logs l ON s.ts = l.ts";
    let output = explain(store, &options(sql, true))
        .await
        .expect("sql explain --analyze over samples JOIN logs");

    let join = operator_line(&output, "HashJoinExec");
    assert_eq!(metric(join, "output_rows"), Some(3), "{output}");
    assert_eq!(output.lines().last(), Some("rows: 3"), "{output}");
}

/// Ten one-byte bodies become 270 MiB of join keys on each side. One
/// partition keeps the build side in a single hash table.
#[tokio::test]
async fn analyze_can_raise_the_query_memory_limit_above_256_mib() {
    let store = loaded_store().await;
    let mut opts = options(
        "SELECT l.ts FROM logs l JOIN logs r ON repeat(l.body, 28311552) = repeat(r.body, 28311552)",
        true,
    );
    opts.sql_partitions = Some(1);
    opts.sql_max_query_bytes = Some(256 * 1024 * 1024);
    let err = explain(Arc::clone(&store), &opts)
        .await
        .expect_err("the join exceeds 256 MiB");
    assert!(
        matches!(
            err.downcast_ref::<SqlError>(),
            Some(SqlError::ResourcesExhausted(_))
        ),
        "{err:#}"
    );
    assert!(format!("{err:#}").contains("268435456"), "{err:#}");

    opts.sql_max_query_bytes = Some(1024 * 1024 * 1024);
    let output = explain(store, &opts).await.expect("join with raised limit");
    let join = operator_line(&output, "HashJoinExec");
    assert_eq!(metric(join, "output_rows"), Some(30), "{output}");
}

/// Without `--analyze` the command prints the plan the executor's `explain`
/// renders, which ran nothing and so carries no metrics.
#[tokio::test]
async fn explain_without_analyze_prints_the_plan_only() {
    let output = explain(loaded_store().await, &options(GROUPED, false))
        .await
        .expect("sql explain");
    operator_line(&output, "AggregateExec: mode=Final");
    assert!(!output.contains("metrics=["), "{output}");
    assert!(!output.contains("rows:"), "{output}");
}

/// The hash repartition's partition count on the plan's `RepartitionExec`.
fn hash_partitions(output: &str) -> usize {
    let line = operator_line(output, "RepartitionExec: partitioning=Hash(");
    let after = &line[line.find("], ").expect("hash partition count") + 3..];
    let digits: String = after.chars().take_while(char::is_ascii_digit).collect();
    digits.parse().expect("hash partition count")
}

/// Without `--sql-partitions` the hash exchange under the final aggregate
/// takes the default configuration's first-attempt floor of 16 partitions over
/// the default count of 8; with `--sql-partitions 4` it plans 4, as the server
/// does for an explicit
/// `--sql-partition-count 4`, which turns the floor off.
#[tokio::test]
async fn sql_partitions_turns_the_first_attempt_floor_off_as_the_server_flag_does() {
    let store = loaded_store().await;
    let output = explain(store.clone(), &options(GROUPED, false))
        .await
        .expect("sql explain");
    assert_eq!(hash_partitions(&output), 16, "{output}");

    let mut opts = options(GROUPED, false);
    opts.sql_partitions = Some(4);
    let output = explain(store, &opts).await.expect("sql explain");
    assert_eq!(hash_partitions(&output), 4, "{output}");
}

/// The executor still refuses an `EXPLAIN` statement through `execute`, the
/// path the HTTP endpoint takes: the subcommand renders plans itself rather
/// than admitting `EXPLAIN` into the gate.
#[tokio::test]
async fn explain_statement_through_execute_is_refused() {
    let store = loaded_store().await;
    let catalog =
        Arc::new(Catalog::new(Arc::clone(&store), CatalogConfig::default()).expect("catalog"));
    let executor = SqlExecutor::new(
        catalog,
        SegmentFetcher::new(Arc::clone(&store)),
        LogSegmentFetcher::new(Arc::clone(&store)),
        SpanSegmentFetcher::new(Arc::clone(&store)),
        SqlConfig::default(),
        1 << 30,
    );
    let req = SqlRequest {
        sql: format!("EXPLAIN ANALYZE {GROUPED}"),
        window: TimeRange {
            start_ns: CLOCK_NS - 3_600_000_000_000,
            end_ns: NOW_NS,
        },
        window_defaulted: false,
        min_tokens: Vec::new(),
        now_ns: NOW_NS,
        deadline: Duration::from_secs(30),
        row_window: false,
        max_rows: None,
        budgets: None,
    };
    let err = executor
        .execute(TenantId::new(TENANT).hash(), &req)
        .await
        .expect_err("EXPLAIN is not admitted");
    assert!(
        matches!(
            err,
            SqlError::Validation(ValidationError::NotReadOnly { .. })
        ),
        "{err:?}"
    );

    // The subcommand passes its statement through the same gate.
    let err = explain(store, &options(&req.sql, true))
        .await
        .expect_err("sql explain refuses an EXPLAIN statement");
    assert!(
        matches!(
            err.downcast_ref::<SqlError>(),
            Some(SqlError::Validation(ValidationError::NotReadOnly { .. }))
        ),
        "{err:?}"
    );
}

/// A store that throttles every operation, so any request the command makes
/// shows up on the fault counters.
fn throttling_store() -> Arc<FaultStore<MemoryStore>> {
    let throttled = ScriptedFault::Throttled { retry_after_ms: 0 };
    let plan = [Op::Put, Op::Get, Op::Head, Op::List, Op::Delete]
        .into_iter()
        .fold(FaultPlan::empty(), |plan, op| {
            plan.with_rule(Rule::new(op, throttled.clone()))
        });
    Arc::new(FaultStore::new(MemoryStore::new(), plan))
}

fn requests(store: &FaultStore<MemoryStore>) -> u64 {
    [Op::Put, Op::Get, Op::Head, Op::List, Op::Delete]
        .into_iter()
        .map(|op| store.fault_count(op, FaultKind::Throttled))
        .sum()
}

/// Without `--unaudited` the command refuses before its first store request.
/// The same store with `--unaudited` does reach it, which is what shows the
/// counter would have moved.
#[tokio::test]
async fn refuses_without_unaudited_before_any_store_request() {
    let store = throttling_store();
    let mut opts = options(GROUPED, true);
    opts.unaudited = false;
    let err = explain(store.clone(), &opts)
        .await
        .expect_err("refused without --unaudited");
    assert_eq!(err.to_string(), UNAUDITED_REQUIRED);
    assert_eq!(requests(&store), 0);

    opts.unaudited = true;
    explain(store.clone(), &opts)
        .await
        .expect_err("every request is throttled");
    assert!(requests(&store) > 0);
}

/// `--sql-partitions 0` is refused by the engine config's own validation,
/// before the first store request, rather than handed to DataFusion, which
/// reads zero as "use the host's core count". The same store with one
/// partition does reach it.
#[tokio::test]
async fn zero_sql_partitions_is_refused_before_any_store_request() {
    let store = throttling_store();
    let mut opts = options(GROUPED, true);
    opts.sql_partitions = Some(0);
    let err = explain(store.clone(), &opts)
        .await
        .expect_err("--sql-partitions 0 is refused");
    assert!(format!("{err:#}").contains("--sql-partitions"), "{err:#}");
    assert!(
        matches!(
            err.downcast_ref::<EngineConfigError>(),
            Some(EngineConfigError::ZeroSqlPartitionCount)
        ),
        "{err:?}"
    );
    assert_eq!(requests(&store), 0);

    opts.sql_partitions = Some(1);
    explain(store.clone(), &opts)
        .await
        .expect_err("every request is throttled");
    assert!(requests(&store) > 0);
}

/// `--sql-aggregate-partitions` raises an exact-typed aggregate statement's
/// hash exchange, printed and analyzed alike, and leaves a TopK statement's
/// plan as it is without the flag.
#[tokio::test]
async fn sql_aggregate_partitions_raises_only_an_aggregate_statement() {
    let store = loaded_store().await;
    for (analyze, aggregate, exchange) in [
        (false, None, "], 3)"),
        (false, Some(6), "], 6)"),
        (true, None, "], 3)"),
        (true, Some(6), "], 6)"),
    ] {
        let mut opts = options(GROUPED, analyze);
        opts.sql_partitions = Some(3);
        opts.sql_aggregate_partitions = aggregate;
        let output = explain(Arc::clone(&store), &opts)
            .await
            .expect("sql explain");
        let line = operator_line(&output, "RepartitionExec: partitioning=Hash(");
        assert!(line.contains(exchange), "{aggregate:?}:\n{output}");
    }

    let mut opts = options("SELECT ts, body FROM logs ORDER BY ts DESC LIMIT 5", false);
    opts.sql_partitions = Some(3);
    let base = explain(Arc::clone(&store), &opts)
        .await
        .expect("sql explain");
    opts.sql_aggregate_partitions = Some(6);
    let held = explain(store, &opts).await.expect("sql explain");
    assert_eq!(held, base);
}

/// `--sql-aggregate-partitions 0` is refused before the first store request.
#[tokio::test]
async fn zero_sql_aggregate_partitions_is_refused_before_any_store_request() {
    let store = throttling_store();
    let mut opts = options(GROUPED, false);
    opts.sql_aggregate_partitions = Some(0);
    let err = explain(store.clone(), &opts)
        .await
        .expect_err("--sql-aggregate-partitions 0 is refused");
    assert!(
        format!("{err:#}").contains("--sql-aggregate-partitions"),
        "{err:#}"
    );
    assert_eq!(requests(&store), 0);
}

/// A capped `--analyze` run reports the cap it stopped at, not the probe row
/// past it; an uncapped run over the same data reports the exact count.
#[tokio::test]
async fn capped_analyze_prints_the_cap_not_the_probe_row() {
    let store = loaded_store().await;
    let mut opts = options(GROUPED, true);
    opts.max_rows = Some(1);
    let output = explain(Arc::clone(&store), &opts)
        .await
        .expect("sql explain --analyze --max-rows 1");
    assert_eq!(
        output.lines().last(),
        Some("rows: 1+ (stopped at --max-rows)"),
        "{output}"
    );

    let output = explain(store, &options(GROUPED, true))
        .await
        .expect("sql explain --analyze");
    assert_eq!(
        output.lines().last(),
        Some(format!("rows: {GROUPED_ROWS}").as_str()),
        "{output}"
    );
}

/// The window check matches `POST /api/v1/sql`: `--start` equal to `--end` is
/// accepted and only `--start` after `--end` is refused.
#[tokio::test]
async fn start_equal_to_end_is_accepted_and_start_after_end_is_refused() {
    let store = loaded_store().await;
    let mut opts = options(GROUPED, true);
    opts.start_ns = Some(CLOCK_NS);
    opts.end_ns = Some(CLOCK_NS);
    explain(Arc::clone(&store), &opts)
        .await
        .expect("an empty window is accepted");

    opts.start_ns = Some(CLOCK_NS + 1);
    let err = explain(store, &opts)
        .await
        .expect_err("--start after --end is refused");
    assert_eq!(err.to_string(), "--start must not be after --end");
}

/// A run whose scan never gets an answer from the store ends at `--deadline`
/// with the deadline error. The hold is on GETs of the logs data objects (`l/l0/` keys),
/// which only the resolve, plan and run read, so the unbounded steps before
/// them complete and the hold lands inside the deadline-bounded run.
#[tokio::test]
async fn analyze_stuck_on_the_store_returns_the_deadline_error() {
    let fault = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
    let store: Arc<dyn ObjectStoreBackend> = fault.clone();
    load_into(Arc::clone(&store)).await;
    let gate = fault.hold(Op::Get, Some("/l/l0/".to_string()), Occurrence::Always);

    let mut opts = options(GROUPED, true);
    opts.deadline = Duration::from_secs(2);
    let (result, ()) = tokio::time::timeout(Duration::from_secs(60), async {
        tokio::join!(explain(store, &opts), gate.wait_until_held(1))
    })
    .await
    .expect("the run reaches the held GET and then its deadline");
    let err = result.expect_err("the held GET outlasts the deadline");
    assert!(
        matches!(
            err.downcast_ref::<SqlError>(),
            Some(SqlError::DeadlineExceeded { millis: 2000 })
        ),
        "{err:?}"
    );
}

/// The compiled binary refuses before building its store: with `--store s3`
/// and no bucket configured, the refusal is still the `--unaudited` one, not
/// a store configuration error.
#[test]
fn binary_refuses_without_unaudited_before_building_the_store() {
    let output = Command::new(env!("CARGO_BIN_EXE_ravel-cli"))
        .args([
            "--store", "s3", "sql", "explain", "--tenant", TENANT, GROUPED,
        ])
        .env_remove("RAVEL_S3_BUCKET")
        .output()
        .expect("run ravel-cli");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains(UNAUDITED_REQUIRED), "{stderr}");
}

/// The help text says no query-audit record is written.
#[test]
fn help_says_no_audit_record_is_written() {
    let output = Command::new(env!("CARGO_BIN_EXE_ravel-cli"))
        .args(["sql", "explain", "--help"])
        .output()
        .expect("run ravel-cli");
    assert!(output.status.success());
    let help = String::from_utf8_lossy(&output.stdout);
    assert!(help.contains("No query-audit record is written"), "{help}");
    assert!(help.contains("--unaudited"), "{help}");
    assert!(help.contains("--sql-max-query-bytes <BYTES>"), "{help}");
}
