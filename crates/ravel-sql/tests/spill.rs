//! Bounded ephemeral spill, end to end through `SqlExecutor::execute`
//! (ADR-0954).
//!
//! Every test here drives the real resolve/plan/execute path, not the
//! `SpillScratch`/`SpillCounts` units in `crate::spill` (those are exercised in
//! `src/spill.rs`). What is proven here is the executor's behavior against the
//! ADR's normative requirements:
//!
//! - an eligible integer aggregation over the memory budget completes by
//!   spilling and returns the byte-identical result of the same query run under
//!   a budget large enough not to spill (requirements 1, 4);
//! - a spill-enabled plan carries no `RepartitionExec`: the eligibility
//!   predicate classifies logical nodes, an enabled disk manager is a
//!   session-wide permission, and that exchange is the node between the two
//!   scopes (it spills, and no logical predicate ever sees it);
//! - the per-query scratch quota exceeded is a typed `SpillBudgetExhausted`,
//!   never a partial result (requirements 2, 5), with the budget split between
//!   the scan and the aggregate measured so the aggregate is provably the
//!   consumer that reached its spill threshold;
//! - a missing spill directory is a typed `SpillUnavailable` (requirements 3,
//!   5);
//! - an ineligible plan (order-dependent float aggregation) over budget is
//!   still refused and never creates a spill file (requirement 4, fail closed);
//! - spill off (the unset-config default) reproduces the pre-ADR refusal, its
//!   `DiskManager is disabled` re-attribution included (requirement 9);
//! - scratch is cleaned up on completion, on a typed error, and on a cancelled
//!   stream (requirement 7);
//! - the spilling aggregation's pool-accounted peak stays within the configured
//!   cap (requirement 1, the implementation-constraint measurement);
//! - an `ORDER BY ... LIMIT` over an eligible aggregate, with many groups tied
//!   on the sort key, returns the same rows in the same order with spill
//!   forced, in memory, and with spill off (issue #2416), including when a
//!   select-list alias carries a group column's name;
//! - a grouped `MIN` of a string, `MAX` of an integer and `AVG` of an
//!   `Int32`, and the ClickBench row 29 shape with its `HAVING`, spill and
//!   return the unlimited run's result, the average bit for bit (issue
//!   #3899);
//! - spill is a retry after a memory refusal (issue #3899): a reserve-ahead
//!   refusal of the aggregate makes it spill on the retry, and a refused
//!   ineligible statement is not retried. `spill_retry.rs` pins the first
//!   attempt of a statement that fits;
//! - the first attempt's 16-partition floor on the final aggregate's hash
//!   exchange answers in memory under a process budget on which the engine
//!   count of 8 takes the spill retry (issue #4014).
//!
//! # Where each test drives the spill from
//!
//! The eligibility, scratch-quota, unavailable-directory, cleanup, and spill-off
//! cases run through the real `SqlExecutor::execute` path over a scanned
//! `samples` table -- that is where the config plumbing, eligibility gate,
//! scratch lifecycle, and error mapping live.
//!
//! The byte-identical and peak-memory cases instead run the grouped aggregate
//! over an in-memory source ([`run_grouped_count`]). That is deliberate, and it
//! is the one place the executor path cannot demonstrate requirement 1:
//! Ravel's `RsegScanExec` buffers its whole decoded partition as a single
//! non-spillable reservation whose size, for the 1:1 grouping this ADR targets
//! (q33: distinct groups approximately equal to rows), equals or exceeds the
//! aggregate's own state. So over a freshly scanned table the scan -- not the
//! aggregate -- is the binding non-spillable consumer, the two grow
//! concurrently in one shared per-query pool, and enabling aggregate spill
//! cannot bring such a query within a smaller budget: the scan reservation
//! collides at the pool boundary before (or regardless of) the aggregate's
//! spill. Isolating the aggregate on a source that reserves no pool memory is
//! what lets these two tests show the property requirement 1 is actually about
//! -- that spilling the aggregate yields the exact in-memory result within the
//! cap. This scan-domination limitation is a finding on ADR-0954, reported with
//! this change.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use crate::util;

use std::path::{Path, PathBuf};
use std::sync::Arc;

use datafusion::arrow::array::{Array, Int64Array};
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::MemoryPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::StreamExt;
use ravel_object_store::memory::MemoryStore;
use ravel_sql::{
    CeilingBreach, DEFAULT_SPILL_MERGE_FAN_IN, SpillConfig, SqlConfig, SqlError,
    TenantDelegatingPool, TenantMemoryAccountant,
};
use ravel_types::accounting::QueryAccounting;
use util::{Fixture, SegSpec, SeriesSpec, request, tenant_id};

/// A per-query memory budget the high-cardinality aggregation below overruns,
/// used by the executor-path tests where the plan is refused (spill off, or an
/// ineligible plan) or where the budget is not what the case is about at all.
/// 16 MiB is the same ceiling the ADR-0102 sibling tests in
/// `memory_ceiling_and_budget_errors.rs` use to trip the same query shape, so
/// the "over budget" precondition is shared with the pre-spill coverage rather
/// than re-tuned here.
///
/// It is deliberately NOT the budget of the scratch-quota case: the scan's own
/// share of this fixture exceeds 16 MiB, so under this budget no statement can
/// be made about which consumer reached its limit first. See
/// [`SPLIT_QUERY_BYTES`].
const TIGHT_QUERY_BYTES: usize = 16 * 1024 * 1024;

/// A per-query scratch quota large enough that the eligible aggregation's whole
/// spilled working set fits, so the spill completes rather than tripping the
/// quota. Sized well above the group state of the fixture below (a few MiB of
/// Arrow IPC), and far under any real disk.
const AMPLE_SCRATCH_BYTES: u64 = 512 * 1024 * 1024;

/// A per-query scratch quota far too small to hold the spilled group state, so
/// the disk manager refuses a spill write and the query fails
/// `SpillBudgetExhausted`. 16 KiB is below one spilled batch of the fixture as
/// lz4_frame writes it (measured: 33,584 bytes for the first 8,192 rows, which
/// a 64 KiB quota admits).
const TINY_SCRATCH_BYTES: u64 = 16 * 1024;

/// Documented overhead the spilling query's pool-accounted peak reservation is
/// allowed above the configured `max_query_bytes` cap. Zero: the pool's
/// `try_grow` is a hard cap (ADR-0954 requirement 1), and the grouped-hash
/// spill path charges its transient sort headroom to the same pool after
/// freeing the group state, so no pool-accounted reservation ever exceeds the
/// configured ceiling. A nonzero value here would mean the hard cap leaked,
/// which is the property this bound exists to catch.
const SPILL_POOL_PEAK_OVERHEAD_BYTES: u64 = 0;

/// Rows per RSEG segment in the fixture. Deliberately small: `RsegScanExec`
/// reserves a whole decoded segment as one non-spillable block, so a single
/// large segment would dominate the tight pool and starve the aggregate (the
/// consumer whose spill this suite is about). Many small segments keep the
/// scan's live reservation small while the aggregation cardinality stays high,
/// so the eligible aggregate is the binding consumer and spills. The spill
/// fixtures also scan at `fetch_concurrency = 1` (see [`spill_config`]) so only
/// one segment decodes at a time.
const SEG_ROWS: i64 = 8_000;

/// Two metric series whose event timestamps overlap, spread across many small
/// segments (see [`SEG_ROWS`]). `COUNT(*) GROUP BY ts` then yields groups with
/// two distinct counts (2 where both series have the ts, i.e. `ts < short_rows`,
/// and 1 where only the longer series does) rather than a uniform all-ones
/// column, so the byte-identical comparison exercises the spilled merge and not
/// just a constant. `long_rows` distinct group keys total, the aggregation
/// cardinality that overruns [`TIGHT_QUERY_BYTES`].
fn overlapping_series_specs(long_rows: i64, short_rows: i64) -> Vec<SegSpec> {
    let mut segs = Vec::new();
    let mut start = 0i64;
    let mut idx = 0usize;
    while start < long_rows {
        let end = (start + SEG_ROWS).min(long_rows);
        let mut series = vec![SeriesSpec::new(
            "a",
            (start..end).map(|i| (i, i as f64)).collect(),
        )];
        if start < short_rows {
            let b_end = end.min(short_rows);
            series.push(SeriesSpec::new(
                "b",
                (start..b_end).map(|i| (i, i as f64)).collect(),
            ));
        }
        // Distinct provenance per segment. The rows never collide across
        // segments (each covers a disjoint ts slice), so any distinct stamp
        // gives a well-defined dedup order.
        segs.push(SegSpec::new(10 + idx as i64, 1, idx as u64, series));
        start = end;
        idx += 1;
    }
    segs
}

/// The shape both spilling tests use: `long_rows` distinct `ts` groups, of
/// which the first `short_rows` have count 2 and the rest count 1.
const LONG_ROWS: i64 = 300_000;
const SHORT_ROWS: i64 = 150_000;

/// The eligible statement under test: integer `COUNT(*)` grouped by the
/// non-float `ts` key. No `ORDER BY`, so the results come back unordered and
/// the comparison sorts both sides itself; the tie-ordered `ORDER BY` shape
/// has its own tests at the end of this file.
const SPILLING_SQL: &str = "SELECT ts, count(*) AS n FROM samples GROUP BY ts";

/// The ineligible statement: `SUM` over the `Float64` `value` column, whose
/// fold is order-dependent (ADR-0022/0024). It must be refused, never spilled.
const INELIGIBLE_SQL: &str = "SELECT ts, sum(value) AS s FROM samples GROUP BY ts";

fn spill_config(spill_dir: PathBuf, scratch_bytes: u64, query_bytes: usize) -> SqlConfig {
    // One scan partition, so at most one segment decodes at a time and the
    // non-spillable scan reservation stays small relative to the aggregate
    // (see SEG_ROWS). This is a memory-shape choice, not a correctness one: the
    // aggregate computes the same groups over the same rows at any partitioning.
    let mut engine = util::engine_config();
    engine.fetch_concurrency = 1;
    SqlConfig {
        engine,
        max_query_bytes: query_bytes,
        parallel_final_aggregation: false,
        skip_partial_aggregation: true,
        late_materialization_extra_columns: None,
        // Issue #1402's rewrite is a `SqlConfig` field too; left on the shipped
        // default, since none of these fixtures plans a grouped top-k.
        bounded_topk_max_limit: Some(ravel_sql::DEFAULT_BOUNDED_TOPK_MAX_LIMIT),
        bounded_groups_max_limit: ravel_sql::DEFAULT_BOUNDED_GROUPS_MAX_LIMIT,
        bounded_top_keys_max_limit: ravel_sql::DEFAULT_BOUNDED_TOP_KEYS_MAX_LIMIT,
        first_attempt_min_partitions: ravel_sql::DEFAULT_FIRST_ATTEMPT_MIN_PARTITIONS,
        aggregate_partition_count: None,
        partition_topk_max_limit: Some(ravel_sql::DEFAULT_PARTITION_TOPK_MAX_LIMIT),
        bucketed_final_aggregation: None,
        spill: Some(SpillConfig {
            dir: spill_dir,
            max_bytes: scratch_bytes,
            merge_fan_in: DEFAULT_SPILL_MERGE_FAN_IN,
        }),
        segment_timing: false,
        aggregate_reserve_ahead: ravel_sql::AggregateReserveAhead::DEFAULT,
        count_index_reads: false,
    }
}

/// What one run of the in-memory grouped aggregation observed: its `(key,
/// count)` rows (sorted), how many spill files it wrote, and its pool-accounted
/// peak reservation.
struct AggRun {
    rows: Vec<(String, i64)>,
    spill_files: u64,
    peak_pool_bytes: u64,
}

/// Run `SELECT k, count(*) GROUP BY k` over an in-memory table of `keys`,
/// against a `TenantDelegatingPool` capped at `query_bytes` with the disk
/// manager pointed at `scratch_dir` (quota `scratch_bytes`).
///
/// This drives the eligible-aggregate spill mechanism (ADR-0954 requirement 1)
/// in isolation: the source is a `MemTable`, whose scan reserves no pool memory,
/// so the grouped aggregate is the sole pool consumer and is the operator that
/// spills. That isolation is deliberate. Ravel's own `RsegScanExec` buffers its
/// whole decoded partition as one non-spillable reservation whose size, for the
/// 1:1 grouping this ADR targets, equals or exceeds the aggregate's, so over a
/// freshly scanned table the scan -- not the aggregate -- is the binding
/// consumer and enabling aggregate spill cannot shrink the query's footprint.
/// See the suite's module-level note. What this helper proves is the property
/// the ADR's byte-identical requirement is about: that when the aggregate IS the
/// binding consumer, spilling it yields the same result as running it in memory
/// and holds its pool-accounted peak under the cap.
///
/// The group key is a `Utf8` string, not an integer, on purpose: DataFusion's
/// `GroupValues` for a primitive key under-reports its real hashbrown allocation
/// (issue #740, documented in `crate::config`), so an integer key's reservation
/// stays far below its true footprint and never trips a realistic budget. A
/// string key's `GroupValues` accounts the stored bytes, so the reservation
/// tracks reality and the aggregate spills when it should.
async fn run_grouped_count(
    scratch_dir: &Path,
    keys: &[String],
    query_bytes: usize,
    scratch_bytes: u64,
) -> AggRun {
    let tenant = TenantMemoryAccountant::new(1 << 40);
    let breach = CeilingBreach::new();
    let accounting = QueryAccounting::new();
    let pool: Arc<dyn MemoryPool> = Arc::new(TenantDelegatingPool::new(
        query_bytes,
        tenant,
        breach,
        accounting.clone(),
    ));
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(pool)
        .with_disk_manager_builder(
            DiskManagerBuilder::default()
                .with_mode(DiskManagerMode::Directories(vec![
                    scratch_dir.to_path_buf(),
                ]))
                .with_max_temp_directory_size(scratch_bytes),
        )
        .build_arc()
        .expect("runtime builds");
    // One partition, matching the executor path this helper stands in for
    // (`build_session` sets `target_partitions` from `fetch_concurrency`, which
    // the spill fixtures pin to 1). A default `SessionConfig` would split the
    // aggregate into `target_partitions` concurrent partial aggregates sharing
    // this one pool, so a spilling partition's `clear_shrink(0)` could not free
    // the pool room its sort headroom needs (the other partitions still hold
    // their group state) and the sort reservation fails under the cap. A single
    // partition makes the aggregate the sole pool consumer this helper's
    // contract (and ADR-0954 requirement 1's headroom reasoning) assumes.
    let config = SessionConfig::new().with_target_partitions(1);
    let ctx = SessionContext::new_with_config_rt(config, runtime);

    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Utf8, false)]));
    // Many small batches, not one giant one. DataFusion's grouped-hash aggregate
    // checks its spill trigger only at input-batch boundaries
    // (`emit_early_if_necessary`/`spill_previous_if_necessary`): fed a single
    // 4.5M-row batch it builds the whole hash table in one call and never gets
    // the chance to spill. Chunking into `batch_size`-row batches gives the
    // aggregate the checkpoints at which it reserves, overruns the cap, and
    // spills -- the behavior under test.
    let batches: Vec<RecordBatch> = keys
        .chunks(8192)
        .map(|chunk| {
            let column = datafusion::arrow::array::StringArray::from_iter_values(chunk.iter());
            RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(column)]).expect("batch builds")
        })
        .collect();
    let table = datafusion::datasource::MemTable::try_new(Arc::clone(&schema), vec![batches])
        .expect("in-memory table builds");
    ctx.register_table("t", Arc::new(table))
        .expect("register in-memory table");

    let df = ctx
        .sql("SELECT k, count(*) AS n FROM t GROUP BY k")
        .await
        .expect("aggregation plans");
    let plan = df.create_physical_plan().await.expect("physical plan");
    let batches = collect(Arc::clone(&plan), ctx.task_ctx())
        .await
        .expect("aggregation runs to completion");

    let mut rows = Vec::new();
    for batch in &batches {
        let k = batch
            .column(0)
            .as_any()
            .downcast_ref::<datafusion::arrow::array::StringArray>()
            .expect("key column is Utf8");
        let n = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("count column is Int64");
        for i in 0..batch.num_rows() {
            rows.push((k.value(i).to_string(), n.value(i)));
        }
    }
    rows.sort_unstable();

    AggRun {
        rows,
        spill_files: spill_file_count(&plan),
        peak_pool_bytes: accounting.snapshot().peak_intermediate_bytes,
    }
}

/// Sum the DataFusion spill-file count over `plan` and its descendants.
///
/// Spill is a typed `MetricValue::SpillCount`, not a named `Count`, so it must
/// be read through the `MetricsSet::spill_count()` accessor: `sum_by_name`
/// deliberately returns `false` for every spill variant and would report zero
/// even for a query that spilled (the same defect fixed in
/// `crate::spill::accumulate_spill_counts`).
fn spill_file_count(plan: &Arc<dyn ExecutionPlan>) -> u64 {
    let mut total = plan.metrics().and_then(|m| m.spill_count()).unwrap_or(0) as u64;
    for child in plan.children() {
        total += spill_file_count(child);
    }
    total
}

/// Keys for the in-memory aggregation: `groups` distinct string values, the
/// first `doubled` of them appearing twice, so `count(*) GROUP BY k` yields two
/// distinct counts (2 then 1) rather than a uniform column -- the byte-identical
/// comparison then exercises the spilled merge, not just a constant.
fn count_varying_keys(groups: i64, doubled: i64) -> Vec<String> {
    let mut keys: Vec<String> = (0..groups).map(|i| format!("key-{i:09}")).collect();
    keys.extend((0..doubled).map(|i| format!("key-{i:09}")));
    keys
}

/// The `ravel-spill-*` subdirectories a query created under `root`. Empty means
/// every scratch subdirectory was cleaned up (or none was ever created).
fn spill_subdirs(root: &Path) -> Vec<PathBuf> {
    std::fs::read_dir(root)
        .expect("scratch root is readable")
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with("ravel-spill-"))
        })
        .collect()
}

/// Per-query memory budget for the in-memory spilling aggregation: small enough
/// that the integer groups overrun it and the aggregate spills. Unlike the
/// executor path there is no scan competing for this budget (the `MemTable`
/// source reserves nothing), so a tight cap cleanly forces the aggregate -- and
/// only the aggregate -- to spill. See [`run_grouped_count`].
const IN_MEMORY_SPILL_BYTES: usize = 8 * 1024 * 1024;
/// Distinct string group keys in the in-memory aggregation, and how many of
/// them appear twice (yielding count 2 vs 1). Sized so the group state of the
/// single sole-consumer aggregate (see [`run_grouped_count`]) far exceeds
/// [`IN_MEMORY_SPILL_BYTES`] and the aggregate must spill: measured against
/// DataFusion 54.1.0, one `key-NNNNNNNNN` group costs well over 100
/// bytes of pool-accounted `GroupValues` plus sort headroom, so 1,000,000
/// groups reserve on the order of 150 MiB against the 8 MiB cap and spill
/// incrementally.
const IN_MEMORY_GROUPS: i64 = 1_000_000;
const IN_MEMORY_DOUBLED: i64 = 500_000;

/// ADR-0954 requirements 1 and 4: an eligible integer aggregation that overruns
/// the memory budget completes by spilling and returns the byte-identical result
/// of the same query run under a budget large enough not to spill. The equality
/// is over the values, not the row count.
///
/// Driven over an in-memory source so the aggregate is the binding pool consumer
/// and the operator that spills (see [`run_grouped_count`] for why the executor
/// path cannot show this for a scan-fed aggregation: the scan itself is the
/// binding non-spillable consumer there).
#[tokio::test]
async fn an_eligible_aggregation_over_budget_spills_and_matches_the_in_memory_result() {
    let keys = count_varying_keys(IN_MEMORY_GROUPS, IN_MEMORY_DOUBLED);
    let spill_scratch = tempfile::tempdir().expect("spill scratch root");
    let ref_scratch = tempfile::tempdir().expect("reference scratch root");

    let spilled = run_grouped_count(
        spill_scratch.path(),
        &keys,
        IN_MEMORY_SPILL_BYTES,
        AMPLE_SCRATCH_BYTES,
    )
    .await;
    let reference =
        run_grouped_count(ref_scratch.path(), &keys, 1 << 30, AMPLE_SCRATCH_BYTES).await;

    assert!(
        spilled.spill_files > 0,
        "the tight-budget aggregation must actually spill; wrote {} files",
        spilled.spill_files
    );
    assert_eq!(
        reference.spill_files, 0,
        "the large-budget reference must not spill"
    );

    assert_eq!(
        reference.rows.len(),
        IN_MEMORY_GROUPS as usize,
        "the reference must produce one group per distinct key"
    );
    assert_eq!(
        spilled.rows, reference.rows,
        "the spilled result must be identical to the in-memory result, value for value"
    );
    // The values, not just the row count: exactly IN_MEMORY_DOUBLED keys were
    // inserted twice (count 2) and the rest once (count 1). Assert the multiset
    // of counts, which pins the spilled merge produced the right per-group total.
    let twos = spilled.rows.iter().filter(|(_, c)| *c == 2).count();
    let ones = spilled.rows.iter().filter(|(_, c)| *c == 1).count();
    assert_eq!(
        twos, IN_MEMORY_DOUBLED as usize,
        "doubled keys must count 2"
    );
    assert_eq!(
        ones,
        (IN_MEMORY_GROUPS - IN_MEMORY_DOUBLED) as usize,
        "the rest must count 1"
    );
    assert_eq!(
        twos + ones,
        IN_MEMORY_GROUPS as usize,
        "every group must have count 1 or 2"
    );

    // Requirement 7: the runtime dropped inside `run_grouped_count`, so the disk
    // manager's scratch is gone; nothing survives a completed query.
    assert!(
        std::fs::read_dir(spill_scratch.path())
            .expect("scratch readable")
            .next()
            .is_none(),
        "a completed spilling query must leave no scratch behind"
    );
}

/// The scan-only statement: the same fixture, the same decode and dedup work,
/// but an ungrouped `count(*)` whose aggregate state is a single `i64`. Its
/// pool-accounted peak is therefore the scan's share of the budget, which is
/// what the split below is measured against.
const SCAN_ONLY_SQL: &str = "SELECT count(*) AS n FROM samples";

/// Per-query memory budget for the scratch-quota case, sized from the measured
/// split rather than shared with [`TIGHT_QUERY_BYTES`].
///
/// `RsegScanExec` retains every decoded segment of this fixture as one
/// non-spillable reservation, and that share measures 36,755,012 bytes
/// ([`SCAN_ONLY_SQL`] under this budget, DataFusion 55.2.0), 114,812 of them
/// the one constant `temporality` array its batches share.
/// At 16 MiB the scan alone cannot fit, so nothing about the AGGREGATE's spill
/// threshold could be established from that budget: whichever consumer happened
/// to ask at the pool boundary decided which error came back. 48 MiB, plus 128
/// KiB for that array, is above the scan's whole share and still far below the
/// grouped run's 56,497,412-byte peak, so the scan fits, the aggregate gets a
/// bounded headroom to grow into, and the aggregate is the consumer that must
/// spill. Each of those relations is asserted below.
const SPLIT_QUERY_BYTES: usize = 48 * 1024 * 1024 + 128 * 1024;

/// A budget no run over this fixture approaches, for the reference run that
/// measures the grouped query's whole demand without spilling.
const AMPLE_QUERY_BYTES: usize = 1 << 30;

/// Ceiling on the scan's share of [`SPLIT_QUERY_BYTES`] (measured 36,755,012
/// bytes). Above this the scan would be eating the headroom the aggregate needs,
/// and the over-quota case would stop proving anything about the aggregate's
/// spill.
const SCAN_PEAK_CEILING_BYTES: u64 = 40 * 1024 * 1024;

/// Floor on what the scan leaves for the aggregate under [`SPLIT_QUERY_BYTES`]
/// (measured 13,707,708 bytes). The aggregate's spill threshold IS its pool
/// refusal, so it can only reach it if this much of the budget is actually
/// available to it.
const AGGREGATE_HEADROOM_FLOOR_BYTES: u64 = 8 * 1024 * 1024;

/// The `written`/`quota` figures [`SqlError::spill_budget_exhausted`] formats
/// into its message: `"{written} of {quota} bytes of scratch already written"`.
fn scratch_figures(err: &SqlError) -> (u64, u64) {
    let SqlError::SpillBudgetExhausted(message) = err else {
        panic!("expected SpillBudgetExhausted; got {err:?}");
    };
    let mut numbers = message
        .split_whitespace()
        .filter_map(|word| word.parse::<u64>().ok());
    let written = numbers.next().expect("the message states bytes written");
    let quota = numbers.next().expect("the message states the quota");
    (written, quota)
}

/// Drain `sql` through the real executor path with `accounting` attached, so
/// the run's pool-accounted peak is readable whether it succeeded or failed.
async fn drain_with_accounting(
    fixture: &Fixture,
    tenant: &ravel_types::TenantId,
    sql: &str,
    accounting: &QueryAccounting,
) -> Result<u64, SqlError> {
    let snapshot = fixture.snapshot(tenant).await;
    let mut stream = fixture
        .executor
        .plan_pinned(tenant.hash(), snapshot, sql, accounting, &[])
        .await?
        .execute()
        .await?;
    let mut rows = 0u64;
    while let Some(next) = stream.next().await {
        rows += next?.num_rows() as u64;
    }
    Ok(rows)
}

/// ADR-0954 requirements 2 and 5: an eligible aggregation whose spilled state
/// exceeds the per-query scratch quota fails with the typed
/// `SpillBudgetExhausted`, and returns no partial result.
///
/// The variant alone is not enough to know the query took the path this test is
/// about. The pool is shared: `RsegScanExec` holds a whole decoded segment as a
/// non-spillable reservation, so a budget the scan nearly fills would refuse
/// the aggregate's first reservation and end the query in
/// `ResourcesExhausted` from the scan side before the aggregate ever reached
/// its spill threshold. So the split is measured and asserted with figures:
///
/// 1. a scan-only control ([`SCAN_ONLY_SQL`]) over the same fixture and the
///    same budget COMPLETES, and its pool-accounted peak is the scan's share;
/// 2. that share is under [`SCAN_PEAK_CEILING_BYTES`] and leaves at least
///    [`AGGREGATE_HEADROOM_FLOOR_BYTES`] of the budget for the aggregate;
/// 3. the grouped query's own demand, measured by a reference run under
///    [`AMPLE_QUERY_BYTES`] that does not spill, exceeds that headroom by more
///    than the headroom itself, so the aggregate cannot fit in what the scan
///    leaves and must reach its spill threshold;
/// 4. the error is `SpillBudgetExhausted`, which this crate raises only for the
///    quota refusal of DataFusion's spill-file writer, so the aggregate reached
///    its spill threshold and tried to spill; the quota refused its first
///    batch write before any row landed, so it wrote nothing to scratch. A
///    second run read through the pinned stream shows the attempt from the
///    aggregate's own spill counters, which DataFusion moves only inside a
///    spill write: a spill file opened, zero rows written into it;
/// 5. the quota in those figures is [`TINY_SCRATCH_BYTES`], so the refusal came
///    from this query's configured scratch ceiling and not from some other
///    limit, and the written figure is below it: DataFusion 55 refuses a write
///    before it lands and backs it out of the gauge, so no figure the gauge
///    reports can exceed the quota.
#[tokio::test]
async fn an_eligible_aggregation_over_the_scratch_quota_is_spill_budget_exhausted() {
    let tenant = tenant_id("acme");
    let specs = overlapping_series_specs(LONG_ROWS, SHORT_ROWS);
    let scratch = tempfile::tempdir().expect("scratch root");

    let fixture = Fixture::build(
        Arc::new(MemoryStore::new()),
        &[(&tenant, &specs)],
        spill_config(
            scratch.path().to_path_buf(),
            TINY_SCRATCH_BYTES,
            SPLIT_QUERY_BYTES,
        ),
        1 << 40,
    )
    .await;

    // 1 and 2: what the scan takes, and what it leaves.
    let control_accounting = QueryAccounting::new();
    let control_rows = drain_with_accounting(&fixture, &tenant, SCAN_ONLY_SQL, &control_accounting)
        .await
        .expect("the scan-only control must complete within the same budget");
    assert_eq!(
        control_rows, 1,
        "the ungrouped control returns one row, so its peak is the scan's, not \
         an aggregate's"
    );
    let scan_peak = control_accounting.snapshot().peak_intermediate_bytes;
    let budget = SPLIT_QUERY_BYTES as u64;
    let headroom = budget.saturating_sub(scan_peak);
    assert!(
        scan_peak > 0,
        "the control must have reserved from the pool, else it measured nothing"
    );
    assert!(
        scan_peak <= SCAN_PEAK_CEILING_BYTES,
        "the scan's share {scan_peak} must stay under {SCAN_PEAK_CEILING_BYTES} \
         bytes; above that the scan, not the aggregate, is the consumer that \
         approaches the budget and this case proves nothing about the spill"
    );
    assert!(
        headroom >= AGGREGATE_HEADROOM_FLOOR_BYTES,
        "the scan must leave the aggregate at least \
         {AGGREGATE_HEADROOM_FLOOR_BYTES} bytes of the {budget}-byte budget to \
         grow into and spill from; it left {headroom}"
    );

    // 3: how much the grouped query actually wants, measured where nothing is
    // refused and nothing spills. The two consumers overlap in time, so
    // `reference_peak - scan_peak` is a LOWER bound on the aggregate's own
    // demand, which is the direction this assertion needs.
    let reference = Fixture::build(
        Arc::new(MemoryStore::new()),
        &[(&tenant, &specs)],
        spill_config(
            scratch.path().to_path_buf(),
            AMPLE_SCRATCH_BYTES,
            AMPLE_QUERY_BYTES,
        ),
        1 << 40,
    )
    .await;
    let reference_outcome = reference
        .executor
        .execute(tenant.hash(), &request(SPILLING_SQL))
        .await
        .expect("the reference run must complete under an ample budget");
    assert_eq!(
        reference_outcome.output.num_rows(),
        LONG_ROWS as usize,
        "the reference must produce one row per distinct ts group"
    );
    assert_eq!(
        reference_outcome.stats.spill,
        Default::default(),
        "the reference must not spill, or its peak is not the query's whole \
         demand; got {:?}",
        reference_outcome.stats.spill
    );
    let reference_peak = reference_outcome.accounting.peak_intermediate_bytes;
    let aggregate_demand = reference_peak.saturating_sub(scan_peak);
    eprintln!(
        "budget split: scan_peak={scan_peak} of budget={budget}, \
         headroom={headroom}, reference_peak={reference_peak}, \
         aggregate_demand_lower_bound={aggregate_demand}"
    );
    assert!(
        aggregate_demand > headroom,
        "the aggregate wants at least {aggregate_demand} bytes but the scan \
         leaves it {headroom}: it must not fit, or it never reaches its spill \
         threshold and this case would be measuring the scan's refusal"
    );

    let err = fixture
        .executor
        .execute(tenant.hash(), &request(SPILLING_SQL))
        .await
        .expect_err("the tiny scratch quota must trip");

    // 3 and 4: the variant, and the figures behind it.
    assert!(
        matches!(err, SqlError::SpillBudgetExhausted(_)),
        "an over-quota spill must fail SpillBudgetExhausted, distinct from a \
         memory-pool exhaustion from the scan side; got {err:?}"
    );
    let (written, quota) = scratch_figures(&err);
    eprintln!("scratch figures at the refusal: written={written} quota={quota}");
    assert_eq!(
        quota, TINY_SCRATCH_BYTES,
        "the refusal must name this query's configured scratch quota"
    );
    // The gauge the figure comes from (`DiskManager::used_disk_space`) excludes
    // the refused write and the spill file that write was for, which is gone by
    // the time the error reaches the stream. Measured: 0 bytes of a 16,384-byte
    // quota.
    assert!(
        written < quota,
        "the gauge never holds a write the quota refused; got {written} of {quota}"
    );

    // 4, the attempt: the same query fails again, and the plan's spill
    // counters show the aggregate opened a spill file. DataFusion counts a
    // spill file only in `InProgressSpillFile::append_batch`, after opening its
    // writer and before the batch write the quota refuses, so the count moves
    // though the gauge above reads 0, and no rows are counted.
    let snapshot = fixture.snapshot(&tenant).await;
    let mut stream = fixture
        .executor
        .plan_pinned(
            tenant.hash(),
            snapshot,
            SPILLING_SQL,
            &QueryAccounting::new(),
            &[],
        )
        .await
        .expect("the spilling query plans")
        .execute()
        .await
        .expect("the spilling query starts");
    let mut pinned_err = None;
    while let Some(next) = stream.next().await {
        if let Err(e) = next {
            pinned_err = Some(e);
            break;
        }
    }
    let pinned_err = pinned_err.expect("the tiny scratch quota must trip on the pinned stream too");
    assert!(
        matches!(pinned_err, SqlError::SpillBudgetExhausted(_)),
        "the pinned run must fail on the same quota refusal; got {pinned_err:?}"
    );
    let (spilled, by_operator) = stream.spill_counts();
    // The stream holds the query's scratch until it drops.
    drop(stream);
    eprintln!("spill counts at the refusal: {spilled:?} by operator {by_operator:?}");
    assert!(
        spilled.files >= 1,
        "the aggregate must have opened a spill file before the refusal; got \
         {spilled:?}"
    );
    assert!(
        by_operator
            .iter()
            .any(|op| op.operator.contains("Aggregate") && op.files >= 1),
        "the spill file must be the aggregate's; got {by_operator:?}"
    );
    assert_eq!(
        spilled.rows_written, 0,
        "the quota refuses the aggregate's first batch write, so no row reaches \
         the spill file; got {spilled:?}"
    );

    // Requirement 7: a typed error cleans up its scratch too.
    assert!(
        spill_subdirs(scratch.path()).is_empty(),
        "a query that failed SpillBudgetExhausted must leave no scratch behind"
    );
}

/// ADR-0954 requirements 3 and 5: an eligible query with spill armed at a
/// directory that does not exist fails the typed `SpillUnavailable`, raised
/// before any operator of the spill retry runs, and creates nothing. The
/// scratch area is created only for the spill retry (issue #3899), so the
/// query has to be refused once first, and a query that fits never touches
/// the directory.
#[tokio::test]
async fn an_eligible_query_with_a_missing_spill_directory_is_spill_unavailable() {
    let tenant = tenant_id("acme");
    let small = tenant_id("small");
    let specs = overlapping_series_specs(LONG_ROWS, SHORT_ROWS);
    let small_specs = overlapping_series_specs(100, 50);
    let root = tempfile::tempdir().expect("scratch root");
    let missing = root.path().join("does-not-exist");

    let fixture = Fixture::build(
        Arc::new(MemoryStore::new()),
        &[(&tenant, &specs), (&small, &small_specs)],
        spill_config(missing.clone(), AMPLE_SCRATCH_BYTES, TIGHT_QUERY_BYTES),
        1 << 40,
    )
    .await;

    let fits = fixture
        .executor
        .execute(small.hash(), &request(SPILLING_SQL))
        .await
        .expect("a query that fits runs without the scratch area");
    assert_eq!(fits.stats.spill_retries, 0);

    let err = fixture
        .executor
        .execute(tenant.hash(), &request(SPILLING_SQL))
        .await
        .expect_err("a missing spill directory must be refused");

    assert!(
        matches!(err, SqlError::SpillUnavailable(_)),
        "a missing spill directory must fail SpillUnavailable; got {err:?}"
    );
    assert!(
        !missing.exists(),
        "the executor must never create the configured spill directory"
    );
}

/// ADR-0954 requirement 4, fail closed: an ineligible plan (order-dependent
/// float aggregation) over budget is still refused with a memory-pool
/// exhaustion, NOT a spill, even though spill is configured. No scratch
/// subdirectory is ever created for it.
#[tokio::test]
async fn an_ineligible_float_aggregation_over_budget_is_refused_and_never_spills() {
    let tenant = tenant_id("acme");
    let specs = overlapping_series_specs(LONG_ROWS, SHORT_ROWS);
    let scratch = tempfile::tempdir().expect("scratch root");

    let fixture = Fixture::build(
        Arc::new(MemoryStore::new()),
        &[(&tenant, &specs)],
        spill_config(
            scratch.path().to_path_buf(),
            AMPLE_SCRATCH_BYTES,
            TIGHT_QUERY_BYTES,
        ),
        1 << 40,
    )
    .await;

    let err = fixture
        .executor
        .execute(tenant.hash(), &request(INELIGIBLE_SQL))
        .await
        .expect_err("an ineligible float aggregation over budget must be refused");

    assert!(
        matches!(err, SqlError::ResourcesExhausted(_)),
        "an ineligible plan must be refused with the memory-pool exhaustion, \
         not any spill-specific error; got {err:?}"
    );
    assert!(
        !matches!(
            err,
            SqlError::SpillBudgetExhausted(_) | SqlError::SpillUnavailable(_)
        ),
        "an ineligible plan must not reach any spill path; got {err:?}"
    );
    assert!(
        spill_subdirs(scratch.path()).is_empty(),
        "an ineligible plan must never create a scratch subdirectory"
    );
}

/// A memory budget no plan-shape test can exhaust: the two cases below only
/// plan, they never drain a stream, so the budget must not be part of what they
/// measure.
const PLAN_SHAPE_QUERY_BYTES: usize = 1 << 30;

/// The config for the two plan-shape cases: aggregate repartitioning armed
/// (`parallel_final_aggregation`, ADR-0094) and the default multi-partition
/// scan, so `EnforceDistribution` is free to insert a hash `RepartitionExec`.
/// `spill` is the one variable between the control and the subject.
fn parallel_config(spill: Option<SpillConfig>) -> SqlConfig {
    SqlConfig {
        // The default `fetch_concurrency` (8) becomes `target_partitions`, so
        // there is more than one partition to repartition across. Pinning it to
        // 1 the way `spill_config` does would make the control vacuous.
        engine: util::engine_config(),
        max_query_bytes: PLAN_SHAPE_QUERY_BYTES,
        parallel_final_aggregation: true,
        skip_partial_aggregation: true,
        late_materialization_extra_columns: None,
        // Issue #1402's rewrite is a `SqlConfig` field too; left on the shipped
        // default, since none of these fixtures plans a grouped top-k.
        bounded_topk_max_limit: Some(ravel_sql::DEFAULT_BOUNDED_TOPK_MAX_LIMIT),
        bounded_groups_max_limit: ravel_sql::DEFAULT_BOUNDED_GROUPS_MAX_LIMIT,
        bounded_top_keys_max_limit: ravel_sql::DEFAULT_BOUNDED_TOP_KEYS_MAX_LIMIT,
        first_attempt_min_partitions: ravel_sql::DEFAULT_FIRST_ATTEMPT_MIN_PARTITIONS,
        aggregate_partition_count: None,
        partition_topk_max_limit: Some(ravel_sql::DEFAULT_PARTITION_TOPK_MAX_LIMIT),
        bucketed_final_aggregation: None,
        spill,
        segment_timing: false,
        aggregate_reserve_ahead: ravel_sql::AggregateReserveAhead::DEFAULT,
        count_index_reads: false,
    }
}

/// The indented physical plan text for `sql`, planned through the real
/// `plan_pinned` path so the session it is planned in is the one the executor
/// built (spill decision, repartition knob, and all).
async fn physical_plan_text(
    fixture: &Fixture,
    tenant: &ravel_types::TenantId,
    sql: &str,
) -> String {
    let accounting = QueryAccounting::new();
    let snapshot = fixture.snapshot(tenant).await;
    let plan = fixture
        .executor
        .plan_pinned(tenant.hash(), snapshot, sql, &accounting, &[])
        .await
        .expect("the query plans")
        .create_physical_plan()
        .await
        .expect("the physical plan builds");
    format!(
        "{}",
        datafusion::physical_plan::displayable(plan.as_ref()).indent(false)
    )
}

/// ADR-0954's fail-closed argument, closed over the physical plan: a query
/// granted spill runs its final aggregation single-partitioned, so the
/// `RepartitionExec` that `parallel_final_aggregation` would otherwise
/// introduce is never in a plan whose disk manager is enabled.
///
/// This matters because the two permissions have different scopes. Eligibility
/// is decided by a predicate over the LOGICAL plan
/// (`plan_is_spill_eligible`, an allowlist of logical nodes), but the disk
/// manager it arms belongs to the session: every operator in the physical plan
/// may then spill. `RepartitionExec` spills in DataFusion 55 -- its output
/// channels fall back to a `SpillPool` when the pool refuses their reservation,
/// which is where the `SpillPool (DiskManager is disabled)` message in
/// `tests/memory_pool_attribution.rs` comes from -- and no predicate in this
/// crate has classified an exchange spill's exactness.
///
/// The control half of the test is what makes it non-vacuous: the same
/// statement, the same fixture, the same `parallel_final_aggregation`, spill
/// off, DOES get the hash repartition and a `FinalPartitioned` aggregate.
#[tokio::test]
async fn a_spill_enabled_query_gets_no_unclassified_repartition_exec() {
    let tenant = tenant_id("acme");
    // Two segments is enough: this case reads plan shape, not data.
    let specs = overlapping_series_specs(SEG_ROWS * 2, SEG_ROWS);
    let scratch = tempfile::tempdir().expect("scratch root");

    // Control: spill off. The statement is exact-typed (integer `count`, a
    // non-float `ts` key), so the aggregate repartition fires.
    let control = Fixture::build(
        Arc::new(MemoryStore::new()),
        &[(&tenant, &specs)],
        parallel_config(None),
        1 << 40,
    )
    .await;
    let control_plan = physical_plan_text(&control, &tenant, SPILLING_SQL).await;
    assert!(
        control_plan.contains("RepartitionExec: partitioning=Hash"),
        "the control must repartition, else this test proves nothing about the \
         spill grant; got:\n{control_plan}"
    );
    assert!(
        control_plan.contains("AggregateExec: mode=FinalPartitioned"),
        "the control's final aggregate must be the fanned-out one; got:\n{control_plan}"
    );
    // Issue #4014: the default floor widened the control's exchange from the
    // session's 8 to 16; the subject below has no exchange for it to widen.
    assert!(
        control_plan.contains(", 16), input_partitions=8"),
        "the control's exchange is at the first-attempt floor; got:\n{control_plan}"
    );

    // Subject: the identical statement with spill configured. Eligible, so the
    // disk manager is enabled for the whole session.
    let fixture = Fixture::build(
        Arc::new(MemoryStore::new()),
        &[(&tenant, &specs)],
        parallel_config(Some(SpillConfig {
            dir: scratch.path().to_path_buf(),
            max_bytes: AMPLE_SCRATCH_BYTES,
            merge_fan_in: DEFAULT_SPILL_MERGE_FAN_IN,
        })),
        1 << 40,
    )
    .await;

    let accounting = QueryAccounting::new();
    let snapshot = fixture.snapshot(&tenant).await;
    let pinned = fixture
        .executor
        .plan_pinned(tenant.hash(), snapshot, SPILLING_SQL, &accounting, &[])
        .await
        .expect("the eligible query plans");
    // Spill really was granted: this is the case the finding is about, not a
    // query that was refused spill and trivially has no repartition.
    assert_eq!(
        spill_subdirs(scratch.path()).len(),
        1,
        "the subject must have been granted spill (one scratch subdirectory)"
    );

    let plan = pinned
        .create_physical_plan()
        .await
        .expect("the physical plan builds");
    let text = format!(
        "{}",
        datafusion::physical_plan::displayable(plan.as_ref()).indent(false)
    );
    assert!(
        !text.contains("RepartitionExec"),
        "a spill-enabled plan must contain no RepartitionExec: the eligibility \
         predicate classified logical nodes, and an enabled disk manager would \
         grant spill to this unclassified exchange too; got:\n{text}"
    );
    assert!(
        !text.contains("FinalPartitioned"),
        "a spill-enabled plan must keep the single-partition final aggregate; \
         got:\n{text}"
    );
    // The aggregate that spill exists for is still there and still able to
    // spill. `mode=Single` is a NON-partial aggregate mode, and DataFusion 55
    // runs it as a `SingleHashAggregateStream`, which spills whenever the disk
    // manager can create temporary files (`aggregates/single_stream.rs`); it is
    // `mode=Partial` that emits early instead of spilling. So dropping the
    // exchange costs parallelism, not the spill.
    assert!(
        text.contains("AggregateExec: mode=Single"),
        "the spill-enabled plan must still carry the grouped aggregate as a \
         single-partition (non-partial) stage, which is the mode that spills; \
         got:\n{text}"
    );
}

/// ADR-0954 requirement 9: with spill unset (the shipped default), an eligible
/// high-cardinality aggregation over budget reproduces the pre-ADR behavior
/// exactly -- a typed `ResourcesExhausted` re-attributed from the disabled disk
/// manager, its `DiskManager is disabled` marker rewritten to the pool's own
/// occupancy. This is the same assertion the pre-spill coverage makes, restated
/// here so a regression in the default path fails in the spill suite too.
#[tokio::test]
async fn spill_off_reproduces_todays_refusal() {
    let tenant = tenant_id("acme");
    let specs = overlapping_series_specs(LONG_ROWS, SHORT_ROWS);

    let config = SqlConfig {
        engine: util::engine_config(),
        max_query_bytes: TIGHT_QUERY_BYTES,
        parallel_final_aggregation: false,
        skip_partial_aggregation: true,
        late_materialization_extra_columns: None,
        // Issue #1402's rewrite is a `SqlConfig` field too; left on the shipped
        // default, since none of these fixtures plans a grouped top-k.
        bounded_topk_max_limit: Some(ravel_sql::DEFAULT_BOUNDED_TOPK_MAX_LIMIT),
        bounded_groups_max_limit: ravel_sql::DEFAULT_BOUNDED_GROUPS_MAX_LIMIT,
        bounded_top_keys_max_limit: ravel_sql::DEFAULT_BOUNDED_TOP_KEYS_MAX_LIMIT,
        first_attempt_min_partitions: ravel_sql::DEFAULT_FIRST_ATTEMPT_MIN_PARTITIONS,
        aggregate_partition_count: None,
        partition_topk_max_limit: Some(ravel_sql::DEFAULT_PARTITION_TOPK_MAX_LIMIT),
        bucketed_final_aggregation: None,
        spill: None,
        segment_timing: false,
        aggregate_reserve_ahead: ravel_sql::AggregateReserveAhead::DEFAULT,
        count_index_reads: false,
    };
    assert_eq!(config.spill, None, "this case is the spill-off default");

    let fixture = Fixture::build(
        Arc::new(MemoryStore::new()),
        &[(&tenant, &specs)],
        config,
        1 << 40,
    )
    .await;

    let err = fixture
        .executor
        .execute(tenant.hash(), &request(SPILLING_SQL))
        .await
        .expect_err("with spill off the aggregation over budget must be refused");

    assert!(
        matches!(err, SqlError::ResourcesExhausted(_)),
        "spill off must reproduce the typed refusal; got {err:?}"
    );
    // The re-attribution the disabled disk manager path produces: DataFusion's
    // own `DiskManager is disabled` wording is replaced by the pool's occupancy.
    let SqlError::ResourcesExhausted(msg) = &err else {
        unreachable!("asserted above");
    };
    assert!(
        !msg.contains("DiskManager is disabled"),
        "the disabled-disk-manager marker must be re-attributed away; got {msg:?}"
    );
}

/// ADR-0954 requirement 7, the cancellation path: a spilling query whose stream
/// is dropped mid-flight still removes its scratch. Driven through the lower
/// level `plan_pinned`/`execute` so the stream can be dropped after a single
/// poll rather than drained.
#[tokio::test]
async fn a_cancelled_spilling_stream_cleans_up_its_scratch() {
    let tenant = tenant_id("acme");
    let specs = overlapping_series_specs(LONG_ROWS, SHORT_ROWS);
    let scratch = tempfile::tempdir().expect("scratch root");

    let fixture = Fixture::build(
        Arc::new(MemoryStore::new()),
        &[(&tenant, &specs)],
        spill_config(
            scratch.path().to_path_buf(),
            AMPLE_SCRATCH_BYTES,
            TIGHT_QUERY_BYTES,
        ),
        1 << 40,
    )
    .await;

    let accounting = QueryAccounting::new();
    let snapshot = fixture.snapshot(&tenant).await;
    let pinned = fixture
        .executor
        .plan_pinned(tenant.hash(), snapshot, SPILLING_SQL, &accounting, &[])
        .await
        .expect("the eligible query plans and creates its scratch");

    // The scratch subdirectory exists once the eligible query is planned.
    assert_eq!(
        spill_subdirs(scratch.path()).len(),
        1,
        "an eligible planned query must have created exactly one scratch subdirectory"
    );

    let mut stream = pinned.execute().await.expect("the stream starts");
    // Poll once, then abandon the stream mid-flight (the cancellation path).
    let _ = stream.next().await;
    drop(stream);

    assert!(
        spill_subdirs(scratch.path()).is_empty(),
        "a cancelled spilling stream must remove its scratch on drop"
    );
}

/// ADR-0954 requirement 1 and its implementation-constraint measurement: a
/// spilling aggregation's pool-accounted peak reservation stays within the
/// configured cap (plus [`SPILL_POOL_PEAK_OVERHEAD_BYTES`], which is zero
/// because `try_grow` is a hard cap), and the measured peak is reported against
/// that cap.
///
/// The asserted quantity is the pool-accounted peak, which is what requirement 1
/// governs and the only bound established by reasoning: `try_grow` refuses any
/// reservation past the cap, and DataFusion 55's single-stage aggregate
/// reserves its sort headroom together with the group state on every grow,
/// then frees the state before it sorts and spills, so no pool-accounted byte
/// exceeds the ceiling. Process RSS is
/// deliberately NOT asserted here: the ADR notes the pool-to-RSS gap (allocator
/// overhead, Arrow rounding, the emitted-batch-plus-sort peak) is not bounded by
/// reasoning, and on a shared multi-test process the resident set is dominated
/// by the harness and any concurrent build, so a tight RSS band would measure
/// the host, not the query. The pool-accounted peak is the deterministic,
/// gate-stable bound; the report records the real figure.
#[tokio::test]
async fn the_spilling_aggregation_holds_its_pool_accounted_peak_under_the_cap() {
    let keys = count_varying_keys(IN_MEMORY_GROUPS, IN_MEMORY_DOUBLED);
    let scratch = tempfile::tempdir().expect("scratch root");

    let run = run_grouped_count(
        scratch.path(),
        &keys,
        IN_MEMORY_SPILL_BYTES,
        AMPLE_SCRATCH_BYTES,
    )
    .await;

    let cap = IN_MEMORY_SPILL_BYTES as u64;
    eprintln!(
        "spill peak measurement: pool_peak={} bytes, cap={cap} bytes, spill_files={}",
        run.peak_pool_bytes, run.spill_files,
    );

    assert!(
        run.spill_files > 0,
        "this test's subject must actually spill; wrote {} files",
        run.spill_files
    );
    assert!(
        run.peak_pool_bytes <= cap + SPILL_POOL_PEAK_OVERHEAD_BYTES,
        "the pool-accounted peak {} must stay within the configured cap {cap} \
         (+{SPILL_POOL_PEAK_OVERHEAD_BYTES} overhead); a value above the cap \
         means try_grow's hard limit leaked (ADR-0954 requirement 1)",
        run.peak_pool_bytes,
    );
    assert!(
        run.peak_pool_bytes > 0,
        "the pool-accounted peak must be observed, not left at zero"
    );
}

/// Distinct `(a, b)` groups in the q33 fixture, and how many of them (the
/// lowest group numbers) appear three times rather than once. Those
/// [`Q33_TOP_GROUPS`] groups share the top count, so `ORDER BY c DESC LIMIT
/// 10` picks ten of them, and which ten is decided by the tie order alone.
const Q33_GROUPS: u64 = 200_000;
const Q33_TOP_GROUPS: u64 = 500;
const Q33_ROWS: u64 = Q33_GROUPS + 2 * Q33_TOP_GROUPS;

/// The rows of group `g`: `a = "a<g>"` (zero padded, so string order is
/// group order), `b = "b<g mod 3>"`, `x = 1`, `y = g`, and `w = g` as an
/// `Int32`. `x` is constant so `sum(x)` equals the count and decides no tie,
/// and `avg(y)` (or `avg(w)`) is the group's own number, which shows which
/// groups won.
fn q33_row(g: u64) -> (String, String, i64, i64, i32) {
    let y = i64::try_from(g).expect("small");
    let w = i32::try_from(g).expect("small");
    (format!("a{g:07}"), format!("b{}", g % 3), 1, y, w)
}

/// The q33 table as one Parquet object of 8,192-row row groups. Groups are
/// written in a scrambled order (a stride coprime to [`Q33_GROUPS`]), and the
/// two extra rows of each top group are appended at the end, so neither the
/// arrival order nor a hash order coincides with the sorted order.
fn q33_parquet() -> bytes::Bytes {
    q33_parquet_with_groups(Q33_GROUPS).0
}

/// [`q33_parquet`] over `group_count` groups, which must be coprime to the
/// 7,919 stride, with its row count.
fn q33_parquet_with_groups(group_count: u64) -> (bytes::Bytes, u64) {
    use datafusion::arrow::array::{ArrayRef, Int32Array, StringArray};
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::WriterProperties;

    let mut groups: Vec<u64> = (0..group_count)
        .map(|i| (i * 7_919) % group_count)
        .collect();
    groups.extend((0..Q33_TOP_GROUPS).rev());
    groups.extend(0..Q33_TOP_GROUPS);
    let rows: Vec<_> = groups.into_iter().map(q33_row).collect();
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Utf8, false),
        Field::new("b", DataType::Utf8, false),
        Field::new("x", DataType::Int64, false),
        Field::new("y", DataType::Int64, false),
        Field::new("w", DataType::Int32, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| &r.0))) as ArrayRef,
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| &r.1))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.3))),
            Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.4))),
        ],
    )
    .expect("batch");
    let properties = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_max_row_group_row_count(Some(8_192))
        .build();
    let mut out = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut out, schema, Some(properties)).expect("writer");
    writer.write(&batch).expect("write");
    writer.close().expect("close");
    (bytes::Bytes::from(out), rows.len() as u64)
}

/// An executor over `config` whose tenant [`q33_tenant`] has one Parquet
/// table, `q33`, made of `file`.
///
/// Parquet, not RSEG: an RSEG scan holds each decoded segment as one
/// non-spillable reservation in the query's own pool (see the module note), so
/// on a scanned `samples` table the scan rather than the aggregate is what
/// meets the budget. The Parquet scan leaves the pool to the aggregate, whose
/// string group keys are accounted at their real size, so a budget below the
/// aggregate's demand makes the aggregate the operator that spills.
async fn q33_executor(config: SqlConfig, file: &bytes::Bytes) -> Arc<ravel_sql::SqlExecutor> {
    q33_executor_in(
        config,
        file,
        Arc::new(ravel_memory::MemoryBudget::unlimited()),
    )
    .await
}

/// [`q33_executor`] whose tenant accountants charge `process` as the
/// process-wide memory budget.
async fn q33_executor_in(
    config: SqlConfig,
    file: &bytes::Bytes,
    process: Arc<ravel_memory::MemoryBudget>,
) -> Arc<ravel_sql::SqlExecutor> {
    q33_executor_with_store(config, file, process, Arc::new(MemoryStore::new())).await
}

/// [`q33_executor_in`] over `ravel` as the Ravel object store, which holds
/// the table's catalog entries; the Parquet file stays in its own lake store.
async fn q33_executor_with_store(
    config: SqlConfig,
    file: &bytes::Bytes,
    process: Arc<ravel_memory::MemoryBudget>,
    ravel: Arc<dyn ravel_object_store::ObjectStoreBackend>,
) -> Arc<ravel_sql::SqlExecutor> {
    parquet_table_executor(config, &[(file.clone(), Q33_ROWS)], process, ravel, "q33").await
}

/// [`q33_executor_in`] sizing its reserve-ahead envelopes as on a host of
/// `parallelism` cores (`SqlExecutor::with_envelope_parallelism`).
async fn q33_executor_at_parallelism(
    config: SqlConfig,
    file: &bytes::Bytes,
    process: Arc<ravel_memory::MemoryBudget>,
    parallelism: std::num::NonZeroUsize,
) -> Arc<ravel_sql::SqlExecutor> {
    Arc::new(
        build_parquet_table_executor(
            config,
            &[(file.clone(), Q33_ROWS)],
            process,
            Arc::new(MemoryStore::new()),
            "q33",
        )
        .await
        .with_envelope_parallelism(parallelism),
    )
}

/// [`q33_executor_with_store`] for a Parquet table named `table` made of
/// `files`, each given with its row count. A spill-enabled plan does not
/// split a file across partitions, so each file is at most one partition.
async fn parquet_table_executor(
    config: SqlConfig,
    files: &[(bytes::Bytes, u64)],
    process: Arc<ravel_memory::MemoryBudget>,
    ravel: Arc<dyn ravel_object_store::ObjectStoreBackend>,
    table: &str,
) -> Arc<ravel_sql::SqlExecutor> {
    Arc::new(build_parquet_table_executor(config, files, process, ravel, table).await)
}

/// [`parquet_table_executor`] before it is shared.
async fn build_parquet_table_executor(
    config: SqlConfig,
    files: &[(bytes::Bytes, u64)],
    process: Arc<ravel_memory::MemoryBudget>,
    ravel: Arc<dyn ravel_object_store::ObjectStoreBackend>,
    table: &str,
) -> ravel_sql::SqlExecutor {
    use std::collections::{BTreeMap, HashMap};

    use ravel_object_store::{ObjectStoreBackend, PutOptions};
    use ravel_pqtable::clock::FixedClock;
    use ravel_pqtable::manifest::ParquetFile;
    use ravel_pqtable::writer::{self, Intent};
    use ravel_query::{GetLimiter, LogSegmentFetcher, SegmentFetcher};
    use ravel_sql::{
        DEFAULT_PARQUET_METADATA_CACHE_BYTES, ExternalStoreMap, ParquetSources, SpanSegmentFetcher,
        SqlExecutor,
    };

    const PROFILE: &str = "lake";
    const GRANT: &str = "s3://lake/t";
    const NOW: i64 = 1_700_000_000_000_000_000;
    let tenant = q33_tenant();
    let lake = Arc::new(MemoryStore::new());
    let mut parquet_files = Vec::new();
    for (index, (file, row_count)) in files.iter().enumerate() {
        let key = format!("t/{table}/{index}.parquet");
        let put = lake
            .put(&key, file.clone(), PutOptions::default())
            .await
            .expect("put");
        let mut word = [0u8; 4];
        word.copy_from_slice(&file[file.len() - 8..file.len() - 4]);
        parquet_files.push(ParquetFile {
            profile: PROFILE.to_string(),
            bucket: "lake".to_string(),
            key: key.as_bytes().to_vec(),
            size: file.len() as u64,
            etag: put.etag.0,
            version: String::new(),
            row_count: *row_count,
            footer_len: u32::from_le_bytes(word),
        });
    }
    ravel_pqtable::grants::add(
        ravel.as_ref(),
        &tenant,
        PROFILE,
        GRANT,
        "test",
        &FixedClock::new(NOW),
    )
    .await
    .expect("grant");
    writer::apply(
        ravel.as_ref(),
        &tenant,
        table,
        Intent::Create {
            if_not_exists: false,
            location: format!("{GRANT}/{table}/"),
            grant: GRANT.to_string(),
            files: parquet_files,
            options: BTreeMap::new(),
            created_by: "test".to_string(),
            statement: format!("CREATE EXTERNAL TABLE {table} ..."),
        },
        &FixedClock::new(NOW),
        60_000,
    )
    .await
    .expect("create");
    let external = Arc::new(ExternalStoreMap::new(HashMap::from([(
        PROFILE.to_string(),
        lake as Arc<dyn ObjectStoreBackend>,
    )]))) as Arc<dyn ravel_sql::ExternalStores>;
    let sources = ParquetSources::new(
        Arc::clone(&ravel),
        Some(external),
        Arc::new(GetLimiter::new(8).expect("limiter")),
        None,
        DEFAULT_PARQUET_METADATA_CACHE_BYTES,
    );
    let catalog = Arc::new(
        ravel_catalog::Catalog::new(Arc::clone(&ravel), ravel_catalog::CatalogConfig::default())
            .expect("catalog"),
    );
    SqlExecutor::new(
        catalog,
        SegmentFetcher::new(Arc::clone(&ravel)),
        LogSegmentFetcher::new(Arc::clone(&ravel)),
        SpanSegmentFetcher::new(Arc::clone(&ravel)),
        config,
        1 << 40,
    )
    .with_parquet_sources(sources)
    .with_process_memory_budget(process)
}

fn q33_tenant() -> ravel_types::TenantHash {
    tenant_id("q33").hash()
}

/// One executed top-ten statement: each row rendered as `col|col|...` in
/// result order, and what the query reported about spill and memory.
struct TopTen {
    rows: Vec<String>,
    batches: Vec<RecordBatch>,
    spill_files: u64,
    spill_rows_written: u64,
    spill_retries: u32,
    /// The first attempt's refusal class, when a spill retry answered.
    first_refusal: Option<&'static str>,
    /// The spill retry's bytes written, when a spill retry answered.
    spill_retry_bytes_written: Option<u64>,
    /// The spill-budget share the retry reserved, when a spill retry answered.
    spill_retry_share_bytes: Option<u64>,
    peak_pool_bytes: u64,
}

impl TopTen {
    /// The bit pattern of every value of the `Float64` column `index`, in
    /// result order, read from the result batches rather than their rendering.
    fn column_f64_bits(&self, index: usize) -> Vec<u64> {
        use datafusion::arrow::array::Float64Array;
        self.batches
            .iter()
            .flat_map(|batch| {
                let column = batch
                    .column(index)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .expect("the column is Float64");
                (0..column.len())
                    .map(|row| column.value(row).to_bits())
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    /// Column `index` of every row, parsed as a number.
    fn column_f64(&self, index: usize) -> Vec<f64> {
        self.rows
            .iter()
            .map(|row| {
                row.split('|')
                    .nth(index)
                    .expect("the row has the column")
                    .parse()
                    .expect("the column is a number")
            })
            .collect()
    }
}

async fn run_top_ten(executor: &ravel_sql::SqlExecutor, sql: &str) -> TopTen {
    try_run_top_ten(executor, sql)
        .await
        .expect("the top-ten statement completes")
}

/// [`run_top_ten`] returning the statement's error instead of panicking.
async fn try_run_top_ten(executor: &ravel_sql::SqlExecutor, sql: &str) -> Result<TopTen, SqlError> {
    use datafusion::arrow::util::display::array_value_to_string;

    let outcome = executor.execute(q33_tenant(), &request(sql)).await?;
    let mut rows = Vec::new();
    for batch in outcome.output.batches() {
        for row in 0..batch.num_rows() {
            let cells: Vec<String> = batch
                .columns()
                .iter()
                .map(|column| array_value_to_string(column, row).expect("renderable"))
                .collect();
            rows.push(cells.join("|"));
        }
    }
    Ok(TopTen {
        rows,
        batches: outcome.output.batches().to_vec(),
        spill_files: outcome.stats.spill.files,
        spill_rows_written: outcome.stats.spill.rows_written,
        spill_retries: outcome.stats.spill_retries,
        first_refusal: outcome.stats.spill_retry.map(|r| r.first_refusal),
        spill_retry_bytes_written: outcome.stats.spill_retry.map(|r| r.spill_bytes_written),
        spill_retry_share_bytes: outcome.stats.spill_retry.and_then(|r| r.share_bytes),
        peak_pool_bytes: outcome.accounting.peak_intermediate_bytes,
    })
}

/// Run `sql` over the q33 table three times: in memory under
/// [`AMPLE_QUERY_BYTES`], with spill forced by a per-query pool of half the
/// in-memory run's measured peak, and with spill not configured at all.
/// Asserts that only the second run spilled and that the third returned the
/// first's rows, and returns `(spilled, in_memory)`.
///
/// Half, not less: DataFusion 55's single-stage aggregate replays its spill
/// runs through a merge that reserves read buffers for as many runs as the
/// pool will seat, and the ordered final aggregate behind it then needs room
/// for its own table. At a quarter or a third of the peak that table's grow is
/// refused. With spill off the same statement is refused at half its peak.
async fn spilled_and_in_memory(sql: &str) -> (TopTen, TopTen) {
    let file = q33_parquet();
    let scratch = tempfile::tempdir().expect("scratch root");
    let config = |query_bytes| {
        spill_config(
            scratch.path().to_path_buf(),
            AMPLE_SCRATCH_BYTES,
            query_bytes,
        )
    };
    let in_memory = run_top_ten(&*q33_executor(config(AMPLE_QUERY_BYTES), &file).await, sql).await;
    let budget = usize::try_from(in_memory.peak_pool_bytes / 2).expect("fits");
    let spilled = run_top_ten(&*q33_executor(config(budget), &file).await, sql).await;

    eprintln!(
        "q33 top ten: in-memory peak={} budget={budget} spill files={} rows_written={} \
         of {Q33_GROUPS} groups",
        in_memory.peak_pool_bytes, spilled.spill_files, spilled.spill_rows_written
    );
    assert_eq!(
        (in_memory.spill_files, in_memory.spill_rows_written),
        (0, 0),
        "the ample-budget run must not spill"
    );
    // The aggregate writes at most one state row per input row while it
    // consumes its input, and the merge of its spill files may write each of
    // those once more (measured: 2 files, 200,350 rows).
    assert!(
        spilled.spill_files >= 1
            && spilled.spill_rows_written >= Q33_GROUPS / 2
            && spilled.spill_rows_written <= 2 * Q33_ROWS,
        "under half its in-memory peak the aggregate must spill at least half of \
         its {Q33_GROUPS} groups' state, and at most two state rows per input row: \
         files={} rows_written={}",
        spilled.spill_files,
        spilled.spill_rows_written
    );
    assert!(
        spilled.peak_pool_bytes <= budget as u64,
        "the spilled run stays inside its pool"
    );

    let mut spill_off = config(AMPLE_QUERY_BYTES);
    spill_off.spill = None;
    let spill_off = run_top_ten(&*q33_executor(spill_off, &file).await, sql).await;
    assert_eq!(
        spill_off.rows, in_memory.rows,
        "with spill off the statement returns the same rows in the same order"
    );
    (spilled, in_memory)
}

/// The group numbers of the ten groups a total `(c DESC, a, b)` order puts
/// first: the ten lowest of the [`Q33_TOP_GROUPS`] groups that share the top
/// count.
fn q33_expected_top_ten() -> Vec<f64> {
    (0..10).map(|g| g as f64).collect()
}

/// Issue #2416: the q33 shape over a table where 500 groups share the top
/// count returns the same ten rows, in the same order, with spill forced and
/// in memory, and those rows are the ten lowest `(a, b)` among the tied
/// groups: the tiebreak is the group keys, ascending.
#[tokio::test]
async fn the_q33_top_ten_is_identical_spilled_and_in_memory() {
    let sql = "SELECT a, b, count(*) AS c, sum(x) AS sx, avg(y) AS ay FROM q33 \
               GROUP BY a, b ORDER BY c DESC LIMIT 10";
    let (spilled, in_memory) = spilled_and_in_memory(sql).await;
    assert_eq!(spilled.rows, in_memory.rows, "row for row");
    assert_eq!(spilled.column_f64(4), q33_expected_top_ten());
    assert_eq!(spilled.rows[0], "a0000000|b0|3|3|0.0");
}

/// Issue #2416: the projection alias `a` is `sum(x)`, not the group key
/// `q33.a`, which the projection drops. `sum(x)` equals the count, so a sort
/// key that took the alias for the key would tie across every top group with
/// the same `b`, and the ten picked would depend on the run.
#[tokio::test]
async fn an_alias_named_like_a_group_key_gives_the_same_top_ten_spilled_or_not() {
    let sql = "SELECT sum(x) AS a, b, count(*) AS c, avg(y) AS ay FROM q33 \
               GROUP BY q33.a, b ORDER BY c DESC LIMIT 10";
    let (spilled, in_memory) = spilled_and_in_memory(sql).await;
    assert_eq!(spilled.rows, in_memory.rows, "row for row");
    assert_eq!(spilled.column_f64(3), q33_expected_top_ten());
}

/// The same on the already-present check: the sort term `a` is the
/// `count(*)` alias, which covers no group key.
#[tokio::test]
async fn an_order_by_alias_named_like_a_group_key_gives_the_same_top_ten_spilled_or_not() {
    let sql = "SELECT b, count(*) AS a, avg(y) AS ay FROM q33 \
               GROUP BY q33.a, b ORDER BY a DESC LIMIT 10";
    let (spilled, in_memory) = spilled_and_in_memory(sql).await;
    assert_eq!(spilled.rows, in_memory.rows, "row for row");
    assert_eq!(spilled.column_f64(2), q33_expected_top_ten());
}

/// Issue #2416: `avg` over an `Int32` column is spill-exact only once the
/// analyzer has coerced its argument to `Int64`, so the plan `ctx.sql`
/// returns, before analysis, is not spill-eligible even apart from its sort
/// order. The executed plan's tiebreak rewrite is gated on the `Sort`'s shape,
/// group key types and aggregate function names, never argument types, so it
/// still makes the order total, the
/// executed-plan re-check passes, and the statement spills with the same top
/// ten as in memory and with spill off.
///
/// Prove-the-test: gate the executed-plan rewrite on
/// `plan_is_spill_eligible_ignoring_sort_order(&plan)` again and the re-check
/// fails, so the half-budget run is refused with `ResourcesExhausted`
/// instead of spilling; gate it on a shape check that also requires every
/// `avg` argument to resolve to `Int64` and the same refusal follows.
#[tokio::test]
async fn an_int32_average_gets_the_tie_order_and_spills_with_the_same_top_ten() {
    let sql = "SELECT a, b, count(*) AS c, avg(w) AS aw FROM q33 \
               GROUP BY a, b ORDER BY c DESC LIMIT 10";
    let (spilled, in_memory) = spilled_and_in_memory(sql).await;
    assert_eq!(spilled.rows, in_memory.rows, "row for row");
    assert_eq!(spilled.column_f64(3), q33_expected_top_ten());
    assert_eq!(spilled.rows[0], "a0000000|b0|3|0.0");
}

/// Issue #2416: a statement the tie-order rewrite cannot apply to (its own
/// column already carries the reserved tiebreak name, so the rebuilt
/// projection does not validate) still runs, with spill disabled. Under an
/// ample budget it answers; under a budget the aggregate cannot fit in, it is
/// refused with the memory-pool exhaustion a spill-disabled query gets, not
/// with a planning error and not by spilling a Sort whose key is not total.
#[tokio::test]
async fn a_statement_the_rewrite_cannot_apply_to_runs_with_spill_disabled() {
    let sql = "SELECT b, count(*) AS c, sum(x) AS __ravel_tiebreak_0 FROM q33 \
               GROUP BY a, b ORDER BY c DESC LIMIT 10";
    let file = q33_parquet();
    let scratch = tempfile::tempdir().expect("scratch root");
    let config = |query_bytes| {
        spill_config(
            scratch.path().to_path_buf(),
            AMPLE_SCRATCH_BYTES,
            query_bytes,
        )
    };

    let in_memory = run_top_ten(&*q33_executor(config(AMPLE_QUERY_BYTES), &file).await, sql).await;
    assert_eq!(in_memory.rows.len(), 10);
    assert_eq!(in_memory.spill_files, 0);

    let budget = usize::try_from(in_memory.peak_pool_bytes / 4).expect("fits");
    let err = q33_executor(config(budget), &file)
        .await
        .execute(q33_tenant(), &request(sql))
        .await
        .expect_err("with spill disabled the aggregate does not fit a quarter of its peak");
    assert!(
        matches!(err, SqlError::ResourcesExhausted(_)),
        "a spill-disabled query over budget is refused by the pool; got {err:?}"
    );
    assert!(
        spill_subdirs(scratch.path()).is_empty(),
        "a spill-disabled query never creates a scratch directory"
    );
}

/// The per-query pool the spilling run of [`spilled_and_unlimited`] gets, in
/// percent of the unlimited run's measured peak. The unlimited run is a first
/// attempt, planned without spill and with repartitioning, and peaks lower
/// than the repartition-free retry plan the spilling run answers on
/// (measured for the `min`/`max`/`avg` statement: 35,732,780 against
/// 44,482,860 bytes). 60 percent of the first is about half of the second,
/// the fraction [`spilled_and_in_memory`] explains.
const SPILL_BUDGET_PERCENT: u64 = 60;

/// Run `sql` over the q33 table under [`AMPLE_QUERY_BYTES`], a pool no run
/// over this fixture approaches, and again under a pool of
/// [`SPILL_BUDGET_PERCENT`] of the first run's peak. Asserts that the first
/// run did not spill and the second did (files and rows written both
/// nonzero) on its one spill retry, and returns `(spilled, unlimited)`.
async fn spilled_and_unlimited(sql: &str) -> (TopTen, TopTen) {
    let file = q33_parquet();
    let scratch = tempfile::tempdir().expect("scratch root");
    let config = |query_bytes| {
        spill_config(
            scratch.path().to_path_buf(),
            AMPLE_SCRATCH_BYTES,
            query_bytes,
        )
    };
    let unlimited = run_top_ten(&*q33_executor(config(AMPLE_QUERY_BYTES), &file).await, sql).await;
    let budget =
        usize::try_from(unlimited.peak_pool_bytes * SPILL_BUDGET_PERCENT / 100).expect("fits");
    let spilled = run_top_ten(&*q33_executor(config(budget), &file).await, sql).await;
    eprintln!(
        "issue #3899: unlimited peak={} budget={budget} spill files={} rows_written={}",
        unlimited.peak_pool_bytes, spilled.spill_files, spilled.spill_rows_written
    );
    assert_eq!(
        (
            unlimited.spill_files,
            unlimited.spill_rows_written,
            unlimited.spill_retries
        ),
        (0, 0, 0),
        "the unlimited run must not spill"
    );
    assert_eq!(
        spilled.spill_retries, 1,
        "the spilling run answers on its one spill retry"
    );
    assert!(
        spilled.spill_files > 0
            && spilled.spill_rows_written > 0
            && spilled.spill_retry_bytes_written.is_some_and(|b| b > 0),
        "under a pool of {SPILL_BUDGET_PERCENT} percent of its peak the statement must \
         spill: files={} rows_written={} retry bytes_written={:?}",
        spilled.spill_files,
        spilled.spill_rows_written,
        spilled.spill_retry_bytes_written
    );
    (spilled, unlimited)
}

/// Issue #3899: a grouped `MIN` of a string, `MAX` of an integer and `AVG`
/// of an `Int32` spills, and DataFusion's grouped-hash spill path, merging
/// the spilled partial states of Ravel's `min`/`max` and `avg`, returns the
/// unlimited run's result value for value, and the average bit for bit. Each
/// `k` group holds two rows (`y = 2k` and `2k + 1`, three times over for the
/// [`Q33_TOP_GROUPS`] lowest groups), so `min(a)` picks between two
/// different strings and `avg(w)` is `2k + 0.5`.
///
/// Prove-the-test: take `min` out of `aggregate_expr_is_spill_exact` and the
/// spilling run is refused with the spill-disabled `ResourcesExhausted`; set
/// [`SPILL_BUDGET_PERCENT`] to 100 and it never spills, failing the retry
/// assertion.
#[tokio::test]
async fn min_max_and_int32_avg_spill_with_the_unlimited_result() {
    let sql = "SELECT y / 2 AS k, min(a) AS mn, max(y) AS mx, avg(w) AS aw, count(*) AS c \
               FROM q33 GROUP BY y / 2 ORDER BY k";
    let (spilled, unlimited) = spilled_and_unlimited(sql).await;
    let groups = usize::try_from(Q33_GROUPS / 2).expect("fits");
    assert_eq!(unlimited.rows.len(), groups);
    assert_eq!(spilled.rows, unlimited.rows, "value for value, in order");
    assert_eq!(
        spilled.column_f64_bits(3),
        unlimited.column_f64_bits(3),
        "the average, bit for bit"
    );
    assert_eq!(spilled.rows[0], "0|a0000000|1|0.5|6");
    assert_eq!(spilled.rows[groups - 1], "99999|a0199998|199999|199998.5|2");
}

/// Issue #3899: the ClickBench row 29 shape (a `regexp_replace` group key,
/// `AVG(length(..))`, `COUNT(*)`, `MIN` of a string, `HAVING`, `ORDER BY` the
/// average, `LIMIT`) spills and returns the unlimited run's rows. The key
/// strips the leading `a`, so there is one group per `a` and the aggregate
/// holds [`Q33_GROUPS`] groups; the `HAVING` keeps the [`Q33_TOP_GROUPS`]
/// groups with three rows. Every `a` is eight characters, so the average
/// ties across all of them and the 25 rows returned are decided by the
/// tiebreak on the key alone.
#[tokio::test]
async fn the_clickbench_row_29_shape_spills_with_the_unlimited_result() {
    let sql = "SELECT regexp_replace(a, '^a([0-9]+)$', '\\1') AS k, \
               AVG(length(a)) AS l, COUNT(*) AS c, MIN(a) AS m FROM q33 WHERE a <> '' \
               GROUP BY k HAVING COUNT(*) > 1 ORDER BY l DESC LIMIT 25";
    let (spilled, unlimited) = spilled_and_unlimited(sql).await;
    assert_eq!(unlimited.rows.len(), 25);
    assert_eq!(spilled.rows, unlimited.rows, "value for value, in order");
    assert_eq!(
        spilled.column_f64_bits(1),
        unlimited.column_f64_bits(1),
        "the average, bit for bit"
    );
    assert_eq!(spilled.rows[0], "0000000|8.0|3|a0000000");
    assert_eq!(spilled.rows[24], "0000024|8.0|3|a0000024");
}

/// The spill-mode headroom's floor, `spill_mode_headroom`'s 64 MiB. A retry
/// whose per-query limit is no larger gets the plain query pool, so a test of
/// the spill-mode cap sets the limit to this plus the cap it wants.
const SPILL_MODE_HEADROOM_FLOOR_BYTES: usize = 64 << 20;

/// The spill-mode cap of [`the_clickbench_row_14_shape_spills_the_holder_and_answers_on_the_retry`],
/// in percent of the unlimited run's peak.
const ROW_14_CAP_PERCENT: u64 = 50;

/// The spill-mode cap of
/// [`the_clickbench_row_14_shape_replays_its_spill_within_a_70_percent_cap`],
/// in percent of the unlimited run's peak: with the spill merge fan-in
/// unbounded, the cap of the 30 to 100 percent sweep in issue #3899 at which
/// this shape's replay fails. At [`ROW_14_CAP_PERCENT`] it passes either way.
const ROW_14_REPLAY_CAP_PERCENT: u64 = 70;

/// Issue #3899 (M2), the ClickBench row 14 shape: `COUNT(DISTINCT a) GROUP BY
/// y / 2 ORDER BY u DESC LIMIT 10`, which DataFusion plans as an inner
/// aggregate over the 200,000 `(y / 2, a)` groups under an outer one over the
/// 100,000 `y / 2` groups, both able to spill on the retry. The process
/// budget is the unlimited run's peak, so the first attempt is refused by it
/// while the statement is the only one on it, and retries. The retry's spill-mode
/// cap is [`ROW_14_CAP_PERCENT`] of that peak, and the per-query limit stays
/// out of the way above it. The retry answers with the unlimited run's rows,
/// having spilled.
///
/// Prove-the-test: replace the fair-share admission in `spill_cap_admit` with
/// the whole-pool cap alone (`if after <= cap`) and the retry fails with
/// "query memory pool spill threshold reached: spill-capable consumers would
/// hold 6552498 bytes charged and enveloped, over the spill-mode cap
/// 6430850", asked by one aggregate while the other holds 4,382,780 bytes.
#[tokio::test]
async fn the_clickbench_row_14_shape_spills_the_holder_and_answers_on_the_retry() {
    row_14_answers_on_the_retry(ROW_14_CAP_PERCENT).await;
}

/// Issue #3899, the row 14 shape of
/// [`the_clickbench_row_14_shape_spills_the_holder_and_answers_on_the_retry`]
/// at a spill-mode cap of [`ROW_14_REPLAY_CAP_PERCENT`] of the unlimited
/// run's peak, with the merge fan-in at [`DEFAULT_SPILL_MERGE_FAN_IN`]. The
/// retry spills and answers with the unlimited run's rows.
///
/// Prove-the-test: set [`DEFAULT_SPILL_MERGE_FAN_IN`] to 0, DataFusion's
/// unbounded default, and the retry fails with "query memory pool spill
/// threshold reached: SingleHashAggregateStream[0] would hold 4628510 bytes
/// charged and enveloped, over its fair share 4501595 of the spill-mode cap
/// 9003190": with the merge free to seat a buffer for every run, the
/// aggregate replaying them grows past its share with no spill to fall back
/// on.
#[tokio::test]
async fn the_clickbench_row_14_shape_replays_its_spill_within_a_70_percent_cap() {
    row_14_answers_on_the_retry(ROW_14_REPLAY_CAP_PERCENT).await;
}

/// Runs the row 14 shape unlimited, then through the spill retry with the
/// process budget at the unlimited peak and a spill-mode cap of
/// `cap_percent` of it, and asserts the retry spilled and answered row for
/// row.
async fn row_14_answers_on_the_retry(cap_percent: u64) {
    let sql = "SELECT y / 2 AS k, COUNT(DISTINCT a) AS u FROM q33 GROUP BY y / 2 \
               ORDER BY u DESC LIMIT 10";
    let file = q33_parquet();
    let scratch = tempfile::tempdir().expect("scratch root");
    let config = |query_bytes| {
        spill_config(
            scratch.path().to_path_buf(),
            AMPLE_SCRATCH_BYTES,
            query_bytes,
        )
    };
    let unlimited = run_top_ten(&*q33_executor(config(AMPLE_QUERY_BYTES), &file).await, sql).await;
    assert_eq!(
        (unlimited.spill_retries, unlimited.spill_files),
        (0, 0),
        "the unlimited run answers on its first attempt"
    );
    let expected: Vec<String> = (0..10).map(|k| format!("{k}|2")).collect();
    assert_eq!(
        unlimited.rows, expected,
        "every k holds two distinct a, so the tiebreak on k decides the ten"
    );

    let cap = usize::try_from(unlimited.peak_pool_bytes * cap_percent / 100).expect("fits");
    let process = Arc::new(ravel_memory::MemoryBudget::new(unlimited.peak_pool_bytes));
    let spilled = run_top_ten(
        &*q33_executor_in(
            config(SPILL_MODE_HEADROOM_FLOOR_BYTES + cap),
            &file,
            process,
        )
        .await,
        sql,
    )
    .await;
    assert_eq!(
        (spilled.spill_retries, spilled.first_refusal),
        (1, Some("process_budget")),
        "the first attempt was refused by the process budget it dominated, and retried"
    );
    assert!(
        spilled.spill_files > 0 && spilled.spill_retry_bytes_written.is_some_and(|b| b > 0),
        "the retry spilled: files={} bytes_written={:?}",
        spilled.spill_files,
        spilled.spill_retry_bytes_written
    );
    assert_eq!(spilled.rows, unlimited.rows, "row for row");
}

/// Distinct `url` values in the row 35 fixture, and how many files (scan
/// partitions) they are split over.
const ROW_35_GROUPS: u64 = 200_000;
const ROW_35_FILES: u64 = 2;

/// The `url` of group `g`: about 100 bytes, zero padded so every group is
/// one distinct string of the same length.
fn row_35_url(g: u64) -> String {
    format!(
        "https://www.example.com/catalog/section/{g:07}/item?ref=clickbench&utm_source=row35&pad=xxxxxxxx"
    )
}

/// One file of the row 35 table: every group `g` with `g % ROW_35_FILES ==
/// file` once, and group `g < 10` another `11 - g` times, so groups 0 to 9
/// hold the ten highest counts, 12 down to 3, and the top ten is decided by
/// the counts alone. Returns the file and its row count.
fn row_35_parquet(file: u64) -> (bytes::Bytes, u64) {
    use datafusion::arrow::array::{ArrayRef, StringArray};
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::WriterProperties;

    let mut groups: Vec<u64> = (0..ROW_35_GROUPS)
        .map(|i| (i * 7_919) % ROW_35_GROUPS)
        .filter(|g| g % ROW_35_FILES == file)
        .collect();
    for g in (0..10).filter(|g| g % ROW_35_FILES == file) {
        groups.extend(std::iter::repeat_n(
            g,
            usize::try_from(11 - g).expect("small"),
        ));
    }
    let schema = Arc::new(Schema::new(vec![Field::new("url", DataType::Utf8, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(StringArray::from_iter_values(
            groups.iter().map(|&g| row_35_url(g)),
        )) as ArrayRef],
    )
    .expect("batch");
    let properties = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_max_row_group_row_count(Some(8_192))
        .build();
    let mut out = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut out, schema, Some(properties)).expect("writer");
    writer.write(&batch).expect("write");
    writer.close().expect("close");
    (bytes::Bytes::from(out), groups.len() as u64)
}

/// The spill-mode cap of [`the_clickbench_row_35_shape_spills_and_answers_on_the_retry`],
/// in percent of the unlimited run's peak: with the spill merge fan-in
/// unbounded, the cap of the 30 to 100 percent sweep in issue #3899 at which
/// this shape's retry fails.
const ROW_35_CAP_PERCENT: u64 = 50;

/// Issue #3899 (M3), the ClickBench row 35 shape: `SELECT 1, url, COUNT(*)
/// GROUP BY 1, url ORDER BY c DESC LIMIT 10` over a wide string key, scanned
/// in [`ROW_35_FILES`] partitions, run through the spill retry the way the
/// row 14 shape is, with the merge fan-in at [`DEFAULT_SPILL_MERGE_FAN_IN`].
/// The retry answers with the unlimited run's rows, having spilled.
///
/// Prove-the-test: set [`DEFAULT_SPILL_MERGE_FAN_IN`] to 0, DataFusion's
/// unbounded default, and the final aggregate's replay fails the retry with
/// "query memory pool spill threshold reached: spill-capable consumers would
/// hold 22758830 bytes charged and enveloped, over the spill-mode cap
/// 22444127", asked by `FinalHashAggregateStream[0]`, the M3 failure.
#[tokio::test]
async fn the_clickbench_row_35_shape_spills_and_answers_on_the_retry() {
    let sql = "SELECT 1, url, COUNT(*) AS c FROM row35 GROUP BY 1, url ORDER BY c DESC LIMIT 10";
    let files: Vec<_> = (0..ROW_35_FILES).map(row_35_parquet).collect();
    let scratch = tempfile::tempdir().expect("scratch root");
    let config = |query_bytes| {
        let mut config = spill_config(
            scratch.path().to_path_buf(),
            AMPLE_SCRATCH_BYTES,
            query_bytes,
        );
        config.engine.fetch_concurrency = usize::try_from(ROW_35_FILES).expect("small");
        // A Parquet table scans in more than one file group only for an
        // exact-typed statement with this on (ADR-2040 D6).
        config.parallel_final_aggregation = true;
        config
    };
    let executor = |config: SqlConfig, process: Arc<ravel_memory::MemoryBudget>| {
        parquet_table_executor(
            config,
            &files,
            process,
            Arc::new(MemoryStore::new()),
            "row35",
        )
    };
    let unlimited = run_top_ten(
        &*executor(
            config(AMPLE_QUERY_BYTES),
            Arc::new(ravel_memory::MemoryBudget::unlimited()),
        )
        .await,
        sql,
    )
    .await;
    assert_eq!(
        (unlimited.spill_retries, unlimited.spill_files),
        (0, 0),
        "the unlimited run answers on its first attempt"
    );
    let expected: Vec<String> = (0..10)
        .map(|g| format!("1|{}|{}", row_35_url(g), 12 - g))
        .collect();
    assert_eq!(unlimited.rows, expected);

    let cap = usize::try_from(unlimited.peak_pool_bytes * ROW_35_CAP_PERCENT / 100).expect("fits");
    let process = Arc::new(ravel_memory::MemoryBudget::new(unlimited.peak_pool_bytes));
    let spilled = run_top_ten(
        &*executor(config(SPILL_MODE_HEADROOM_FLOOR_BYTES + cap), process).await,
        sql,
    )
    .await;
    // Which check refuses the first attempt depends on the order the two
    // partitions' batches arrive in, so only the retry itself is pinned.
    assert_eq!(
        spilled.spill_retries, 1,
        "the first attempt was refused and retried: {:?}",
        spilled.first_refusal
    );
    assert!(
        spilled.spill_files > 0 && spilled.spill_retry_bytes_written.is_some_and(|b| b > 0),
        "the retry spilled: files={} bytes_written={:?}",
        spilled.spill_files,
        spilled.spill_retry_bytes_written
    );
    assert_eq!(spilled.rows, unlimited.rows, "row for row");
}

/// The per-query pool of [`a_reserve_ahead_refusal_of_a_spillable_aggregate_spills_on_the_retry`]:
/// ample against the statement's peak, so neither attempt is refused by the
/// query pool and the process budget is the only limit in play.
const RESERVE_AHEAD_QUERY_BYTES: usize = 256 * 1024 * 1024;

/// Issue #3899, the reserve-ahead trigger: with the process budget set to the
/// statement's own unlimited peak, the first attempt's final aggregate asks
/// the process ledger for its reserve-ahead envelope (up to 2.43 times the
/// grow it covers) and is refused. That refusal is a spill trigger: the retry
/// runs in a spill-mode pool, where the same refusal of a consumer that can
/// spill tells it to spill, and the statement answers with the unlimited
/// run's rows. With spill off the same budget fails the statement with the
/// reserve-ahead refusal.
///
/// This test does not pin the spill-mode branch of the reserve-ahead refusal
/// in `memory.rs`: DataFusion's aggregate spills on any `ResourcesExhausted`
/// once a disk manager is configured, so the retry spills and answers with
/// either message. The unit test
/// `a_spill_mode_reserve_ahead_refusal_of_a_spillable_aggregate_is_a_spill_trigger`
/// pins that branch.
///
/// Prove-the-test: make `spill_retry_decision` read no `ResourcesExhausted`
/// as a memory refusal and the spill-configured run fails with the
/// reserve-ahead refusal instead of retrying.
#[tokio::test]
async fn a_reserve_ahead_refusal_of_a_spillable_aggregate_spills_on_the_retry() {
    let sql = "SELECT a, b, count(*) AS c FROM q33 GROUP BY a, b ORDER BY c DESC LIMIT 10";
    let file = q33_parquet();
    let scratch = tempfile::tempdir().expect("scratch root");
    let config = || {
        spill_config(
            scratch.path().to_path_buf(),
            AMPLE_SCRATCH_BYTES,
            RESERVE_AHEAD_QUERY_BYTES,
        )
    };
    let unlimited = run_top_ten(&*q33_executor(config(), &file).await, sql).await;
    assert_eq!(
        (unlimited.spill_retries, unlimited.spill_files),
        (0, 0),
        "with an unlimited process budget the statement answers on its first attempt"
    );
    let process = || Arc::new(ravel_memory::MemoryBudget::new(unlimited.peak_pool_bytes));

    let spilled = run_top_ten(&*q33_executor_in(config(), &file, process()).await, sql).await;
    assert_eq!(
        spilled.spill_retries, 1,
        "the statement answers on its retry"
    );
    assert_eq!(
        spilled.first_refusal,
        Some("aggregate_reserve_ahead"),
        "the first attempt was refused by the reserve-ahead envelope"
    );
    assert!(
        spilled.spill_files > 0 && spilled.spill_retry_bytes_written.is_some_and(|b| b > 0),
        "the retry's aggregate spilled: files={} bytes_written={:?}",
        spilled.spill_files,
        spilled.spill_retry_bytes_written
    );
    assert_eq!(spilled.rows, unlimited.rows, "row for row");

    let mut spill_off = config();
    spill_off.spill = None;
    let err = q33_executor_in(spill_off, &file, process())
        .await
        .execute(q33_tenant(), &request(sql))
        .await
        .expect_err("with spill off the reserve-ahead refusal fails the statement");
    let SqlError::ResourcesExhausted(msg) = &err else {
        panic!("a reserve-ahead refusal is ResourcesExhausted; got {err:?}");
    };
    assert!(
        msg.contains("aggregate reserve-ahead refused"),
        "the refusal names the reserve-ahead envelope; got {msg:?}"
    );
}

/// The process budgets [`the_partition_floor_answers_in_memory_where_the_engine_count_retries`]
/// tries, in tenths of the engine count's unlimited peak.
const FLOOR_BUDGET_TENTHS: std::ops::RangeInclusive<u64> = 10..=30;

/// The host parallelism [`the_partition_floor_answers_in_memory_where_the_engine_count_retries`]
/// sizes its reserve-ahead envelopes for: a 2-vCPU host. The floor applies in
/// production only on a host of 7 cores or fewer, where the envelope width is
/// the core count with and without it.
const FLOOR_HOST_PARALLELISM: std::num::NonZeroUsize =
    std::num::NonZeroUsize::new(2).expect("two is not zero");

/// The q33 statement of the floor test, its unlimited run at the engine
/// count, and the first rung of [`FLOOR_BUDGET_TENTHS`] that separates the
/// floored run (answered on its first attempt) from the engine-count run
/// (spill retry), both on a host of `parallelism` cores. `Err` lists every
/// rung tried with both runs' outcomes.
async fn floor_ladder(
    parallelism: std::num::NonZeroUsize,
) -> (TopTen, Result<(u64, TopTen, TopTen), String>) {
    let sql = "SELECT a, b, count(*) AS c FROM q33 GROUP BY a, b ORDER BY c DESC LIMIT 10";
    let file = q33_parquet();
    let scratch = tempfile::tempdir().expect("scratch root");
    let config = |floor: usize| {
        let mut config = spill_config(
            scratch.path().to_path_buf(),
            AMPLE_SCRATCH_BYTES,
            RESERVE_AHEAD_QUERY_BYTES,
        );
        config.engine.sql_partition_count = Some(8);
        config.parallel_final_aggregation = true;
        config.first_attempt_min_partitions = floor;
        config
    };
    let run_in = async |floor, process| {
        let executor = q33_executor_at_parallelism(config(floor), &file, process, parallelism);
        run_top_ten(&*executor.await, sql).await
    };

    let unlimited = run_in(0, Arc::new(ravel_memory::MemoryBudget::unlimited())).await;
    let mut rungs = Vec::new();
    for tenths in FLOOR_BUDGET_TENTHS {
        let budget = unlimited.peak_pool_bytes * tenths / 10;
        let floored = run_in(16, Arc::new(ravel_memory::MemoryBudget::new(budget))).await;
        let engine = run_in(0, Arc::new(ravel_memory::MemoryBudget::new(budget))).await;
        rungs.push(format!(
            "{tenths} tenths, {budget} bytes: floored retries {} ({:?}), \
             engine count retries {} ({:?})",
            floored.spill_retries,
            floored.first_refusal,
            engine.spill_retries,
            engine.first_refusal
        ));
        if floored.spill_retries == 0 && engine.spill_retries == 1 {
            return (unlimited, Ok((budget, floored, engine)));
        }
    }
    (unlimited, Err(rungs.join("\n")))
}

/// Issue #4014: at an engine count of 8, the q33 grouping's first attempt,
/// with the hash exchange under its final aggregate widened to the
/// 16-partition floor, answers in memory under a process budget on which the
/// same attempt with an 8-partition exchange is refused and takes the spill
/// retry. Twice the final-aggregate partitions halve each hash table, and with
/// it the reserve-ahead envelope of the next doubling the process ledger holds
/// for the widest tables.
///
/// The ledger's width is the host's parallelism capped at each run's
/// aggregate stream count, so the envelope total moves with the host: the
/// test pins the parallelism at [`FLOOR_HOST_PARALLELISM`] and searches
/// [`FLOOR_BUDGET_TENTHS`] for the first budget the floored run fits and the
/// engine-count run does not. At width 2 the unlimited peaks were 20,317,760
/// bytes floored and 21,630,240 at 8 partitions; the floored run fit from 12
/// tenths (25,956,288 bytes) and the 8-partition run from 15 (32,445,360), so
/// the separating budget is 12 tenths. At width 16, the floored run's width
/// on a 16-core host, both runs fit first at 28 tenths (60,564,672 bytes) and
/// no budget separates them.
///
/// Prove-the-test: return `Transformed::no` at the top of
/// `FinalExchangeFloor::rewrite` and the floored run takes the spill retry on
/// every budget the engine-count run does, so no budget separates them.
#[tokio::test]
async fn the_partition_floor_answers_in_memory_where_the_engine_count_retries() {
    let (unlimited, ladder) = floor_ladder(FLOOR_HOST_PARALLELISM).await;
    assert_eq!(
        (unlimited.spill_retries, unlimited.spill_files),
        (0, 0),
        "with an unlimited process budget the statement answers on its first attempt"
    );
    assert_eq!(unlimited.rows.len(), 10);
    let (budget, floored, engine) = ladder.unwrap_or_else(|rungs| {
        panic!(
            "no budget separates the floored run from the engine-count run at width \
             {FLOOR_HOST_PARALLELISM}, unlimited peak {} bytes:\n{rungs}",
            unlimited.peak_pool_bytes
        )
    });

    assert_eq!(
        (
            floored.spill_retries,
            floored.first_refusal,
            floored.spill_files
        ),
        (0, None, 0),
        "at the floor the statement answers on its first attempt under {budget} bytes"
    );
    assert_eq!(floored.rows, unlimited.rows, "row for row");

    assert_eq!(
        engine.spill_retries, 1,
        "at the engine count the statement takes the spill retry under {budget} bytes"
    );
    assert!(
        matches!(
            engine.first_refusal,
            Some("aggregate_reserve_ahead" | "process_budget")
        ),
        "the first attempt was refused by the process budget; got {:?}",
        engine.first_refusal
    );
    assert_eq!(engine.rows, unlimited.rows, "row for row");
}

/// Issue #3899: a statement refused for memory that is not spill-eligible
/// (an order-dependent float `avg`) is not retried, and fails with its first
/// attempt's refusal. A retry re-resolves the snapshot, so it shows in the
/// requests the Ravel store sees: the ineligible statement's refused run
/// makes as many as its spill-off run, while the eligible control, refused
/// first under the same kind of budget and answered on its retry, makes more.
#[tokio::test]
async fn a_refused_ineligible_statement_is_not_retried() {
    let ineligible = "SELECT a, b, count(*) AS c, avg(CAST(y AS DOUBLE)) AS ay FROM q33 \
                      GROUP BY a, b ORDER BY c DESC LIMIT 10";
    let eligible = "SELECT a, b, count(*) AS c FROM q33 GROUP BY a, b ORDER BY c DESC LIMIT 10";
    let file = q33_parquet();
    let scratch = tempfile::tempdir().expect("scratch root");
    let config = |query_bytes, spill: bool| {
        let mut config = spill_config(
            scratch.path().to_path_buf(),
            AMPLE_SCRATCH_BYTES,
            query_bytes,
        );
        if !spill {
            config.spill = None;
        }
        config
    };
    // Half of each statement's unlimited peak: the eligible one answers there
    // on its retry (see `spilled_and_in_memory`), and neither fits it in memory.
    let half_peak = async |sql| {
        let unlimited = run_top_ten(
            &*q33_executor(config(AMPLE_QUERY_BYTES, true), &file).await,
            sql,
        )
        .await;
        assert_eq!(unlimited.rows.len(), 10);
        usize::try_from(unlimited.peak_pool_bytes / 2).expect("fits")
    };
    let counted = async |sql, query_bytes, spill| {
        let store = util::CountingStore::new(Arc::new(MemoryStore::new()));
        let executor = q33_executor_with_store(
            config(query_bytes, spill),
            &file,
            Arc::new(ravel_memory::MemoryBudget::unlimited()),
            Arc::clone(&store) as Arc<dyn ravel_object_store::ObjectStoreBackend>,
        )
        .await;
        let before = store.total_ops();
        let outcome = executor.execute(q33_tenant(), &request(sql)).await;
        (outcome, store.total_ops() - before)
    };

    let budget = half_peak(ineligible).await;
    let (refused, ops) = counted(ineligible, budget, true).await;
    let (spill_off, spill_off_ops) = counted(ineligible, budget, false).await;
    let err = refused.expect_err("the ineligible statement does not fit half its peak");
    assert!(
        matches!(err, SqlError::ResourcesExhausted(_)),
        "an ineligible statement fails with its first attempt's refusal; got {err:?}"
    );
    assert!(
        matches!(spill_off, Err(SqlError::ResourcesExhausted(_))),
        "spill off refuses it the same way"
    );
    assert_eq!(
        ops, spill_off_ops,
        "no retry: the store saw exactly the spill-off run's requests"
    );
    assert!(
        spill_subdirs(scratch.path()).is_empty(),
        "an ineligible statement never creates a scratch directory"
    );

    let budget = half_peak(eligible).await;
    let (retried, retried_ops) = counted(eligible, budget, true).await;
    let (_, eligible_spill_off_ops) = counted(eligible, budget, false).await;
    let retried = retried.expect("the eligible control answers on its retry");
    assert_eq!(retried.stats.spill_retries, 1);
    assert!(
        retried_ops > eligible_spill_off_ops,
        "a retry shows in the store's requests: {retried_ops} against \
         {eligible_spill_off_ops} with spill off"
    );
}

/// The eligible q33 top ten the spill-share tests below refuse at half its
/// unlimited peak; it answers there on its retry (see `spilled_and_in_memory`).
const SHARE_SQL: &str =
    "SELECT a, b, count(*) AS c FROM q33 GROUP BY a, b ORDER BY c DESC LIMIT 10";

/// A `tracing` writer that appends every emitted byte to a shared buffer.
#[derive(Clone, Default)]
pub(crate) struct CapturedLog(Arc<std::sync::Mutex<Vec<u8>>>);

impl CapturedLog {
    pub(crate) fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().expect("log buffer lock")).into_owned()
    }
}

impl std::io::Write for CapturedLog {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .expect("log buffer lock")
            .extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for CapturedLog {
    type Writer = CapturedLog;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

/// ADR-0954 refusal-retry amendment item 4: a statement whose first attempt
/// is refused reserves its spill share before the retry, and with less than
/// the minimum left it does not retry. With the whole spill ceiling held by a
/// pinned plan, the eligible statement fails with exactly the error its
/// spill-off run fails with, makes exactly the spill-off run's store
/// requests (one attempt: a retry re-resolves), and logs one WARN naming the
/// reason.
///
/// Prove-the-test: restore the old warn-and-continue path (no share reserved
/// in `run`, and a retry whose `reserve_share` returns `None` plans without
/// spill) and the statement runs a second attempt, failing the request count.
#[tokio::test]
async fn a_refused_statement_with_no_spill_share_left_returns_its_first_refusal() {
    let log = CapturedLog::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(log.clone())
        .with_ansi(false)
        .with_max_level(tracing::Level::WARN)
        .finish();
    let _log_guard = tracing::subscriber::set_default(subscriber);

    let file = q33_parquet();
    let scratch = tempfile::tempdir().expect("scratch root");
    let config = |query_bytes, spill: bool| {
        let mut config = spill_config(
            scratch.path().to_path_buf(),
            AMPLE_SCRATCH_BYTES,
            query_bytes,
        );
        if !spill {
            config.spill = None;
        }
        config
    };
    let unlimited = run_top_ten(
        &*q33_executor(config(AMPLE_QUERY_BYTES, true), &file).await,
        SHARE_SQL,
    )
    .await;
    let budget = usize::try_from(unlimited.peak_pool_bytes / 2).expect("fits");
    let counted_executor = async |spill| {
        let store = util::CountingStore::new(Arc::new(MemoryStore::new()));
        let executor = q33_executor_with_store(
            config(budget, spill),
            &file,
            Arc::new(ravel_memory::MemoryBudget::unlimited()),
            Arc::clone(&store) as Arc<dyn ravel_object_store::ObjectStoreBackend>,
        )
        .await;
        (executor, store)
    };

    let (spill_off, spill_off_store) = counted_executor(false).await;
    let before = spill_off_store.total_ops();
    let spill_off_err = spill_off
        .execute(q33_tenant(), &request(SHARE_SQL))
        .await
        .expect_err("with spill off the statement does not fit half its peak");
    let spill_off_ops = spill_off_store.total_ops() - before;

    let (executor, store) = counted_executor(true).await;
    // The plan-time path reserves one share, which under a 16 GiB ceiling is
    // the whole ceiling, and holds it while the pinned plan lives.
    let accounting = QueryAccounting::new();
    let (snapshot, _) = executor
        .resolve_snapshot(q33_tenant(), &request(SHARE_SQL), &accounting)
        .await
        .expect("snapshot resolves");
    let holder = executor
        .plan_pinned(q33_tenant(), snapshot, SHARE_SQL, &accounting, &[])
        .await
        .expect("the holding statement plans");
    assert_eq!(
        spill_subdirs(scratch.path()).len(),
        1,
        "the pinned plan holds the spill ceiling"
    );

    let before = store.total_ops();
    let err = executor
        .execute(q33_tenant(), &request(SHARE_SQL))
        .await
        .expect_err("with no spill share left the refusal is the statement's");
    let ops = store.total_ops() - before;
    assert!(
        matches!(err, SqlError::ResourcesExhausted(_)),
        "a memory refusal; got {err:?}"
    );
    assert_eq!(
        err.to_string(),
        spill_off_err.to_string(),
        "the first attempt's refusal, unchanged"
    );
    assert_eq!(
        ops, spill_off_ops,
        "exactly one attempt: the store saw exactly the spill-off run's requests"
    );
    let text = log.text();
    let warns: Vec<&str> = text
        .lines()
        .filter(|line| line.contains("SQL spill retry skipped"))
        .collect();
    assert_eq!(warns.len(), 1, "one WARN line; captured:\n{text}");
    assert!(
        warns[0].contains("WARN")
            && warns[0].contains(
                "no spill share of at least the minimum remains of the process spill ceiling"
            )
            && warns[0].contains("outcome=\"skipped\""),
        "the WARN names the reason; got {:?}",
        warns[0]
    );
    assert_eq!(
        spill_subdirs(scratch.path()).len(),
        1,
        "the refused statement created no scratch of its own"
    );
    drop(holder);
}

/// ADR-0954 refusal-retry amendment item 4: an explicit spill ceiling under
/// 64 MiB keeps its single share equal to the whole ceiling, so a refused
/// eligible statement takes its retry with a 32 MiB share, spills, and
/// returns the unlimited run's rows.
///
/// Prove-the-test: apply a fixed 64 MiB floor in `SpillBudget::reserve_share`
/// and no share is granted, so the statement fails with its first refusal.
#[tokio::test]
async fn a_ceiling_under_the_minimum_share_is_one_share_and_the_retry_spills() {
    const CEILING: u64 = 32 * 1024 * 1024;
    let file = q33_parquet();
    let scratch = tempfile::tempdir().expect("scratch root");
    let config = |query_bytes| spill_config(scratch.path().to_path_buf(), CEILING, query_bytes);
    let unlimited = run_top_ten(
        &*q33_executor(config(AMPLE_QUERY_BYTES), &file).await,
        SHARE_SQL,
    )
    .await;
    assert_eq!(unlimited.spill_retries, 0);
    let budget = usize::try_from(unlimited.peak_pool_bytes / 2).expect("fits");
    let spilled = run_top_ten(&*q33_executor(config(budget), &file).await, SHARE_SQL).await;
    assert_eq!(
        spilled.spill_retries, 1,
        "the statement answers on its retry"
    );
    assert_eq!(
        spilled.spill_retry_share_bytes,
        Some(CEILING),
        "one share of the whole 32 MiB ceiling"
    );
    assert!(
        spilled.spill_files > 0 && spilled.spill_retry_bytes_written.is_some_and(|b| b > 0),
        "the retry spilled: files={} bytes_written={:?}",
        spilled.spill_files,
        spilled.spill_retry_bytes_written
    );
    assert_eq!(spilled.rows, unlimited.rows, "row for row");
}

/// Issue #3899: a plan-time statement reserves one share of the spill
/// ceiling, by the same rule as a retry, not the whole ceiling. With a
/// ceiling of four shares, a pinned spill-eligible plan holds one 8 GiB share
/// and leaves three, so a concurrent statement refused on the local path
/// still reserves an 8 GiB share for its retry and spills.
///
/// Prove-the-test: reserve `spill.max_bytes` for `SpillAttempt::PlanTime`
/// again and the pinned plan holds the whole 32 GiB ceiling, so the retry
/// gets no share and the statement fails with its first refusal.
#[tokio::test]
async fn a_plan_time_statement_holds_one_share_and_a_concurrent_retry_still_spills() {
    const SHARE: u64 = ravel_sql::spill::SPILL_SHARE_UNIT_BYTES;
    const CEILING: u64 = ravel_sql::spill::MAX_SPILL_SHARES * SHARE;
    let file = q33_parquet();
    let scratch = tempfile::tempdir().expect("scratch root");
    let config = |query_bytes| spill_config(scratch.path().to_path_buf(), CEILING, query_bytes);
    let unlimited = run_top_ten(
        &*q33_executor(config(AMPLE_QUERY_BYTES), &file).await,
        SHARE_SQL,
    )
    .await;
    assert_eq!(unlimited.spill_retries, 0);
    let budget = usize::try_from(unlimited.peak_pool_bytes / 2).expect("fits");
    let executor = q33_executor(config(budget), &file).await;

    let accounting = QueryAccounting::new();
    let (snapshot, _) = executor
        .resolve_snapshot(q33_tenant(), &request(SHARE_SQL), &accounting)
        .await
        .expect("snapshot resolves");
    let holder = executor
        .plan_pinned(q33_tenant(), snapshot, SHARE_SQL, &accounting, &[])
        .await
        .expect("the holding statement plans");

    let spilled = run_top_ten(&executor, SHARE_SQL).await;
    assert_eq!(
        spilled.spill_retries, 1,
        "the statement answers on its retry"
    );
    assert_eq!(
        spilled.spill_retry_share_bytes,
        Some(SHARE),
        "the retry reserves one of the three shares left"
    );
    assert!(
        spilled.spill_retry_bytes_written.is_some_and(|b| b > 0),
        "the retry spilled: bytes_written={:?}",
        spilled.spill_retry_bytes_written
    );
    assert_eq!(spilled.rows, unlimited.rows, "row for row");
    assert_eq!(
        holder.spill_share_bytes(),
        Some(SHARE),
        "the plan-time statement holds one share, leaving three"
    );
    drop(holder);
}

/// SplitMix64's output function: a fixed bijection on `u64`, so fixture
/// values look random and are the same on every run.
fn splitmix64(x: u64) -> u64 {
    let mut z = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Group `g` of a fixture written once per group in a scrambled order (a
/// stride coprime to `groups`), with group `g < 10` another `11 - g` times at
/// the end, so groups 0 to 9 hold the ten highest counts, 12 down to 3, and
/// the top ten is decided by the counts alone.
fn top_ten_groups(groups: u64) -> Vec<u64> {
    let mut order: Vec<u64> = (0..groups).map(|i| (i * 7_919) % groups).collect();
    for g in 0..10 {
        order.extend(std::iter::repeat_n(
            g,
            usize::try_from(11 - g).expect("small"),
        ));
    }
    order
}

/// `batch` as one Parquet object of 8,192-row row groups.
fn parquet_of(batch: &RecordBatch) -> bytes::Bytes {
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::WriterProperties;

    let properties = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_max_row_group_row_count(Some(8_192))
        .build();
    let mut out = Vec::new();
    let mut writer =
        ArrowWriter::try_new(&mut out, batch.schema(), Some(properties)).expect("writer");
    writer.write(batch).expect("write");
    writer.close().expect("close");
    bytes::Bytes::from(out)
}

/// Distinct `(watch_id, client_ip)` groups in the row 33 fixture.
const ROW_33_GROUPS: u64 = 300_000;

/// The row 33 group key of group `g`: a random `watch_id`, so the key is
/// near-unique, and a random `client_ip`.
fn row_33_key(g: u64) -> (i64, i32) {
    let watch_id = i64::from_ne_bytes(splitmix64(g).to_ne_bytes());
    let high = u32::try_from(splitmix64(g ^ 0xC1) >> 32).expect("32 bits");
    (watch_id, i32::from_ne_bytes(high.to_ne_bytes()))
}

/// The row 33 table, `row33`, with the ClickBench column types: `watch_id`
/// (`Int64`) and `client_ip` (`Int32`) from [`row_33_key`], `is_refresh`
/// (`Int16`, 0 or 1) and `resolution_width` (`Int16`, five screen widths),
/// in the [`top_ten_groups`] order. Returns the file and its row count.
fn row_33_parquet() -> (bytes::Bytes, u64) {
    use datafusion::arrow::array::{ArrayRef, Int16Array, Int32Array};

    const WIDTHS: [i16; 5] = [1024, 1280, 1366, 1440, 1920];
    let groups = top_ten_groups(ROW_33_GROUPS);
    let schema = Arc::new(Schema::new(vec![
        Field::new("watch_id", DataType::Int64, false),
        Field::new("client_ip", DataType::Int32, false),
        Field::new("is_refresh", DataType::Int16, false),
        Field::new("resolution_width", DataType::Int16, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from_iter_values(
                groups.iter().map(|&g| row_33_key(g).0),
            )) as ArrayRef,
            Arc::new(Int32Array::from_iter_values(
                groups.iter().map(|&g| row_33_key(g).1),
            )),
            Arc::new(Int16Array::from_iter_values(
                (0..groups.len()).map(|row| i16::from(row % 3 == 0)),
            )),
            Arc::new(Int16Array::from_iter_values(
                (0..groups.len()).map(|row| WIDTHS[row % WIDTHS.len()]),
            )),
        ],
    )
    .expect("batch");
    (parquet_of(&batch), groups.len() as u64)
}

/// Run `sql` over the one-file Parquet table `table`, spill configured with
/// a scratch quota of `scratch_bytes` and a per-query pool of `query_bytes`.
async fn run_one_file_table(
    file: &(bytes::Bytes, u64),
    table: &str,
    sql: &str,
    scratch_bytes: u64,
    query_bytes: usize,
) -> Result<TopTen, SqlError> {
    let scratch = tempfile::tempdir().expect("scratch root");
    let config = spill_config(scratch.path().to_path_buf(), scratch_bytes, query_bytes);
    let executor = parquet_table_executor(
        config,
        std::slice::from_ref(file),
        Arc::new(ravel_memory::MemoryBudget::unlimited()),
        Arc::new(MemoryStore::new()),
        table,
    )
    .await;
    try_run_top_ten(&executor, sql).await
}

/// `sql` over `file` unlimited, asserting it answered on its first attempt
/// without spilling, and the per-query pool that is `percent` of its peak.
async fn unlimited_and_budget(
    file: &(bytes::Bytes, u64),
    table: &str,
    sql: &str,
    percent: u64,
) -> (TopTen, usize) {
    let unlimited = run_one_file_table(file, table, sql, AMPLE_SCRATCH_BYTES, AMPLE_QUERY_BYTES)
        .await
        .expect("the unlimited run answers");
    assert_eq!(
        (unlimited.spill_retries, unlimited.spill_files),
        (0, 0),
        "the unlimited run answers on its first attempt"
    );
    let budget = usize::try_from(unlimited.peak_pool_bytes * percent / 100).expect("fits");
    (unlimited, budget)
}

/// The per-query pool of the row 33 retry, in percent of the unlimited run's
/// peak: low enough that the retry takes a merge pass, writing four spill
/// files and 545,769 rows for the fixture's 300,000 groups.
const ROW_33_POOL_PERCENT: u64 = 30;

/// The row 33 scratch quota: strictly between the retry's live scratch peak
/// with lz4_frame spill files (between 8,697,433 and 8,710,375 bytes,
/// bisected) and with uncompressed ones (between 32,664,901 and 32,713,509),
/// about twice the first and half the second.
const ROW_33_SCRATCH_BYTES: u64 = 16 << 20;

/// Issue #3899, the ClickBench row 33 shape with integer keys: `GROUP BY` a
/// near-unique `Int64` and an `Int32`, with `COUNT(*)`, a `SUM` of a 0/1
/// column and an `AVG` of a five-valued one, `ORDER BY` the count. Its retry
/// writes 8,835,488 spill bytes as lz4_frame (33,183,392 uncompressed, a
/// ratio of 3.76) and fits a scratch quota its uncompressed spill does not,
/// answering with the unlimited run's rows.
///
/// Prove-the-test: set `SpillDecision::SPILL_COMPRESSION` in `session.rs` to
/// `SpillCompression::Uncompressed` and the retry fails with
/// `SpillBudgetExhausted`.
#[tokio::test]
async fn the_clickbench_row_33_shape_fits_its_scratch_quota_with_lz4_spill_files() {
    let sql = "SELECT watch_id, client_ip, COUNT(*) AS c, SUM(is_refresh) AS r, \
               AVG(resolution_width) AS w FROM row33 GROUP BY watch_id, client_ip \
               ORDER BY c DESC LIMIT 10";
    let file = row_33_parquet();
    let (unlimited, budget) = unlimited_and_budget(&file, "row33", sql, ROW_33_POOL_PERCENT).await;
    let keys: Vec<String> = unlimited
        .rows
        .iter()
        .map(|row| row.split('|').take(3).collect::<Vec<_>>().join("|"))
        .collect();
    let expected: Vec<String> = (0..10)
        .map(|g| {
            let (watch_id, client_ip) = row_33_key(g);
            format!("{watch_id}|{client_ip}|{}", 12 - g)
        })
        .collect();
    assert_eq!(keys, expected, "groups 0 to 9 by count");

    let spilled = run_one_file_table(&file, "row33", sql, ROW_33_SCRATCH_BYTES, budget)
        .await
        .expect("the retry fits the scratch quota");
    eprintln!(
        "issue #3899 row 33: pool={budget} scratch quota={ROW_33_SCRATCH_BYTES} spill files={} \
         rows_written={} bytes_written={:?}",
        spilled.spill_files, spilled.spill_rows_written, spilled.spill_retry_bytes_written
    );
    assert_eq!(spilled.spill_retries, 1, "answered on the spill retry");
    assert!(
        spilled.spill_files >= 3,
        "the retry spilled at least two runs and a merge pass: files={}",
        spilled.spill_files
    );
    assert!(
        spilled
            .spill_retry_bytes_written
            .is_some_and(|b| b > 0 && b < ROW_33_SCRATCH_BYTES),
        "bytes_written={:?}",
        spilled.spill_retry_bytes_written
    );
    assert_eq!(spilled.rows, unlimited.rows, "row for row");
}

/// Issue #3899, string keys: the q33 `GROUP BY a, b` statement's retry spills
/// lz4_frame runs. Its compression ratio (8,094,736 bytes uncompressed
/// against 1,090,336, 7.42) is context printed here, not asserted.
#[tokio::test]
async fn a_string_keyed_spill_is_written_with_lz4() {
    let (spilled, _) = spilled_and_unlimited(
        "SELECT a, b, count(*) AS c FROM q33 GROUP BY a, b ORDER BY c DESC LIMIT 10",
    )
    .await;
    eprintln!(
        "issue #3899 q33 strings: spill files={} rows_written={} bytes_written={:?}",
        spilled.spill_files, spilled.spill_rows_written, spilled.spill_retry_bytes_written
    );
}

/// Distinct keys in the incompressible fixture, and the bytes of each key.
const RANDOM_GROUPS: u64 = 100_000;
const RANDOM_KEY_BYTES: u64 = 128;

/// The incompressible table, `noise`: one `Binary` column `k` of
/// [`RANDOM_KEY_BYTES`] SplitMix64 bytes per group, in the
/// [`top_ten_groups`] order. Returns the file and its row count.
fn random_parquet() -> (bytes::Bytes, u64) {
    use datafusion::arrow::array::{ArrayRef, BinaryArray};

    let words = RANDOM_KEY_BYTES / 8;
    let key = |g: u64| -> Vec<u8> {
        (0..words)
            .flat_map(|word| splitmix64(g * words + word).to_le_bytes())
            .collect()
    };
    let keys: Vec<Vec<u8>> = top_ten_groups(RANDOM_GROUPS).into_iter().map(key).collect();
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Binary, false)]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(BinaryArray::from_iter_values(keys.iter())) as ArrayRef],
    )
    .expect("batch");
    (parquet_of(&batch), keys.len() as u64)
}

/// The per-query pool of the incompressible retry, in percent of the
/// unlimited run's peak. Its 128-byte keys leave the aggregate less room per
/// group than the integer and string fixtures do, and at 60 percent the
/// retry's own grow is refused.
const RANDOM_POOL_PERCENT: u64 = 80;

/// The incompressible retry's spill bytes with uncompressed spill files,
/// measured with `SpillDecision::SPILL_COMPRESSION` set to
/// `SpillCompression::Uncompressed`. With lz4_frame it writes 13,697,776, a
/// ratio of 1.11: the keys stay as written and the offsets and counts shrink.
const RANDOM_UNCOMPRESSED_SPILL_BYTES: u64 = 15_229_920;

/// Issue #3899, incompressible data: grouping by random 128-byte keys, the
/// retry answers with the unlimited run's rows, and its lz4_frame spill takes
/// at most 1.05 times the bytes of the uncompressed one, because Arrow IPC
/// keeps a buffer the codec does not shrink uncompressed.
#[tokio::test]
async fn an_incompressible_spill_costs_no_more_disk_with_lz4() {
    let sql = "SELECT k, COUNT(*) AS c FROM noise GROUP BY k ORDER BY c DESC LIMIT 10";
    let file = random_parquet();
    let (unlimited, budget) = unlimited_and_budget(&file, "noise", sql, RANDOM_POOL_PERCENT).await;
    let counts: Vec<String> = unlimited
        .rows
        .iter()
        .map(|row| row.split('|').nth(1).expect("count").to_string())
        .collect();
    let expected: Vec<String> = (0..10).map(|g| (12 - g).to_string()).collect();
    assert_eq!(counts, expected, "groups 0 to 9 by count");

    let spilled = run_one_file_table(&file, "noise", sql, AMPLE_SCRATCH_BYTES, budget)
        .await
        .expect("the retry answers");
    eprintln!(
        "issue #3899 incompressible: pool={budget} spill files={} rows_written={} \
         bytes_written={:?}, uncompressed {RANDOM_UNCOMPRESSED_SPILL_BYTES}",
        spilled.spill_files, spilled.spill_rows_written, spilled.spill_retry_bytes_written
    );
    assert_eq!(spilled.spill_retries, 1, "answered on the spill retry");
    let written = spilled
        .spill_retry_bytes_written
        .expect("the retry reports its spill bytes");
    assert!(
        written > 0 && written * 100 <= RANDOM_UNCOMPRESSED_SPILL_BYTES * 105,
        "lz4_frame spill bytes {written} against {RANDOM_UNCOMPRESSED_SPILL_BYTES} uncompressed"
    );
    assert_eq!(spilled.rows, unlimited.rows, "row for row");
}

/// The ClickBench row 33 shape over the q33 table's integer columns. `y` and
/// `w` are both the group number, so there is one `(y, w)` group per q33
/// group.
const FAN_IN_BOUND_SQL: &str = "SELECT y, w, count(*) AS c, sum(x) AS sx, avg(y) AS ay \
                                FROM q33 GROUP BY y, w ORDER BY c DESC LIMIT 10";

/// The scratch quota, in hundredths of the spilled bytes, under which the
/// default fan-in answers at every run count of the bound tests: above the
/// two-way merge's worst case of about 1.67 times.
const FAN_IN_BOUND_QUOTA_HUNDREDTHS: u64 = 170;

/// A scratch quota, in hundredths of the spilled bytes, below the two-way
/// merge's peak at 4 runs, which is about 1.5 times: the spilled bytes plus
/// the second two-run merge, written while the first is still queued.
const FAN_IN_BELOW_PEAK_QUOTA_HUNDREDTHS: u64 = 145;

/// The pool, in percent of the unlimited run's peak, under which every
/// bound-test fixture's retry merges its runs in one pass: two runs, at a
/// fan-in of 2.
const FAN_IN_REFERENCE_POOL_PERCENT: u64 = 60;

/// One bound-test fixture: a q33 group count and a pool, in percent of its
/// unlimited run's peak, under which [`FAN_IN_BOUND_SQL`]'s retry spills
/// `runs` runs.
#[derive(Clone, Copy)]
struct FanInFixture {
    groups: u64,
    pool_percent: u64,
    runs: u64,
}

/// The 3- and 6-run fixtures' group counts put their last run, which holds
/// the remainder of the input, within a few percent of the others' size; see
/// [`FAN_IN_SMALL_LAST_RUN`] for one whose last run is small.
const FAN_IN_3_RUNS: FanInFixture = FanInFixture {
    groups: 413_001,
    pool_percent: 47,
    runs: 3,
};
const FAN_IN_4_RUNS: FanInFixture = FanInFixture {
    groups: 500_000,
    pool_percent: 33,
    runs: 4,
};
const FAN_IN_5_RUNS: FanInFixture = FanInFixture {
    groups: 500_000,
    pool_percent: 23,
    runs: 5,
};
const FAN_IN_6_RUNS: FanInFixture = FanInFixture {
    groups: 438_001,
    pool_percent: 21,
    runs: 6,
};
const FAN_IN_8_RUNS: FanInFixture = FanInFixture {
    groups: 1_000_001,
    pool_percent: 17,
    runs: 8,
};
/// 3 runs whose last is a small fraction of the other two.
const FAN_IN_SMALL_LAST_RUN: FanInFixture = FanInFixture {
    groups: 500_000,
    pool_percent: 47,
    runs: 3,
};

/// The spilled bytes S of [`FAN_IN_BOUND_SQL`] over the fixture, and the
/// outcome of its retry at [`DEFAULT_SPILL_MERGE_FAN_IN`] under a scratch
/// quota of `quota_hundredths` of S: the spill files it wrote, or its error.
///
/// S is the bytes of a retry under [`FAN_IN_REFERENCE_POOL_PERCENT`], which
/// must merge its runs in one pass, writing nothing more. Like the quota, it
/// counts spill-file bytes on disk, which a spill-enabled session writes as
/// lz4_frame (`SpillDecision::SPILL_COMPRESSION`). A
/// retry under the fixture's pool with scratch ample must then spill the
/// fixture's runs, which pins the run count through [`fifo_merge_files`]. Every
/// answered run's rows are checked against the unlimited run's.
async fn default_fan_in_under_a_scratch_quota(
    fixture: &FanInFixture,
    quota_hundredths: u64,
) -> (u64, Result<u64, SqlError>) {
    let FanInFixture {
        groups,
        pool_percent,
        runs,
    } = *fixture;
    let files = vec![q33_parquet_with_groups(groups)];
    let scratch = tempfile::tempdir().expect("scratch root");
    let executor = |query_bytes: usize, quota: u64| {
        parquet_table_executor(
            spill_config(scratch.path().to_path_buf(), quota, query_bytes),
            &files,
            Arc::new(ravel_memory::MemoryBudget::unlimited()),
            Arc::new(MemoryStore::new()),
            "q33",
        )
    };
    let unlimited = run_top_ten(
        &*executor(AMPLE_QUERY_BYTES, AMPLE_SCRATCH_BYTES).await,
        FAN_IN_BOUND_SQL,
    )
    .await;
    assert_eq!(
        (unlimited.spill_retries, unlimited.spill_files),
        (0, 0),
        "the unlimited run answers on its first attempt"
    );
    let pool_at =
        |percent: u64| usize::try_from(unlimited.peak_pool_bytes * percent / 100).expect("fits");

    let reference = run_top_ten(
        &*executor(pool_at(FAN_IN_REFERENCE_POOL_PERCENT), AMPLE_SCRATCH_BYTES).await,
        FAN_IN_BOUND_SQL,
    )
    .await;
    assert_eq!(reference.spill_retries, 1, "the reference run retries once");
    assert!(
        reference.spill_files >= 2
            && fifo_merge_files(reference.spill_files) == reference.spill_files,
        "{groups} groups under {FAN_IN_REFERENCE_POOL_PERCENT} percent of their peak spill \
         runs merged in one pass; got {} spill files",
        reference.spill_files
    );
    assert_eq!(reference.rows, unlimited.rows, "row for row");
    let spilled = reference
        .spill_retry_bytes_written
        .expect("the retry reports its spilled bytes");

    let pool = pool_at(pool_percent);
    let ample = run_top_ten(
        &*executor(pool, AMPLE_SCRATCH_BYTES).await,
        FAN_IN_BOUND_SQL,
    )
    .await;
    assert_eq!(
        (ample.spill_retries, ample.spill_files),
        (1, fifo_merge_files(runs)),
        "{groups} groups under {pool_percent} percent of their peak spill {runs} runs"
    );
    assert_eq!(ample.rows, unlimited.rows, "row for row");

    let quota = spilled * quota_hundredths / 100;
    let outcome = executor(pool, quota)
        .await
        .execute(q33_tenant(), &request(FAN_IN_BOUND_SQL))
        .await;
    eprintln!(
        "issue #3899 fan-in bound: runs={runs} spilled={spilled} quota={quota} \
         ({quota_hundredths}/100) answered={}",
        outcome.is_ok()
    );
    let outcome = outcome.map(|answered| {
        assert_eq!(
            answered.output.batches(),
            ample.batches.as_slice(),
            "the quota run answers as the ample one did"
        );
        answered.stats.spill.files
    });
    (spilled, outcome)
}

/// The spill files a first in, first out merge at
/// [`DEFAULT_SPILL_MERGE_FAN_IN`] writes for `runs` runs: the runs, and one
/// intermediate run per pass before the last.
fn fifo_merge_files(runs: u64) -> u64 {
    let fan_in = u64::try_from(DEFAULT_SPILL_MERGE_FAN_IN).expect("fits");
    assert!(fan_in >= 2, "a bounded fan-in");
    let (mut queued, mut files) = (runs, runs);
    while queued > fan_in {
        queued -= fan_in - 1;
        files += 1;
    }
    files
}

/// Asserts the default fan-in answers [`FAN_IN_BOUND_SQL`] over the fixture
/// under a scratch quota of [`FAN_IN_BOUND_QUOTA_HUNDREDTHS`] of the spilled
/// bytes.
async fn default_fan_in_fits_its_bound(fixture: &FanInFixture) {
    let (spilled, outcome) =
        default_fan_in_under_a_scratch_quota(fixture, FAN_IN_BOUND_QUOTA_HUNDREDTHS).await;
    let runs = fixture.runs;
    let files = outcome.unwrap_or_else(|err| {
        panic!(
            "{runs} runs ({spilled} bytes spilled) fit {FAN_IN_BOUND_QUOTA_HUNDREDTHS}/100 of \
             their bytes at the default fan-in; got {err:?}"
        )
    });
    assert_eq!(
        files,
        fifo_merge_files(runs),
        "the quota run merged as the ample one did"
    );
}

/// Issue #3899: DataFusion's multi-level merge is first in, first out, so
/// the scratch peak is the spilled bytes S plus the largest intermediate
/// merge output, and at a fan-in of 2 with runs of about equal size that is
/// at most about 1.67 times S at any run count. With 3 to 8 such runs, a
/// quota of [`FAN_IN_BOUND_QUOTA_HUNDREDTHS`] hundredths of S answers at
/// [`DEFAULT_SPILL_MERGE_FAN_IN`].
///
/// Prove-the-test: set [`DEFAULT_SPILL_MERGE_FAN_IN`] to 8 and give a test 9
/// runs (1,250,001 groups under 10 percent of their peak): the quota refuses
/// it with the scratch-budget error, because its first pass rewrites 8 of the
/// 9 runs while they are still on disk, about 1.78 times S in all.
#[tokio::test]
async fn the_default_fan_in_fits_its_bound_with_3_runs() {
    default_fan_in_fits_its_bound(&FAN_IN_3_RUNS).await;
}

#[tokio::test]
async fn the_default_fan_in_fits_its_bound_with_4_runs() {
    default_fan_in_fits_its_bound(&FAN_IN_4_RUNS).await;
}

#[tokio::test]
async fn the_default_fan_in_fits_its_bound_with_5_runs() {
    default_fan_in_fits_its_bound(&FAN_IN_5_RUNS).await;
}

#[tokio::test]
async fn the_default_fan_in_fits_its_bound_with_6_runs() {
    default_fan_in_fits_its_bound(&FAN_IN_6_RUNS).await;
}

#[tokio::test]
async fn the_default_fan_in_fits_its_bound_with_8_runs() {
    default_fan_in_fits_its_bound(&FAN_IN_8_RUNS).await;
}
/// Issue #3899: with 4 runs the default fan-in's peak is about 1.5 times the
/// spilled bytes, so under [`FAN_IN_BELOW_PEAK_QUOTA_HUNDREDTHS`] hundredths
/// of them the scratch quota refuses it.
#[tokio::test]
async fn the_default_fan_in_is_refused_below_its_peak_with_4_runs() {
    let (spilled, outcome) =
        default_fan_in_under_a_scratch_quota(&FAN_IN_4_RUNS, FAN_IN_BELOW_PEAK_QUOTA_HUNDREDTHS)
            .await;
    let err = outcome.expect_err("the second two-run merge overruns the quota");
    assert!(
        err.to_string().contains("scratch budget exhausted"),
        "the scratch quota refuses it; got {err:?}"
    );
    assert_eq!(
        scratch_figures(&err).1,
        spilled * FAN_IN_BELOW_PEAK_QUOTA_HUNDREDTHS / 100,
        "the quota it names is ours"
    );
}

/// Issue #3899: a last run smaller than the others raises the peak above the
/// equal-run bound, toward twice the spilled bytes at 3 runs, the first
/// pass rewriting the two full runs while they are still on disk. No merge
/// pass but the last reads every run, so the peak stays under twice S.
#[tokio::test]
async fn a_small_last_run_lifts_the_default_fan_in_peak_toward_twice_the_spill() {
    let (spilled, outcome) =
        default_fan_in_under_a_scratch_quota(&FAN_IN_SMALL_LAST_RUN, FAN_IN_BOUND_QUOTA_HUNDREDTHS)
            .await;
    let err = outcome.expect_err("rewriting the two full runs overruns the equal-run bound");
    assert!(
        err.to_string().contains("scratch budget exhausted"),
        "the scratch quota refuses it; got {err:?}"
    );
    assert_eq!(
        scratch_figures(&err).1,
        spilled * FAN_IN_BOUND_QUOTA_HUNDREDTHS / 100,
        "the quota it names is ours"
    );

    let (_, outcome) = default_fan_in_under_a_scratch_quota(&FAN_IN_SMALL_LAST_RUN, 200).await;
    let files = outcome.unwrap_or_else(|err| panic!("twice the spill always fits; got {err:?}"));
    assert_eq!(
        files,
        fifo_merge_files(FAN_IN_SMALL_LAST_RUN.runs),
        "one intermediate run"
    );
}
