//! `ravel-cli sql explain` (ADR-2867 change 7 item 3, issue #2881): print a
//! statement's physical plan, or with `--analyze` run it and print the plan
//! the run executed, every operator carrying its own metrics.
//!
//! The statement is the plain `SELECT` the HTTP endpoint would accept, and it
//! passes the same `validate_query` gate. The word `EXPLAIN` is never part of
//! it: the plan is rendered here, from the executor's own plan, so the
//! endpoint's refusal of `EXPLAIN` statements is untouched.
//!
//! Nothing here writes a query-audit record. That is why the subcommand is
//! compiled only under the off-by-default `sql-explain` feature and refuses to
//! run without `--unaudited`, checked before the store is built.

use std::io::Write;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use ravel_catalog::{Catalog, CatalogConfig, read_config_values};
use ravel_object_store::{ForTask, ObjectStoreBackend, StoreTask};
use ravel_query::{LogSegmentFetcher, SegmentFetcher};
use ravel_server::config::{
    DEFAULT_SQL_MAX_QUERY_BYTES, HostProfile, PerformanceFlags, resolve_performance_defaults,
};
use ravel_server::declared_columns::tenant_columns;
use ravel_sql::{
    DeclaredColumn, ParquetPlan, PinnedLanes, PinnedPlanInputs, SpanSegmentFetcher, SqlConfig,
    SqlError, SqlExecutor, SqlRequest, StaticDeclaredColumns, validate_query,
};
use ravel_types::accounting::QueryAccounting;
use ravel_types::{TenantHash, TenantId, TimeRange};

use crate::store::{StoreSelection, require_tenant_data_present};

/// The window of a command that names none: the hour ending now, for every
/// statement. The HTTP endpoint reads a lookup of one trace from time zero
/// instead.
const DEFAULT_WINDOW_NS: i64 = 3_600_000_000_000;

/// The refusal printed when `--unaudited` is missing.
pub const UNAUDITED_REQUIRED: &str = "sql explain runs SQL against tenant data without writing \
     a query-audit record; pass --unaudited to acknowledge that this run is not audited";

/// What `sql explain` was asked to do.
#[derive(Debug, Clone)]
pub struct ExplainOptions {
    pub tenant: String,
    pub sql: String,
    /// Run the statement and print the executed plan with its metrics, not
    /// only the plan.
    pub analyze: bool,
    /// The operator's acknowledgement that no query-audit record is written.
    pub unaudited: bool,
    /// Event-time window; `None` takes `DEFAULT_WINDOW_NS`, the hour
    /// ending at the command's clock reading.
    pub start_ns: Option<i64>,
    pub end_ns: Option<i64>,
    pub shards: u32,
    pub max_ingest_lag_ns: Option<i64>,
    /// Wall deadline for the resolve, plan and (with `analyze`) the run.
    pub deadline: Duration,
    /// Stop an `--analyze` run after this many rows plus one.
    pub max_rows: Option<usize>,
    /// The engine's partition count; `None` keeps the `SqlConfig` default.
    pub sql_partitions: Option<usize>,
    /// The partition count of a statement the server's aggregate partition
    /// rule raises (ADR-1195, issue #5398); `None` raises no statement.
    pub sql_aggregate_partitions: Option<usize>,
    /// Per-query SQL memory ceiling, derived from the host when omitted.
    pub sql_max_query_bytes: Option<usize>,
}

/// Refuse unless the operator passed `--unaudited`. Runs before anything
/// touches the store.
pub fn require_unaudited(unaudited: bool) -> anyhow::Result<()> {
    if unaudited {
        Ok(())
    } else {
        Err(anyhow::anyhow!(UNAUDITED_REQUIRED))
    }
}

/// Explain (and with `analyze`, run) `opts.sql` for `opts.tenant`, writing the
/// report to `out`.
pub async fn run(
    store: Arc<dyn ObjectStoreBackend>,
    selection: StoreSelection,
    opts: &ExplainOptions,
    now_ns: i64,
    out: &mut dyn Write,
) -> anyhow::Result<()> {
    require_unaudited(opts.unaudited)?;
    validate_query(&opts.sql).map_err(SqlError::from)?;
    let end_ns = opts.end_ns.unwrap_or(now_ns);
    let start_ns = opts
        .start_ns
        .unwrap_or_else(|| end_ns.saturating_sub(DEFAULT_WINDOW_NS));
    if start_ns > end_ns {
        anyhow::bail!("--start must not be after --end");
    }
    let config = sql_config(opts, &HostProfile::detect())?;

    let tenant_hash = TenantId::new(&opts.tenant).hash();
    // These run outside any read phase, where a query handle has no task.
    let control = store.for_task(StoreTask::Control);
    require_tenant_data_present(
        selection,
        control.as_ref(),
        "sql explain",
        &opts.tenant,
        &tenant_hash,
    )
    .await?;
    let declared = durable_declared_columns(control.as_ref(), &tenant_hash).await?;
    let executor = executor(&store, opts, config, declared)?;
    let req = SqlRequest {
        sql: opts.sql.clone(),
        window: TimeRange { start_ns, end_ns },
        window_defaulted: false,
        min_tokens: Vec::new(),
        now_ns,
        deadline: opts.deadline,
        row_window: false,
        max_rows: opts.max_rows,
        budgets: None,
    };

    if !opts.analyze {
        let report = executor
            .explain_accounted_aggregate(
                tenant_hash,
                &req,
                opts.sql_aggregate_partitions,
                &QueryAccounting::new(),
            )
            .await?;
        writeln!(out, "{}", report.plan_text.trim_end())?;
        return Ok(());
    }

    let millis = u64::try_from(req.deadline.as_millis()).unwrap_or(u64::MAX);
    let analyzed = analyze(&executor, tenant_hash, &req, opts.sql_aggregate_partitions);
    let run = tokio::time::timeout(req.deadline, analyzed)
        .await
        .unwrap_or(Err(SqlError::DeadlineExceeded { millis }))?;
    writeln!(out, "{}", run.plan_with_metrics.trim_end())?;
    match (run.row_cap_hit, req.max_rows) {
        (true, Some(cap)) => writeln!(out, "rows: {cap}+ (stopped at --max-rows)")?,
        _ => writeln!(out, "rows: {}", run.rows)?,
    }
    Ok(())
}

/// Resolve, plan and run `req` through the pinned path, the same resolve a
/// Flight SQL query takes, keeping the executed plan. A statement over several
/// signal tables pins one snapshot per table, as Flight SQL does.
/// `aggregate_partitions` applies the HTTP SQL endpoint's aggregate partition
/// rule, which Flight SQL does not have.
async fn analyze(
    executor: &SqlExecutor,
    tenant_hash: TenantHash,
    req: &SqlRequest,
    aggregate_partitions: Option<usize>,
) -> Result<ravel_sql::AnalyzedRun, SqlError> {
    let accounting = QueryAccounting::new();
    let PinnedLanes { lanes, parquet, .. } = executor
        .resolve_pinned_lanes(tenant_hash, req, &accounting)
        .await?;
    let declared = executor
        .resolve_declared_columns(tenant_hash, req.now_ns)
        .await;
    executor
        .plan_pinned_lanes_aggregate(
            tenant_hash,
            lanes,
            &req.sql,
            &accounting,
            PinnedPlanInputs {
                declared,
                parquet: ParquetPlan::Resolved(parquet),
                budgets: None,
            },
            aggregate_partitions,
        )
        .await?
        .with_row_cap(req.max_rows)
        .execute_analyzed()
        .await
}

fn query_memory_limit(host: &HostProfile, sql_max_query_bytes: Option<usize>) -> usize {
    let flags = PerformanceFlags {
        sql_max_query_bytes,
        ..PerformanceFlags::default()
    };
    let resolved = resolve_performance_defaults(host, flags).sql_max_query_bytes;
    // The server's rule deducts an overhead reserve and cache shares, so on a
    // small host it can leave less than the fallback, down to 0.
    match sql_max_query_bytes {
        Some(_) => resolved,
        None => resolved.max(DEFAULT_SQL_MAX_QUERY_BYTES),
    }
}

/// The engine configuration with `--sql-partitions` applied, refused by the
/// same `EngineConfig::validate` the server applies to its own. A zero
/// `--sql-aggregate-partitions` is refused here too, before any store request.
fn sql_config(opts: &ExplainOptions, host: &HostProfile) -> anyhow::Result<SqlConfig> {
    if opts.sql_aggregate_partitions == Some(0) {
        anyhow::bail!("--sql-aggregate-partitions must be at least 1");
    }
    let mut config = SqlConfig {
        max_query_bytes: query_memory_limit(host, opts.sql_max_query_bytes),
        ..SqlConfig::default()
    };
    if let Some(partitions) = opts.sql_partitions {
        config.engine.sql_partition_count = Some(partitions);
        // The server's `--sql-partition-count` turns the first-attempt floor
        // off, so the same count here has to as well to plan the same shape.
        config.first_attempt_min_partitions = 0;
    }
    config
        .engine
        .validate()
        .context("--sql-partitions is not a valid engine setting")?;
    Ok(config)
}

fn executor(
    store: &Arc<dyn ObjectStoreBackend>,
    opts: &ExplainOptions,
    config: SqlConfig,
    declared: Vec<DeclaredColumn>,
) -> anyhow::Result<SqlExecutor> {
    let mut catalog_config = CatalogConfig {
        shard_count: opts.shards,
        ..CatalogConfig::default()
    };
    if let Some(ns) = opts.max_ingest_lag_ns {
        catalog_config.max_ingest_lag_ns = ns;
    }
    let catalog = Catalog::new(Arc::clone(store), catalog_config)
        .map_err(|err| anyhow::anyhow!("failed to build catalog: {err}"))?
        .with_provisioning_enforcement();
    let max_tenant_bytes = config.max_query_bytes;
    Ok(SqlExecutor::new(
        Arc::new(catalog),
        SegmentFetcher::new(Arc::clone(store)),
        LogSegmentFetcher::new(Arc::clone(store)),
        SpanSegmentFetcher::new(Arc::clone(store)),
        config,
        max_tenant_bytes,
    )
    .with_declared_column_source(Arc::new(StaticDeclaredColumns::new(declared))))
}

/// The tenant's declared `logs` columns as a server resolves them from its
/// config record: the typed attribute columns (ADR-0090), then the body path
/// columns (ADR-5699). A server's `--typed-attr-column` base is not visible from
/// here, so a tenant whose record has no attribute list has no attribute columns
/// in this plan. A record with a refused list is an error here; a server serves
/// its last good list instead, which this command does not have.
async fn durable_declared_columns(
    store: &dyn ObjectStoreBackend,
    tenant_hash: &TenantHash,
) -> anyhow::Result<Vec<DeclaredColumn>> {
    let config = read_config_values(store, tenant_hash)
        .await
        .context("failed to read the tenant config record")?;
    Ok(tenant_columns(config.as_ref(), &[])
        .context("the tenant config record's declared logs columns are not usable")?
        .columns)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;
    use ravel_catalog::{
        DeclaredBodyPath, DeclaredColumnType, DeclaredTypedColumn, StorageLayoutWrite,
        TenantConfig, TenantLifecycleState, set_tenant_config,
    };
    use ravel_object_store::memory::MemoryStore;
    use ravel_server::declared_columns::TenantConfigDeclaredColumns;
    use ravel_server::typed_attr_config::TypedAttrColumnConfig;
    use ravel_sql::DeclaredColumnSource;

    /// The columns this command plans with are the ones a server without flag
    /// columns serves for the same record.
    ///
    /// FLIP: reading `typed_attr_columns` alone leaves out the body column.
    #[tokio::test]
    async fn the_declared_columns_are_the_servers() {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = TenantId::new("acme").hash();
        let mut config = TenantConfig {
            typed_attr_columns: Some(vec![DeclaredTypedColumn {
                key: "http.status".to_string(),
                ty: DeclaredColumnType::I64,
            }]),
            ..TenantConfig::new(TenantLifecycleState::Active)
        };
        config
            .set_body_paths(
                vec![DeclaredBodyPath {
                    path: vec!["user".to_string(), "id".to_string()],
                    ty: DeclaredColumnType::Str,
                    name: "user_id".to_string(),
                }],
                StorageLayoutWrite::ReadersRolledOut,
            )
            .expect("a valid body path");
        set_tenant_config(store.as_ref(), &tenant, &config, 1)
            .await
            .expect("store the record");

        let here = durable_declared_columns(store.as_ref(), &tenant)
            .await
            .expect("a usable record");
        let server =
            TenantConfigDeclaredColumns::new(TypedAttrColumnConfig::default(), Arc::clone(&store));
        assert_eq!(here, server.declared_columns(tenant, 1).await);
        assert_eq!(
            here.iter()
                .map(|column| (column.name(), column.body_path().map(<[String]>::len)))
                .collect::<Vec<_>>(),
            [("http.status", None), ("user_id", Some(2))]
        );
    }

    #[test]
    fn query_memory_limit_uses_server_defaults_and_honors_overrides() {
        let unknown = HostProfile::new(4, None, None, None, None, None, None, None, None);
        assert_eq!(query_memory_limit(&unknown, None), 256 * 1024 * 1024);

        let total = Some(8 * 1024 * 1024 * 1024);
        let host = HostProfile::new(4, total, total, None, None, None, None, None, None);
        let expected = resolve_performance_defaults(&host, PerformanceFlags::default());
        assert!(expected.sql_max_query_bytes_remainder_capped);
        assert_eq!(
            query_memory_limit(&host, None),
            expected.sql_max_query_bytes
        );
        assert_eq!(query_memory_limit(&host, Some(123456)), 123456);
    }

    /// On a host whose computed limit is below 256 MiB the command runs with
    /// 256 MiB, and an explicit value below that is still used as given.
    #[test]
    fn query_memory_limit_has_a_floor_on_a_small_host() {
        for mib in [256, 512] {
            let total = Some(mib * 1024 * 1024);
            let host = HostProfile::new(4, total, total, None, None, None, None, None, None);
            let computed = resolve_performance_defaults(&host, PerformanceFlags::default());
            assert!(
                computed.sql_max_query_bytes < 256 * 1024 * 1024,
                "the server's rule gives {} on a {mib} MiB host",
                computed.sql_max_query_bytes
            );
            assert_eq!(query_memory_limit(&host, None), 256 * 1024 * 1024);
            assert_eq!(query_memory_limit(&host, Some(123456)), 123456);
        }
    }

    /// The configuration the command runs with carries the limit resolved for
    /// the host it is given, and the flag's value when the flag is set.
    #[test]
    fn sql_config_takes_its_memory_limit_from_the_host_or_the_flag() {
        let mut opts = ExplainOptions {
            tenant: "t".to_string(),
            sql: "SELECT 1".to_string(),
            analyze: false,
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
        };
        let total = Some(8 * 1024 * 1024 * 1024);
        let host = HostProfile::new(4, total, total, None, None, None, None, None, None);
        let derived = resolve_performance_defaults(&host, PerformanceFlags::default());
        assert_ne!(derived.sql_max_query_bytes, 256 * 1024 * 1024);
        let config = sql_config(&opts, &host).expect("valid options");
        assert_eq!(config.max_query_bytes, derived.sql_max_query_bytes);

        opts.sql_max_query_bytes = Some(123456);
        let config = sql_config(&opts, &host).expect("valid options");
        assert_eq!(config.max_query_bytes, 123456);
    }
}
