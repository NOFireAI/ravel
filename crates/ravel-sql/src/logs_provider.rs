//! `LogsTableProvider`: the `logs` table over one query's already-resolved,
//! owned `Snapshot` for `Signal::Logs` (ADR-0033). The log-signal sibling of
//! [`crate::provider::RavelTableProvider`].
//!
//! Like the metrics provider, this takes an owned, already-resolved `Snapshot`
//! (resolution is the endpoint's job) and a [`LogSegmentFetcher`], and
//! never resolves. `scan` extracts widen-only pushdown from the filters
//! (crate::logs_pushdown), prunes the snapshot's segments by
//! [`LogSegmentFetcher::ts_range_relevant`] against the extracted ts bounds
//! and then by declared-column statistics (crate::logs_stats_prune, ADR-2121
//! D1), and builds a single [`LogsScanExec`] leaf.
//!
//! `supports_filters_pushdown` returns `Inexact` for every filter except one
//! that resolves purely to a `ts` bound and/or a `has_word` call, which the
//! reader re-verifies per row and so answers `Exact` (issue #733). Everything
//! else DataFusion re-applies above the scan, so pruning may only widen. An
//! attribute predicate (`attrs['k']='v'`) is
//! pushed only into the prune-only channel ([`LogsPushdown::prune`]), which
//! drives POSTINGS block pruning inside the reader and is never evaluated per
//! row: a stream-level or per-record prune used as a filter would be unsound
//! against the merged `attrs` column (crate::logs_pushdown, crate::logs_scan).
//! The equality itself is still evaluated entirely by DataFusion's residual over
//! the merged column, so the channel changes which blocks the fetch reads and
//! never which rows the query returns.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::DFSchema;
use datafusion::error::Result as DFResult;
use datafusion::logical_expr::expr_rewriter::unnormalize_col;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
#[cfg(feature = "flight-sql")]
use datafusion::physical_expr::expressions::col;
use datafusion::physical_plan::ExecutionPlan;
#[cfg(feature = "flight-sql")]
use datafusion::physical_plan::projection::ProjectionExec;
use ravel_catalog::{Catalog, LoadedColumnStats, SegmentRef, Snapshot, SnapshotParts};
use ravel_query::LogSegmentFetcher;
use ravel_query::PhaseAccounting;
use ravel_query::erasure::{ErasurePredicate, snapshot_pending_erasure_predicates};
use ravel_types::TenantHash;
#[cfg(test)]
use ravel_types::accounting::QueryAccounting;

use crate::declared::{DeclaredColumn, KeyIndexDeclaration};
#[cfg(feature = "flight-sql")]
use crate::distributed::{WorkerSlice, WorkerSliceClient};
#[cfg(feature = "flight-sql")]
use crate::distributed_rlog::{
    DistributedRlogContext, LOGS_ORDER_COLS, distributed_logs_plan, sort_slice_fragment,
};
#[cfg(feature = "flight-sql")]
use crate::flight_ticket::SlicePushdown;
use crate::logs_pushdown::{
    LogsPushdown, extract_logs_keyed, filter_has_row_filter, filter_is_exact,
};
use crate::logs_scan::{
    CountIndexSource, LogsKeyIndexRoute, LogsScanExec, RowFilters, ScanExecutions,
    SpeculativeBudget,
};
use crate::logs_schema::{checked_logs_schema, logs_schema, logs_schema_with_declared};
use crate::logs_stats_prune::prune_segments_by_stats;
use crate::scan_budget::ScanBudget;
use crate::validate::ValidationError;

/// The `logs` table provider for one tenant over one pinned `Signal::Logs`
/// snapshot.
pub struct LogsTableProvider {
    snapshot: Arc<Snapshot>,
    tenant_hash: TenantHash,
    fetcher: LogSegmentFetcher,
    schema: SchemaRef,
    /// This query's phase-split accounting handle (ADR-0044, issue #796),
    /// cloned into every `LogsScanExec` the provider builds so every store
    /// fetch the scan issues on this query's behalf is recorded against the
    /// right phase.
    phase_accounting: PhaseAccounting,
    /// Pending selective-erasure predicates derived once from
    /// `snapshot.pending_erasure` (ADR-0064 decision 2), cloned
    /// into every `LogsScanExec` the provider builds.
    erasure: Arc<Vec<ErasurePredicate>>,
    /// The tenant's declared typed attribute columns (ADR-0090), in schema-
    /// append order. Resolved once per plan by `SqlExecutor` and installed with
    /// [`LogsTableProvider::with_declared_columns`]; empty for a
    /// zero-declaration query, which reproduces the pre-ADR-0090 provider
    /// exactly. The provider's advertised [`Self::schema`] and every
    /// `LogsScanExec` it builds are derived from this list.
    declared: Arc<Vec<DeclaredColumn>>,
    /// Why [`Self::declared`] makes no table, if it does not.
    declared_error: Option<ValidationError>,
    /// The fields the tenant's writers index in KEY_IDX, installed with
    /// [`LogsTableProvider::with_key_index`]. Only an equality on a field named
    /// here reaches the KEY_IDX probe; the default names none.
    key_index: KeyIndexDeclaration,
    /// Exact per-segment column statistics for the tenant's declared columns
    /// (ADR-0850), resolved once per plan by `SqlExecutor` and installed with
    /// [`LogsTableProvider::with_column_stats`]. `None` -- the default -- is
    /// byte-identical to the pre-ADR-0850 provider: every metadata-only path
    /// degrades to scanning.
    column_stats: Option<Arc<LoadedColumnStats>>,
    /// The coordinator-side distributed fan-out (ADR-0071; #326), if this
    /// provider is acting as a distributed coordinator. `None` -- the default,
    /// and every non-Flight build -- is the local scan path unchanged.
    #[cfg(feature = "flight-sql")]
    distributed: Option<DistributedRlogContext>,
    /// Whether every `LogsScanExec` this provider builds publishes its
    /// per-segment scan timeline (`SqlConfig::segment_timing`). `false` by
    /// default, installed with [`Self::with_segment_timing`].
    segment_timing: bool,
    /// The speculative budget of every `LogsScanExec` this provider builds,
    /// installed with [`Self::with_speculative_opens`]. `None` by default.
    speculative: Option<SpeculativeBudget>,
    /// Whether [`Self::build_scan`] skips segments by declared-column
    /// statistics (ADR-2121 D1). Always `true` outside tests, which turn it
    /// off to compare against the unpruned scan.
    stats_pruning: bool,
    /// Whether [`TableProvider::scan`] pushes `LIKE '%literal%'` into the
    /// scan as `Predicate::Contains` (ADR-2773, contains-arm amendment).
    /// Always `true` outside tests, which turn it off to compare against the
    /// unpushed scan.
    contains_pushdown: bool,
    /// Whether [`TableProvider::scan`] prunes the blocks with no `trace_id`
    /// page for a `trace_id IS NOT NULL` conjunct. Always `true` outside
    /// tests, which turn it off to compare against the unpruned scan.
    trace_id_presence_prune: bool,
    /// Whether [`TableProvider::scan`] hands the scan the
    /// [`LogsPushdown::row_filters`] conjuncts to evaluate on each batch it
    /// builds (ADR-0093, exact not-equal amendment). Always `true` outside
    /// tests, which turn it off for the reference the residual alone answers.
    row_filter_pushdown: bool,
    /// The executor's record of scan executions (issue #3192), handed to
    /// every `LogsScanExec` this provider builds. `None` by default, installed
    /// with [`Self::with_scan_executions`].
    scan_executions: Option<Arc<ScanExecutions>>,
    /// The statement's byte and store-request budgets (issue #1409), checked
    /// by every `LogsScanExec` this provider builds after each store read and
    /// passed to the distributed fan-out. Unlimited over this provider's own
    /// accounting by default, installed with [`Self::with_scan_budget`].
    scan_budget: ScanBudget,
    /// The tier-2 router's inputs over this provider's whole snapshot, `None`
    /// for a snapshot resolved without its parts, which leaves every segment
    /// to its object's KEY_IDX.
    key_index_route: Option<LogsKeyIndexRoute>,
    /// The snapshot and the resolve's own parts every scan carries for the
    /// count-index shortcut (ADR-5255 decision 9), installed with
    /// [`Self::with_count_index_reads`]. `None`, the default, leaves every
    /// scan without them, so the shortcut never plans.
    count_index: Option<Arc<CountIndexSource>>,
}

impl LogsTableProvider {
    /// Build a provider around an owned, already-resolved `Signal::Logs`
    /// snapshot. Admission and budget config live on the resolve-time seam
    ///, not on the provider, so this no longer takes a
    /// config parameter.
    pub fn new(
        snapshot: Snapshot,
        tenant_hash: TenantHash,
        fetcher: LogSegmentFetcher,
        phase_accounting: PhaseAccounting,
    ) -> Self {
        let erasure = Arc::new(snapshot_pending_erasure_predicates(&snapshot));
        let scan_budget = ScanBudget::unlimited(&phase_accounting);
        LogsTableProvider {
            snapshot: Arc::new(snapshot),
            tenant_hash,
            fetcher,
            schema: logs_schema(),
            phase_accounting,
            erasure,
            declared: Arc::new(Vec::new()),
            declared_error: None,
            key_index: KeyIndexDeclaration::default(),
            column_stats: None,
            #[cfg(feature = "flight-sql")]
            distributed: None,
            segment_timing: false,
            speculative: None,
            stats_pruning: true,
            contains_pushdown: true,
            trace_id_presence_prune: true,
            row_filter_pushdown: true,
            scan_executions: None,
            scan_budget,
            key_index_route: None,
            count_index: None,
        }
    }

    /// Hand every scan this provider builds the parts `parts`, which must be
    /// the value the resolve that produced this provider's snapshot returned
    /// (one rebuilt with `SnapshotParts::new` carries no count-index
    /// references), and the store the `.cidx` objects are read from, so an
    /// eligible `has_word` count can be answered from the count index
    /// (`crate::count_index`).
    #[must_use]
    pub(crate) fn with_count_index_reads(
        mut self,
        parts: SnapshotParts,
        store: Arc<dyn ravel_object_store::ObjectStoreBackend>,
    ) -> Self {
        self.count_index = Some(Arc::new(CountIndexSource {
            snapshot: Arc::clone(&self.snapshot),
            parts,
            store,
        }));
        self
    }

    /// Route declared-key lookups through the parts' key-index leaves once
    /// per scan (ADR-3692 decision 4). `parts` must come from the resolve that
    /// produced this provider's snapshot; a mismatch fails the lookup.
    #[must_use]
    pub fn with_key_index_route(mut self, catalog: Arc<Catalog>, parts: SnapshotParts) -> Self {
        self.key_index_route = Some(LogsKeyIndexRoute {
            catalog,
            parts,
            max_probed_parts: None,
        });
        self
    }

    /// Lower the router's part ceiling to `max_parts` (never above the ADR's
    /// `P_max`). A no-op without [`Self::with_key_index_route`].
    #[must_use]
    pub fn with_key_index_max_probed_parts(mut self, max_parts: Option<usize>) -> Self {
        if let Some(ctx) = &mut self.key_index_route {
            ctx.max_probed_parts = max_parts;
        }
        self
    }

    /// Install a coordinator-side distributed scan context (ADR-0071; #326). With
    /// it, [`TableProvider::scan`] fans the `logs` scan out to the given worker
    /// endpoints -- one [`crate::distributed_rlog::DistributedSliceScanExec`]
    /// partition per slice, feeding the no-dedup `SortPreservingMergeExec` --
    /// instead of scanning the local snapshot. Without it, the provider is
    /// unchanged. Only compiled with the Flight transport, which is the only
    /// thing that can carry a slice ticket.
    #[cfg(feature = "flight-sql")]
    pub fn with_distributed_scan(
        mut self,
        endpoints: Vec<WorkerSlice>,
        client: Arc<dyn WorkerSliceClient>,
    ) -> Self {
        self.distributed = Some(DistributedRlogContext { endpoints, client });
        self
    }

    /// The worker-side fragment for a distributed `logs` scan (ADR-0071; #326):
    /// the whole-snapshot [`LogsScanExec`] (all columns, no pushdown) wrapped in a
    /// single globally-sorted partition under the `logs` total-order key. A worker
    /// executes this over its slice and streams the result to the coordinator,
    /// whose `DistributedSliceScanExec` exposes each worker stream as one sorted
    /// partition feeding the SAME no-dedup merge. There is NO dedup, in the worker
    /// or the coordinator: logs have no query-time dedup, so every fetched record
    /// is returned.
    #[cfg(feature = "flight-sql")]
    pub fn worker_fragment(&self, target_partitions: usize) -> DFResult<Arc<dyn ExecutionPlan>> {
        self.worker_fragment_with_pushdown(target_partitions, None)
    }

    /// [`Self::worker_fragment`], scanning under the coordinator's pushdown the
    /// slice ticket carried (issue #2755): its time bounds window the read and
    /// its prune comparisons (attribute equalities and declared column
    /// comparisons) drive segment stats pruning and block pruning, and its
    /// exact-key equalities drive the plan's KEY_IDX probe (ADR-2707 decision
    /// 5), so the worker decodes only the blocks they admit. `None`, or a spans pushdown,
    /// is the no-pushdown read. The coordinator re-applies every filter above
    /// the merge, so the pushdown only narrows what is decoded.
    #[cfg(feature = "flight-sql")]
    pub fn worker_fragment_with_pushdown(
        &self,
        target_partitions: usize,
        pushdown: Option<&SlicePushdown>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let pushdown = pushdown
            .and_then(SlicePushdown::as_logs)
            .cloned()
            .unwrap_or_default();
        let scan = self.build_scan(target_partitions, &pushdown, None, RowFilters::default())?;
        sort_slice_fragment(scan, &self.schema, LOGS_ORDER_COLS)
    }

    /// Apply projection pushdown (column selection only) above `plan`, used only
    /// on the distributed path where the fan-out returns the full public schema
    /// and DataFusion asked for a subset. The local path pushes projection into
    /// the scan instead (see [`Self::build_scan`]).
    #[cfg(feature = "flight-sql")]
    fn apply_projection(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        projection: Option<&Vec<usize>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        match projection {
            Some(proj) => {
                let exprs = proj
                    .iter()
                    .map(|&i| {
                        let name = self.schema.field(i).name();
                        Ok((col(name, &self.schema)?, name.to_string()))
                    })
                    .collect::<DFResult<Vec<_>>>()?;
                Ok(Arc::new(ProjectionExec::try_new(exprs, plan)?))
            }
            None => Ok(plan),
        }
    }

    /// Install the tenant's declared typed attribute columns (ADR-0090), which
    /// the caller (`SqlExecutor`) resolved once per plan and threaded down. The
    /// provider's advertised schema becomes
    /// `logs_schema_with_declared(&declared)` and every scan it builds carries
    /// the list, so a declared column projects as a native typed Arrow column.
    ///
    /// A builder method rather than a `new` parameter so `LogsTableProvider::new`
    /// stays source-compatible with existing callers and tests: the
    /// zero-declaration default is exactly the base `logs` schema.
    ///
    /// A list that gives the table two columns of one name is kept as its
    /// [`checked_logs_schema`] error, which every scan then returns.
    pub fn with_declared_columns(mut self, declared: Vec<DeclaredColumn>) -> Self {
        self.schema = logs_schema_with_declared(&declared);
        self.declared_error = checked_logs_schema(&declared).err();
        self.declared = Arc::new(declared);
        self
    }

    /// Install the tenant's KEY_IDX declaration, resolved once per plan by
    /// `SqlExecutor` beside the declared columns. An exact-key equality on a
    /// field it does not name is not offered to the KEY_IDX probe.
    pub fn with_key_index(mut self, key_index: KeyIndexDeclaration) -> Self {
        self.key_index = key_index;
        self
    }

    /// Install this plan's loaded column statistics (ADR-0850), resolved once
    /// by `SqlExecutor` via `Catalog::load_column_stats` and threaded down. A
    /// builder method for the same reason [`Self::with_declared_columns`] is
    /// one: `LogsTableProvider::new` stays source-compatible, and `None` (the
    /// default) reproduces the pre-ADR-0850 provider exactly.
    pub fn with_column_stats(mut self, column_stats: Option<Arc<LoadedColumnStats>>) -> Self {
        self.column_stats = column_stats;
        self
    }

    /// Turn on every `LogsScanExec` this provider builds publishing its
    /// per-segment scan timeline (issue #913). `false` (the default)
    /// reproduces the pre-timeline-gate provider exactly: `LogsScanExec`
    /// registers none of the `seg_*_offset` metrics and
    /// `accumulate_scan_timing` finds no per-segment rows to fold. A builder
    /// method for the same reason [`Self::with_declared_columns`] is one:
    /// `LogsTableProvider::new` stays source-compatible.
    pub fn with_segment_timing(mut self, segment_timing: bool) -> Self {
        self.segment_timing = segment_timing;
        self
    }

    /// Start every logs scan a `LIMIT` can end early with at most `requests`
    /// unplanned objects and `bytes` of their catalog sizes open at once
    /// (ADR-5480 decision 4). 0 `requests`, like a provider without this call,
    /// bounds nothing.
    pub fn with_speculative_opens(mut self, requests: usize, bytes: u64) -> Self {
        self.speculative = SpeculativeBudget::new(requests, bytes);
        self
    }

    /// Hand every `LogsScanExec` this provider builds the executor's record of
    /// scan executions, so a repeated scan alternates its publication
    /// direction (issue #3192). A builder method for the same reason
    /// [`Self::with_segment_timing`] is one.
    pub(crate) fn with_scan_executions(mut self, scan_executions: Arc<ScanExecutions>) -> Self {
        self.scan_executions = Some(scan_executions);
        self
    }

    /// Install the statement's scan budget (issue #1409): every
    /// `LogsScanExec` this provider builds refuses once the statement total
    /// passes the effective `max_bytes_scanned` or `max_s3_requests`, and the
    /// distributed fan-out carries the same byte ceiling.
    pub(crate) fn with_scan_budget(mut self, scan_budget: ScanBudget) -> Self {
        self.scan_budget = scan_budget;
        self
    }

    /// Turn plan-time statistics pruning off, so a test can compare the rows
    /// and fetches of the same query with and without it.
    #[cfg(test)]
    pub(crate) fn with_stats_pruning(mut self, stats_pruning: bool) -> Self {
        self.stats_pruning = stats_pruning;
        self
    }

    /// Turn `Predicate::Contains` pushdown off, so a test can compare the rows
    /// and counters of the same `LIKE` query with and without it.
    #[cfg(test)]
    pub(crate) fn with_contains_pushdown(mut self, contains_pushdown: bool) -> Self {
        self.contains_pushdown = contains_pushdown;
        self
    }

    /// Turn the `trace_id IS NOT NULL` block prune off, so a test can compare
    /// the rows and counters of the same query with and without it.
    #[cfg(test)]
    pub(crate) fn with_trace_id_presence_prune(mut self, on: bool) -> Self {
        self.trace_id_presence_prune = on;
        self
    }

    /// Turn the scan's row filter off, so the residual `FilterExec` above the
    /// scan is the only evaluator of a declared `Str` column's `<>`. For tests
    /// that compare answers and counters against the scan with it on.
    #[doc(hidden)]
    pub fn with_row_filter_pushdown(mut self, row_filter_pushdown: bool) -> Self {
        self.row_filter_pushdown = row_filter_pushdown;
        self
    }

    /// Build the scan over every segment in the snapshot with no pushdown and
    /// no projection (every column). Exposed (like the metrics provider's
    /// `plan`) so tests can execute the scan without a SQL front-end.
    pub fn plan(&self, target_partitions: usize) -> DFResult<Arc<dyn ExecutionPlan>> {
        self.build_scan(
            target_partitions,
            &LogsPushdown::default(),
            None,
            RowFilters::default(),
        )
    }

    /// Build the scan for a set of filters, extracting the pushdown from them.
    /// Exposed so tests exercise the whole `extract_logs` -> prune -> scan path.
    /// With no session to build physical expressions, the scan gets no row
    /// filter; the caller's residual evaluates those conjuncts.
    pub fn plan_filters(
        &self,
        target_partitions: usize,
        filters: &[Expr],
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        self.build_scan(
            target_partitions,
            &extract_logs_keyed(filters, self.declared.as_ref(), &self.key_index),
            None,
            RowFilters::default(),
        )
    }

    /// Admission (the sealed-segment cap) is decided exactly once, at
    /// resolve time, by `SqlExecutor::resolve` calling `ravel_query::admit`
    /// over the full, unpruned snapshot and its `SegmentOrigins`.
    /// `pruned_segments` below is a further, client-side,
    /// widen-only ts subset of that already-admitted snapshot, so
    /// re-checking a count against it here would be a second, weaker check
    /// over the wrong set (post-prune, origin-blind); it is not
    /// reimplemented. The same holds for the statistics pruning below
    /// (ADR-2121 D1): a segment it skips was still admitted.
    fn build_scan(
        &self,
        target_partitions: usize,
        pushdown: &LogsPushdown,
        projection: Option<&Vec<usize>>,
        row_filters: RowFilters,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let segments = self.pruned_segments(pushdown);
        let (segments, pruned_by_stats) = if self.stats_pruning {
            prune_segments_by_stats(
                segments,
                &pushdown.prune,
                self.declared.as_ref(),
                self.column_stats.as_deref(),
            )
        } else {
            (segments, 0)
        };
        let scan = LogsScanExec::new(
            self.tenant_hash,
            self.fetcher.clone(),
            &segments,
            target_partitions,
            pushdown.ts_min(),
            pushdown.ts_max(),
            Arc::new(pushdown.content.clone()),
            Arc::new(pushdown.scan_prune()),
            Arc::clone(&self.erasure),
            projection,
            self.phase_accounting.clone(),
            Arc::clone(&self.schema),
            Arc::clone(&self.declared),
        )?;
        let scan = if row_filters.is_empty() {
            scan
        } else {
            scan.with_row_filters(row_filters)?
        };
        let scan = scan
            .with_column_stats(self.column_stats.clone())
            .with_segment_timing(self.segment_timing)
            .with_speculative_budget(self.speculative)
            .with_segments_pruned_by_stats(pruned_by_stats)
            .with_key_equals(Arc::new(pushdown.key_equals.clone()))
            .with_key_in(pushdown.key_in.clone().map(Arc::new))
            .with_scan_executions(self.scan_executions.clone())
            .with_scan_budget(self.scan_budget.clone())
            .with_key_index_route(self.scan_key_index_route(&segments, pushdown))
            .with_count_index(self.count_index.clone());
        Ok(Arc::new(scan))
    }

    /// The router's inputs re-aligned to `segments`, the scan's subset of the
    /// snapshot. `None` unless the scan carries exactly one key arm, one
    /// declared-key equality or one `IN` set (ADR-3692, key set amendment);
    /// `None` too without parts, or with parts that do not line up with the
    /// snapshot, which leaves every segment to tier 1.
    fn scan_key_index_route(
        &self,
        segments: &[SegmentRef],
        pushdown: &LogsPushdown,
    ) -> Option<Arc<LogsKeyIndexRoute>> {
        let ctx = self.key_index_route.as_ref()?;
        // One key arm only, an equality or an `IN` set: a routed segment
        // skips the tier-1 probe, which intersects every arm's block set and
        // so prunes more when there are several.
        if pushdown.key_equals.len() + usize::from(pushdown.key_in.is_some()) != 1 {
            return None;
        }
        let segment_count = self.snapshot.segments.len();
        if ctx.parts.origin.len() != segment_count {
            tracing::warn!(
                origins = ctx.parts.origin.len(),
                segments = segment_count,
                "logs key-index route: part origins do not match the snapshot's segments; \
                 the scan is left to tier 1"
            );
            return None;
        }
        let by_key: HashMap<&str, _> = self
            .snapshot
            .segments
            .iter()
            .zip(&ctx.parts.origin)
            .map(|(s, o)| (s.data_object_key.as_str(), *o))
            .collect();
        let origin = segments
            .iter()
            .map(|s| by_key.get(s.data_object_key.as_str()).copied().flatten())
            .collect();
        Some(Arc::new(LogsKeyIndexRoute {
            catalog: Arc::clone(&ctx.catalog),
            parts: SnapshotParts::new(ctx.parts.parts.clone(), origin),
            max_probed_parts: ctx.max_probed_parts,
        }))
    }

    /// Segments whose event-time span overlaps the extracted ts bounds.
    /// Widen-only: a segment is dropped only when its whole span lies outside a
    /// proven-required bound (via [`LogSegmentFetcher::ts_range_relevant`], the
    /// same catalog-summary check `fetch` uses); with no bound, every segment is
    /// kept.
    fn pruned_segments(&self, pushdown: &LogsPushdown) -> Vec<SegmentRef> {
        let (ts_min, ts_max) = (pushdown.ts_min(), pushdown.ts_max());
        self.snapshot
            .segments
            .iter()
            .filter(|s| LogSegmentFetcher::ts_range_relevant(s, ts_min, ts_max))
            .cloned()
            .collect()
    }
}

impl fmt::Debug for LogsTableProvider {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("LogsTableProvider")
            .field("segments", &self.snapshot.segments.len())
            .finish()
    }
}

#[async_trait]
impl TableProvider for LogsTableProvider {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    /// `Exact` for a filter that resolves purely to `ts` bounds, `has_word`
    /// content predicates and declared `Str` `<>` row filters; `Inexact` for
    /// everything else (issue #733).
    ///
    /// The split follows which reader channel the extracted predicate lands in
    /// ([`crate::logs_pushdown`]):
    ///
    /// - `ts` bounds and `has_word` arms, a same-column AND/OR/NOT tree of
    ///   `has_word` calls, and a body regex or `LIKE` match, go to the exact
    ///   channel
    ///   ([`LogsPushdown::ts_lo`]/[`LogsPushdown::ts_hi`],
    ///   [`LogsPushdown::content`]), which `ravel_query`'s `combined_predicate`
    ///   folds into the single `Predicate` the reader re-verifies per decoded
    ///   row: `ravel_logseg::reader`'s `eval` reads that row's own `ts` for
    ///   `Predicate::TsRange` and that row's own field text for
    ///   `Predicate::HasWord`, `Predicate::AnyHasWord`,
    ///   `Predicate::HasWordTree` and `Predicate::BodyMatch`. Nothing survives
    ///   for a residual to re-check,
    ///   so the filter can be deleted from the plan. Deleting it is what lets
    ///   `LogsScanExec`'s exact leaf statistics reach DataFusion's
    ///   `AggregateStatistics` rule: a `FilterExec` above the scan would report
    ///   its own non-exact statistics instead of passing the leaf's through.
    /// - A declared `Str` column's `<>` against a non-NULL string literal goes
    ///   to [`LogsPushdown::row_filters`]. [`TableProvider::scan`] builds the
    ///   session's own physical expression for it, and the scan applies it to
    ///   every batch it builds, on both emission paths and on every rebuilt
    ///   scan (ADR-0093, exact not-equal amendment), so the `FilterExec` above
    ///   would drop nothing and the filter is deleted
    ///   (`exact_not_equal_conjunct_is_exact_and_leaves_no_filter`). With the
    ///   row filter turned off ([`Self::with_row_filter_pushdown`]) the scan
    ///   receives none, and the filter stays `Inexact`.
    /// - A declared `I64` column's `=` against a non-NULL integer literal goes
    ///   to [`LogsPushdown::row_filters`] the same way, and is `Exact` under
    ///   the same conditions (ADR-0093, I64 equality amendment); its prune arm
    ///   and key still narrow the blocks read
    ///   (`prune_channel_filters_stay_inexact`).
    /// - `trace_id IS NOT NULL` sets [`LogsPushdown::requires_trace_id`], which
    ///   drops whole blocks only, so it is `Inexact`: a kept block can hold
    ///   rows without a trace id.
    /// - Everything else -- an `attrs['k'] = 'v'` equality, every other
    ///   declared typed column predicate (ADR-0093) -- goes to the prune-only
    ///   [`LogsPushdown::prune`] channel. `open_scan` passes that channel
    ///   separately from the exact predicate and the reader uses it for block
    ///   pruning ONLY, never per row, so DataFusion's residual stays the sole
    ///   exact evaluator and the filter must stay `Inexact`.
    ///
    /// A filter the extractor recognizes only in part (a `ts` bound AND-ed with
    /// an unrecognized sub-expression in one unsplit `Expr`) is `Inexact`, not
    /// partially credited, and so is one it recognizes nothing in.
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DFResult<Vec<TableProviderFilterPushDown>> {
        // The distributed coordinator path hands workers only a prune hint
        // they may ignore (see `scan` below), so every filter it plans MUST
        // come back as a residual above the fan-out. Reporting `Exact` there
        // would delete a predicate nothing re-applies.
        #[cfg(feature = "flight-sql")]
        if self.distributed.is_some() {
            return Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()]);
        }
        Ok(filters
            .iter()
            .map(|f| {
                let declared = self.declared.as_ref();
                if filter_is_exact(f, declared)
                    && (self.row_filter_pushdown || !filter_has_row_filter(f, declared))
                {
                    TableProviderFilterPushDown::Exact
                } else {
                    TableProviderFilterPushDown::Inexact
                }
            })
            .collect())
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        _limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if let Some(error) = &self.declared_error {
            return Err(crate::SqlError::from(error.clone()).into());
        }
        // Distributed coordinator path (ADR-0071; #326): fan out to worker slices
        // instead of scanning locally. The scan's `_limit` is honored as a
        // fetch-stop hint across the distributed partitions, with the exact limit
        // re-applied above the merge (over-fetch is safe, under-fetch is not).
        // Filters are re-applied above the returned plan by DataFusion (with a
        // coordinator installed, `supports_filters_pushdown` reports `Inexact`
        // for every filter for exactly this reason). The extracted time bounds
        // and prune comparisons ride to each worker with its slice ticket
        // (#2755) and only narrow which blocks it decodes; the content channel
        // is not carried, which widens a worker's read and never changes a
        // row. The fan-out folds worker bytes into the query accounting under
        // the statement's effective `max_bytes_scanned` (issue #1409), the
        // ceiling the local path checks after each store read.
        #[cfg(feature = "flight-sql")]
        if let Some(dist) = &self.distributed {
            let pushdown = extract_logs_keyed(filters, self.declared.as_ref(), &self.key_index);
            let plan = distributed_logs_plan(
                dist.endpoints.clone(),
                Arc::clone(&dist.client),
                Arc::clone(&self.schema),
                _limit,
                self.phase_accounting.scan().clone(),
                self.scan_budget.max_bytes_scanned(),
                Some(SlicePushdown::logs(&pushdown)),
            )?;
            return self.apply_projection(plan, projection);
        }

        let target_partitions = state.config().target_partitions();
        let mut pushdown = extract_logs_keyed(filters, self.declared.as_ref(), &self.key_index);
        if !self.contains_pushdown {
            pushdown
                .content
                .retain(|p| !matches!(p, ravel_logseg::Predicate::Contains { .. }));
        }
        pushdown.requires_trace_id &= self.trace_id_presence_prune;
        // Projection pushdown reaches the reader (ADR-0087 decision 3): the
        // scan's output schema *is* the projection, and the resolved column set
        // stops the RLOG reader decoding the pages of columns nothing reads.
        // There is no `ProjectionExec` above the scan any more; one would have
        // dropped columns the scan had already paid to decode and materialize.
        //
        // The projection DataFusion hands us already contains every column its
        // residual `FilterExec` above this scan will read: an `Inexact` filter
        // survives above the scan, so the optimizer keeps its columns in the
        // scan's projection. An `Exact` one does not survive and its columns may
        // well be projected out, which is safe because `LogsScanExec` separately
        // adds the columns its own pushed content predicates and pending erasure
        // predicates need (`logs_scan::resolve_columns`); those are not visible
        // in the projection at all.
        //
        // The row filter conjuncts are built by this session against the full
        // `logs` schema, unqualified as the physical planner hands filters to
        // a provider, the expression a `FilterExec` above would run; the
        // scan rebinds their columns to its build schema and builds a column
        // the projection leaves out (`logs_scan::row_filter`).
        if !self.row_filter_pushdown {
            pushdown.row_filters.clear();
        }
        let full = DFSchema::try_from(self.schema.as_ref().clone())?;
        let row_filters = RowFilters::new(
            pushdown
                .row_filters
                .iter()
                .map(|e| state.create_physical_expr(unnormalize_col(e.clone()), &full))
                .collect::<DFResult<Vec<_>>>()?,
        );
        self.build_scan(target_partitions, &pushdown, projection, row_filters)
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used)]
mod tests {
    use std::collections::BTreeSet;

    use datafusion::arrow::array::{StringArray, TimestampNanosecondArray};
    use datafusion::arrow::record_batch::RecordBatch;
    use proptest::prelude::*;
    use ravel_catalog::SegmentLevel;
    use ravel_logseg::writer::ObjectIdentity;
    use ravel_logseg::{AttrValue, LogRecord, RlogConfig, RlogWriter, stream_attrs_bytes};
    use ravel_object_store::memory::MemoryStore;
    use ravel_object_store::{ObjectStoreBackend, PutOptions};
    use uuid::Uuid;

    use super::*;
    use crate::SqlError;
    use crate::config::SqlConfig;
    use crate::memory::TenantMemoryAccountant;
    use crate::session::{SessionTable, build_session};

    fn identity() -> ObjectIdentity {
        ObjectIdentity {
            // Must match the `TenantHash([7u8; 16])` every provider in these
            // tests is constructed with: the RLOG read path enforces a footer
            // tenant_hash check (`fetch_accounted_with_tenant`, which
            // `LogsScanExec` calls), so an object whose footer names a different
            // tenant than the fetch fails closed with
            // `LogFetchError::Corrupt(IdentityMismatch("tenant_hash"))`.
            tenant_hash: [7u8; 16],
            shard: 0,
            writer_id: [2u8; 16],
            writer_epoch: 1,
            writer_seq: 1,
        }
    }

    fn s(v: &str) -> AttrValue {
        AttrValue::Str(v.to_string())
    }

    /// A record on the stream identified by `resource`, carrying per-record
    /// dynamic `attrs` (which win over resource/scope attributes on a key
    /// collision in the merged `attrs` column).
    fn record(
        resource: &[(String, AttrValue)],
        attrs: &[(String, AttrValue)],
        ts: i64,
        body: &str,
    ) -> LogRecord {
        LogRecord {
            stream_id: ravel_types::logstream::log_stream_id(resource, "scope", "1.0", &[]),
            stream_attrs: stream_attrs_bytes(resource, "scope", "1.0", &[]),
            ts_ns: ts,
            observed_ts_ns: ts,
            severity_num: 9,
            severity_text: "INFO".into(),
            body: body.into(),
            trace_id: None,
            span_id: None,
            flags: 0,
            attrs: attrs.to_vec(),
        }
    }

    /// Write one RLOG object from `records`, put it at `key`, and return a
    /// matching L0 `SegmentRef` carrying the object's true ts span.
    async fn write_object(store: &MemoryStore, key: &str, records: &[LogRecord]) -> SegmentRef {
        write_object_with(store, key, records, RlogConfig::default(), &[]).await
    }

    /// [`write_object`] with an explicit writer config and POSTINGS indexed
    /// field list (ADR-0049 decision 3: indexing is opt-in per field, so an
    /// object written with an empty list has no POSTINGS section at all and the
    /// prune channel has nothing to probe).
    async fn write_object_with(
        store: &MemoryStore,
        key: &str,
        records: &[LogRecord],
        cfg: RlogConfig,
        indexed: &[&str],
    ) -> SegmentRef {
        let mut w = RlogWriter::new(cfg, identity())
            .with_indexed_fields(indexed.iter().map(|s| s.to_string()).collect());
        for r in records {
            w.push(r.clone()).expect("push");
        }
        let bytes = w.finish().expect("finish");
        let size = bytes.len() as u64;
        store
            .put(key, bytes::Bytes::from(bytes), PutOptions::default())
            .await
            .expect("put object");

        let min = records.iter().map(|r| r.ts_ns).min().expect("nonempty");
        let max = records.iter().map(|r| r.ts_ns).max().expect("nonempty");
        SegmentRef {
            data_object_key: key.to_string(),
            object_size: size,
            min_event_ts_ns: min,
            max_event_ts_ns: max,
            ingest_hour_bucket: 0,
            sample_count: records.len() as u64,
            series_count: 0,
            shard: 0,
            content_hash: [0u8; 32],
            writer_id: Uuid::from_u128(1),
            writer_epoch: 1,
            writer_seq: 1,
            created_unix_ns: 0,
            level: SegmentLevel::L0,
            segment_format_version: u32::from(ravel_logseg::footer::VERSION),
            declared_column_stats: Default::default(),
        }
    }

    /// A `SessionContext` built through the real production path
    /// (`crate::session::build_session`), the same one the SQL endpoint and
    /// Flight SQL use, with `provider` registered as `logs`. This drives the
    /// planner registration this crate adds, not a bespoke test-only session.
    fn logs_session(provider: LogsTableProvider) -> DFResult<datafusion::prelude::SessionContext> {
        let config = SqlConfig::default();
        let tenant = TenantMemoryAccountant::new(1 << 30);
        let (pool, _breach) = config.query_pool(tenant, QueryAccounting::new());
        build_session(
            &config,
            pool,
            SessionTable::Logs(Arc::new(provider)),
            false,
            crate::session::SpillDecision::Disabled,
            &crate::SessionPrincipal::without_capabilities(ravel_types::TenantHash([0u8; 16])),
        )
    }

    /// Every test here selects exactly `SELECT ts, body FROM logs WHERE ...`,
    /// so `ts` and `body` are columns 0 and 1 of the projected result, not
    /// their positions in the full public `logs` schema.
    fn rows(batches: &[RecordBatch]) -> BTreeSet<(i64, String)> {
        let mut out = BTreeSet::new();
        for batch in batches {
            let ts = batch
                .column(0)
                .as_any()
                .downcast_ref::<TimestampNanosecondArray>()
                .expect("ts col");
            let body = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("body col");
            for i in 0..batch.num_rows() {
                out.insert((ts.value(i), body.value(i).to_string()));
            }
        }
        out
    }

    /// The `LogsScanExec` leaf of a physical plan, whose DataFusion metrics
    /// carry the block counters. The plan above it is whatever the optimizer
    /// built (a `FilterExec` for the residual, a `ProjectionExec`, possibly a
    /// repartition), so the leaf is found by walking rather than by shape.
    fn find_logs_scan(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
        if plan.name() == "LogsScanExec" {
            return Some(Arc::clone(plan));
        }
        plan.children().iter().find_map(|c| find_logs_scan(c))
    }

    /// What one executed query read at block granularity.
    #[derive(Debug, PartialEq)]
    struct ScanCounts {
        total: usize,
        scanned: usize,
        pruned_by_postings: usize,
    }

    /// Run `sql` end to end through the session and return both its rows and the
    /// scan's block counters. Asserting on the counters is the point: rows alone
    /// cannot distinguish "the prune worked" from "the residual saved us".
    async fn run_counted(
        ctx: &datafusion::prelude::SessionContext,
        sql: &str,
    ) -> (BTreeSet<(i64, String)>, ScanCounts) {
        let (batches, counts) = run_batches_counted(ctx, sql).await;
        (rows(&batches), counts)
    }

    /// [`run_counted`] for a query whose result is not `(ts, body)` rows.
    async fn run_batches_counted(
        ctx: &datafusion::prelude::SessionContext,
        sql: &str,
    ) -> (Vec<RecordBatch>, ScanCounts) {
        let plan = ctx
            .sql(sql)
            .await
            .expect("plan")
            .create_physical_plan()
            .await
            .expect("physical plan");
        let batches = datafusion::physical_plan::collect(Arc::clone(&plan), ctx.task_ctx())
            .await
            .expect("collect");
        let metrics = find_logs_scan(&plan)
            .expect("a LogsScanExec leaf")
            .metrics()
            .expect("the scan publishes metrics");
        let count = |name: &str| {
            metrics
                .sum_by_name(name)
                .map(|v| v.as_usize())
                .unwrap_or_else(|| panic!("metric {name} missing"))
        };
        (
            batches,
            ScanCounts {
                total: count("blocks_total"),
                scanned: count("blocks_scanned"),
                pruned_by_postings: count("blocks_pruned_by_postings"),
            },
        )
    }

    /// One record per block, so block counts in the tests below are exact and
    /// legible rather than a function of the default 8192-record target.
    fn one_record_per_block() -> RlogConfig {
        RlogConfig {
            block_target_records: 1,
            ..RlogConfig::default()
        }
    }

    /// Twelve records on one stream, ts 1..=12, each carrying a per-record
    /// `request.id = "r<ts>"` and a per-record `other.key = "same"`. Both keys
    /// are per-record only, which is what the prune can actually act on: a key
    /// that also appears at resource level is declined on a version 1 object,
    /// and a resource-only key has no FIELD_DIR column to key a posting by
    ///.
    fn per_record_key_records() -> Vec<LogRecord> {
        let worker = vec![("service.name".to_string(), s("worker"))];
        (1..=12)
            .map(|ts| {
                record(
                    &worker,
                    &[
                        ("request.id".to_string(), s(&format!("r{ts}"))),
                        ("other.key".to_string(), s("same")),
                    ],
                    ts,
                    &format!("body {ts}"),
                )
            })
            .collect()
    }

    /// The acceptance test: the same SQL query, with and without an
    /// extractable prune arm, returns identical rows while reading a different
    /// number of blocks.
    ///
    /// The two queries are `attrs['request.id'] = 'r5'` (extracted into
    /// `LogsPushdown::prune`, so it reaches POSTINGS) and the same equality
    /// OR-ed with an equality on a key no record carries. The second shape is
    /// deliberately unextractable: `extract_logs` recognizes no disjunction, so
    /// its prune channel is empty. Its rows are the same, because
    /// `attrs['absent.key']` is NULL on every row and `FALSE OR NULL` is NULL
    /// (filtered) while `TRUE OR NULL` is TRUE (kept). So the pair differs in
    /// exactly one thing: whether the prune reached the index.
    #[tokio::test]
    async fn attrs_equality_prunes_blocks_on_the_sql_path() {
        let store = MemoryStore::new();
        let records = per_record_key_records();
        let seg = write_object_with(
            &store,
            "logs/postings.rlog",
            &records,
            one_record_per_block(),
            &["request.id"],
        )
        .await;
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(store);
        let fetcher = LogSegmentFetcher::new(store);
        let snapshot = Snapshot {
            segments: vec![seg],
            segments_pruned: 0,
            pending_erasure: Vec::new(),
        };
        let provider = LogsTableProvider::new(
            snapshot,
            TenantHash([7u8; 16]),
            fetcher,
            PhaseAccounting::new(),
        );
        let ctx = logs_session(provider).expect("build session");

        let (pruned_rows, pruned) = run_counted(
            &ctx,
            "SELECT ts, body FROM logs WHERE attrs['request.id'] = 'r5'",
        )
        .await;
        let (plain_rows, plain) = run_counted(
            &ctx,
            "SELECT ts, body FROM logs \
             WHERE attrs['request.id'] = 'r5' OR attrs['absent.key'] = 'zzz'",
        )
        .await;

        // Identical rows. This is the invariant the prune may never touch.
        let expected = BTreeSet::from([(5, "body 5".to_string())]);
        assert_eq!(pruned_rows, expected);
        assert_eq!(plain_rows, expected);
        assert_eq!(pruned_rows, plain_rows, "the prune changed no row");

        // Strictly fewer blocks read, and the difference is POSTINGS' work.
        assert_eq!(
            plain,
            ScanCounts {
                total: 12,
                scanned: 12,
                pruned_by_postings: 0,
            },
            "with no prune arm the scan decodes every block"
        );
        assert_eq!(
            pruned,
            ScanCounts {
                total: 12,
                scanned: 1,
                pruned_by_postings: 11,
            },
            "the prune arm reached POSTINGS and left one block"
        );
        assert!(
            pruned.scanned < plain.scanned,
            "the whole point: {} blocks read instead of {}",
            pruned.scanned,
            plain.scanned
        );
    }

    /// An equality on a per-record key that exists but was never named as an
    /// indexed field prunes nothing, and still returns every matching row. The
    /// probe reports "no information" for a field POSTINGS does not cover, which
    /// is widen-only (ADR-0013): the fetch reads the whole object and the
    /// residual answers, exactly as before this channel existed.
    #[tokio::test]
    async fn prune_arm_on_unindexed_field_prunes_nothing_on_the_sql_path() {
        let store = MemoryStore::new();
        let records = per_record_key_records();
        let seg = write_object_with(
            &store,
            "logs/unindexed.rlog",
            &records,
            one_record_per_block(),
            // `request.id` is indexed; `other.key` deliberately is not.
            &["request.id"],
        )
        .await;
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(store);
        let fetcher = LogSegmentFetcher::new(store);
        let snapshot = Snapshot {
            segments: vec![seg],
            segments_pruned: 0,
            pending_erasure: Vec::new(),
        };
        let provider = LogsTableProvider::new(
            snapshot,
            TenantHash([7u8; 16]),
            fetcher,
            PhaseAccounting::new(),
        );
        let ctx = logs_session(provider).expect("build session");

        let (rows_got, counts) = run_counted(
            &ctx,
            "SELECT ts, body FROM logs WHERE attrs['other.key'] = 'same'",
        )
        .await;

        let expected: BTreeSet<(i64, String)> =
            (1..=12).map(|ts| (ts, format!("body {ts}"))).collect();
        assert_eq!(rows_got, expected, "every matching record is returned");
        assert_eq!(
            counts,
            ScanCounts {
                total: 12,
                scanned: 12,
                pruned_by_postings: 0,
            },
            "an unindexed prune arm prunes nothing"
        );
    }

    /// The soundness canary with the index actually loaded: `service.name` is
    /// indexed here, and one record carries it only as a resource attribute. A
    /// version 2 POSTINGS section indexes the merged view (ADR-0049 amendment),
    /// so the prune both bites (fewer blocks) and keeps that resource-only row.
    /// If the prune ever reached the per-record layer alone, ts=4 would vanish.
    #[tokio::test]
    async fn prune_on_an_indexed_resource_level_key_keeps_the_resource_only_row() {
        let store = MemoryStore::new();
        let worker = vec![("service.name".to_string(), s("worker"))];
        let records = vec![
            // Resource `worker`, overridden per-record to `api`: record wins.
            record(
                &worker,
                &[("service.name".to_string(), s("api"))],
                1,
                "override",
            ),
            record(&worker, &[], 2, "worker only"),
            record(&worker, &[], 3, "worker only again"),
            // `api` as a genuine resource attribute, no per-record attrs at all.
            record(
                &[("service.name".to_string(), s("api"))],
                &[],
                4,
                "resource",
            ),
        ];
        let seg = write_object_with(
            &store,
            "logs/resource-level.rlog",
            &records,
            one_record_per_block(),
            &["service.name"],
        )
        .await;
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(store);
        let fetcher = LogSegmentFetcher::new(store);
        let snapshot = Snapshot {
            segments: vec![seg],
            segments_pruned: 0,
            pending_erasure: Vec::new(),
        };
        let provider = LogsTableProvider::new(
            snapshot,
            TenantHash([7u8; 16]),
            fetcher,
            PhaseAccounting::new(),
        );
        let ctx = logs_session(provider).expect("build session");

        let (rows_got, counts) = run_counted(
            &ctx,
            "SELECT ts, body FROM logs WHERE attrs['service.name'] = 'api'",
        )
        .await;

        assert_eq!(
            rows_got,
            BTreeSet::from([(1, "override".to_string()), (4, "resource".to_string())]),
            "the resource-only match (ts=4) must survive the prune"
        );
        assert_eq!(
            counts,
            ScanCounts {
                total: 4,
                scanned: 2,
                pruned_by_postings: 2,
            },
            "the merged-view index prunes the two worker-only blocks"
        );
    }

    /// The acceptance test: `attrs['k'] = 'v'` must plan (the whole
    /// point of registering `crate::map_field_planner::MapFieldAccessPlanner`)
    /// and, once planned, filter to exactly the matching records over the
    /// merged, record-wins `attrs` column (ADR-0033).
    ///
    /// Four records on one stream:
    /// - ts=1: resource `service.name = "worker"`, overridden by a per-record
    ///   `service.name = "api"` -- the record-wins collision case.
    /// - ts=2: no `service.name` anywhere; a key that exists ONLY in
    ///   per-record attrs (`request.id`).
    /// - ts=3: resource `service.name = "worker"`, no override -- must not
    ///   match `service.name = 'api'`.
    /// - ts=4: resource `service.name = "api"` genuinely (no per-record attrs
    ///   at all) -- the plain top-level case.
    #[tokio::test]
    async fn attrs_subscript_plans_and_filters_correctly() {
        let store = MemoryStore::new();

        let worker = vec![("service.name".to_string(), s("worker"))];
        let records = vec![
            record(
                &worker,
                &[("service.name".to_string(), s("api"))],
                1,
                "hello match world",
            ),
            record(
                &worker,
                &[("request.id".to_string(), s("abc123"))],
                2,
                "record only",
            ),
            record(&worker, &[], 3, "no match here"),
            record(
                &[("service.name".to_string(), s("api"))],
                &[],
                4,
                "another match example",
            ),
        ];
        let seg = write_object(&store, "logs/attrs.rlog", &records).await;
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(store);
        let fetcher = LogSegmentFetcher::new(store);
        let snapshot = Snapshot {
            segments: vec![seg],
            segments_pruned: 0,
            pending_erasure: Vec::new(),
        };
        let provider = LogsTableProvider::new(
            snapshot,
            TenantHash([7u8; 16]),
            fetcher,
            PhaseAccounting::new(),
        );
        let ctx = logs_session(provider).expect("build session");

        // Planning: `attrs['service.name'] = 'api'` must not error with
        // "GetFieldAccess not supported".
        let df = ctx
            .sql("SELECT ts, body FROM logs WHERE attrs['service.name'] = 'api'")
            .await
            .expect("attrs['k'] = 'v' must plan");
        let batches = df.collect().await.expect("collect");
        assert_eq!(
            rows(&batches),
            BTreeSet::from([
                (1, "hello match world".to_string()),
                (4, "another match example".to_string()),
            ]),
            "must keep the record-wins override (ts=1) and the plain top-level \
             match (ts=4), and exclude the non-matching stream (ts=3)"
        );
    }

    /// Predicate shapes that must NOT be extracted into a fetch prune:
    /// an inequality, an `OR` across different
    /// keys, a `NOT`, and a comparison against a non-literal. `extract_logs`
    /// emits nothing for any of them (see
    /// `crate::logs_pushdown::tests::non_extractable_attribute_shapes_contribute_nothing`),
    /// so each must still return correct results purely from DataFusion's
    /// residual over the merged `attrs` column. This is the end-to-end proof
    /// that leaving them to the residual is correct.
    ///
    /// Three records on distinct streams:
    /// - ts=1: resource `service.name=api`, `region=us`.
    /// - ts=2: resource `service.name=worker`, `region=eu`.
    /// - ts=3: resource `service.name=api`, `region=eu`, per-record override
    ///   `service.name=cron` (record wins in the merged map).
    #[tokio::test]
    async fn residual_handles_non_pushed_attribute_shapes() {
        let store = MemoryStore::new();
        let records = vec![
            record(
                &[
                    ("service.name".to_string(), s("api")),
                    ("region".to_string(), s("us")),
                ],
                &[],
                1,
                "one",
            ),
            record(
                &[
                    ("service.name".to_string(), s("worker")),
                    ("region".to_string(), s("eu")),
                ],
                &[],
                2,
                "two",
            ),
            record(
                &[
                    ("service.name".to_string(), s("api")),
                    ("region".to_string(), s("eu")),
                ],
                &[("service.name".to_string(), s("cron"))],
                3,
                "three",
            ),
        ];
        let seg = write_object(&store, "logs/shapes.rlog", &records).await;
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(store);
        let fetcher = LogSegmentFetcher::new(store);
        let snapshot = Snapshot {
            segments: vec![seg],
            segments_pruned: 0,
            pending_erasure: Vec::new(),
        };
        let provider = LogsTableProvider::new(
            snapshot,
            TenantHash([7u8; 16]),
            fetcher,
            PhaseAccounting::new(),
        );
        let ctx = logs_session(provider).expect("build session");

        async fn bodies(ctx: &datafusion::prelude::SessionContext, sql: &str) -> BTreeSet<String> {
            let df = ctx.sql(sql).await.expect("plan");
            let batches = df.collect().await.expect("collect");
            rows(&batches).into_iter().map(|(_, b)| b).collect()
        }

        // Inequality: merged service.name is api / worker / cron; != 'api'
        // keeps worker (ts=2) and the record-wins cron (ts=3).
        assert_eq!(
            bodies(
                &ctx,
                "SELECT ts, body FROM logs WHERE attrs['service.name'] != 'api'"
            )
            .await,
            BTreeSet::from(["two".to_string(), "three".to_string()]),
        );

        // OR across different keys: service.name='api' (ts=1) OR region='eu'
        // (ts=2, ts=3) covers all three.
        assert_eq!(
            bodies(
                &ctx,
                "SELECT ts, body FROM logs \
                 WHERE attrs['service.name'] = 'api' OR attrs['region'] = 'eu'",
            )
            .await,
            BTreeSet::from(["one".to_string(), "two".to_string(), "three".to_string()]),
        );

        // NOT an equality: everything whose merged service.name is not worker.
        assert_eq!(
            bodies(
                &ctx,
                "SELECT ts, body FROM logs WHERE NOT attrs['service.name'] = 'worker'",
            )
            .await,
            BTreeSet::from(["one".to_string(), "three".to_string()]),
        );

        // Comparison against a non-literal (attr vs attr): no record has
        // service.name equal to its region.
        assert!(
            bodies(
                &ctx,
                "SELECT ts, body FROM logs WHERE attrs['service.name'] = attrs['region']",
            )
            .await
            .is_empty(),
        );
    }

    /// A subscript on a key that exists nowhere in the merged map returns no
    /// rows, not a planning or execution error.
    #[tokio::test]
    async fn attrs_subscript_on_missing_key_returns_no_rows() {
        let store = MemoryStore::new();
        let worker = vec![("service.name".to_string(), s("worker"))];
        let records = vec![record(&worker, &[], 1, "irrelevant")];
        let seg = write_object(&store, "logs/missing.rlog", &records).await;
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(store);
        let fetcher = LogSegmentFetcher::new(store);
        let snapshot = Snapshot {
            segments: vec![seg],
            segments_pruned: 0,
            pending_erasure: Vec::new(),
        };
        let provider = LogsTableProvider::new(
            snapshot,
            TenantHash([7u8; 16]),
            fetcher,
            PhaseAccounting::new(),
        );
        let ctx = logs_session(provider).expect("build session");

        let df = ctx
            .sql("SELECT ts, body FROM logs WHERE attrs['does.not.exist'] = 'v'")
            .await
            .expect("must still plan");
        let batches = df.collect().await.expect("collect");
        assert!(
            rows(&batches).is_empty(),
            "a missing key must filter out every row, not error"
        );
    }

    /// A key present only in per-record attributes (never in the resource
    /// stream attrs) is still reachable through the subscript.
    #[tokio::test]
    async fn attrs_subscript_matches_record_only_key() {
        let store = MemoryStore::new();
        let worker = vec![("service.name".to_string(), s("worker"))];
        let records = vec![
            record(
                &worker,
                &[("request.id".to_string(), s("abc123"))],
                2,
                "record only",
            ),
            record(&worker, &[], 3, "no request id"),
        ];
        let seg = write_object(&store, "logs/record-only.rlog", &records).await;
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(store);
        let fetcher = LogSegmentFetcher::new(store);
        let snapshot = Snapshot {
            segments: vec![seg],
            segments_pruned: 0,
            pending_erasure: Vec::new(),
        };
        let provider = LogsTableProvider::new(
            snapshot,
            TenantHash([7u8; 16]),
            fetcher,
            PhaseAccounting::new(),
        );
        let ctx = logs_session(provider).expect("build session");

        let df = ctx
            .sql("SELECT ts, body FROM logs WHERE attrs['request.id'] = 'abc123'")
            .await
            .expect("must plan");
        let batches = df.collect().await.expect("collect");
        assert_eq!(
            rows(&batches),
            BTreeSet::from([(2, "record only".to_string())])
        );
    }

    /// `attrs['k'] = 'v'` combined with a `ts` range and `has_word` still
    /// plans and returns correct results: the new planner must not disturb
    /// the existing ts/content pushdown paths.
    #[tokio::test]
    async fn attrs_subscript_combines_with_ts_range_and_has_word() {
        let store = MemoryStore::new();
        let worker = vec![("service.name".to_string(), s("worker"))];
        let records = vec![
            record(
                &worker,
                &[("service.name".to_string(), s("api"))],
                1,
                "hello match world",
            ),
            record(&worker, &[], 3, "no match here"),
            record(
                &[("service.name".to_string(), s("api"))],
                &[],
                4,
                "another match example",
            ),
            // Outside the ts range below even though it would otherwise match.
            record(
                &[("service.name".to_string(), s("api"))],
                &[],
                100,
                "far away match",
            ),
        ];
        let seg = write_object(&store, "logs/combined.rlog", &records).await;
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(store);
        let fetcher = LogSegmentFetcher::new(store);
        let snapshot = Snapshot {
            segments: vec![seg],
            segments_pruned: 0,
            pending_erasure: Vec::new(),
        };
        let provider = LogsTableProvider::new(
            snapshot,
            TenantHash([7u8; 16]),
            fetcher,
            PhaseAccounting::new(),
        );
        let ctx = logs_session(provider).expect("build session");

        let df = ctx
            .sql(
                "SELECT ts, body FROM logs \
                 WHERE ts >= TIMESTAMP '1970-01-01 00:00:00.000000001' \
                 AND ts <= TIMESTAMP '1970-01-01 00:00:00.000000004' \
                 AND attrs['service.name'] = 'api' \
                 AND has_word(body, 'match')",
            )
            .await
            .expect("must plan with ts range and has_word together");
        let batches = df.collect().await.expect("collect");
        assert_eq!(
            rows(&batches),
            BTreeSet::from([
                (1, "hello match world".to_string()),
                (4, "another match example".to_string()),
            ]),
            "ts=3 fails the attrs filter, ts=100 fails the ts range"
        );
    }

    /// (ADR-0064 decision 3): a pending selective-erasure
    /// request on the resolved snapshot excludes matching rows through the real
    /// `LogsTableProvider` scan path, the one the SQL `logs` table uses in
    /// production. This covers `LogsTableProvider::build_scan` passing the
    /// snapshot-derived predicates into `LogsScanExec` (logs_provider.rs) and
    /// `LogsScanExec` calling `LogQuery::with_erasure` before fetch
    /// (logs_scan.rs); reverting `.with_erasure((*erasure).clone())` back to a
    /// bare `LogQuery::new(ts_min, ts_max)` in logs_scan.rs makes the erased row
    /// reappear.
    #[tokio::test]
    async fn pending_erasure_excludes_matching_rows_on_the_sql_path() {
        let store = MemoryStore::new();
        let worker = vec![("service.name".to_string(), s("worker"))];
        let records = vec![
            record(&worker, &[("user_id".to_string(), s("u1"))], 1, "erase me"),
            record(&worker, &[("user_id".to_string(), s("u2"))], 2, "keep me"),
        ];
        let seg = write_object(&store, "logs/erasure.rlog", &records).await;
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(store);
        let fetcher = LogSegmentFetcher::new(store);

        let request = ravel_proto::commit::v1::ErasureRequest {
            predicate: vec![ravel_proto::commit::v1::ErasurePredicateMatcher {
                key: "user_id".to_string(),
                value: "u1".to_string(),
            }],
            ..Default::default()
        };
        let snapshot = Snapshot {
            segments: vec![seg],
            segments_pruned: 0,
            pending_erasure: vec![request],
        };
        let provider = LogsTableProvider::new(
            snapshot,
            TenantHash([7u8; 16]),
            fetcher,
            PhaseAccounting::new(),
        );
        let ctx = logs_session(provider).expect("build session");
        let df = ctx.sql("SELECT ts, body FROM logs").await.expect("plan");
        let batches = df.collect().await.expect("collect");
        assert_eq!(
            rows(&batches),
            BTreeSet::from([(2, "keep me".to_string())]),
            "u1's row is erased; u2's row survives"
        );
    }

    /// (ADR-0064): a subject named ONLY in a RESOURCE/scope
    /// (`stream_attrs`) attribute must also be excluded. The `attrs` column
    /// materializes the merged resource + scope + record view, so `user_id` is
    /// queryable, yet the fetcher-level filter (`retain_log_records`) matches
    /// per-record attributes alone and never sees it. Without the scan-layer
    /// merged-view match (`build_row_batch` in `logs_scan/batch.rs`), the
    /// erased row leaks through this `SELECT`.
    #[tokio::test]
    async fn pending_erasure_excludes_resource_attribute_rows_on_the_sql_path() {
        let store = MemoryStore::new();
        // `user_id` lives in the RESOURCE position (stream_attrs), not the
        // per-record `attrs`, on two distinct streams.
        let erased_resource = vec![
            ("service.name".to_string(), s("worker")),
            ("user_id".to_string(), s("u1")),
        ];
        let kept_resource = vec![
            ("service.name".to_string(), s("worker")),
            ("user_id".to_string(), s("u2")),
        ];
        let records = vec![
            record(&erased_resource, &[], 1, "erase me"),
            record(&kept_resource, &[], 2, "keep me"),
        ];
        let seg = write_object(&store, "logs/erasure-resource.rlog", &records).await;
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(store);
        let fetcher = LogSegmentFetcher::new(store);

        let request = ravel_proto::commit::v1::ErasureRequest {
            predicate: vec![ravel_proto::commit::v1::ErasurePredicateMatcher {
                key: "user_id".to_string(),
                value: "u1".to_string(),
            }],
            ..Default::default()
        };
        let snapshot = Snapshot {
            segments: vec![seg],
            segments_pruned: 0,
            pending_erasure: vec![request],
        };
        let provider = LogsTableProvider::new(
            snapshot,
            TenantHash([7u8; 16]),
            fetcher,
            PhaseAccounting::new(),
        );
        let ctx = logs_session(provider).expect("build session");
        let df = ctx.sql("SELECT ts, body FROM logs").await.expect("plan");
        let batches = df.collect().await.expect("collect");
        assert_eq!(
            rows(&batches),
            BTreeSet::from([(2, "keep me".to_string())]),
            "the resource-only subject u1 is erased; u2's row survives"
        );
    }

    /// A window-scoped resource-attribute erasure: the predicate carries a
    /// half-open `[start, end)` event-time window, so only the in-window record
    /// of the matching stream is excluded and the out-of-window record on the
    /// same stream survives. Exercises the `p.ts_in_window(r.ts_ns)` arm of the
    /// scan-layer filter against the merged (resource) attribute view.
    #[tokio::test]
    async fn windowed_erasure_on_resource_attribute_excludes_only_in_window_rows() {
        let store = MemoryStore::new();
        let resource = vec![
            ("service.name".to_string(), s("worker")),
            ("user_id".to_string(), s("u1")),
        ];
        // ts=5 falls inside [2, 8); ts=10 falls outside it. Both carry the same
        // resource-level user_id=u1.
        let records = vec![
            record(&resource, &[], 5, "in window"),
            record(&resource, &[], 10, "out of window"),
        ];
        let seg = write_object(&store, "logs/erasure-window.rlog", &records).await;
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(store);
        let fetcher = LogSegmentFetcher::new(store);

        let request = ravel_proto::commit::v1::ErasureRequest {
            predicate: vec![ravel_proto::commit::v1::ErasurePredicateMatcher {
                key: "user_id".to_string(),
                value: "u1".to_string(),
            }],
            window_start_ns: 2,
            window_end_ns: 8,
            ..Default::default()
        };
        let snapshot = Snapshot {
            segments: vec![seg],
            segments_pruned: 0,
            pending_erasure: vec![request],
        };
        let provider = LogsTableProvider::new(
            snapshot,
            TenantHash([7u8; 16]),
            fetcher,
            PhaseAccounting::new(),
        );
        let ctx = logs_session(provider).expect("build session");
        let df = ctx.sql("SELECT ts, body FROM logs").await.expect("plan");
        let batches = df.collect().await.expect("collect");
        assert_eq!(
            rows(&batches),
            BTreeSet::from([(10, "out of window".to_string())]),
            "only the in-window (ts=5) row is erased; ts=10 survives"
        );
    }

    // --- declared typed column pushdown (ADR-0093) ---------------------------

    use crate::declared::{DeclaredColumn, DeclaredType};
    use crate::logs_pushdown::extract_logs;

    /// Twelve one-record blocks on one stream, ts 1..=12, each carrying a
    /// per-record I64 `status_code = ts * 100`. The skip index folds a `NumStat`
    /// for the (status_code, I64) column with no POSTINGS indexing needed.
    fn i64_code_records() -> Vec<LogRecord> {
        let worker = vec![("service.name".to_string(), s("worker"))];
        (1..=12)
            .map(|ts| {
                record(
                    &worker,
                    &[("status_code".to_string(), AttrValue::I64(ts * 100))],
                    ts,
                    &format!("body {ts}"),
                )
            })
            .collect()
    }

    fn i64_status_code() -> Vec<DeclaredColumn> {
        vec![DeclaredColumn::new("status_code", DeclaredType::I64)]
    }

    /// TEST 1: a selective I64 comparison on a declared column reduces
    /// `blocks_scanned` through the skip index (#331), following #331's own
    /// counter-assertion pattern. `status_code >= 1100` keeps only the two
    /// blocks whose code is 1100/1200; the other ten never decode.
    #[tokio::test]
    async fn declared_i64_comparison_reduces_blocks_scanned() {
        let store = MemoryStore::new();
        let seg = write_object_with(
            &store,
            "logs/decl-i64.rlog",
            &i64_code_records(),
            one_record_per_block(),
            &[],
        )
        .await;
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(store);
        let fetcher = LogSegmentFetcher::new(store);
        let snapshot = Snapshot {
            segments: vec![seg],
            segments_pruned: 0,
            pending_erasure: Vec::new(),
        };
        let provider = LogsTableProvider::new(
            snapshot,
            TenantHash([7u8; 16]),
            fetcher,
            PhaseAccounting::new(),
        )
        .with_declared_columns(i64_status_code());
        let ctx = logs_session(provider).expect("build session");

        let (rows_got, counts) =
            run_counted(&ctx, "SELECT ts, body FROM logs WHERE status_code >= 1100").await;
        assert_eq!(
            rows_got,
            BTreeSet::from([(11, "body 11".to_string()), (12, "body 12".to_string())]),
        );
        assert_eq!(
            counts,
            ScanCounts {
                total: 12,
                scanned: 2,
                pruned_by_postings: 0,
            },
            "the skip index leaves only the two in-range blocks"
        );
        assert!(
            counts.scanned < counts.total,
            "the numeric prune reduced blocks_scanned"
        );
    }

    /// TEST 2: a selective declared-Str equality reduces `blocks_pruned_by_postings`
    /// via POSTINGS, matching the existing `attrs['k']='v'` test's assertion shape.
    /// `region` is indexed and only ts=5 carries `region = 'eu'`.
    #[tokio::test]
    async fn declared_str_equality_prunes_via_postings() {
        let store = MemoryStore::new();
        let worker = vec![("service.name".to_string(), s("worker"))];
        let records: Vec<LogRecord> = (1..=12)
            .map(|ts| {
                let region = if ts == 5 { "eu" } else { "us" };
                record(
                    &worker,
                    &[("region".to_string(), s(region))],
                    ts,
                    &format!("body {ts}"),
                )
            })
            .collect();
        let seg = write_object_with(
            &store,
            "logs/decl-str.rlog",
            &records,
            one_record_per_block(),
            &["region"],
        )
        .await;
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(store);
        let fetcher = LogSegmentFetcher::new(store);
        let snapshot = Snapshot {
            segments: vec![seg],
            segments_pruned: 0,
            pending_erasure: Vec::new(),
        };
        let provider = LogsTableProvider::new(
            snapshot,
            TenantHash([7u8; 16]),
            fetcher,
            PhaseAccounting::new(),
        )
        .with_declared_columns(vec![DeclaredColumn::new("region", DeclaredType::Str)]);
        let ctx = logs_session(provider).expect("build session");

        let (rows_got, counts) =
            run_counted(&ctx, "SELECT ts, body FROM logs WHERE region = 'eu'").await;
        assert_eq!(rows_got, BTreeSet::from([(5, "body 5".to_string())]));
        assert_eq!(
            counts,
            ScanCounts {
                total: 12,
                scanned: 1,
                pruned_by_postings: 11,
            },
            "the declared-Str equality reached POSTINGS and left one block"
        );
    }

    /// TEST 3: the same query with an extractable prune arm and without one
    /// returns identical rows while reading a different number of blocks. The
    /// pruned query is `status_code = 500`; the plain query OR-s it with a
    /// body equality no record satisfies, an unextractable disjunction across
    /// two columns, so `extract_logs` yields no prune arm and the scan decodes
    /// every block. `FALSE OR FALSE` filters those rows in the residual, so the
    /// rows are identical: the pair differs only in whether the prune bit.
    #[tokio::test]
    async fn declared_i64_prune_changes_no_row() {
        let store = MemoryStore::new();
        let seg = write_object_with(
            &store,
            "logs/decl-diff.rlog",
            &i64_code_records(),
            one_record_per_block(),
            &[],
        )
        .await;
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(store);
        let fetcher = LogSegmentFetcher::new(store);
        let snapshot = Snapshot {
            segments: vec![seg],
            segments_pruned: 0,
            pending_erasure: Vec::new(),
        };
        let provider = LogsTableProvider::new(
            snapshot,
            TenantHash([7u8; 16]),
            fetcher,
            PhaseAccounting::new(),
        )
        .with_declared_columns(i64_status_code());
        let ctx = logs_session(provider).expect("build session");

        let (pruned_rows, pruned) =
            run_counted(&ctx, "SELECT ts, body FROM logs WHERE status_code = 500").await;
        let (plain_rows, plain) = run_counted(
            &ctx,
            "SELECT ts, body FROM logs WHERE status_code = 500 OR body = 'zzz'",
        )
        .await;

        let expected = BTreeSet::from([(5, "body 5".to_string())]);
        assert_eq!(pruned_rows, expected);
        assert_eq!(plain_rows, expected);
        assert_eq!(pruned_rows, plain_rows, "the prune changed no row");
        assert_eq!(plain.scanned, 12, "the OR shape decodes every block");
        assert_eq!(pruned.scanned, 1, "the equality prune leaves one block");
        assert!(pruned.scanned < plain.scanned);
    }

    /// `status_code <> 0` through SQL: twelve one-record blocks, seven with
    /// `status_code = 0`, four nonzero and one with no `status_code`. The
    /// `NumNotEq` prune arm drops the seven all-zero blocks before decode and
    /// keeps the no-stat block; the plain query, OR-ed with a body equality no
    /// record satisfies so it yields no prune arm, decodes all twelve. Both
    /// count the same four rows.
    #[tokio::test]
    async fn declared_i64_not_equal_prunes_all_equal_blocks() {
        let store = MemoryStore::new();
        let worker = vec![("service.name".to_string(), s("worker"))];
        let records: Vec<LogRecord> = (1..=12)
            .map(|ts| {
                let attrs = match ts {
                    4 | 6 | 7 | 11 => vec![("status_code".to_string(), AttrValue::I64(ts * 100))],
                    12 => Vec::new(),
                    _ => vec![("status_code".to_string(), AttrValue::I64(0))],
                };
                record(&worker, &attrs, ts, &format!("body {ts}"))
            })
            .collect();
        let seg = write_object_with(
            &store,
            "logs/decl-ne.rlog",
            &records,
            one_record_per_block(),
            &[],
        )
        .await;
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(store);
        let fetcher = LogSegmentFetcher::new(store);
        let snapshot = Snapshot {
            segments: vec![seg],
            segments_pruned: 0,
            pending_erasure: Vec::new(),
        };
        let provider = LogsTableProvider::new(
            snapshot,
            TenantHash([7u8; 16]),
            fetcher,
            PhaseAccounting::new(),
        )
        .with_declared_columns(i64_status_code());
        let ctx = logs_session(provider).expect("build session");

        let count_of = |batches: &[RecordBatch]| -> i64 {
            assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
            let b = batches.iter().find(|b| b.num_rows() == 1).expect("one row");
            b.column(0)
                .as_any()
                .downcast_ref::<datafusion::arrow::array::Int64Array>()
                .expect("COUNT(*) is Int64")
                .value(0)
        };
        let (pruned_batches, pruned) =
            run_batches_counted(&ctx, "SELECT COUNT(*) FROM logs WHERE status_code <> 0").await;
        let (plain_batches, plain) = run_batches_counted(
            &ctx,
            "SELECT COUNT(*) FROM logs WHERE status_code <> 0 OR body = 'zzz'",
        )
        .await;

        assert_eq!(count_of(&pruned_batches), 4);
        assert_eq!(count_of(&plain_batches), 4);
        assert_eq!(
            pruned,
            ScanCounts {
                total: 12,
                scanned: 5,
                pruned_by_postings: 0,
            },
            "the seven all-zero blocks are pruned before decode"
        );
        assert_eq!(plain.scanned, 12, "the OR shape decodes every block");
    }

    /// TEST 4: a predicate on a declared column absent from some objects (a
    /// tenant that added the column later) still returns correct results. Object
    /// A carries `status_code`; object B does not. The absence rule (a block with
    /// no stat is never pruned, ADR-0013) is already proven at the reader; this
    /// exercises it through this ADR's NEW extraction call site. Object B's two
    /// blocks must all be SCANNED (not pruned by a stat they lack), which the
    /// counter proves: a bug pruning no-stat objects would drop `scanned` to 2.
    #[tokio::test]
    async fn declared_column_absent_from_some_objects_returns_correct_results() {
        let store = MemoryStore::new();
        let worker = vec![("service.name".to_string(), s("worker"))];
        let seg_a = write_object_with(
            &store,
            "logs/decl-a.rlog",
            &i64_code_records(),
            one_record_per_block(),
            &[],
        )
        .await;
        // Object B predates the column: ts 13/14, no `status_code` anywhere.
        let b_records = vec![
            record(&worker, &[], 13, "body 13"),
            record(&worker, &[], 14, "body 14"),
        ];
        let seg_b = write_object_with(
            &store,
            "logs/decl-b.rlog",
            &b_records,
            one_record_per_block(),
            &[],
        )
        .await;
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(store);
        let fetcher = LogSegmentFetcher::new(store);
        let snapshot = Snapshot {
            segments: vec![seg_a, seg_b],
            segments_pruned: 0,
            pending_erasure: Vec::new(),
        };
        let provider = LogsTableProvider::new(
            snapshot,
            TenantHash([7u8; 16]),
            fetcher,
            PhaseAccounting::new(),
        )
        .with_declared_columns(i64_status_code());
        let ctx = logs_session(provider).expect("build session");

        let (rows_got, counts) =
            run_counted(&ctx, "SELECT ts, body FROM logs WHERE status_code >= 1100").await;
        // B's rows have a NULL status_code, so the residual `>= 1100` drops them.
        assert_eq!(
            rows_got,
            BTreeSet::from([(11, "body 11".to_string()), (12, "body 12".to_string())]),
        );
        assert_eq!(
            counts,
            ScanCounts {
                total: 14,
                scanned: 4,
                pruned_by_postings: 0,
            },
            "A's ten out-of-range blocks prune; B's two no-stat blocks must NOT"
        );
    }

    /// TEST 5: an `IN (v1, v2, v3)` over a declared I64 column returns correct
    /// results even though the envelope range is coarser than the exact set. A
    /// value strictly between the IN set's min and max but not a member exists
    /// in the data. The envelope range keeps its block (the prune alone cannot
    /// exclude it), so correctness rests on the Inexact residual excluding it.
    /// Proven by the final row set.
    ///
    /// Checkpoint review found the original two-value form of this test
    /// (`IN (200, 800)`) does not exercise `declared_in_list_predicate`
    /// (`logs_pushdown.rs`) at all: DataFusion's own simplifier rewrites a
    /// two-element `IN` into `col = a OR col = b` before the scan sees it, so
    /// the test was actually driving `declared_i64_or_envelope`'s OR handling,
    /// not the `Expr::InList` arm its own doc names. A five-element `IN`
    /// survives as a real `InList` through the optimizer (confirmed by
    /// inspecting the optimized `TableScan.filters`), so this uses five
    /// values to close that gap. Mutating the InList envelope down to a
    /// single point reddens this test (5 of 6 matching rows silently
    /// dropped); the two-value form stayed green under that same mutation.
    #[tokio::test]
    async fn declared_i64_in_list_envelope_is_corrected_by_residual() {
        let store = MemoryStore::new();
        let worker = vec![("service.name".to_string(), s("worker"))];
        let codes = [100i64, 200, 300, 500, 700, 800, 900];
        let records: Vec<LogRecord> = codes
            .iter()
            .enumerate()
            .map(|(i, &code)| {
                let ts = i as i64 + 1;
                record(
                    &worker,
                    &[("status_code".to_string(), AttrValue::I64(code))],
                    ts,
                    &format!("body {ts}"),
                )
            })
            .collect();
        let seg = write_object_with(
            &store,
            "logs/decl-in.rlog",
            &records,
            one_record_per_block(),
            &[],
        )
        .await;
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(store);
        let fetcher = LogSegmentFetcher::new(store);
        let snapshot = Snapshot {
            segments: vec![seg],
            segments_pruned: 0,
            pending_erasure: Vec::new(),
        };
        let provider = LogsTableProvider::new(
            snapshot,
            TenantHash([7u8; 16]),
            fetcher,
            PhaseAccounting::new(),
        )
        .with_declared_columns(i64_status_code());
        let ctx = logs_session(provider).expect("build session");

        let (rows_got, counts) = run_counted(
            &ctx,
            "SELECT ts, body FROM logs WHERE status_code IN (200, 300, 700, 800)",
        )
        .await;
        // ts=4 (code 500) is inside the envelope [200, 800] but not in the set:
        // the residual must exclude it, never the prune.
        assert_eq!(
            rows_got,
            BTreeSet::from([
                (2, "body 2".to_string()),
                (3, "body 3".to_string()),
                (5, "body 5".to_string()),
                (6, "body 6".to_string()),
            ]),
            "the in-envelope non-member (code 500) is excluded by the residual"
        );
        assert_eq!(
            counts,
            ScanCounts {
                total: 7,
                scanned: 5,
                pruned_by_postings: 0,
            },
            "codes 100 and 900 prune; the envelope keeps 200/300/500/700/800's blocks"
        );
    }

    /// TEST 8 (CRITICAL): the `NumNotEq` arm for `!=` and the decline of a
    /// type-mismatched literal must hold against the filters DataFusion's optimizer actually hands to
    /// `TableProvider::scan`, not a hand-built `Expr`. A type-coercion pass can
    /// rewrite `status_code > 2.5` into a `Cast`-wrapped comparison before the
    /// extractor sees it; the extractor must still decline (a `Cast` is not a bare
    /// `Expr::Column`, so resolution fails). Built over a real
    /// `LogsTableProvider`/session and read off the optimized `LogicalPlan`.
    #[tokio::test]
    async fn declined_shapes_decline_on_real_optimized_filters() {
        use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
        use datafusion::logical_expr::LogicalPlan;

        fn table_scan_filters(plan: &LogicalPlan) -> Vec<Expr> {
            if let LogicalPlan::TableScan(ts) = plan {
                return ts.filters.clone();
            }
            for input in plan.inputs() {
                let f = table_scan_filters(input);
                if !f.is_empty() {
                    return f;
                }
            }
            Vec::new()
        }

        fn contains_cast(e: &Expr) -> bool {
            let mut found = false;
            e.apply(|node| {
                if matches!(node, Expr::Cast(_) | Expr::TryCast(_)) {
                    found = true;
                    Ok(TreeNodeRecursion::Stop)
                } else {
                    Ok(TreeNodeRecursion::Continue)
                }
            })
            .expect("walk");
            found
        }

        let store = MemoryStore::new();
        let seg = write_object_with(
            &store,
            "logs/decl-real.rlog",
            &i64_code_records(),
            one_record_per_block(),
            &[],
        )
        .await;
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(store);
        let fetcher = LogSegmentFetcher::new(store);
        let snapshot = Snapshot {
            segments: vec![seg],
            segments_pruned: 0,
            pending_erasure: Vec::new(),
        };
        let provider = LogsTableProvider::new(
            snapshot,
            TenantHash([7u8; 16]),
            fetcher,
            PhaseAccounting::new(),
        )
        .with_declared_columns(i64_status_code());
        let ctx = logs_session(provider).expect("build session");
        let declared = i64_status_code();

        // `!=` on a declared I64 column: the optimizer keeps it a bare `NotEq`
        // against an Int64 literal, so it yields exactly the prune-only
        // `NumNotEq` arm (ADR-0095, prune-only not-equal amendment).
        let plan = ctx
            .sql("SELECT ts, body FROM logs WHERE status_code != 500")
            .await
            .expect("plan")
            .into_optimized_plan()
            .expect("optimize");
        let ne_filters = table_scan_filters(&plan);
        assert!(
            !ne_filters.is_empty(),
            "the != predicate must reach the scan"
        );
        assert_eq!(
            extract_logs(&ne_filters, &declared).prune,
            vec![ravel_logseg::Predicate::NumNotEq {
                field: ravel_logseg::FieldSel::Attr("status_code".into()),
                value: 500,
            }],
            "!= yields the NumNotEq arm on the real optimized filter"
        );

        // Type-mismatched literal: the optimizer coerces `status_code > 2.5` by
        // casting the Int64 column to Float64. The extractor must decline on the
        // Cast-wrapped operand it actually receives.
        let plan = ctx
            .sql("SELECT ts, body FROM logs WHERE status_code > 2.5")
            .await
            .expect("plan")
            .into_optimized_plan()
            .expect("optimize");
        let cast_filters = table_scan_filters(&plan);
        assert!(
            !cast_filters.is_empty(),
            "the mismatched comparison must reach the scan"
        );
        assert!(
            cast_filters.iter().any(contains_cast),
            "DataFusion is expected to insert a Cast for the Int64-vs-Float64 comparison"
        );
        assert!(
            extract_logs(&cast_filters, &declared).prune.is_empty(),
            "a Cast-wrapped comparison must produce no prune arm"
        );
    }

    /// What one `LIKE` query over a [`ContainsFixture`] returned and counted.
    #[derive(Debug, PartialEq)]
    struct ContainsRun {
        /// `(ts, body)` rows, sorted, duplicates kept.
        rows: Vec<(i64, String)>,
        contains_cells_tested: usize,
        str_cells_validated: usize,
        /// Whether the scan recorded `fast_path_rejected_block_predicate`.
        block_predicate_rejected: bool,
    }

    /// Two one-record-per-block objects with `svc` declared `Str`. Object A:
    /// ts 1 `svc = "alice-checkout-1"`, ts 2 `svc = "bob"`, ts 3 no `svc`
    /// anywhere, ts 4 `svc = 7` (an `I64` winner). Object B, whose resource
    /// sets `svc = "checkout-svc"`: ts 5 with no record `svc` (read through
    /// the stream fallback), ts 6 `svc = "xcheckoutx"`.
    async fn contains_segments(store: &MemoryStore) -> Vec<SegmentRef> {
        let plain = vec![("service.name".to_string(), s("a"))];
        let with_svc = vec![
            ("service.name".to_string(), s("b")),
            ("svc".to_string(), s("checkout-svc")),
        ];
        let svc = |v: AttrValue| vec![("svc".to_string(), v)];
        let a = [
            record(&plain, &svc(s("alice-checkout-1")), 1, "a1"),
            record(&plain, &svc(s("bob")), 2, "a2"),
            record(&plain, &[], 3, "a3"),
            record(&plain, &svc(AttrValue::I64(7)), 4, "a4"),
        ];
        let b = [
            record(&with_svc, &[], 5, "b5"),
            record(&with_svc, &svc(s("xcheckoutx")), 6, "b6"),
        ];
        vec![
            write_object_with(
                store,
                "logs/contains-a.rlog",
                &a,
                one_record_per_block(),
                &[],
            )
            .await,
            write_object_with(
                store,
                "logs/contains-b.rlog",
                &b,
                one_record_per_block(),
                &[],
            )
            .await,
        ]
    }

    /// The four `svc` values of [`dict_records`]; the first and last contain
    /// `checkout`.
    const DICT_SVC: [&str; 4] = [
        "alpha-checkout-1",
        "beta-cart",
        "delta-search",
        "gamma-checkout-2",
    ];

    /// Four records per block, so [`dict_records`] is one row group of three
    /// blocks.
    fn four_records_per_block() -> RlogConfig {
        RlogConfig {
            block_target_records: 4,
            ..RlogConfig::default()
        }
    }

    /// Twelve records, ts 1..=12, bodies `d<ts>`, on one stream with no `svc`
    /// of its own, each `svc` drawn from [`DICT_SVC`] so the declared `Str`
    /// column repeats (4 distinct over 11 present cells). By block: alpha,
    /// beta, beta, delta | beta, delta, beta, delta | gamma, beta, absent,
    /// alpha. Block 2 has no `checkout` value.
    fn dict_records() -> Vec<LogRecord> {
        let resource = vec![("service.name".to_string(), s("d"))];
        let [alpha, beta, delta, gamma] = DICT_SVC.map(Some);
        let layout = [
            alpha, beta, beta, delta, beta, delta, beta, delta, gamma, beta, None, alpha,
        ];
        layout
            .iter()
            .zip(1i64..)
            .map(|(v, ts)| {
                let attrs: Vec<(String, AttrValue)> =
                    v.iter().map(|v| ("svc".to_string(), s(v))).collect();
                record(&resource, &attrs, ts, &format!("d{ts}"))
            })
            .collect()
    }

    /// The encodings PAGE_DIR records for the `svc` `Str` column's pages of
    /// the object [`dict_records`] encodes to, in order.
    fn dict_svc_page_encs() -> Vec<ravel_logseg::encoding::Enc> {
        use ravel_logseg::field_dir::FieldDir;
        use ravel_logseg::footer::{kind, open as open_footer};
        use ravel_logseg::page_dir::PageDir;
        use ravel_logseg::reader::read_section;

        let cfg = four_records_per_block();
        let mut w = RlogWriter::new(cfg, identity());
        for r in dict_records() {
            w.push(r).expect("push");
        }
        let obj = w.finish().expect("finish");
        let footer = open_footer(&obj).expect("open footer");
        let section = |k| {
            let desc = *footer.section(k).expect("section");
            read_section(&obj, &desc, &cfg).expect("read section")
        };
        let column_id = FieldDir::decode(&section(kind::FIELD_DIR), u64::MAX, footer.version)
            .expect("decode FIELD_DIR")
            .column("svc", ravel_logseg::FieldType::Str)
            .expect("a Str svc column")
            .column_id;
        PageDir::decode(&section(kind::PAGE_DIR))
            .expect("decode PAGE_DIR")
            .groups
            .iter()
            .flat_map(|g| &g.chunks)
            .filter(|c| c.column_id == column_id)
            .flat_map(|c| c.pages.iter().map(|p| p.enc))
            .collect()
    }

    /// Which object set a contains run reads.
    #[derive(Clone, Copy)]
    enum ContainsFixture {
        /// [`contains_segments`]: one plain-page cell per block.
        Plain,
        /// [`dict_records`]: a repeating `svc` the writer dictionary-encodes.
        Dict,
    }

    /// The batches and `LogsScanExec` metrics of one executed query.
    struct ScanRun {
        batches: Vec<RecordBatch>,
        metrics: datafusion::physical_plan::metrics::MetricsSet,
    }

    impl ScanRun {
        fn count(&self, name: &str) -> usize {
            self.metrics
                .sum_by_name(name)
                .map(|v| v.as_usize())
                .unwrap_or_else(|| panic!("metric {name} missing"))
        }

        /// The `(ts, body)` rows, sorted, duplicates kept.
        fn rows(&self) -> Vec<(i64, String)> {
            let mut out: Vec<(i64, String)> = Vec::new();
            for batch in &self.batches {
                let ts = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<TimestampNanosecondArray>()
                    .expect("ts col");
                let body = batch
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("body col");
                out.extend((0..batch.num_rows()).map(|i| (ts.value(i), body.value(i).to_string())));
            }
            out.sort();
            out
        }

        fn contains_run(&self) -> ContainsRun {
            ContainsRun {
                rows: self.rows(),
                contains_cells_tested: self.count("contains_cells_tested"),
                str_cells_validated: self.count("str_cells_validated"),
                block_predicate_rejected: self
                    .metrics
                    .sum_by_name("fast_path_rejected_block_predicate")
                    .is_some_and(|v| v.as_usize() > 0),
            }
        }
    }

    /// Run `sql` through the production session over [`contains_segments`],
    /// with `Contains` pushdown on or off.
    async fn run_contains(contains_pushdown: bool, sql: &str) -> ContainsRun {
        scan_contains(ContainsFixture::Plain, contains_pushdown, sql)
            .await
            .contains_run()
    }

    /// Run `sql` through the production session over `fixture`, with `svc`
    /// declared `Str` and `Contains` pushdown on or off.
    async fn scan_contains(
        fixture: ContainsFixture,
        contains_pushdown: bool,
        sql: &str,
    ) -> ScanRun {
        let store = MemoryStore::new();
        let segments = match fixture {
            ContainsFixture::Plain => contains_segments(&store).await,
            ContainsFixture::Dict => vec![
                write_object_with(
                    &store,
                    "logs/contains-dict.rlog",
                    &dict_records(),
                    four_records_per_block(),
                    &[],
                )
                .await,
            ],
        };
        let backend: Arc<dyn ObjectStoreBackend> = Arc::new(store);
        let provider = LogsTableProvider::new(
            Snapshot {
                segments,
                segments_pruned: 0,
                pending_erasure: Vec::new(),
            },
            TenantHash([7u8; 16]),
            LogSegmentFetcher::new(backend),
            PhaseAccounting::new(),
        )
        .with_declared_columns(vec![DeclaredColumn::new("svc", DeclaredType::Str)])
        .with_contains_pushdown(contains_pushdown);
        let ctx = logs_session(provider).expect("session");
        let plan = ctx
            .sql(sql)
            .await
            .expect("plan")
            .create_physical_plan()
            .await
            .expect("physical plan");
        let batches = datafusion::physical_plan::collect(Arc::clone(&plan), ctx.task_ctx())
            .await
            .expect("collect");
        let metrics = find_logs_scan(&plan)
            .expect("a LogsScanExec leaf")
            .metrics()
            .expect("the scan publishes metrics");
        ScanRun { batches, metrics }
    }

    /// `LIKE '%literal%'` and `NOT LIKE '%literal%'` on a declared `Str`
    /// column return the same rows with `Contains` pushdown on and off, and
    /// the scan's counters show the arm ran only when pushed (ADR-2773,
    /// contains-arm amendment). Each block is one plain-page cell, so the
    /// reader validates nothing and `str_cells_validated` is the cells the
    /// declared build read for the rows the arm kept. A `Contains`-only
    /// content list is not a block predicate for the route, so neither the
    /// pushed nor the unpushed run records `fast_path_rejected_block_predicate`.
    ///
    /// Flipped assertion, seen failing: `contains_predicate` returning `None`
    /// makes the pushed `LIKE` run report 0 where 3 is expected for
    /// `contains_cells_tested`.
    #[tokio::test]
    async fn pushed_like_matches_the_unpushed_scan_and_counts_its_cells() {
        let row = |ts: i64, body: &str| (ts, body.to_string());

        let like = "SELECT ts, body FROM logs WHERE svc LIKE '%checkout%'";
        let want = vec![row(1, "a1"), row(5, "b5"), row(6, "b6")];
        // Tested: the three present `Str` cells (ts 1, 2, 6); the `I64` cell
        // and the absent ones are not tested. Validated: ts 1 and 6, the
        // `Str` cells of the rows the arm kept (ts 5 reads its stream).
        assert_eq!(
            run_contains(true, like).await,
            ContainsRun {
                rows: want.clone(),
                contains_cells_tested: 3,
                str_cells_validated: 2,
                block_predicate_rejected: false,
            }
        );
        // Unpushed, every row reaches the build and its three `Str` cells
        // are validated.
        assert_eq!(
            run_contains(false, like).await,
            ContainsRun {
                rows: want,
                contains_cells_tested: 0,
                str_cells_validated: 3,
                block_predicate_rejected: false,
            }
        );

        // ts 3 has no `svc` and no stream value: its `NOT LIKE` is NULL, so
        // no row on either plan. ts 4's `I64` winner reads NULL in the `Str`
        // column the same way, and ts 5's stream value matches.
        let not_like = "SELECT ts, body FROM logs WHERE svc NOT LIKE '%checkout%'";
        let want = vec![row(2, "a2")];
        assert_eq!(
            run_contains(true, not_like).await,
            ContainsRun {
                rows: want.clone(),
                contains_cells_tested: 3,
                str_cells_validated: 1,
                block_predicate_rejected: false,
            }
        );
        assert_eq!(
            run_contains(false, not_like).await,
            ContainsRun {
                rows: want,
                contains_cells_tested: 0,
                str_cells_validated: 3,
                block_predicate_rejected: false,
            }
        );
    }

    /// The same agreement over a dictionary-encoded `svc` ([`dict_records`]:
    /// one row group dictionary of the four [`DICT_SVC`] values shared by the
    /// group's three blocks). Pushed, the arm tests each dictionary entry
    /// once per scan, and the reader's survivor-only build validates only the
    /// entries a surviving row references, building one values array per
    /// block that kept a row. Unpushed, the reader validates the whole
    /// dictionary once and ravel-sql builds one values array for it.
    #[tokio::test]
    async fn pushed_like_over_a_dictionary_validates_only_surviving_entries() {
        use ravel_logseg::encoding::Enc;

        // One shared dictionary page, an ids page per block, and block 3's
        // presence bitmap for its absent cell.
        assert_eq!(
            dict_svc_page_encs(),
            vec![
                Enc::DictPage,
                Enc::DictIds,
                Enc::DictIds,
                Enc::Bitmap,
                Enc::DictIds
            ],
            "the fixture must hold a row group dictionary"
        );
        let row = |ts: i64| (ts, format!("d{ts}"));
        let run = |pushed: bool, sql: &'static str| async move {
            let scan = scan_contains(ContainsFixture::Dict, pushed, sql).await;
            (scan.contains_run(), scan.count("str_dict_values_built"))
        };

        let like = "SELECT ts, body FROM logs WHERE svc LIKE '%checkout%'";
        let want = vec![row(1), row(9), row(12)];
        // Tested: the 4 dictionary entries, once each. Validated: alpha and
        // gamma, the entries the kept rows reference. Built: blocks 1 and 3;
        // block 2 keeps no row.
        assert_eq!(
            run(true, like).await,
            (
                ContainsRun {
                    rows: want.clone(),
                    contains_cells_tested: 4,
                    str_cells_validated: 2,
                    block_predicate_rejected: false,
                },
                2
            )
        );
        // Unpushed: all 4 entries validated once, one values array for the
        // shared dictionary.
        assert_eq!(
            run(false, like).await,
            (
                ContainsRun {
                    rows: want,
                    contains_cells_tested: 0,
                    str_cells_validated: 4,
                    block_predicate_rejected: false,
                },
                1
            )
        );

        // ts 11 has no `svc` anywhere, so its `NOT LIKE` is NULL.
        let not_like = "SELECT ts, body FROM logs WHERE svc NOT LIKE '%checkout%'";
        let want = vec![
            row(2),
            row(3),
            row(4),
            row(5),
            row(6),
            row(7),
            row(8),
            row(10),
        ];
        // Validated: beta and delta. Built: all three blocks keep a row.
        assert_eq!(
            run(true, not_like).await,
            (
                ContainsRun {
                    rows: want.clone(),
                    contains_cells_tested: 4,
                    str_cells_validated: 2,
                    block_predicate_rejected: false,
                },
                3
            )
        );
        assert_eq!(
            run(false, not_like).await,
            (
                ContainsRun {
                    rows: want,
                    contains_cells_tested: 0,
                    str_cells_validated: 4,
                    block_predicate_rejected: false,
                },
                1
            )
        );
    }

    /// ClickBench q21's shape, `COUNT(*)` with a pushed `LIKE` and no `attrs`
    /// projection or pending erasure, takes the columnar path, the only path
    /// whose plain-page validations `str_cells_validated` counts.
    #[tokio::test]
    async fn a_pushed_like_count_takes_the_columnar_path() {
        let scan = scan_contains(
            ContainsFixture::Dict,
            true,
            "SELECT COUNT(*) FROM logs WHERE svc LIKE '%checkout%'",
        )
        .await;
        let counted: i64 = scan
            .batches
            .iter()
            .filter_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<datafusion::arrow::array::Int64Array>()
            })
            .flat_map(|a| a.iter().flatten())
            .sum();
        assert_eq!(counted, 3);
        assert_eq!(scan.count("contains_cells_tested"), 4);
        assert_eq!(scan.count("rowpath_batches"), 0);
        assert!(scan.count("columnar_batches") > 0);
    }

    /// `pushable_contains` reads a `LIKE` on a bare column only: a declared
    /// `Str` column named `body` resolves to the fixed column (whose `LIKE`
    /// becomes a `BodyMatch`) and a `Cast`-wrapped declared column is not a
    /// bare column, so neither yields a `Contains` arm. The bare `svc`
    /// control shows the shape itself extracts.
    #[test]
    fn contains_extraction_declines_body_and_a_cast_column() {
        use datafusion::arrow::datatypes::DataType;
        use datafusion::logical_expr::{Cast, col, lit};

        let extract = |e: Expr, declared: &[DeclaredColumn]| {
            extract_logs_keyed(&[e], declared, &KeyIndexDeclaration::default()).content
        };
        let svc = [DeclaredColumn::new("svc", DeclaredType::Str)];
        assert_eq!(
            extract(col("svc").like(lit("%checkout%")), &svc),
            vec![ravel_logseg::Predicate::Contains {
                key: "svc".into(),
                needle: "checkout".into(),
                negated: false,
            }]
        );
        let body = [DeclaredColumn::new("body", DeclaredType::Str)];
        assert_eq!(
            extract(col("body").like(lit("%checkout%")), &body),
            vec![ravel_logseg::Predicate::BodyMatch(
                ravel_logseg::BodyMatch::like("%checkout%", '\\', false, false)
                    .expect("LIKE pattern compiles")
            )]
        );
        let cast = Expr::Cast(Cast::new(Box::new(col("svc")), DataType::Utf8));
        assert_eq!(extract(cast.like(lit("%checkout%")), &svc), vec![]);
    }

    /// The filter a logs-only session hands to [`TableProvider::scan`] for a
    /// `LIKE` on a declared column is the rewritten `like` UDF call, not
    /// `Expr::Like`, and the extractor reads it into `Predicate::Contains`.
    #[tokio::test]
    async fn a_logs_session_delivers_like_as_the_udf_call() {
        use datafusion::logical_expr::LogicalPlan;

        fn table_scan_filters(plan: &LogicalPlan) -> Vec<Expr> {
            if let LogicalPlan::TableScan(ts) = plan {
                return ts.filters.clone();
            }
            plan.inputs()
                .into_iter()
                .map(table_scan_filters)
                .find(|f| !f.is_empty())
                .unwrap_or_default()
        }

        let provider = pushdown_provider(vec![DeclaredColumn::new("svc", DeclaredType::Str)]);
        let ctx = logs_session(provider).expect("session");
        let plan = ctx
            .sql("SELECT ts FROM logs WHERE svc NOT LIKE '%checkout%'")
            .await
            .expect("plan")
            .into_optimized_plan()
            .expect("optimized plan");
        let filters = table_scan_filters(&plan);
        let [filter] = filters.as_slice() else {
            panic!("one pushed filter, got {filters:?}");
        };
        assert!(
            matches!(filter, Expr::ScalarFunction(sf) if sf.func.name() == crate::like_udf::LIKE_UDF),
            "{filter:?}"
        );
        let declared = [DeclaredColumn::new("svc", DeclaredType::Str)];
        assert_eq!(
            extract_logs_keyed(&filters, &declared, &KeyIndexDeclaration::default()).content,
            vec![ravel_logseg::Predicate::Contains {
                key: "svc".into(),
                needle: "checkout".into(),
                negated: true,
            }]
        );
    }

    // --- exact filter pushdown (issue #733) ----------------------------------

    /// A provider over an empty snapshot: `supports_filters_pushdown` is a pure
    /// function of the filter and the declared vocabulary, so it needs no data
    /// and issues no I/O.
    fn pushdown_provider(declared: Vec<DeclaredColumn>) -> LogsTableProvider {
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        LogsTableProvider::new(
            Snapshot {
                segments: Vec::new(),
                segments_pruned: 0,
                pending_erasure: Vec::new(),
            },
            TenantHash([7u8; 16]),
            LogSegmentFetcher::new(store),
            PhaseAccounting::new(),
        )
        .with_declared_columns(declared)
    }

    fn pushdown_for(provider: &LogsTableProvider, filter: &Expr) -> TableProviderFilterPushDown {
        let mut v = provider
            .supports_filters_pushdown(&[filter])
            .expect("supports_filters_pushdown");
        assert_eq!(v.len(), 1, "one verdict per filter");
        v.remove(0)
    }

    fn ts_lit(v: i64) -> Expr {
        datafusion::prelude::lit(datafusion::scalar::ScalarValue::TimestampNanosecond(
            Some(v),
            None,
        ))
    }

    /// Every filter that resolves purely to a `ts` bound and/or a `has_word`
    /// call is `Exact`: both land in the channel `ravel_logseg::reader`'s `eval`
    /// re-verifies against the row's own value, so nothing is left for a
    /// residual.
    #[test]
    fn pure_ts_bound_and_has_word_filters_are_exact() {
        use datafusion::prelude::{col, lit};

        use crate::logs_udf::has_word_udf;

        let p = pushdown_provider(Vec::new());
        let between = Expr::Between(datafusion::logical_expr::Between {
            expr: Box::new(col("ts")),
            negated: false,
            low: Box::new(ts_lit(100)),
            high: Box::new(ts_lit(200)),
        });
        let cases = [
            col("ts").gt_eq(ts_lit(100)),
            col("ts").lt(ts_lit(200)),
            col("ts").eq(ts_lit(150)),
            // A flipped operand order is the same bound.
            ts_lit(100).lt_eq(col("ts")),
            between,
            // Two ts bounds AND-ed inside ONE unsplit filter expression.
            col("ts")
                .gt_eq(ts_lit(100))
                .and(col("ts").lt_eq(ts_lit(200))),
            has_word_udf().call(vec![col("body"), lit("timeout")]),
            has_word_udf().call(vec![col("severity_text"), lit("error")]),
            // A ts bound AND a content predicate together, unsplit.
            col("ts")
                .gt_eq(ts_lit(100))
                .and(has_word_udf().call(vec![col("body"), lit("timeout")])),
        ];
        for filter in cases {
            assert_eq!(
                pushdown_for(&p, &filter),
                TableProviderFilterPushDown::Exact,
                "must be Exact: {filter:?}"
            );
        }
    }

    /// Everything the extractor routes to the prune-only channel stays
    /// `Inexact`: the reader uses a prune arm for block pruning only and never
    /// evaluates it per row, so DataFusion's residual is the sole exact
    /// evaluator. An `attrs['k'] = 'v'` map equality and a declared typed column
    /// predicate (ADR-0093) are both in that channel. The one exception is a
    /// declared I64 column's `=` against a non-NULL integer literal, which is
    /// also a row filter and so `Exact`, but only where the scan receives its
    /// row filters (ADR-0093, I64 equality amendment).
    ///
    /// Flipped: dropping the `row_filter_pushdown` check in
    /// `supports_filters_pushdown` fails "Inexact with the row filter off".
    #[test]
    fn prune_channel_filters_stay_inexact() {
        use datafusion::functions::core::expr_fn::get_field;
        use datafusion::logical_expr::or;
        use datafusion::prelude::{col, lit};

        let mut declared = i64_status_code();
        declared.extend([
            DeclaredColumn::new("ok", DeclaredType::Bool),
            DeclaredColumn::new("region", DeclaredType::Str),
        ]);
        let p = pushdown_provider(declared.clone());
        let off = pushdown_provider(declared).with_row_filter_pushdown(false);
        for filter in [
            col("status_code").eq(lit(500i64)),
            lit(500i64).eq(col("status_code")),
            col("status_code").eq(lit(datafusion::scalar::ScalarValue::Int32(Some(500)))),
            col("ts")
                .gt_eq(ts_lit(100))
                .and(col("status_code").eq(lit(500i64))),
        ] {
            assert_eq!(
                pushdown_for(&p, &filter),
                TableProviderFilterPushDown::Exact,
                "the I64 equality is Exact: {filter}"
            );
            assert_eq!(
                pushdown_for(&off, &filter),
                TableProviderFilterPushDown::Inexact,
                "Inexact with the row filter off: {filter}"
            );
        }
        let cases = [
            get_field(col("attrs"), "service.name").eq(lit("api")),
            col("status_code").not_eq(lit(500i64)),
            col("status_code").lt(lit(500i64)),
            col("status_code").gt(lit(500i64)),
            col("status_code").in_list(vec![lit(200i64), lit(404i64)], false),
            col("status_code").eq(lit(datafusion::scalar::ScalarValue::Int64(None))),
            Expr::Cast(datafusion::logical_expr::Cast::new(
                Box::new(col("status_code")),
                datafusion::arrow::datatypes::DataType::Int64,
            ))
            .eq(lit(500i64)),
            or(
                col("status_code").eq(lit(500i64)),
                col("status_code").eq(lit(404i64)),
            ),
            col("ok").eq(lit(true)),
            col("region").eq(lit("eu")),
        ];
        for filter in cases {
            assert_eq!(
                pushdown_for(&p, &filter),
                TableProviderFilterPushDown::Inexact,
                "a prune-channel filter must stay Inexact: {filter:?}"
            );
        }
    }

    /// A filter the extractor recognizes only in part is `Inexact`, never
    /// partially credited. Reporting `Exact` deletes the WHOLE filter from the
    /// plan, so a `ts` bound AND-ed with anything not itself exactly verified
    /// would silently drop that other conjunct's rows.
    ///
    /// DataFusion normally splits top-level `AND`s into separate filters before
    /// pushdown, so these compound shapes are a fail-closed guard rather than a
    /// shape seen every day.
    #[test]
    fn partially_recognized_compound_filters_are_inexact() {
        use datafusion::functions::core::expr_fn::get_field;
        use datafusion::prelude::{col, lit};

        let p = pushdown_provider(i64_status_code());
        let like = Expr::Like(datafusion::logical_expr::Like {
            negated: false,
            expr: Box::new(col("body")),
            pattern: Box::new(lit("%time%")),
            escape_char: Some('#'),
            case_insensitive: false,
        });
        let cases = [
            // A ts bound AND an attrs-map equality: the equality is prune-only.
            col("ts")
                .gt_eq(ts_lit(100))
                .and(get_field(col("attrs"), "k").eq(lit("v"))),
            // A ts bound AND a declared-column predicate: likewise prune-only.
            col("ts")
                .gt_eq(ts_lit(100))
                .and(col("status_code").gt(lit(500i64))),
            // A ts bound AND a shape the extractor recognizes in NEITHER
            // channel: a raw `LIKE` on `body` with an `ESCAPE` other than `\`
            // is not pushed (see crate::like_udf::pushable_like), so the
            // residual must keep it.
            col("ts").gt_eq(ts_lit(100)).and(like),
        ];
        for filter in cases {
            assert_eq!(
                pushdown_for(&p, &filter),
                TableProviderFilterPushDown::Inexact,
                "a partially recognized filter must be Inexact: {filter:?}"
            );
        }
    }

    /// An expression the extractor recognizes nothing in keeps the unchanged
    /// `Inexact` default. It must never fall through to `Exact`.
    #[test]
    fn unrecognized_filters_stay_inexact() {
        use datafusion::prelude::{col, lit};

        use crate::logs_udf::has_word_udf;

        let p = pushdown_provider(Vec::new());
        let negated_between = Expr::Between(datafusion::logical_expr::Between {
            expr: Box::new(col("ts")),
            negated: true,
            low: Box::new(ts_lit(100)),
            high: Box::new(ts_lit(200)),
        });
        let cases = [
            // Not in the ts comparison allowlist.
            col("ts").not_eq(ts_lit(100)),
            Expr::Not(Box::new(col("ts").gt_eq(ts_lit(100)))),
            negated_between,
            // An integer literal is an ambiguous ts scale and is rejected.
            col("ts").gt_eq(lit(100i64)),
            // `has_word` over a column with no field selector.
            has_word_udf().call(vec![col("attrs"), lit("timeout")]),
            // A fixed column with no extraction path at all.
            col("severity_num").eq(lit(5i64)),
            // A disjunction of two ts bounds is not one range.
            datafusion::logical_expr::or(col("ts").gt_eq(ts_lit(100)), col("ts").lt(ts_lit(10))),
        ];
        for filter in cases {
            assert_eq!(
                pushdown_for(&p, &filter),
                TableProviderFilterPushDown::Inexact,
                "an unrecognized filter must stay Inexact: {filter:?}"
            );
        }
    }

    /// ADR-0093, exact not-equal amendment, T1 at the provider: a declared
    /// `Str` column's `<>` against a string literal is `Exact`, alone and
    /// AND-ed with a `ts` bound in one `Expr`; AND-ed with a `LIKE` in one
    /// `Expr` it is recognized only in part and stays `Inexact`; and a
    /// provider with its row filter off reports it `Inexact`, because its scan
    /// then receives no row filter and the `FilterExec` must stay.
    ///
    /// Flipped: dropping the `row_filter_pushdown` check in
    /// `supports_filters_pushdown` fails "Inexact with the row filter off".
    #[test]
    fn str_not_equal_filters_are_exact_only_when_the_scan_filters() {
        use datafusion::prelude::{col, lit};

        let declared = vec![
            DeclaredColumn::new("s", DeclaredType::Str),
            DeclaredColumn::new("n", DeclaredType::I64),
        ];
        let p = pushdown_provider(declared.clone());
        let off = pushdown_provider(declared).with_row_filter_pushdown(false);
        let like = Expr::Like(datafusion::logical_expr::Like {
            negated: false,
            expr: Box::new(col("s")),
            pattern: Box::new(lit("%y%")),
            escape_char: None,
            case_insensitive: false,
        });
        for filter in [
            col("s").not_eq(lit("")),
            lit("x").not_eq(col("s")),
            col("ts").gt_eq(ts_lit(100)).and(col("s").not_eq(lit(""))),
        ] {
            assert_eq!(
                pushdown_for(&p, &filter),
                TableProviderFilterPushDown::Exact,
                "Exact: {filter}"
            );
            assert_eq!(
                pushdown_for(&off, &filter),
                TableProviderFilterPushDown::Inexact,
                "Inexact with the row filter off: {filter}"
            );
        }
        for filter in [
            col("s").not_eq(lit("")).and(like),
            col("n").not_eq(lit(5i64)),
            col("s").not_eq(lit("")).and(col("n").not_eq(lit(5i64))),
        ] {
            assert_eq!(
                pushdown_for(&p, &filter),
                TableProviderFilterPushDown::Inexact,
                "recognized only in part, or prune-only: {filter}"
            );
        }
        let ts = col("ts").gt_eq(ts_lit(100));
        assert_eq!(
            pushdown_for(&off, &ts),
            TableProviderFilterPushDown::Exact,
            "the row filter switch leaves a ts bound Exact"
        );
    }

    /// ADR-0093, exact not-equal amendment, T6: a provider acting as a
    /// distributed coordinator reports every filter `Inexact`, the declared
    /// `Str` `<>` and a pure `ts` bound included, and the slice pushdown it
    /// hands workers carries no row filter.
    ///
    /// Flipped: classifying before the `distributed` check reports the `<>`
    /// `Exact` and fails "every filter Inexact on the coordinator"; a slice
    /// pushdown that carries `row_filters` to workers fails "workers receive
    /// no row filter".
    #[cfg(feature = "flight-sql")]
    #[test]
    fn a_distributed_coordinator_reports_the_str_not_equal_inexact() {
        use datafusion::prelude::{col, lit};

        #[derive(Debug)]
        struct NoWorker;
        impl WorkerSliceClient for NoWorker {
            fn fetch_slice(
                &self,
                _location: &str,
                _ticket: &crate::flight_ticket::FlightTicket,
                _limit: Option<usize>,
                _context: &Arc<datafusion::execution::TaskContext>,
            ) -> DFResult<datafusion::execution::SendableRecordBatchStream> {
                Err(datafusion::error::DataFusionError::Internal(
                    "no worker in this test".into(),
                ))
            }
        }

        let declared = vec![
            DeclaredColumn::new("s", DeclaredType::Str),
            DeclaredColumn::new("n", DeclaredType::I64),
        ];
        let local = pushdown_provider(declared.clone());
        let coordinator = pushdown_provider(declared.clone())
            .with_distributed_scan(Vec::new(), Arc::new(NoWorker));
        let filters = [
            col("s").not_eq(lit("")),
            col("ts").gt_eq(ts_lit(100)),
            col("ts").gt_eq(ts_lit(100)).and(col("s").not_eq(lit(""))),
            col("n").eq(lit(5i64)),
        ];
        for filter in &filters {
            assert_eq!(
                pushdown_for(&local, filter),
                TableProviderFilterPushDown::Exact,
                "Exact on a local scan: {filter}"
            );
            assert_eq!(
                pushdown_for(&coordinator, filter),
                TableProviderFilterPushDown::Inexact,
                "every filter Inexact on the coordinator: {filter}"
            );
        }
        let pushdown = extract_logs_keyed(&filters, &declared, &KeyIndexDeclaration::default());
        assert_eq!(pushdown.row_filters.len(), 3);
        let sliced = SlicePushdown::logs(&pushdown);
        assert!(
            sliced.as_logs().expect("logs").row_filters.is_empty(),
            "workers receive no row filter"
        );
    }

    /// The verdicts line up with the filters positionally, so a mixed set is
    /// reported per filter rather than collapsed to one answer.
    #[test]
    fn verdicts_are_reported_per_filter_in_order() {
        use datafusion::functions::core::expr_fn::get_field;
        use datafusion::prelude::{col, lit};

        let p = pushdown_provider(Vec::new());
        let ts = col("ts").gt_eq(ts_lit(100));
        let attrs = get_field(col("attrs"), "k").eq(lit("v"));
        let hi = col("ts").lt_eq(ts_lit(200));
        let verdicts = p
            .supports_filters_pushdown(&[&ts, &attrs, &hi])
            .expect("supports_filters_pushdown");
        assert_eq!(
            verdicts,
            vec![
                TableProviderFilterPushDown::Exact,
                TableProviderFilterPushDown::Inexact,
                TableProviderFilterPushDown::Exact,
            ]
        );
    }

    // --- per-key attrs projection (issue #1768) -----------------------------
    //
    // These pin what `AttrsPerKeyProjection` buys: an `attrs['k']` query stays
    // on the columnar path (`rowpath_batches == 0`), decodes stored page bytes
    // within a tight band of the declared-column form (only that key's
    // FIELD_DIR pages plus `attrs_raw`, not every dynamic column), and moves the
    // SAME wire bytes and GETs as the declared form. `SELECT attrs`/`SELECT *`
    // are left on the row path unchanged.

    use ravel_query::PhaseAccounting;

    /// A deterministic high-entropy value for record `i`'s key `k`. Repeated
    /// padding would compress to nothing under zstd and leave every per-key
    /// column tiny; this splat-mixes `(k, i)` into 96 hex chars so each column
    /// carries real, incompressible page bytes and the decode band is a
    /// meaningful measurement.
    fn cell(k: usize, i: usize) -> String {
        let mut x = (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)
            ^ (k as u64).wrapping_mul(0xD1B5_4A32_D192_ED03);
        let mut out = String::with_capacity(96);
        for _ in 0..6 {
            x ^= x >> 33;
            x = x.wrapping_mul(0xFF51_AFD7_ED55_8CCD);
            x ^= x >> 33;
            out.push_str(&format!("{x:016x}"));
        }
        out
    }

    /// `rows` records on one stream, each carrying `keys` high-cardinality Str
    /// record attributes `k0..k{keys-1}`, so each attribute's FIELD_DIR column
    /// holds real page bytes and selecting one key versus several is a
    /// measurable decode difference. All keys fit the default dynamic-column
    /// budget, so no block overflows into `attrs_raw` and the columnar path is
    /// available.
    fn wide_attr_records(rows: usize, keys: usize) -> Vec<LogRecord> {
        let resource = vec![("service.name".to_string(), s("api"))];
        (0..rows)
            .map(|i| {
                let attrs: Vec<(String, AttrValue)> = (0..keys)
                    .map(|k| (format!("k{k}"), s(&cell(k, i))))
                    .collect();
                record(&resource, &attrs, i as i64 + 1, &format!("body {i}"))
            })
            .collect()
    }

    /// What one executed `logs` query cost and returned, enough to prove which
    /// path it took and how much it decoded.
    struct PerKeyMeasured {
        /// Column index 1 as text, accepting the map form's `Utf8` and the
        /// declared form's `Dictionary(Int32, Utf8)`.
        col1: Vec<Option<String>>,
        page_bytes_decoded: u64,
        wire_bytes: u64,
        gets: u64,
        columnar_batches: usize,
        rowpath_batches: usize,
    }

    /// Column index 1 of every batch as `Option<String>`, in batch order,
    /// accepting the map form's `Utf8` and the declared form's
    /// `Dictionary(Int32, Utf8)`. Returns an empty vec when column 1 is neither
    /// (a group-by count, a `SELECT *` timestamp): callers only compare it for
    /// the shapes whose second column is the string value.
    fn col1_strings(batches: &[RecordBatch]) -> Vec<Option<String>> {
        use datafusion::arrow::array::{Array, DictionaryArray};
        use datafusion::arrow::datatypes::Int32Type;
        let mut out = Vec::new();
        for b in batches {
            if b.num_columns() < 2 {
                return Vec::new();
            }
            let col = b.column(1);
            if let Some(a) = col.as_any().downcast_ref::<StringArray>() {
                out.extend((0..a.len()).map(|i| a.is_valid(i).then(|| a.value(i).to_string())));
            } else if let Some(d) = col.as_any().downcast_ref::<DictionaryArray<Int32Type>>() {
                let values = d
                    .values()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("utf8 dictionary values");
                out.extend((0..d.len()).map(|i| {
                    d.is_valid(i)
                        .then(|| values.value(d.keys().value(i) as usize).to_string())
                }));
            } else {
                return Vec::new();
            }
        }
        out
    }

    /// Run `sql` against a FRESH provider/session over `seg` (so its accounting
    /// is this query's alone), returning both the plan's columnar/row-path batch
    /// counters and the phase accounting's decode/wire/request figures.
    async fn measure_logs_query(
        store: &Arc<dyn ObjectStoreBackend>,
        seg: &SegmentRef,
        declared: Vec<DeclaredColumn>,
        sql: &str,
    ) -> PerKeyMeasured {
        let fetcher = LogSegmentFetcher::new(Arc::clone(store));
        let snapshot = Snapshot {
            segments: vec![seg.clone()],
            segments_pruned: 0,
            pending_erasure: Vec::new(),
        };
        let phase = PhaseAccounting::new();
        let provider =
            LogsTableProvider::new(snapshot, TenantHash([7u8; 16]), fetcher, phase.clone())
                .with_declared_columns(declared);
        let ctx = logs_session(provider).expect("build session");
        let plan = ctx
            .sql(sql)
            .await
            .expect("plan")
            .create_physical_plan()
            .await
            .expect("physical plan");
        let batches = datafusion::physical_plan::collect(Arc::clone(&plan), ctx.task_ctx())
            .await
            .expect("collect");
        let metrics = find_logs_scan(&plan)
            .expect("a LogsScanExec leaf")
            .metrics()
            .expect("the scan publishes metrics");
        let count = |name: &str| metrics.sum_by_name(name).map(|v| v.as_usize()).unwrap_or(0);
        let snap = phase.pooled_snapshot();
        PerKeyMeasured {
            col1: col1_strings(&batches),
            page_bytes_decoded: snap.page_bytes_decoded,
            wire_bytes: snap.total_s3_bytes(),
            gets: snap.total_s3_requests(),
            columnar_batches: count("columnar_batches"),
            rowpath_batches: count("rowpath_batches"),
        }
    }

    /// Write the wide fixture once and return its segment.
    async fn wide_attr_segment(store: &MemoryStore) -> SegmentRef {
        write_object_with(
            store,
            "logs/per-key.rlog",
            &wide_attr_records(200, 10),
            RlogConfig::default(),
            &[],
        )
        .await
    }

    fn k3_declared() -> Vec<DeclaredColumn> {
        vec![DeclaredColumn::new("k3", DeclaredType::Str)]
    }

    /// The band the acceptance criteria pin: the map form's stored page bytes
    /// decoded stay within 1.5x of the declared form's, both directions.
    fn within_band(map: u64, declared: u64) -> bool {
        let hi = declared.saturating_mul(3) / 2;
        let lo = map.saturating_mul(3) / 2;
        map <= hi && declared <= lo
    }

    /// The equality shape: `WHERE attrs['k3'] = 'v'`. The map form takes the
    /// columnar path, decodes within 1.5x of the declared column's stored page
    /// bytes, and moves the same wire bytes and GETs.
    #[tokio::test]
    async fn attrs_equality_takes_columnar_path_within_the_decode_band() {
        let store = MemoryStore::new();
        let seg = wide_attr_segment(&store).await;
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(store);
        let value = cell(3, 50);

        let map = measure_logs_query(
            &store,
            &seg,
            k3_declared(),
            &format!("SELECT ts, attrs['k3'] AS v FROM logs WHERE attrs['k3'] = '{value}'"),
        )
        .await;
        let dec = measure_logs_query(
            &store,
            &seg,
            k3_declared(),
            &format!("SELECT ts, \"k3\" AS v FROM logs WHERE \"k3\" = '{value}'"),
        )
        .await;

        // The whole point: the map form stayed columnar.
        assert_eq!(
            map.rowpath_batches, 0,
            "attrs['k3'] equality must not fall to the row path"
        );
        assert!(
            map.columnar_batches > 0,
            "attrs['k3'] equality must build columnar batches"
        );
        // Same one matching row on both forms.
        assert_eq!(map.col1.len(), 1, "exactly one row matches");
        assert_eq!(map.col1, dec.col1, "map and declared select the same row");
        // Stored page bytes decoded within 1.5x of the declared column's.
        assert!(
            within_band(map.page_bytes_decoded, dec.page_bytes_decoded),
            "map decoded {} stored page bytes, declared {}, outside the 1.5x band",
            map.page_bytes_decoded,
            dec.page_bytes_decoded
        );
        // Wire bytes and GETs are unchanged: the fetch reads the whole object
        // either way under the stock policy.
        assert!(dec.gets > 0, "the scan issued at least one GET");
        assert_eq!(map.gets, dec.gets, "GET count must be unchanged");
        assert_eq!(
            map.wire_bytes, dec.wire_bytes,
            "wire bytes must be unchanged"
        );
    }

    /// The group-by shape: `GROUP BY attrs['k3']` stays columnar and within the
    /// decode band of the declared column.
    #[tokio::test]
    async fn attrs_group_by_takes_columnar_path_within_the_decode_band() {
        let store = MemoryStore::new();
        let seg = wide_attr_segment(&store).await;
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(store);

        let map = measure_logs_query(
            &store,
            &seg,
            k3_declared(),
            "SELECT attrs['k3'] AS v, COUNT(*) AS n FROM logs GROUP BY attrs['k3']",
        )
        .await;
        let dec = measure_logs_query(
            &store,
            &seg,
            k3_declared(),
            "SELECT \"k3\" AS v, COUNT(*) AS n FROM logs GROUP BY \"k3\"",
        )
        .await;

        assert_eq!(map.rowpath_batches, 0, "group-by must not fall to row path");
        assert!(
            map.columnar_batches > 0,
            "group-by must build columnar batches"
        );
        assert!(
            within_band(map.page_bytes_decoded, dec.page_bytes_decoded),
            "group-by map decoded {} stored page bytes, declared {}, outside the 1.5x band",
            map.page_bytes_decoded,
            dec.page_bytes_decoded
        );
        assert!(dec.gets > 0, "the scan issued at least one GET");
        assert_eq!(map.gets, dec.gets, "GET count must be unchanged");
        assert_eq!(
            map.wire_bytes, dec.wire_bytes,
            "wire bytes must be unchanged"
        );
    }

    /// The project-limit shape: `SELECT ts, attrs['k3'] ... ORDER BY ts LIMIT k`
    /// stays columnar and within the decode band of the declared column.
    #[tokio::test]
    async fn attrs_project_limit_takes_columnar_path_within_the_decode_band() {
        let store = MemoryStore::new();
        let seg = wide_attr_segment(&store).await;
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(store);

        let map = measure_logs_query(
            &store,
            &seg,
            k3_declared(),
            "SELECT ts, attrs['k3'] AS v FROM logs ORDER BY ts LIMIT 10",
        )
        .await;
        let dec = measure_logs_query(
            &store,
            &seg,
            k3_declared(),
            "SELECT ts, \"k3\" AS v FROM logs ORDER BY ts LIMIT 10",
        )
        .await;

        assert_eq!(
            map.rowpath_batches, 0,
            "project-limit must not fall to row path"
        );
        assert!(
            map.columnar_batches > 0,
            "project-limit must build columnar batches"
        );
        assert_eq!(map.col1.len(), 10, "LIMIT 10 rows");
        assert_eq!(map.col1, dec.col1, "map and declared agree row for row");
        assert!(
            within_band(map.page_bytes_decoded, dec.page_bytes_decoded),
            "project-limit map decoded {} stored page bytes, declared {}, outside band",
            map.page_bytes_decoded,
            dec.page_bytes_decoded
        );
        assert!(dec.gets > 0, "the scan issued at least one GET");
        assert_eq!(map.gets, dec.gets, "GET count must be unchanged");
        assert_eq!(
            map.wire_bytes, dec.wire_bytes,
            "wire bytes must be unchanged"
        );
    }

    /// The band is tight, not vacuous: the correct single-key form is inside it,
    /// but selecting ONE extra column (`attrs['k4']` alongside `attrs['k3']`)
    /// decodes that column's pages too and breaks the band against the same
    /// declared baseline. Deliberately over-selecting is the line that makes
    /// this fail; the extra column is `attrs['k4']`.
    #[tokio::test]
    async fn the_decode_band_fails_when_one_extra_column_is_selected() {
        let store = MemoryStore::new();
        let seg = wide_attr_segment(&store).await;
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(store);

        let dec = measure_logs_query(
            &store,
            &seg,
            k3_declared(),
            "SELECT ts, \"k3\" AS v FROM logs ORDER BY ts",
        )
        .await;
        let one_key = measure_logs_query(
            &store,
            &seg,
            k3_declared(),
            "SELECT ts, attrs['k3'] AS v FROM logs ORDER BY ts",
        )
        .await;
        // The deliberately over-selecting variant: one extra per-key column.
        let two_keys = measure_logs_query(
            &store,
            &seg,
            k3_declared(),
            "SELECT ts, attrs['k3'] AS v, attrs['k4'] AS w FROM logs ORDER BY ts",
        )
        .await;

        assert!(
            within_band(one_key.page_bytes_decoded, dec.page_bytes_decoded),
            "one key ({}) must be inside the band of declared ({})",
            one_key.page_bytes_decoded,
            dec.page_bytes_decoded
        );
        assert!(
            !within_band(two_keys.page_bytes_decoded, dec.page_bytes_decoded),
            "two keys ({}) must break the band of declared ({}): the band is tight",
            two_keys.page_bytes_decoded,
            dec.page_bytes_decoded
        );
    }

    /// `SELECT attrs` and `SELECT *` still need the whole map, so the rule
    /// leaves them on the row path unchanged: no columnar batches at all.
    #[tokio::test]
    async fn whole_map_projections_stay_on_the_row_path() {
        let store = MemoryStore::new();
        let seg = wide_attr_segment(&store).await;
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(store);

        for sql in ["SELECT attrs FROM logs", "SELECT * FROM logs"] {
            let m = measure_logs_query(&store, &seg, k3_declared(), sql).await;
            assert_eq!(
                m.columnar_batches, 0,
                "{sql} needs the whole map and must stay on the row path"
            );
            assert!(m.rowpath_batches > 0, "{sql} must build row-path batches");
        }
    }

    /// Count the scan's per-segment timeline points (`seg_open_start_offset`,
    /// `seg_open_ready_offset`, `seg_done_offset`) on the plan `sql` produces,
    /// with `segment_timing` turned on.
    async fn segment_timing_points(
        store: &Arc<dyn ObjectStoreBackend>,
        seg: &SegmentRef,
        sql: &str,
    ) -> usize {
        let snapshot = Snapshot {
            segments: vec![seg.clone()],
            segments_pruned: 0,
            pending_erasure: Vec::new(),
        };
        let provider = LogsTableProvider::new(
            snapshot,
            TenantHash([7u8; 16]),
            LogSegmentFetcher::new(Arc::clone(store)),
            PhaseAccounting::new(),
        )
        .with_declared_columns(k3_declared())
        .with_segment_timing(true);
        let ctx = logs_session(provider).expect("build session");
        let plan = ctx
            .sql(sql)
            .await
            .expect("plan")
            .create_physical_plan()
            .await
            .expect("physical plan");
        datafusion::physical_plan::collect(Arc::clone(&plan), ctx.task_ctx())
            .await
            .expect("collect");
        find_logs_scan(&plan)
            .expect("a LogsScanExec leaf")
            .metrics()
            .expect("the scan publishes metrics")
            .iter()
            .filter(|m| m.value().name().starts_with("seg_"))
            .count()
    }

    /// The per-key rewrite rebuilds the scan through `reproject_attr_keys`, and
    /// a builder field dropped there is invisible: the query still answers
    /// correctly and the instrument just reports nothing, which reads as "this
    /// shape has no per-segment cost" rather than "the instrument was dropped".
    ///
    /// Comparing against the declared form is what makes it a check rather than
    /// a guess: both plans scan the same segment, so the rewritten one must
    /// publish the same number of timeline points. Dropping
    /// `.with_segment_timing(self.segment_timing)` from `reproject_attr_keys`
    /// takes the map form to 0 and fails this.
    #[tokio::test]
    async fn the_per_key_rewrite_keeps_the_segment_timeline() {
        let store = MemoryStore::new();
        let seg = wide_attr_segment(&store).await;
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(store);

        let declared = segment_timing_points(
            &store,
            &seg,
            "SELECT ts, \"k3\" AS v FROM logs ORDER BY ts LIMIT 10",
        )
        .await;
        let per_key = segment_timing_points(
            &store,
            &seg,
            "SELECT ts, attrs['k3'] AS v FROM logs ORDER BY ts LIMIT 10",
        )
        .await;

        assert!(
            declared > 0,
            "the declared form must publish timeline points for this to compare against"
        );
        assert_eq!(
            per_key, declared,
            "the per-key rewrite must carry segment_timing through \
             reproject_attr_keys: got {per_key} points against {declared}"
        );
    }

    // ---- Plan-time segment skipping by declared-column statistics ----------
    // ADR-2121 D1: `build_scan` drops a segment whose exact declared-column
    // min/max proves a prune-only `NumRange` arm excludes all of its rows.

    /// A pass-through backend that counts GETs per object key, so a test can
    /// state that one specific data object was never fetched.
    struct KeyCountingStore {
        inner: Arc<dyn ObjectStoreBackend>,
        gets: std::sync::Mutex<std::collections::HashMap<String, u64>>,
    }

    impl KeyCountingStore {
        fn new(inner: Arc<dyn ObjectStoreBackend>) -> Arc<Self> {
            Arc::new(KeyCountingStore {
                inner,
                gets: std::sync::Mutex::new(std::collections::HashMap::new()),
            })
        }

        fn gets_of(&self, key: &str) -> u64 {
            self.gets
                .lock()
                .expect("gets lock")
                .get(key)
                .copied()
                .unwrap_or(0)
        }

        /// GETs on every key ending in `suffix`.
        fn gets_with_suffix(&self, suffix: &str) -> u64 {
            self.gets
                .lock()
                .expect("gets lock")
                .iter()
                .filter(|(k, _)| k.ends_with(suffix))
                .map(|(_, n)| n)
                .sum()
        }
    }

    #[async_trait::async_trait]
    impl ObjectStoreBackend for KeyCountingStore {
        async fn put(
            &self,
            key: &str,
            data: bytes::Bytes,
            opts: PutOptions,
        ) -> Result<ravel_object_store::PutOutcome, ravel_object_store::StoreError> {
            self.inner.put(key, data, opts).await
        }

        async fn get(
            &self,
            key: &str,
            range: ravel_object_store::GetRange,
        ) -> Result<ravel_object_store::GetOutcome, ravel_object_store::StoreError> {
            *self
                .gets
                .lock()
                .expect("gets lock")
                .entry(key.to_string())
                .or_insert(0) += 1;
            self.inner.get(key, range).await
        }

        async fn head(
            &self,
            key: &str,
        ) -> Result<ravel_object_store::ObjectMeta, ravel_object_store::StoreError> {
            self.inner.head(key).await
        }

        async fn list(
            &self,
            prefix: &str,
            page: Option<ravel_object_store::PageToken>,
        ) -> Result<ravel_object_store::ListPage, ravel_object_store::StoreError> {
            self.inner.list(prefix, page).await
        }

        async fn list_delimited(
            &self,
            prefix: &str,
        ) -> Result<ravel_object_store::DelimitedList, ravel_object_store::StoreError> {
            self.inner.list_delimited(prefix).await
        }

        async fn delete(&self, key: &str) -> Result<(), ravel_object_store::StoreError> {
            self.inner.delete(key).await
        }

        fn capabilities(&self) -> ravel_object_store::Capabilities {
            ravel_object_store::Capabilities {
                multipart: false,
                ..self.inner.capabilities()
            }
        }
    }

    /// The declared I64 column the statistics tests constrain.
    const CODE: &str = "code";
    /// A second declared I64 column, carried as `1` on every record and never
    /// stamped, for the cross-column `OR` shape.
    const OTHER: &str = "other";

    fn code_declared() -> Vec<DeclaredColumn> {
        vec![
            DeclaredColumn::new(CODE, crate::declared::DeclaredType::I64),
            DeclaredColumn::new(OTHER, crate::declared::DeclaredType::I64),
        ]
    }

    /// One record per value at ts `seq * 100 + i`, with `code` set to the value
    /// (absent, so NULL, for `None`) and `other = 1`.
    fn code_records(seq: u64, values: &[Option<i64>]) -> Vec<LogRecord> {
        let resource = vec![("service.name".to_string(), s("api"))];
        values
            .iter()
            .enumerate()
            .map(|(i, v)| {
                let mut attrs = vec![(OTHER.to_string(), AttrValue::I64(1))];
                if let Some(v) = v {
                    attrs.push((CODE.to_string(), AttrValue::I64(*v)));
                }
                let ts = seq as i64 * 100 + i as i64;
                record(&resource, &attrs, ts, &format!("seg {seq} row {i}"))
            })
            .collect()
    }

    /// The exact stamp a correct writer produces for `values` on [`CODE`].
    fn code_stamp(values: &[Option<i64>]) -> ravel_types::declared_stats::DeclaredColumnStat {
        use ravel_types::declared_stats::{
            DeclaredColumnStat, DeclaredStatType, DeclaredStatValue,
        };
        let present: Vec<i64> = values.iter().flatten().copied().collect();
        DeclaredColumnStat::new(
            CODE,
            DeclaredStatType::I64,
            present.iter().min().map(|v| DeclaredStatValue::I64(*v)),
            present.iter().max().map(|v| DeclaredStatValue::I64(*v)),
            (values.len() - present.len()) as u64,
        )
        .expect("valid stamp")
    }

    /// `seg` carrying `stamps` the way resolution delivers them: through the
    /// commit-record carrier read, whose row-count clauses bind against the
    /// segment's own `sample_count`.
    fn with_stamps(
        seg: SegmentRef,
        stamps: &[ravel_types::declared_stats::DeclaredColumnStat],
    ) -> SegmentRef {
        let mut rec = ravel_proto::commit::v1::CommitRecord {
            sample_count: seg.sample_count,
            ..Default::default()
        };
        ravel_commit::declared_stats::stamp_commit_record(&mut rec, stamps);
        let validated = ravel_commit::declared_stats::read_commit_record(&rec);
        assert_eq!(
            validated.covered().len(),
            stamps.len(),
            "test setup: every stamp must pass the carrier read"
        );
        SegmentRef {
            declared_column_stats: ravel_catalog::DeclaredColumnStats::from_validated(&validated),
            ..seg
        }
    }

    /// A `.cstat` entry on [`CODE`] claiming `min`/`max` over `non_null` of
    /// `rows` rows.
    fn code_cstat(
        rows: u64,
        non_null: u64,
        min: Option<i64>,
        max: Option<i64>,
    ) -> ravel_proto::catalog::v1::ColumnStat {
        use ravel_proto::catalog::v1::column_value::Kind;
        let value = |v: i64| ravel_proto::catalog::v1::ColumnValue {
            kind: Some(Kind::I64(v)),
        };
        ravel_proto::catalog::v1::ColumnStat {
            name: CODE.to_string(),
            declared_type: 2, // ravel.sys.v1.TypedAttrColumnType::I64
            non_null_count: non_null,
            null_count: rows - non_null,
            min: min.map(value),
            max: max.map(value),
            dictionary_present: false,
            dictionary: Vec::new(),
            sum: None,
        }
    }

    /// The exact `.cstat` entry for `values`.
    fn exact_cstat(values: &[Option<i64>]) -> ravel_proto::catalog::v1::ColumnStat {
        let present: Vec<i64> = values.iter().flatten().copied().collect();
        code_cstat(
            values.len() as u64,
            present.len() as u64,
            present.iter().min().copied(),
            present.iter().max().copied(),
        )
    }

    /// Loaded column statistics carrying `entries`, keyed by content hash the
    /// way a v3 `.cstat` load keys them.
    fn loaded_cstats(
        entries: Vec<(&SegmentRef, ravel_proto::catalog::v1::ColumnStat)>,
    ) -> Arc<LoadedColumnStats> {
        let by_content_hash = entries
            .into_iter()
            .map(|(seg, stat)| {
                (
                    seg.content_hash,
                    ravel_proto::catalog::v1::ColumnStatsSegment {
                        ingest_hour_bucket: seg.ingest_hour_bucket,
                        shard: seg.shard,
                        writer_id: seg.writer_id.as_bytes().to_vec(),
                        writer_epoch: seg.writer_epoch,
                        writer_seq: seg.writer_seq,
                        columns: vec![stat],
                    },
                )
            })
            .collect();
        Arc::new(LoadedColumnStats::from_maps(
            std::collections::HashMap::new(),
            by_content_hash,
        ))
    }

    /// Write `values` as one real RLOG object at `key` and return its unstamped
    /// L0 `SegmentRef`, with a content hash and writer sequence of its own so a
    /// `.cstat` entry joins to exactly this segment.
    async fn write_code_segment(
        store: &dyn ObjectStoreBackend,
        key: &str,
        seq: u64,
        values: &[Option<i64>],
    ) -> SegmentRef {
        write_records_segment(store, key, seq, &code_records(seq, values)).await
    }

    /// [`write_code_segment`] for any `records`.
    async fn write_records_segment(
        store: &dyn ObjectStoreBackend,
        key: &str,
        seq: u64,
        records: &[LogRecord],
    ) -> SegmentRef {
        let mut w = RlogWriter::new(RlogConfig::default(), identity());
        for r in records {
            w.push(r.clone()).expect("push");
        }
        let bytes = w.finish().expect("finish");
        let content_hash = *blake3::hash(&bytes).as_bytes();
        let size = bytes.len() as u64;
        store
            .put(key, bytes::Bytes::from(bytes), PutOptions::default())
            .await
            .expect("put object");
        SegmentRef {
            data_object_key: key.to_string(),
            object_size: size,
            min_event_ts_ns: records.iter().map(|r| r.ts_ns).min().expect("nonempty"),
            max_event_ts_ns: records.iter().map(|r| r.ts_ns).max().expect("nonempty"),
            ingest_hour_bucket: 0,
            sample_count: records.len() as u64,
            series_count: 0,
            shard: 0,
            content_hash,
            writer_id: Uuid::from_u128(1),
            writer_epoch: 1,
            writer_seq: seq,
            created_unix_ns: 0,
            level: SegmentLevel::L0,
            segment_format_version: u32::from(ravel_logseg::footer::VERSION),
            declared_column_stats: Default::default(),
        }
    }

    /// What one statistics-pruning run returned and fetched.
    struct PruneRun {
        rows: BTreeSet<(i64, String)>,
        /// The scan's `segments_pruned_by_stats`, or `None` when the optimizer
        /// folded the filter to a constant `false` and planned no scan at all.
        scan_pruned_by_stats: Option<usize>,
        store: Arc<KeyCountingStore>,
    }

    impl PruneRun {
        fn pruned_by_stats(&self) -> usize {
            self.scan_pruned_by_stats
                .expect("the plan carries a LogsScanExec")
        }
    }

    /// Run `sql` through the production session over `segments` stored in
    /// `inner`, with statistics pruning on or off, counting GETs per key.
    async fn run_pruned(
        inner: &Arc<dyn ObjectStoreBackend>,
        segments: Vec<SegmentRef>,
        column_stats: Option<Arc<LoadedColumnStats>>,
        stats_pruning: bool,
        sql: &str,
    ) -> PruneRun {
        run_pruned_with(
            code_declared(),
            inner,
            segments,
            column_stats,
            stats_pruning,
            sql,
        )
        .await
    }

    /// [`run_pruned`] with `declared` as the declared columns.
    async fn run_pruned_with(
        declared: Vec<DeclaredColumn>,
        inner: &Arc<dyn ObjectStoreBackend>,
        segments: Vec<SegmentRef>,
        column_stats: Option<Arc<LoadedColumnStats>>,
        stats_pruning: bool,
        sql: &str,
    ) -> PruneRun {
        let store = KeyCountingStore::new(Arc::clone(inner));
        let backend: Arc<dyn ObjectStoreBackend> = Arc::clone(&store) as _;
        let provider = LogsTableProvider::new(
            Snapshot {
                segments,
                segments_pruned: 0,
                pending_erasure: Vec::new(),
            },
            TenantHash([7u8; 16]),
            LogSegmentFetcher::new(backend),
            PhaseAccounting::pooled_over(&QueryAccounting::new()),
        )
        .with_declared_columns(declared)
        .with_column_stats(column_stats)
        .with_stats_pruning(stats_pruning);
        let ctx = logs_session(provider).expect("session");
        let plan = ctx
            .sql(sql)
            .await
            .expect("plan")
            .create_physical_plan()
            .await
            .expect("physical plan");
        let batches = datafusion::physical_plan::collect(Arc::clone(&plan), ctx.task_ctx())
            .await
            .expect("collect");
        let scan_pruned_by_stats = find_logs_scan(&plan).map(|scan| {
            scan.metrics()
                .expect("the scan publishes metrics")
                .sum_by_name("segments_pruned_by_stats")
                .expect("segments_pruned_by_stats is registered")
                .as_usize()
        });
        PruneRun {
            rows: rows(&batches),
            scan_pruned_by_stats,
            store,
        }
    }

    /// The row a test expects: `(ts, body)` for row `i` of segment `seq`.
    fn code_row(seq: u64, i: usize) -> (i64, String) {
        (seq as i64 * 100 + i as i64, format!("seg {seq} row {i}"))
    }

    /// Write `values` as a real RLOG object plus its commit record, stamped
    /// with its exact [`CODE`] statistics when `stamped`, so `SqlExecutor`'s
    /// own catalog resolve delivers the segment and its stamp.
    async fn publish_code_segment(
        store: &dyn ObjectStoreBackend,
        tenant: &ravel_types::TenantId,
        seq: u64,
        values: &[Option<i64>],
        stamped: bool,
    ) -> String {
        let stamps = if stamped {
            vec![code_stamp(values)]
        } else {
            Vec::new()
        };
        publish_records(store, tenant, seq, &code_records(seq, values), &stamps).await
    }

    /// Write `records` as a real RLOG object plus its commit record carrying
    /// `stamps`, and return the object's data key.
    async fn publish_records(
        store: &dyn ObjectStoreBackend,
        tenant: &ravel_types::TenantId,
        seq: u64,
        records: &[LogRecord],
        stamps: &[ravel_types::declared_stats::DeclaredColumnStat],
    ) -> String {
        use ravel_commit::publish::RetryPolicy;
        use ravel_commit::record::NewCommitRecord;
        use ravel_commit::{keys, publish, record};
        let writer_id = Uuid::from_u128(0x2121);
        let mut w = RlogWriter::new(
            RlogConfig::default(),
            ObjectIdentity {
                tenant_hash: tenant.hash().0,
                shard: 0,
                writer_id: *writer_id.as_bytes(),
                writer_epoch: 1,
                writer_seq: seq,
            },
        );
        for r in records {
            w.push(r.clone()).expect("push");
        }
        let bytes = w.finish().expect("finish");
        let mut rec = record::build(NewCommitRecord {
            tenant_hash: tenant.hash(),
            signal: ravel_types::Signal::Logs,
            shard: 0,
            writer_id,
            writer_epoch: 1,
            writer_seq: seq,
            object_size: bytes.len() as u64,
            content_hash: *blake3::hash(&bytes).as_bytes(),
            sample_count: records.len() as u64,
            series_count: 1,
            min_event_ts_ns: records.iter().map(|r| r.ts_ns).min().expect("nonempty"),
            max_event_ts_ns: records.iter().map(|r| r.ts_ns).max().expect("nonempty"),
            min_ingest_ts_ns: 0,
            max_ingest_ts_ns: 0,
            segment_format_version: u32::from(ravel_logseg::footer::VERSION),
            created_unix_ns: 10,
            ingest_hour_bucket: 0,
        })
        .expect("commit record");
        if !stamps.is_empty() {
            ravel_commit::declared_stats::stamp_commit_record(&mut rec, stamps);
        }
        let data_key = keys::reconstruct_data_key(&rec).expect("data key");
        store
            .put(&data_key, bytes::Bytes::from(bytes), PutOptions::default())
            .await
            .expect("put object");
        publish::publish(store, &rec, &RetryPolicy::default())
            .await
            .expect("publish");
        data_key
    }

    /// Run `sql` through `SqlExecutor::execute`, the funnel the SQL endpoint
    /// uses (catalog resolve, the `.cstat` load decision, then this provider's
    /// `scan`), with [`code_declared`] as the declared columns.
    async fn execute_code_sql(
        backend: &Arc<dyn ObjectStoreBackend>,
        tenant: &ravel_types::TenantId,
        sql: &str,
        now_ns: i64,
    ) -> crate::executor::SqlOutcome {
        let catalog = Arc::new(
            ravel_catalog::Catalog::new(
                Arc::clone(backend),
                ravel_catalog::CatalogConfig::default(),
            )
            .expect("catalog"),
        );
        let executor = crate::executor::SqlExecutor::new(
            catalog,
            ravel_query::SegmentFetcher::new(Arc::clone(backend)),
            LogSegmentFetcher::new(Arc::clone(backend)),
            crate::spans_fetcher::SpanSegmentFetcher::new(Arc::clone(backend)),
            SqlConfig::default(),
            1 << 30,
        )
        .with_declared_column_source(Arc::new(
            crate::declared::StaticDeclaredColumns::new(code_declared()),
        ));
        executor
            .execute(
                tenant.hash(),
                &crate::executor::SqlRequest {
                    sql: sql.to_string(),
                    window: ravel_types::TimeRange {
                        start_ns: 0,
                        end_ns: now_ns,
                    },
                    window_defaulted: false,
                    min_tokens: Vec::new(),
                    now_ns,
                    deadline: std::time::Duration::from_secs(30),
                    row_window: false,
                    max_rows: None,
                    budgets: None,
                },
            )
            .await
            .expect("execute")
    }

    /// The acceptance test for ADR-2121 D1, through `SqlExecutor::execute`,
    /// the funnel the SQL endpoint uses (catalog resolve, then this provider's
    /// `scan`).
    ///
    /// Five segments, every one resolved from a real commit record. Three are
    /// stamped with `code` ranges disjoint from `code = 201` (`[100, 102]`,
    /// `[300, 302]`, and one whose `code` is NULL in every row, which the stamp
    /// proves with `null_count == sample_count`). One stamped `[200, 202]`
    /// holds a match. The fifth also holds a `201` but carries no stamp, so its
    /// column is declined and it must be read.
    ///
    /// Flipped assertions: making `prune_segments_by_stats` return its input
    /// unchanged (skips nothing) fails the zero-GET assertion on the
    /// `[100, 102]` object and the count (`0 != 3`). Making `arm_excludes`
    /// answer `true` for a declined column (`let Some(coverage) = .. else {
    /// return true }`) skips the unstamped segment and fails the row assertion,
    /// which loses its `201`, and the count (`4 != 3`).
    #[tokio::test]
    async fn a_segment_whose_stats_exclude_the_predicate_is_never_fetched() {
        const NOW_NS: i64 = 4 * 3_600_000_000_000;
        let memory: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = ravel_types::TenantId::new("stats-prune-acceptance".to_string());
        let low = publish_code_segment(
            memory.as_ref(),
            &tenant,
            1,
            &[Some(100), Some(101), Some(102)],
            true,
        )
        .await;
        let hit = publish_code_segment(
            memory.as_ref(),
            &tenant,
            2,
            &[Some(200), Some(201), Some(202)],
            true,
        )
        .await;
        let high = publish_code_segment(
            memory.as_ref(),
            &tenant,
            3,
            &[Some(300), Some(301), Some(302)],
            true,
        )
        .await;
        let all_null =
            publish_code_segment(memory.as_ref(), &tenant, 4, &[None, None, None], true).await;
        let unstamped = publish_code_segment(
            memory.as_ref(),
            &tenant,
            5,
            &[Some(150), Some(201), Some(250)],
            false,
        )
        .await;

        let store = KeyCountingStore::new(Arc::clone(&memory));
        let backend: Arc<dyn ObjectStoreBackend> = Arc::clone(&store) as _;
        let outcome = execute_code_sql(
            &backend,
            &tenant,
            "SELECT ts, body FROM logs WHERE code = 201",
            NOW_NS,
        )
        .await;

        assert_eq!(
            rows(outcome.output.batches()),
            BTreeSet::from([code_row(2, 1), code_row(5, 1)]),
            "exactly the two code = 201 rows, one of them in the unstamped segment"
        );
        assert_eq!(outcome.stats.segments, 5, "the resolve sees every segment");
        for (name, key) in [("low", &low), ("high", &high), ("all-NULL", &all_null)] {
            assert_eq!(
                store.gets_of(key),
                0,
                "the {name} segment's stats exclude code = 201, so its object is never fetched"
            );
        }
        for (name, key) in [("matching", &hit), ("unstamped", &unstamped)] {
            assert!(
                store.gets_of(key) > 0,
                "the {name} segment must still be read"
            );
        }
        assert_eq!(
            outcome.stats.segments_pruned_by_stats, 3,
            "segments_pruned_by_stats counts the three excluded segments"
        );
    }

    /// A `.cstat` entry alone never skips a segment (ADR-2121 D1). The fold
    /// builds `.cstat` from the record-level cells only, while SQL returns the
    /// merged value, so a row whose `code` lives only in its resource
    /// attributes is outside the entry's `[min, max]`.
    ///
    /// One unstamped segment: five rows carry `code` 1..=5 on the record, three
    /// carry `code = 100` only in the resource attributes. A real fold builds
    /// its `.cstat` entry, asserted to claim `[1, 5]` with the three resource
    /// rows counted NULL. The loaded entry is handed to the provider directly,
    /// beside the resolved segment, so it is there to skip on whatever
    /// `SqlExecutor`'s load gate decides; `code = 100` reaches the scan as a
    /// `[100, 100]` arm disjoint from the entry.
    ///
    /// Flipped assertions: letting `arm_excludes` fall back to the entry when
    /// there is no stamp (`stamp_coverage(..)` to
    /// `stamp_coverage(..).or_else(|| cstat_coverage(..))`) skips the segment
    /// on its `.cstat` entry and fails the result assertion (no rows where the
    /// three `code = 100` rows are expected). The assertion before the run pins
    /// that the entry joins to the resolved segment through the same
    /// `segment_column_stats` and `cstat_coverage` the prune reads, so the
    /// flip has an entry to skip on.
    #[tokio::test]
    async fn a_cstat_entry_alone_never_skips_a_segment_with_resource_level_matches() {
        const NOW_NS: i64 = 4 * 3_600_000_000_000;
        let memory: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = ravel_types::TenantId::new("stats-prune-cstat-only".to_string());
        let config = ravel_catalog::TenantConfig {
            typed_attr_columns: Some(
                code_declared()
                    .iter()
                    .map(|d| ravel_catalog::DeclaredTypedColumn {
                        key: d.key.clone(),
                        ty: ravel_catalog::DeclaredColumnType::I64,
                    })
                    .collect(),
            ),
            ..ravel_catalog::TenantConfig::new(ravel_catalog::TenantLifecycleState::Active)
        };
        ravel_catalog::set_tenant_config(memory.as_ref(), &tenant.hash(), &config, 1)
            .await
            .expect("tenant config");

        let plain = vec![("service.name".to_string(), s("api"))];
        let with_code = vec![
            ("service.name".to_string(), s("api")),
            (CODE.to_string(), AttrValue::I64(100)),
        ];
        let records: Vec<LogRecord> = (0..8usize)
            .map(|i| {
                let mut attrs = vec![(OTHER.to_string(), AttrValue::I64(1))];
                let resource = if i < 5 {
                    attrs.push((CODE.to_string(), AttrValue::I64(i as i64 + 1)));
                    &plain
                } else {
                    &with_code
                };
                let (ts, body) = code_row(1, i);
                record(resource, &attrs, ts, &body)
            })
            .collect();
        let key = publish_records(memory.as_ref(), &tenant, 1, &records, &[]).await;

        let catalog = ravel_catalog::Catalog::new(
            Arc::clone(&memory),
            ravel_catalog::CatalogConfig::default(),
        )
        .expect("catalog");
        let report = catalog
            .fold(
                &tenant.hash(),
                ravel_types::Signal::Logs,
                Uuid::from_u128(0x2151),
                NOW_NS,
                &[],
                None,
            )
            .await
            .expect("fold");
        assert_eq!(
            report.column_stats_part_objects_built, 1,
            "the fold builds one .cstat object"
        );
        let loaded = catalog
            .load_column_stats(
                &tenant.hash(),
                ravel_types::Signal::Logs,
                ravel_types::TimeRange {
                    start_ns: 0,
                    end_ns: NOW_NS,
                },
                NOW_NS,
                &ravel_catalog::ColumnStatsRequest::summary_only(),
                &QueryAccounting::new(),
            )
            .await
            .expect("load .cstat")
            .expect("a .cstat object is present");
        let entries: Vec<_> = loaded
            .content_hash_segments()
            .flat_map(|(_, seg)| seg.columns.iter().filter(|c| c.name == CODE))
            .collect();
        assert_eq!(entries.len(), 1, "one .cstat entry for code");
        let code_value = |v: i64| ravel_proto::catalog::v1::ColumnValue {
            kind: Some(ravel_proto::catalog::v1::column_value::Kind::I64(v)),
        };
        assert_eq!(
            (
                entries[0].min.clone(),
                entries[0].max.clone(),
                entries[0].null_count
            ),
            (Some(code_value(1)), Some(code_value(5)), 3),
            "the .cstat entry tallies the record cells only"
        );

        let snapshot = catalog
            .resolve(
                &tenant.hash(),
                ravel_types::Signal::Logs,
                ravel_types::TimeRange {
                    start_ns: 0,
                    end_ns: NOW_NS,
                },
                &[],
                NOW_NS,
            )
            .await
            .expect("resolve");
        assert_eq!(snapshot.segments.len(), 1, "one resolved segment");
        let entry = crate::logs_scan::cstat_coverage(
            &code_declared()[0],
            &snapshot.segments[0],
            crate::logs_scan::segment_column_stats(Some(&loaded), &snapshot.segments[0]),
        )
        .expect("the .cstat entry joins to the resolved segment");
        assert_eq!(
            (entry.min, entry.max),
            (
                Some(datafusion::scalar::ScalarValue::Int64(Some(1))),
                Some(datafusion::scalar::ScalarValue::Int64(Some(5)))
            ),
            "the joined entry is the one whose [1, 5] excludes code = 100"
        );
        let run = run_pruned(
            &memory,
            snapshot.segments,
            Some(loaded),
            true,
            "SELECT ts, body FROM logs WHERE code = 100",
        )
        .await;
        let want: BTreeSet<(i64, String)> = (5..8usize).map(|i| code_row(1, i)).collect();
        assert_eq!(
            run.rows, want,
            "the three resource-level code = 100 rows are returned"
        );
        assert_eq!(
            run.scan_pruned_by_stats,
            Some(0),
            "the .cstat entry alone must not skip the segment"
        );
        assert!(run.store.gets_of(&key) > 0, "the segment is read");
    }

    /// Publish and fold the resource-level fixture of
    /// [`a_cstat_entry_alone_never_skips_a_segment_with_resource_level_matches`]
    /// as one segment: `code` 1..=5 on five records, and `code = 100` only in
    /// the resource attributes of three more. The fold's `.cstat` entry claims
    /// `[1, 5]` with three NULLs, while SQL reads `[1, 100]` with none. With
    /// `stamped` the commit record carries the stamp a correct writer folds
    /// from the merged value. Returns the segment's data key.
    async fn publish_resource_code_segment(
        memory: &Arc<dyn ObjectStoreBackend>,
        tenant: &ravel_types::TenantId,
        now_ns: i64,
        stamped: bool,
    ) -> String {
        let config = ravel_catalog::TenantConfig {
            typed_attr_columns: Some(
                code_declared()
                    .iter()
                    .map(|d| ravel_catalog::DeclaredTypedColumn {
                        key: d.key.clone(),
                        ty: ravel_catalog::DeclaredColumnType::I64,
                    })
                    .collect(),
            ),
            ..ravel_catalog::TenantConfig::new(ravel_catalog::TenantLifecycleState::Active)
        };
        ravel_catalog::set_tenant_config(memory.as_ref(), &tenant.hash(), &config, 1)
            .await
            .expect("tenant config");

        let plain = vec![("service.name".to_string(), s("api"))];
        let with_code = vec![
            ("service.name".to_string(), s("api")),
            (CODE.to_string(), AttrValue::I64(100)),
        ];
        let records: Vec<LogRecord> = (0..8usize)
            .map(|i| {
                let mut attrs = vec![(OTHER.to_string(), AttrValue::I64(1))];
                let resource = if i < 5 {
                    attrs.push((CODE.to_string(), AttrValue::I64(i as i64 + 1)));
                    &plain
                } else {
                    &with_code
                };
                let (ts, body) = code_row(1, i);
                record(resource, &attrs, ts, &body)
            })
            .collect();
        let merged: Vec<Option<i64>> = (0..8i64)
            .map(|i| Some(if i < 5 { i + 1 } else { 100 }))
            .collect();
        let stamps = if stamped {
            vec![code_stamp(&merged)]
        } else {
            Vec::new()
        };
        let key = publish_records(memory.as_ref(), tenant, 1, &records, &stamps).await;

        let catalog = ravel_catalog::Catalog::new(
            Arc::clone(memory),
            ravel_catalog::CatalogConfig::default(),
        )
        .expect("catalog");
        let report = catalog
            .fold(
                &tenant.hash(),
                ravel_types::Signal::Logs,
                Uuid::from_u128(0x2159),
                now_ns,
                &[],
                None,
            )
            .await
            .expect("fold");
        assert_eq!(
            report.column_stats_part_objects_built, 1,
            "the fold builds one .cstat object"
        );
        key
    }

    /// Every statement shape an exact-statistics path can answer for `code`,
    /// with its exact result over the merged values 1, 2, 3, 4, 5, 100, 100,
    /// 100. From the `.cstat` entry alone the first would read `1 | 5`, the
    /// third `15`, the fourth `4`, and the fifth would carry no `100` group.
    const RESOURCE_CODE_STATEMENTS: [(&str, &str); 5] = [
        (
            "SELECT MIN(code) AS lo, MAX(code) AS hi FROM logs",
            "\
+----+-----+
| lo | hi  |
+----+-----+
| 1  | 100 |
+----+-----+",
        ),
        (
            "SELECT COUNT(code) AS n FROM logs",
            "\
+---+
| n |
+---+
| 8 |
+---+",
        ),
        (
            "SELECT SUM(code) AS total FROM logs",
            "\
+-------+
| total |
+-------+
| 315   |
+-------+",
        ),
        (
            "SELECT COUNT(*) AS n FROM logs WHERE code <> 3",
            "\
+---+
| n |
+---+
| 7 |
+---+",
        ),
        (
            "SELECT code, COUNT(*) AS n FROM logs GROUP BY code ORDER BY code",
            "\
+------+---+
| code | n |
+------+---+
| 1    | 1 |
| 2    | 1 |
| 3    | 1 |
| 4    | 1 |
| 5    | 1 |
| 100  | 3 |
+------+---+",
        ),
    ];

    /// How many leading statements of [`RESOURCE_CODE_STATEMENTS`]
    /// (`MIN`/`MAX` and `COUNT(code)`) `SqlExecutor`'s load gate does not load
    /// the `.cstat` for: the stamp answers them and no `.cstat` reader takes
    /// them.
    const STAMP_ANSWERED_STATEMENTS: usize = 2;

    /// One statement of [`RESOURCE_CODE_STATEMENTS`] as `SqlExecutor::execute`
    /// ran it: the formatted result, whether the `.cstat` object was fetched,
    /// and whether the segment's data object was.
    #[derive(Debug, PartialEq)]
    struct StatementRun {
        sql: &'static str,
        result: String,
        cstat_loaded: bool,
        segment_read: bool,
    }

    /// Run every statement of [`RESOURCE_CODE_STATEMENTS`] over `memory`, each
    /// through its own GET-counting store.
    async fn run_resource_code_statements(
        memory: &Arc<dyn ObjectStoreBackend>,
        tenant: &ravel_types::TenantId,
        data_key: &str,
        now_ns: i64,
    ) -> Vec<StatementRun> {
        let mut runs = Vec::new();
        for (sql, _) in RESOURCE_CODE_STATEMENTS {
            let store = KeyCountingStore::new(Arc::clone(memory));
            let backend: Arc<dyn ObjectStoreBackend> = Arc::clone(&store) as _;
            let outcome = execute_code_sql(&backend, tenant, sql, now_ns).await;
            let result =
                datafusion::arrow::util::pretty::pretty_format_batches(outcome.output.batches())
                    .expect("format")
                    .to_string();
            runs.push(StatementRun {
                sql,
                result,
                cstat_loaded: store.gets_with_suffix(".cstat") > 0,
                segment_read: store.gets_of(data_key) > 0,
            });
        }
        runs
    }

    /// A segment covered by a `.cstat` entry and no stamp answers no
    /// statistic of a declared column from that entry: the entry tallies the
    /// record-level cells only, so it misses the three rows whose `code`
    /// comes from the resource. Every statement reads the segment and returns
    /// the exact answer, with the `.cstat` object loaded for every statement
    /// but `MIN`/`MAX` and `COUNT(code)`.
    ///
    /// Flipped assertions: calling `reconciled_column_stat`
    /// in place of `merged_view_entry` makes the SUM `15`, the not-equal count
    /// `4`, and the GROUP BY a NULL group of 3 in place of the `100` group,
    /// each without reading the segment.
    #[tokio::test]
    async fn a_cstat_entry_without_a_stamp_answers_no_declared_statistic() {
        const NOW_NS: i64 = 4 * 3_600_000_000_000;
        let memory: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = ravel_types::TenantId::new("cstat-no-stamp".to_string());
        let key = publish_resource_code_segment(&memory, &tenant, NOW_NS, false).await;

        let got = run_resource_code_statements(&memory, &tenant, &key, NOW_NS).await;
        let want: Vec<StatementRun> = RESOURCE_CODE_STATEMENTS
            .iter()
            .enumerate()
            .map(|(i, (sql, result))| StatementRun {
                sql,
                result: result.to_string(),
                cstat_loaded: i >= STAMP_ANSWERED_STATEMENTS,
                segment_read: true,
            })
            .collect();
        assert_eq!(got, want);
    }

    /// The same segment with a stamp: the stamp answers MIN, MAX and
    /// `COUNT(code)` with no data GET and no `.cstat` GET, and the shapes only
    /// the entry's dictionary or sum can answer load the entry and read the
    /// segment, since the stamp does not match the entry. The difference is
    /// the expected one between a record-level entry and the merged view, so
    /// it is not treated as a carrier conflict and does not decline the stamp.
    ///
    /// Flipped assertions: loading the `.cstat` for MIN/MAX (the gate's
    /// former MIN/MAX arm) fails `cstat_loaded` for the first statement;
    /// dropping the
    /// `agrees_with` check from `merged_view_entry` makes the SUM `15`, the
    /// not-equal count `4`, and the GROUP BY a NULL group of 3.
    #[tokio::test]
    async fn a_stamp_answers_over_a_record_level_cstat_entry() {
        const NOW_NS: i64 = 4 * 3_600_000_000_000;
        let memory: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = ravel_types::TenantId::new("cstat-and-stamp".to_string());
        let key = publish_resource_code_segment(&memory, &tenant, NOW_NS, true).await;

        let got = run_resource_code_statements(&memory, &tenant, &key, NOW_NS).await;
        // MIN/MAX and COUNT(code) come from the stamp; the rest read.
        let want: Vec<StatementRun> = RESOURCE_CODE_STATEMENTS
            .iter()
            .enumerate()
            .map(|(i, (sql, result))| StatementRun {
                sql,
                result: result.to_string(),
                cstat_loaded: i >= STAMP_ANSWERED_STATEMENTS,
                segment_read: i >= 2,
            })
            .collect();
        assert_eq!(got, want);
    }

    /// Issue #3244: a load that did not request `code`'s dictionary carries
    /// the column's summary with its dictionary cleared, and the not-equal
    /// count declines on it rather than reading the empty dictionary: the
    /// statement scans the segment and returns the exact count. The same
    /// segment with the dictionary requested is answered from the statistics
    /// with no data GET, which shows the decline is the dictionary's absence.
    ///
    /// FLIP: drop both the `dictionary_loaded` check and the `dict_total !=
    /// non_null_count` check from `LogsScanExec::declared_not_equal_count`;
    /// the summary-only run then answers 5 from an emptied dictionary instead
    /// of 3 and fails the exact-count assertion. The
    /// `dictionary_loaded` check alone is not enough to flip: with it removed
    /// the existing `dict_total` check still declines, since an emptied
    /// dictionary sums to 0 against a non-zero `non_null_count`.
    #[tokio::test]
    async fn a_not_equal_count_declines_without_its_dictionary_and_scans() {
        const NOW_NS: i64 = 4 * 3_600_000_000_000;
        const SQL: &str = "SELECT COUNT(*) AS n FROM logs WHERE code <> 3";
        let memory: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let tenant = ravel_types::TenantId::new("cstat-no-dictionary".to_string());
        let config = ravel_catalog::TenantConfig {
            typed_attr_columns: Some(
                code_declared()
                    .iter()
                    .map(|d| ravel_catalog::DeclaredTypedColumn {
                        key: d.key.clone(),
                        ty: ravel_catalog::DeclaredColumnType::I64,
                    })
                    .collect(),
            ),
            ..ravel_catalog::TenantConfig::new(ravel_catalog::TenantLifecycleState::Active)
        };
        ravel_catalog::set_tenant_config(memory.as_ref(), &tenant.hash(), &config, 1)
            .await
            .expect("tenant config");
        let values = [Some(1), Some(2), Some(3), Some(3), Some(5)];
        let key = publish_code_segment(memory.as_ref(), &tenant, 1, &values, true).await;

        let catalog = ravel_catalog::Catalog::new(
            Arc::clone(&memory),
            ravel_catalog::CatalogConfig::default(),
        )
        .expect("catalog");
        let report = catalog
            .fold(
                &tenant.hash(),
                ravel_types::Signal::Logs,
                Uuid::from_u128(0x3244),
                NOW_NS,
                &[],
                None,
            )
            .await
            .expect("fold");
        assert_eq!(report.column_stats_part_objects_built, 1);
        let window = ravel_types::TimeRange {
            start_ns: 0,
            end_ns: NOW_NS,
        };
        let load = |request: ravel_catalog::ColumnStatsRequest| {
            let catalog = &catalog;
            let tenant = &tenant;
            async move {
                catalog
                    .load_column_stats(
                        &tenant.hash(),
                        ravel_types::Signal::Logs,
                        window,
                        NOW_NS,
                        &request,
                        &QueryAccounting::new(),
                    )
                    .await
                    .expect("load .cstat")
                    .expect("a .cstat object is present")
            }
        };
        let summary = load(ravel_catalog::ColumnStatsRequest::summary_only()).await;
        let with_code =
            load(ravel_catalog::ColumnStatsRequest::summary_only().with_dictionary(CODE)).await;
        assert!(!summary.dictionary_loaded(CODE));
        assert!(with_code.dictionary_loaded(CODE));
        let snapshot = catalog
            .resolve(
                &tenant.hash(),
                ravel_types::Signal::Logs,
                window,
                &[],
                NOW_NS,
            )
            .await
            .expect("resolve");
        assert_eq!(snapshot.segments.len(), 1, "one resolved segment");

        let count = |stats: Arc<LoadedColumnStats>| {
            let memory = &memory;
            let segments = snapshot.segments.clone();
            async move {
                let store = KeyCountingStore::new(Arc::clone(memory));
                let backend: Arc<dyn ObjectStoreBackend> = Arc::clone(&store) as _;
                let provider = LogsTableProvider::new(
                    Snapshot {
                        segments,
                        segments_pruned: 0,
                        pending_erasure: Vec::new(),
                    },
                    TenantHash([7u8; 16]),
                    LogSegmentFetcher::new(backend),
                    PhaseAccounting::pooled_over(&QueryAccounting::new()),
                )
                .with_declared_columns(code_declared())
                .with_column_stats(Some(stats));
                let ctx = logs_session(provider).expect("session");
                let batches = ctx
                    .sql(SQL)
                    .await
                    .expect("plan")
                    .collect()
                    .await
                    .expect("collect");
                let result = datafusion::arrow::util::pretty::pretty_format_batches(&batches)
                    .expect("format")
                    .to_string();
                (result, store)
            }
        };
        let want = "\
+---+
| n |
+---+
| 3 |
+---+";

        let (answered, answered_store) = count(with_code).await;
        assert_eq!(answered, want);
        assert_eq!(
            answered_store.gets_of(&key),
            0,
            "with the dictionary loaded the count is answered from statistics"
        );

        let (declined, declined_store) = count(summary).await;
        assert_eq!(declined, want, "the scan returns the exact count");
        assert!(
            declined_store.gets_of(&key) > 0,
            "without the dictionary the count declines and the segment is read"
        );
    }

    /// Only a stamp that no `.cstat` entry contradicts skips a segment by
    /// `code`'s arm. A stamp with a disagreeing `.cstat` entry, no carrier at
    /// all, and an exact `.cstat` entry with no stamp each leave the segment
    /// read, although the stamp alone, or the `.cstat` alone, would exclude
    /// `code = 500`. A segment with only an exact stamp is skipped, which shows
    /// the arm excludes in this test.
    ///
    /// Flipped assertions: ignoring a disagreement (the `cstat_coverage(..)
    /// .is_some_and(..)` check in `arm_excludes` to `false`) skips the
    /// conflicting segment on its stamp, and the same fallback to the entry
    /// when there is no stamp skips the `.cstat`-only segment; each fails the
    /// count (`2 != 1`).
    #[tokio::test]
    async fn only_an_uncontradicted_stamp_skips_a_segment() {
        let memory: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let values = [Some(200), Some(201), Some(202)];
        let conflict = write_code_segment(memory.as_ref(), "conflict", 1, &values).await;
        let conflict = with_stamps(conflict, &[code_stamp(&values)]);
        let uncovered = write_code_segment(memory.as_ref(), "uncovered", 2, &values).await;
        let cstat_only = write_code_segment(memory.as_ref(), "cstat-only", 3, &values).await;
        let stamped = write_code_segment(memory.as_ref(), "stamped", 4, &values).await;
        let stamped = with_stamps(stamped, &[code_stamp(&values)]);
        // The `.cstat` claims [100, 102] for an object holding [200, 202]:
        // valid on its own, and in disagreement with the exact stamp.
        let stats = loaded_cstats(vec![
            (&conflict, code_cstat(3, 3, Some(100), Some(102))),
            (&cstat_only, exact_cstat(&values)),
        ]);

        let run = run_pruned(
            &memory,
            vec![conflict, uncovered, cstat_only, stamped],
            Some(stats),
            true,
            "SELECT ts, body FROM logs WHERE code = 500",
        )
        .await;
        assert!(run.rows.is_empty(), "no row holds code = 500");
        assert_eq!(
            run.pruned_by_stats(),
            1,
            "only the segment with an uncontradicted stamp is skipped"
        );
        assert!(
            run.store.gets_of("conflict") > 0,
            "a .cstat entry that disagrees with the stamp declines the column"
        );
        assert!(
            run.store.gets_of("uncovered") > 0,
            "a segment with no stamp and no .cstat entry is read"
        );
        assert!(
            run.store.gets_of("cstat-only") > 0,
            "a .cstat entry alone never skips a segment"
        );
        assert_eq!(run.store.gets_of("stamped"), 0);
    }

    /// Fixed stamped segments and arms, each with the verdict and rows the D1
    /// rule gives, so the mutations below fail deterministically instead of
    /// when the property test happens to draw the right case.
    ///
    /// Flipped assertions:
    /// - an unsigned compare of the arm and segment bounds' bit patterns
    ///   (`q < seg_min` as `(q as u64) < (seg_min as u64)`, the same on the
    ///   other side) orders every negative value above every positive one, and
    ///   skips `IN (-1, 6)` over `[-3, 10]`, `code < 5` over `[-10, -7]` and
    ///   `code > -5` over `[3, 10]`, each of which holds a match;
    /// - skipping only when EVERY arm is disjoint (`.any(` to `.all(` over the
    ///   arms in `prune_segments_by_stats`) keeps `code >= 0 AND code = 50`
    ///   and `other = 1 AND code = 50` over `[0, 3]` (`other` is unstamped);
    /// - treating an arm that touches an inclusive bound as disjoint (`q <
    ///   seg_min` to `q <= seg_min`, or `q > seg_max` to `q >= seg_max`, in
    ///   `arm_excludes`) skips `code = 5` or `code = 9` over `[5, 9]` and loses
    ///   the matching row.
    #[tokio::test]
    async fn fixed_arm_cases_skip_exactly_the_disjoint_segments() {
        let memory: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let cases: [(&[i64], &str, bool, &[usize]); 12] = [
            (&[-5, -4, -3], "code IN (-1, 6)", true, &[]),
            (&[-3, -1, 10], "code IN (-1, 6)", false, &[1]),
            (&[-5, 0, 3], "code < -5", true, &[]),
            (&[-10, -8, -7], "code < -5", false, &[0, 1, 2]),
            (&[-10, -8, -7], "code < 5", false, &[0, 1, 2]),
            (&[3, 5, 10], "code > -5", false, &[0, 1, 2]),
            (&[0, 1, 3], "code >= 0 AND code = 50", true, &[]),
            (&[0, 1, 3], "other = 1 AND code = 50", true, &[]),
            (&[5, 7, 9], "code = 5", false, &[0]),
            (&[5, 7, 9], "code = 9", false, &[2]),
            (&[5, 7, 9], "code = 4", true, &[]),
            (&[5, 7, 9], "code = 10", true, &[]),
        ];
        let mut mismatches = Vec::new();
        for (i, (values, predicate, skipped, matching)) in cases.into_iter().enumerate() {
            let key = format!("case-{i}");
            let values: Vec<Option<i64>> = values.iter().copied().map(Some).collect();
            let seq = i as u64 + 1;
            let seg = write_code_segment(memory.as_ref(), &key, seq, &values).await;
            let seg = with_stamps(seg, &[code_stamp(&values)]);
            let sql = format!("SELECT ts, body FROM logs WHERE {predicate}");
            let run = run_pruned(&memory, vec![seg], None, true, &sql).await;
            let want: BTreeSet<_> = matching.iter().map(|&r| code_row(seq, r)).collect();
            let got = (
                run.rows.len(),
                run.pruned_by_stats(),
                run.store.gets_of(&key) == 0,
            );
            if run.rows != want || got.1 != usize::from(skipped) || got.2 != skipped {
                mismatches.push(format!(
                    "`{predicate}` over {values:?}: (rows, skipped, unfetched) = {got:?}, \
                     want ({}, {}, {skipped})",
                    want.len(),
                    usize::from(skipped)
                ));
            }
        }
        assert!(mismatches.is_empty(), "{mismatches:#?}");
    }

    /// A declared Bool column the `Bool` arm cases constrain.
    const FLAG: &str = "flag";

    /// One record per value at ts `seq * 100 + i`, with `flag` set to it.
    fn flag_records(seq: u64, values: &[bool]) -> Vec<LogRecord> {
        let resource = vec![("service.name".to_string(), s("api"))];
        values
            .iter()
            .enumerate()
            .map(|(i, v)| {
                let (ts, body) = code_row(seq, i);
                record(
                    &resource,
                    &[(FLAG.to_string(), AttrValue::Bool(*v))],
                    ts,
                    &body,
                )
            })
            .collect()
    }

    /// The exact stamp a correct writer produces for `values` on [`FLAG`].
    fn flag_stamp(values: &[bool]) -> ravel_types::declared_stats::DeclaredColumnStat {
        use ravel_types::declared_stats::{
            DeclaredColumnStat, DeclaredStatType, DeclaredStatValue,
        };
        DeclaredColumnStat::new(
            FLAG,
            DeclaredStatType::Bool,
            values.iter().min().map(|v| DeclaredStatValue::Bool(*v)),
            values.iter().max().map(|v| DeclaredStatValue::Bool(*v)),
            0,
        )
        .expect("valid stamp")
    }

    /// The stats prune's `Bool` arm over fixed stamped segments, in the
    /// `false < true` order: `flag > false` (the `[1, ..]` arm) skips only the
    /// all-`false` segment, and `flag > true` (the `[2, ..]` arm) skips every
    /// segment, none of which can hold a match. `flag = true` skips nothing:
    /// DataFusion's simplifier rewrites it to the bare column `flag` before
    /// the scan, and `extract_logs` extracts no arm from a bare column, so the
    /// scan carries no prune arm for it (`prune=0` in the plan). Every case
    /// still returns exactly the matching rows.
    ///
    /// Flipped assertions: reading a stamped Bool extremum as no value
    /// (`ScalarValue::Boolean(Some(b)) => None` in `scalar_i64`) keeps every
    /// segment the arms exclude, and treating an arm that touches an inclusive
    /// bound as disjoint (`q > seg_max` to `q >= seg_max` in `arm_excludes`)
    /// skips `flag > false` over `[false, true]` and loses its matching row.
    #[tokio::test]
    async fn fixed_bool_arm_cases_skip_exactly_the_disjoint_segments() {
        let memory: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let declared = vec![DeclaredColumn::new(
            FLAG,
            crate::declared::DeclaredType::Bool,
        )];
        let segments: [&[bool]; 3] = [&[false, true], &[false, false], &[true, true]];
        // (predicate, the value a row must hold, or none can match, and which
        // of `segments` are skipped).
        let cases: [(&str, Option<bool>, [bool; 3]); 3] = [
            ("flag = true", Some(true), [false, false, false]),
            ("flag > false", Some(true), [false, true, false]),
            ("flag > true", None, [true, true, true]),
        ];
        let mut mismatches = Vec::new();
        let mut seq = 0u64;
        for (predicate, matching, skipped) in cases {
            for (values, skipped) in segments.iter().zip(skipped) {
                seq += 1;
                let key = format!("flag-{seq}");
                let seg =
                    write_records_segment(memory.as_ref(), &key, seq, &flag_records(seq, values))
                        .await;
                let seg = with_stamps(seg, &[flag_stamp(values)]);
                let sql = format!("SELECT ts, body FROM logs WHERE {predicate}");
                let run =
                    run_pruned_with(declared.clone(), &memory, vec![seg], None, true, &sql).await;
                let want: BTreeSet<_> = values
                    .iter()
                    .enumerate()
                    .filter(|(_, v)| Some(**v) == matching)
                    .map(|(i, _)| code_row(seq, i))
                    .collect();
                let got = (
                    run.rows.len(),
                    run.scan_pruned_by_stats,
                    run.store.gets_of(&key) == 0,
                );
                if run.rows != want || got.1 != Some(usize::from(skipped)) || got.2 != skipped {
                    mismatches.push(format!(
                        "`{predicate}` over {values:?}: (rows, skipped, unfetched) = {got:?}, \
                         want ({}, Some({}), {skipped})",
                        want.len(),
                        usize::from(skipped)
                    ));
                }
            }
        }
        assert!(mismatches.is_empty(), "{mismatches:#?}");
    }

    /// Shapes `extract_logs` declines skip nothing, even where a naive reading
    /// of the literal would exclude the segment: `code != 5` and `NOT (code =
    /// 5)` over a segment whose every `code` is `5`, and a cross-column `OR`
    /// (`other = 1 OR code = 3`) whose `code` disjunct is disjoint from the
    /// segment while its `other` disjunct matches every row. A control statement on the same segment
    /// (`code = 6`) is skipped, so the stamps are usable here.
    ///
    /// Flipped assertion: dropping `declared_i64_or_envelope`'s same-column
    /// check turns the cross-column `OR` into a `[1, 3]` envelope on `code`,
    /// which skips the segment and loses all three rows.
    #[tokio::test]
    async fn declined_shapes_skip_nothing() {
        let memory: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let values = [Some(5), Some(5), Some(5)];
        let seg = write_code_segment(memory.as_ref(), "fives", 1, &values).await;
        let seg = with_stamps(seg, &[code_stamp(&values)]);
        let every_row = BTreeSet::from([code_row(1, 0), code_row(1, 1), code_row(1, 2)]);

        for (sql, want) in [
            ("SELECT ts, body FROM logs WHERE code != 5", BTreeSet::new()),
            (
                "SELECT ts, body FROM logs WHERE NOT (code = 5)",
                BTreeSet::new(),
            ),
            (
                "SELECT ts, body FROM logs WHERE other = 1 OR code = 3",
                every_row.clone(),
            ),
        ] {
            let run = run_pruned(&memory, vec![seg.clone()], None, true, sql).await;
            assert_eq!(run.rows, want, "rows of `{sql}`");
            assert_eq!(run.pruned_by_stats(), 0, "`{sql}` must skip nothing");
            assert!(run.store.gets_of("fives") > 0, "`{sql}` reads the segment");
        }

        let control = run_pruned(
            &memory,
            vec![seg],
            None,
            true,
            "SELECT ts, body FROM logs WHERE code = 6",
        )
        .await;
        assert!(control.rows.is_empty());
        assert_eq!(
            control.pruned_by_stats(),
            1,
            "control: the stamp excludes 6"
        );
    }

    /// The count is visible where an operator reads it: `EXPLAIN ANALYZE`
    /// prints `segments_pruned_by_stats` among the logs scan's metrics.
    ///
    /// Flipped assertion: removing the `global_counter` registration from
    /// `with_segments_pruned_by_stats` drops the metric from the output.
    #[tokio::test]
    async fn explain_analyze_reports_segments_pruned_by_stats() {
        let memory: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let mut segments = Vec::new();
        for (seq, base) in [(1u64, 100i64), (2, 200), (3, 300)] {
            let values = [Some(base), Some(base + 1)];
            let seg =
                write_code_segment(memory.as_ref(), &format!("seg-{seq}"), seq, &values).await;
            segments.push(with_stamps(seg, &[code_stamp(&values)]));
        }
        let backend = Arc::clone(&memory);
        let provider = LogsTableProvider::new(
            Snapshot {
                segments,
                segments_pruned: 0,
                pending_erasure: Vec::new(),
            },
            TenantHash([7u8; 16]),
            LogSegmentFetcher::new(backend),
            PhaseAccounting::pooled_over(&QueryAccounting::new()),
        )
        .with_declared_columns(code_declared());
        let ctx = logs_session(provider).expect("session");
        let batches = ctx
            .sql("EXPLAIN ANALYZE SELECT ts, body FROM logs WHERE code = 201")
            .await
            .expect("plan")
            .collect()
            .await
            .expect("explain analyze");
        let text = datafusion::arrow::util::pretty::pretty_format_batches(&batches)
            .expect("format")
            .to_string();
        let scan_line = text
            .lines()
            .find(|l| l.contains("LogsScanExec"))
            .unwrap_or_else(|| panic!("no LogsScanExec line in:\n{text}"));
        assert!(
            scan_line.contains("segments_pruned_by_stats=2"),
            "the scan's EXPLAIN ANALYZE metrics must report the two skipped \
             segments: {scan_line}"
        );
    }

    // Issue #1409: the logs scan checks the statement's byte and request
    // budgets after every store read.

    /// Three single-record-per-block RLOG objects, `budget/seg-{0,1,2}`, the
    /// counting store they sit in, and the snapshot over them.
    async fn budget_fixture() -> (Arc<KeyCountingStore>, Snapshot) {
        let memory = MemoryStore::new();
        let mut segments = Vec::new();
        for i in 0..3i64 {
            let records: Vec<LogRecord> = (0..4)
                .map(|k| record(&[], &[], i * 10 + k, &format!("seg{i} row{k}")))
                .collect();
            segments.push(
                write_object_with(
                    &memory,
                    &format!("budget/seg-{i}"),
                    &records,
                    one_record_per_block(),
                    &[],
                )
                .await,
            );
        }
        let store = KeyCountingStore::new(Arc::new(memory));
        let snapshot = Snapshot {
            segments,
            segments_pruned: 0,
            pending_erasure: Vec::new(),
        };
        (store, snapshot)
    }

    /// What one budgeted single-partition logs scan did.
    struct BudgetRun {
        /// Rows delivered before the first error.
        rows: usize,
        error: Option<SqlError>,
        statement: crate::statement_accounting::StatementAccounting,
        store: Arc<KeyCountingStore>,
    }

    impl BudgetRun {
        fn gets(&self) -> [u64; 3] {
            [0, 1, 2].map(|i| self.store.gets_of(&format!("budget/seg-{i}")))
        }

        fn total(&self) -> (u64, u64) {
            let total = self.statement.pooled_snapshot();
            (total.total_s3_bytes(), total.total_s3_requests())
        }
    }

    /// Scan the three-object fixture over one partition, so plan reads, opens
    /// and block fetches run one after another, under `engine`'s budgets.
    /// `preload` is charged to the spans lane first, standing for another
    /// table of the same statement.
    async fn run_budgeted(engine: &ravel_query::EngineConfig, preload: (u64, u64)) -> BudgetRun {
        use crate::executor::TargetSignal;
        use crate::statement_accounting::StatementAccounting;
        use ravel_types::accounting::AccountedOp;

        let (store, snapshot) = budget_fixture().await;
        let statement = StatementAccounting::new();
        let spans = statement.lane(TargetSignal::Spans).scan();
        for _ in 0..preload.1 {
            spans.record_s3_request(AccountedOp::Get);
        }
        spans.add_s3_bytes(AccountedOp::Get, preload.0);
        let backend: Arc<dyn ObjectStoreBackend> = store.clone();
        let provider = LogsTableProvider::new(
            snapshot,
            TenantHash([7u8; 16]),
            LogSegmentFetcher::new(backend),
            statement.lane(TargetSignal::Logs).clone(),
        )
        .with_scan_budget(statement.scan_budget(TargetSignal::Logs, engine));
        let plan = provider.plan(1).expect("plan");
        let ctx = Arc::new(datafusion::execution::TaskContext::default());
        let mut stream = plan.execute(0, ctx).expect("execute");
        let mut rows = 0;
        let mut error = None;
        while let Some(next) = futures::StreamExt::next(&mut stream).await {
            match next {
                Ok(batch) => rows += batch.num_rows(),
                Err(e) => {
                    error = Some(crate::executor::take_sql_error(e).expect("a SqlError"));
                    break;
                }
            }
        }
        BudgetRun {
            rows,
            error,
            statement,
            store,
        }
    }

    fn bytes_budget(max: u64) -> ravel_query::EngineConfig {
        ravel_query::EngineConfig {
            max_bytes_scanned: ravel_query::ByteLimit::Bounded(max),
            ..ravel_query::EngineConfig::default()
        }
    }

    fn requests_budget(max: u64) -> ravel_query::EngineConfig {
        ravel_query::EngineConfig {
            max_s3_requests: ravel_query::RequestLimit::Bounded(max),
            ..ravel_query::EngineConfig::default()
        }
    }

    /// The fixture's three objects are 872, 900 and 898 bytes, each read in
    /// one whole-object GET. The scan is a full drain, so it reads them
    /// largest first (issue #5335): `seg-1`, `seg-2`, `seg-0`. Under a
    /// 1000-byte budget the scan reads `seg-1` (900), delivers its four rows,
    /// reads `seg-2` (1798 in total) and refuses at that figure before
    /// decoding it or fetching `seg-0`. With the budget equal to 1798 the
    /// second read is still inside it, and the third (2670) trips.
    ///
    /// FLIP: removing `ctx.budget.check()?` from `open_segment_whole`
    /// (logs_scan/scan.rs) returns all 12 rows with no error. Checking once
    /// per segment after its rows are delivered (at `LogScanState::NextSegment`)
    /// instead refuses with 8 rows delivered. Comparing with `>=` instead of
    /// `>` refuses the 1798-byte budget at 1798.
    #[tokio::test]
    async fn lowered_byte_budget_fails_typed_on_logs_scan() {
        let free = run_budgeted(&ravel_query::EngineConfig::default(), (0, 0)).await;
        assert!(free.error.is_none(), "{:?}", free.error);
        assert_eq!(free.rows, 12);
        assert_eq!(free.gets(), [1, 1, 1]);
        assert_eq!(free.total(), (2670, 3));

        let run = run_budgeted(&bytes_budget(1000), (0, 0)).await;
        let Some(SqlError::TooManyBytesScanned {
            scanned: 1798,
            max: 1000,
        }) = run.error
        else {
            panic!(
                "expected TooManyBytesScanned at 1798 of 1000, got {:?}",
                run.error
            );
        };
        assert_eq!(run.rows, 4, "only seg-1 is decoded");
        assert_eq!(run.gets(), [0, 1, 1], "seg-0 is never fetched");
        assert_eq!(run.total(), (1798, 2));

        let edge = run_budgeted(&bytes_budget(1798), (0, 0)).await;
        let Some(SqlError::TooManyBytesScanned {
            scanned: 2670,
            max: 1798,
        }) = edge.error
        else {
            panic!(
                "expected TooManyBytesScanned at 2670 of 1798, got {:?}",
                edge.error
            );
        };
        assert_eq!(edge.rows, 8);
        assert_eq!(edge.gets(), [1, 1, 1]);
    }

    /// One GET per object, largest first: a one-request budget admits
    /// `seg-1` and refuses at the second GET, before `seg-2` is decoded or
    /// `seg-0` fetched.
    ///
    /// FLIP: removing `ctx.budget.check()?` from `open_segment_whole` returns
    /// all 12 rows with no error.
    #[tokio::test]
    async fn lowered_request_budget_fails_typed_on_logs_scan() {
        let run = run_budgeted(&requests_budget(1), (0, 0)).await;
        let Some(SqlError::RequestBudgetExceeded {
            requests: 2,
            max: 1,
            table: None,
            ..
        }) = run.error
        else {
            panic!(
                "expected RequestBudgetExceeded at 2 of 1, got {:?}",
                run.error
            );
        };
        assert_eq!(run.rows, 4);
        assert_eq!(run.gets(), [0, 1, 1]);
        assert_eq!(run.total(), (1798, 2));

        let fits = run_budgeted(&requests_budget(3), (0, 0)).await;
        assert!(fits.error.is_none(), "{:?}", fits.error);
        assert_eq!(fits.rows, 12);
    }

    /// The check reads the statement total. 1500 bytes and one request
    /// already charged to the spans lane fit a 3000-byte budget, and so do
    /// the logs scan's 2670 alone, but their sum passes it once `seg-2`, the
    /// second object the largest-first drain reads, is read: 1500 + 1798 =
    /// 3298.
    ///
    /// FLIP: building the budget over the logs lane alone
    /// (`StatementAccounting::One(lane.clone())` in
    /// `StatementAccounting::scan_budget`) returns all 12 rows with no error.
    #[tokio::test]
    async fn the_logs_scan_charges_the_statement_total() {
        let alone = run_budgeted(&bytes_budget(3000), (0, 0)).await;
        assert!(alone.error.is_none(), "{:?}", alone.error);
        assert_eq!(alone.total(), (2670, 3));

        let run = run_budgeted(&bytes_budget(3000), (1500, 1)).await;
        let Some(SqlError::TooManyBytesScanned {
            scanned: 3298,
            max: 3000,
        }) = run.error
        else {
            panic!(
                "expected TooManyBytesScanned at 3298 of 3000, got {:?}",
                run.error
            );
        };
        assert_eq!(run.rows, 4);
        assert_eq!(run.gets(), [0, 1, 1]);
    }

    /// An in-process worker: runs the unbudgeted logs worker fragment over the
    /// slice its ticket pins, against the shared counting store.
    #[cfg(feature = "flight-sql")]
    #[derive(Debug)]
    struct BudgetWorker {
        store: Arc<KeyCountingStore>,
    }

    #[cfg(feature = "flight-sql")]
    impl fmt::Debug for KeyCountingStore {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("KeyCountingStore")
        }
    }

    #[cfg(feature = "flight-sql")]
    impl WorkerSliceClient for BudgetWorker {
        fn fetch_slice(
            &self,
            _location: &str,
            ticket: &crate::flight_ticket::FlightTicket,
            _limit: Option<usize>,
            _context: &Arc<datafusion::execution::TaskContext>,
        ) -> DFResult<datafusion::execution::SendableRecordBatchStream> {
            let snapshot = ticket
                .snapshot()
                .map_err(|e| datafusion::error::DataFusionError::Internal(e.to_string()))?;
            let backend: Arc<dyn ObjectStoreBackend> = self.store.clone();
            let plan = LogsTableProvider::new(
                snapshot,
                TenantHash([7u8; 16]),
                LogSegmentFetcher::new(backend),
                PhaseAccounting::new(),
            )
            .worker_fragment(1)?;
            datafusion::physical_plan::execute_stream(
                plan,
                Arc::new(datafusion::execution::TaskContext::default()),
            )
        }
    }

    /// Fan the three-object fixture out to one in-process worker slice and
    /// collect the coordinator plan under `engine`'s budgets. Returns the row
    /// count or the typed error, the logs lane's folded bytes, and the store.
    #[cfg(feature = "flight-sql")]
    async fn run_distributed(
        engine: &ravel_query::EngineConfig,
    ) -> (Result<usize, SqlError>, u64, Arc<KeyCountingStore>) {
        use crate::distributed::WorkerSlice;
        use crate::executor::TargetSignal;
        use crate::flight_ticket::{FlightTicket, SegmentPin};
        use crate::statement_accounting::StatementAccounting;

        let (store, snapshot) = budget_fixture().await;
        let ticket = FlightTicket {
            tenant: TenantHash([7u8; 16]),
            statement: String::new(),
            segments: snapshot
                .segments
                .iter()
                .map(SegmentPin::from_segment_ref)
                .collect(),
            min_commit_tokens: Vec::new(),
            now_ns: 0,
            deadline_ns: 1_000_000_000,
            slice_index: 0,
            slice_count: 1,
            pending_erasure: Vec::new(),
            declared_columns: Vec::new(),
            parquet_tables: Vec::new(),
            budgets: None,
            signal_groups: Vec::new(),
        };
        let endpoints = vec![WorkerSlice {
            location: "grpc://budget-worker-0".to_string(),
            ticket,
        }];
        let statement = StatementAccounting::new();
        let backend: Arc<dyn ObjectStoreBackend> = store.clone();
        let provider = LogsTableProvider::new(
            snapshot,
            TenantHash([7u8; 16]),
            LogSegmentFetcher::new(backend),
            statement.lane(TargetSignal::Logs).clone(),
        )
        .with_scan_budget(statement.scan_budget(TargetSignal::Logs, engine))
        .with_distributed_scan(
            endpoints,
            Arc::new(BudgetWorker {
                store: store.clone(),
            }),
        );
        let ctx = datafusion::prelude::SessionContext::new();
        let plan = provider
            .scan(&ctx.state(), None, &[], None)
            .await
            .expect("plan");
        let outcome = datafusion::physical_plan::collect(plan, ctx.task_ctx())
            .await
            .map(|batches| batches.iter().map(RecordBatch::num_rows).sum())
            .map_err(|e| crate::executor::take_sql_error(e).expect("a SqlError"));
        let folded = statement.pooled_snapshot().total_s3_bytes();
        (outcome, folded, store)
    }

    /// The fan-out folds each worker batch into the logs lane and checks the
    /// statement's effective byte budget, not `Unlimited`. The unbudgeted run
    /// folds `total` bytes; a budget one byte under it refuses typed when the
    /// last batch lands, and a budget of exactly `total` returns every row.
    ///
    /// FLIP: passing `ravel_query::ByteLimit::Unlimited` instead of
    /// `self.scan_budget.max_bytes_scanned()` to `distributed_logs_plan` in
    /// `LogsTableProvider::scan` returns all 12 rows under the lowered budget.
    #[cfg(feature = "flight-sql")]
    #[tokio::test]
    async fn lowered_byte_budget_refuses_a_distributed_logs_scan() {
        let (rows, total, store) = run_distributed(&ravel_query::EngineConfig::default()).await;
        assert_eq!(rows.expect("unbudgeted run"), 12);
        assert!(total > 0, "the fan-out folds worker bytes");
        assert_eq!(
            [0, 1, 2].map(|i| store.gets_of(&format!("budget/seg-{i}"))),
            [1, 1, 1]
        );

        let (refused, folded, _) = run_distributed(&bytes_budget(total - 1)).await;
        match refused {
            Err(SqlError::TooManyBytesScanned { scanned, max }) => {
                assert_eq!((scanned, max), (total, total - 1));
            }
            other => panic!(
                "expected TooManyBytesScanned at {total} of {}, got {other:?}",
                total - 1
            ),
        }
        assert_eq!(folded, total);

        let (fits, _, _) = run_distributed(&bytes_budget(total)).await;
        assert_eq!(fits.expect("a budget of exactly the folded total"), 12);
    }

    /// Which statistics carriers a generated segment has for [`CODE`].
    #[derive(Clone, Copy, Debug)]
    enum Carriers {
        None,
        Stamp,
        Cstat,
        StampAndCstat,
        /// An exact stamp and a `.cstat` entry that disagrees with it.
        Conflict,
    }

    /// One generated conjunct of the statement's `WHERE` clause.
    #[derive(Clone, Debug)]
    enum Conjunct {
        Eq(i64),
        Lt(i64),
        LtEq(i64),
        Gt(i64),
        GtEq(i64),
        Between(i64, i64),
        In(Vec<i64>),
        NotEq(i64),
        Not(i64),
        OrOther(i64, i64),
    }

    impl Conjunct {
        fn sql(&self) -> String {
            match self {
                Conjunct::Eq(v) => format!("code = {v}"),
                Conjunct::Lt(v) => format!("code < {v}"),
                Conjunct::LtEq(v) => format!("code <= {v}"),
                Conjunct::Gt(v) => format!("code > {v}"),
                Conjunct::GtEq(v) => format!("code >= {v}"),
                Conjunct::Between(a, b) => format!("code BETWEEN {a} AND {b}"),
                Conjunct::In(vs) => format!(
                    "code IN ({})",
                    vs.iter().map(i64::to_string).collect::<Vec<_>>().join(", ")
                ),
                Conjunct::NotEq(v) => format!("code != {v}"),
                Conjunct::Not(v) => format!("NOT (code = {v})"),
                Conjunct::OrOther(a, b) => format!("(code = {a} OR other = {b})"),
            }
        }

        /// The inclusive `[lo, hi]` arm the reader's pruning builds for this
        /// conjunct, or `None` for a shape that builds no arm. Written out from
        /// the SQL meaning, independently of `extract_logs`.
        fn arm(&self) -> Option<(Option<i64>, Option<i64>)> {
            match self {
                Conjunct::Eq(v) => Some((Some(*v), Some(*v))),
                Conjunct::Lt(v) => Some((None, Some(v - 1))),
                Conjunct::LtEq(v) => Some((None, Some(*v))),
                Conjunct::Gt(v) => Some((Some(v + 1), None)),
                Conjunct::GtEq(v) => Some((Some(*v), None)),
                Conjunct::Between(a, b) => Some((Some(*a), Some(*b))),
                Conjunct::In(vs) => Some((vs.iter().min().copied(), vs.iter().max().copied())),
                Conjunct::NotEq(_) | Conjunct::Not(_) | Conjunct::OrOther(..) => None,
            }
        }
    }

    /// Whether the D1 rule, applied by hand, skips a segment holding `values`
    /// with `carriers` under `conjuncts`: the segment carries a stamp no
    /// `.cstat` entry contradicts, and some arm is disjoint from its exact
    /// `[min, max]` or the column is all NULL. A `.cstat` entry alone never
    /// skips.
    fn rule_skips(values: &[Option<i64>], carriers: Carriers, conjuncts: &[Conjunct]) -> bool {
        match carriers {
            Carriers::None | Carriers::Cstat | Carriers::Conflict => return false,
            Carriers::Stamp | Carriers::StampAndCstat => {}
        }
        let present: Vec<i64> = values.iter().flatten().copied().collect();
        conjuncts.iter().filter_map(Conjunct::arm).any(|(lo, hi)| {
            match (present.iter().min(), present.iter().max()) {
                (Some(&min), Some(&max)) => {
                    hi.is_some_and(|h| h < min) || lo.is_some_and(|l| l > max)
                }
                _ => true,
            }
        })
    }

    fn arb_conjunct() -> impl Strategy<Value = Conjunct> {
        let v = || -8i64..=8;
        prop_oneof![
            v().prop_map(Conjunct::Eq),
            v().prop_map(Conjunct::Lt),
            v().prop_map(Conjunct::LtEq),
            v().prop_map(Conjunct::Gt),
            v().prop_map(Conjunct::GtEq),
            (v(), v()).prop_map(|(a, b)| Conjunct::Between(a, b)),
            proptest::collection::vec(v(), 1..=3).prop_map(Conjunct::In),
            v().prop_map(Conjunct::NotEq),
            v().prop_map(Conjunct::Not),
            (v(), 0i64..=2).prop_map(|(a, b)| Conjunct::OrOther(a, b)),
        ]
    }

    fn arb_segment() -> impl Strategy<Value = (Vec<Option<i64>>, Carriers)> {
        let values = prop_oneof![
            4 => proptest::collection::vec(proptest::option::weighted(0.8, -8i64..=8), 1..=4),
            1 => (1usize..=3).prop_map(|n| vec![None; n]),
        ];
        let carriers = prop_oneof![
            Just(Carriers::None),
            Just(Carriers::Stamp),
            Just(Carriers::Cstat),
            Just(Carriers::StampAndCstat),
            Just(Carriers::Conflict),
        ];
        (values, carriers)
    }

    /// A `.cstat` entry that disagrees with the exact one for `values` while
    /// staying valid on its own: a widened minimum, or for an all-NULL segment
    /// a claimed non-null value.
    fn conflicting_cstat(values: &[Option<i64>]) -> ravel_proto::catalog::v1::ColumnStat {
        let present: Vec<i64> = values.iter().flatten().copied().collect();
        let rows = values.len() as u64;
        match (present.iter().min(), present.iter().max()) {
            (Some(&min), Some(&max)) => {
                code_cstat(rows, present.len() as u64, Some(min - 1), Some(max))
            }
            _ => code_cstat(rows, 1, Some(0), Some(0)),
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        /// Over generated segments (stamped, `.cstat`-covered, both, neither,
        /// conflicting; overlapping and disjoint ranges; all-NULL columns) and
        /// generated statements of the extracted shapes plus declined ones, the
        /// rows with statistics pruning equal the rows without it, the skipped
        /// segments are exactly the ones the D1 rule selects (by count, and by
        /// which objects saw zero GETs), and nothing is skipped with pruning
        /// off. `code` values and `code` literals range over `-8..=8`, so arms
        /// and bounds of mixed sign are drawn. The mutations this suite catches are pinned
        /// deterministically in `fixed_arm_cases_skip_exactly_the_disjoint_segments`.
        #[test]
        fn stats_pruning_changes_no_row_and_skips_exactly_what_the_rule_selects(
            segs in proptest::collection::vec(arb_segment(), 1..=4),
            conjuncts in proptest::collection::vec(arb_conjunct(), 1..=3),
        ) {
            // At most one IN list: DataFusion's simplifier intersects IN lists
            // AND-ed on one column, which would change the pushed shape.
            prop_assume!(conjuncts.iter().filter(|c| matches!(c, Conjunct::In(_))).count() <= 1);
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let memory: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
                let mut segments = Vec::new();
                let mut cstats = Vec::new();
                let mut expected_skipped = BTreeSet::new();
                for (i, (values, carriers)) in segs.iter().enumerate() {
                    let key = format!("seg-{i}");
                    let seq = i as u64 + 1;
                    let seg = write_code_segment(memory.as_ref(), &key, seq, values).await;
                    let seg = match carriers {
                        Carriers::Stamp | Carriers::StampAndCstat | Carriers::Conflict => {
                            with_stamps(seg, &[code_stamp(values)])
                        }
                        Carriers::None | Carriers::Cstat => seg,
                    };
                    match carriers {
                        Carriers::Cstat | Carriers::StampAndCstat => {
                            cstats.push((seg.clone(), exact_cstat(values)));
                        }
                        Carriers::Conflict => cstats.push((seg.clone(), conflicting_cstat(values))),
                        Carriers::None | Carriers::Stamp => {}
                    }
                    if rule_skips(values, *carriers, &conjuncts) {
                        expected_skipped.insert(key);
                    }
                    segments.push(seg);
                }
                let stats = loaded_cstats(cstats.iter().map(|(s, c)| (s, c.clone())).collect());
                let sql = format!(
                    "SELECT ts, body FROM logs WHERE {}",
                    conjuncts.iter().map(Conjunct::sql).collect::<Vec<_>>().join(" AND ")
                );

                let on = run_pruned(&memory, segments.clone(), Some(Arc::clone(&stats)), true, &sql)
                    .await;
                let off = run_pruned(&memory, segments, Some(stats), false, &sql).await;

                prop_assert_eq!(&on.rows, &off.rows, "rows differ with pruning for `{}`", sql);
                // A contradiction the optimizer folds to `false` (`code IN (0)
                // AND code = 1`) plans no scan: nothing is fetched and there is
                // nothing for the rule to decide.
                let (Some(on_pruned), Some(off_pruned)) =
                    (on.scan_pruned_by_stats, off.scan_pruned_by_stats)
                else {
                    prop_assert!(on.rows.is_empty() && off.rows.is_empty());
                    for i in 0..segs.len() {
                        prop_assert_eq!(on.store.gets_of(&format!("seg-{i}")), 0);
                    }
                    return Ok(());
                };
                prop_assert_eq!(off_pruned, 0);
                prop_assert_eq!(
                    on_pruned,
                    expected_skipped.len(),
                    "skip count for `{}` over {:?}",
                    sql,
                    segs
                );
                let unfetched: BTreeSet<String> = (0..segs.len())
                    .map(|i| format!("seg-{i}"))
                    .filter(|k| on.store.gets_of(k) == 0)
                    .collect();
                prop_assert_eq!(&unfetched, &expected_skipped, "unfetched objects for `{}`", sql);
                for i in 0..segs.len() {
                    prop_assert!(
                        off.store.gets_of(&format!("seg-{i}")) > 0,
                        "with pruning off every object is read"
                    );
                }
                Ok(())
            })?;
        }
    }

    /// The provider routes a logs scan only for exactly one key arm, one
    /// declared-key equality or one `IN` set: with several, the tier-1 probe
    /// intersects their block sets, which a route answered from one of them
    /// would skip.
    #[test]
    fn route_needs_exactly_one_key_equality() {
        use ravel_catalog::CatalogConfig;
        use ravel_logseg::key_index::{KeyType, key8_i64};
        use ravel_query::KeyEquals;

        let store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let snapshot = Snapshot {
            segments: Vec::new(),
            segments_pruned: 0,
            pending_erasure: Vec::new(),
        };
        let provider = LogsTableProvider::new(
            snapshot,
            TenantHash([7u8; 16]),
            LogSegmentFetcher::new(Arc::clone(&store)),
            PhaseAccounting::new(),
        )
        .with_key_index_route(
            Arc::new(Catalog::new(store, CatalogConfig::default()).expect("catalog")),
            SnapshotParts::new(Vec::new(), Vec::new()),
        );
        let key = |v| KeyEquals::new("user_id", KeyType::I64, key8_i64(v));
        let with = |keys: Vec<KeyEquals>| LogsPushdown {
            key_equals: keys,
            ..LogsPushdown::default()
        };
        assert!(
            provider
                .scan_key_index_route(&[], &with(Vec::new()))
                .is_none()
        );
        assert!(
            provider
                .scan_key_index_route(&[], &with(vec![key(7)]))
                .is_some()
        );
        assert!(
            provider
                .scan_key_index_route(&[], &with(vec![key(7), key(8)]))
                .is_none()
        );
        let set = ravel_query::KeyIn::new(
            "user_id",
            KeyType::I64,
            vec![key8_i64(7), key8_i64(8), key8_i64(9)],
        )
        .expect("set");
        let with_set = |keys: Vec<KeyEquals>| LogsPushdown {
            key_equals: keys,
            key_in: Some(set.clone()),
            ..LogsPushdown::default()
        };
        assert!(
            provider
                .scan_key_index_route(&[], &with_set(Vec::new()))
                .is_some(),
            "one IN set routes"
        );
        assert!(
            provider
                .scan_key_index_route(&[], &with_set(vec![key(7)]))
                .is_none(),
            "an IN set and an equality stay on tier 1"
        );
    }
}
