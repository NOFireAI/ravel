//! `ExemplarsTableProvider`: the `exemplars` table over one query's resolved
//! `Signal::Metrics` snapshot (ADR-5697 decision 5).
//!
//! Exemplars live in the metrics segments' `EXEMPLARS` section (ADR-0047), so
//! the table has the `samples` table's snapshot, retention and tenancy. The
//! read is the one `GET /api/v1/query_exemplars` uses
//! ([`ravel_query::exemplar_read`]).
//!
//! Pushdown reuses the `samples` extractor (crate::pushdown): label matchers
//! and `series_id` equalities select series, and `ts` bounds filter records.
//! An exemplar's timestamp can lie outside its object's event bounds, so `ts`
//! bounds never drop a segment here, unlike in the `samples` provider.
//! `supports_filters_pushdown` answers `Inexact` for every filter, so
//! DataFusion re-applies them all above the scan.

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::error::Result as DFResult;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_expr::expressions::col;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::projection::ProjectionExec;
use ravel_catalog::Snapshot;
use ravel_query::erasure::{ErasurePredicate, snapshot_pending_erasure_predicates};
use ravel_query::exemplar_read::ExemplarSelection;
use ravel_query::{EngineConfig, PhaseAccounting, SegmentFetcher};
use ravel_types::{SeriesId, TenantHash};

use crate::exemplars_scan::{ExemplarLimits, ExemplarsScanExec};
use crate::exemplars_schema::exemplars_schema;
use crate::pushdown::{Pushdown, extract};
use crate::scan_budget::ScanBudget;
use crate::statement_accounting::StatementAccounting;

/// The `exemplars` table provider for one tenant over one pinned metrics
/// snapshot.
pub struct ExemplarsTableProvider {
    snapshot: Arc<Snapshot>,
    tenant_hash: TenantHash,
    fetcher: SegmentFetcher,
    schema: SchemaRef,
    limits: ExemplarLimits,
    phase_accounting: PhaseAccounting,
    scan_budget: ScanBudget,
    erasure: Vec<ErasurePredicate>,
}

impl ExemplarsTableProvider {
    /// A provider over an owned, already resolved `Signal::Metrics` snapshot.
    /// Its scans check `engine`'s budgets against `phase_accounting` alone
    /// until [`Self::with_scan_budget`] installs the statement's.
    pub fn new(
        snapshot: Snapshot,
        tenant_hash: TenantHash,
        fetcher: SegmentFetcher,
        engine: &EngineConfig,
        phase_accounting: PhaseAccounting,
    ) -> Self {
        ExemplarsTableProvider {
            erasure: snapshot_pending_erasure_predicates(&snapshot),
            snapshot: Arc::new(snapshot),
            tenant_hash,
            fetcher,
            schema: exemplars_schema(),
            limits: ExemplarLimits {
                max_series: engine.max_series,
                max_samples: engine.max_samples,
            },
            scan_budget: ScanBudget::new(
                engine,
                StatementAccounting::One(phase_accounting.clone()),
                None,
            ),
            phase_accounting,
        }
    }

    /// Check `budget` in the scan: the statement's budgets against its total.
    pub(crate) fn with_scan_budget(mut self, budget: ScanBudget) -> Self {
        self.scan_budget = budget;
        self
    }

    fn selection(&self, pushdown: Pushdown) -> ExemplarSelection {
        ExemplarSelection {
            matcher_sets: vec![pushdown.matchers],
            series_ids: pushdown
                .series_ids
                .map(|ids| ids.into_iter().map(SeriesId).collect()),
            erasure: self.erasure.clone(),
            start_ns: pushdown.ts_lo.unwrap_or(i64::MIN),
            end_ns: pushdown.ts_hi.unwrap_or(i64::MAX),
        }
    }
}

impl fmt::Debug for ExemplarsTableProvider {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("ExemplarsTableProvider")
            .field("segments", &self.snapshot.segments.len())
            .finish()
    }
}

#[async_trait]
impl TableProvider for ExemplarsTableProvider {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DFResult<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        _limit: Option<usize>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let scan: Arc<dyn ExecutionPlan> = Arc::new(ExemplarsScanExec::new(
            self.tenant_hash,
            self.fetcher
                .exemplar_reader()
                .with_typed_version_refusals(),
            self.snapshot.segments.clone(),
            self.selection(extract(filters)),
            state.config().target_partitions(),
            self.limits,
            self.phase_accounting.scan().clone(),
            self.scan_budget.clone(),
        ));
        let Some(projection) = projection else {
            return Ok(scan);
        };
        let columns = projection
            .iter()
            .map(|&index| {
                let name = self.schema.field(index).name();
                Ok((col(name, &self.schema)?, name.to_string()))
            })
            .collect::<DFResult<Vec<_>>>()?;
        Ok(Arc::new(ProjectionExec::try_new(columns, scan)?))
    }
}
