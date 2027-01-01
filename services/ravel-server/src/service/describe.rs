//! The engine side of the MCP tool `ravel_describe_data` (ADR-1374 decision
//! 2): one signal's columns, indexed keys, metric families, ingest watermark
//! and event-time coverage, read through the same controls as every other
//! operation in this module.
//!
//! The fixed columns are the SQL table's own schema, so this crate needs the
//! `sql` feature for them; the `mcp` feature, which the tool ships behind,
//! implies it.

use std::sync::Arc;
use std::time::Duration;

use axum::http::StatusCode;
use ravel_catalog::{Catalog, MetricKind};
#[cfg(feature = "mcp")]
use ravel_maintain::receipt::{ReceiptResult, ResultState};
use ravel_maintain::{QueryReceipt, QueryStatus};
use ravel_query::erasure::{ErasurePredicate, snapshot_pending_erasure_predicates};
use ravel_query::http::{LiveUsage, MetadataCache};
use ravel_query::{QueryError, QueryPermit};
use ravel_sql::{DeclaredColumnSource, KeyIndexDeclaration};
use ravel_types::accounting::{QueryAccounting, QueryAccountingSnapshot};
use ravel_types::{Signal, TenantHash, TimeRange};

#[cfg(feature = "mcp")]
use super::receipt;
use super::{
    ApiError, LiveCost, QueryService, ServiceError, ServiceErrorKind, core, finish_usage,
    query_span, record_span_cost,
};
#[cfg(feature = "mcp")]
use crate::declared_columns::{KeyIndexBacking, key_index_with_backing};

/// The most metric families one page carries, and the page size of a request
/// that names none.
pub const MAX_FAMILIES_PER_PAGE: usize = 100;

/// Why a non-metrics signal's family page is empty.
pub const FAMILIES_METRICS_ONLY: &str = "metric families are recorded for the metrics signal only";

/// Why a metrics family page is empty when the tenant has no metric metadata
/// record.
pub const FAMILIES_NO_RECORD: &str = "the tenant has no metric metadata record";

/// The message of the failure a metrics call returns when the metric
/// metadata read failed, rather than an empty family page.
pub const FAMILIES_READ_FAILED: &str =
    "the metric metadata read failed, so the metric families are unknown, not empty; retry";

/// The message of the failure [`QueryService::logs_indexed_keys`] returns when
/// no successful read of the tenant's configuration backs the answer.
#[cfg(feature = "mcp")]
const TENANT_CONFIG_UNREAD: &str = "the tenant configuration could not be read or did not \
     validate, and this process holds no earlier copy of it; retry";

/// The `audit` language of a describe call.
const AUDIT_LANGUAGE: &str = "describe_data";

/// What [`QueryService::describe_data`] reads, shared with the routes that
/// serve the same data: the process's one catalog, its one metric-metadata
/// cache (the one `/api/v1/metadata` serves from), and the declared-column
/// source the SQL executor plans with.
#[derive(Clone)]
pub struct DescribeState {
    pub catalog: Arc<Catalog>,
    pub metadata_cache: Arc<MetadataCache>,
    pub declared_columns: Arc<dyn DeclaredColumnSource>,
    /// The ceiling a request's deadline is lowered to.
    pub max_deadline: Duration,
}

/// A signal `describe_data` serves, by the name the MCP surface uses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DescribeSignal {
    Metrics,
    Logs,
    Traces,
}

impl DescribeSignal {
    /// The signal named `name`; any other name is
    /// [`super::ServiceErrorKind::InvalidArgument`].
    pub fn parse(name: &str) -> Result<Self, ServiceError> {
        match name {
            "metrics" => Ok(DescribeSignal::Metrics),
            "logs" => Ok(DescribeSignal::Logs),
            "traces" => Ok(DescribeSignal::Traces),
            other => Err(ServiceError::invalid_argument(format!(
                "unknown signal {other:?}: expected \"metrics\", \"logs\" or \"traces\""
            ))),
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            DescribeSignal::Metrics => "metrics",
            DescribeSignal::Logs => "logs",
            DescribeSignal::Traces => "traces",
        }
    }

    /// The SQL table this signal is queried through.
    pub fn table(self) -> &'static str {
        match self {
            DescribeSignal::Metrics => "samples",
            DescribeSignal::Logs => "logs",
            DescribeSignal::Traces => "spans",
        }
    }

    fn catalog_signal(self) -> Signal {
        match self {
            DescribeSignal::Metrics => Signal::Metrics,
            DescribeSignal::Logs => Signal::Logs,
            DescribeSignal::Traces => Signal::Spans,
        }
    }
}

/// One `describe_data` call, already authenticated.
#[derive(Debug, Clone)]
pub struct DescribeDataRequest {
    /// `metrics`, `logs` or `traces`.
    pub signal: String,
    /// The keyset position: the page holds the families whose names sort
    /// strictly after this one, in [`DescribeData::families`] order. `None`
    /// starts at the first family. A later page passes the last name of the
    /// page before it.
    ///
    /// The metadata record is not pinned between pages: each call reads the
    /// shared cache's current record, which a refresh can change between two
    /// calls. A keyset position never skips or repeats a family present in
    /// the record throughout the sequence, and a family added that sorts
    /// before the position is not returned by any later page.
    pub after_name: Option<String>,
    /// The page size; `None` and anything above [`MAX_FAMILIES_PER_PAGE`] are
    /// [`MAX_FAMILIES_PER_PAGE`], and `Some(0)` is refused as
    /// [`super::ServiceErrorKind::InvalidArgument`].
    pub limit: Option<usize>,
    /// The instant the catalog resolve runs at. A later page passes the
    /// instant its cursor was minted at (ADR-1374, 2026-09-13 amendment, item
    /// 5). It pins the resolve, not the family record, the declared-column
    /// cache or the audit record.
    pub resolve_at_ns: i64,
    /// The caller's own clock. The declared-column and key-index lookups
    /// judge their cache's freshness against it, and the audit record is
    /// stamped with it, on page one and on every later page alike.
    pub caller_now_ns: i64,
    pub deadline: Duration,
}

/// One column of the signal's SQL table, as the table's Arrow schema states it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeColumn {
    pub name: String,
    /// The Arrow type's display form, e.g. `Int64`.
    pub data_type: String,
    pub nullable: bool,
    /// The object keys, outermost first, of the log body path the column reads.
    /// `None` for a fixed column and for a declared attribute column.
    pub body_path: Option<Vec<String>>,
}

/// One metric family from the tenant's metric metadata record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeFamily {
    pub name: String,
    pub kind: MetricKind,
    /// Empty when the protocol supplied none.
    pub unit: String,
    /// Empty when the protocol supplied none.
    pub help: String,
}

/// Where [`IndexedKeys::keys`] comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexedKeysSource {
    /// Logs: the tenant's KEY_IDX declaration in its `TenantConfig` (the
    /// declared `key_index` columns, then `trace_id` when `index_trace_id` is
    /// set), as the SQL executor's declared-column source resolves it.
    TenantKeyIndex,
    /// Traces: `trace_id`, the one field the RSPAN format's KEY_IDX indexes
    /// for every tenant.
    SpanFormat,
    /// Metrics: none. The `samples` table has no KEY_IDX; the metric index's
    /// postings prune segments instead (ADR-0020).
    None,
}

/// The keys a point lookup on this signal can probe instead of scanning.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexedKeys {
    pub keys: Vec<String>,
    pub source: IndexedKeysSource,
}

/// The event-time span of the resolved segments, from their commit records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EventTimeCoverage {
    pub min_event_ts_ns: i64,
    pub max_event_ts_ns: i64,
}

/// What [`QueryService::describe_data`] returns.
#[derive(Debug, Clone)]
pub struct DescribeData {
    pub signal: DescribeSignal,
    /// The SQL table the columns below belong to.
    pub table: &'static str,
    /// The table's fixed columns, in schema order.
    pub fixed_columns: Vec<DescribeColumn>,
    /// The tenant's declared columns in schema order, after the fixed columns:
    /// its typed attribute columns in declaration order, then its body path
    /// columns in declaration order. Logs only; empty for the other signals and
    /// for a tenant that declares none.
    pub declared_columns: Vec<DescribeColumn>,
    pub indexed_keys: IndexedKeys,
    /// `indexed_keys` comes from an earlier copy of the tenant configuration
    /// whose refresh failed. Set for [`Reads::NoCatalog`] only.
    #[cfg(feature = "mcp")]
    pub(crate) key_index_stale: bool,
    /// The declared column set, attributes and body paths, as the SQL executor
    /// plans with it, the form a D5 cursor pins and compares on redemption.
    /// `declared_columns` above is the same set rendered as schema columns.
    pub declared_column_set: Vec<ravel_sql::DeclaredColumn>,
    /// One page of families, ordered by name in byte order. Empty for a
    /// non-metrics signal.
    pub families: Vec<DescribeFamily>,
    /// Whether the record read for this page holds a family that sorts after
    /// the page's last one (after the request's `after_name` when the page is
    /// empty). Decided from the same read as the page, so a page that ends
    /// exactly at the record's last family says `false`.
    pub more_families: bool,
    /// Every family the record held when this call read it, not only this
    /// page's. The record is not pinned between pages, so two pages of one
    /// sequence can report different totals.
    pub families_total: usize,
    /// Why the family page is empty by construction: the signal is not
    /// metrics, or the tenant has no metric metadata record. `None` for a
    /// metrics tenant whose record was read.
    pub families_absent_reason: Option<&'static str>,
    /// The greatest ingest-hour bucket among the resolved segments, in unix
    /// hours; `None` when the resolve found no segment.
    pub ingest_watermark_hour: Option<u32>,
    /// `None` when the resolve found no segment.
    pub coverage: Option<EventTimeCoverage>,
    /// Segments the resolve returned.
    pub segments: usize,
    /// The pending erasure predicates the resolve listed for this signal.
    pub pending_erasure: Vec<ErasurePredicate>,
    /// The sum of the resolved segments' commit-record row counts
    /// (`sample_count`: samples, log records or spans). Exact for what was
    /// committed, counted before cross-segment duplicates collapse and before
    /// a pending erasure applies, so a scan can return fewer.
    pub committed_rows: u64,
    /// The instant the snapshot was resolved at, the request's
    /// `resolve_at_ns`.
    pub resolved_at_ns: i64,
    /// What the call spent: the resolve's requests and bytes. The metadata
    /// record and the tenant configuration are read through process-wide
    /// caches whose fills no request is charged for.
    pub accounting: QueryAccountingSnapshot,
}

impl QueryService {
    pub fn with_describe(mut self, state: DescribeState) -> Self {
        self.describe = Some(state);
        self
    }

    /// One signal's shape and freshness for `ravel_describe_data`, under one
    /// admission permit and one catalog resolve of the whole tenant at
    /// `request.resolve_at_ns`.
    ///
    /// The ingest watermark is the greatest `ingest_hour_bucket` over the
    /// segments that resolve returned, and is absent when it returned none.
    /// It is not the fold watermark: that one is a cost boundary that trails
    /// ingest by the seal margin, costs a HEAD read of its own, and is not a
    /// freshness signal (ADR-1374, 2026-09-13 amendment, items 4 and 8).
    ///
    /// An unknown signal and a zero limit are refused before the permit is
    /// taken, and a process built without [`DescribeState`] refuses every call
    /// as unsupported.
    ///
    /// A metrics call whose metric metadata read failed is refused as
    /// [`super::ServiceErrorKind::Unavailable`] with [`FAMILIES_READ_FAILED`],
    /// on the call whose cache miss failed and on every call the metadata
    /// cache serves from that failed read until a read succeeds. A missing
    /// record is not a failure: it answers an empty page with
    /// [`FAMILIES_NO_RECORD`].
    pub async fn describe_data(
        &self,
        tenant_hash: TenantHash,
        request: &DescribeDataRequest,
    ) -> Result<DescribeData, ServiceError> {
        let (result, audit) = self
            .describe_run(tenant_hash, request, Reads::Everything)
            .await?;
        audit.submit().await?;
        result
    }

    /// The [`DescribeData::indexed_keys`] of the logs signal alone, without the
    /// catalog resolve [`Self::describe_data`] makes, under the same admission,
    /// deadline and audit. The tenant configuration is read through a
    /// process-wide cache, so the call issues at most one store request when
    /// that cache has no fresh entry and none otherwise, and is not charged for it.
    ///
    /// A failed read with no earlier successful copy in the cache is
    /// [`super::ServiceErrorKind::Unavailable`], where [`Self::describe_data`]
    /// answers no keys. An earlier copy is answered, and marked `stale`.
    #[cfg(feature = "mcp")]
    pub(crate) async fn logs_indexed_keys(
        &self,
        tenant_hash: TenantHash,
        caller_now_ns: i64,
        deadline: Duration,
    ) -> Result<ravel_mcp::service::LogsIndexedKeys, ServiceError> {
        let request = DescribeDataRequest {
            signal: DescribeSignal::Logs.name().to_string(),
            after_name: None,
            limit: Some(1),
            resolve_at_ns: caller_now_ns,
            caller_now_ns,
            deadline,
        };
        let (result, audit) = self
            .describe_run(tenant_hash, &request, Reads::NoCatalog)
            .await?;
        audit.submit().await?;
        result.map(|data| ravel_mcp::service::LogsIndexedKeys {
            keys: data.indexed_keys.keys,
            stale: data.key_index_stale,
        })
    }

    /// [`Self::describe_data`] up to the audit submission, which the caller
    /// makes: for a tool that can still refuse the answer and records that it
    /// did. The caller must submit the returned record, and must not release
    /// the data when that fails. `Err` is a call that ended without an answer;
    /// if it ran, its record is already submitted.
    #[cfg(feature = "mcp")]
    pub(crate) async fn describe_data_unsubmitted(
        &self,
        tenant_hash: TenantHash,
        request: &DescribeDataRequest,
    ) -> Result<(DescribeData, DescribeAudit), ServiceError> {
        let (result, audit) = self
            .describe_run(tenant_hash, request, Reads::Everything)
            .await?;
        match result {
            Ok(data) => Ok((data, audit)),
            Err(err) => {
                audit.submit().await?;
                Err(err)
            }
        }
    }

    /// Run one call and build its audit record. `Err` is a call refused before
    /// it ran, which has no record.
    async fn describe_run(
        &self,
        tenant_hash: TenantHash,
        request: &DescribeDataRequest,
        reads: Reads,
    ) -> Result<(Result<DescribeData, ServiceError>, DescribeAudit), ServiceError> {
        let state = self
            .describe
            .as_ref()
            .ok_or_else(|| ServiceError::unsupported_surface("describe_data"))?;
        let signal = DescribeSignal::parse(&request.signal)?;
        let limit = match request.limit {
            None => MAX_FAMILIES_PER_PAGE,
            Some(0) => {
                return Err(ServiceError::invalid_argument(
                    "limit must be at least 1".to_string(),
                ));
            }
            Some(limit) => limit.min(MAX_FAMILIES_PER_PAGE),
        };

        let permit = self.controls.admit()?;
        let deadline = self
            .controls
            .clamp_deadline(request.deadline, state.max_deadline);
        let accounting = QueryAccounting::new();
        let live = LiveCost::new();
        live.install(&accounting);
        let guard = self
            .controls
            .usage_guard(tenant_hash, Arc::new(live.clone()));

        let span = query_span("describe_data", tenant_hash);
        let run = describe(
            state,
            tenant_hash,
            signal,
            request.after_name.as_deref(),
            limit,
            Clocks {
                resolve_at_ns: request.resolve_at_ns,
                caller_now_ns: request.caller_now_ns,
            },
            reads,
            &accounting,
        );
        let result =
            tokio::time::timeout(deadline, tracing::Instrument::instrument(run, span.clone()))
                .await
                .unwrap_or(Err(ServiceError::from_query(
                    QueryError::DeadlineExceeded { deadline },
                )));

        let status = finish_usage(guard, &result, |_| (live.snapshot(), core::zero_estimate()));

        let text = format!(
            "describe_data signal={} after_name={:?} limit={limit}",
            signal.name(),
            request.after_name
        );
        let audit = DescribeAudit {
            service: self.clone(),
            tenant_hash,
            now_ns: request.caller_now_ns,
            text,
            status,
            receipt: QueryReceipt::default(),
            cost: result.as_ref().ok().map(|data| data.accounting),
            span,
            _permit: permit,
        };
        Ok((result, audit))
    }
}

/// The audit record of one describe call that ran, not submitted yet. It holds
/// the call's admission permit, so the call counts against the ceiling until
/// its record is submitted.
#[must_use = "a describe call that ran is audited only when its record is submitted"]
pub(crate) struct DescribeAudit {
    service: QueryService,
    tenant_hash: TenantHash,
    now_ns: i64,
    text: String,
    status: QueryStatus,
    /// Empty, so the record names every field unknown, until
    /// [`Self::answer_failed`] says how the call ended.
    receipt: QueryReceipt,
    /// What a call that returned an answer spent.
    cost: Option<QueryAccountingSnapshot>,
    span: tracing::Span,
    _permit: QueryPermit,
}

impl DescribeAudit {
    /// Records that the call was answered with a failure of `class` in place
    /// of the data: the status is the caller's, not the run's, and the caller
    /// got no rows. No digest is made of a description, so the record names
    /// the digest fields unknown.
    #[cfg(feature = "mcp")]
    pub(crate) fn answer_failed(&mut self, class: ravel_mcp::envelope::FailureClass) {
        self.status = QueryStatus::Error;
        self.receipt.result = Some(ReceiptResult {
            state: ResultState::Truncated,
            digest: None,
            rows: Some(0),
            unstable: None,
        });
        receipt::answer_failed(&mut self.receipt, class);
    }

    /// Submit the record and wait for it as the audit mode requires, then
    /// record the call's cost. On an error the answer must not be released.
    pub(crate) async fn submit(self) -> Result<(), ServiceError> {
        let controls = &self.service.controls;
        controls
            .audit_with_receipt(
                self.tenant_hash,
                self.now_ns,
                &self.text,
                AUDIT_LANGUAGE,
                (0, self.now_ns),
                self.status,
                self.service.audit_subject.as_ref(),
                &self.receipt,
            )
            .await?;
        if let Some(accounting) = &self.cost {
            record_span_cost(&self.span, accounting);
            controls.record_cost(self.tenant_hash, accounting, &core::zero_estimate());
        }
        Ok(())
    }
}

/// The two instants a call runs under: a later page resolves at its cursor's
/// mint instant while its cache lookups stay on the caller's clock.
#[derive(Clone, Copy)]
struct Clocks {
    resolve_at_ns: i64,
    caller_now_ns: i64,
}

/// What a describe call reads.
#[derive(Clone, Copy)]
enum Reads {
    Everything,
    /// All but the catalog. The fields a resolve fills say what one that found
    /// no segment says, so only a caller that drops them may ask for this. A
    /// key index that rests on no read of the configuration is an error.
    #[cfg(feature = "mcp")]
    NoCatalog,
}

#[allow(clippy::too_many_arguments)]
async fn describe(
    state: &DescribeState,
    tenant_hash: TenantHash,
    signal: DescribeSignal,
    after_name: Option<&str>,
    limit: usize,
    clocks: Clocks,
    reads: Reads,
    accounting: &QueryAccounting,
) -> Result<DescribeData, ServiceError> {
    let snapshot = match reads {
        Reads::Everything => Some(
            state
                .catalog
                .resolve_with_accounting(
                    &tenant_hash,
                    signal.catalog_signal(),
                    TimeRange {
                        start_ns: 0,
                        end_ns: i64::MAX,
                    },
                    &[],
                    clocks.resolve_at_ns,
                    accounting,
                )
                .await
                .map_err(|err| ServiceError::from_query(QueryError::from(err)))?,
        ),
        #[cfg(feature = "mcp")]
        Reads::NoCatalog => None,
    };

    let segments = snapshot
        .as_ref()
        .map_or(&[][..], |snapshot| &snapshot.segments[..]);
    let ingest_watermark_hour = segments.iter().map(|s| s.ingest_hour_bucket).max();
    let coverage = segments
        .iter()
        .map(|s| s.min_event_ts_ns)
        .min()
        .zip(segments.iter().map(|s| s.max_event_ts_ns).max())
        .map(|(min_event_ts_ns, max_event_ts_ns)| EventTimeCoverage {
            min_event_ts_ns,
            max_event_ts_ns,
        });
    let committed_rows = segments
        .iter()
        .fold(0u64, |rows, s| rows.saturating_add(s.sample_count));
    let pending_erasure = snapshot
        .as_ref()
        .map(snapshot_pending_erasure_predicates)
        .unwrap_or_default();

    let (families, families_total, more_families, families_absent_reason) = match signal {
        DescribeSignal::Metrics => {
            let record = state.metadata_cache.get(tenant_hash).await;
            if record.read_failed() {
                return Err(read_failed(FAMILIES_READ_FAILED));
            }
            let mut entries: Vec<_> = record.iter().collect();
            entries.sort_by(|a, b| a.family_name.as_bytes().cmp(b.family_name.as_bytes()));
            let mut remaining = entries.iter().filter(|entry| {
                after_name.is_none_or(|after| entry.family_name.as_bytes() > after.as_bytes())
            });
            let page: Vec<_> = remaining
                .by_ref()
                .take(limit)
                .map(|entry| DescribeFamily {
                    name: entry.family_name.clone(),
                    kind: entry.kind,
                    unit: entry.unit.clone(),
                    help: entry.help.clone(),
                })
                .collect();
            let more = remaining.next().is_some();
            let absent = record.record_absent().then_some(FAMILIES_NO_RECORD);
            (page, entries.len(), more, absent)
        }
        DescribeSignal::Logs | DescribeSignal::Traces => {
            (Vec::new(), 0, false, Some(FAMILIES_METRICS_ONLY))
        }
    };

    #[cfg(feature = "mcp")]
    let mut key_index_stale = false;
    let (declared_column_set, declared_columns, indexed_keys) = match signal {
        DescribeSignal::Logs => {
            let declared_set = state
                .declared_columns
                .declared_columns(tenant_hash, clocks.caller_now_ns)
                .await;
            let key_index = match reads {
                Reads::Everything => {
                    state
                        .declared_columns
                        .key_index(tenant_hash, clocks.caller_now_ns)
                        .await
                }
                #[cfg(feature = "mcp")]
                Reads::NoCatalog => {
                    let (key_index, backing) = key_index_with_backing(
                        state.declared_columns.as_ref(),
                        tenant_hash,
                        clocks.caller_now_ns,
                    )
                    .await;
                    if backing == KeyIndexBacking::Unread {
                        return Err(read_failed(TENANT_CONFIG_UNREAD));
                    }
                    key_index_stale = backing == KeyIndexBacking::Stale;
                    key_index
                }
            };
            let schema = ravel_sql::checked_logs_schema(&declared_set).map_err(|err| {
                ServiceError::from_sql(ravel_sql::SqlError::from(err), tenant_hash)
            })?;
            let declared = schema
                .fields()
                .iter()
                .skip(ravel_sql::FIRST_DECLARED_COL)
                .zip(&declared_set)
                .map(|(field, declared)| DescribeColumn {
                    body_path: declared.body_path().map(<[String]>::to_vec),
                    ..column(field.name(), field.data_type(), field.is_nullable())
                })
                .collect();
            (declared_set, declared, tenant_key_index(key_index))
        }
        DescribeSignal::Traces => (
            Vec::new(),
            Vec::new(),
            IndexedKeys {
                keys: vec![ravel_rspan::key_index::TRACE_ID_FIELD.to_string()],
                source: IndexedKeysSource::SpanFormat,
            },
        ),
        DescribeSignal::Metrics => (
            Vec::new(),
            Vec::new(),
            IndexedKeys {
                keys: Vec::new(),
                source: IndexedKeysSource::None,
            },
        ),
    };

    Ok(DescribeData {
        signal,
        table: signal.table(),
        fixed_columns: fixed_columns(signal),
        declared_columns,
        declared_column_set,
        indexed_keys,
        #[cfg(feature = "mcp")]
        key_index_stale,
        families,
        more_families,
        families_total,
        families_absent_reason,
        ingest_watermark_hour,
        coverage,
        segments: segments.len(),
        pending_erasure,
        committed_rows,
        resolved_at_ns: clocks.resolve_at_ns,
        accounting: accounting.snapshot(),
    })
}

/// A metric metadata or tenant configuration read that failed, as the
/// retryable class rather than an empty answer the caller would read as "none".
/// Neither cache says why the read failed, so a decode failure on a corrupt
/// record is reported the same way as a store fault.
fn read_failed(message: &str) -> ServiceError {
    ServiceError::new(
        ServiceErrorKind::Unavailable,
        ApiError {
            status: StatusCode::SERVICE_UNAVAILABLE,
            error_type: "unavailable",
            message: message.to_string(),
        },
    )
}

fn fixed_columns(signal: DescribeSignal) -> Vec<DescribeColumn> {
    let schema = match signal {
        DescribeSignal::Metrics => ravel_sql::public_schema(),
        DescribeSignal::Logs => ravel_sql::logs_schema(),
        DescribeSignal::Traces => ravel_sql::spans_schema(),
    };
    schema
        .fields()
        .iter()
        .map(|field| column(field.name(), field.data_type(), field.is_nullable()))
        .collect()
}

fn column(name: &str, data_type: &impl std::fmt::Display, nullable: bool) -> DescribeColumn {
    DescribeColumn {
        name: name.to_string(),
        data_type: data_type.to_string(),
        nullable,
        body_path: None,
    }
}

fn tenant_key_index(declaration: KeyIndexDeclaration) -> IndexedKeys {
    let mut keys = declaration.columns;
    if declaration.trace_id {
        keys.push(ravel_logseg::key_index::TRACE_ID_FIELD.to_string());
    }
    IndexedKeys {
        keys,
        source: IndexedKeysSource::TenantKeyIndex,
    }
}
