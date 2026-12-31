//! Query engine: snapshot resolve, segment pruning, footer-first reads,
//! sample iterators feeding the PromQL evaluator (ADR-0006).

#[cfg(test)]
mod cache_correctness;
mod config;
pub mod count_index_read;
mod diagnostic;
pub mod distrib;
mod engine;
pub mod erasure;
mod error;
pub mod exemplar_read;
mod fetcher;
pub mod http;
pub mod io_shape;
pub mod key_index_route;
mod limiter;
mod log_fetcher;
pub mod log_series;
mod phase_accounting;
mod query_admission;
#[cfg(test)]
pub(crate) mod read_gate_test_support;
mod refetch;
mod request_budgets;
mod reserved_bytes;
mod segment_admission;
pub mod span_fetcher;
#[cfg(test)]
pub(crate) mod test_tracing;
mod timings;

pub use config::{
    ALERT_DELIVERY_SLACK, BUDGETED_REQUESTS_PER_UNSEALED_FLUSH, ByteLimit,
    COST_BASED_RANGED_REQUESTS, CacheAdmission, DEFAULT_BUDGET_REFERENCE_SHARDS, DEFAULT_DEADLINE,
    DEFAULT_FETCH_CONCURRENCY, DEFAULT_LOG_MAX_FETCH_RUN_BYTES,
    DEFAULT_LOGS_SPECULATIVE_OPEN_BYTES, DEFAULT_LOGS_SPECULATIVE_OPEN_REQUESTS,
    DEFAULT_MAX_SAMPLES, DEFAULT_MAX_SEGMENTS, DEFAULT_MAX_SERIES, EngineConfig, EngineConfigError,
    FOLD_STALL_ALERT_FOR, IoBudgetConfig, LATENCY_FIRST_MEASURED_CONCURRENCY, LogsFetchPolicy,
    MAX_REQUESTS_PER_UNSEALED_FLUSH, REFERENCE_CLOCK_SKEW_ALLOWANCE, REFERENCE_FOLD_INTERVAL,
    REFERENCE_FOLD_SAFETY_MARGIN, REFERENCE_HEAD_CACHE_TTL, REFERENCE_MAX_FLUSH_LIFETIME,
    REQUEST_BUDGET_FIXED_OVERHEAD, REQUESTS_PER_UNSEALED_FLUSH, RateTerm, RequestBudgetParts,
    RequestLimit, ResolvedLogsFetch, SealMargin, covered_span, derive_max_s3_requests,
    derive_max_s3_requests_for, fold_lag_tail_threshold, healthy_tail_max, request_budget_parts,
    resolve_logs_fetch,
};
pub use diagnostic::{
    MAX_DIAGNOSTIC_RECORD_BYTES, NoopQueryDiagnosticSink, QueryDiagnosticGuard,
    QueryDiagnosticRecord, QueryDiagnosticSink, QueryEndpoint, parse_query_id, query_id_hex,
};
/// Test support only: a store that simulates the HTTP requests behind a GET
/// call (ADR-5171), built only with the `test-support` feature.
#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub mod tally_test_support;
/// Test and bench support only: the sample fold's R5 measurement hooks
/// (issue #4530), built only with the `test-support` feature.
#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub use engine::run_fold_support;
pub use engine::{
    Coverage, LiveQueryAccounting, QueryEngine, QueryStats, ResolvedLane,
    snapshot_erasure_predicates,
};
pub use error::{FOLD_LAST_SUCCESS_GAUGE, FoldLag, QueryError};
pub use fetcher::{
    CacheFetchError, DEFAULT_SUFFIX_LEN, DEFAULT_WHOLE_OBJECT_THRESHOLD, FetchError, FetchStats,
    FetchedSeries, FetchedSeriesSoa, MAX_GETS_PER_L0_SEGMENT_FETCH,
    MAX_PAGE_RANGE_GETS_PER_L0_SEGMENT, ReadCache, SamplePriority, SegmentFetcher,
    unsupported_value_kind_message, unsupported_version_message,
};
pub use limiter::{GetLimiter, GetLimiterClosed};
pub use log_fetcher::{
    AssemblyBufferStats, BlockRangeFetcher, BlockRangeStats, BlockStatsReport, CarriedFooter,
    CarriedPlanSections, CarriedWholeObject, ColumnarBlockOutcome, CoverageVerdict,
    CoverageVerdictSink, DEFAULT_LOG_COALESCE_GAP, DEFAULT_LOG_COVERAGE_THRESHOLD,
    DEFAULT_LOG_MAX_CONCURRENT_GETS, DEFAULT_LOG_REQUEST_COST_BYTES, DEFAULT_LOG_SUFFIX_LEN,
    DEFAULT_LOG_WHOLE_OBJECT_THRESHOLD, GetTimings, KeyEquals, KeyIn, KeyedSegmentPlan,
    LOG_SUFFIX_FLOOR_BYTES, LOG_SUFFIX_SIZE_DIVISOR, LogFetchError, LogFetchOutput,
    LogLeafRangeReader, LogObjectBytes, LogQuery, LogSegmentFetcher, LogSegmentScan, MeasuredGets,
    PlanSections, ProbeMissCounter, ProbeMissCounts, ProbePhase, ReadBound, ReadPhases,
    RequestCost, RowBlockOutcome, SegmentPlan, StreamAttrEquals, WHOLE_OBJECT_REQUEST_MULTIPLE,
    WantedBytes, WantedOpen, WantedReads, derive_suffix_len, log_key_in_set, log_key_set,
};
pub use phase_accounting::{
    PhaseAccounting, PhaseAccountingSnapshot, PhaseWireByteCounter, PhaseWireByteCounts,
    PlanWireSplit, ProbeWireSplit, QueryPhase, UnattributedGets, WireKind,
};
pub use query_admission::{
    QueryAdmissionController, QueryConcurrencyLimit, QueryPermit, QueryRejected,
    query_admission_snapshot_key, reconcile_query_admission_once,
};
/// The duplicate-sample order, which lives with the merge that applies it.
pub use ravel_segment::merge::{DedupKey, serves_over};
pub use refetch::{
    REFETCH_MAX_INTERVALS, REFETCH_MAX_INTERVALS_PER_OBJECT, RefetchCause, RefetchCounts,
    RefetchPartition, RefetchScope, RefetchTracker,
};
pub use request_budgets::{EffectiveBudgets, RequestBudgets};
pub use segment_admission::{
    RequestBudget, SegmentAdmission, admit, request_budget_exceeded, resolved_fold_lag,
    resolved_unsealed_tail,
};
pub use span_fetcher::{
    KeyIndexPruning, SpanFetchError, SpanFetchOutput, SpanRow, SpanSegmentFetcher,
};
pub use timings::{
    FallbackReason, QueryRoute, QueryStage, QueryTimings, QueryTrace, TimingsSnapshot,
};
