//! Errors surfaced by the ravel-sql pipeline, and the redaction boundary
//! between their full server-side detail and what a client may see.
//!
//! Every fetch/decode failure is a hard, typed error carried across the
//! DataFusion boundary as `DataFusionError::External` so no operator ever
//! observes partial or silently-wrong data (docs/consistency-model.md
//! "never silent partial results").
//!
//! # Redaction
//!
//! `/api/v1/sql` is a second, independent error-to-HTTP boundary alongside
//! the PromQL one in crates/ravel-query/src/http/error.rs, and it carries
//! the same obligation. Two distinct leak sources meet here:
//!
//! - Storage-layer faults. Their `Display` embeds the physical object key,
//!   the tenant hash inside that key, and raw backend error text. The
//!   tenant-hashed key layout exists precisely to keep the physical layout
//!   opaque (ADR-0009), so none of it may reach a client body.
//! - DataFusion planning and execution errors. Their `Display` embeds
//!   schema fragments, column lists, resolved plan nodes, and (through
//!   `DataFusionError::External`) whatever a wrapped ravel error carried --
//!   including, transitively, an object key. Echoing them verbatim would
//!   reopen the same hole from the other side.
//!
//! [`SqlError::client_message`] is the single place that decides what a
//! caller sees: a fixed, class-specific string per [`ErrorClass`], with the
//! full `Display` left intact for the server to log. The endpoint logs
//! `%err` and returns `client_message()`; it never formats the error itself.
//!
//! Two classes are deliberately *not* redacted, matching the PromQL path:
//! validation errors (which quote only the caller's own SQL) and budget
//! errors (which carry only counts and limits an operator needs).

use datafusion::error::DataFusionError;
use ravel_catalog::{
    CatalogError, LoadColumnStatsError, SnapshotFormatError, head_format_version_is_newer,
};
use ravel_commit::erasure::ErasureError;
use ravel_commit::record::RecordError;
use ravel_cpu_gate::CpuGateError;
use ravel_object_store::StoreError;
use ravel_parquet::{ParquetReadError, ParquetTableError};
use ravel_query::{
    FetchError, FoldLag, LogFetchError, unsupported_value_kind_message, unsupported_version_message,
};

use crate::parquet::ParquetQueryError;
use crate::spans_fetcher::SpanFetchError;
use crate::validate::ValidationError;

/// Stable client message for a data-integrity fault (corrupt segment,
/// unreconstructable or mismatched commit record). Full detail, including
/// the object key, is logged server-side only.
pub const MSG_CORRUPT: &str = "stored data failed integrity validation";

/// Stable client message for a transient storage-layer fault (object-store
/// error, changed etag between reads, invalidated snapshot).
pub const MSG_UNAVAILABLE: &str = "upstream storage temporarily unavailable";

/// Stable client message for a `min_commit_token` that did not resolve.
pub const MSG_UNSATISFIABLE: &str = "requested commit token is not yet visible; retry";

/// Stable client message for a DataFusion planning failure. Deliberately
/// says nothing about which column, type, or plan node was at fault: those
/// strings carry schema detail. The full error is logged server-side.
///
/// It names no table at all: a `Plan` error is built from a bare
/// `DataFusionError` in `crate::executor::plan_error`, which has no handle on
/// which table the failed query targeted, and a query against any registered
/// table can fail to plan like any other (an unregistered function, an
/// unknown column). Naming a subset would point a client at the wrong table,
/// which is what happened while this text said "samples or logs" and the
/// registered set grew.
///
/// This doc cited the `attrs['k']` subscript gap as the example until
/// `crate::map_field_planner` closed it. The reason for staying
/// table-neutral never depended on that particular gap, so only the example
/// changed.
pub const MSG_PLAN: &str =
    "the SQL query could not be planned; check that it uses only the v1 subset";

/// Stable client message for a DataFusion execution failure that is not one
/// of the classes above.
pub const MSG_EXECUTION: &str = "the SQL query failed during execution";

/// Stable client message for an internal invariant violation. These are
/// bugs; the caller gets nothing actionable and the server logs everything.
pub const MSG_INTERNAL: &str = "internal query engine error";

/// Substring DataFusion embeds in the `ResourcesExhausted` a spill-capable
/// operator raises when the pool refuses its `try_grow` and the disk manager
/// is disabled (ADR-0102 decision 3): an external sort raises
/// `"Memory Exhausted while Sorting (DiskManager is disabled)"`, a
/// `RepartitionExec` output channel `"... while SpillPool (DiskManager is
/// disabled)"`.
///
/// The text names the operator that HOLDS the reservation it could not grow
/// (the exchange, the sorter), not the consumer that FILLED the pool (the
/// aggregate hash tables), and carries no byte figures. On its own it
/// misattributes the exhaustion and tells the caller nothing about how close
/// to the limit the query was. [`SqlError::resources_exhausted_reattributed`]
/// rewrites it from the pool's own occupancy at the moment of refusal.
pub const MSG_SPILL_DISABLED_MARKER: &str = "DiskManager is disabled";

/// Substring DataFusion embeds in the IO error its spill writer raises when a
/// write would push the query's scratch past `max_temp_directory_size`
/// (`FileSpillWriter::write`, datafusion-execution 55.2.0). Ravel sets that
/// ceiling from [`SpillConfig::max_bytes`](crate::SpillConfig), so this marker
/// is how the per-query scratch quota's own trip is told apart from a scratch
/// volume that could not be written, which reaches the same error variants.
///
/// The upstream text ends by suggesting the caller raise
/// `datafusion.runtime.max_temp_directory_size`, a knob no Ravel client can
/// reach, so the message is replaced rather than echoed
/// ([`SqlError::spill_budget_exhausted`]).
pub const MSG_SPILL_QUOTA_MARKER: &str =
    "The used disk space during the spilling process has exceeded";

/// Stable client message for a spill scratch area that could not be used: the
/// configured directory is missing, is not a directory, is unwritable, or the
/// volume behind it is full. The server-side detail names the path, which is
/// deployment layout a client never sees, so only this fixed string is
/// returned (the same treatment [`MSG_UNAVAILABLE`] gets, for the same
/// reason).
pub const MSG_SPILL_UNAVAILABLE: &str =
    "query scratch storage is unavailable; the query was not run to a partial result";

/// The client-visible class of a [`SqlError`]. The HTTP layer maps this to
/// a status code and an error-type tag; it never inspects the error itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorClass {
    /// The request is malformed or outside the accepted SQL subset. 400.
    BadRequest,
    /// The request is well-formed but cannot be served, for a reason other
    /// than a budget: for example a planning or execution failure, a result
    /// the requested encoding cannot carry, an object outside this build's
    /// reader window, or unusable spill scratch. 422.
    Unsupported,
    /// A well-formed request refused by a per-query, per-tenant or process
    /// budget, memory included, so a smaller request may succeed. 422, like
    /// [`ErrorClass::Unsupported`]; the MCP tools report it as its own
    /// failure class.
    BudgetExceeded,
    /// A transient storage-layer fault. 503.
    Unavailable,
    /// The wall deadline expired. 504.
    Timeout,
    /// A permanent data-integrity fault: a corrupt stored object, a decode
    /// that failed or panicked on it, or a fetched object that does not match
    /// the request. The fault is in the stored data or in this build's
    /// ability to read it, so the same request to the same build fails the
    /// same way; it is kept apart from [`ErrorClass::Unavailable`]. 500.
    Internal,
}

/// A ravel-sql execution error.
#[derive(Debug, thiserror::Error)]
pub enum SqlError {
    /// The request failed the read-only single-statement gate or the v1
    /// subset check, before any planning (crate::validate).
    #[error(transparent)]
    Validation(#[from] ValidationError),

    /// The statement names two or more of the signal tables (`samples`,
    /// `logs`, `spans`, `alerts`, `audit`) on an entry point that plans
    /// against one snapshot: the single-snapshot pinned entries, and ES|QL,
    /// whose one-table rule is its own (ADR-2887) and unchanged by ADR-2904.
    /// The HTTP SQL statement path (ADR-2904 decision 1) and Flight SQL, which
    /// pins one segment group per signal (decision 10), run such a statement
    /// instead. Refused from the statement text before any catalog resolve.
    /// Its text names only the fixed table names and the two surfaces -- no
    /// server state -- so it is safe to return verbatim, like a validation
    /// error, and maps to HTTP 400.
    #[error(
        "this query surface reads at most one of the samples, logs, spans, \
         alerts, audit and exemplars tables per statement; send a statement \
         that joins two of them to POST /api/v1/sql or Flight SQL"
    )]
    CrossSignalQuery,

    /// The statement names more than one base table, at most one of them a
    /// signal table, on a surface that reads one table per statement: the
    /// MCP SQL tools ([`crate::refuse_several_tables`]). Two signal tables
    /// are [`SqlError::CrossSignalQuery`] instead. Refused from the statement
    /// text before any store or catalog request. Its text echoes no table
    /// name and no server state, so it is safe to return verbatim; HTTP 400.
    #[error(
        "this query surface reads one table per statement; send a statement \
         that joins two or more tables to POST /api/v1/sql or Flight SQL"
    )]
    OneTablePerStatement,

    /// A Flight SQL ticket that pins one snapshot (version 8 or 9) carries a
    /// statement naming two or more signal tables. GetFlightInfo mints such a
    /// statement as version 10, one segment group per signal (ADR-2904
    /// decision 10), so this ticket was not minted by this server's
    /// GetFlightInfo for that statement. Refused at DoGet before any store
    /// request; the text names no server state; INVALID_ARGUMENT.
    #[error(
        "this Flight SQL ticket pins one signal table's snapshot but its \
         statement reads more than one of the samples, logs, spans, alerts, \
         audit and exemplars tables; call GetFlightInfo again for a fresh ticket"
    )]
    TicketPinsOneSignal,

    /// A request with `row_window` set reached the two-step pinned path
    /// (`resolve_pinned`, then a `plan_pinned*` entry), whose plan carries no
    /// row window. Refused before any store request, rather than returning
    /// rows outside the window; the text names no server state; HTTP 400.
    #[error(
        "a row window cannot be applied on the pinned plan path; send the \
         request to POST /api/v1/sql, or filter on the event-time column in \
         the statement"
    )]
    RowWindowNotPinned,

    /// A version 10 Flight SQL ticket whose segment groups name a different
    /// set of signal tables than its statement reads. Refused at DoGet, or at
    /// a multi-lane pinned entry whose lanes do not match the statement,
    /// before any store request; the text names only the fixed table names;
    /// INVALID_ARGUMENT.
    #[error(
        "the pinned signal tables ({pinned}) are not the signal tables this \
         statement reads ({tables}); call GetFlightInfo again for a fresh \
         ticket"
    )]
    PinnedSignalsMismatch {
        /// The pinned signal table names, comma-separated.
        pinned: String,
        /// The statement's signal table names, comma-separated.
        tables: String,
    },

    /// An unqualified `min_commit_token` on a statement that names two or
    /// more signal tables: the token does not say which table it bounds
    /// (ADR-2904 decision 3). Refused from the request alone, before any
    /// catalog resolve. `tables` lists the statement's signal tables in lane
    /// order; the text names no server state; HTTP 400.
    #[error(
        "an unqualified min_commit_token is ambiguous on a statement that reads \
         more than one of the samples, logs, spans, alerts, audit and \
         exemplars tables; qualify min_commit_token with one of {tables}, as <table>:<token>"
    )]
    CommitTokenNeedsQualifier {
        /// The statement's signal table names, comma-separated.
        tables: String,
    },

    /// A `min_commit_token` qualified with a name that is not one of the
    /// signal tables the statement reads: another signal table, a Parquet
    /// table, or no table at all. The match is exact against the lower-case
    /// table names. Refused before any catalog resolve. `qualifier` is the
    /// caller's own text, cut to 64 bytes; HTTP 400.
    #[error(
        "min_commit_token qualifier {qualifier:?} is not a signal table this \
         statement reads ({tables}); a qualifier must equal one of those \
         lower-case table names exactly"
    )]
    CommitTokenQualifierNotRead {
        /// The caller's qualifier, truncated to 64 bytes on a char boundary.
        qualifier: String,
        /// The statement's signal table names, comma-separated, or `none`.
        tables: String,
    },

    /// A `min_commit_token` on a statement that names no signal table but
    /// does name another table (a Parquet table, or a name that turns out to
    /// be no table). A token bounds a signal table's catalog snapshot, and a
    /// Parquet table has none, so the token could not be honoured. Refused
    /// from the statement text, before the lake is read. The text names no
    /// server state; HTTP 400.
    #[error(
        "min_commit_token applies to the samples, logs, spans, alerts, audit and \
         exemplars tables, and this statement reads none of them (a Parquet table has no \
         commit tokens); send it without min_commit_token"
    )]
    CommitTokenOnParquetStatement,

    /// The query names more than [`crate::MAX_STATEMENT_TABLE_NAMES`]
    /// distinct base tables besides the six signal tables. Each could be a
    /// Parquet table, which only a LIST of its manifest prefix tells, so this
    /// is rejected from the statement text before any manifest is listed. Its
    /// text carries only the two counts, so it is returned verbatim and maps
    /// to HTTP 400.
    #[error(
        "a SQL query may name at most {max} distinct tables besides samples, logs, spans, \
         alerts, audit and exemplars; this one names {count}"
    )]
    TooManyTables { count: usize, max: usize },

    /// A statement that reads two or more tables declares a relation alias, a
    /// derived-table alias or a CTE name equal to a table its session
    /// registers, or to a signal table name, under the planner's identifier
    /// rules (ADR-2904, LIKE-scope amendment, #3026). A qualifier then names a
    /// relation that is not that table. `FROM logs AS logs` is not refused: it
    /// still names the logs relation. Refused from the statement text before
    /// any catalog resolve. `name` is the caller's own text and `table` the
    /// table name it equals, each cut to 64 bytes; HTTP 400.
    #[error(
        "{kind} {name:?} shadows the table {table}; in a statement that reads more \
         than one table, an alias or CTE name may not equal a table name: rename it"
    )]
    ShadowedTableName {
        /// What declared the name: `relation alias`, `derived table alias` or
        /// `CTE name`.
        kind: &'static str,
        /// The declared name as written, truncated to 64 bytes on a char
        /// boundary.
        name: String,
        /// The table name it shadows, truncated to 64 bytes on a char
        /// boundary.
        table: String,
    },

    /// Snapshot resolution failed.
    #[error("snapshot resolution failed: {0}")]
    Catalog(#[from] CatalogError),

    /// Loading the ADR-0850 column-statistics object for the metadata-only
    /// aggregate path failed. Every ordinary miss (nothing folded yet, no
    /// column-stats ref, a `NotFound` or retryable GET error, a decode error)
    /// already degrades to `Ok(None)` inside
    /// [`ravel_catalog::Catalog::load_column_stats`] and never reaches here.
    /// Three conditions surface as this variant instead: a genuinely
    /// unparseable HEAD or part, an ADR-0050 §2 tenant-hash isolation
    /// breach, and (issue #1976) a non-retryable GET failure on the HEAD or
    /// a resolved stats object, such as `AccessDenied` from a missing IAM
    /// read grant. All three are treated as the same class of fault as
    /// [`SqlError::Catalog`], not silently absorbed into "no statistics".
    #[error("column statistics load failed: {0}")]
    ColumnStats(#[from] LoadColumnStatsError),

    /// A segment fetch or decode failed mid-scan.
    #[error("segment fetch failed: {0}")]
    Fetch(#[from] FetchError),

    /// An RLOG log-segment fetch or decode failed mid-scan (the `logs` table's
    /// sibling of [`SqlError::Fetch`]). Its `Display` embeds the
    /// object key, so it redacts the same way [`SqlError::Fetch`] does.
    #[error("log segment fetch failed: {0}")]
    LogFetch(#[from] LogFetchError),

    /// An RSPAN span-segment fetch or decode failed mid-scan (the `spans`
    /// table's sibling of [`SqlError::Fetch`]). Its `Display`
    /// embeds the object key, so it redacts the same way [`SqlError::Fetch`]
    /// does.
    #[error("span segment fetch failed: {0}")]
    SpanFetch(#[from] SpanFetchError),

    /// A record's canonical `stream_attrs` blob failed to decode during the
    /// scan's stream-attribute re-verification or `attrs`-column build
    /// (crate::logs_scan). This is the same data-integrity fault as the
    /// fetcher's own [`LogFetchError::Corrupt`] path -- a stored blob that
    /// failed integrity -- just detected one layer up, so it surfaces with the
    /// identical client class ([`ErrorClass::Internal`]) and message
    /// ([`MSG_CORRUPT`]) rather than collapsing into a generic internal error.
    /// The detail string carries no object key or tenant data and is logged
    /// server-side only.
    #[error("corrupt stream_attrs blob: {0}")]
    CorruptStreamAttrs(String),

    /// A fetched run contradicts an invariant the merge relies on, such as a
    /// per-sample dedup priority column not parallel to its samples
    /// (`ravel_query::QueryError::PrioritySampleCountMismatch`). The PromQL
    /// path answers the same fault as a retryable unavailable, so this takes
    /// [`ErrorClass::Unavailable`] and [`MSG_UNAVAILABLE`]; the detail carries
    /// only counts and is logged server-side.
    #[error("fetched run violates a merge invariant: {0}")]
    RunInvariant(ravel_query::QueryError),

    /// A statement over Parquet tables (ADR-2040) was refused, or one of its
    /// reads failed. [`crate::ParquetQueryError`] decides its own class and
    /// what of its text a client may see.
    #[error(transparent)]
    Parquet(Box<ParquetQueryError>),

    /// A pinned segment vanished and the re-resolve-and-retry contract was
    /// exhausted (docs/consistency-model.md).
    #[error("the pinned snapshot was invalidated during execution")]
    SnapshotInvalidated,

    /// The query wall deadline expired. Partial state is discarded.
    #[error("query exceeded its {millis} ms wall deadline")]
    DeadlineExceeded { millis: u64 },

    /// The post-dedup row count exceeded the configured `max_samples`
    /// budget (docs/query-engine.md "Budgets").
    #[error("query materialized too many samples: {count} exceeds max {max}")]
    TooManySamples { count: usize, max: usize },

    /// The resolved snapshot has more segments than `max_segments`.
    #[error("query fans out over too many segments: {count} exceeds max {max}")]
    TooManySegments { count: usize, max: usize },

    /// The distinct `series_id` count exceeded `max_series` while a scan
    /// partition was still building its runs. `count` is
    /// the distinct count observed by the one partition that tripped, not a
    /// cross-partition total; see crate::scan module doc.
    #[error("query matches too many series: {count} exceeds max {max}")]
    TooManySeries { count: usize, max: usize },

    /// The per-tenant bytes-scanned budget was exhausted mid-scan while a
    /// partition was still fetching segments (ADR-0061 decision 1). Distinct from [`SqlError::ResourcesExhausted`]: that bounds the
    /// query's decoded-memory pool, this bounds total S3 bytes scanned, a
    /// different resource, and the ADR requires the two stay distinguishable.
    /// Mirrors `ravel_query::QueryError::TooManyBytesScanned` so both query
    /// languages surface the same trip the same way. `scanned` and `max` are
    /// byte counts an operator needs, no server state, so it is echoed
    /// verbatim like the other budget errors.
    #[error("query scanned too many bytes: {scanned} exceeds max {max}")]
    TooManyBytesScanned { scanned: u64, max: u64 },

    /// The per-tenant S3 request budget was exhausted mid-scan, checked incrementally against
    /// `QueryAccounting::total_s3_requests()` at the same checkpoints as
    /// [`SqlError::TooManyBytesScanned`]. Mirrors
    /// `ravel_query::QueryError::RequestBudgetExceeded` so both query
    /// languages surface the same trip the same way; `requests` and `max`
    /// are counts an operator needs, no server state, so it is echoed
    /// verbatim like the other budget errors. `fold_lag` is the same
    /// `ravel_query::FoldLag` the wrapped refusal carried (ADR-1306 decision
    /// 6): a tail longer than a fold that is keeping up can leave renders the
    /// tail length and the fold-liveness gauge here too, so a SQL caller reads
    /// the same cause a PromQL caller does. It names no server state either: a
    /// duration and a metric name. Only the resolve-boundary check in
    /// `executor.rs` resolves a verdict; the per-segment check in `scan.rs`
    /// builds its budget from the session config alone and always renders the
    /// plain message. `table` names the signal table whose lane was refused
    /// when the statement names more than one (ADR-2904 decision 6), and is
    /// `None`, rendering nothing, otherwise.
    #[error(
        "query issued {requests} S3 requests, exceeding the budget of {max}{fold_lag}{}",
        lane_suffix(.table)
    )]
    RequestBudgetExceeded {
        requests: u64,
        max: u64,
        fold_lag: FoldLag,
        table: Option<&'static str>,
    },

    /// The per-query or per-tenant byte budget was exhausted. The detail is
    /// the pool's own message: byte counts and limits, and the names of the
    /// asking and holding memory consumers, which are operator names.
    #[error("query memory budget exhausted: {0}")]
    ResourcesExhausted(String),

    /// The query's per-query scratch (spill) quota was exhausted (ADR-0954).
    /// A sibling of [`SqlError::ResourcesExhausted`] rather than a reuse of it:
    /// the memory budget and the scratch budget are independently enforced, and
    /// an operator reading "this query needed more disk than it was allowed"
    /// must not have to guess which of the two limits it was. Carries only
    /// byte counts and the configured quota, so it echoes verbatim like the
    /// other budget errors.
    #[error("query scratch budget exhausted: {0}")]
    SpillBudgetExhausted(String),

    /// Spill was configured and the query was eligible for it, but the scratch
    /// area could not be used: the directory is missing, is not a directory, is
    /// unwritable, or the volume behind it is out of space (ADR-0954). The
    /// detail names the configured path and is logged server-side only; the
    /// client sees [`MSG_SPILL_UNAVAILABLE`].
    ///
    /// Distinct from [`SqlError::SpillBudgetExhausted`]: that is the query
    /// asking for more scratch than its quota allows, this is the scratch not
    /// being there at all. Both fail the query outright; neither returns a
    /// partial result.
    #[error("spill scratch unavailable: {0}")]
    SpillUnavailable(String),

    /// DataFusion could not plan the query. The payload is the full
    /// DataFusion message, kept for the server-side log only; it can carry
    /// schema and column detail and is never returned to a client.
    #[error("SQL planning failed: {0}")]
    Plan(String),

    /// DataFusion failed while executing the plan. Same redaction rule as
    /// [`SqlError::Plan`].
    #[error("SQL execution failed: {0}")]
    Execution(String),

    /// An invariant inside the pipeline was violated (schema mismatch,
    /// downcast failure). These are bugs, not input errors.
    #[error("internal ravel-sql error: {0}")]
    Internal(String),

    /// A plan lowered by a non-SQL front end named a node, table or function
    /// the session does not admit (crate::statement). The front end built a
    /// plan it should not have, so this is an engine fault, not an input
    /// error; the detail names plan internals and is never returned to a
    /// client.
    #[error("lowered plan refused: {0}")]
    PlanNotAdmitted(String),

    /// A result cell the JSON encoding cannot represent: a type with no JSON
    /// form, or a value of an encodable type outside what that form can hold
    /// (a timestamp past the i64 nanosecond range, a date outside years 0000
    /// to 9999). The query was valid and Arrow IPC carries the value exactly,
    /// so this is the caller's choice of encoding, not an engine fault. The
    /// fields name only the result column, its Arrow type and a fixed reason,
    /// never the value, so the text is safe to return to the client.
    #[error(
        "column \"{column}\" of type {data_type} cannot be encoded as JSON: {reason}; \
         request the Arrow IPC format to read it exactly"
    )]
    UnencodableResult {
        column: String,
        data_type: String,
        reason: &'static str,
    },

    /// An integer `sum` whose exact total does not fit its result type
    /// (`Int64` for signed input, `UInt64` for unsigned), raised by the
    /// checked `sum` UDAF (crate::sum) instead of returning a wrapped value.
    /// The query was valid; its data is out of the result type's range. The
    /// text names only the aggregate and the result type, never a value, so
    /// it is safe to return to the client; 422.
    #[error(
        "aggregate sum overflowed its {result_type} result type: the exact integer total \
         is out of range, and no wrapped value is returned; cast the argument to DOUBLE \
         for an approximate sum"
    )]
    IntegerSumOverflow { result_type: &'static str },

    /// A DataFusion operator panicked while the query's stream was being
    /// polled, and [`crate::PinnedStream`] unwound it into an error rather
    /// than letting it escape (issue #737).
    ///
    /// This is the last line, not a design: a panic that reaches here is a bug
    /// in an operator or in a kernel it calls, and the fix belongs where the
    /// panic is raised. What the boundary guarantees is that one query's bug
    /// cannot take down the task serving it, or the process. The payload is
    /// the panic message, which can quote arbitrary values an operator was
    /// holding, so it redacts like [`SqlError::Internal`] and reaches the
    /// server log only.
    #[error("a query operator panicked: {0}")]
    OperatorPanic(String),

    /// Reconstructed from a `DataFusionError::Shared` (checkpoint review
    /// finding, not in the original design): DataFusion wraps some errors
    /// in an `Arc` to hand the same error to multiple stream consumers, so
    /// the original `SqlError` cannot be moved out of it. `classify_shared`
    /// (crate::executor) captures this variant's `class()`/`client_message()`
    /// from the original error *before* it is behind the `Arc`, so a
    /// `TooManySamples` or `ResourcesExhausted` that happens to cross a
    /// `Shared` boundary still keeps its own class and text instead of
    /// collapsing into a generic execution failure. Constructed only by
    /// `classify_shared`, and by `slice_refusal` (crate::distributed) for a
    /// worker's fetch memory refusal, with class `BudgetExceeded` and the
    /// worker's message.
    ///
    /// `message` is the original's `client_message()` and the only part a
    /// client may see. `detail` is the original's full `Display`, which can
    /// name an object key or backend text: it is this variant's `Display`, for
    /// the server log only.
    #[error("{detail}")]
    Shared {
        class: ErrorClass,
        message: String,
        detail: String,
    },
}

impl From<ParquetQueryError> for SqlError {
    /// A Parquet read refused by the process memory budget or a query budget
    /// is the error the signal scans raise for the same refusal, so it has
    /// the same class, status and client message; every other Parquet failure
    /// stays a [`SqlError::Parquet`].
    fn from(err: ParquetQueryError) -> Self {
        let read = match &err {
            ParquetQueryError::Read(read)
            | ParquetQueryError::Table(ParquetTableError::Read { source: read, .. }) => Some(read),
            _ => None,
        };
        match read {
            Some(&ParquetReadError::MemoryExhausted {
                requested,
                reserved,
                limit,
                cause,
            }) => SqlError::Fetch(FetchError::FetchMemoryExhausted {
                requested,
                reserved,
                limit,
                cause,
            }),
            Some(&ParquetReadError::RequestBudgetExceeded { requests, max }) => {
                SqlError::RequestBudgetExceeded {
                    requests,
                    max,
                    fold_lag: FoldLag::Healthy,
                    table: None,
                }
            }
            Some(&ParquetReadError::BytesBudgetExceeded { scanned, max }) => {
                SqlError::TooManyBytesScanned { scanned, max }
            }
            _ => match err {
                // The pinned state is gone, the same outcome as a pinned
                // segment that vanished: the client takes a new ticket.
                ParquetQueryError::PinnedManifestGone { .. } => SqlError::SnapshotInvalidated,
                err => SqlError::Parquet(Box::new(err)),
            },
        }
    }
}

impl SqlError {
    /// Re-attribute a disabled-disk-manager spill refusal to the pool that
    /// actually filled, from the pool's `used`/`limit` at the moment of
    /// refusal (read from `MemoryPool::reserved()` and its configured limit).
    ///
    /// When `raw` carries [`MSG_SPILL_DISABLED_MARKER`], DataFusion has named
    /// the spilling operator (the sort, the `RepartitionExec` exchange) and
    /// supplied no byte figures. This replaces that message with the query
    /// pool's occupancy: attribution is by CONSUMER, not by holder -- the
    /// figures are the whole query pool's `used`/`limit` (what the aggregate
    /// tables filled), not the spilling exchange's own small reservation, and
    /// the message says so. When `raw` is not a spill-disabled message it is
    /// returned unchanged as a plain [`SqlError::ResourcesExhausted`], so a
    /// caller can route every native `ResourcesExhausted` through this without
    /// classifying it first.
    ///
    /// The rewritten text carries only byte counts and a limit -- no object
    /// key, no tenant identity -- so it echoes to the client verbatim like the
    /// other budget errors ([`SqlError::client_message`]).
    pub fn resources_exhausted_reattributed(raw: &str, used: usize, limit: usize) -> Self {
        if raw.contains(MSG_SPILL_DISABLED_MARKER) {
            SqlError::ResourcesExhausted(format!(
                "the query memory pool is full and spill is disabled: {used} of {limit} bytes \
                 reserved across the query's operators when a spill was requested (attribution \
                 is by the consumers that filled the pool, not the operator that requested the \
                 spill)"
            ))
        } else {
            SqlError::ResourcesExhausted(raw.to_string())
        }
    }

    /// The typed per-query scratch-quota error, built from the query's own
    /// figures rather than DataFusion's text (ADR-0954).
    ///
    /// `written` is the bytes this query's live spill files held when the
    /// refusal reached the stream, read from the disk manager's own
    /// `used_disk_space` gauge: bytes as they sit in the spill files (Arrow
    /// IPC, after whatever spill compression the session configured), not
    /// decoded Arrow bytes and not bytes moved over the network. The gauge
    /// excludes the refused write, and the file that write was for has been
    /// released by then, so the figure is below the quota and can be zero. `quota` is
    /// [`SpillConfig::max_bytes`](crate::SpillConfig::max_bytes), the same
    /// figure that ceiling was configured from.
    pub fn spill_budget_exhausted(written: u64, quota: u64) -> Self {
        SqlError::SpillBudgetExhausted(format!(
            "{written} of {quota} bytes of scratch already written to this query's spill \
             files when it asked for more (spill-file bytes on disk, not decoded bytes); \
             no partial result was returned"
        ))
    }

    /// The client-visible class, for HTTP status selection.
    pub fn class(&self) -> ErrorClass {
        if self.is_integrity_fault() {
            return ErrorClass::Internal;
        }
        match self {
            SqlError::PlanNotAdmitted(_) => ErrorClass::Internal,
            SqlError::Validation(_)
            | SqlError::CrossSignalQuery
            | SqlError::OneTablePerStatement
            | SqlError::TicketPinsOneSignal
            | SqlError::RowWindowNotPinned
            | SqlError::PinnedSignalsMismatch { .. }
            | SqlError::CommitTokenNeedsQualifier { .. }
            | SqlError::CommitTokenQualifierNotRead { .. }
            | SqlError::CommitTokenOnParquetStatement
            | SqlError::TooManyTables { .. }
            | SqlError::ShadowedTableName { .. } => ErrorClass::BadRequest,
            // An over-wide window refused before any LIST is a
            // resource-budget rejection, the same class as the segment/sample
            // budgets below: a well-formed request the server declines to
            // serve at this size (422), not a storage fault (503). Handled
            // ahead of the generic `Catalog(_)` arm so it does not collapse
            // into the transient-unavailable redaction.
            SqlError::Catalog(CatalogError::WindowTooWide { .. }) => ErrorClass::BudgetExceeded,
            // A memory-budget refusal on the fetch path or on a catalog
            // decode is a budget refusal of a well-formed request, the same
            // class as the SQL memory pool's own `ResourcesExhausted` (422),
            // not a storage fault (503): ADR-2633 decision 3, superseding
            // ADR-1170's 503 for these. Handled ahead of the generic arms
            // below for the same reason `WindowTooWide` is.
            SqlError::Fetch(FetchError::FetchMemoryExhausted { .. })
            | SqlError::LogFetch(LogFetchError::FetchMemoryExhausted { .. })
            | SqlError::SpanFetch(SpanFetchError::FetchMemoryExhausted { .. })
            | SqlError::Catalog(CatalogError::MemoryExhausted(_)) => ErrorClass::BudgetExceeded,
            // An object outside this build's reader window (ADR-2708 D5a): the
            // same 422 the PromQL surface answers, ahead of the generic fetch
            // arm so it does not collapse into the transient class.
            // A delta series no surface evaluates yet takes the same class.
            SqlError::Fetch(
                FetchError::UnsupportedVersion { .. } | FetchError::UnsupportedValueKind { .. },
            )
            | SqlError::LogFetch(LogFetchError::UnsupportedVersion { .. })
            | SqlError::SpanFetch(SpanFetchError::UnsupportedVersion { .. }) => {
                ErrorClass::Unsupported
            }
            SqlError::Catalog(_)
            | SqlError::ColumnStats(_)
            | SqlError::Fetch(_)
            | SqlError::LogFetch(_)
            | SqlError::SpanFetch(_)
            | SqlError::CorruptStreamAttrs(_)
            | SqlError::RunInvariant(_)
            | SqlError::SnapshotInvalidated => ErrorClass::Unavailable,
            SqlError::Parquet(parquet) => parquet.class(),
            SqlError::DeadlineExceeded { .. } => ErrorClass::Timeout,
            // The query's own budgets, the memory pool and the per-query spill
            // quota: a smaller request may succeed. The pool's refusal is one
            // variant however it reached the boundary (a direct pool refusal,
            // the re-attributed spill-disabled refusal, a ceiling breach).
            SqlError::TooManySamples { .. }
            | SqlError::TooManySegments { .. }
            | SqlError::TooManySeries { .. }
            | SqlError::TooManyBytesScanned { .. }
            | SqlError::RequestBudgetExceeded { .. }
            | SqlError::ResourcesExhausted(_)
            | SqlError::SpillBudgetExhausted(_) => ErrorClass::BudgetExceeded,
            // `SpillUnavailable`: scratch storage that is missing, unwritable
            // or full is not the caller's budget, so it stays out of the
            // budget class. It is not a storage fault either: object storage,
            // the only durable backend, is untouched by a scratch failure.
            SqlError::SpillUnavailable(_)
            | SqlError::Plan(_)
            | SqlError::UnencodableResult { .. }
            | SqlError::IntegerSumOverflow { .. }
            | SqlError::Execution(_)
            | SqlError::Internal(_)
            | SqlError::OperatorPanic(_) => ErrorClass::Unsupported,
            SqlError::Shared { class, .. } => *class,
        }
    }

    /// The message a client may see. Storage-layer faults and DataFusion
    /// plan/execution errors collapse to fixed strings; validation and
    /// budget errors keep their own text, which is derived only from the
    /// caller's input or from counts and limits.
    ///
    /// The full `Display` of `self` stays available to the caller for
    /// server-side logging and is never produced here.
    pub fn client_message(&self) -> String {
        match self {
            SqlError::Validation(e) => e.to_string(),
            // Safe to echo: the text names only the fixed table names, or
            // none.
            SqlError::CrossSignalQuery
            | SqlError::OneTablePerStatement
            | SqlError::TicketPinsOneSignal
            | SqlError::RowWindowNotPinned
            | SqlError::PinnedSignalsMismatch { .. }
            | SqlError::CommitTokenNeedsQualifier { .. }
            | SqlError::CommitTokenOnParquetStatement => self.to_string(),
            // Safe to echo: the fixed table names, plus the caller's own
            // qualifier cut to 64 bytes.
            SqlError::CommitTokenQualifierNotRead { .. } => self.to_string(),
            // Safe to echo: the text carries only the two counts.
            SqlError::TooManyTables { .. } => self.to_string(),
            // Safe to echo: the caller's own name cut to 64 bytes and a table
            // name taken from the caller's own statement.
            SqlError::ShadowedTableName { .. } => self.to_string(),
            // Safe to echo: `WindowTooWide` carries only the estimate and the
            // limit (counts, no object key or tenant identity), and its text
            // tells the caller to narrow the window. Same
            // treatment as the budget errors below.
            SqlError::Catalog(catalog @ CatalogError::WindowTooWide { .. }) => catalog.to_string(),
            // Safe to echo: a memory-budget refusal carries only the budget's
            // figures and its class (the ledger's limit, or the host-memory
            // gate), never an object key or tenant identity, and the class is
            // what the caller needs to see (ADR-2633 section 5). The same
            // treatment as the budget errors below, on every path a refusal
            // reaches this surface by: a catalog decode charge, and a
            // metrics, log or span fetch reservation.
            SqlError::Catalog(CatalogError::MemoryExhausted(_))
            | SqlError::Fetch(FetchError::FetchMemoryExhausted { .. })
            | SqlError::LogFetch(LogFetchError::FetchMemoryExhausted { .. })
            | SqlError::SpanFetch(SpanFetchError::FetchMemoryExhausted { .. }) => {
                self.to_string()
            }
            SqlError::Catalog(catalog) => redact_catalog(catalog).to_string(),
            // A tenant-hash mismatch would otherwise embed both hashes and
            // an object key in its `Display`; corrupt HEAD/part errors embed
            // a key and the decode failure. Neither reaches the client.
            // A store-side checksum mismatch is a permanent data fault, as it
            // is under `CatalogError::Store`.
            SqlError::ColumnStats(LoadColumnStatsError::Store {
                source: StoreError::Corrupted(_),
                ..
            }) => MSG_CORRUPT.to_string(),
            // Any other store read that failed (issue #1976: most often
            // AccessDenied on a missing read grant) is not corruption; it
            // redacts to the same transient message a segment store fault does.
            SqlError::ColumnStats(LoadColumnStatsError::Store { .. }) => {
                MSG_UNAVAILABLE.to_string()
            }
            // A HEAD the loader cannot decode takes the class the catalog's own
            // HEAD read gives the same `SnapshotFormatError`, so a newer-version
            // HEAD is retryable on both paths.
            SqlError::ColumnStats(LoadColumnStatsError::HeadCorrupt { source, .. }) => {
                redact_snapshot_format(source).to_string()
            }
            SqlError::ColumnStats(LoadColumnStatsError::TenantHashMismatch { .. }) => {
                MSG_CORRUPT.to_string()
            }
            SqlError::Fetch(fetch) => match fetch {
                // A store-side checksum mismatch is the same permanent data
                // fault as a failed decode, as on the PromQL path.
                FetchError::Corrupt { .. }
                | FetchError::ContentHashMismatch { .. }
                | FetchError::Store {
                    source: StoreError::Corrupted(_),
                    ..
                } => MSG_CORRUPT.to_string(),
                FetchError::Store { .. } | FetchError::EtagChanged { .. } => {
                    MSG_UNAVAILABLE.to_string()
                }
                // Never reached: the budget arm above echoes it. Matched
                // only for exhaustiveness.
                FetchError::FetchMemoryExhausted { .. } => self.to_string(),
                // Carries the version only; the object key stays server-side.
                FetchError::UnsupportedVersion { version, .. } => {
                    unsupported_version_message(*version)
                }
                FetchError::UnsupportedValueKind { kind, .. } => {
                    unsupported_value_kind_message(*kind)
                }
            },
            SqlError::LogFetch(fetch) => match fetch {
                // A carry paired with the wrong segment is an integrity
                // violation of the read relative to the request, redacted like
                // corruption: its `Display` names both object keys and both
                // tenant hashes, none of which reaches the client.
                LogFetchError::Corrupt { .. }
                | LogFetchError::CarryMismatch { .. }
                | LogFetchError::Store {
                    source: StoreError::Corrupted(_),
                    ..
                } => MSG_CORRUPT.to_string(),
                LogFetchError::Store { .. } | LogFetchError::EtagChanged { .. } => {
                    MSG_UNAVAILABLE.to_string()
                }
                // Never reached: the budget arm above echoes it.
                LogFetchError::FetchMemoryExhausted { .. } => self.to_string(),
                LogFetchError::UnsupportedVersion { version, .. } => {
                    unsupported_version_message(*version)
                }
            },
            SqlError::SpanFetch(fetch) => match fetch {
                // A cross-tenant object is an integrity violation of the fetched
                // segment relative to the request, redacted like corruption
                // (the mismatching tenant identity never reaches the client).
                SpanFetchError::Corrupt { .. }
                | SpanFetchError::TenantMismatch { .. }
                | SpanFetchError::Store {
                    source: StoreError::Corrupted(_),
                    ..
                } => MSG_CORRUPT.to_string(),
                SpanFetchError::Store { .. } => MSG_UNAVAILABLE.to_string(),
                // Never reached: the budget arm above echoes it.
                SpanFetchError::FetchMemoryExhausted { .. } => self.to_string(),
                SpanFetchError::UnsupportedVersion { version, .. } => {
                    unsupported_version_message(*version)
                }
            },
            SqlError::CorruptStreamAttrs(_) => MSG_CORRUPT.to_string(),
            SqlError::Parquet(parquet) => parquet.client_message(),
            SqlError::RunInvariant(_) | SqlError::SnapshotInvalidated => {
                MSG_UNAVAILABLE.to_string()
            }
            SqlError::DeadlineExceeded { .. }
            | SqlError::TooManySamples { .. }
            | SqlError::TooManySegments { .. }
            | SqlError::TooManySeries { .. }
            | SqlError::TooManyBytesScanned { .. }
            | SqlError::RequestBudgetExceeded { .. }
            // Counts, limits and memory consumer names, which are operator
            // names (`ExternalSorter[0]`), never tenant data.
            | SqlError::ResourcesExhausted(_)
            // Counts and a configured quota only, built by
            // `spill_budget_exhausted` from this query's own figures; no path,
            // no object key, no tenant identity.
            | SqlError::SpillBudgetExhausted(_) => self.to_string(),
            // The detail names the configured scratch path, which is
            // deployment filesystem layout. Redacted like a storage fault.
            SqlError::SpillUnavailable(_) => MSG_SPILL_UNAVAILABLE.to_string(),
            SqlError::Plan(_) => MSG_PLAN.to_string(),
            // A result column name, an Arrow type and a fixed reason; the
            // variant never carries the value.
            SqlError::UnencodableResult { .. } => self.to_string(),
            // The aggregate name and the result type; never a value.
            SqlError::IntegerSumOverflow { .. } => self.to_string(),
            SqlError::Execution(_) => MSG_EXECUTION.to_string(),
            SqlError::Internal(_) | SqlError::OperatorPanic(_) | SqlError::PlanNotAdmitted(_) => {
                MSG_INTERNAL.to_string()
            }
            SqlError::Shared { message, .. } => message.clone(),
        }
    }

    /// True exactly when [`SqlError::client_message`] redacts to
    /// [`MSG_CORRUPT`], except for [`SqlError::Shared`], which keeps the
    /// class captured with it.
    fn is_integrity_fault(&self) -> bool {
        !matches!(self, SqlError::Shared { .. }) && self.client_message() == MSG_CORRUPT
    }

    /// True when this error is a store `NotFound` on a pinned segment: the
    /// one condition that arms the re-resolve-and-retry contract
    /// (crate::executor).
    pub(crate) fn is_segment_not_found(&self) -> bool {
        matches!(
            self,
            SqlError::Fetch(FetchError::Store {
                source: ravel_object_store::StoreError::NotFound,
                ..
            }) | SqlError::LogFetch(LogFetchError::Store {
                source: ravel_object_store::StoreError::NotFound,
                ..
            }) | SqlError::SpanFetch(SpanFetchError::Store {
                source: ravel_object_store::StoreError::NotFound,
                ..
            })
        )
    }
}

/// The clause a refused lane adds to [`SqlError::RequestBudgetExceeded`]:
/// nothing for a statement over one signal table.
fn lane_suffix(table: &Option<&'static str>) -> String {
    match table {
        Some(table) => format!(" (refused on table {table})"),
        None => String::new(),
    }
}

/// Class-specific redaction for catalog errors, mirroring
/// `redacted_storage_message` on the PromQL path so both endpoints answer
/// the same way for the same fault.
///
/// The rule is whether a retry, possibly routed to another node, can succeed:
///
/// - A fault in stored bytes whose format version this build covers is a
///   permanent data fault ([`MSG_CORRUPT`], `ErrorClass::Internal`, 500):
///   re-reading the same object on any node fails the same way. That is
///   `Reconstruction`, `FieldMismatch`, `Key`, every decode failure of `Record`,
///   `CompactionRecordDecode`, `ErasureRequestDecode`, `RewriteRecordDecode` and
///   `SnapshotFormat`, and the structural faults of stored records:
///   `RewriteSupersessionChainTooDeep` (the depth bound is a fixed constant, the
///   same on every build), `RewriteSupersessionCycle`, and
///   `CompactionSupersessionInputMismatch`. `ColumnStatsPartOverBound` is here
///   too: the ceiling is a fixed format constant, so every node refuses the same
///   part. A version or enum value below the supported minimum (a writer that
///   left proto3's default 0) is corrupt as well: no build reads it. So is an
///   erasure request or rewrite record with an unknown signal, whatever its
///   value: it is read only under its own signal's key prefix, so it disagrees
///   with its own key.
/// - A version or enum value above the highest this build reads is retryable
///   ([`MSG_UNAVAILABLE`], `ErrorClass::Unavailable`, 503): during a rolling
///   upgrade a peer on a newer build can read it. That is an
///   `UnsupportedHeadVersion` that [`head_format_version_is_newer`] reports, every case
///   [`SnapshotFormatError::is_newer_format_version`] reports, the
///   above-maximum unsupported-version case of the record inside `Record` and
///   `CompactionRecordDecode`, and the above-maximum format version
///   [`ErasureError::is_newer_format_version`] reports for the erasure object
///   inside `ErasureRequestDecode` and `RewriteRecordDecode`.
/// - `Provisioning` takes the class
///   [`ravel_catalog::ProvisioningError::is_retryable`] gives
///   it: a record version above the read ceiling, a lost CAS race and a store
///   fault other than a checksum mismatch are retryable; an undecodable,
///   misfiled or structurally corrupt record, a version below the floor, and a
///   checksum mismatch are corrupt.
/// - `Store` with a `StoreError::Corrupted` source, a checksum mismatch on any
///   catalog object GET, is corrupt: the bytes read do not match the checksum
///   stored with them. Every other store fault keeps its class.
/// - Transient storage faults and fold-progress/liveness failures stay
///   retryable, as does a `SnapshotFormat` decode job the read CPU gate
///   cancelled or refused while closed; a panicked decode job is corrupt.
///   `UnsatisfiableToken` keeps its own stable message.
///
/// Every variant is named (no wildcard) so a new `CatalogError` fails to
/// compile here until it is classified. `WindowTooWide` and `MemoryExhausted`
/// never reach this function -- [`SqlError::client_message`] echoes them
/// verbatim before calling in -- but are matched for exhaustiveness.
fn redact_catalog(err: &CatalogError) -> &'static str {
    match err {
        CatalogError::UnsatisfiableToken { .. } => MSG_UNSATISFIABLE,

        // Corrupt stored data whose format version this build covers: a retry on
        // any node re-reads the same bytes and fails the same way. 500.
        CatalogError::Reconstruction { .. }
        | CatalogError::FieldMismatch { .. }
        | CatalogError::Key(_)
        | CatalogError::RewriteSupersessionChainTooDeep { .. }
        | CatalogError::RewriteSupersessionCycle { .. }
        | CatalogError::CompactionSupersessionInputMismatch { .. }
        | CatalogError::ColumnStatsPartOverBound { .. } => MSG_CORRUPT,
        CatalogError::Record(source) | CatalogError::CompactionRecordDecode { source, .. } => {
            redact_record(source)
        }
        CatalogError::ErasureRequestDecode { source, .. }
        | CatalogError::RewriteRecordDecode { source, .. } => redact_erasure(source),
        CatalogError::SnapshotFormat(source) => redact_snapshot_format(source),

        // A newer on-object format version this build cannot read: a peer on a
        // newer build can during a rolling upgrade, so it is retryable. 503.
        // A HEAD below the floor is corrupt. 500.
        CatalogError::UnsupportedHeadVersion { format_version } => {
            if head_format_version_is_newer(*format_version) {
                MSG_UNAVAILABLE
            } else {
                MSG_CORRUPT
            }
        }

        // Echoed verbatim by `client_message` before it reaches here; matched
        // only for exhaustiveness.
        CatalogError::WindowTooWide { .. } => MSG_UNAVAILABLE,

        // A provisioning record's version above the read ceiling, a lost CAS
        // race or a transient store fault is retryable (503); a corrupt or
        // below-floor record is not (500).
        CatalogError::Provisioning(source) => {
            if source.is_retryable() {
                MSG_UNAVAILABLE
            } else {
                MSG_CORRUPT
            }
        }

        // A checksum mismatch: the bytes read do not match the checksum
        // stored with them. 500.
        CatalogError::Store(StoreError::Corrupted(_)) => MSG_CORRUPT,

        // Never reached: `client_message` echoes a memory refusal before
        // calling in (ADR-2633 section 5). Matched only for exhaustiveness.
        CatalogError::MemoryExhausted(_) => MSG_UNAVAILABLE,

        // Transient storage faults and fold progress/liveness failures: a
        // retry (here or elsewhere) can succeed, so they keep the retryable
        // message.
        CatalogError::InvalidConfig(_)
        | CatalogError::Store(_)
        | CatalogError::FoldCasRetriesExhausted { .. } => MSG_UNAVAILABLE,
    }
}

/// A commit or compaction record: retryable only for a format version above the
/// highest this build reads. The same `RecordError` answers the same way under
/// `CatalogError::Record` and `CatalogError::CompactionRecordDecode`.
fn redact_record(err: &RecordError) -> &'static str {
    if err.is_newer_format_version() {
        MSG_UNAVAILABLE
    } else {
        MSG_CORRUPT
    }
}

/// An erasure request or rewrite record: retryable only for a format version
/// above the highest this build reads.
fn redact_erasure(err: &ErasureError) -> &'static str {
    if err.is_newer_format_version() {
        MSG_UNAVAILABLE
    } else {
        MSG_CORRUPT
    }
}

/// A snapshot part, HEAD, postings or column-stats fault, from the catalog or
/// from the column-statistics loader's HEAD read. A decode job the read CPU gate
/// dropped at shutdown, or a closed gate, never ran, so a retry on a healthy
/// node can succeed; one that panicked panics again on the same bytes.
fn redact_snapshot_format(err: &SnapshotFormatError) -> &'static str {
    if err.is_newer_format_version()
        || matches!(
            err,
            SnapshotFormatError::DecodeJob(CpuGateError::Cancelled | CpuGateError::Closed)
        )
    {
        MSG_UNAVAILABLE
    } else {
        MSG_CORRUPT
    }
}

impl From<SqlError> for DataFusionError {
    fn from(err: SqlError) -> Self {
        DataFusionError::External(Box::new(err))
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use ravel_commit::record::RecordKind;
    use ravel_object_store::StoreError;

    use super::*;

    /// A representative internal object key: tenant-hashed prefix, signal,
    /// level, shard, writer id, and the `.rseg` suffix (ADR-0010 layout).
    const LEAKY_KEY: &str = "t/deadbeefcafef00d/metrics/l0/0/writer-7.1.2.0123456789abcdef.rseg";
    const TENANT_HASH: &str = "deadbeefcafef00d";
    const RAW_STORE_TEXT: &str = "bucket=prod-telemetry endpoint=s3.internal request-id=abc";

    /// Same assertion set the PromQL boundary's tests use.
    fn assert_redacted(message: &str) {
        assert!(!message.contains(LEAKY_KEY), "leaked full key: {message}");
        assert!(
            !message.contains(TENANT_HASH),
            "leaked tenant hash: {message}"
        );
        assert!(
            !message.contains(".rseg"),
            "leaked segment suffix: {message}"
        );
        assert!(!message.contains("t/"), "leaked key prefix: {message}");
        assert!(
            !message.contains(RAW_STORE_TEXT),
            "leaked raw store text: {message}"
        );
    }

    /// ADR-2708 D5a: an object outside this build's reader window, from any of
    /// the three fetchers, is the 422 class with the version-only message, not
    /// the corruption message and not the transient one.
    #[test]
    fn unsupported_version_is_not_corruption() {
        let expected =
            "stored object version 3 is outside this build's reader window; it needs migration";
        let errors = [
            SqlError::Fetch(FetchError::UnsupportedVersion {
                key: LEAKY_KEY.to_string(),
                version: 3,
            }),
            SqlError::LogFetch(LogFetchError::UnsupportedVersion {
                key: LEAKY_KEY.to_string(),
                version: 3,
            }),
            SqlError::SpanFetch(SpanFetchError::UnsupportedVersion {
                key: LEAKY_KEY.to_string(),
                version: 3,
            }),
        ];
        for err in &errors {
            assert!(
                err.to_string().contains(LEAKY_KEY),
                "log detail lost the key"
            );
            let message = err.client_message();
            assert_eq!(message, expected, "{err:?}");
            assert_ne!(message, MSG_CORRUPT, "{err:?}");
            assert_redacted(&message);
            assert_eq!(err.class(), ErrorClass::Unsupported, "{err:?}");
        }
    }

    /// Issue #1976: a column-stats store fault must not tell the client the
    /// stored data failed integrity validation.
    #[test]
    fn column_stats_store_fault_redacts_to_unavailable_not_corrupt() {
        let err = SqlError::ColumnStats(LoadColumnStatsError::Store {
            key: LEAKY_KEY.to_string(),
            source: StoreError::AccessDenied(RAW_STORE_TEXT.to_string()),
        });
        let message = err.client_message();
        assert_eq!(message, MSG_UNAVAILABLE);
        assert_redacted(&message);
        assert_eq!(err.class(), ErrorClass::Unavailable);
    }

    /// ADR-2633 section 5: every memory-budget refusal this surface answers
    /// (a catalog decode charge, ADR-1702 decision 6; a
    /// metrics, log or span fetch reservation, ADR-1170 decision 2) is a
    /// budget refusal of a well-formed request, the budget class (422) the
    /// SQL memory pool's own refusal takes, with a message that is the
    /// budget's own text, class included. Before this they redacted to
    /// `MSG_UNAVAILABLE` and answered 503. Both exhaustion causes are pinned
    /// on every path, and the message is checked for leaked detail like any
    /// other.
    ///
    /// FLIP: drop the memory-refusal arm from `SqlError::class` and the
    /// class assertion fails with `left: Unavailable`, `right: BudgetExceeded`;
    /// drop it from `client_message` and the message assertion fails with
    /// `left: "upstream storage temporarily unavailable"`.
    #[test]
    fn memory_budget_refusals_answer_the_budget_class_on_every_path() {
        use ravel_memory::{ExhaustionCause, MemoryExhausted};

        let accounted = MemoryExhausted {
            requested: 4096,
            reserved: 1024,
            limit: 2048,
            cause: ExhaustionCause::Accounted,
        };
        let host_memory = MemoryExhausted {
            requested: 4096,
            reserved: 1024,
            limit: 2048,
            cause: ExhaustionCause::HostMemory {
                available: 100,
                floor: 200,
            },
        };
        let accounted_text =
            "memory exhausted: requested 4096 bytes, 1024 of 2048 byte limit already reserved";
        let host_memory_text = "memory exhausted: host available memory 100 bytes is below the 200 byte floor \
             (requested 4096)";

        for (refusal, text) in [(accounted, accounted_text), (host_memory, host_memory_text)] {
            let MemoryExhausted {
                requested,
                reserved,
                limit,
                cause,
            } = refusal;
            let cases = [
                (
                    SqlError::Catalog(CatalogError::MemoryExhausted(refusal)),
                    format!("snapshot resolution failed: catalog decode refused: {text}"),
                ),
                (
                    SqlError::Fetch(FetchError::FetchMemoryExhausted {
                        requested,
                        reserved,
                        limit,
                        cause,
                    }),
                    format!("segment fetch failed: fetch {text}"),
                ),
                (
                    SqlError::LogFetch(LogFetchError::FetchMemoryExhausted {
                        requested,
                        reserved,
                        limit,
                        cause,
                    }),
                    format!("log segment fetch failed: fetch {text}"),
                ),
                (
                    SqlError::SpanFetch(SpanFetchError::FetchMemoryExhausted {
                        requested,
                        reserved,
                        limit,
                        cause,
                    }),
                    format!("span segment fetch failed: fetch {text}"),
                ),
            ];
            for (err, expected) in &cases {
                assert_eq!(
                    err.class(),
                    ErrorClass::BudgetExceeded,
                    "a {cause:?} refusal takes the budget class: {err}"
                );
                assert_eq!(&err.client_message(), expected, "{err}");
                assert_redacted(&err.client_message());
            }
        }
    }

    #[test]
    fn fetch_store_error_is_redacted_but_detail_survives_for_the_log() {
        let err = SqlError::Fetch(FetchError::Store {
            key: LEAKY_KEY.to_string(),
            source: StoreError::Transient(RAW_STORE_TEXT.to_string()),
        });
        let detail = err.to_string();
        assert!(detail.contains(LEAKY_KEY), "log detail lost the key");
        assert!(
            detail.contains(RAW_STORE_TEXT),
            "log detail lost store text"
        );

        assert_eq!(err.client_message(), MSG_UNAVAILABLE);
        assert_redacted(&err.client_message());
        assert_eq!(err.class(), ErrorClass::Unavailable);
    }

    #[test]
    fn catalog_field_mismatch_redacts_the_key_as_corrupt() {
        let err = SqlError::Catalog(CatalogError::FieldMismatch {
            key: LEAKY_KEY.to_string(),
            field: "tenant_hash",
            expected: "aaaa".to_string(),
            actual: TENANT_HASH.to_string(),
        });
        assert!(err.to_string().contains(LEAKY_KEY));
        assert_eq!(err.client_message(), MSG_CORRUPT);
        assert_redacted(&err.client_message());
        assert_eq!(err.class(), ErrorClass::Internal);
    }

    /// A catalog store fault is retryable unless the store reports a checksum
    /// mismatch, which is corrupt on the catalog path and on the column-stats
    /// loader's own store reads alike. The PromQL boundary pins the same split.
    ///
    /// FLIP: drop the `CatalogError::Store(StoreError::Corrupted(_))` arm of
    /// `redact_catalog` and the first corrupt case fails with
    /// `left: "upstream storage temporarily unavailable"`,
    /// `right: "stored data failed integrity validation"`.
    #[test]
    fn catalog_store_error_is_unavailable_unless_a_checksum_mismatch() {
        let err = SqlError::Catalog(CatalogError::Store(StoreError::Permanent(
            RAW_STORE_TEXT.to_string(),
        )));
        assert!(err.to_string().contains(RAW_STORE_TEXT));
        assert_eq!(err.client_message(), MSG_UNAVAILABLE);
        assert_redacted(&err.client_message());
        assert_eq!(err.class(), ErrorClass::Unavailable);

        let corrupt = [
            SqlError::Catalog(CatalogError::Store(StoreError::Corrupted(
                RAW_STORE_TEXT.to_string(),
            ))),
            SqlError::ColumnStats(LoadColumnStatsError::Store {
                key: LEAKY_KEY.to_string(),
                source: StoreError::Corrupted(RAW_STORE_TEXT.to_string()),
            }),
        ];
        for err in &corrupt {
            assert_eq!(err.client_message(), MSG_CORRUPT, "{err}");
            assert_redacted(&err.client_message());
            assert_eq!(err.class(), ErrorClass::Internal, "{err}");
        }
    }

    /// A provisioning record above the read ceiling, a lost CAS race and a
    /// transient store fault are retryable; an undecodable, misfiled or
    /// structurally corrupt record, a version below the floor, a checksum
    /// mismatch and a refused reshard argument are corrupt. The PromQL
    /// boundary pins the same split.
    ///
    /// FLIP: put `CatalogError::Provisioning(_)` back in the `MSG_UNAVAILABLE`
    /// arm of `redact_catalog` and the first corrupt case fails with
    /// `left: "upstream storage temporarily unavailable"`,
    /// `right: "stored data failed integrity validation"`.
    #[test]
    fn provisioning_faults_take_the_class_of_the_record_fault() {
        use ravel_catalog::{
            GenerationDefect, PROVISIONING_MAX_READ_VERSION, PROVISIONING_MIN_READ_VERSION,
            ProvisioningError,
        };

        let key = || LEAKY_KEY.to_string();
        let provisioning = |err: ProvisioningError| SqlError::Catalog(CatalogError::from(err));

        let unavailable = [
            provisioning(ProvisioningError::UnsupportedVersion {
                key: key(),
                got: PROVISIONING_MAX_READ_VERSION + 1,
                ceiling: PROVISIONING_MAX_READ_VERSION,
            }),
            provisioning(ProvisioningError::Store {
                key: key(),
                source: StoreError::Timeout,
            }),
            provisioning(ProvisioningError::ReshardCasConflict { key: key() }),
        ];
        for err in &unavailable {
            assert_eq!(err.client_message(), MSG_UNAVAILABLE, "{err}");
            assert_eq!(err.class(), ErrorClass::Unavailable, "{err}");
            assert_redacted(&err.client_message());
        }

        let corrupt = [
            provisioning(ProvisioningError::Decode {
                key: key(),
                source: <() as prost::Message>::decode(&[0xff][..])
                    .expect_err("a lone 0xff is not a valid message"),
            }),
            provisioning(ProvisioningError::VersionBelowFloor {
                key: key(),
                got: 0,
                floor: PROVISIONING_MIN_READ_VERSION,
            }),
            provisioning(ProvisioningError::CorruptRecord {
                key: key(),
                field: "signal",
                expected: "Metrics".to_string(),
                actual: "Logs".to_string(),
            }),
            provisioning(ProvisioningError::CorruptGenerations {
                key: key(),
                defect: GenerationDefect::NotDense,
            }),
            provisioning(ProvisioningError::Store {
                key: key(),
                source: StoreError::Corrupted(RAW_STORE_TEXT.to_string()),
            }),
            provisioning(ProvisioningError::ReshardSameCount { shard_count: 4 }),
        ];
        for err in &corrupt {
            assert_eq!(err.client_message(), MSG_CORRUPT, "{err}");
            assert_eq!(err.class(), ErrorClass::Internal, "{err}");
            assert_redacted(&err.client_message());
        }
    }

    /// Catalog errors are classified by whether a retry, possibly routed to
    /// another node, can succeed. A decode failure of stored bytes whose format
    /// version this build covers is corrupt (`Internal`, 500); a newer format
    /// version this build cannot read stays unavailable (503), because a peer
    /// on a newer build can read it during a rolling upgrade.
    #[test]
    fn undecodable_catalog_objects_are_corrupt_newer_versions_stay_unavailable() {
        let key = || LEAKY_KEY.to_string();

        // Decode faults of a covered format version: corrupt, 500.
        let corrupt = [
            SqlError::Catalog(CatalogError::CompactionRecordDecode {
                key: key(),
                source: RecordError::InvalidTenantHashLen(3),
            }),
            SqlError::Catalog(CatalogError::ErasureRequestDecode {
                key: key(),
                source: ErasureError::InvalidTenantHashLen(3),
            }),
            SqlError::Catalog(CatalogError::SnapshotFormat(SnapshotFormatError::BadMagic)),
        ];
        for err in &corrupt {
            assert_eq!(err.client_message(), MSG_CORRUPT, "{err}");
            assert_eq!(err.class(), ErrorClass::Internal, "{err}");
            assert_redacted(&err.client_message());
        }

        // Newer-format-version cases, including the unsupported-version case each
        // decode fault carries in its source: retryable, 503.
        let unavailable = [
            SqlError::Catalog(CatalogError::UnsupportedHeadVersion { format_version: 4 }),
            SqlError::Catalog(CatalogError::SnapshotFormat(
                SnapshotFormatError::UnsupportedVersion(2),
            )),
            SqlError::Catalog(CatalogError::CompactionRecordDecode {
                key: key(),
                source: RecordError::UnsupportedFormatVersion {
                    expected: 1,
                    actual: 2,
                },
            }),
            SqlError::Catalog(CatalogError::CompactionRecordDecode {
                key: key(),
                source: RecordError::UnsupportedRecordFormatVersion {
                    kind: RecordKind::Compaction,
                    min: 1,
                    max: 2,
                    actual: 3,
                },
            }),
            SqlError::Catalog(CatalogError::ErasureRequestDecode {
                key: key(),
                source: ErasureError::UnsupportedFormatVersion {
                    expected: 1,
                    actual: 2,
                },
            }),
        ];
        for err in &unavailable {
            assert_eq!(err.client_message(), MSG_UNAVAILABLE, "{err}");
            assert_eq!(err.class(), ErrorClass::Unavailable, "{err}");
            assert_ne!(err.client_message(), MSG_CORRUPT, "{err}");
            assert_redacted(&err.client_message());
        }

        // Control: an existing corrupt variant stays 500 and a transient store
        // fault stays 503, so the loops above are not a blanket flip.
        let existing_corrupt = SqlError::Catalog(CatalogError::FieldMismatch {
            key: key(),
            field: "tenant_hash",
            expected: "aaaa".to_string(),
            actual: TENANT_HASH.to_string(),
        });
        assert_eq!(existing_corrupt.client_message(), MSG_CORRUPT);
        assert_eq!(existing_corrupt.class(), ErrorClass::Internal);
        let transient = SqlError::Catalog(CatalogError::Store(StoreError::Transient(
            RAW_STORE_TEXT.to_string(),
        )));
        assert_eq!(transient.client_message(), MSG_UNAVAILABLE);
        assert_eq!(transient.class(), ErrorClass::Unavailable);
    }

    /// Every snapshot-format object's newer-version case (part, HEAD, postings,
    /// column-stats, and an entry level above the highest this build reads) is
    /// unavailable, as is a decode job the read CPU gate cancelled or refused
    /// while closed. A panicked decode job, a retired column-stats version below
    /// the accepted one, and a declared body over the decode cap (a catalog cap
    /// no server flag sets, so every node refuses it) are corrupt. The PromQL
    /// boundary pins the same split.
    #[test]
    fn snapshot_format_newer_versions_and_gate_aborts_are_unavailable() {
        let catalog =
            |err: SnapshotFormatError| SqlError::Catalog(CatalogError::SnapshotFormat(err));

        let unavailable = [
            SnapshotFormatError::UnsupportedVersion(2),
            SnapshotFormatError::UnsupportedHeadVersion(4),
            SnapshotFormatError::PostingsUnsupportedVersion(2),
            SnapshotFormatError::ColumnStatsUnsupportedVersion(4),
            SnapshotFormatError::UnsupportedLevel(2),
            SnapshotFormatError::DecodeJob(CpuGateError::Cancelled),
            SnapshotFormatError::DecodeJob(CpuGateError::Closed),
        ];
        for source in unavailable {
            let err = catalog(source);
            assert_eq!(err.client_message(), MSG_UNAVAILABLE, "{err}");
            assert_eq!(err.class(), ErrorClass::Unavailable, "{err}");
        }

        let corrupt = [
            SnapshotFormatError::DecodeJob(CpuGateError::Panicked),
            SnapshotFormatError::ColumnStatsUnsupportedVersion(2),
            SnapshotFormatError::DecompressedTooLarge {
                declared: 2,
                cap: 1,
            },
            SnapshotFormatError::HeaderVersionMismatch {
                header: 2,
                envelope: 1,
            },
        ];
        for source in corrupt {
            let err = catalog(source);
            assert_eq!(err.client_message(), MSG_CORRUPT, "{err}");
            assert_eq!(err.class(), ErrorClass::Internal, "{err}");
        }
    }

    /// A version below the supported minimum (a writer that left proto3's
    /// default 0) is permanent corruption of an immutable object, not a newer
    /// version a peer can read: 500 for every version kind, record, erasure
    /// object and snapshot format alike.
    ///
    /// FLIP: answer every `UnsupportedHeadVersion` with `MSG_UNAVAILABLE` in
    /// `redact_catalog` and the first case fails with
    /// `left: "upstream storage temporarily unavailable"`,
    /// `right: "stored data failed integrity validation"`.
    #[test]
    fn below_floor_versions_are_corrupt_not_retryable() {
        let key = || LEAKY_KEY.to_string();
        let below_floor = [
            SqlError::Catalog(CatalogError::UnsupportedHeadVersion { format_version: 0 }),
            SqlError::Catalog(CatalogError::CompactionRecordDecode {
                key: key(),
                source: RecordError::UnsupportedFormatVersion {
                    expected: 1,
                    actual: 0,
                },
            }),
            SqlError::Catalog(CatalogError::Record(
                RecordError::UnsupportedFormatVersion {
                    expected: 1,
                    actual: 0,
                },
            )),
            SqlError::Catalog(CatalogError::CompactionRecordDecode {
                key: key(),
                source: RecordError::UnsupportedRecordFormatVersion {
                    kind: RecordKind::Compaction,
                    min: 1,
                    max: 2,
                    actual: 0,
                },
            }),
            SqlError::Catalog(CatalogError::ErasureRequestDecode {
                key: key(),
                source: ErasureError::UnsupportedFormatVersion {
                    expected: 1,
                    actual: 0,
                },
            }),
            SqlError::Catalog(CatalogError::RewriteRecordDecode {
                key: key(),
                source: ErasureError::UnsupportedFormatVersion {
                    expected: 1,
                    actual: 0,
                },
            }),
            SqlError::Catalog(CatalogError::SnapshotFormat(
                SnapshotFormatError::UnsupportedVersion(0),
            )),
            SqlError::Catalog(CatalogError::SnapshotFormat(
                SnapshotFormatError::UnsupportedHeadVersion(0),
            )),
            SqlError::Catalog(CatalogError::SnapshotFormat(
                SnapshotFormatError::PostingsUnsupportedVersion(0),
            )),
            SqlError::Catalog(CatalogError::SnapshotFormat(
                SnapshotFormatError::ColumnStatsUnsupportedVersion(0),
            )),
            SqlError::ColumnStats(LoadColumnStatsError::HeadCorrupt {
                key: key(),
                source: SnapshotFormatError::UnsupportedHeadVersion(0),
            }),
        ];
        for err in &below_floor {
            assert_eq!(err.client_message(), MSG_CORRUPT, "{err}");
            assert_eq!(err.class(), ErrorClass::Internal, "{err}");
            assert_redacted(&err.client_message());
        }
    }

    /// An entry level or column declared type above the highest this build
    /// reads is retryable, because a new value can ship without a format
    /// version bump and a peer on a newer build can read it; a declared type
    /// of 0, proto3's default and an unstamped field, is corrupt. An erasure
    /// signal or deferral cause is corrupt at every value, under both erasure
    /// wrappers: a newer build writes a new signal under a key prefix this
    /// build never lists, so an unknown one read here disagrees with its own
    /// key. The PromQL boundary pins the same split.
    ///
    /// FLIP: classify `ColumnStatsUnknownDeclaredType` as never newer and the
    /// declared-type case fails with
    /// `left: "stored data failed integrity validation"`,
    /// `right: "upstream storage temporarily unavailable"`. Classify
    /// `ErasureError::UnknownSignal` above `Signal::Audit` as newer and the
    /// first erasure case fails with
    /// `left: "upstream storage temporarily unavailable"`,
    /// `right: "stored data failed integrity validation"`.
    #[test]
    fn unknown_level_and_type_above_the_maximum_are_unavailable_erasure_enums_corrupt() {
        let key = || LEAKY_KEY.to_string();
        let snapshot =
            |err: SnapshotFormatError| SqlError::Catalog(CatalogError::SnapshotFormat(err));
        let declared = |declared_type: u32| {
            snapshot(SnapshotFormatError::ColumnStatsUnknownDeclaredType {
                name: "c".to_string(),
                declared_type,
            })
        };
        let erasure = |source: fn() -> ErasureError| {
            [
                SqlError::Catalog(CatalogError::ErasureRequestDecode {
                    key: key(),
                    source: source(),
                }),
                SqlError::Catalog(CatalogError::RewriteRecordDecode {
                    key: key(),
                    source: source(),
                }),
            ]
        };

        let unavailable = [
            snapshot(SnapshotFormatError::UnsupportedLevel(2)),
            declared(5),
        ];
        for err in &unavailable {
            assert_eq!(err.client_message(), MSG_UNAVAILABLE, "{err}");
            assert_eq!(err.class(), ErrorClass::Unavailable, "{err}");
            assert_redacted(&err.client_message());
        }

        let mut corrupt = Vec::from(erasure(|| ErasureError::UnknownSignal(7)));
        corrupt.extend(erasure(|| ErasureError::UnknownSignal(0)));
        corrupt.extend(erasure(|| ErasureError::UnknownDeferralCause(2)));
        corrupt.push(declared(0));
        for err in &corrupt {
            assert_eq!(err.client_message(), MSG_CORRUPT, "{err}");
            assert_eq!(err.class(), ErrorClass::Internal, "{err}");
            assert_redacted(&err.client_message());
        }
    }

    /// A commit record with a newer format version reaches the surface as
    /// `CatalogError::Record` (`record::decode` then `?`), and answers as the
    /// same `RecordError` does under `CompactionRecordDecode`: retryable.
    ///
    /// FLIP: put `CatalogError::Record(_)` back in the `MSG_CORRUPT` arm of
    /// `redact_catalog` and the first assertion fails with
    /// `left: "stored data failed integrity validation"`,
    /// `right: "upstream storage temporarily unavailable"`.
    #[test]
    fn newer_commit_record_through_record_is_unavailable() {
        let sources: [fn() -> RecordError; 2] = [
            || RecordError::UnsupportedFormatVersion {
                expected: 1,
                actual: 2,
            },
            || RecordError::UnsupportedRecordFormatVersion {
                kind: RecordKind::Commit,
                min: 1,
                max: 1,
                actual: 2,
            },
        ];
        for source in sources {
            let record = SqlError::Catalog(CatalogError::Record(source()));
            assert_eq!(record.client_message(), MSG_UNAVAILABLE, "{record}");
            assert_eq!(record.class(), ErrorClass::Unavailable, "{record}");
            let compaction = SqlError::Catalog(CatalogError::CompactionRecordDecode {
                key: LEAKY_KEY.to_string(),
                source: source(),
            });
            assert_eq!(record.client_message(), compaction.client_message());
            assert_eq!(record.class(), compaction.class());
        }
        // Control: a non-version record fault stays corrupt.
        let corrupt = SqlError::Catalog(CatalogError::Record(RecordError::InvalidTenantHashLen(3)));
        assert_eq!(corrupt.client_message(), MSG_CORRUPT);
        assert_eq!(corrupt.class(), ErrorClass::Internal);
    }

    /// The column-statistics loader's HEAD read answers as the catalog's own
    /// HEAD read does for the same `SnapshotFormatError`: a newer-version HEAD
    /// is retryable, a corrupt one is not.
    ///
    /// FLIP: collapse the `HeadCorrupt` arm back into `MSG_CORRUPT` and the
    /// first assertion fails with
    /// `left: "stored data failed integrity validation"`,
    /// `right: "upstream storage temporarily unavailable"`.
    #[test]
    fn newer_version_head_through_column_stats_is_unavailable() {
        let loader = SqlError::ColumnStats(LoadColumnStatsError::HeadCorrupt {
            key: LEAKY_KEY.to_string(),
            source: SnapshotFormatError::UnsupportedHeadVersion(4),
        });
        assert_eq!(loader.client_message(), MSG_UNAVAILABLE);
        assert_eq!(loader.class(), ErrorClass::Unavailable);
        assert_redacted(&loader.client_message());
        let catalog = SqlError::Catalog(CatalogError::SnapshotFormat(
            SnapshotFormatError::UnsupportedHeadVersion(4),
        ));
        assert_eq!(loader.client_message(), catalog.client_message());

        let corrupt = SqlError::ColumnStats(LoadColumnStatsError::HeadCorrupt {
            key: LEAKY_KEY.to_string(),
            source: SnapshotFormatError::HeadNoParts,
        });
        assert_eq!(corrupt.client_message(), MSG_CORRUPT);
        assert_eq!(corrupt.class(), ErrorClass::Internal);
    }

    /// The five catalog variants that used to answer 503 unclassified. A
    /// rewrite record that fails to decode is corrupt unless its version is
    /// above the highest this build reads; a supersession chain past the fixed
    /// depth bound, a cycle, and a version 2 record naming a different input
    /// set are properties of the stored records; and the per-part column-stats
    /// ceiling is a fixed format constant. None of those clears on a retry.
    ///
    /// FLIP: move `RewriteSupersessionChainTooDeep` back to the `MSG_UNAVAILABLE`
    /// arm and its case fails with
    /// `left: "upstream storage temporarily unavailable"`,
    /// `right: "stored data failed integrity validation"`.
    #[test]
    fn rewrite_and_supersession_faults_are_corrupt_newer_rewrites_unavailable() {
        let key = || LEAKY_KEY.to_string();
        let corrupt = [
            SqlError::Catalog(CatalogError::RewriteRecordDecode {
                key: key(),
                source: ErasureError::InvalidTenantHashLen(3),
            }),
            SqlError::Catalog(CatalogError::RewriteSupersessionChainTooDeep {
                bucket: key(),
                max: 64,
            }),
            SqlError::Catalog(CatalogError::RewriteSupersessionCycle { key: key() }),
            SqlError::Catalog(CatalogError::CompactionSupersessionInputMismatch {
                key: key(),
                superseded_key: key(),
            }),
            SqlError::Catalog(CatalogError::ColumnStatsPartOverBound {
                part_key: key(),
                declared: 2,
                ceiling: 1,
            }),
        ];
        for err in &corrupt {
            assert_eq!(err.client_message(), MSG_CORRUPT, "{err}");
            assert_eq!(err.class(), ErrorClass::Internal, "{err}");
            assert_redacted(&err.client_message());
        }

        let newer_rewrite = SqlError::Catalog(CatalogError::RewriteRecordDecode {
            key: key(),
            source: ErasureError::UnsupportedFormatVersion {
                expected: 1,
                actual: 2,
            },
        });
        assert_eq!(newer_rewrite.client_message(), MSG_UNAVAILABLE);
        assert_eq!(newer_rewrite.class(), ErrorClass::Unavailable);
        assert_redacted(&newer_rewrite.client_message());
    }

    #[test]
    fn unsatisfiable_token_is_a_distinct_stable_class() {
        let err = SqlError::Catalog(CatalogError::UnsatisfiableToken {
            shard: 0,
            writer_id: "writer-7".to_string(),
            epoch: 1,
            seq: 2,
            ingest_hour_bucket: 3,
        });
        assert_eq!(err.client_message(), MSG_UNSATISFIABLE);
        assert_ne!(MSG_UNSATISFIABLE, MSG_UNAVAILABLE);
        assert_ne!(MSG_UNSATISFIABLE, MSG_CORRUPT);
    }

    /// The SQL-specific half of the boundary: a DataFusion error whose text
    /// embeds a wrapped object key must not reach the client either.
    #[test]
    fn datafusion_plan_and_execution_errors_are_not_echoed() {
        let leaky = format!(
            "Schema error: No field named samples.nope. Valid fields: ts, value. \
             Underlying: object store get failed for {LEAKY_KEY}: {RAW_STORE_TEXT}"
        );
        let plan = SqlError::Plan(leaky.clone());
        assert!(plan.to_string().contains(LEAKY_KEY), "log detail lost");
        assert_eq!(plan.client_message(), MSG_PLAN);
        assert_redacted(&plan.client_message());

        let exec = SqlError::Execution(leaky);
        assert_eq!(exec.client_message(), MSG_EXECUTION);
        assert_redacted(&exec.client_message());
        // plan and execution stay distinguishable to the caller.
        assert_ne!(MSG_PLAN, MSG_EXECUTION);
    }

    #[test]
    fn corrupt_stream_attrs_shares_the_fetcher_corruption_class_and_message() {
        // A malformed stream_attrs blob detected during re-verification must
        // surface as the same client class/message as the fetcher's own
        // LogFetchError::Corrupt path -- one corruption class, not two.
        let reverify = SqlError::CorruptStreamAttrs("stream_attrs truncated".to_string());
        assert_eq!(reverify.client_message(), MSG_CORRUPT);
        assert_eq!(reverify.class(), ErrorClass::Internal);

        let fetcher = SqlError::LogFetch(LogFetchError::Corrupt {
            key: LEAKY_KEY.to_string(),
            source: ravel_logseg::LogSegError::Corrupted("bad footer".into()),
        });
        assert_eq!(reverify.client_message(), fetcher.client_message());
        assert_eq!(reverify.class(), fetcher.class());
        // The detail string stays available server-side and leaks nothing.
        assert!(reverify.to_string().contains("stream_attrs truncated"));
        assert_redacted(&reverify.client_message());
    }

    /// One value of every variant the redaction calls corrupt takes the
    /// internal class, and a sample of transient faults does not: the PromQL
    /// surface's rule. The panicked-decode cases are built the way each
    /// fetcher reports a `CpuGateError::Panicked` job.
    #[test]
    fn exactly_the_corrupt_faults_take_the_internal_class() {
        let key = || LEAKY_KEY.to_string();
        let panicked = "read CPU gate: the gated job panicked".to_string();
        let corrupt = [
            SqlError::Catalog(CatalogError::Reconstruction {
                key: key(),
                source: ravel_commit::keys::ReconstructionError::ObjectKeyMismatch {
                    expected: key(),
                    actual: format!("{LEAKY_KEY}.other"),
                },
            }),
            SqlError::Catalog(CatalogError::FieldMismatch {
                key: key(),
                field: "tenant_hash",
                expected: "aaaa".to_string(),
                actual: TENANT_HASH.to_string(),
            }),
            SqlError::Catalog(CatalogError::Record(
                ravel_commit::record::RecordError::InvalidTenantHashLen(3),
            )),
            SqlError::Catalog(CatalogError::Key(ravel_commit::keys::KeyError::Malformed {
                key: key(),
                reason: "truncated".to_string(),
            })),
            SqlError::ColumnStats(LoadColumnStatsError::HeadCorrupt {
                key: key(),
                source: ravel_catalog::SnapshotFormatError::BadMagic,
            }),
            SqlError::ColumnStats(LoadColumnStatsError::TenantHashMismatch {
                key: key(),
                expected: "aaaa".to_string(),
                actual: TENANT_HASH.to_string(),
            }),
            SqlError::LogFetch(LogFetchError::CarryMismatch {
                key: key(),
                carried_key: format!("{LEAKY_KEY}.other"),
                tenant: ravel_types::TenantHash([1u8; 16]),
                carried_tenant: ravel_types::TenantHash([2u8; 16]),
            }),
            SqlError::SpanFetch(SpanFetchError::TenantMismatch { key: key() }),
            SqlError::Fetch(FetchError::Corrupt {
                key: key(),
                source: ravel_segment::SegmentError::Decompress(panicked.clone()),
            }),
            SqlError::Fetch(FetchError::Store {
                key: key(),
                source: StoreError::Corrupted("checksum mismatch".into()),
            }),
            SqlError::LogFetch(LogFetchError::Corrupt {
                key: key(),
                source: ravel_logseg::LogSegError::Corrupted(panicked.clone()),
            }),
            SqlError::LogFetch(LogFetchError::Store {
                key: key(),
                source: StoreError::Corrupted("checksum mismatch".into()),
            }),
            SqlError::SpanFetch(SpanFetchError::Corrupt {
                key: key(),
                source: ravel_rspan::SpanSegError::Corrupted(panicked),
            }),
            SqlError::SpanFetch(SpanFetchError::Store {
                key: key(),
                source: StoreError::Corrupted("checksum mismatch".into()),
            }),
            SqlError::CorruptStreamAttrs("truncated".into()),
        ];
        for err in &corrupt {
            assert_eq!(err.client_message(), MSG_CORRUPT, "{err}");
            assert_eq!(err.class(), ErrorClass::Internal, "{err}");
        }

        let transient = [
            SqlError::Fetch(FetchError::Store {
                key: key(),
                source: StoreError::Transient(RAW_STORE_TEXT.into()),
            }),
            SqlError::Fetch(FetchError::EtagChanged { key: key() }),
            SqlError::LogFetch(LogFetchError::Store {
                key: key(),
                source: StoreError::Transient("read CPU gate: cancelled".into()),
            }),
            SqlError::SpanFetch(SpanFetchError::Store {
                key: key(),
                source: StoreError::Permanent(RAW_STORE_TEXT.into()),
            }),
            SqlError::Catalog(CatalogError::Store(StoreError::Transient(
                RAW_STORE_TEXT.into(),
            ))),
            SqlError::ColumnStats(LoadColumnStatsError::Store {
                key: key(),
                source: StoreError::AccessDenied(RAW_STORE_TEXT.into()),
            }),
            SqlError::RunInvariant(ravel_query::QueryError::PrioritySampleCountMismatch {
                priorities: 2,
                samples: 3,
            }),
            SqlError::SnapshotInvalidated,
        ];
        for err in &transient {
            assert_ne!(err.client_message(), MSG_CORRUPT, "{err}");
            assert_eq!(err.class(), ErrorClass::Unavailable, "{err}");
        }
        // A shared error keeps the class it captured, even when its message is
        // the corrupt-data one.
        let shared = SqlError::Shared {
            class: ErrorClass::Unavailable,
            message: MSG_CORRUPT.to_string(),
            detail: LEAKY_KEY.to_string(),
        };
        assert_eq!(shared.class(), ErrorClass::Unavailable);
        assert_eq!(
            SqlError::DeadlineExceeded { millis: 5 }.class(),
            ErrorClass::Timeout
        );
    }

    #[test]
    fn a_carry_mismatch_is_redacted_like_corruption() {
        // `CarryMismatch`'s Display names BOTH object keys and BOTH tenant
        // hashes, so an un-redacted arm would leak two keys at once rather
        // than one. It shares the corruption class: the read's integrity
        // relative to the request is broken, and no retry can fix it.
        let err = SqlError::LogFetch(LogFetchError::CarryMismatch {
            key: LEAKY_KEY.to_string(),
            carried_key: format!("{LEAKY_KEY}.other"),
            tenant: ravel_types::TenantHash([1u8; 16]),
            carried_tenant: ravel_types::TenantHash([2u8; 16]),
        });
        assert_eq!(err.client_message(), MSG_CORRUPT);
        assert_eq!(err.class(), ErrorClass::Internal);
        // The detail survives server-side, where it is the whole point.
        assert!(err.to_string().contains(LEAKY_KEY));
        assert_redacted(&err.client_message());
    }

    #[test]
    fn internal_errors_are_not_echoed() {
        let err = SqlError::Internal(format!("downcast failed while reading {LEAKY_KEY}"));
        assert_eq!(err.client_message(), MSG_INTERNAL);
        assert_redacted(&err.client_message());
    }

    #[test]
    fn safe_errors_keep_their_own_text() {
        // Budget errors carry only counts and limits.
        let budget = SqlError::TooManySamples { count: 11, max: 10 };
        assert_eq!(budget.client_message(), budget.to_string());
        assert_eq!(budget.class(), ErrorClass::BudgetExceeded);

        // The S3 request budget is the same shape:
        // counts and limits only, echoed verbatim, HTTP 422.
        let request_budget = SqlError::RequestBudgetExceeded {
            requests: 30_001,
            max: 30_000,
            fold_lag: FoldLag::Healthy,
            table: None,
        };
        assert_eq!(request_budget.client_message(), request_budget.to_string());
        assert_eq!(request_budget.class(), ErrorClass::BudgetExceeded);
        assert!(request_budget.client_message().contains("30001"));
        assert!(request_budget.client_message().contains("30000"));
        assert_redacted(&request_budget.client_message());

        // Validation errors quote only the caller's own input.
        let bad = SqlError::Validation(ValidationError::NotReadOnly { kind: "INSERT" });
        assert_eq!(bad.client_message(), bad.to_string());
        assert_eq!(bad.class(), ErrorClass::BadRequest);
    }

    /// ADR-1306 decision 6: the fold-lag clause survives the wrap from
    /// `ravel_query::QueryError` into [`SqlError`], so a SQL caller refused
    /// during fold lag reads the same cause a PromQL caller does.
    ///
    /// The wrap is the exact destructure-and-rebuild `executor.rs`'s
    /// resolve-boundary check and `scan.rs`'s per-segment check both perform,
    /// so a field dropped there would show up here as a message that lost its
    /// clause. The status is unchanged in both directions:
    /// [`ErrorClass::BudgetExceeded`], which the HTTP endpoint renders as 422
    /// and `flight::request::status_from_sql` as `FailedPrecondition`.
    #[test]
    fn fold_lag_text_and_status_survive_the_wrap_into_a_sql_error() {
        use std::time::Duration;

        let lagging = FoldLag::Lagging {
            unsealed_tail: Duration::from_secs(19_800),
            fold_lag_threshold: Duration::from_secs(8_730),
        };
        for fold_lag in [lagging, FoldLag::Healthy] {
            let query_err = ravel_query::QueryError::RequestBudgetExceeded {
                requests: 30_001,
                max: 30_000,
                fold_lag,
            };
            let ravel_query::QueryError::RequestBudgetExceeded {
                requests,
                max,
                fold_lag,
            } = &query_err
            else {
                unreachable!("constructed one line above")
            };
            let wrapped = SqlError::RequestBudgetExceeded {
                requests: *requests,
                max: *max,
                fold_lag: *fold_lag,
                table: None,
            };

            // Same text on both sides of the wrap, so the two crates cannot
            // drift into two wordings for one refusal.
            assert_eq!(wrapped.to_string(), query_err.to_string());
            assert_eq!(wrapped.client_message(), wrapped.to_string());
            assert_eq!(wrapped.class(), ErrorClass::BudgetExceeded);
            assert_redacted(&wrapped.client_message());
        }

        let wrapped = SqlError::RequestBudgetExceeded {
            requests: 30_001,
            max: 30_000,
            fold_lag: lagging,
            table: None,
        };
        let message = wrapped.client_message();
        assert!(
            message.contains("19800 s"),
            "the wrapped message must keep the tail's length: {message}"
        );
        assert!(
            message.contains(ravel_query::FOLD_LAST_SUCCESS_GAUGE),
            "the wrapped message must keep the fold-liveness gauge: {message}"
        );
        // Non-vacuity: the healthy refusal is the pre-ADR-1306 text, so the
        // two assertions above are about the clause and not about the counts.
        let healthy = SqlError::RequestBudgetExceeded {
            requests: 30_001,
            max: 30_000,
            fold_lag: FoldLag::Healthy,
            table: None,
        };
        assert_eq!(
            healthy.client_message(),
            "query issued 30001 S3 requests, exceeding the budget of 30000"
        );
    }

    #[test]
    fn cross_signal_query_is_a_bad_request_that_keeps_its_own_text() {
        let err = SqlError::CrossSignalQuery;
        assert_eq!(err.class(), ErrorClass::BadRequest);
        // Its own text is returned verbatim and names every real table, so a
        // client that named two of them learns which set the rule covers.
        assert_eq!(err.client_message(), err.to_string());
        for table in ["samples", "logs", "spans", "alerts", "audit", "exemplars"] {
            assert!(
                err.client_message().contains(table),
                "the cross-signal message must name {table}"
            );
        }
        // It names both surfaces that run such a statement, not one of them.
        assert!(
            err.client_message()
                .contains("POST /api/v1/sql or Flight SQL"),
            "{err}"
        );
        assert!(!err.client_message().contains("HTTP SQL endpoint"), "{err}");
        // It carries no server state to redact.
        assert_redacted(&err.client_message());
    }

    /// The MCP tools' refusal of a second table that is not a signal table is
    /// a 400 like `CrossSignalQuery`, returned verbatim, names where to send
    /// the join, and echoes no table name.
    ///
    /// FLIP: moving `OneTablePerStatement` to the `ErrorClass::Unsupported`
    /// arm of `class`, or to the redacting arm of `client_message`, fails the
    /// first or second assertion.
    #[test]
    fn one_table_per_statement_is_a_bad_request_that_keeps_its_own_text() {
        let err = SqlError::OneTablePerStatement;
        assert_eq!(err.class(), ErrorClass::BadRequest);
        assert_eq!(err.client_message(), err.to_string());
        assert!(
            err.client_message()
                .contains("POST /api/v1/sql or Flight SQL"),
            "{err}"
        );
        for table in ["samples", "logs", "spans", "alerts", "audit", "exemplars"] {
            assert!(!err.client_message().contains(table), "{err}");
        }
        assert_redacted(&err.client_message());
    }

    /// Both DoGet refusals of a ticket whose pins disagree with its statement
    /// are INVALID_ARGUMENT, returned verbatim: their text names only fixed
    /// table names and tells the client to mint a fresh ticket.
    #[test]
    fn ticket_pin_mismatches_are_bad_requests_that_keep_their_text() {
        for err in [
            SqlError::TicketPinsOneSignal,
            SqlError::PinnedSignalsMismatch {
                pinned: "samples, logs".to_owned(),
                tables: "samples, spans".to_owned(),
            },
        ] {
            assert_eq!(err.class(), ErrorClass::BadRequest, "{err}");
            assert_eq!(err.client_message(), err.to_string());
            assert!(err.client_message().contains("GetFlightInfo"), "{err}");
            assert_redacted(&err.client_message());
        }
        assert!(
            SqlError::PinnedSignalsMismatch {
                pinned: "samples, logs".to_owned(),
                tables: "samples, spans".to_owned(),
            }
            .client_message()
            .contains(
                "(samples, logs) are not the signal tables this statement reads (samples, spans)"
            )
        );
    }

    #[test]
    fn an_unqualified_token_on_two_tables_is_a_bad_request_naming_them() {
        let err = SqlError::CommitTokenNeedsQualifier {
            tables: "samples, logs".to_owned(),
        };
        assert_eq!(err.class(), ErrorClass::BadRequest);
        assert_eq!(err.client_message(), err.to_string());
        assert!(
            err.client_message()
                .contains("qualify min_commit_token with one of samples, logs"),
            "{err}"
        );
        assert_redacted(&err.client_message());
    }

    #[test]
    fn a_qualifier_the_statement_does_not_read_is_a_bad_request_naming_it() {
        let err = SqlError::CommitTokenQualifierNotRead {
            qualifier: "log".to_owned(),
            tables: "samples, logs".to_owned(),
        };
        assert_eq!(err.class(), ErrorClass::BadRequest);
        assert_eq!(err.client_message(), err.to_string());
        assert!(err.client_message().contains("qualifier \"log\""), "{err}");
        assert!(err.client_message().contains("(samples, logs)"), "{err}");
        assert_redacted(&err.client_message());
    }

    #[test]
    fn a_token_on_a_parquet_only_statement_is_a_bad_request() {
        let err = SqlError::CommitTokenOnParquetStatement;
        assert_eq!(err.class(), ErrorClass::BadRequest);
        assert_eq!(err.client_message(), err.to_string());
        assert!(err.client_message().contains("min_commit_token"), "{err}");
        assert!(err.client_message().contains("reads none of them"), "{err}");
        assert_redacted(&err.client_message());
    }

    #[test]
    fn too_many_tables_is_a_bad_request_that_keeps_its_counts() {
        let err = SqlError::TooManyTables { count: 17, max: 16 };
        assert_eq!(err.class(), ErrorClass::BadRequest);
        assert_eq!(err.client_message(), err.to_string());
        assert!(err.client_message().contains("at most 16"));
        assert!(err.client_message().contains("names 17"));
        assert_redacted(&err.client_message());
    }

    #[test]
    fn a_shadowed_table_name_is_a_bad_request_naming_both_names() {
        let err = SqlError::ShadowedTableName {
            kind: "relation alias",
            name: "logs".to_owned(),
            table: "logs".to_owned(),
        };
        assert_eq!(err.class(), ErrorClass::BadRequest);
        assert_eq!(err.client_message(), err.to_string());
        assert!(
            err.client_message()
                .starts_with("relation alias \"logs\" shadows the table logs;"),
            "{err}"
        );
        assert_redacted(&err.client_message());
    }

    #[test]
    fn window_too_wide_is_a_422_that_keeps_its_counts() {
        // An over-wide window refused before any LIST is a
        // resource-budget rejection (422 BudgetExceeded), not a storage fault
        // (503). Its text carries only the estimate and the limit, so it is
        // echoed to the client verbatim like the other budget errors, and it
        // is redaction-safe (no key, no tenant hash).
        let err = SqlError::Catalog(CatalogError::WindowTooWide {
            estimate: 496_089,
            limit: 100_000,
        });
        assert_eq!(err.class(), ErrorClass::BudgetExceeded);
        // The client sees the inner catalog message (the counts and the
        // "narrow the window" guidance), without the "snapshot resolution
        // failed:" wrapper the server logs.
        assert!(err.client_message().contains("496089"));
        assert!(err.client_message().contains("100000"));
        assert!(err.client_message().contains("narrow"));
        assert_redacted(&err.client_message());
        // Distinct from the transient/corrupt catalog classes.
        assert_ne!(err.client_message(), MSG_UNAVAILABLE);
        assert_ne!(err.client_message(), MSG_CORRUPT);
    }

    #[test]
    fn snapshot_invalidated_is_a_redacted_unavailable() {
        let err = SqlError::SnapshotInvalidated;
        assert_eq!(err.client_message(), MSG_UNAVAILABLE);
        assert_eq!(err.class(), ErrorClass::Unavailable);
    }

    /// A Flight ticket whose pinned Parquet manifest is gone is an invalidated
    /// snapshot, like a pinned segment that vanished, and not a Parquet
    /// refusal; every other Parquet refusal stays one.
    #[test]
    fn a_gone_pinned_manifest_is_a_snapshot_invalidation() {
        let gone = ParquetQueryError::PinnedManifestGone {
            table: "hits".to_string(),
            version: 3,
        };
        assert!(matches!(
            SqlError::from(gone),
            SqlError::SnapshotInvalidated
        ));
        let refused = ParquetQueryError::LocationNotGranted {
            table: "hits".to_string(),
        };
        assert!(matches!(SqlError::from(refused), SqlError::Parquet(_)));
    }

    #[test]
    fn segment_not_found_is_the_only_retry_trigger() {
        let not_found = SqlError::Fetch(FetchError::Store {
            key: LEAKY_KEY.to_string(),
            source: StoreError::NotFound,
        });
        assert!(not_found.is_segment_not_found());

        let transient = SqlError::Fetch(FetchError::Store {
            key: LEAKY_KEY.to_string(),
            source: StoreError::Transient("flaky".to_string()),
        });
        assert!(!transient.is_segment_not_found());
        assert!(!SqlError::SnapshotInvalidated.is_segment_not_found());
    }

    /// Issue #3899: a pool refusal's attribution reaches the client whole,
    /// as the budget class (422), and names only operators and byte figures.
    #[test]
    fn an_attributed_pool_refusal_echoes_to_the_client_whole() {
        use std::sync::Arc;

        use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};
        use ravel_types::accounting::QueryAccounting;

        use crate::memory::{CeilingBreach, TenantDelegatingPool, TenantMemoryAccountant};

        let pool: Arc<dyn MemoryPool> = Arc::new(TenantDelegatingPool::new(
            100,
            TenantMemoryAccountant::new(1 << 20),
            CeilingBreach::new(),
            QueryAccounting::new(),
        ));
        let join = MemoryConsumer::new("HashJoinInput[0]").register(&pool);
        join.try_grow(70).expect("within every ceiling");
        let sorter = MemoryConsumer::new("ExternalSorter[0]")
            .with_can_spill(true)
            .register(&pool);
        let refused = sorter
            .try_grow(40)
            .expect_err("70 + 40 exceeds the 100-byte query limit");
        let DataFusionError::ResourcesExhausted(raw) = refused else {
            panic!("a pool refusal is a ResourcesExhausted; got {refused:?}");
        };

        let err = SqlError::resources_exhausted_reattributed(&raw, 70, 100);
        assert_eq!(err.class(), ErrorClass::BudgetExceeded);
        assert_eq!(
            err.client_message(),
            "query memory budget exhausted: query memory pool exhausted: 40 more bytes on top \
             of 70 already reserved exceeds per-query limit 100; asked by ExternalSorter[0] \
             (can_spill=true, 40 bytes asked); top holders: HashJoinInput[0] 70 bytes; \
             non-spillable consumers hold 70 bytes; this query's aggregate envelope 0 bytes"
        );
        assert_redacted(&err.client_message());
    }
}
