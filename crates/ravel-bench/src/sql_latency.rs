//! Per-query SQL latency harness over the ADR-0100 corpus (decision 4).
//!
//! Where `query_latency` times the PromQL evaluator, this module times the SQL
//! executor one corpus statement at a time and reports, per statement, the
//! minimum / median / maximum of `--runs` executions with the first flagged
//! cold, the rows it returned, and the scan diagnostics the executor already
//! computes (`SqlStats` block counters plus the query's `QueryAccounting`
//! object-store request/byte and cache counters). A stopwatch says a query is
//! slow; those counters say where the time went.
//!
//! Two dataset sources feed the same measurement core ([`measure_corpus`]):
//!
//! - [`run_generated`] builds a wide-schema logs dataset in process (the way
//!   `flight_sql_egress` publishes its dataset: write RLOG objects and their
//!   commit records straight to the store) and installs the union of the
//!   corpus's `required_declarations` through [`StaticDeclaredColumns`], which
//!   sidesteps the server cache's staleness horizon. This is the lane the smoke
//!   test exercises.
//! - [`run_tenant`] runs against a tenant already loaded in the configured
//!   object store (by `ravel-cli load --parquet`). It does *not* install
//!   declarations; it resolves the tenant's real durable declaration
//!   ([`ravel_catalog::read_config_values`]), because that is the configuration
//!   under measurement, and it *verifies* every entry's `required_declarations`
//!   against what resolved, skipping (never running) any entry whose declared
//!   column is absent: a missing declared column projects NULL for every row,
//!   so the query would return wrong numbers with a plausible latency instead
//!   of an error.
//!
//! The tenant lane has a second mode, behind the `flight-lane` feature: with
//! [`TenantConfigInput::flight`] set it executes each statement through a
//! running `ravel-server`'s Flight SQL endpoint instead of an in-process
//! executor, so the number a user would see (server planning, gRPC, Arrow IPC
//! encode and decode, all of it) can be produced from the same corpus into the
//! same report. It still resolves the dataset stanza and the declared-column
//! set from the object store directly, because a Flight client cannot read the
//! tenant's catalog and the skip check needs the declarations. What it loses is
//! [`ScanDiagnostics`]: those come off the executor's own counters, which no
//! Flight response carries, so its entries report `scan: None`.
//!
//! Report-only: like the rest of `ravel-bench`, this never changes library
//! behavior, it only measures it.
#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::sync::Arc;
use std::time::{Duration, Instant};

use datafusion::physical_plan::displayable;
use ravel_cache::{Cache, CacheLimits};
use ravel_catalog::{
    Catalog, CatalogConfig, SegmentLevel, read_config_values, read_generations_from_store,
    shard_ceiling,
};
use ravel_commit::publish::RetryPolicy;
use ravel_commit::record::NewCommitRecord;
use ravel_commit::{keys, publish, record};
use ravel_logseg::{
    AttrValue, LogRecord, ObjectIdentity, RlogConfig, RlogWriter, stream_attrs_bytes,
};
use ravel_object_store::{ObjectStoreBackend, PutOptions};
use ravel_query::{
    CacheFetchError, DEFAULT_FETCH_CONCURRENCY, DEFAULT_LOG_REQUEST_COST_BYTES,
    DEFAULT_LOG_WHOLE_OBJECT_THRESHOLD, DEFAULT_MAX_SEGMENTS, EngineConfig, EngineConfigError,
    LogSegmentFetcher, LogsFetchPolicy, PhaseWireByteCounter, PhaseWireByteCounts,
    ProbeMissCounter, QueryPhase, ResolvedLogsFetch, SegmentFetcher, resolve_logs_fetch,
};
use ravel_server::declared_columns::tenant_columns;
use ravel_sql::stats_json::cache_json;
use ravel_sql::{
    DEFAULT_MAX_QUERY_BYTES, DeclaredColumn, DeclaredType, ScanTiming, SpanSegmentFetcher,
    SqlConfig, SqlExecutor, SqlRequest, StaticDeclaredColumns,
};
use ravel_types::accounting::{AccountedOp, QueryAccounting};
use ravel_types::cost_profile::StoreCostProfile;
use ravel_types::logstream::log_stream_id;
use ravel_types::{Signal, TenantHash, TenantId, TimeRange};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::allocator::Allocator;
use crate::get_latency::{GetLatencyCapture, GetLatencyReport};
use crate::report::ModeledCost;
use crate::sql_corpus::CorpusEntry;

/// A frozen query clock, bounding the catalog resolve's ingest-hour fan-out.
/// The generated data lands in ingest-hour bucket 0 with event timestamps a few
/// microseconds after the epoch, so a resolve over `[0, NOW_NS]` lists a handful
/// of buckets per shard rather than a wall-clock number of them (the same
/// technique `flight_sql_egress` uses).
const NS_PER_HOUR: i64 = 3_600_000_000_000;
const NOW_NS: i64 = 4 * NS_PER_HOUR;

/// The `SqlExecutor` tenant-accountant ceiling the bench used before it was a
/// flag: 1 GiB, matching `ravel-server`'s own default.
pub const DEFAULT_TENANT_MAX_BYTES: usize = 1 << 30;

/// Anything the harness can fail on. Boxed so `?` composes over the executor,
/// catalog, writer, publish, and tenant-config error types without a bespoke
/// enum; a bench never needs to match on the variant.
pub type Error = Box<dyn std::error::Error + Send + Sync>;

/// The tenant lane's fail-closed refusals (issue #677). Each names exactly what
/// it resolved so a misdirected run (wrong `--window-hours`, wrong tenant, a
/// tenant loaded before provisioning records existed, or a `--shards` that
/// contradicts the durable record) is loud instead of silently measuring an
/// empty or shard-0-only dataset. Boxed into [`Error`] like every other lane
/// failure; tests downcast to the variant.
#[derive(Debug, thiserror::Error)]
pub enum TenantLaneError {
    /// No `--shards` and no durable provisioning record: the tenant predates
    /// provisioning records, so its shard count cannot be resolved.
    #[error(
        "tenant `{tenant}` has no shard-count provisioning record (loaded before provisioning \
         records existed): pass --shards <N> to name its shard count"
    )]
    NoProvisioningRecord { tenant: String },
    /// `--shards` disagrees with the record's shard ceiling. Refuse rather than
    /// silently prefer one over the other.
    #[error(
        "--shards {requested} disagrees with tenant `{tenant}`'s provisioning record shard ceiling \
         {ceiling}: refusing to measure over a shard count the record contradicts"
    )]
    ShardCountDisagreement {
        tenant: String,
        requested: u32,
        ceiling: u32,
    },
    /// A full-window resolve found zero objects. A report over an empty dataset
    /// is impossible to produce from the tenant lane.
    #[error(
        "tenant `{tenant}` resolved 0 objects over shard_count {shard_count}, window \
         [{start_ns}, {end_ns}] ns, now_ns {now_ns}: refusing to report an empty dataset \
         (check --window-hours, --shards, and the tenant id)"
    )]
    EmptyDataset {
        tenant: String,
        shard_count: u32,
        start_ns: i64,
        end_ns: i64,
        now_ns: i64,
    },
    /// `--compaction` asserted a layout that disagrees with what the tenant's
    /// resolved snapshot actually contains. The label itself is always the
    /// observed one ([`DatasetInfo::layout`] is never an echo of this flag,
    /// issue #834); this is a separate, optional sanity check that fails
    /// closed when the operator's belief about the tenant is stale, instead
    /// of letting a mislabeled report through silently.
    #[error(
        "--compaction {asserted} disagrees with tenant `{tenant}`'s resolved snapshot: observed \
         layout is `{observed}` across {object_count} resolved objects; recheck the tenant or \
         drop the wrong --compaction flag"
    )]
    CompactionMismatch {
        tenant: String,
        asserted: &'static str,
        observed: String,
        object_count: usize,
    },
}

/// An operator's belief about whether the measured tenant is a freshly loaded
/// layout (many small objects) or one the maintenance machinery has compacted
/// (fewer, larger).
///
/// This no longer supplies [`DatasetInfo::layout`] (issue #834: a
/// `--compaction pre` label survived a real compaction and nearly entered a
/// published comparison unchallenged). `layout` is always derived from the
/// resolved snapshot's segment levels: any [`SegmentLevel::L1`] segment means
/// compaction has run over at least part of the tenant. `Compaction` now
/// feeds only an optional check ([`TenantConfigInput::compaction`]): when the
/// operator states one, the tenant lane refuses to run if it disagrees with
/// what the snapshot actually is, rather than silently trusting either side.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Compaction {
    /// A freshly loaded (or freshly generated) layout, never compacted.
    Pre,
    /// A layout the maintenance machinery has compacted.
    Post,
}

impl Compaction {
    fn label(self) -> &'static str {
        match self {
            Compaction::Pre => "pre-compaction",
            Compaction::Post => "post-compaction",
        }
    }
}

/// Run provenance: without it two latency tables are not comparable (the same
/// corpus against local memory and against S3 differs by an order of
/// magnitude), so the backend, host shape, and dataset identity are recorded
/// beside the numbers.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Provenance {
    /// Object-store backend that actually ran: `"memory"`, `"rustfs"`, or
    /// `"s3"`. The caller classifies it (a custom S3 endpoint is RustFS), since
    /// the store is handed in already constructed.
    pub store_backend: String,
    /// Backend region, or the sentinel `"n/a"` for a backend with none
    /// (`MemoryStore`), keeping the no-null contract.
    pub region: String,
    /// Backend endpoint, or `"n/a"` when the backend has none.
    pub endpoint: String,
    /// Logical cores on the measuring host.
    pub host_logical_cores: usize,
    /// Which lane produced the run: `"generate"`, `"tenant"`, or `"flight"`.
    pub source: String,
    /// The tenant the numbers describe (a generated run mints a unique id).
    pub dataset_id: String,
    /// Executions per statement behind the min/median/max.
    pub runs: usize,
    /// Configured read-cache byte budget (ADR-0046) attached to the query
    /// fetcher, or `0` when no cache was wired. Recorded so a report states
    /// whether a cache was on: the per-statement `cache_*` counters are only
    /// meaningful against this.
    pub cache_bytes: u64,
    /// Per-statement wall deadline, in seconds, handed to every
    /// [`SqlRequest`] the run issued. Recorded so a report states the budget
    /// its statements ran under: a statement that exceeded it appears in
    /// `failed`, not as a latency.
    #[serde(default = "default_deadline_secs")]
    pub deadline_secs: u64,
    /// The executor's `fetch_concurrency` (logs scan partitions and in-flight
    /// segment fetches per query). Recorded because the cold floor of a
    /// full-scan statement is latency-bound and moves nearly linearly with it.
    #[serde(default = "default_fetch_concurrency")]
    pub fetch_concurrency: usize,
    /// Explicit `--sql-partition-count` this run ASKED for (ADR-1195):
    /// DataFusion's `target_partitions`, unbundled from `fetch_concurrency`.
    /// `None` when the flag was unset, in which case the resolution falls back
    /// to `fetch_concurrency` -- see [`Self::sql_partition_count_effective`].
    #[serde(default)]
    pub sql_partition_count_requested: Option<usize>,
    /// The partition count that actually governed execution
    /// (`EngineConfig::sql_partition_count()`): the requested value if set,
    /// else `fetch_concurrency`. `None` when this process cannot know it, same
    /// split and same reason as [`Self::logs_request_cost_bytes_effective`]:
    /// the Flight lane does not send this setting to the server.
    #[serde(default)]
    pub sql_partition_count_effective: Option<usize>,
    /// Explicit `--store-get-concurrency` this run ASKED for (ADR-1195): the
    /// process-wide in-flight object-store GET cap, unbundled from
    /// `fetch_concurrency`. `None` when the flag was unset, in which case the
    /// resolution falls back to `fetch_concurrency` -- see
    /// [`Self::store_get_concurrency_effective`].
    #[serde(default)]
    pub store_get_concurrency_requested: Option<usize>,
    /// The GET concurrency that actually governed execution
    /// (`EngineConfig::store_get_concurrency()`): the requested value if set,
    /// else `fetch_concurrency`. `None` on the Flight lane, same reason as
    /// [`Self::sql_partition_count_effective`].
    #[serde(default)]
    pub store_get_concurrency_effective: Option<usize>,
    /// The logs per-request byte budget this run ASKED for
    /// (`--logs-request-cost-bytes`, ADR-0904). A report written before this
    /// field existed deserializes to
    /// [`ravel_query::DEFAULT_LOG_REQUEST_COST_BYTES`].
    #[serde(default = "default_logs_request_cost_bytes")]
    pub logs_request_cost_bytes_requested: u64,
    /// The budget that actually governed execution, or `None` when this process
    /// cannot know it. Same split, and same reason, as
    /// [`Self::sql_max_query_bytes_effective`]: the Flight lane does not send
    /// this setting to the server, so the server's own config governed there.
    ///
    /// Recording the requested value as effective would be worse than recording
    /// nothing. The whole point of stamping the knob is that a pass comparing
    /// settings is uninterpretable without it; a stamp that names a value which
    /// did not govern makes two Flight passes taken at different
    /// `--logs-request-cost-bytes` values look like a controlled comparison
    /// when both ran under the same server config.
    #[serde(default)]
    pub logs_request_cost_bytes_effective: Option<u64>,
    /// The logs fetch policy this run asked for (`--logs-fetch-policy`,
    /// ADR-0996 decision 2), as [`ravel_query::LogsFetchPolicy::as_str`] renders
    /// it. The policy is what selects the read shape: at the default
    /// `cost-based` against the reference profile the rate is the time term and
    /// an object is read whole unless a narrow projection skips more than the
    /// projection break-even, which is what a stock server does.
    ///
    /// A report written before this field existed deserializes to
    /// [`POLICY_NOT_RECORDED`]. Those runs predate the resolution, so no policy
    /// name describes what they asked for; naming one would claim an intent the
    /// run never expressed.
    #[serde(default = "default_logs_fetch_policy")]
    pub logs_fetch_policy: String,
    /// The routing threshold that actually governed the logs read shape
    /// (`EngineConfig::logs_block_range_threshold`), as
    /// [`resolve_logs_fetch`] resolved it: an object above it is read as
    /// per-block ranges, one at or below it whole. `u64::MAX` means no object
    /// takes the ranged path.
    ///
    /// `None` when this process cannot know it: the Flight lane, same split and
    /// same reason as [`Self::logs_request_cost_bytes_effective`], plus a report
    /// written before this field existed, which recorded no threshold at all.
    #[serde(default)]
    pub logs_block_range_threshold_effective: Option<u64>,
    /// Where the effective request cost came from
    /// ([`ravel_query::ResolvedLogsFetch::rate_term_label`]): `price`, `time`
    /// or `saturated` for a cost-based derivation (ADR-2414 decision A3),
    /// `flag` for an explicit `--logs-request-cost-bytes`, `none` for a policy
    /// that sets the rate without one. `None` on the Flight lane and in a
    /// report written before this field existed, for the reason
    /// [`Self::logs_request_cost_bytes_effective`] gives.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub logs_rate_term_effective: Option<String>,
    /// The projection break-even that governed the fast path's route and the
    /// ranged fetch's size crossover
    /// ([`ravel_query::ResolvedLogsFetch::projection_break_even_bytes`]), `0`
    /// when the policy resolved none and the routing threshold served as the
    /// break-even. `None` on the Flight lane and in a report written before
    /// this field existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub logs_projection_break_even_bytes_effective: Option<u64>,
    /// The per-query DataFusion memory-pool ceiling this run ASKED for
    /// (`--sql-max-query-bytes`, ADR-0088). A report written before this field
    /// existed deserializes to [`ravel_sql::DEFAULT_MAX_QUERY_BYTES`].
    #[serde(default = "default_max_query_bytes")]
    pub sql_max_query_bytes_requested: usize,
    /// The ceiling that actually governed execution, or `None` when this
    /// process cannot know it. The Flight lane does not send the setting to the
    /// server (it is not a Flight header), so what governed there is the
    /// server's own config: a statement that failed with `query memory pool
    /// exhausted` on that lane was refused by a ceiling this report cannot
    /// name. Recording the requested value as effective would let two Flight
    /// tables taken at different `--sql-max-query-bytes` values look
    /// comparable while having run under identical server ceilings.
    #[serde(default)]
    pub sql_max_query_bytes_effective: Option<usize>,
    /// The tenant accountant's ceiling for the run. A statement that failed
    /// with `tenant memory budget exhausted` was refused by this, not by
    /// `max_query_bytes`.
    #[serde(default = "default_tenant_max_bytes")]
    pub tenant_max_bytes: usize,
    /// The engine's `max_segments` ceiling for the run (`ravel-server
    /// --max-segments`): the number of sealed, below-watermark segments a
    /// statement may fan out over before it is refused with `query fans out
    /// over too many segments` (ADR-0073 decision 2). A statement in `failed`
    /// with that error was refused by this, not by any byte ceiling.
    #[serde(default = "default_max_segments")]
    pub sql_max_segments: usize,
    /// What this benchmark process was *asked* to do about repartitioning an
    /// exact-typed final aggregation (ADR-0094): the local
    /// `--sql-parallel-final-aggregation` CLI value. This is only the request,
    /// not necessarily what governed execution -- see
    /// `parallel_final_aggregation_effective`. Named `requested` (not the bare
    /// `parallel_final_aggregation`) precisely because the two can differ under
    /// the Flight lane.
    #[serde(default, alias = "parallel_final_aggregation")]
    pub parallel_final_aggregation_requested: bool,
    /// The value that actually governed execution, when this harness knows it.
    /// `Some(v)` for an in-process lane (`generate`/`tenant`), which applies the
    /// requested value directly to `SqlConfig::parallel_final_aggregation`.
    /// `None` for the Flight lane: the benchmark does not send this setting over
    /// the wire (it is not a Flight header), so a Flight run's effective value is
    /// the running server's own -- the compiled-in default (`true`, on) unless
    /// the server was started with `--sql-parallel-final-aggregation=false`.
    /// Recording `None` rather than the local request stops a Flight report from
    /// claiming a setting it never established.
    #[serde(default)]
    pub parallel_final_aggregation_effective: Option<bool>,
    /// Whether the run wrote a per-statement physical plan (`--explain`). The
    /// plans are a side artifact under `--explain-dir`, never part of the
    /// numbers above.
    #[serde(default)]
    pub explain: bool,
    /// Whether one `SqlExecutor` (and its in-process catalog caches) was reused
    /// across every statement (`--warm-catalog`), instead of a fresh cold
    /// executor per statement. A server holds one process-level catalog and
    /// `RecordCache` for a tenant's whole query stream, so its resolve phase is
    /// warm for every statement after the first; a cold-per-statement bench
    /// re-pays the resolve GETs on every statement and so overstates
    /// resolve-phase cost relative to that server (issue #857).
    ///
    /// `Some(v)` for an in-process lane (`generate`/`tenant`), which builds the
    /// executor the flag governs: under `Some(true)`, only the first statement's
    /// run 0 is a genuine cold resolve. `None` for the Flight lane: it builds no
    /// in-process executor, so the flag governs nothing there and reporting its
    /// value would be a mislabelled measurement (the same class of defect as the
    /// effective-ceiling fields above avoid on that lane). See
    /// [`recorded_warm_catalog`].
    #[serde(default)]
    pub warm_catalog: Option<bool>,
    /// The logs suffix-probe length (`--logs-suffix-len`, issue #883) that
    /// governed this run's log reads, or `None` when the per-object derivation
    /// ([`ravel_query::derive_suffix_len`]) governed instead. Recorded so a
    /// probe sweep's arms are distinguishable: one report per pinned window, and
    /// an arm that cannot say which window produced it is not a measurement.
    ///
    /// `Some(n)` for an in-process lane (`generate`/`tenant`) with the flag set;
    /// `None` when the flag was unset (derivation governs). The Flight lane
    /// records `None` even when the flag was set: it builds no in-process
    /// fetcher, the setting is not on the Flight wire, and no `ravel-server`
    /// flag corresponds to it, so the pinned window governed nothing there --
    /// exactly as the effective-ceiling fields above record `None` on that lane.
    #[serde(default)]
    pub logs_suffix_len: Option<u64>,
    /// The Flight SQL endpoint (`host:port`) the statements were executed
    /// against, or `None` for an in-process lane. Deliberately not `endpoint`
    /// above: that one names the object store, and the two are different
    /// machines in any deployment worth measuring.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub flight_endpoint: Option<String>,
    /// The heap allocator this run actually executed under, resolved at runtime
    /// from the process's mapped libraries (`crate::allocator::active_allocator`):
    /// `"tcmalloc"`, `"jemalloc"`, `"mimalloc"`, `"system"` (glibc/musl), or
    /// `"unknown"` when the probe could not answer. Peak RSS moves by about 2x
    /// between the system allocator and a memory-returning one, and the allocator
    /// can arrive via `LD_PRELOAD` that a compile-time `cfg!` cannot see, so it is
    /// read off `/proc/self/maps` and recorded here rather than left to a caption
    /// (issue #972). Typed as [`Allocator`] so the value domain is shared with
    /// `report_schema::Provenance` and an out-of-domain value is unrepresentable
    /// rather than merely rejected. A report written before this field existed
    /// deserializes to [`Allocator::Unknown`]: a wrong value reads as verified,
    /// worse than an explicit absent one. A report carrying an unrecognized
    /// allocator string is rejected at deserialize.
    #[serde(default = "default_allocator")]
    pub allocator: Allocator,
    /// The active store cost profile this run ASKED to price at (ADR-0996
    /// decision 1): name and all price fields, verbatim, so a modeled-cost
    /// figure is reconcilable against the exact prices that produced it. A
    /// report written before the stamp existed deserializes to
    /// [`StoreCostProfile::reference`].
    #[serde(default = "default_store_cost_profile")]
    pub store_cost_profile_requested: StoreCostProfile,
    /// The profile that actually governed pricing, or `None` when this process
    /// cannot know it. `Some` for an in-process lane (`generate`/`tenant`),
    /// which prices with the profile it was handed; `None` for the Flight lane,
    /// whose statements ran against a foreign server whose own
    /// `--store-cost-profile` governed -- exactly the requested/effective split
    /// the `logs_request_cost_bytes` fields use, and for the same reason:
    /// stamping the requested value as effective would make two Flight passes at
    /// different profiles look like a controlled comparison. Skipped in JSON
    /// when `None`, keeping the no-null contract.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub store_cost_profile_effective: Option<StoreCostProfile>,
    /// The bulk-scan size trigger threshold the executor ran with:
    /// `--cache-bulk-scan-min-bytes` (the same flag as `ravel-server`'s)
    /// raised to `cache_bytes` when the run had a read cache, through
    /// [`ravel_sql::effective_bulk_scan_min_bytes`], or `None` when it was
    /// off. Skipped in JSON when `None`, keeping the no-null
    /// contract.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_bulk_scan_min_bytes: Option<u64>,
    /// Whether the read cache was also attached to the samples fetcher, the
    /// fetcher a run's `read_cache` is read from. True whenever an in-process
    /// run had a cache (`cache_bytes > 0`), independent of
    /// `cache_bulk_scan_min_bytes`, and false on the Flight lane;
    /// without a cache the samples fetcher reads uncached and `read_cache` is
    /// absent. Skipped in JSON when `false`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub samples_fetcher_cache: bool,
}

/// The profile a report written before the cost stamp existed deserializes to,
/// and the default a run prices at when no profile was chosen: the reference
/// profile (ADR-0996 decision 1).
fn default_store_cost_profile() -> StoreCostProfile {
    StoreCostProfile::reference()
}

/// What a report written before the allocator was recorded (issue #972)
/// deserializes to. The explicit unknown, never a guessed allocator: an old
/// report did not measure it, so it cannot claim one.
fn default_allocator() -> Allocator {
    Allocator::Unknown
}

/// The `warm_catalog` regime a report should record. `--warm-catalog` reuses
/// one in-process [`SqlExecutor`] across statements, so it governs only the
/// in-process lanes; the Flight lane builds no such executor
/// ([`measure_over_flight`] runs each statement over the wire), so the flag
/// changes nothing there. Recording its value on that lane would claim a regime
/// the run never measured (issue #857 review), so a Flight run records `None`,
/// exactly as the effective-ceiling fields do. `flight` is
/// `cfg.flight.is_some()`.
fn recorded_warm_catalog(flight: bool, warm_catalog: bool) -> Option<bool> {
    if flight { None } else { Some(warm_catalog) }
}

/// The tenant ceiling every run used before the knob was configurable.
fn default_tenant_max_bytes() -> usize {
    DEFAULT_TENANT_MAX_BYTES
}

/// The per-query pool ceiling every run used before the knob was recorded in
/// provenance (issue #615); also what a report written before the field existed
/// deserializes to.
fn default_max_query_bytes() -> usize {
    DEFAULT_MAX_QUERY_BYTES
}

/// The engine segment ceiling every run used before the knob was configurable
/// (issue #720); also what a report written before the field existed
/// deserializes to.
fn default_max_segments() -> usize {
    DEFAULT_MAX_SEGMENTS
}

/// What every run used before the knob was configurable (issue #680); also
/// what a report written before the field existed deserializes to.
fn default_fetch_concurrency() -> usize {
    DEFAULT_FETCH_CONCURRENCY
}

/// The logs per-request byte budget every run used before the knob was
/// reachable from the bench (ADR-0904); also what a report written before the
/// field existed deserializes to.
fn default_logs_request_cost_bytes() -> u64 {
    DEFAULT_LOG_REQUEST_COST_BYTES
}

/// [`Provenance::logs_fetch_policy`] for a report written before the policy was
/// stamped: the explicit unknown, never a guessed policy name.
pub const POLICY_NOT_RECORDED: &str = "unknown (not recorded)";

/// What a report written before the fetch policy was stamped deserializes to.
fn default_logs_fetch_policy() -> String {
    POLICY_NOT_RECORDED.to_string()
}

/// Resolve the bench's logs fetch routing exactly as `ravel-server` resolves
/// its own (ADR-0996 decision 2): one call into
/// [`ravel_query::resolve_logs_fetch`] whose two byte quantities are the only
/// thing the fetch layer is handed, so an in-process figure at default flags is
/// the shape a stock server produces.
///
/// The `Option` arguments carry the same distinction the server's flags do:
/// `Some` is "the run set this", and the `unwrap_or` fallback is the compiled-in
/// value the byte-leaning policy resolves to. A run that sets no flag therefore
/// gets `cost-based` against the reference profile, which resolves the time
/// term's request cost and its projection break-even (ADR-2414 decision A3),
/// exactly as the server does.
pub fn logs_fetch_resolution(
    policy: LogsFetchPolicy,
    profile: &StoreCostProfile,
    explicit_request_cost_bytes: Option<u64>,
    explicit_block_range_threshold: Option<u64>,
) -> ResolvedLogsFetch {
    resolve_logs_fetch(
        policy,
        profile,
        explicit_request_cost_bytes,
        explicit_request_cost_bytes.unwrap_or(DEFAULT_LOG_REQUEST_COST_BYTES),
        explicit_block_range_threshold.unwrap_or(DEFAULT_LOG_WHOLE_OBJECT_THRESHOLD),
        explicit_block_range_threshold,
    )
}

/// The deadline every run used before it became configurable (issue #688);
/// also what a report written before the field existed deserializes to.
fn default_deadline_secs() -> u64 {
    30
}

/// The dataset as it sits in the object store, independent of any one query.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DatasetInfo {
    /// Wall time to build and publish the dataset. `Some` for the generated
    /// lane, which builds and times it in process. `None` for the `--tenant`
    /// lane: its load happened out of process through `ravel-cli` before this
    /// run started, so there is nothing here to time, and a load that never
    /// ran must never render as a measured `0.0ms` (issue #834).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub load_wall_ms: Option<f64>,
    /// Bytes stored across the dataset's data objects (summed over the resolved
    /// snapshot's segments).
    pub stored_bytes: u64,
    /// Data objects the dataset comprises: the count of segments a full-window
    /// resolve returns. Per-object cost (LIST, footer read, decode setup) is
    /// paid once per object per query, so this is a first-class figure, not
    /// decoration.
    pub object_count: usize,
    /// Durable rows across the dataset (summed segment sample counts).
    pub rows: u64,
    /// `"pre-compaction"` or `"post-compaction"`: which layout the tenant's
    /// resolved snapshot actually contains, derived from each segment's
    /// `SegmentLevel` (any `L1` segment means compaction has run over at
    /// least part of the tenant). Observed, never an echo of an operator flag
    /// (issue #834).
    pub layout: String,
}

/// The scan diagnostics for one statement, read off the executor's own
/// counters: block pruning selectivity plus the object-store traffic and cache
/// behavior of the cold run.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ScanDiagnostics {
    /// Segments in the snapshot the successful attempt used.
    pub segments: usize,
    /// Blocks the logs scan saw.
    pub blocks_total: u64,
    /// Blocks the logs scan actually read.
    pub blocks_scanned: u64,
    /// Blocks pruned by POSTINGS before any read (ADR-0049).
    pub blocks_pruned_by_postings: u64,
    /// Segments the logs scan skipped before any fetch because their
    /// declared-column statistics excluded a pushed-down predicate (ADR-2121
    /// D1). Counted within [`Self::segments`]. A report written before the
    /// field existed reads as `0`.
    #[serde(default)]
    pub segments_pruned_by_stats: u64,
    /// Distinct cell values a pushed `Contains` arm tested on the cold run
    /// (`SqlStats::contains_cells_tested`). A report written before the field
    /// existed reads as `0`.
    #[serde(default)]
    pub contains_cells_tested: u64,
    /// String cells checked as UTF-8 on the cold run
    /// (`SqlStats::str_cells_validated`). A report written before the field
    /// existed reads as `0`.
    #[serde(default)]
    pub str_cells_validated: u64,
    /// Object-store GET requests the cold run issued.
    pub object_store_get_requests: u64,
    /// Object-store LIST requests the cold run issued.
    pub object_store_list_requests: u64,
    /// Bytes transferred from the object store across every operation kind.
    pub object_store_bytes: u64,
    /// Fetch-cache hits on the cold run.
    pub cache_hits: u64,
    /// Fetch-cache misses on the cold run.
    pub cache_misses: u64,
    /// Bytes served from the fetch cache on the cold run.
    pub cache_bytes: u64,
}

/// The object-store traffic and cache behavior of a single execution, read off
/// the executor's `QueryAccounting`. Recorded once per run (not only the cold
/// run) so a warm repeat can be read for the question it exists to answer: did
/// the second execution drop to plan reads only, or does it still fetch objects
/// (issue #767). The cold run's figures also live in [`ScanDiagnostics`] (the
/// `object_store_*`/`cache_*` fields), kept there for report compatibility.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RunAccounting {
    /// Object-store GET requests this run issued.
    pub object_store_get_requests: u64,
    /// Object-store LIST requests this run issued.
    pub object_store_list_requests: u64,
    /// Bytes transferred from the object store across every operation kind.
    pub object_store_bytes: u64,
    /// Bytes transferred by this run's GET requests alone:
    /// `QueryAccountingSnapshot::s3_bytes(AccountedOp::Get)`. WIRE bytes, the
    /// same kind and the same funnel as [`Self::wire_bytes_by_phase`], which is
    /// what makes this the figure the per-phase split reconciles against
    /// (issue #857). [`Self::object_store_bytes`] cannot serve that role: it
    /// sums every operation kind, so a LIST response's bytes are in it and no
    /// phase can ever claim them.
    ///
    /// Always less than or equal to [`Self::object_store_bytes`], and always
    /// greater than or equal to the sum of [`Self::wire_bytes_by_phase`]. That
    /// second bound is checked on every run by
    /// [`reconcile_run_accounting`]; see its docs for the phases that
    /// legitimately fall short of it.
    #[serde(default)]
    pub object_store_get_bytes: u64,
    /// Fetch-cache hits on this run.
    pub cache_hits: u64,
    /// Fetch-cache misses on this run.
    pub cache_misses: u64,
    /// Bytes served from the fetch cache on this run.
    pub cache_bytes: u64,
    /// Tail sections (SKIP_IDX, and PAGE_DIR on a version-4 object) that this
    /// run's PLAN-phase probes failed to reach, charged to the phase that issued
    /// the probe (`ravel_query::ProbePhase::Plan`): the footer/skip-index reads
    /// `plan_segment` and `plan_segment_block_stats` issue, plus the whole-object
    /// plan fallback for a predicate the skip index cannot decide.
    ///
    /// Counts uncovered tail SECTIONS, not GETs. A short version-4 probe can
    /// miss both SKIP_IDX and PAGE_DIR and increment twice while the fetcher
    /// coalesces their adjacent ranges into a single GET, so this is an upper
    /// bound on the extra requests, never a one-to-one count. Reading it as
    /// GETs overstates the cost of a short probe by up to a factor of two,
    /// which matters because this is the number a probe floor is tightened
    /// against (issue #883, `ravel_query::LOG_SUFFIX_FLOOR_BYTES`). Compare it
    /// with [`Self::object_store_get_requests`] rather than substituting for
    /// it.
    /// It is measured against the probe WINDOW, not against cache residency, so
    /// a warm run reports the same value as the cold one even though its GETs
    /// fall.
    #[serde(default)]
    pub probe_misses_plan: u64,
    /// Tail sections this run's SCAN-phase probes failed to reach, charged to
    /// `ravel_query::ProbePhase::Scan`: the block/page/chunk data reads. Same
    /// units and same window-not-cache semantics as [`Self::probe_misses_plan`];
    /// the run's total is the three `probe_misses_*` fields summed.
    #[serde(default)]
    pub probe_misses_scan: u64,
    /// Tail sections TopK late materialization's phase-2 row fetch failed to
    /// reach, charged to `ravel_query::ProbePhase::Fetch` (issue #797). Same
    /// units and semantics as [`Self::probe_misses_plan`]; 0 on a statement
    /// that runs no late materialization.
    #[serde(default)]
    pub probe_misses_fetch: u64,
    /// WIRE bytes this run transferred, split by the query phase that issued
    /// the request, one entry per `ravel_query::QueryPhase` and no phase twice
    /// (issue #913). Read off `LogSegmentFetcher`'s per-phase counter, so a
    /// phase the RLOG read path does not issue (`resolve`, the catalog's own
    /// commit-record GETs) reports zero here even though those bytes are in
    /// [`Self::object_store_bytes`]; the difference is
    /// [`Self::wire_bytes_unattributed`].
    ///
    /// Wire bytes only: what the store transferred, coalescing holes and
    /// retries included. Never comparable with, and never summable with,
    /// [`Self::page_stored_bytes_decoded`], which is stored page bytes.
    #[serde(default)]
    pub wire_bytes_by_phase: Vec<PhaseWireBytes>,
    /// WIRE bytes in [`Self::object_store_bytes`] that no phase-attributing
    /// funnel claimed, i.e. `object_store_bytes` minus the sum of
    /// [`Self::wire_bytes_by_phase`]. Derived by difference, not measured: the
    /// catalog snapshot resolve issues its commit-record GETs through
    /// `ravel-catalog`, which records them on the query's pooled
    /// `QueryAccounting` and has no per-phase channel. Treat it as "resolve and
    /// anything else outside the log read path", not as a checked figure.
    #[serde(default)]
    pub wire_bytes_unattributed: u64,
    /// GET REQUESTS in [`Self::object_store_get_requests`] that no
    /// phase-attributing funnel claimed: the pooled figure minus the sum of
    /// per-phase `get_requests`. Same design as
    /// [`Self::wire_bytes_unattributed`], derived by difference and audited
    /// by the reconciliation's exact-sum check rather than asserted to zero:
    /// the catalog snapshot resolve issues its commit-record GETs through
    /// `ravel-catalog`, which has no per-phase channel, so the residual is
    /// never zero on a real statement. RLOG GETs that failed or were dropped
    /// mid-flight land here too: the phase accounting counts them when issued,
    /// the per-phase wire counter only when they return. Attributing those resolve GETs is epic
    /// #996 workstream E; when it lands this residual shrinks toward zero and
    /// the reconciliation needs no change.
    ///
    /// `None` is the LEGACY marker: a report written before request counts
    /// existed carries neither per-phase counts nor this residual, and a
    /// defaulted zero would fail the exact-sum check against a nonzero pooled
    /// figure. `None` skips the request reconciliation; a fresh measurement
    /// always records `Some`.
    #[serde(default)]
    pub get_requests_unattributed: Option<u64>,
    /// STORED page bytes this run's decode consumed after column projection:
    /// `QueryAccounting::page_bytes_decoded`, the sum of `PageDesc::len` over
    /// the pages the projection kept. Post-compression bytes as they sit in the
    /// object, NOT bytes transferred and NOT decompressed bytes.
    ///
    /// Both phases of a late-materialized statement: the phase-1 scan's pages
    /// and the phase-2 row fetch's pages, which
    /// [`Self::page_stored_bytes_decoded_fetch`] carries on its own.
    #[serde(default)]
    pub page_stored_bytes_decoded: u64,
    /// The part of [`Self::page_stored_bytes_decoded`] that late
    /// materialization's phase-2 row fetch decoded: the `fetch` phase handle's
    /// `page_bytes_decoded`. Zero for a statement that did not late
    /// materialize, and in a report written before this field existed.
    #[serde(default)]
    pub page_stored_bytes_decoded_fetch: u64,
    /// Fetch amplification of the phase-1 scan: scan-phase WIRE bytes divided
    /// by the STORED page bytes the scan decoded, which is
    /// [`Self::page_stored_bytes_decoded`] minus
    /// [`Self::page_stored_bytes_decoded_fetch`]. How many bytes the store
    /// actually moved for each byte of page the scan went on to decode.
    ///
    /// The numerator is the `scan` entry of [`Self::wire_bytes_by_phase`]: the
    /// BLOCKS-section data ranges, with a coalesced run's unwanted bytes
    /// included because they crossed the wire. Probe, PAGE_DIR, SKIP_IDX and
    /// directory bytes are NOT in it; they are the `probe`/`plan` entries.
    /// Late materialization's phase-2 bytes are in neither the numerator nor
    /// the denominator: they are [`Self::fetch_amplification_phase2`]'s, so a
    /// statement reads the same figure here whether or not it late
    /// materializes.
    ///
    /// Not the same quantity as `page_bytes_fetched / page_bytes_decoded`,
    /// which compares two STORED page-byte figures and describes a pre-version-4
    /// logical block: on an RLOG v4 object a page the query does not want is
    /// never fetched, so that pair overstates amplification by exactly the
    /// bytes v4 avoids.
    ///
    /// `0.0` when the run decoded no page.
    #[serde(default)]
    pub fetch_amplification: f64,
    /// Fetch amplification of late materialization's phase-2 row fetch:
    /// fetch-phase WIRE bytes divided by
    /// [`Self::page_stored_bytes_decoded_fetch`].
    ///
    /// The numerator is the `fetch` entry of [`Self::wire_bytes_by_phase`],
    /// which holds every GET the row fetch issued, its metadata reads (suffix
    /// probe, footer chase, directories) as well as its BLOCKS ranges: the
    /// read path charges both to the one phase and cannot split them. On a
    /// cold run this therefore reads higher than a BLOCKS-only figure would.
    ///
    /// `0.0` when the row fetch decoded no page, including every statement
    /// that did not late materialize.
    #[serde(default)]
    pub fetch_amplification_phase2: f64,
    /// Logs-scan segment opens this run resolved to the WHOLE-OBJECT read, on
    /// the fast path and on the unplanned route:
    /// `QueryAccountingSnapshot::logs_whole_object_opens` (ADR-0904).
    ///
    /// The unit is a SEGMENT OPEN, not a statement and not a request. One
    /// statement spanning several segments contributes one open per segment and
    /// can take both routes within the single query, so this and
    /// [`Self::logs_ranged_opens`] each count segments, and their sum is the
    /// count of segments opened on the fast path or unplanned. An open is NOT
    /// one GET: a whole-object open issues a single GET, but a ranged open
    /// issues several, so neither figure
    /// is comparable with [`Self::object_store_get_requests`] beside it. Read it
    /// as "which read shape the router chose for this run's segments", never as
    /// a request count.
    #[serde(default)]
    pub logs_whole_object_opens: u64,
    /// Logs-scan fast-path segment opens this run resolved to the RANGED
    /// column-chunk read: `QueryAccountingSnapshot::logs_ranged_opens`
    /// (ADR-0904). Same SEGMENT-OPEN unit and same not-a-request caveat as
    /// [`Self::logs_whole_object_opens`]; one ranged open issues several GETs.
    #[serde(default)]
    pub logs_ranged_opens: u64,
    /// This run's `LogsScanExec` wall-clock timing (`SqlStats::scan_timing`),
    /// `None` on a report written before it existed or on a Flight run, where
    /// the executor is out of process. Sums over partitions overlap in wall
    /// time and are never a latency; see the field docs on
    /// [`ScanTimingReport`].
    #[serde(default)]
    pub scan_timing: Option<ScanTimingReport>,
    /// Process CPU time (user plus system, every thread) this run consumed,
    /// from `/proc/self/stat`; `None` where that file is unreadable. Divided
    /// by the elapsed wall time it is the run's mean core occupancy.
    #[serde(default)]
    pub cpu_ms: Option<f64>,
    /// Process peak resident set (`VmHWM`, KiB) after this run. Cumulative
    /// over the process: it never falls, so only its growth across a run is
    /// attributable to that run.
    #[serde(default)]
    pub peak_rss_kb: Option<u64>,
    /// The run's `stats.cache`, in the shape `POST /api/v1/sql` reports it
    /// (`ravel_sql::stats_json::cache_json`): the intent the statement read
    /// under and the read cache's per-intent hits and bytes served. `None`
    /// unless the samples fetcher carried the cache
    /// (`Provenance::samples_fetcher_cache`). Skipped in JSON when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_cache: Option<serde_json::Value>,
}

/// The report form of `ravel_sql::ScanTiming`: nanoseconds on the exec's
/// monotonic clock, folded over every logs-scan partition of the plan.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScanTimingReport {
    /// Segment-open stall summed over partitions, and the largest single
    /// partition's total. The sum overlaps in wall time across partitions.
    pub open_elapsed_ns: u64,
    pub open_elapsed_max_ns: u64,
    pub open_pending_polls: u64,
    pub segments_opened: u64,
    pub reopen_elapsed_ns: u64,
    pub reopens: u64,
    /// Synchronous decode plus Arrow build, summed and per-partition max.
    pub decode_build_elapsed_ns: u64,
    pub decode_build_elapsed_max_ns: u64,
    pub emit_elapsed_ns: u64,
    /// Longest single partition's wait on the shared plan barrier, and the
    /// barrier's own cost counted once.
    pub planning_wait_elapsed_max_ns: u64,
    pub plan_init_elapsed_ns: u64,
    /// Exec creation to the earliest batch, and to the last partition's end.
    pub first_batch_elapsed_min_ns: u64,
    pub stream_elapsed_max_ns: u64,
    pub polls: u64,
    pub polls_pending: u64,
    pub partitions: u64,
    /// Per-`(partition, segment)` open-start, open-ready and done offsets.
    pub segments: Vec<SegmentTimingReport>,
}

/// One row of [`ScanTimingReport::segments`].
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct SegmentTimingReport {
    pub partition: u64,
    pub segment: u64,
    pub open_start_ns: u64,
    pub open_ready_ns: u64,
    pub done_ns: u64,
}

impl From<&ScanTiming> for ScanTimingReport {
    fn from(t: &ScanTiming) -> Self {
        ScanTimingReport {
            open_elapsed_ns: t.open_elapsed_ns,
            open_elapsed_max_ns: t.open_elapsed_max_ns,
            open_pending_polls: t.open_pending_polls,
            segments_opened: t.segments_opened,
            reopen_elapsed_ns: t.reopen_elapsed_ns,
            reopens: t.reopens,
            decode_build_elapsed_ns: t.decode_build_elapsed_ns,
            decode_build_elapsed_max_ns: t.decode_build_elapsed_max_ns,
            emit_elapsed_ns: t.emit_elapsed_ns,
            planning_wait_elapsed_max_ns: t.planning_wait_elapsed_max_ns,
            plan_init_elapsed_ns: t.plan_init_elapsed_ns,
            first_batch_elapsed_min_ns: t.first_batch_elapsed_min_ns,
            stream_elapsed_max_ns: t.stream_elapsed_max_ns,
            polls: t.polls,
            polls_pending: t.polls_pending,
            partitions: t.partitions,
            segments: t
                .segments
                .iter()
                .map(|s| SegmentTimingReport {
                    partition: s.partition,
                    segment: s.segment,
                    open_start_ns: s.open_start_ns,
                    open_ready_ns: s.open_ready_ns,
                    done_ns: s.done_ns,
                })
                .collect(),
        }
    }
}

/// Kernel tick rate assumed when converting `/proc/self/stat` times, in Hz.
///
/// Not read from the kernel: `sysconf(_SC_CLK_TCK)` needs a `libc` dependency
/// this crate does not have. Checked as 100 on the amd64 measurement host
/// (`getconf CLK_TCK`); the arm64 class has not been checked. A host reporting
/// anything else scales `cpu_ms` by `USER_HZ / 100` with no error, so check it
/// before reading a `cpu_ms` figure from an unfamiliar machine.
const ASSUMED_CLK_TCK_HZ: u64 = 100;

/// `/proc/self/stat` fields 14 and 15, converted at [`ASSUMED_CLK_TCK_HZ`].
/// `None` when the file cannot be read or parsed, which is every non-Linux
/// host.
fn process_cpu_ns() -> Option<u64> {
    let stat = std::fs::read_to_string("/proc/self/stat").ok()?;
    // The command name (field 2) is parenthesised and may contain spaces, so
    // fields are counted from after the closing parenthesis.
    let rest = stat.rsplit_once(')')?.1;
    let mut fields = rest.split_whitespace();
    // `rest` starts at field 3 (state); utime is field 14 and stime field 15.
    let utime: u64 = fields.nth(11)?.parse().ok()?;
    let stime: u64 = fields.next()?.parse().ok()?;
    Some((utime + stime) * (1_000_000_000 / ASSUMED_CLK_TCK_HZ))
}

/// Process peak resident set in KiB (`VmHWM` from `/proc/self/status`), or
/// `None` where it cannot be read.
fn process_peak_rss_kb() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find(|l| l.starts_with("VmHWM:"))?;
    line.split_whitespace().nth(1)?.parse().ok()
}

/// One phase's share of a run's WIRE bytes (issue #913).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PhaseWireBytes {
    /// The phase, as `ravel_query::QueryPhase::name` spells it: `resolve`,
    /// `plan`, `probe`, or `scan`.
    pub phase: String,
    /// Bytes the object store transferred for this phase's requests, coalescing
    /// holes and retries included. WIRE bytes; never stored or decompressed
    /// bytes.
    pub wire_bytes: u64,
    /// GET requests this phase issued, recorded by the same call that charges
    /// the bytes above, so the two describe the same GETs (issue #857).
    /// Defaulted on read so a legacy report whose phase entries predate the
    /// field still deserializes; zero here means "not recorded", and the
    /// legacy report's request reconciliation is skipped through
    /// `RunAccounting::get_requests_unattributed` being `None`.
    #[serde(default)]
    pub get_requests: u64,
}

/// One entry per `QueryPhase`, in `QueryPhase::ALL` order, each phase exactly
/// once. Driven off `ALL` rather than a hand-written list so a new phase cannot
/// be silently dropped from the report (issue #913).
fn phase_wire_bytes(counts: &PhaseWireByteCounts) -> Vec<PhaseWireBytes> {
    QueryPhase::ALL
        .iter()
        .map(|phase| PhaseWireBytes {
            phase: phase.name().to_string(),
            wire_bytes: counts.phase(*phase),
            get_requests: counts.phase_requests(*phase),
        })
        .collect()
}

/// One phase's WIRE bytes over the STORED page bytes it decoded. `0.0` when
/// nothing was decoded, so a statement that read no page reports no ratio rather than an
/// infinity that would poison any aggregate over the report.
fn amplification(wire_bytes: u64, page_stored_bytes_decoded: u64) -> f64 {
    if page_stored_bytes_decoded == 0 {
        return 0.0;
    }
    wire_bytes as f64 / page_stored_bytes_decoded as f64
}

/// Check one run's per-phase split against the pooled figures beside it, and
/// fail the measurement loudly when they do not reconcile (issue #857).
///
/// Run for every statement and every run of a real measurement pass, not only
/// in tests: a per-phase figure that nobody asserts on is decoration, and the
/// defect this catches -- a GET whose bytes the plumbing charges to two phases,
/// or a phase dropped from the report entirely -- is invisible in the printed
/// table, where an under-attributed phase reads as a genuinely cheap phase.
///
/// # What is checked
///
/// 1. Every `QueryPhase` appears exactly once, in `QueryPhase::ALL` order, with
///    no unknown phase name. A report is built from `ALL`, so this holds by
///    construction for a freshly measured run; it does not for a report read
///    back from JSON, which is how a comparison pass consumes one.
/// 2. The attributed sum never EXCEEDS [`RunAccounting::object_store_get_bytes`].
///    This is the double-count detector: both channels are written from one
///    place per GET (`LogSegmentFetcher::store_get` records the bytes onto the
///    query's `QueryAccounting` and onto the phase counter in adjacent lines),
///    so the phase total is a subset of the pooled GET total and can only
///    exceed it if some call site recorded one GET into two phases.
/// 3. The attributed sum plus [`RunAccounting::wire_bytes_unattributed`] is
///    exactly [`RunAccounting::object_store_bytes`], which is what makes the
///    residual auditable rather than a number derived and then forgotten.
/// 4. [`RunAccounting::fetch_amplification`] is exactly the scan-phase wire
///    bytes over [`RunAccounting::page_stored_bytes_decoded`] minus
///    [`RunAccounting::page_stored_bytes_decoded_fetch`], and
///    [`RunAccounting::fetch_amplification_phase2`] exactly the fetch-phase
///    wire bytes over [`RunAccounting::page_stored_bytes_decoded_fetch`], both
///    compared on bit patterns, so the table cannot show a ratio that its own
///    numerator and denominator do not produce. The phase-2 decoded bytes
///    must not exceed the statement's.
///
/// # Why this is NOT an exact equality
///
/// The obvious check -- attributed equals pooled -- would fail on every real
/// statement, because three sources put bytes in the pooled figure that no
/// phase can claim. They are reported as
/// [`RunAccounting::wire_bytes_unattributed`], not asserted away:
///
/// - The catalog snapshot resolve issues its commit-record GETs through
///   `ravel-catalog`, which records them on the query's pooled
///   `QueryAccounting` and holds no handle on the per-phase counter. Every
///   statement pays this, so the residual is never zero.
/// - Only `LogSegmentFetcher` feeds this per-phase wire counter. A metrics or
///   spans statement reads through `SegmentFetcher`/`SpanSegmentFetcher`, which
///   never write it (the spans ranged trace read splits `stats.phases`, a
///   different counter), so its whole read is residual here.
/// - `object_store_bytes` sums every operation kind, so a LIST response's bytes
///   are in it and in no phase. Check 2 uses the GET-only figure for exactly
///   this reason; check 3 uses the all-kinds total because that is the
///   quantity the residual is defined against.
pub fn reconcile_run_accounting(id: &str, run: usize, acc: &RunAccounting) -> Result<(), String> {
    let expected: Vec<&str> = QueryPhase::ALL.iter().map(|p| p.name()).collect();
    let got: Vec<&str> = acc
        .wire_bytes_by_phase
        .iter()
        .map(|p| p.phase.as_str())
        .collect();
    if got != expected {
        return Err(format!(
            "entry `{id}` run {run}: wire_bytes_by_phase must carry every phase exactly once in \
             QueryPhase::ALL order, got {got:?}, expected {expected:?}"
        ));
    }

    let attributed = acc
        .wire_bytes_by_phase
        .iter()
        .fold(0u64, |a, p| a.saturating_add(p.wire_bytes));
    if attributed > acc.object_store_get_bytes {
        return Err(format!(
            "entry `{id}` run {run}: per-phase wire bytes sum to {attributed}, above the pooled \
             GET total {}, so a GET was charged to more than one phase",
            acc.object_store_get_bytes
        ));
    }
    if acc.object_store_get_bytes > acc.object_store_bytes {
        return Err(format!(
            "entry `{id}` run {run}: GET bytes {} exceed the all-kinds total {}",
            acc.object_store_get_bytes, acc.object_store_bytes
        ));
    }
    if attributed.saturating_add(acc.wire_bytes_unattributed) != acc.object_store_bytes {
        return Err(format!(
            "entry `{id}` run {run}: per-phase wire bytes {attributed} plus the unattributed \
             residual {} are {}, not the pooled {}",
            acc.wire_bytes_unattributed,
            attributed.saturating_add(acc.wire_bytes_unattributed),
            acc.object_store_bytes
        ));
    }

    // Request-count reconciliation, same design as bytes: the attributed sum
    // is a subset of the pooled GET count (double-count detector), and the
    // sum plus the derived residual is EXACTLY the pooled figure, so the
    // resolve-path gap is audited rather than asserted away. A LEGACY report
    // (written before request counts existed) carries `None` for the
    // residual and its request reconciliation is skipped outright: its
    // per-phase counts are absent-defaulted zeros that describe nothing, and
    // failing it against a nonzero pooled figure would reject every old
    // report unread.
    if let Some(residual) = acc.get_requests_unattributed {
        let attributed_requests = acc
            .wire_bytes_by_phase
            .iter()
            .fold(0u64, |a, p| a.saturating_add(p.get_requests));
        if attributed_requests > acc.object_store_get_requests {
            return Err(format!(
                "entry `{id}` run {run}: per-phase GET requests sum to {attributed_requests}, \
                 above the pooled {}, so a GET was counted into more than one phase",
                acc.object_store_get_requests
            ));
        }
        if attributed_requests.saturating_add(residual) != acc.object_store_get_requests {
            return Err(format!(
                "entry `{id}` run {run}: per-phase GET requests {attributed_requests} plus the \
                 unattributed residual {residual} are {}, not the pooled {}",
                attributed_requests.saturating_add(residual),
                acc.object_store_get_requests
            ));
        }
    }

    if acc.page_stored_bytes_decoded_fetch > acc.page_stored_bytes_decoded {
        return Err(format!(
            "entry `{id}` run {run}: phase-2 stored decoded page bytes {} exceed the \
             statement's {}",
            acc.page_stored_bytes_decoded_fetch, acc.page_stored_bytes_decoded
        ));
    }
    let scan_wire_bytes = acc.wire_bytes_by_phase[QueryPhase::Scan.index()].wire_bytes;
    let scan_decoded = acc
        .page_stored_bytes_decoded
        .saturating_sub(acc.page_stored_bytes_decoded_fetch);
    let expected_amplification = amplification(scan_wire_bytes, scan_decoded);
    if acc.fetch_amplification.to_bits() != expected_amplification.to_bits() {
        return Err(format!(
            "entry `{id}` run {run}: fetch_amplification {} is not scan wire bytes \
             {scan_wire_bytes} over the scan's stored decoded page bytes {scan_decoded} \
             ({expected_amplification})",
            acc.fetch_amplification
        ));
    }
    let fetch_wire_bytes = acc.wire_bytes_by_phase[QueryPhase::Fetch.index()].wire_bytes;
    let expected_phase2 = amplification(fetch_wire_bytes, acc.page_stored_bytes_decoded_fetch);
    if acc.fetch_amplification_phase2.to_bits() != expected_phase2.to_bits() {
        return Err(format!(
            "entry `{id}` run {run}: fetch_amplification_phase2 {} is not fetch wire bytes \
             {fetch_wire_bytes} over the row fetch's stored decoded page bytes {} \
             ({expected_phase2})",
            acc.fetch_amplification_phase2, acc.page_stored_bytes_decoded_fetch
        ));
    }
    Ok(())
}

/// One measured statement.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EntryReport {
    /// The corpus entry id.
    pub id: String,
    /// Fastest of the `runs` executions, in milliseconds.
    pub min_ms: f64,
    /// Median of the `runs` executions (nearest-rank), in milliseconds.
    pub median_ms: f64,
    /// Slowest of the `runs` executions, in milliseconds.
    pub max_ms: f64,
    /// The first (cold) execution against a fresh catalog and executor, in
    /// milliseconds.
    pub cold_ms: f64,
    /// Rows the statement returned.
    pub rows_returned: usize,
    /// Where the time went. `Some` for the in-process lanes, which read the
    /// executor's own counters. `None` for the Flight lane: those counters are
    /// executor-side state a Flight SQL response does not carry, and reporting
    /// zeros would read as "nothing was scanned".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scan: Option<ScanDiagnostics>,
    /// Object-store accounting for every execution, in run order (index 0 is
    /// the cold run), so a warm repeat's GETs/bytes/cache hits can be read
    /// rather than only the cold run's (issue #767). Length equals the report's
    /// `runs` for an in-process lane. `None` for the Flight lane, whose response
    /// carries no executor accounting (same reason `scan` is `None`). Index 0
    /// duplicates the `cold_*` figures in `scan`, which stay for compatibility.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub per_run_accounting: Option<Vec<RunAccounting>>,
}

/// One statement that was not run because the dataset does not satisfy its
/// declared-column dependency. Distinct from a zero-latency measurement: a skip
/// carries no timing at all.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SkippedEntry {
    /// The corpus entry id.
    pub id: String,
    /// The declared attribute key that was missing (or present at the wrong
    /// type).
    pub missing_key: String,
    /// A human-readable reason naming the key and the type it needed.
    pub reason: String,
}

/// One statement that was run and failed (a wall-deadline expiry, a memory
/// budget exhaustion, a planning error). Recorded only when the run was asked to
/// continue past failures; otherwise the first failure aborts the run. Distinct
/// from a skip: this statement was executed and produced no number.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FailedEntry {
    /// The corpus entry id.
    pub id: String,
    /// Which execution failed (0 is the cold run). Earlier runs' latencies are
    /// discarded: a partial min/median/max would read as a measurement.
    pub run: usize,
    /// The executor's error, verbatim.
    pub error: String,
}

/// One statement's outcome, emitted the moment it is known. This is what the
/// progress stream carries: a run over a large dataset can take hours and the
/// full [`SqlLatencyReport`] is only written at the end, so a crash or a kill
/// late in the run would otherwise lose every number already measured.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum EntryEvent {
    Measured(EntryReport),
    Skipped(SkippedEntry),
    Failed(FailedEntry),
}

/// An append-only JSON-lines sink for [`EntryEvent`]s, flushed after every
/// line so the file is complete up to the last finished statement at any
/// instant. `None` when no progress path was configured.
struct ProgressSink {
    file: std::fs::File,
}

impl ProgressSink {
    fn open(path: &std::path::Path) -> Result<Self, Error> {
        let file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .map_err(|e| format!("open progress file {}: {e}", path.display()))?;
        Ok(ProgressSink { file })
    }

    fn write(&mut self, event: &EntryEvent) -> Result<(), Error> {
        use std::io::Write;
        let line = serde_json::to_string(event)?;
        writeln!(self.file, "{line}")?;
        self.file.flush()?;
        Ok(())
    }
}

/// The full report: provenance, dataset shape, measured statements, the
/// statements skipped for an unsatisfied declared-column dependency, and the
/// statements that ran and failed.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SqlLatencyReport {
    pub provenance: Provenance,
    pub dataset: DatasetInfo,
    pub entries: Vec<EntryReport>,
    pub skipped: Vec<SkippedEntry>,
    #[serde(default)]
    pub failed: Vec<FailedEntry>,
    /// Modeled object-store cost of the whole pass at the stamped profile
    /// (ADR-0996 decision 3). The request term prices BILLED ATTEMPTS per class;
    /// this harness has no attempt source (the in-process lanes count CALLS
    /// through `QueryAccounting`, the Flight lane carries no accounting at all),
    /// so the request term is ABSENT here, never a cost modeled from calls. The
    /// transfer and retrieval terms price the pass's GET wire bytes and appear
    /// only when the profile carries a nonzero byte price. Defaulted on read so
    /// a report written before it existed still deserializes.
    #[serde(default)]
    pub modeled_cost: ModeledCost,
    /// Time to first byte and time to last byte of every GET `measure_corpus`
    /// issued (every run of every statement, cold and warm together, and the
    /// `--explain` plans), by read phase and requested size
    /// ([`crate::get_latency`], issue #2976). Null on the Flight lane, whose
    /// GETs run in the server. Defaulted on read so a report written before it
    /// existed still deserializes.
    #[serde(default)]
    pub get_latency: Option<GetLatencyReport>,
}

/// Total GET wire bytes the pass moved: summed over every recorded run of every
/// measured statement (`RunAccounting::object_store_get_bytes`, WIRE bytes). The
/// Flight lane records no per-run accounting, so its entries contribute zero;
/// combined with its `None` effective profile, a Flight pass models no byte cost.
fn total_get_wire_bytes(entries: &[EntryReport]) -> u64 {
    entries
        .iter()
        .flat_map(|e| e.per_run_accounting.iter().flatten())
        .fold(0u64, |acc, run| {
            acc.saturating_add(run.object_store_get_bytes)
        })
}

/// Model the pass's cost at `profile`, or model nothing on the Flight lane.
///
/// This harness has no attempt source, so the request term is always absent
/// (the ABSENT-attempts contract, never a cost from calls); the byte terms
/// price `entries`' GET wire bytes and appear only when `profile` carries a
/// nonzero byte price. The Flight lane has no effective profile AND no
/// wire-byte accounting in this process, so modeling it from the requested
/// profile would price zero recorded bytes and emit `Some(0)` byte terms —
/// an unknown cost dressed as a known zero. Every term stays absent instead.
fn model_pass_cost(
    is_flight: bool,
    profile: &StoreCostProfile,
    entries: &[EntryReport],
) -> ModeledCost {
    if is_flight {
        return ModeledCost::default();
    }
    let wire_bytes = total_get_wire_bytes(entries);
    ModeledCost::model(profile, None, None, wire_bytes, wire_bytes)
}

/// Inputs for the generated lane.
pub struct GenerateConfig {
    pub store: Arc<dyn ObjectStoreBackend>,
    pub store_backend: String,
    pub region: String,
    pub endpoint: String,
    /// Statements to measure (the checked-in corpus, or an external file).
    pub entries: Vec<CorpusEntry>,
    /// Executions per statement.
    pub runs: usize,
    /// Distinct log records to generate.
    pub records: usize,
    /// Records per RLOG object; the record set is split into
    /// `ceil(records / records_per_object)` objects, so this is the lever that
    /// makes object count a measurable variable in process.
    pub records_per_object: usize,
    /// Extra distinct filler attribute keys per record, on top of the fixed
    /// `duration_ms` declared column, to widen the schema.
    pub extra_attrs: usize,
    /// Per-query DataFusion memory-pool ceiling, in bytes, fed to
    /// [`SqlConfig::max_query_bytes`]. Mirrors `ravel-server`'s
    /// `--sql-max-query-bytes` (ADR-0088): raise it to measure a heavy query
    /// that otherwise aborts with `query memory budget exhausted`. Defaults to
    /// [`ravel_sql::DEFAULT_MAX_QUERY_BYTES`], so an unset flag leaves the
    /// executor's budget byte-for-byte unchanged.
    pub max_query_bytes: usize,
    /// Read-cache byte budget (ADR-0046) to attach to the query fetcher. `0`
    /// (the default) attaches no cache, leaving the fetcher byte-for-byte as
    /// before; `> 0` builds a RAM tier of this size.
    pub cache_bytes: u64,
    /// Per-statement wall deadline handed to every [`SqlRequest`].
    pub deadline: Duration,
    /// When `true`, a statement whose execution fails is recorded in
    /// [`SqlLatencyReport::failed`] and the run moves on; when `false` the first
    /// failure aborts the run with its error.
    pub continue_on_error: bool,
    /// [`EngineConfig::fetch_concurrency`] for the executor: the logs scan's
    /// partition count and the bound on in-flight segment fetches per query
    /// (ADR-0088's single coupled knob, `ravel-server --fetch-concurrency`).
    /// Defaults to [`ravel_query::DEFAULT_FETCH_CONCURRENCY`].
    pub fetch_concurrency: usize,
    /// Explicit `--sql-partition-count` override (ADR-1195): DataFusion's
    /// `target_partitions`, unbundled from `fetch_concurrency`. `None` falls
    /// back to `fetch_concurrency`, leaving today's behaviour byte-for-byte
    /// unchanged. Reaches [`EngineConfig::sql_partition_count`].
    pub sql_partition_count: Option<usize>,
    /// Explicit `--store-get-concurrency` override (ADR-1195): the
    /// process-wide in-flight object-store GET cap, unbundled from
    /// `fetch_concurrency`. `None` falls back to `fetch_concurrency`, leaving
    /// today's behaviour byte-for-byte unchanged. Reaches
    /// [`EngineConfig::store_get_concurrency`].
    pub store_get_concurrency: Option<usize>,
    /// Append one JSON line per finished statement ([`EntryEvent`]) to this
    /// file as the run goes, flushed per line, so a run killed hours in still
    /// leaves every number it had measured. `None` writes nothing.
    pub progress_jsonl: Option<std::path::PathBuf>,
    /// Per-tenant SQL memory ceiling, the `SqlExecutor`'s tenant accountant
    /// limit (`ravel-server --sql-tenant-max-bytes`). Enforced across a
    /// tenant's concurrent queries and SEPARATE from `max_query_bytes`: a
    /// statement can clear the per-query pool and still be refused here, so
    /// both have to be raised together to measure a heavy aggregate.
    pub tenant_max_bytes: usize,
    /// Whether an exact-typed query may repartition its final aggregation
    /// (ADR-0094 amended by issue #741, `ravel-server
    /// --sql-parallel-final-aggregation`). Reaches
    /// `SqlConfig::parallel_final_aggregation`; `true` is the compiled-in
    /// default, and `--sql-parallel-final-aggregation=false` is the opt-out.
    pub parallel_final_aggregation: bool,
    /// The engine's `max_segments` ceiling, the same knob as `ravel-server
    /// --max-segments`. Reaches `SqlConfig::engine.max_segments`; a statement
    /// fanning out over more sealed, below-watermark segments than this is
    /// refused with `query fans out over too many segments` (ADR-0073
    /// decision 2). Defaults to [`ravel_query::DEFAULT_MAX_SEGMENTS`], so an
    /// unset flag leaves the ceiling byte-for-byte unchanged.
    pub max_segments: usize,
    /// When `Some`, write each statement's physical plan (`--explain`) to
    /// `<dir>/<id>.txt` before measuring it, so the DataFusion optimizer rules
    /// that fired (AggregateStatistics, single_distinct_to_groupby, pushdown)
    /// are readable per statement. Not timed and not part of the report's
    /// numbers. `None` writes no plan.
    pub explain_dir: Option<std::path::PathBuf>,
    /// Reuse one `SqlExecutor` (and its in-process catalog caches) across every
    /// statement (`--warm-catalog`) instead of building a fresh cold executor
    /// per statement. See [`Provenance::warm_catalog`] for why this matters: a
    /// server's resolve phase is warm for every statement after the first, and
    /// a cold-per-statement bench diverges from it by re-paying the resolve
    /// GETs each time (issue #857).
    pub warm_catalog: bool,
    /// Pin the logs suffix-probe window to this many bytes, or `None` for the
    /// per-object derivation ([`ravel_query::derive_suffix_len`], issue #883).
    /// `None` leaves today's derivation byte-for-byte untouched; `Some(n)`
    /// reaches [`ExecutorSettings::logs_suffix_len`] and so
    /// [`ravel_query::LogSegmentFetcher::with_suffix_len`]. No `ravel-server`
    /// flag corresponds to it: this is the seam a probe sweep sets the window
    /// through.
    pub logs_suffix_len: Option<u64>,
    /// Explicit logs per-request byte budget (`--logs-request-cost-bytes`,
    /// ADR-0904). `Some` WINS over [`Self::logs_fetch_policy`] for the rate, the
    /// expert escape hatch of ADR-0996 decision 2; `None` lets the policy derive
    /// it. Reaches [`EngineConfig::logs_request_cost_bytes`] and the fetcher's
    /// request cost through [`logs_fetch_resolution`] only, never directly.
    pub logs_request_cost_bytes: Option<u64>,
    /// The logs fetch policy the pass measures (`--logs-fetch-policy`, ADR-0996
    /// decision 2), resolved with [`Self::store_cost_profile`] into the two byte
    /// quantities the fetch layer runs on.
    pub logs_fetch_policy: LogsFetchPolicy,
    /// Explicit routing threshold (`--logs-block-range-threshold`): object size
    /// above which a logs read takes the ranged per-block path. `None` leaves
    /// the compiled-in 512 KiB as the policy's input; a saturated resolution
    /// overrides either one.
    pub logs_block_range_threshold: Option<u64>,
    /// The store cost profile the pass is priced at (ADR-0996 decision 1),
    /// stamped verbatim into provenance, used to model the pass's cost, and read
    /// by a `cost-based` [`Self::logs_fetch_policy`] to derive the request cost.
    /// Defaults to [`StoreCostProfile::reference`].
    pub store_cost_profile: StoreCostProfile,
}

/// Where the Flight lane sends its statements.
///
/// Present unconditionally so [`TenantConfigInput`] has one shape under every
/// feature set; only the code that *uses* it is behind `flight-lane`, and a
/// binary built without that feature refuses a run that sets this rather than
/// silently measuring in process.
#[derive(Clone, Debug)]
pub struct FlightTarget {
    /// `host:port` of the server's gRPC listener (`ravel-server
    /// --listen-grpc`, which carries Flight SQL when the server is built with
    /// its `flight-sql` feature).
    pub endpoint: String,
    /// Bearer credential the server's tenant resolver maps to the tenant under
    /// measurement, sent as `authorization: Bearer <token>`. `None` sends no
    /// credential, which only reaches a server configured to resolve tenants
    /// some other way.
    pub token: Option<String>,
}

/// Inputs for the loaded-tenant lane.
pub struct TenantConfigInput {
    pub store: Arc<dyn ObjectStoreBackend>,
    pub store_backend: String,
    pub region: String,
    pub endpoint: String,
    /// The tenant already loaded in `store`.
    pub tenant: String,
    /// Statements to measure.
    pub entries: Vec<CorpusEntry>,
    /// Executions per statement.
    pub runs: usize,
    /// Event-time window handed to the catalog resolve.
    pub window: TimeRange,
    /// Injected clock reading bounding that window.
    pub now_ns: i64,
    /// The operator's optional belief about which layout the tenant is in,
    /// checked against the resolved snapshot rather than trusted (issue
    /// #834). `Some` refuses the run if it disagrees with what the snapshot's
    /// segments actually are; `None` skips the check. Either way,
    /// `SqlLatencyReport::dataset.layout` is always the observed value, never
    /// this flag echoed back.
    pub compaction: Option<Compaction>,
    /// Per-query DataFusion memory-pool ceiling, in bytes, fed to
    /// [`SqlConfig::max_query_bytes`]. Mirrors `ravel-server`'s
    /// `--sql-max-query-bytes` (ADR-0088): raise it to measure a heavy query
    /// that otherwise aborts with `query memory budget exhausted`. Defaults to
    /// [`ravel_sql::DEFAULT_MAX_QUERY_BYTES`], so an unset flag leaves the
    /// executor's budget byte-for-byte unchanged.
    pub max_query_bytes: usize,
    /// Operator-supplied shard count. `Some(n)` overrides the durable
    /// provisioning record (and is required for a tenant that predates those
    /// records); `None` resolves the count from the record's shard ceiling
    /// (issue #677).
    pub shards: Option<u32>,
    /// Read-cache byte budget (ADR-0046) to attach to the query fetcher. `0`
    /// (the default) attaches no cache; `> 0` builds a RAM tier of this size so
    /// the second and later runs of a statement can serve from cache.
    pub cache_bytes: u64,
    /// Per-statement wall deadline handed to every [`SqlRequest`].
    pub deadline: Duration,
    /// When `true`, a statement whose execution fails is recorded in
    /// [`SqlLatencyReport::failed`] and the run moves on; when `false` the first
    /// failure aborts the run with its error.
    pub continue_on_error: bool,
    /// [`EngineConfig::fetch_concurrency`] for the executor: the logs scan's
    /// partition count and the bound on in-flight segment fetches per query
    /// (ADR-0088's single coupled knob, `ravel-server --fetch-concurrency`).
    /// Defaults to [`ravel_query::DEFAULT_FETCH_CONCURRENCY`].
    pub fetch_concurrency: usize,
    /// Explicit `--sql-partition-count` override (ADR-1195): DataFusion's
    /// `target_partitions`, unbundled from `fetch_concurrency`. `None` falls
    /// back to `fetch_concurrency`, leaving today's behaviour byte-for-byte
    /// unchanged. Reaches [`EngineConfig::sql_partition_count`].
    pub sql_partition_count: Option<usize>,
    /// Explicit `--store-get-concurrency` override (ADR-1195): the
    /// process-wide in-flight object-store GET cap, unbundled from
    /// `fetch_concurrency`. `None` falls back to `fetch_concurrency`, leaving
    /// today's behaviour byte-for-byte unchanged. Reaches
    /// [`EngineConfig::store_get_concurrency`].
    pub store_get_concurrency: Option<usize>,
    /// Append one JSON line per finished statement ([`EntryEvent`]) to this
    /// file as the run goes, flushed per line, so a run killed hours in still
    /// leaves every number it had measured. `None` writes nothing.
    pub progress_jsonl: Option<std::path::PathBuf>,
    /// Per-tenant SQL memory ceiling, the `SqlExecutor`'s tenant accountant
    /// limit (`ravel-server --sql-tenant-max-bytes`). Enforced across a
    /// tenant's concurrent queries and SEPARATE from `max_query_bytes`: a
    /// statement can clear the per-query pool and still be refused here, so
    /// both have to be raised together to measure a heavy aggregate.
    pub tenant_max_bytes: usize,
    /// Whether an exact-typed query may repartition its final aggregation
    /// (ADR-0094 amended by issue #741, `ravel-server
    /// --sql-parallel-final-aggregation`). Reaches
    /// `SqlConfig::parallel_final_aggregation`; `true` is the compiled-in
    /// default, and `--sql-parallel-final-aggregation=false` is the opt-out.
    pub parallel_final_aggregation: bool,
    /// The engine's `max_segments` ceiling, the same knob as `ravel-server
    /// --max-segments`. Reaches `SqlConfig::engine.max_segments`; a statement
    /// fanning out over more sealed, below-watermark segments than this is
    /// refused with `query fans out over too many segments` (ADR-0073
    /// decision 2). ADR-0073 decision 2 counts only sealed, below-watermark
    /// segments, so a freshly loaded tenant can sit far above this ceiling and
    /// only trip it once a fold seals its hours (issue #720). Defaults to
    /// [`ravel_query::DEFAULT_MAX_SEGMENTS`].
    pub max_segments: usize,
    /// When `Some`, write each statement's physical plan (`--explain`) to
    /// `<dir>/<id>.txt` before measuring it, so the DataFusion optimizer rules
    /// that fired (AggregateStatistics, single_distinct_to_groupby, pushdown)
    /// are readable per statement. Not timed and not part of the report's
    /// numbers. Ignored by the Flight lane, which has no in-process plan to
    /// display. `None` writes no plan.
    pub explain_dir: Option<std::path::PathBuf>,
    /// `Some` executes every statement through a running server's Flight SQL
    /// endpoint instead of an in-process [`SqlExecutor`]. The dataset stanza
    /// and the declared-column set are still resolved from `store` directly:
    /// a Flight client cannot read the tenant's catalog, and the skip check
    /// needs the declarations.
    pub flight: Option<FlightTarget>,
    /// Reuse one `SqlExecutor` (and its in-process catalog caches) across every
    /// statement (`--warm-catalog`) instead of building a fresh cold executor
    /// per statement. See [`Provenance::warm_catalog`]. Ignored by the Flight
    /// lane, which builds no in-process executor.
    pub warm_catalog: bool,
    /// Pin the logs suffix-probe window to this many bytes, or `None` for the
    /// per-object derivation ([`ravel_query::derive_suffix_len`], issue #883).
    /// `None` leaves today's derivation byte-for-byte untouched; `Some(n)`
    /// reaches [`ExecutorSettings::logs_suffix_len`] and so
    /// [`ravel_query::LogSegmentFetcher::with_suffix_len`]. No `ravel-server`
    /// flag corresponds to it: this is the seam a probe sweep sets the window
    /// through. Reaches the in-process fetcher only; the Flight lane never
    /// applies it (the setting is not on the Flight wire).
    pub logs_suffix_len: Option<u64>,
    /// Explicit logs per-request byte budget (`--logs-request-cost-bytes`,
    /// ADR-0904). `Some` WINS over [`Self::logs_fetch_policy`] for the rate, the
    /// expert escape hatch of ADR-0996 decision 2; `None` lets the policy derive
    /// it. Reaches the in-process executor only, through
    /// [`logs_fetch_resolution`]; the Flight lane never applies it (no Flight
    /// header, and the server's own config governs there).
    pub logs_request_cost_bytes: Option<u64>,
    /// The logs fetch policy the pass measures (`--logs-fetch-policy`, ADR-0996
    /// decision 2), resolved with [`Self::store_cost_profile`] into the two byte
    /// quantities the fetch layer runs on. In-process lane only, for the same
    /// reason as the two byte flags.
    pub logs_fetch_policy: LogsFetchPolicy,
    /// Explicit routing threshold (`--logs-block-range-threshold`): object size
    /// above which a logs read takes the ranged per-block path. `None` leaves
    /// the compiled-in 512 KiB as the policy's input; a saturated resolution
    /// overrides either one.
    pub logs_block_range_threshold: Option<u64>,
    /// The store cost profile the pass is priced at (ADR-0996 decision 1),
    /// stamped verbatim into provenance, used to model the pass's cost, and read
    /// by a `cost-based` [`Self::logs_fetch_policy`] to derive the request cost.
    /// On the Flight lane it is stamped as the REQUESTED profile only; the
    /// effective profile is `None`, because the foreign server's own
    /// `--store-cost-profile` governed there. Defaults to
    /// [`StoreCostProfile::reference`].
    pub store_cost_profile: StoreCostProfile,
}

fn percentile(sorted_ns: &[u64], pct: f64) -> u64 {
    if sorted_ns.is_empty() {
        return 0;
    }
    let rank = ((sorted_ns.len() - 1) as f64 * pct).round() as usize;
    sorted_ns[rank.min(sorted_ns.len() - 1)]
}

fn host_logical_cores() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
}

/// The first `required_declaration` of `entry` that no attribute column of
/// `declared` satisfies (absent key, or present at the wrong type), or `None`
/// if every requirement is met. Shared by both lanes: the generated lane installs the union so this
/// returns `None`, the tenant lane resolves the durable set so it may not.
fn first_unsatisfied(
    entry: &CorpusEntry,
    declared: &[DeclaredColumn],
) -> Option<(String, DeclaredType)> {
    for req in &entry.required_declarations {
        let want = req.ty.as_declared_type();
        // A body column of that SQL name reads other data than the statement is
        // about.
        let satisfied = declared
            .iter()
            .any(|d| d.attribute_key() == Some(req.key.as_str()) && d.ty == want);
        if !satisfied {
            return Some((req.key.clone(), want));
        }
    }
    None
}

/// The union of every entry's `required_declarations`, as a declared-column
/// set to install for the generated lane. A key required at two types by two
/// entries keeps its first-seen type; the corpus never does that (the gate
/// would still run, but the second entry would then be skipped, which the smoke
/// test would catch).
fn declaration_union(entries: &[CorpusEntry]) -> Vec<DeclaredColumn> {
    let mut out: Vec<DeclaredColumn> = Vec::new();
    for entry in entries {
        for req in &entry.required_declarations {
            let ty = req.ty.as_declared_type();
            if !out
                .iter()
                .any(|d| d.attribute_key() == Some(req.key.as_str()))
            {
                out.push(DeclaredColumn::new(req.key.clone(), ty));
            }
        }
    }
    out
}

/// Build ADR-0046's RAM read cache sized to `cache_bytes` (never called for a
/// `0` budget; that path attaches no cache at all).
///
/// `max_entry_bytes` is the whole budget so no RLOG object the bench measures is
/// silently rejected as too large; the byte budget still bounds total
/// residency. `max_entries` is derived rather than fixed: RLOG objects are tens
/// of KiB or larger, so byte pressure, not entry count, should be the binding
/// limit -- one entry per 4 KiB of budget, floored so a tiny budget stays
/// usable, keeps the count well clear of that role.
fn build_read_cache(cache_bytes: u64) -> Arc<Cache<CacheFetchError>> {
    let max_entries = (cache_bytes / 4096).max(64) as usize;
    Arc::new(Cache::new(CacheLimits::new(
        cache_bytes,
        max_entries,
        cache_bytes,
    )))
}

/// Build a fresh executor over `store` with `declared` installed, its catalog
/// configured for `shard_count` shards, and `cache` (when present) attached to
/// the log fetcher and the samples fetcher. Fresh per corpus entry so the first
/// run is genuinely cold: a shared executor would let one statement warm the next through the catalog and
/// fetch caches.
///
/// `shard_count` reaches the resolve because these direct-built catalogs run
/// with provisioning enforcement off, where the scan set is `0..shard_count`
/// for every hour (ravel_catalog docs on `read_scan_generations`); the tenant
/// lane resolves that count before calling here so a multi-shard tenant is no
/// longer measured over shard 0 alone.
/// The executor knobs a run configures. They travel together because they are
/// only meaningful together: a statement refused by one ceiling says nothing
/// about the others, and a table is comparable only when all of them match.
///
/// Every field but [`Self::logs_suffix_len`] is a flag `ravel-server` also has.
/// That one is a measurement knob with no server equivalent, for the reason its
/// own doc gives.
// issue #720: carries `--sql-max-segments` and `--explain`.
#[derive(Clone, Copy, Debug)]
pub struct ExecutorSettings {
    /// Per-query DataFusion pool ceiling (`--sql-max-query-bytes`).
    pub max_query_bytes: usize,
    /// Shards the catalog resolve scans (issue #677).
    pub shard_count: u32,
    /// Scan partitions and in-flight segment fetches (`--fetch-concurrency`).
    pub fetch_concurrency: usize,
    /// Explicit `--sql-partition-count` override (ADR-1195). `None` falls
    /// back to `fetch_concurrency`. Reaches [`EngineConfig::sql_partition_count`].
    pub sql_partition_count: Option<usize>,
    /// Explicit `--store-get-concurrency` override (ADR-1195). `None` falls
    /// back to `fetch_concurrency`. Reaches
    /// [`EngineConfig::store_get_concurrency`].
    pub store_get_concurrency: Option<usize>,
    /// Per-tenant ceiling across a tenant's concurrent queries
    /// (`--sql-tenant-max-bytes`), a SECOND limit under `max_query_bytes`.
    pub tenant_max_bytes: usize,
    /// ADR-0094 repartitioned final aggregation
    /// (`--sql-parallel-final-aggregation`).
    pub parallel_final_aggregation: bool,
    /// Sealed, below-watermark segments a statement may fan out over
    /// (`--max-segments`), ADR-0073 decision 2.
    pub max_segments: usize,
    /// Object size above which a logs read fetches only the pruning-relevant
    /// parts instead of the whole object (ADR-0107), `ravel-server`'s
    /// `logs_block_range_threshold`. `0` routes every object through the ranged
    /// probe-then-fetch path, which is the only path that probes at all: at or
    /// below the threshold an object is read whole in one GET with no suffix
    /// probe and therefore no probe miss.
    pub logs_block_range_threshold: u64,
    /// Suffix-probe length to pin, or `None` for the per-object derivation
    /// ([`ravel_query::derive_suffix_len`], #883). No server flag corresponds to
    /// it: the probe floor is a calibrated constant, and the only sound way to
    /// move it is to sweep the window against measured probe misses first, which
    /// is what this knob exists for.
    pub logs_suffix_len: Option<u64>,
    /// Per-request byte budget the logs planner charges each object against when
    /// deciding whether to route a scan through the ranged probe-then-fetch path
    /// (ADR-0904), the same knob as `ravel-server --logs-request-cost-bytes`.
    /// Reaches [`EngineConfig::logs_request_cost_bytes`] and, like the server's,
    /// the fetcher's own request cost. Both this and
    /// [`Self::logs_block_range_threshold`] are RESOLVED quantities on the
    /// measurement lanes ([`logs_fetch_resolution`]), never raw flag values.
    pub logs_request_cost_bytes: u64,
    /// The projection break-even the same resolution produced (ADR-2414
    /// decision A3), handed to the fetcher and the engine config exactly as
    /// `ravel-server` hands it over. `None` outside cost-based.
    pub logs_projection_break_even_bytes: Option<u64>,
    /// The policy the two byte quantities above were resolved from, carried into
    /// [`EngineConfig::logs_fetch_policy`] so the engine config the bench builds
    /// names the same intent the server's would.
    pub logs_fetch_policy: LogsFetchPolicy,
    /// Read bytes at or above which a filtered `logs` statement sent as SQL
    /// text reads as a bulk scan from its next execution, handed to
    /// [`SqlExecutor::with_cache_bulk_scan_min_bytes`]: the generated lane
    /// sets it to `--cache-bulk-scan-min-bytes` floored at the read cache's
    /// size, as `ravel-server` does. `None`
    /// leaves the predicate-free rule alone, as an unset server flag does, and
    /// keeps the read cache off the samples fetcher.
    pub cache_bulk_scan_min_bytes: Option<u64>,
}

impl Default for ExecutorSettings {
    fn default() -> Self {
        // The policy and the two byte quantities it resolves to are one
        // setting: a default that named `cost-based` but carried the
        // byte-minimal constants would route one way and report another.
        let resolved = logs_fetch_resolution(
            LogsFetchPolicy::default(),
            &StoreCostProfile::reference(),
            None,
            None,
        );
        ExecutorSettings {
            max_query_bytes: DEFAULT_MAX_QUERY_BYTES,
            shard_count: 1,
            fetch_concurrency: DEFAULT_FETCH_CONCURRENCY,
            sql_partition_count: None,
            store_get_concurrency: None,
            tenant_max_bytes: DEFAULT_TENANT_MAX_BYTES,
            parallel_final_aggregation: true,
            max_segments: DEFAULT_MAX_SEGMENTS,
            logs_block_range_threshold: resolved.block_range_threshold,
            logs_suffix_len: None,
            logs_request_cost_bytes: resolved.request_cost_bytes,
            logs_projection_break_even_bytes: resolved.projection_break_even_bytes,
            logs_fetch_policy: LogsFetchPolicy::default(),
            cache_bulk_scan_min_bytes: None,
        }
    }
}

/// The executor plus the probe-miss counter of the log fetcher inside it
/// (#883). The counter has to be cloned out here, before the fetcher is moved
/// into the executor, because nothing downstream hands it back: `SqlOutcome`
/// carries a `QueryAccountingSnapshot`, which has no probe-miss field, and
/// widening that type would change the distributed accounting protobuf, a frozen
/// contract. See [`measure_corpus`] for how a per-run figure is taken from an
/// accumulating counter.
struct ColdExecutor {
    executor: SqlExecutor,
    probe_misses: ProbeMissCounter,
    /// Per-phase WIRE bytes of the same log fetcher (#913), cloned out for the
    /// same reason as `probe_misses`: `SqlOutcome` carries only a pooled
    /// `QueryAccountingSnapshot`, which has no per-phase byte field.
    wire_bytes: PhaseWireByteCounter,
    /// GET permits the log fetcher was built with, read off the fetcher before
    /// it moves into the executor. Cloned out for the same reason as the two
    /// counters above: nothing downstream hands it back, and it is the only
    /// place a test can prove `--store-get-concurrency` reached the limiter
    /// rather than stopping at the config the report stamps.
    ///
    /// Written on every build and read only by those tests, so the lib target
    /// sees a field nobody reads and `-D warnings` rejects it. Scoped to the
    /// builds where that is actually true, rather than a blanket allow, so a
    /// field that goes dead in test builds too still reports.
    #[cfg_attr(not(test), allow(dead_code))]
    get_limiter_permits: usize,
}

/// An executor setting [`EngineConfig::validate`] refuses, named by the bench
/// flag that carried it. Boxed into [`Error`]; tests downcast to it.
#[derive(Debug, thiserror::Error)]
#[error("invalid {flag}: {source}")]
pub struct ExecutorConfigError {
    /// The flag whose value the engine refused, or the config field when no
    /// bench flag sets it.
    pub flag: &'static str,
    #[source]
    pub source: EngineConfigError,
}

/// The [`EngineConfig`] an in-process executor runs with, refused through
/// [`EngineConfig::validate`], the check `ravel-server` runs on its own. A zero
/// `--sql-partition-count` or `--store-get-concurrency` is an error here, not a
/// value DataFusion or the GET limiter would reinterpret. `fetch_concurrency`
/// is clamped to 1 before validation, so `--fetch-concurrency 0` keeps running
/// at 1 (see [`knob_effective`]).
fn executor_engine_config(settings: &ExecutorSettings) -> Result<EngineConfig, Error> {
    let engine = EngineConfig {
        fetch_concurrency: settings.fetch_concurrency.max(1),
        sql_partition_count: settings.sql_partition_count,
        store_get_concurrency: settings.store_get_concurrency,
        max_segments: settings.max_segments,
        logs_request_cost_bytes: settings.logs_request_cost_bytes,
        logs_block_range_threshold: settings.logs_block_range_threshold,
        logs_projection_break_even_bytes: settings.logs_projection_break_even_bytes,
        logs_fetch_policy: settings.logs_fetch_policy,
        ..EngineConfig::default()
    };
    engine.validate().map_err(|source| {
        let flag = match source {
            EngineConfigError::ZeroSqlPartitionCount => "--sql-partition-count",
            EngineConfigError::ZeroGetLimiterPermits => "--store-get-concurrency",
            EngineConfigError::ZeroFetchConcurrency => "--fetch-concurrency",
            EngineConfigError::ZeroFetchBound => "logs_max_fetch_run_bytes",
            EngineConfigError::ZeroPromqlFetchFanout => "promql_fetch_fanout",
            EngineConfigError::ZeroMaxSeries => "max_series",
            EngineConfigError::ZeroMaxSamples => "max_samples",
        };
        Error::from(ExecutorConfigError { flag, source })
    })?;
    Ok(engine)
}

/// Whether [`cold_executor`] also attaches the read cache to the samples
/// fetcher: whenever `cache_bytes` gives the run a cache, as `ravel-server`
/// attaches its cache to every fetcher, so `--cache-bulk-scan-min-bytes` only
/// moves the executor's intent classification.
fn samples_fetcher_takes_cache(cache_bytes: u64) -> bool {
    cache_bytes > 0
}

fn cold_executor(
    store: &Arc<dyn ObjectStoreBackend>,
    declared: &[DeclaredColumn],
    cache: Option<Arc<Cache<CacheFetchError>>>,
    settings: ExecutorSettings,
) -> Result<ColdExecutor, Error> {
    let engine = executor_engine_config(&settings)?;
    let ExecutorSettings {
        max_query_bytes,
        shard_count,
        fetch_concurrency,
        store_get_concurrency,
        tenant_max_bytes,
        parallel_final_aggregation,
        logs_block_range_threshold,
        logs_suffix_len,
        logs_request_cost_bytes,
        logs_projection_break_even_bytes,
        cache_bulk_scan_min_bytes,
        ..
    } = settings;
    let catalog = Arc::new(Catalog::new(
        Arc::clone(store),
        CatalogConfig {
            shard_count,
            ..CatalogConfig::default()
        },
    )?);
    // The same wiring `ravel-server` does (issue #700): without it the logs
    // fetcher's permit pool stays at its compiled-in 16 and a scan planned at
    // more partitions than that queues on it, so the bench would measure a
    // ceiling the flag cannot move.
    //
    // Sized by `store_get_concurrency`, falling back to `fetch_concurrency`,
    // which is how `EngineConfig::store_get_concurrency()` resolves it
    // (ADR-1195). Sizing it by `fetch_concurrency` alone left
    // `--store-get-concurrency` inert in this lane while the report still
    // stamped an `effective` value for it, so a sweep of the flag measured one
    // configuration repeatedly and looked stamped while doing it.
    // The request cost has to be handed to the fetcher here, exactly as
    // `ravel-server` hands it over: the quantity lives on the block-range
    // fetcher this builder owns, so a fetcher built without it keeps the
    // compiled-in default and the resolved rate governs nothing (issue #1139).
    let mut log_fetcher = LogSegmentFetcher::new(Arc::clone(store))
        .with_max_concurrent_gets(store_get_concurrency.unwrap_or(fetch_concurrency).max(1))
        .with_block_range_threshold(logs_block_range_threshold)
        .with_request_cost_bytes(logs_request_cost_bytes)
        .with_projection_break_even_bytes(logs_projection_break_even_bytes);
    if let Some(n) = logs_suffix_len {
        log_fetcher = log_fetcher.with_suffix_len(n);
    }
    if let Some(cache) = &cache {
        log_fetcher = log_fetcher.with_cache(Arc::clone(cache));
    }
    // Cloned after every builder, because `with_block_range_threshold` and the
    // rest rebuild the inner `BlockRangeFetcher`; the counter itself survives
    // them, but taking the handle last keeps that a local fact rather than an
    // ordering the reader has to verify.
    let probe_misses = log_fetcher.probe_miss_counter();
    let wire_bytes = log_fetcher.phase_wire_byte_counter();
    let get_limiter_permits = log_fetcher.get_limiter_permits();
    // `stats.cache` is read off the samples fetcher's cache, so the same cache
    // goes there too whenever one exists, as `ravel-server` wires it; a
    // logs-only corpus reads nothing through that fetcher.
    let mut fetcher = SegmentFetcher::new(Arc::clone(store));
    if let Some(cache) = cache {
        fetcher = fetcher.with_cache(cache);
    }
    let executor = SqlExecutor::new(
        catalog,
        fetcher,
        log_fetcher,
        SpanSegmentFetcher::new(Arc::clone(store)),
        SqlConfig {
            max_query_bytes,
            engine,
            parallel_final_aggregation,
            // The bench reporter is the one reader of the per-segment scan
            // timeline (issue #913): production leaves `SqlConfig::
            // segment_timing` off, but this executor's whole job is to report
            // it.
            segment_timing: true,
            // `fetch_concurrency` is always set here, as `ravel-server
            // --fetch-concurrency` sets it, and that flag turns the
            // first-attempt floor off; it also keeps
            // `sql_partition_count_effective` the count a final aggregate's
            // exchange plans.
            first_attempt_min_partitions: 0,
            ..SqlConfig::default()
        },
        tenant_max_bytes.max(1),
    )
    .with_declared_column_source(Arc::new(StaticDeclaredColumns::new(declared.to_vec())))
    .with_cache_bulk_scan_min_bytes(cache_bulk_scan_min_bytes);
    Ok(ColdExecutor {
        executor,
        probe_misses,
        wire_bytes,
        get_limiter_permits,
    })
}

/// The physical plan for `sql`, rendered as the indented text `--explain`
/// writes. Resolves and plans through the same executor the measurement uses
/// (`resolve_snapshot` then `plan_pinned`), so the plan reflects the exact
/// declared columns, snapshot, and engine config the timed run would see, then
/// formats it with DataFusion's [`displayable`]. Not executed and not timed.
///
/// `EXPLAIN <statement>` is not run as SQL: `ravel_sql::validate` rejects an
/// `EXPLAIN` statement as not read-only, so the plan is built through the
/// executor's existing `create_physical_plan` API instead, which is the same
/// first step [`PinnedQuery::execute`] takes.
async fn explain_plan_text(
    executor: &SqlExecutor,
    tenant_hash: TenantHash,
    req: &SqlRequest,
    sql: &str,
    declared: &[DeclaredColumn],
) -> Result<String, Error> {
    let accounting = QueryAccounting::new();
    let (snapshot, _estimate) = executor
        .resolve_snapshot(tenant_hash, req, &accounting)
        .await?;
    let planned = executor
        .plan_pinned(tenant_hash, snapshot, sql, &accounting, declared)
        .await?;
    let plan = planned.create_physical_plan().await?;
    Ok(displayable(plan.as_ref()).indent(true).to_string())
}

/// Measure `entries` against a dataset already durable in `store`, using
/// `declared` as the tenant's declared-column configuration. This is the shared
/// core both lanes drive; they differ only in how the dataset was written and
/// how `declared` was obtained.
///
/// Each entry gets a fresh [`cold_executor`] and is executed `runs` times; the
/// first run is the cold number. An entry whose `required_declarations` are not
/// all satisfied by `declared` is skipped with its missing key named and never
/// executed.
///
/// When `warm_catalog` is set, one executor (and one read cache, when
/// `cache_bytes > 0`) is built once and reused for every statement instead of
/// a fresh one per statement. This mirrors a server's process-level catalog and
/// `RecordCache`, whose resolve phase is warm for every statement after the
/// first; under it only the first statement's run 0 is a genuine cold resolve
/// (issue #857).
#[allow(clippy::too_many_arguments)]
pub async fn measure_corpus(
    store: &Arc<dyn ObjectStoreBackend>,
    tenant_hash: TenantHash,
    entries: &[CorpusEntry],
    declared: &[DeclaredColumn],
    runs: usize,
    window: TimeRange,
    now_ns: i64,
    cache_bytes: u64,
    deadline: Duration,
    continue_on_error: bool,
    progress_jsonl: Option<&std::path::Path>,
    settings: ExecutorSettings,
    warm_catalog: bool,
    explain_dir: Option<&std::path::Path>,
) -> Result<(Vec<EntryReport>, Vec<SkippedEntry>, Vec<FailedEntry>), Error> {
    let runs = runs.max(1);
    let mut measured = Vec::new();
    let mut skipped = Vec::new();
    let mut failed = Vec::new();
    let mut progress = progress_jsonl.map(ProgressSink::open).transpose()?;

    // `--warm-catalog`: one executor (and one read cache) reused across every
    // statement, so the catalog resolve of every statement after the first is
    // served from the warm in-process `RecordCache`/`HeadCache`, exactly as a
    // server's process-level catalog would (issue #857). Built once here; the
    // per-entry `None` path below keeps the cold-per-statement default.
    let shared_executor = if warm_catalog {
        let cache = (cache_bytes > 0).then(|| build_read_cache(cache_bytes));
        Some(cold_executor(store, declared, cache, settings)?)
    } else {
        None
    };

    // CPU flamegraph lane (issue #365's pattern; see crate::profiling). Covers
    // every entry's execution, both lanes (run_generated/run_tenant funnel
    // through this one function), so a query-side profile always reflects the
    // full corpus rather than one statement in isolation.
    //
    // The profiled multi-run refusal (issue #616) lives in the binary, not here:
    // deciding it from process-global env inside library code would make an
    // exported RAVEL_BENCH_PROFILE_SVG fail unrelated tests that legitimately
    // pass runs > 1, and it would fire only after the resolve and LIST fan-out
    // this function is called with.
    let profile = crate::profiling::ProfileSession::from_env("sql_latency_bench");

    'entries: for entry in entries {
        // Verify the declared-column dependency before running anything. A
        // missing declared column reads NULL for every row, so an unsatisfied
        // entry must be skipped, not run: removing this guard lets the entry
        // execute and report a plausible-but-wrong latency.
        if let Some((missing_key, want)) = first_unsatisfied(entry, declared) {
            let skip = SkippedEntry {
                id: entry.id.clone(),
                missing_key: missing_key.clone(),
                reason: format!(
                    "required declared column `{missing_key}` ({want:?}) is not satisfied by the \
                     dataset under measurement"
                ),
            };
            if let Some(sink) = progress.as_mut() {
                sink.write(&EntryEvent::Skipped(skip.clone()))?;
            }
            skipped.push(skip);
            continue;
        }

        // Cold default: a fresh cache and executor per entry (not per run) so
        // run 0 is genuinely cold while later runs of the SAME statement can
        // serve from it; sharing one cache across entries would warm one
        // statement from another's reads over the same segments. Under
        // `--warm-catalog` the one `shared_executor` built above is reused
        // instead, deliberately warming each statement from the last.
        // The cold path builds a fresh executor owned by this iteration;
        // `owned_executor` holds it alive for the run loop below. The warm path
        // borrows the one `shared_executor` instead and leaves this unused.
        let owned_executor;
        let built: &ColdExecutor = match &shared_executor {
            Some(shared) => shared,
            None => {
                let cache = (cache_bytes > 0).then(|| build_read_cache(cache_bytes));
                owned_executor = cold_executor(store, declared, cache, settings)?;
                &owned_executor
            }
        };
        let executor: &SqlExecutor = &built.executor;
        // #883: the log fetcher's probe-miss counter accumulates for the life of
        // the fetcher, which under `--warm-catalog` is the whole corpus. Every
        // per-run figure below is a difference of two snapshots taken around
        // that run, so a shared executor attributes each statement's misses to
        // that statement and never to the ones before it.
        let probe_misses = &built.probe_misses;
        // #913: the same accumulate-and-difference treatment for the per-phase
        // wire bytes, and for the same reason.
        let wire_bytes = &built.wire_bytes;
        let req = SqlRequest {
            sql: entry.sql.clone(),
            window,
            window_defaulted: false,
            min_tokens: Vec::new(),
            now_ns,
            deadline,
            row_window: false,
            max_rows: None,
            budgets: None,
        };

        // EXPLAIN side artifact, before any timed run and never counted in the
        // numbers below. A query-side failure here (a snapshot resolve error,
        // a planning error, an over-`max_segments` fan-out) is left for the
        // measurement loop to record in `failed`: writing a plan is not the
        // question the report answers, so it must not change control flow.
        // Only a file-write failure propagates, because that is an operator
        // configuration error (`--explain-dir` unwritable), not a query result.
        if let Some(dir) = explain_dir
            && let Ok(plan_text) =
                explain_plan_text(executor, tenant_hash, &req, &entry.sql, declared).await
        {
            let path = dir.join(format!("{}.txt", entry.id));
            std::fs::write(&path, plan_text)
                .map_err(|e| format!("write explain plan {}: {e}", path.display()))?;
        }

        let mut latencies_ns = Vec::with_capacity(runs);
        let mut per_run_accounting = Vec::with_capacity(runs);
        let mut cold_ns = 0u64;
        let mut rows_returned = 0usize;
        let mut scan = ScanDiagnostics {
            segments: 0,
            blocks_total: 0,
            blocks_scanned: 0,
            blocks_pruned_by_postings: 0,
            segments_pruned_by_stats: 0,
            contains_cells_tested: 0,
            str_cells_validated: 0,
            object_store_get_requests: 0,
            object_store_list_requests: 0,
            object_store_bytes: 0,
            cache_hits: 0,
            cache_misses: 0,
            cache_bytes: 0,
        };

        for run in 0..runs {
            // Taken here, after the EXPLAIN side artifact above, so a plan
            // written for `--explain-dir` is not charged to run 0.
            let probe_misses_before = probe_misses.snapshot();
            let wire_bytes_before = wire_bytes.snapshot();
            let cpu_before = process_cpu_ns();
            let start = Instant::now();
            let outcome = match executor.execute(tenant_hash, &req).await {
                Ok(outcome) => outcome,
                Err(e) if continue_on_error => {
                    let failure = FailedEntry {
                        id: entry.id.clone(),
                        run,
                        error: e.to_string(),
                    };
                    if let Some(sink) = progress.as_mut() {
                        sink.write(&EntryEvent::Failed(failure.clone()))?;
                    }
                    failed.push(failure);
                    continue 'entries;
                }
                Err(e) => {
                    return Err(Error::from(format!(
                        "entry `{}` failed to execute: {e}",
                        entry.id
                    )));
                }
            };
            let elapsed_ns = start.elapsed().as_nanos() as u64;
            let cpu_ms = match (cpu_before, process_cpu_ns()) {
                (Some(before), Some(after)) => Some(after.saturating_sub(before) as f64 / 1e6),
                _ => None,
            };
            latencies_ns.push(elapsed_ns);
            // Record accounting for every run, not only the cold one: the warm
            // run exists to answer whether the second execution drops to plan
            // reads only or still fetches objects, and that is unreadable from
            // the cold figures alone (issue #767).
            let acc = &outcome.accounting;
            // #883: this run's share of an accumulating counter. The GETs a miss
            // costs are already in `object_store_get_requests` above; this says
            // how many of them the probe window is responsible for.
            let run_probe_misses = probe_misses.snapshot().saturating_sub(&probe_misses_before);
            // #913: this run's WIRE bytes per phase, and the amplification they
            // and the run's STORED decoded page bytes form.
            let run_wire = wire_bytes.snapshot().saturating_sub(&wire_bytes_before);
            let fetch_decoded = outcome.phase_accounting.fetch.page_bytes_decoded;
            per_run_accounting.push(RunAccounting {
                object_store_get_requests: acc.s3_requests(AccountedOp::Get),
                object_store_list_requests: acc.s3_requests(AccountedOp::List),
                object_store_bytes: acc.total_s3_bytes(),
                // #857: the GET-only figure the per-phase split reconciles
                // against. The all-kinds total above cannot serve that role.
                object_store_get_bytes: acc.s3_bytes(AccountedOp::Get),
                cache_hits: acc.cache_hits,
                cache_misses: acc.cache_misses,
                cache_bytes: acc.cache_bytes,
                probe_misses_plan: run_probe_misses.plan,
                probe_misses_scan: run_probe_misses.scan,
                probe_misses_fetch: run_probe_misses.fetch,
                wire_bytes_by_phase: phase_wire_bytes(&run_wire),
                wire_bytes_unattributed: acc.total_s3_bytes().saturating_sub(run_wire.total()),
                get_requests_unattributed: Some(
                    acc.s3_requests(AccountedOp::Get)
                        .saturating_sub(run_wire.total_requests()),
                ),
                page_stored_bytes_decoded: acc.page_bytes_decoded,
                page_stored_bytes_decoded_fetch: fetch_decoded,
                fetch_amplification: amplification(
                    run_wire.phase(QueryPhase::Scan),
                    acc.page_bytes_decoded.saturating_sub(fetch_decoded),
                ),
                fetch_amplification_phase2: amplification(
                    run_wire.phase(QueryPhase::Fetch),
                    fetch_decoded,
                ),
                // #904: which read shape the logs-scan router chose for this
                // run's fast-path segments. Read directly off the per-query
                // snapshot (like the GET/bytes fields), not diffed against a
                // shared accumulator: `outcome.accounting` is this execution's
                // own handle.
                logs_whole_object_opens: acc.logs_whole_object_opens,
                logs_ranged_opens: acc.logs_ranged_opens,
                scan_timing: Some(ScanTimingReport::from(&outcome.stats.scan_timing)),
                cpu_ms,
                peak_rss_kb: process_peak_rss_kb(),
                read_cache: outcome.stats.cache.as_ref().map(cache_json),
            });
            // #857: check the split against the pooled figures the moment it is
            // recorded. This is not a statement failure, so `continue_on_error`
            // does not swallow it: a statement that fails to execute is a
            // result the report exists to carry, while a phase total that does
            // not reconcile means every per-phase figure in this pass is
            // untrustworthy.
            reconcile_run_accounting(
                &entry.id,
                run,
                per_run_accounting
                    .last()
                    .expect("the entry just pushed above"),
            )?;
            if run == 0 {
                // The cold run's block counters and rows go into `scan`; its
                // object-store/cache figures are kept there too (as the
                // `cold_*` fields) for report compatibility, and now also live
                // at index 0 of `per_run_accounting`.
                cold_ns = elapsed_ns;
                rows_returned = outcome.output.num_rows();
                scan = ScanDiagnostics {
                    segments: outcome.stats.segments,
                    blocks_total: outcome.stats.blocks_total,
                    blocks_scanned: outcome.stats.blocks_scanned,
                    blocks_pruned_by_postings: outcome.stats.blocks_pruned_by_postings,
                    segments_pruned_by_stats: outcome.stats.segments_pruned_by_stats,
                    contains_cells_tested: outcome.stats.contains_cells_tested,
                    str_cells_validated: outcome.stats.str_cells_validated,
                    object_store_get_requests: acc.s3_requests(AccountedOp::Get),
                    object_store_list_requests: acc.s3_requests(AccountedOp::List),
                    object_store_bytes: acc.total_s3_bytes(),
                    cache_hits: acc.cache_hits,
                    cache_misses: acc.cache_misses,
                    cache_bytes: acc.cache_bytes,
                };
            }
        }

        let mut sorted = latencies_ns.clone();
        sorted.sort_unstable();
        let to_ms = |ns: u64| ns as f64 / 1e6;
        let report = EntryReport {
            id: entry.id.clone(),
            min_ms: to_ms(*sorted.first().unwrap()),
            median_ms: to_ms(percentile(&sorted, 0.50)),
            max_ms: to_ms(*sorted.last().unwrap()),
            cold_ms: to_ms(cold_ns),
            rows_returned,
            scan: Some(scan),
            per_run_accounting: Some(per_run_accounting),
        };
        if let Some(sink) = progress.as_mut() {
            sink.write(&EntryEvent::Measured(report.clone()))?;
        }
        measured.push(report);
    }

    profile.finish();

    Ok((measured, skipped, failed))
}

/// Measure `entries` by executing each statement through a running server's
/// Flight SQL endpoint, the path an external client actually takes.
///
/// Same loop as [`measure_corpus`], same [`EntryReport`], same progress
/// stream; the differences are forced by the wire. The skip check still runs
/// off `declared`, which the caller resolved from the object store, because a
/// Flight client cannot read the tenant's catalog. Every entry it produces
/// carries `scan: None`: block counters, object-store request counts, and
/// cache hits are executor-side state the Flight response does not carry.
///
/// The window travels in the request metadata (`x-ravel-start` /
/// `x-ravel-end`, Unix float seconds), which is how ravel-sql's Flight service
/// reads it -- the Flight SQL command itself carries no window. The deadline
/// travels the same way as `x-ravel-timeout`, and the server clamps it to its
/// own maximum.
#[cfg(feature = "flight-lane")]
async fn measure_over_flight(
    target: &FlightTarget,
    cfg: &TenantConfigInput,
    declared: &[DeclaredColumn],
) -> Result<(Vec<EntryReport>, Vec<SkippedEntry>, Vec<FailedEntry>), Error> {
    use arrow_flight::sql::client::FlightSqlServiceClient;
    use tonic::transport::Channel;

    let runs = cfg.runs.max(1);
    let mut measured = Vec::new();
    let mut skipped = Vec::new();
    let mut failed = Vec::new();
    let mut progress = cfg
        .progress_jsonl
        .as_deref()
        .map(ProgressSink::open)
        .transpose()?;

    let uri = format!("http://{}", target.endpoint);
    let channel = Channel::from_shared(uri.clone())
        .map_err(|e| format!("invalid Flight endpoint `{uri}`: {e}"))?;

    'entries: for entry in &cfg.entries {
        if let Some((missing_key, want)) = first_unsatisfied(entry, declared) {
            let skip = SkippedEntry {
                id: entry.id.clone(),
                missing_key: missing_key.clone(),
                reason: format!(
                    "required declared column `{missing_key}` ({want:?}) is not satisfied by the \
                     dataset under measurement"
                ),
            };
            if let Some(sink) = progress.as_mut() {
                sink.write(&EntryEvent::Skipped(skip.clone()))?;
            }
            skipped.push(skip);
            continue;
        }

        // One client per entry, connected lazily. Lazily matters: an
        // unreachable endpoint must surface as the statement's error inside the
        // run loop, where `continue_on_error` governs it, rather than aborting
        // the whole run before any entry has been attempted.
        let mut client = FlightSqlServiceClient::new(channel.clone().connect_lazy());
        if let Some(token) = &target.token {
            client.set_header("authorization", format!("Bearer {token}"));
        }
        client.set_header("x-ravel-start", seconds_header(cfg.window.start_ns));
        client.set_header("x-ravel-end", seconds_header(cfg.window.end_ns));
        client.set_header("x-ravel-timeout", format!("{}", cfg.deadline.as_secs_f64()));

        let mut latencies_ns = Vec::with_capacity(runs);
        let mut cold_ns = 0u64;
        let mut rows_returned = 0usize;

        for run in 0..runs {
            let start = Instant::now();
            let rows = match execute_over_flight(&mut client, &entry.sql).await {
                Ok(rows) => rows,
                Err(e) if cfg.continue_on_error => {
                    let failure = FailedEntry {
                        id: entry.id.clone(),
                        run,
                        error: e.to_string(),
                    };
                    if let Some(sink) = progress.as_mut() {
                        sink.write(&EntryEvent::Failed(failure.clone()))?;
                    }
                    failed.push(failure);
                    continue 'entries;
                }
                Err(e) => {
                    return Err(Error::from(format!(
                        "entry `{}` failed to execute: {e}",
                        entry.id
                    )));
                }
            };
            let elapsed_ns = start.elapsed().as_nanos() as u64;
            latencies_ns.push(elapsed_ns);
            if run == 0 {
                cold_ns = elapsed_ns;
                rows_returned = rows;
            }
        }

        let mut sorted = latencies_ns.clone();
        sorted.sort_unstable();
        let to_ms = |ns: u64| ns as f64 / 1e6;
        let report = EntryReport {
            id: entry.id.clone(),
            min_ms: to_ms(*sorted.first().unwrap()),
            median_ms: to_ms(percentile(&sorted, 0.50)),
            max_ms: to_ms(*sorted.last().unwrap()),
            cold_ms: to_ms(cold_ns),
            rows_returned,
            scan: None,
            per_run_accounting: None,
        };
        if let Some(sink) = progress.as_mut() {
            sink.write(&EntryEvent::Measured(report.clone()))?;
        }
        measured.push(report);
    }

    Ok((measured, skipped, failed))
}

/// Render a nanosecond instant as the Unix float seconds the window metadata
/// keys are defined in.
#[cfg(feature = "flight-lane")]
fn seconds_header(ns: i64) -> String {
    format!("{}", ns as f64 / 1e9)
}

/// One statement over Flight SQL: `GetFlightInfo` to plan and mint a ticket,
/// then `DoGet` per endpoint to redeem it, draining every batch. Returns the
/// rows the statement produced.
#[cfg(feature = "flight-lane")]
async fn execute_over_flight(
    client: &mut arrow_flight::sql::client::FlightSqlServiceClient<tonic::transport::Channel>,
    sql: &str,
) -> Result<usize, Error> {
    use futures::TryStreamExt;

    let info = client
        .execute(sql.to_string(), None)
        .await
        .map_err(|e| format!("GetFlightInfo: {e}"))?;

    let mut rows = 0usize;
    for endpoint in &info.endpoint {
        let ticket = endpoint
            .ticket
            .clone()
            .ok_or_else(|| "Flight endpoint carries no ticket".to_string())?;
        let batches = client
            .do_get(ticket)
            .await
            .map_err(|e| format!("DoGet: {e}"))?
            .try_collect::<Vec<_>>()
            .await
            .map_err(|e| format!("decode Flight batches: {e}"))?;
        rows += batches.iter().map(|batch| batch.num_rows()).sum::<usize>();
    }
    Ok(rows)
}

/// Refusal for a binary built without the `flight-lane` feature: the Flight
/// client is not linked, so the only honest answer is an error naming the
/// feature. Measuring in process instead would silently answer a different
/// question than the one `--flight` asked.
#[cfg(not(feature = "flight-lane"))]
async fn measure_over_flight(
    target: &FlightTarget,
    _cfg: &TenantConfigInput,
    _declared: &[DeclaredColumn],
) -> Result<(Vec<EntryReport>, Vec<SkippedEntry>, Vec<FailedEntry>), Error> {
    Err(Error::from(format!(
        "cannot execute against Flight SQL endpoint `{}`: this binary was built without the \
         `flight-lane` feature (rebuild with --features sql-latency,flight-lane)",
        target.endpoint
    )))
}

/// Resolve the dataset-level figures (bytes, object count, rows, layout)
/// from a full-window catalog resolve over the logs signal. Shared by both
/// lanes so every figure is defined identically however the dataset was
/// written.
///
/// `layout` is derived here, never taken as a parameter (issue #834): a
/// resolved snapshot with any [`SegmentLevel::L1`] segment has had
/// compaction run over at least part of it, so it is reported
/// `"post-compaction"`; an all-L0 snapshot is `"pre-compaction"`. This is the
/// same signal ADR-0018's L0/L1 discriminator already carries per segment,
/// read off the resolve every caller already performs -- no new state, no
/// operator input, and no way for it to drift from what the tenant actually
/// is.
async fn dataset_info(
    store: &Arc<dyn ObjectStoreBackend>,
    tenant_hash: TenantHash,
    window: TimeRange,
    now_ns: i64,
    load_wall_ms: Option<f64>,
    shard_count: u32,
) -> Result<DatasetInfo, Error> {
    let catalog = Arc::new(Catalog::new(
        Arc::clone(store),
        CatalogConfig {
            shard_count,
            ..CatalogConfig::default()
        },
    )?);
    let snapshot = catalog
        .resolve(&tenant_hash, Signal::Logs, window, &[], now_ns)
        .await?;
    let stored_bytes = snapshot.segments.iter().map(|s| s.object_size).sum();
    let rows = snapshot.segments.iter().map(|s| s.sample_count).sum();
    let layout = if snapshot
        .segments
        .iter()
        .any(|s| matches!(s.level, SegmentLevel::L1 { .. }))
    {
        Compaction::Post.label()
    } else {
        Compaction::Pre.label()
    };
    Ok(DatasetInfo {
        load_wall_ms,
        stored_bytes,
        object_count: snapshot.segments.len(),
        rows,
        layout: layout.to_string(),
    })
}

/// The `*_effective` provenance for one ADR-1195 knob.
///
/// `in_process` is false on the Flight lane, where the override never left this
/// process and the server's own config governed the quantity: unknown here, so
/// `None` rather than a guess.
///
/// The fallback clamps, because [`executor_engine_config`] stores
/// `fetch_concurrency` as `.max(1)` and `EngineConfig` resolves against that
/// clamped value. Reporting the raw figure makes `--fetch-concurrency 0` print
/// `effective = 0` beside a `fetch_concurrency` field of 1, describing a run
/// that did not happen. An explicit zero `requested` never gets here on an
/// in-process lane: `--sql-partition-count 0` and `--store-get-concurrency 0`
/// are refused by [`executor_engine_config`] before the lane does any work, so
/// no report is written for them.
fn knob_effective(
    in_process: bool,
    requested: Option<usize>,
    fetch_concurrency: usize,
) -> Option<usize> {
    in_process.then(|| requested.unwrap_or(fetch_concurrency).max(1))
}

/// Run the generated lane: build a wide-schema logs dataset in process, install
/// the corpus's declared-column union, and measure every statement.
///
/// Always in process, so the executor settings are validated
/// ([`executor_engine_config`]) before the dataset is generated: a refused
/// setting costs no store request.
pub async fn run_generated(cfg: &GenerateConfig) -> Result<SqlLatencyReport, Error> {
    run_generated_with_bulk_scan_min_bytes(cfg, None).await
}

/// [`run_generated`] with the bulk-scan size trigger
/// (`--cache-bulk-scan-min-bytes`) set to `cache_bulk_scan_min_bytes`, raised
/// to `cfg.cache_bytes` when the run has a read cache, as `ravel-server`
/// raises it to `--cache-max-bytes`.
pub async fn run_generated_with_bulk_scan_min_bytes(
    cfg: &GenerateConfig,
    cache_bulk_scan_min_bytes: Option<u64>,
) -> Result<SqlLatencyReport, Error> {
    let cache_bulk_scan_min_bytes = ravel_sql::effective_bulk_scan_min_bytes(
        cache_bulk_scan_min_bytes,
        (cfg.cache_bytes > 0).then_some(cfg.cache_bytes),
    );
    // The generated lane writes shard 0 only by construction (see
    // `generate_dataset`), so a single shard resolves the whole dataset.
    let shard_count = 1;
    let resolved_logs_fetch = logs_fetch_resolution(
        cfg.logs_fetch_policy,
        &cfg.store_cost_profile,
        cfg.logs_request_cost_bytes,
        cfg.logs_block_range_threshold,
    );
    let settings = ExecutorSettings {
        max_query_bytes: cfg.max_query_bytes,
        shard_count,
        fetch_concurrency: cfg.fetch_concurrency,
        sql_partition_count: cfg.sql_partition_count,
        store_get_concurrency: cfg.store_get_concurrency,
        tenant_max_bytes: cfg.tenant_max_bytes,
        parallel_final_aggregation: cfg.parallel_final_aggregation,
        max_segments: cfg.max_segments,
        logs_suffix_len: cfg.logs_suffix_len,
        logs_request_cost_bytes: resolved_logs_fetch.request_cost_bytes,
        logs_block_range_threshold: resolved_logs_fetch.block_range_threshold,
        logs_projection_break_even_bytes: resolved_logs_fetch.projection_break_even_bytes,
        logs_fetch_policy: cfg.logs_fetch_policy,
        cache_bulk_scan_min_bytes,
    };
    executor_engine_config(&settings)?;

    // Unique tenant per run so repeated runs against one shared bucket never
    // read each other's objects (mirrors the other bench cores).
    let tenant = TenantId::new(format!("sql-latency-gen-{}", Uuid::new_v4()));
    let tenant_hash = tenant.hash();

    let load_start = Instant::now();
    generate_dataset(&cfg.store, &tenant, cfg).await?;
    let load_wall_ms = load_start.elapsed().as_secs_f64() * 1e3;

    let window = TimeRange {
        start_ns: 0,
        end_ns: NOW_NS,
    };
    let declared = declaration_union(&cfg.entries);
    let dataset = dataset_info(
        &cfg.store,
        tenant_hash,
        window,
        NOW_NS,
        Some(load_wall_ms),
        shard_count,
    )
    .await?;
    let get_latency = GetLatencyCapture::wrap(&cfg.store);
    let (entries, skipped, failed) = measure_corpus(
        get_latency.store(),
        tenant_hash,
        &cfg.entries,
        &declared,
        cfg.runs,
        window,
        NOW_NS,
        cfg.cache_bytes,
        cfg.deadline,
        cfg.continue_on_error,
        cfg.progress_jsonl.as_deref(),
        settings,
        cfg.warm_catalog,
        cfg.explain_dir.as_deref(),
    )
    .await?;

    Ok(SqlLatencyReport {
        provenance: Provenance {
            store_backend: cfg.store_backend.clone(),
            region: cfg.region.clone(),
            endpoint: cfg.endpoint.clone(),
            host_logical_cores: host_logical_cores(),
            source: "generate".to_string(),
            dataset_id: tenant.as_str().to_string(),
            runs: cfg.runs.max(1),
            cache_bytes: cfg.cache_bytes,
            deadline_secs: cfg.deadline.as_secs(),
            fetch_concurrency: cfg.fetch_concurrency.max(1),
            sql_partition_count_requested: cfg.sql_partition_count,
            // Generate is always in process: the requested override (if any),
            // else `fetch_concurrency`, reaches `EngineConfig` directly, so it
            // is also the effective value.
            sql_partition_count_effective: knob_effective(
                true,
                cfg.sql_partition_count,
                cfg.fetch_concurrency,
            ),
            store_get_concurrency_requested: cfg.store_get_concurrency,
            // Same reasoning as `sql_partition_count_effective` above.
            store_get_concurrency_effective: knob_effective(
                true,
                cfg.store_get_concurrency,
                cfg.fetch_concurrency,
            ),
            logs_request_cost_bytes_requested: cfg
                .logs_request_cost_bytes
                .unwrap_or(DEFAULT_LOG_REQUEST_COST_BYTES),
            // In-process lane, same as the ceiling below: the resolved budget
            // reaches the engine and the fetcher, so it is the effective one. It
            // is the RESOLVED value, not the requested one: at the default
            // policy the two differ, and the requested figure describes nothing
            // that governed.
            logs_request_cost_bytes_effective: Some(resolved_logs_fetch.request_cost_bytes),
            logs_fetch_policy: cfg.logs_fetch_policy.as_str().to_string(),
            logs_block_range_threshold_effective: Some(resolved_logs_fetch.block_range_threshold),
            logs_rate_term_effective: Some(
                resolved_logs_fetch
                    .rate_term_label(cfg.logs_request_cost_bytes.is_some())
                    .to_string(),
            ),
            logs_projection_break_even_bytes_effective: Some(
                resolved_logs_fetch.projection_break_even_bytes.unwrap_or(0),
            ),
            sql_max_query_bytes_requested: cfg.max_query_bytes,
            // In-process lane: the requested ceiling reaches the executor's
            // `SqlConfig`, so it is also the effective one.
            sql_max_query_bytes_effective: Some(cfg.max_query_bytes),
            tenant_max_bytes: cfg.tenant_max_bytes.max(1),
            sql_max_segments: cfg.max_segments,
            parallel_final_aggregation_requested: cfg.parallel_final_aggregation,
            // In-process lane: the requested value reaches the executor's
            // `SqlConfig`, so it is also the effective one.
            parallel_final_aggregation_effective: Some(cfg.parallel_final_aggregation),
            explain: cfg.explain_dir.is_some(),
            // The generate lane is always in-process (no Flight target), so the
            // flag governed the run it describes.
            warm_catalog: recorded_warm_catalog(false, cfg.warm_catalog),
            // In-process lane: the pinned window (or the derivation, when unset)
            // reaches the fetcher, so the requested value is the effective one.
            logs_suffix_len: cfg.logs_suffix_len,
            flight_endpoint: None,
            allocator: crate::allocator::active_allocator(),
            store_cost_profile_requested: cfg.store_cost_profile.clone(),
            // Generate is always in process: the requested profile priced the
            // run, so it is also the effective one.
            store_cost_profile_effective: Some(cfg.store_cost_profile.clone()),
            cache_bulk_scan_min_bytes,
            samples_fetcher_cache: samples_fetcher_takes_cache(cfg.cache_bytes),
        },
        dataset,
        // Generate is always in process (never Flight).
        modeled_cost: model_pass_cost(false, &cfg.store_cost_profile, &entries),
        get_latency: Some(get_latency.report()),
        entries,
        skipped,
        failed,
    })
}

/// Run the loaded-tenant lane: resolve the tenant's real durable declaration,
/// verify each entry against it, and measure the statements it satisfies.
///
/// Kept deliberately thin over [`measure_corpus`]/[`dataset_info`]: the only
/// lane-specific step is resolving the durable declaration, so the generated
/// lane (which the smoke test drives) exercises the rest of this path too.
/// The executor knobs the loaded-tenant lane builds from its config. Pulled out
/// so the config-to-fetcher seam is testable in one place: a test can assert the
/// pinned `logs_suffix_len` survives this mapping (issue #883) instead of the
/// mapping being buried inline where only an end-to-end run could catch a
/// dropped field. `shard_count` is resolved separately (issue #677) and passed
/// in.
fn tenant_executor_settings(
    cfg: &TenantConfigInput,
    shard_count: u32,
    resolved_logs_fetch: &ResolvedLogsFetch,
) -> ExecutorSettings {
    ExecutorSettings {
        max_query_bytes: cfg.max_query_bytes,
        shard_count,
        fetch_concurrency: cfg.fetch_concurrency,
        sql_partition_count: cfg.sql_partition_count,
        store_get_concurrency: cfg.store_get_concurrency,
        tenant_max_bytes: cfg.tenant_max_bytes,
        parallel_final_aggregation: cfg.parallel_final_aggregation,
        max_segments: cfg.max_segments,
        logs_suffix_len: cfg.logs_suffix_len,
        logs_request_cost_bytes: resolved_logs_fetch.request_cost_bytes,
        logs_block_range_threshold: resolved_logs_fetch.block_range_threshold,
        logs_projection_break_even_bytes: resolved_logs_fetch.projection_break_even_bytes,
        logs_fetch_policy: cfg.logs_fetch_policy,
        cache_bulk_scan_min_bytes: None,
    }
}

pub async fn run_tenant(cfg: &TenantConfigInput) -> Result<SqlLatencyReport, Error> {
    let tenant = TenantId::new(cfg.tenant.clone());
    let tenant_hash = tenant.hash();

    let resolved_logs_fetch = logs_fetch_resolution(
        cfg.logs_fetch_policy,
        &cfg.store_cost_profile,
        cfg.logs_request_cost_bytes,
        cfg.logs_block_range_threshold,
    );
    // The in-process lane validates its executor settings before the first
    // store read. The shard count is not resolved yet and does not reach
    // `EngineConfig`, so any value validates the same. The Flight lane is
    // skipped: its settings never leave this process, and the server's own
    // config, which the server validates, governs the run.
    if cfg.flight.is_none() {
        executor_engine_config(&tenant_executor_settings(cfg, 1, &resolved_logs_fetch))?;
    }

    // How many shards to resolve over. Before #677 this was implicitly 1
    // (`CatalogConfig::default()`), so a multi-shard tenant was measured over
    // shard 0 alone and any tenant whose data all sat on a higher shard read as
    // empty. Resolve it up front, fail-closed, from the operator flag or the
    // durable provisioning record.
    let now_hour = (cfg.now_ns / NS_PER_HOUR).max(0) as u32;
    let shard_count =
        resolve_shard_count(&cfg.store, &tenant_hash, &cfg.tenant, cfg.shards, now_hour).await?;

    // The configuration under measurement: the tenant's real durable declared
    // columns, not a set this harness installs. An absent config, or a config
    // with no attribute columns and no body paths, means it declared nothing.
    let declared = resolve_durable_declarations(&cfg.store, &tenant_hash).await?;

    let dataset = dataset_info(
        &cfg.store,
        tenant_hash,
        cfg.window,
        cfg.now_ns,
        None,
        shard_count,
    )
    .await?;
    // Fail closed on an empty resolve: a report over zero objects is never a
    // valid measurement, and silently producing one hides a wrong window,
    // tenant, or shard count.
    if dataset.object_count == 0 {
        return Err(TenantLaneError::EmptyDataset {
            tenant: cfg.tenant.clone(),
            shard_count,
            start_ns: cfg.window.start_ns,
            end_ns: cfg.window.end_ns,
            now_ns: cfg.now_ns,
        }
        .into());
    }
    // `dataset.layout` above is always the observed value; this is a separate,
    // optional check of the operator's belief against it (issue #834). Refuse
    // rather than let a stale `--compaction` claim sit next to a report that
    // silently disagrees with it.
    if let Some(asserted) = cfg.compaction {
        let observed_post = dataset.layout == Compaction::Post.label();
        if (asserted == Compaction::Post) != observed_post {
            return Err(TenantLaneError::CompactionMismatch {
                tenant: cfg.tenant.clone(),
                asserted: asserted.label(),
                observed: dataset.layout.clone(),
                object_count: dataset.object_count,
            }
            .into());
        }
    }
    let settings = tenant_executor_settings(cfg, shard_count, &resolved_logs_fetch);
    // The two lanes measure the same statements over the same dataset stanza
    // and the same declared-column set; they differ only in what executes the
    // SQL, in process or across a gRPC channel to a server. Only the in-process
    // arm builds an `EngineConfig` from `settings`, which is why only it was
    // validated above; the Flight arm runs on the server's own validated config.
    let get_latency = GetLatencyCapture::wrap(&cfg.store);
    let (entries, skipped, failed) = match &cfg.flight {
        Some(target) => measure_over_flight(target, cfg, &declared).await?,
        None => {
            measure_corpus(
                get_latency.store(),
                tenant_hash,
                &cfg.entries,
                &declared,
                cfg.runs,
                cfg.window,
                cfg.now_ns,
                cfg.cache_bytes,
                cfg.deadline,
                cfg.continue_on_error,
                cfg.progress_jsonl.as_deref(),
                settings,
                cfg.warm_catalog,
                cfg.explain_dir.as_deref(),
            )
            .await?
        }
    };

    Ok(SqlLatencyReport {
        provenance: Provenance {
            store_backend: cfg.store_backend.clone(),
            region: cfg.region.clone(),
            endpoint: cfg.endpoint.clone(),
            host_logical_cores: host_logical_cores(),
            source: match &cfg.flight {
                Some(_) => "flight".to_string(),
                None => "tenant".to_string(),
            },
            dataset_id: cfg.tenant.clone(),
            runs: cfg.runs.max(1),
            cache_bytes: cfg.cache_bytes,
            deadline_secs: cfg.deadline.as_secs(),
            fetch_concurrency: cfg.fetch_concurrency.max(1),
            sql_partition_count_requested: cfg.sql_partition_count,
            // `settings` is passed only on the in-process arm of the match
            // above, so on the Flight lane this override never left the
            // process and the server's own config governed `target_partitions`
            // instead, unknown to this process.
            sql_partition_count_effective: knob_effective(
                cfg.flight.is_none(),
                cfg.sql_partition_count,
                cfg.fetch_concurrency,
            ),
            store_get_concurrency_requested: cfg.store_get_concurrency,
            // Same reasoning as `sql_partition_count_effective` above.
            store_get_concurrency_effective: knob_effective(
                cfg.flight.is_none(),
                cfg.store_get_concurrency,
                cfg.fetch_concurrency,
            ),
            logs_request_cost_bytes_requested: cfg
                .logs_request_cost_bytes
                .unwrap_or(DEFAULT_LOG_REQUEST_COST_BYTES),
            // `settings` is passed only on the in-process arm of the match
            // above, so on the Flight lane this budget never left the process
            // and the server's own config governed the routing. Stamping the
            // requested value as effective here would make two Flight passes
            // at different knob settings look like a controlled comparison.
            logs_request_cost_bytes_effective: match &cfg.flight {
                Some(_) => None,
                None => Some(resolved_logs_fetch.request_cost_bytes),
            },
            logs_fetch_policy: cfg.logs_fetch_policy.as_str().to_string(),
            // The resolved threshold, on the same split and for the same
            // reason: the Flight lane resolves nothing the server obeys.
            logs_block_range_threshold_effective: match &cfg.flight {
                Some(_) => None,
                None => Some(resolved_logs_fetch.block_range_threshold),
            },
            logs_rate_term_effective: match &cfg.flight {
                Some(_) => None,
                None => Some(
                    resolved_logs_fetch
                        .rate_term_label(cfg.logs_request_cost_bytes.is_some())
                        .to_string(),
                ),
            },
            logs_projection_break_even_bytes_effective: match &cfg.flight {
                Some(_) => None,
                None => Some(resolved_logs_fetch.projection_break_even_bytes.unwrap_or(0)),
            },
            sql_max_query_bytes_requested: cfg.max_query_bytes,
            // `settings` is passed only on the in-process arm of the match
            // above, so on the Flight lane this ceiling never left the process
            // and the server's own config governed instead.
            sql_max_query_bytes_effective: match &cfg.flight {
                Some(_) => None,
                None => Some(cfg.max_query_bytes),
            },
            tenant_max_bytes: cfg.tenant_max_bytes.max(1),
            sql_max_segments: cfg.max_segments,
            parallel_final_aggregation_requested: cfg.parallel_final_aggregation,
            // The Flight lane does not send this setting to the server (it is not
            // a Flight header), so what governed execution is the server's own
            // config, unknown to this process: record `None`. An in-process
            // tenant run applies the requested value directly, so it is effective.
            parallel_final_aggregation_effective: match &cfg.flight {
                Some(_) => None,
                None => Some(cfg.parallel_final_aggregation),
            },
            explain: cfg.explain_dir.is_some(),
            // Not-applicable on the Flight lane: it builds no in-process
            // executor, so `--warm-catalog` governed nothing there (issue #857
            // review). The in-process tenant lane applies it directly.
            warm_catalog: recorded_warm_catalog(cfg.flight.is_some(), cfg.warm_catalog),
            // `settings` reaches the fetcher only on the in-process arm of the
            // match above; the Flight lane never applies the pinned window (it
            // is not on the wire and no server flag corresponds to it), so it
            // governed nothing there and records `None`, exactly as the
            // effective-ceiling fields do.
            logs_suffix_len: match &cfg.flight {
                Some(_) => None,
                None => cfg.logs_suffix_len,
            },
            flight_endpoint: cfg.flight.as_ref().map(|t| t.endpoint.clone()),
            // Read off this process's own maps regardless of lane: the allocator
            // governs the benchmark process's RSS, and on the Flight lane the
            // server's allocator is its own concern, not recorded here.
            allocator: crate::allocator::active_allocator(),
            store_cost_profile_requested: cfg.store_cost_profile.clone(),
            // The Flight lane's statements ran against a foreign server whose
            // own `--store-cost-profile` governed pricing, unknown to this
            // process: stamp `None`. An in-process tenant run prices with the
            // profile it was handed, so it is effective.
            store_cost_profile_effective: match &cfg.flight {
                Some(_) => None,
                None => Some(cfg.store_cost_profile.clone()),
            },
            cache_bulk_scan_min_bytes: None,
            // The Flight lane's fetchers live in the foreign server; an
            // in-process run attaches the cache as `cold_executor` does.
            samples_fetcher_cache: cfg.flight.is_none()
                && samples_fetcher_takes_cache(cfg.cache_bytes),
        },
        dataset,
        // The request term is absent on every lane (no attempt source). The
        // Flight lane models nothing at all: it records no wire bytes, so a
        // nonzero byte price would produce Some(0), a fake known-zero.
        modeled_cost: model_pass_cost(cfg.flight.is_some(), &cfg.store_cost_profile, &entries),
        get_latency: cfg.flight.is_none().then(|| get_latency.report()),
        entries,
        skipped,
        failed,
    })
}

/// Resolve the shard count the tenant lane measures over (issue #677).
///
/// `override_shards` is the operator's `--shards`. The durable provisioning
/// record (`ravel-cli load` writes it via `validate_or_adopt`) carries the
/// shard-generation history; [`shard_ceiling`] over it at `now_hour` is the max
/// shard count active at or before that hour, which a resolve over the window
/// must scan. The four cases:
///
/// - flag and record present: they must agree, else refuse (never silently
///   prefer one);
/// - flag only (no record): trust the flag -- this is a tenant loaded before
///   provisioning records existed;
/// - record only (no flag): use the record's ceiling;
/// - neither: refuse, naming the tenant and telling the operator to pass
///   `--shards`.
async fn resolve_shard_count(
    store: &Arc<dyn ObjectStoreBackend>,
    tenant_hash: &TenantHash,
    tenant: &str,
    override_shards: Option<u32>,
    now_hour: u32,
) -> Result<u32, Error> {
    let generations =
        read_generations_from_store(store.as_ref(), tenant_hash, Signal::Logs).await?;
    match (override_shards, generations) {
        (Some(requested), Some(gens)) => {
            let ceiling = shard_ceiling(&gens, now_hour);
            if requested != ceiling {
                return Err(TenantLaneError::ShardCountDisagreement {
                    tenant: tenant.to_string(),
                    requested,
                    ceiling,
                }
                .into());
            }
            Ok(requested)
        }
        (Some(requested), None) => Ok(requested),
        (None, Some(gens)) => Ok(shard_ceiling(&gens, now_hour)),
        (None, None) => Err(TenantLaneError::NoProvisioningRecord {
            tenant: tenant.to_string(),
        }
        .into()),
    }
}

/// Read the tenant's declared `logs` columns from its `TenantConfig`: the typed
/// attribute columns, then the body path columns, by the mapping the server
/// uses ([`tenant_columns`]). Reading the record directly (rather than through
/// the server's cache-aside overlay) is a point-in-time resolution of exactly
/// that configuration, and a list the record's own rules refuse is an error
/// instead of a fallback, so no lane measures a schema the tenant did not
/// declare. A server's flag columns are not visible from here.
async fn resolve_durable_declarations(
    store: &Arc<dyn ObjectStoreBackend>,
    tenant_hash: &TenantHash,
) -> Result<Vec<DeclaredColumn>, Error> {
    let config = read_config_values(store.as_ref(), tenant_hash).await?;
    Ok(tenant_columns(config.as_ref(), &[])?.columns)
}

/// The one resource+scope every generated record shares.
fn resource() -> Vec<(String, AttrValue)> {
    vec![(
        "service.name".to_string(),
        AttrValue::Str("api".to_string()),
    )]
}

const SCOPE_NAME: &str = "sql-latency-bench";
const SCOPE_VERSION: &str = "1.0";

/// Build the wide-schema dataset: `cfg.records` log records split into RLOG
/// objects of `cfg.records_per_object`, each published with its own commit
/// record so a real `Catalog::resolve` finds it. Every record carries a
/// `duration_ms` i64 attribute (the corpus's declared column) plus
/// `cfg.extra_attrs` filler keys.
async fn generate_dataset(
    store: &Arc<dyn ObjectStoreBackend>,
    tenant: &TenantId,
    cfg: &GenerateConfig,
) -> Result<(), Error> {
    let records = build_records(cfg.records.max(1), cfg.extra_attrs);
    let per_object = cfg.records_per_object.max(1);
    let writer_id = Uuid::from_u128(0x5100_0100);

    for (obj_idx, chunk) in records.chunks(per_object).enumerate() {
        let writer_seq = (obj_idx + 1) as u64;
        let identity = ObjectIdentity {
            tenant_hash: tenant.hash().0,
            shard: 0,
            writer_id: *writer_id.as_bytes(),
            writer_epoch: 1,
            writer_seq,
        };
        let mut writer = RlogWriter::new(RlogConfig::default(), identity);
        for rec in chunk {
            writer.push(rec.clone())?;
        }
        let bytes = writer.finish()?;

        let min = chunk.iter().map(|r| r.ts_ns).min().unwrap_or(0);
        let max = chunk.iter().map(|r| r.ts_ns).max().unwrap_or(0);
        let new_record = NewCommitRecord {
            tenant_hash: tenant.hash(),
            signal: Signal::Logs,
            shard: 0,
            writer_id,
            writer_epoch: 1,
            writer_seq,
            object_size: bytes.len() as u64,
            // The read cache keys on `(tenant, content_hash, offset, object_size)`,
            // so each object needs its own hash or equal-size objects share entries.
            content_hash: *blake3::hash(&bytes).as_bytes(),
            sample_count: chunk.len() as u64,
            series_count: 1,
            min_event_ts_ns: min,
            max_event_ts_ns: max,
            min_ingest_ts_ns: min,
            max_ingest_ts_ns: max,
            segment_format_version: u32::from(ravel_logseg::footer::VERSION),
            created_unix_ns: 10,
            ingest_hour_bucket: 0,
        };
        let rec = record::build(new_record)?;
        let data_key = keys::reconstruct_data_key(&rec)?;
        store
            .put(&data_key, bytes::Bytes::from(bytes), PutOptions::default())
            .await?;
        publish::publish(store.as_ref(), &rec, &RetryPolicy::default()).await?;
    }
    Ok(())
}

/// The four severities the corpus filters on, as `(severity_num, text)`.
const SEVERITIES: [(u8, &str); 4] = [(9, "INFO"), (13, "WARN"), (17, "ERROR"), (21, "FATAL")];

/// Generate `count` records on one stream. The values are chosen so every
/// corpus statement returns something non-trivial: severities cycle through all
/// four the corpus names, some bodies carry the word `timeout`, and
/// `duration_ms` spans below and above the corpus's `1000` threshold.
fn build_records(count: usize, extra_attrs: usize) -> Vec<LogRecord> {
    let res = resource();
    let stream_id = log_stream_id(&res, SCOPE_NAME, SCOPE_VERSION, &[]);
    let stream_attrs = stream_attrs_bytes(&res, SCOPE_NAME, SCOPE_VERSION, &[]);

    (0..count)
        .map(|i| {
            let (severity_num, severity_text) = SEVERITIES[i % SEVERITIES.len()];
            // Some bodies contain `timeout` (for has_word), and a few digits so
            // regexp_replace has something to fold.
            let body = if i % 3 == 0 {
                format!("request {i} timeout after 30s")
            } else {
                format!("request {i} ok in {}ms", (i % 900) as i64)
            };
            let duration_ms = ((i % 5) as i64) * 400; // 0,400,800,1200,1600

            let mut attrs: Vec<(String, AttrValue)> =
                vec![("duration_ms".to_string(), AttrValue::I64(duration_ms))];
            for k in 0..extra_attrs {
                attrs.push((
                    format!("attr_{k}"),
                    AttrValue::Str(format!("v{}", (i + k) % 7)),
                ));
            }

            LogRecord {
                stream_id,
                stream_attrs: stream_attrs.clone(),
                ts_ns: 1_000 + (i as i64) * 1_000,
                observed_ts_ns: 1_000 + (i as i64) * 1_000,
                severity_num,
                severity_text: severity_text.to_string(),
                body,
                trace_id: None,
                span_id: None,
                flags: 0,
                attrs,
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::harness::DelayedGetStore;
    use crate::sql_corpus::{Modification, RequiredDeclaration, RequiredDeclaredType};
    use ravel_catalog::{
        AbsentPolicy, DeclaredBodyPath, DeclaredColumnType, DeclaredTypedColumn,
        StorageLayoutWrite, TenantConfig, TenantLifecycleState, append_generation,
        set_tenant_config, validate_or_adopt,
    };
    use ravel_object_store::memory::MemoryStore;

    fn empty_store() -> Arc<dyn ObjectStoreBackend> {
        Arc::new(MemoryStore::new())
    }

    /// The tenant lane measures with the columns a server without flag columns
    /// serves for the same record.
    ///
    /// FLIP: reading `typed_attr_columns` alone leaves out the body column.
    #[tokio::test]
    async fn the_declared_columns_are_the_servers() {
        use ravel_server::declared_columns::TenantConfigDeclaredColumns;
        use ravel_server::typed_attr_config::TypedAttrColumnConfig;
        use ravel_sql::DeclaredColumnSource;

        let store = empty_store();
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

        let here = resolve_durable_declarations(&store, &tenant)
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

    /// A statement that requires an attribute column is not met by a body
    /// column of the same SQL name and type.
    ///
    /// FLIP: comparing `d.key` in `first_unsatisfied` returns `None`.
    #[test]
    fn a_body_column_does_not_meet_an_attribute_requirement() {
        let mut needs_status = entry("status", "SELECT 1");
        needs_status.required_declarations = vec![RequiredDeclaration::new(
            "status",
            RequiredDeclaredType::I64,
        )];
        let body = DeclaredColumn::from_body_path(
            "status",
            vec!["status".to_string()],
            ravel_logseg::body_path::BodyPathType::I64,
        );
        assert_eq!(
            first_unsatisfied(&needs_status, &[body]),
            Some(("status".to_string(), DeclaredType::I64))
        );
        let attribute = DeclaredColumn::new("status", DeclaredType::I64);
        assert_eq!(first_unsatisfied(&needs_status, &[attribute]), None);
    }

    /// The allocator is stamped into provenance and serializes with its exact
    /// value, and a report written before the field existed deserializes to the
    /// explicit unknown rather than a guessed allocator (issue #972).
    ///
    /// To watch the back-compat half fail: change `default_allocator` to return
    /// `Allocator::System`. The `without`-field report then deserializes to
    /// `system` and the final assertion reads `system == unknown`. To watch
    /// the serialization half fail: drop `"allocator"` from the round-tripped
    /// value's expected key.
    #[test]
    fn provenance_records_the_allocator_and_defaults_it_to_unknown() {
        // A report written after this field exists carries it verbatim, and it
        // round-trips through JSON with its exact value.
        let with = serde_json::json!({
            "store_backend": "s3",
            "region": "us-east-1",
            "endpoint": "n/a",
            "host_logical_cores": 8,
            "source": "generate",
            "dataset_id": "t",
            "runs": 3,
            "cache_bytes": 0,
            "allocator": "tcmalloc"
        });
        let p: Provenance = serde_json::from_value(with).expect("deserialize");
        assert_eq!(p.allocator, Allocator::Tcmalloc);
        let round = serde_json::to_value(&p).expect("serialize");
        assert_eq!(round["allocator"], "tcmalloc");

        // A report written before the field existed omits it, and deserializes
        // to the explicit unknown, never a guessed allocator.
        let without = serde_json::json!({
            "store_backend": "s3",
            "region": "us-east-1",
            "endpoint": "n/a",
            "host_logical_cores": 8,
            "source": "generate",
            "dataset_id": "t",
            "runs": 3,
            "cache_bytes": 0
        });
        let p: Provenance = serde_json::from_value(without).expect("deserialize");
        assert_eq!(p.allocator, Allocator::Unknown);
    }

    /// Every allocator the probe can produce round-trips through provenance by
    /// exact value, and an unrecognized allocator string is rejected at
    /// deserialize rather than laundered into `unknown` (issue #972): a garbage
    /// value in this slot would read as the honest "the probe could not answer".
    ///
    /// To watch the round-trip half fail: change any arm of `Allocator::as_str`
    /// (or the `rename_all`) so a variant serializes to a different string; the
    /// exact-value assertion for that variant then mismatches. To watch the
    /// reject half fail: give `Allocator` a `#[serde(other)]` catch-all variant;
    /// the unrecognized string then deserializes to it and `expect_err` panics.
    #[test]
    fn allocator_round_trips_by_value_and_rejects_an_unrecognized_string() {
        for (variant, text) in [
            (Allocator::Tcmalloc, "tcmalloc"),
            (Allocator::Jemalloc, "jemalloc"),
            (Allocator::Mimalloc, "mimalloc"),
            (Allocator::System, "system"),
            (Allocator::Unknown, "unknown"),
        ] {
            let doc = serde_json::json!({
                "store_backend": "s3",
                "region": "us-east-1",
                "endpoint": "n/a",
                "host_logical_cores": 8,
                "source": "generate",
                "dataset_id": "t",
                "runs": 3,
                "cache_bytes": 0,
                "allocator": text
            });
            let p: Provenance = serde_json::from_value(doc).expect("deserialize a valid allocator");
            assert_eq!(p.allocator, variant);
            let round = serde_json::to_value(&p).expect("serialize");
            assert_eq!(
                round["allocator"], text,
                "{variant} serializes to its exact value"
            );
        }

        let bogus = serde_json::json!({
            "store_backend": "s3",
            "region": "us-east-1",
            "endpoint": "n/a",
            "host_logical_cores": 8,
            "source": "generate",
            "dataset_id": "t",
            "runs": 3,
            "cache_bytes": 0,
            "allocator": "bogus-allocator"
        });
        serde_json::from_value::<Provenance>(bogus)
            .expect_err("an unrecognized allocator string is rejected");
    }

    /// Write `objects` RLOG objects (one record each) on `shard` for `tenant`,
    /// each with its own commit record, so a real `Catalog::resolve` over the
    /// shard finds them. Mirrors [`generate_dataset`] but parameterized by shard
    /// (distinct writer id per shard, so keys never collide) -- the generated
    /// lane only ever writes shard 0.
    async fn write_shard_objects(
        store: &Arc<dyn ObjectStoreBackend>,
        tenant: &TenantId,
        shard: u32,
        objects: usize,
    ) -> Vec<Vec<u8>> {
        write_records_as_objects(store, tenant, shard, &build_records(objects.max(1), 0)).await
    }

    /// The number of segments whose plan-phase whole-object read is carried
    /// into the scan (issue #835). The carry budget is the SQL partition
    /// count, which on this lane resolves from
    /// [`ExecutorSettings::fetch_concurrency`]; the fixtures below pin that to
    /// this value so one object more than the budget already owns a segment
    /// the carry does not cover, and the scan phase is exercised on a fixture
    /// small enough to state its byte split exactly.
    const CARRY_BUDGET: usize = 1;

    /// `objects` RLOG objects on `shard`, each holding the SAME single record,
    /// whose body carries the word `timeout`.
    ///
    /// Two properties the multi-segment fixtures rely on and
    /// [`write_shard_objects`] does not give: every object survives
    /// [`PROBE_MISS_SQL`]'s predicate and so reaches the scan (`build_records`
    /// only puts `timeout` in every third body, and a segment the predicate
    /// prunes to zero survivors is never opened and never carries), and every
    /// object has the same length, which is what lets a fixture with more
    /// segments than [`CARRY_BUDGET`] still state its per-phase byte split as
    /// exact literals over one section table.
    async fn write_matching_objects(
        store: &Arc<dyn ObjectStoreBackend>,
        tenant: &TenantId,
        shard: u32,
        objects: usize,
    ) -> Vec<Vec<u8>> {
        let one = build_records(1, 0).into_iter().next().expect("one record");
        assert!(
            one.body.contains("timeout"),
            "fixture: the repeated record's body must match the has_word predicate"
        );
        let records = vec![one; objects.max(1)];
        let written = write_records_as_objects(store, tenant, shard, &records).await;
        assert!(
            written.iter().all(|o| o.len() == written[0].len()),
            "fixture: every object must be the same length"
        );
        written
    }

    /// One RLOG object per record in `records`, each with its own commit
    /// record, on `shard`. Returns the object bytes in write order, so a test
    /// that needs the object's own layout (section offsets, total size) reads it
    /// from what was written rather than rebuilding a second copy that could
    /// drift from it.
    async fn write_records_as_objects(
        store: &Arc<dyn ObjectStoreBackend>,
        tenant: &TenantId,
        shard: u32,
        records: &[LogRecord],
    ) -> Vec<Vec<u8>> {
        write_records_as_objects_with(store, tenant, shard, records, false).await
    }

    /// [`write_records_as_objects`], with each commit record stamped with its
    /// object's exact `duration_ms` statistics when `stamp_duration` is set
    /// (ADR-0873), so a resolve delivers segments the logs scan can skip by
    /// statistics (ADR-2121 D1).
    async fn write_records_as_objects_with(
        store: &Arc<dyn ObjectStoreBackend>,
        tenant: &TenantId,
        shard: u32,
        records: &[LogRecord],
        stamp_duration: bool,
    ) -> Vec<Vec<u8>> {
        let mut written = Vec::with_capacity(records.len());
        let writer_id = Uuid::from_u128(0x5100_0100 + u128::from(shard));
        for (obj_idx, rec) in records.iter().enumerate() {
            let writer_seq = (obj_idx + 1) as u64;
            let identity = ObjectIdentity {
                tenant_hash: tenant.hash().0,
                shard,
                writer_id: *writer_id.as_bytes(),
                writer_epoch: 1,
                writer_seq,
            };
            let mut writer = RlogWriter::new(RlogConfig::default(), identity);
            writer.push(rec.clone()).expect("push record");
            let bytes = writer.finish().expect("finish object");
            let new_record = NewCommitRecord {
                tenant_hash: tenant.hash(),
                signal: Signal::Logs,
                shard,
                writer_id,
                writer_epoch: 1,
                writer_seq,
                object_size: bytes.len() as u64,
                // The real BLAKE3 of the bytes, not a zero placeholder: ADR-0046's
                // cache key is `(tenant, content_hash, offset, object_size)`, so
                // objects sharing a zero hash collide with each other whenever
                // their sizes also match, and a fixture with several equal-size
                // objects would read one object's bytes for all of them and count
                // the collisions as cache hits.
                content_hash: *blake3::hash(&bytes).as_bytes(),
                sample_count: 1,
                series_count: 1,
                min_event_ts_ns: rec.ts_ns,
                max_event_ts_ns: rec.ts_ns,
                min_ingest_ts_ns: rec.ts_ns,
                max_ingest_ts_ns: rec.ts_ns,
                segment_format_version: u32::from(ravel_logseg::footer::VERSION),
                created_unix_ns: 10,
                ingest_hour_bucket: 0,
            };
            let mut built = record::build(new_record).expect("build commit record");
            if stamp_duration {
                use ravel_types::declared_stats::{
                    DeclaredColumnStat, DeclaredStatType, DeclaredStatValue,
                };
                let duration = rec.attrs.iter().find_map(|(k, v)| match v {
                    AttrValue::I64(d) if k == "duration_ms" => Some(*d),
                    _ => None,
                });
                let stat = DeclaredColumnStat::new(
                    "duration_ms",
                    DeclaredStatType::I64,
                    duration.map(DeclaredStatValue::I64),
                    duration.map(DeclaredStatValue::I64),
                    u64::from(duration.is_none()),
                )
                .expect("valid stamp");
                ravel_commit::declared_stats::stamp_commit_record(&mut built, &[stat]);
            }
            let data_key = keys::reconstruct_data_key(&built).expect("data key");
            store
                .put(
                    &data_key,
                    bytes::Bytes::from(bytes.clone()),
                    PutOptions::default(),
                )
                .await
                .expect("put object");
            publish::publish(store.as_ref(), &built, &RetryPolicy::default())
                .await
                .expect("publish commit record");
            written.push(bytes);
        }
        written
    }

    /// A tenant-lane config for the shard/cache tests: memory provenance, no
    /// corpus entries (these tests exercise resolution and fail-closed paths,
    /// not statement timing).
    fn tenant_cfg(
        store: &Arc<dyn ObjectStoreBackend>,
        tenant: &str,
        shards: Option<u32>,
        cache_bytes: u64,
    ) -> TenantConfigInput {
        TenantConfigInput {
            store: Arc::clone(store),
            store_backend: "memory".to_string(),
            region: "n/a".to_string(),
            endpoint: "n/a".to_string(),
            tenant: tenant.to_string(),
            entries: Vec::new(),
            runs: 1,
            window: TimeRange {
                start_ns: 0,
                end_ns: NOW_NS,
            },
            now_ns: NOW_NS,
            compaction: None,
            max_query_bytes: DEFAULT_MAX_QUERY_BYTES,
            shards,
            cache_bytes,
            deadline: Duration::from_secs(30),
            continue_on_error: false,
            fetch_concurrency: DEFAULT_FETCH_CONCURRENCY,
            sql_partition_count: None,
            store_get_concurrency: None,
            progress_jsonl: None,
            tenant_max_bytes: DEFAULT_TENANT_MAX_BYTES,
            parallel_final_aggregation: false,
            max_segments: DEFAULT_MAX_SEGMENTS,
            explain_dir: None,
            flight: None,
            warm_catalog: false,
            logs_suffix_len: None,
            // The byte-leaning policy, so these tests keep the routing they
            // were written against: the compiled-in request cost and the
            // 512 KiB threshold. A lane at default flags resolves both to
            // whole-object instead, which is what the CLI tests cover.
            logs_request_cost_bytes: None,
            logs_fetch_policy: LogsFetchPolicy::ByteMinimal,
            logs_block_range_threshold: None,
            store_cost_profile: StoreCostProfile::reference(),
        }
    }

    /// The executor settings the loaded-tenant lane builds from `cfg`, resolved
    /// through the same [`logs_fetch_resolution`] [`run_tenant`] calls, so a
    /// test reads the settings that lane would really hand the fetcher.
    #[test]
    fn default_executor_settings_route_the_way_their_policy_says() {
        let settings = ExecutorSettings::default();
        let resolved = logs_fetch_resolution(
            settings.logs_fetch_policy,
            &StoreCostProfile::reference(),
            None,
            None,
        );
        assert_eq!(
            settings.logs_block_range_threshold, resolved.block_range_threshold,
            "the default threshold is what the default policy resolves to"
        );
        assert_eq!(
            settings.logs_request_cost_bytes, resolved.request_cost_bytes,
            "the default request cost is what the default policy resolves to"
        );
        assert_eq!(
            settings.logs_projection_break_even_bytes, resolved.projection_break_even_bytes,
            "the default break-even is what the default policy resolves to"
        );
        assert_eq!(
            (
                settings.logs_block_range_threshold,
                settings.logs_request_cost_bytes,
                settings.logs_projection_break_even_bytes,
            ),
            (524_288, 6_300_000, Some(18_900_000)),
            "cost-based at the reference profile takes the time term (ADR-2414 decision A3)"
        );
    }

    fn tenant_settings_for(cfg: &TenantConfigInput, shard_count: u32) -> ExecutorSettings {
        let resolved = logs_fetch_resolution(
            cfg.logs_fetch_policy,
            &cfg.store_cost_profile,
            cfg.logs_request_cost_bytes,
            cfg.logs_block_range_threshold,
        );
        tenant_executor_settings(cfg, shard_count, &resolved)
    }

    /// A loaded-tenant run at the default policy against the reference profile
    /// hands the fetcher the routing a stock server has: the time term's
    /// request cost, the 512 KiB routing threshold and the 18,900,000-byte
    /// projection break-even (ADR-2414 decision A3). Byte-minimal hands it the
    /// compiled-in rate and no break-even. The lane resolves through the same
    /// call the server makes, so a lane that kept its own routing would read
    /// differently here (issue #1139).
    #[test]
    fn tenant_lane_at_the_default_policy_resolves_the_time_term() {
        let store = empty_store();
        let mut cfg = tenant_cfg(&store, "default-policy-tenant", None, 0);
        cfg.logs_fetch_policy = LogsFetchPolicy::default();
        let settings = tenant_settings_for(&cfg, 1);
        assert_eq!(settings.logs_block_range_threshold, 524_288);
        assert_eq!(settings.logs_request_cost_bytes, 6_300_000);
        assert_eq!(settings.logs_projection_break_even_bytes, Some(18_900_000));

        cfg.logs_fetch_policy = LogsFetchPolicy::ByteMinimal;
        let settings = tenant_settings_for(&cfg, 1);
        assert_eq!(settings.logs_block_range_threshold, 524_288);
        assert_eq!(settings.logs_request_cost_bytes, 1_887_437);
        assert_eq!(settings.logs_projection_break_even_bytes, None);
    }

    /// Every statement outcome is appended to the progress file as a JSON
    /// line the moment it is known, one line per statement in run order, so a
    /// run cut short still leaves every finished number on disk. The final
    /// report is built from the same values.
    #[tokio::test]
    async fn progress_jsonl_carries_every_outcome_in_order() {
        let store = empty_store();
        provisioned_tenant(&store, "progress-tenant").await;
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("progress.jsonl");

        let mut cfg = tenant_cfg(&store, "progress-tenant", None, 0);
        cfg.entries = vec![
            entry("fine", "SELECT body FROM logs"),
            entry("broken", "SELECT no_such_column FROM logs"),
            entry("also_fine", "SELECT ts FROM logs"),
        ];
        cfg.continue_on_error = true;
        cfg.progress_jsonl = Some(path.clone());
        let report = run_tenant(&cfg).await.expect("tenant lane runs");

        let lines: Vec<EntryEvent> = std::fs::read_to_string(&path)
            .expect("progress file")
            .lines()
            .map(|l| serde_json::from_str(l).expect("each line is an EntryEvent"))
            .collect();
        let ids: Vec<(&str, &str)> = lines
            .iter()
            .map(|e| match e {
                EntryEvent::Measured(m) => ("measured", m.id.as_str()),
                EntryEvent::Skipped(s) => ("skipped", s.id.as_str()),
                EntryEvent::Failed(f) => ("failed", f.id.as_str()),
            })
            .collect();
        assert_eq!(
            ids,
            vec![
                ("measured", "fine"),
                ("failed", "broken"),
                ("measured", "also_fine")
            ],
            "one line per statement, in run order, each with its outcome"
        );
        assert_eq!(report.entries.len(), 2);
        assert_eq!(report.failed.len(), 1);
        let EntryEvent::Measured(first) = &lines[0] else {
            panic!("first line is the measured entry");
        };
        assert_eq!(
            first.rows_returned, report.entries[0].rows_returned,
            "the streamed line carries the same numbers the report does"
        );
    }

    /// A corpus entry with no declared-column dependency, so the tenant lane
    /// executes it rather than skipping it.
    fn entry(id: &str, sql: &str) -> CorpusEntry {
        CorpusEntry {
            id: id.to_string(),
            sql: sql.to_string(),
            constructs: Vec::new(),
            expected_rows: None,
            upstream_id: None,
            modified: Modification::Verbatim,
            required_declarations: Vec::new(),
            class: None,
        }
    }

    /// A 1-shard tenant with a provisioning record and two objects, for the
    /// failure-path tests below.
    async fn provisioned_tenant(store: &Arc<dyn ObjectStoreBackend>, name: &str) {
        let tenant = TenantId::new(name);
        write_shard_objects(store, &tenant, 0, 2).await;
        validate_or_adopt(
            store.as_ref(),
            &tenant.hash(),
            Signal::Logs,
            1,
            10,
            AbsentPolicy::CreateFromConfig,
        )
        .await
        .expect("write provisioning record");
    }

    /// A 1-shard tenant with `objects` hour-0 objects, a provisioning record,
    /// and a fold at `NOW_NS` so those objects are sealed below the fold
    /// watermark. ADR-0073 decision 2 counts only sealed, below-watermark
    /// segments against `max_segments`, so before this fold the objects are
    /// `Recent` (exempt) and no ceiling can be tripped; after it they are
    /// `SealedBelowWatermark` and counted. `NOW_NS` (4 h) minus the default
    /// seal margin (~80 min) seals hour buckets at or below hour 1, so hour 0
    /// is sealed. Mirrors `ravel-cli catalog fold` (with provisioning
    /// enforcement, `Signal::Logs`).
    async fn folded_tenant(store: &Arc<dyn ObjectStoreBackend>, name: &str, objects: usize) {
        let tenant = TenantId::new(name);
        write_shard_objects(store, &tenant, 0, objects).await;
        validate_or_adopt(
            store.as_ref(),
            &tenant.hash(),
            Signal::Logs,
            1,
            10,
            AbsentPolicy::CreateFromConfig,
        )
        .await
        .expect("write provisioning record");
        let catalog = Catalog::new(
            Arc::clone(store),
            CatalogConfig {
                shard_count: 1,
                ..CatalogConfig::default()
            },
        )
        .expect("catalog")
        .with_provisioning_enforcement();
        catalog
            .fold(
                &tenant.hash(),
                Signal::Logs,
                Uuid::new_v4(),
                NOW_NS,
                &[],
                None,
            )
            .await
            .expect("fold seals hour 0 below the watermark");
    }

    /// A folded tenant's sealed segments count against `--sql-max-segments`:
    /// below the sealed count every statement is refused with the typed
    /// `TooManySegments` error carried verbatim in `failed`; raised above it
    /// every statement measures. Reverting `cold_executor` to
    /// `EngineConfig::default()` (segments unthreaded) leaves the ceiling at
    /// 1024 for both arms, so the low-ceiling arm below stops failing: the
    /// `report.failed` assertion flips red.
    #[tokio::test]
    async fn sql_max_segments_gate_blocks_folded_tenant_then_raised_measures() {
        let store = empty_store();
        // Five sealed hour-0 objects, above the ceiling the first arm sets.
        folded_tenant(&store, "maxseg-tenant", 5).await;

        // Ceiling below the sealed count: every statement fails to fan out.
        let mut cfg = tenant_cfg(&store, "maxseg-tenant", Some(1), 0);
        cfg.entries = vec![entry("q", "SELECT body FROM logs")];
        cfg.continue_on_error = true;
        cfg.max_segments = 2;
        let report = run_tenant(&cfg)
            .await
            .expect("run completes, recording the refusal");
        assert!(
            report.entries.is_empty(),
            "no statement measures under a ceiling below the sealed count"
        );
        assert_eq!(report.failed.len(), 1, "the one statement was refused");
        assert_eq!(report.failed[0].id, "q");
        assert!(
            report.failed[0]
                .error
                .contains("query fans out over too many segments: 5 exceeds max 2"),
            "the typed TooManySegments error is carried verbatim: {}",
            report.failed[0].error
        );
        assert_eq!(
            report.provenance.sql_max_segments, 2,
            "the ceiling under measurement is recorded in provenance"
        );

        // Raised above the sealed count: every statement measures.
        let mut cfg = tenant_cfg(&store, "maxseg-tenant", Some(1), 0);
        cfg.entries = vec![entry("q", "SELECT body FROM logs")];
        cfg.max_segments = DEFAULT_MAX_SEGMENTS;
        let report = run_tenant(&cfg)
            .await
            .expect("run measures every statement once the ceiling is raised");
        assert!(
            report.failed.is_empty(),
            "no refusal once the ceiling clears the sealed count"
        );
        assert_eq!(report.entries.len(), 1);
        assert_eq!(report.entries[0].id, "q");
        assert_eq!(
            report.provenance.sql_max_segments, DEFAULT_MAX_SEGMENTS,
            "the raised ceiling is recorded in provenance"
        );
    }

    /// `--explain` writes one physical-plan file per measured statement, and an
    /// aggregate's plan names `AggregateExec`; with the flag off nothing is
    /// written. The plans are a side artifact: the numbers are unaffected and
    /// `provenance.explain` records that the flag was on.
    #[tokio::test]
    async fn explain_writes_physical_plan_per_statement_and_off_writes_nothing() {
        let store = empty_store();
        provisioned_tenant(&store, "explain-tenant").await;

        let on_dir = tempfile::tempdir().expect("tempdir");
        let mut cfg = tenant_cfg(&store, "explain-tenant", None, 0);
        cfg.entries = vec![
            // A GROUP BY aggregate: `count(*)` alone is constant-folded by the
            // AggregateStatistics rule into a `ProjectionExec` over a
            // `PlaceholderRowExec` (no `AggregateExec` at all), which is itself
            // an optimizer outcome `--explain` is meant to surface. A GROUP BY
            // key defeats that fold and leaves a real `AggregateExec`.
            entry("agg", "SELECT body, count(*) FROM logs GROUP BY body"),
            entry("scan", "SELECT body FROM logs"),
        ];
        cfg.explain_dir = Some(on_dir.path().to_path_buf());
        let report = run_tenant(&cfg)
            .await
            .expect("run measures with explain on");
        assert_eq!(report.entries.len(), 2, "both statements still measured");
        assert!(report.provenance.explain, "provenance records explain on");

        let agg_plan = std::fs::read_to_string(on_dir.path().join("agg.txt"))
            .expect("aggregate statement's explain file exists");
        assert!(
            agg_plan.contains("AggregateExec"),
            "an aggregate's physical plan names AggregateExec: {agg_plan}"
        );
        assert!(
            on_dir.path().join("scan.txt").exists(),
            "one explain file per statement, keyed by id"
        );

        // Off: the same corpus writes no plan and provenance says so.
        let off_dir = tempfile::tempdir().expect("tempdir");
        let mut cfg = tenant_cfg(&store, "explain-tenant", None, 0);
        cfg.entries = vec![entry("agg", "SELECT count(*) FROM logs")];
        let report = run_tenant(&cfg)
            .await
            .expect("run measures with explain off");
        assert!(!report.provenance.explain, "provenance records explain off");
        assert!(
            !off_dir.path().join("agg.txt").exists(),
            "explain off writes no plan file"
        );
    }

    /// An in-process (`tenant`) run applies its `parallel_final_aggregation`
    /// request directly to the executor's `SqlConfig`, so the report records it
    /// under both `_requested` and `_effective`, equal. (The Flight lane, where
    /// the setting is not on the wire and `_effective` is `None`, is pinned by
    /// `sql_latency_flight_smoke.rs` under the `flight-lane` feature.)
    #[tokio::test]
    async fn in_process_report_records_requested_and_effective_equal() {
        let store = empty_store();
        provisioned_tenant(&store, "agg-tenant").await;

        let mut cfg = tenant_cfg(&store, "agg-tenant", None, 0);
        cfg.entries = vec![entry("scan", "SELECT body FROM logs")];
        cfg.parallel_final_aggregation = true;
        let report = run_tenant(&cfg).await.expect("tenant lane runs");
        assert!(
            report.provenance.parallel_final_aggregation_requested,
            "the requested field carries the config value"
        );
        assert_eq!(
            report.provenance.parallel_final_aggregation_effective,
            Some(true),
            "an in-process run's effective value is the applied request"
        );

        cfg.parallel_final_aggregation = false;
        let report = run_tenant(&cfg).await.expect("tenant lane runs");
        assert!(!report.provenance.parallel_final_aggregation_requested);
        assert_eq!(
            report.provenance.parallel_final_aggregation_effective,
            Some(false),
            "requested and effective stay equal for an in-process run"
        );
    }

    /// `--max-segments` must land on `EngineConfig::max_segments`, not stop at a
    /// parsed field. A value distinct from the compiled-in default proves the
    /// override is wired; its companion (the default arm) guards against a
    /// silent-drop regression passing on a coincidental default.
    #[test]
    fn cold_executor_threads_max_segments_override() {
        let store = empty_store();
        let custom = DEFAULT_MAX_SEGMENTS * 2;
        assert_ne!(custom, DEFAULT_MAX_SEGMENTS);
        let executor = cold_executor(
            &store,
            &[],
            None,
            ExecutorSettings {
                max_segments: custom,
                ..ExecutorSettings::default()
            },
        )
        .expect("build executor")
        .executor;
        assert_eq!(executor.config().engine.max_segments, custom);
        let executor = cold_executor(&store, &[], None, ExecutorSettings::default())
            .expect("build executor")
            .executor;
        assert_eq!(
            executor.config().engine.max_segments,
            DEFAULT_MAX_SEGMENTS,
            "an omitted flag leaves the compiled-in ceiling unchanged"
        );
    }

    /// The `ExecutorConfigError` a refused `cold_executor` build carries.
    fn executor_config_refusal(
        settings: ExecutorSettings,
    ) -> (String, &'static str, EngineConfigError) {
        let err = cold_executor(&empty_store(), &[], None, settings)
            .err()
            .expect("cold_executor must refuse these settings");
        let message = err.to_string();
        let refusal = err
            .downcast::<ExecutorConfigError>()
            .expect("the refusal is an ExecutorConfigError");
        (message, refusal.flag, refusal.source)
    }

    /// `--sql-partition-count 0` is refused through `EngineConfig::validate`,
    /// naming the flag and carrying `ZeroSqlPartitionCount`, rather than
    /// reaching DataFusion, which reads a zero `target_partitions` as the
    /// host's core count. A builder that clamped the zero to 1 instead builds
    /// an executor and fails the first assertion.
    #[test]
    fn cold_executor_refuses_zero_sql_partition_count() {
        let (message, flag, source) = executor_config_refusal(ExecutorSettings {
            sql_partition_count: Some(0),
            ..ExecutorSettings::default()
        });
        assert_eq!(flag, "--sql-partition-count");
        assert_eq!(source, EngineConfigError::ZeroSqlPartitionCount);
        assert!(
            message.contains("--sql-partition-count"),
            "the message names the flag: {message}"
        );

        let built = cold_executor(
            &empty_store(),
            &[],
            None,
            ExecutorSettings {
                sql_partition_count: Some(1),
                ..ExecutorSettings::default()
            },
        )
        .expect("a partition count of 1 is accepted");
        assert_eq!(built.executor.config().engine.sql_partition_count(), 1);
    }

    /// `--store-get-concurrency 0` is refused the same way, naming its flag and
    /// carrying `ZeroGetLimiterPermits`, instead of the fetcher's limiter
    /// running at 1 while the engine config holds 0. An unset override is
    /// accepted and falls back to `fetch_concurrency`.
    #[test]
    fn cold_executor_refuses_zero_store_get_concurrency() {
        let (message, flag, source) = executor_config_refusal(ExecutorSettings {
            store_get_concurrency: Some(0),
            ..ExecutorSettings::default()
        });
        assert_eq!(flag, "--store-get-concurrency");
        assert_eq!(source, EngineConfigError::ZeroGetLimiterPermits);
        assert!(
            message.contains("--store-get-concurrency"),
            "the message names the flag: {message}"
        );

        let built = cold_executor(
            &empty_store(),
            &[],
            None,
            ExecutorSettings {
                fetch_concurrency: 5,
                store_get_concurrency: None,
                ..ExecutorSettings::default()
            },
        )
        .expect("an unset store GET concurrency is accepted");
        assert_eq!(built.executor.config().engine.store_get_concurrency(), 5);
        assert_eq!(built.get_limiter_permits, 5);
    }

    /// `--fetch-concurrency 0` keeps its documented clamp: the builder stores 1
    /// before validating, so the executor builds and every quantity that falls
    /// back to `fetch_concurrency` runs at 1.
    #[test]
    fn cold_executor_still_clamps_zero_fetch_concurrency_to_one() {
        let built = cold_executor(
            &empty_store(),
            &[],
            None,
            ExecutorSettings {
                fetch_concurrency: 0,
                ..ExecutorSettings::default()
            },
        )
        .expect("a zero fetch_concurrency is clamped, not refused");
        let engine = built.executor.config().engine;
        assert_eq!(engine.fetch_concurrency, 1);
        assert_eq!(engine.sql_partition_count(), 1);
        assert_eq!(engine.store_get_concurrency(), 1);
        assert_eq!(built.get_limiter_permits, 1);
    }

    /// A store that faults every operation and counts each one, so a lane that
    /// touches it at all leaves a nonzero counter.
    fn refuse_every_op_store() -> Arc<ravel_object_store::fault::FaultStore<MemoryStore>> {
        use ravel_object_store::fault::{FaultPlan, FaultStore, Op, Rule, ScriptedFault};
        let plan = [Op::Put, Op::Get, Op::Head, Op::List, Op::Delete]
            .into_iter()
            .fold(FaultPlan::empty(), |plan, op| {
                plan.with_rule(Rule::new(
                    op,
                    ScriptedFault::Permanent("the lane touched the store".to_string()),
                ))
            });
        Arc::new(FaultStore::new(MemoryStore::new(), plan))
    }

    /// `run_generated` refuses `--sql-partition-count 0` before generating the
    /// dataset: zero PUTs, and zero requests of any kind. A version that
    /// validated only inside `cold_executor` would fault on the first PUT of
    /// `generate_dataset` instead, returning the store error with a nonzero
    /// counter.
    #[tokio::test]
    async fn run_generated_refuses_bad_executor_settings_before_any_store_request() {
        use ravel_object_store::fault::{FaultKind, Op};
        let faulty = refuse_every_op_store();
        let store: Arc<dyn ObjectStoreBackend> = Arc::clone(&faulty) as Arc<dyn ObjectStoreBackend>;
        let cfg = GenerateConfig {
            store,
            store_backend: "memory".to_string(),
            region: "n/a".to_string(),
            endpoint: "n/a".to_string(),
            entries: Vec::new(),
            runs: 1,
            records: 4,
            records_per_object: 4,
            extra_attrs: 0,
            max_query_bytes: DEFAULT_MAX_QUERY_BYTES,
            cache_bytes: 0,
            deadline: Duration::from_secs(30),
            continue_on_error: false,
            fetch_concurrency: 8,
            sql_partition_count: Some(0),
            store_get_concurrency: None,
            progress_jsonl: None,
            tenant_max_bytes: DEFAULT_TENANT_MAX_BYTES,
            parallel_final_aggregation: false,
            max_segments: DEFAULT_MAX_SEGMENTS,
            explain_dir: None,
            warm_catalog: false,
            logs_suffix_len: None,
            logs_request_cost_bytes: None,
            logs_fetch_policy: LogsFetchPolicy::ByteMinimal,
            logs_block_range_threshold: None,
            store_cost_profile: StoreCostProfile::reference(),
        };
        let err = run_generated(&cfg)
            .await
            .expect_err("a zero partition count must refuse the run");
        assert_eq!(
            faulty.fault_count(Op::Put, FaultKind::Permanent),
            0,
            "no PUT may be issued before the refusal: {err}"
        );
        assert!(
            faulty.counters_snapshot().is_empty(),
            "no store request of any kind before the refusal: {:?}",
            faulty.counters_snapshot()
        );
        let refusal = err
            .downcast_ref::<ExecutorConfigError>()
            .expect("the refusal is the executor config error, not a store error");
        assert_eq!(refusal.source, EngineConfigError::ZeroSqlPartitionCount);
    }

    /// The in-process tenant lane refuses `--store-get-concurrency 0` before
    /// its first store read (shard resolution), the same ordering
    /// `run_generated` has.
    #[tokio::test]
    async fn run_tenant_refuses_bad_executor_settings_before_any_store_request() {
        let faulty = refuse_every_op_store();
        let store: Arc<dyn ObjectStoreBackend> = Arc::clone(&faulty) as Arc<dyn ObjectStoreBackend>;
        let mut cfg = tenant_cfg(&store, "refused-settings-tenant", Some(1), 0);
        cfg.store_get_concurrency = Some(0);
        let err = run_tenant(&cfg)
            .await
            .expect_err("a zero store GET concurrency must refuse the run");
        assert!(
            faulty.counters_snapshot().is_empty(),
            "no store request of any kind before the refusal: {:?}",
            faulty.counters_snapshot()
        );
        let refusal = err
            .downcast_ref::<ExecutorConfigError>()
            .expect("the refusal is the executor config error, not a store error");
        assert_eq!(refusal.flag, "--store-get-concurrency");
        assert_eq!(refusal.source, EngineConfigError::ZeroGetLimiterPermits);
    }

    /// With `continue_on_error`, a statement that fails to execute lands in
    /// `failed` (id, run index, verbatim error) and the statements after it are
    /// still measured. Without it, the same corpus aborts the run at the first
    /// failure, which is the behaviour every run had before issue #688.
    #[tokio::test]
    async fn continue_on_error_records_failure_and_measures_later_entries() {
        let store = empty_store();
        provisioned_tenant(&store, "continue-tenant").await;
        let entries = vec![
            entry("broken", "SELECT no_such_column FROM logs"),
            entry("fine", "SELECT body FROM logs"),
        ];

        let mut cfg = tenant_cfg(&store, "continue-tenant", None, 0);
        cfg.entries = entries.clone();
        cfg.continue_on_error = true;
        let report = run_tenant(&cfg)
            .await
            .expect("run continues past the failure");
        assert_eq!(report.failed.len(), 1, "exactly the broken entry failed");
        assert_eq!(report.failed[0].id, "broken");
        assert_eq!(report.failed[0].run, 0, "it failed on the cold run");
        assert!(
            !report.failed[0].error.is_empty(),
            "the executor's error is carried verbatim"
        );
        assert_eq!(
            report
                .entries
                .iter()
                .map(|e| e.id.as_str())
                .collect::<Vec<_>>(),
            vec!["fine"],
            "the entry after the failure is measured, not dropped"
        );
        assert_eq!(report.entries[0].rows_returned, 2);

        let mut cfg = tenant_cfg(&store, "continue-tenant", None, 0);
        cfg.entries = entries;
        cfg.continue_on_error = false;
        let err = run_tenant(&cfg)
            .await
            .expect_err("without continue_on_error the first failure aborts the run");
        assert!(
            err.to_string().contains("entry `broken` failed to execute"),
            "abort names the entry: {err}"
        );
    }

    /// The configured deadline reaches the executor. `MemoryStore` answers
    /// every read without yielding, so a statement over it can finish inside a
    /// zero budget; a `FaultStore` gate that holds every GET makes the fetch
    /// genuinely pending, and the configured deadline is what ends the wait.
    #[tokio::test]
    async fn deadline_is_threaded_to_the_executor() {
        use ravel_object_store::fault::{FaultPlan, FaultStore, Occurrence, Op};

        let faulty = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
        let store: Arc<dyn ObjectStoreBackend> = Arc::clone(&faulty) as Arc<dyn ObjectStoreBackend>;
        let tenant = TenantId::new("deadline-tenant");
        write_shard_objects(&store, &tenant, 0, 2).await;
        let gate = faulty.hold(Op::Get, None, Occurrence::Always);

        let window = TimeRange {
            start_ns: 0,
            end_ns: NOW_NS,
        };
        let (measured, skipped, failed) = measure_corpus(
            &store,
            tenant.hash(),
            &[entry("q", "SELECT body FROM logs")],
            &[],
            1,
            window,
            NOW_NS,
            0,
            Duration::from_millis(20),
            true,
            None,
            ExecutorSettings::default(),
            false,
            None,
        )
        .await
        .expect("run continues past the expiry");
        assert!(measured.is_empty());
        assert!(skipped.is_empty());
        assert_eq!(failed.len(), 1);
        assert_eq!(failed[0].id, "q");
        assert!(
            failed[0].error.contains("20 ms wall deadline"),
            "the statement expired under the configured budget: {}",
            failed[0].error
        );
        assert!(
            gate.held_count() >= 1,
            "the expiry came from a GET the gate was holding, not from anything else"
        );
    }

    /// `fetch_concurrency` bounds the in-flight GETs, not just the partition
    /// count: with every GET held behind a gate, an executor built at 24
    /// parks 24 of them. Before issue #700 the logs fetcher kept its own
    /// compiled-in cap of 16 whatever the knob said, so this waited forever
    /// at 16.
    #[tokio::test]
    async fn fetch_concurrency_bounds_in_flight_gets() {
        use ravel_object_store::fault::{FaultPlan, FaultStore, Occurrence, Op};

        const FETCH_CONCURRENCY: usize = 24;
        let faulty = Arc::new(FaultStore::new(MemoryStore::new(), FaultPlan::empty()));
        let store: Arc<dyn ObjectStoreBackend> = Arc::clone(&faulty) as Arc<dyn ObjectStoreBackend>;
        let tenant = TenantId::new("gets-tenant");
        // The permit pool guards the block-range path only (objects above the
        // ADR-0107 threshold); a small object is one whole-object GET that
        // never takes a permit. So every object here carries a
        // poorly-compressible body well above the threshold, making the pool
        // the thing under test.
        let mut records = build_records(40, 0);
        let mut seed = 0x2545_f491_4f6c_dd1du64;
        for rec in &mut records {
            let mut body = String::with_capacity(2 << 20);
            while body.len() < (2 << 20) {
                seed = seed
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                let sym = ((seed >> 58) as u8) % 62;
                body.push(char::from(match sym {
                    0..=25 => b'a' + sym,
                    26..=51 => b'A' + (sym - 26),
                    _ => b'0' + (sym - 52),
                }));
            }
            rec.body = body;
        }
        write_records_as_objects(&store, &tenant, 0, &records).await;
        // Hold data-object reads only: the catalog resolve's own GETs (`l/HEAD`,
        // commit records) run before any partition exists, and holding those
        // would stop the query before the pool is ever touched.
        let gate = faulty.hold(Op::Get, Some("/l/l0/".to_string()), Occurrence::Always);

        let window = TimeRange {
            start_ns: 0,
            end_ns: NOW_NS,
        };
        let run = tokio::spawn({
            let store = Arc::clone(&store);
            let th = tenant.hash();
            async move {
                measure_corpus(
                    &store,
                    th,
                    &[entry("q", "SELECT body FROM logs")],
                    &[],
                    1,
                    window,
                    NOW_NS,
                    0,
                    Duration::from_secs(30),
                    true,
                    None,
                    ExecutorSettings {
                        fetch_concurrency: FETCH_CONCURRENCY,
                        ..ExecutorSettings::default()
                    },
                    false,
                    None,
                )
                .await
            }
        });
        if tokio::time::timeout(
            Duration::from_secs(5),
            gate.wait_until_held(FETCH_CONCURRENCY),
        )
        .await
        .is_err()
        {
            panic!(
                "fetch_concurrency GETs are in flight at once, not the compiled-in 16: held {} \
                 of {} after 5 s; held keys: {:?}",
                gate.held_count(),
                FETCH_CONCURRENCY,
                gate.held_details()
                    .iter()
                    .map(|(_, op, key)| format!("{op:?} {key}"))
                    .take(4)
                    .collect::<Vec<_>>()
            );
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            gate.held_count(),
            FETCH_CONCURRENCY,
            "in-flight GETs are bounded by fetch_concurrency"
        );
        run.abort();
    }

    /// `--sql-tenant-max-bytes` and `--sql-parallel-final-aggregation` must
    /// reach the executor, not stop at parsed fields. The tenant ceiling is a
    /// SECOND limit under `max_query_bytes`: raising only the per-query pool
    /// leaves a heavy aggregate refused by the tenant accountant with a
    /// different error (issue #680 hit exactly that on 18 ClickBench
    /// statements). Under the #741 amendment the default is on, so the override
    /// threaded here is the `false` opt-out; both directions must reach the
    /// executor.
    #[test]
    fn cold_executor_threads_tenant_and_parallel_agg_overrides() {
        let store = empty_store();
        let custom_tenant = DEFAULT_TENANT_MAX_BYTES * 8;
        assert_ne!(custom_tenant, DEFAULT_TENANT_MAX_BYTES);
        let executor = cold_executor(
            &store,
            &[],
            None,
            ExecutorSettings {
                tenant_max_bytes: custom_tenant,
                parallel_final_aggregation: false,
                ..ExecutorSettings::default()
            },
        )
        .expect("build executor")
        .executor;
        assert_eq!(executor.max_tenant_bytes(), custom_tenant);
        assert!(
            !executor.config().parallel_final_aggregation,
            "the false opt-out must reach the executor"
        );

        let executor = cold_executor(&store, &[], None, ExecutorSettings::default())
            .expect("build executor")
            .executor;
        assert_eq!(executor.max_tenant_bytes(), DEFAULT_TENANT_MAX_BYTES);
        assert!(
            executor.config().parallel_final_aggregation,
            "the amended default (issue #741) reaches the executor as on"
        );
    }

    /// The deadline a run used is part of its provenance.
    #[tokio::test]
    async fn deadline_is_recorded_in_provenance() {
        let store = empty_store();
        provisioned_tenant(&store, "deadline-prov-tenant").await;

        let mut cfg = tenant_cfg(&store, "deadline-prov-tenant", None, 0);
        cfg.entries = vec![entry("q", "SELECT body FROM logs")];
        cfg.deadline = Duration::from_secs(7);
        let report = run_tenant(&cfg).await.expect("tenant lane runs");
        assert_eq!(report.provenance.deadline_secs, 7);
        assert!(report.failed.is_empty());
        assert_eq!(report.entries.len(), 1);
    }

    /// A 2-shard tenant with objects on shard 0 AND shard 1 is measured over
    /// both shards. The pre-#677 behaviour (a shard_count of 1, which is what
    /// `CatalogConfig::default()` set) resolves shard 0 alone and undercounts;
    /// the fix resolves the record's ceiling (2) and counts every object.
    #[tokio::test]
    async fn tenant_lane_object_count_spans_all_shards() {
        let store = empty_store();
        let tenant = TenantId::new("shard-span-tenant");
        let th = tenant.hash();
        write_shard_objects(&store, &tenant, 0, 3).await;
        write_shard_objects(&store, &tenant, 1, 2).await;
        validate_or_adopt(
            store.as_ref(),
            &th,
            Signal::Logs,
            2,
            10,
            AbsentPolicy::CreateFromConfig,
        )
        .await
        .expect("write provisioning record");

        let window = TimeRange {
            start_ns: 0,
            end_ns: NOW_NS,
        };

        // Pre-fix: shard_count 1 resolves shard 0 only.
        let pre = dataset_info(&store, th, window, NOW_NS, None, 1)
            .await
            .expect("resolve at shard_count 1");
        assert_eq!(
            pre.object_count, 3,
            "shard_count=1 sees only shard 0's 3 objects (the pre-#677 undercount)"
        );

        // Fix: shard_count 2 counts both shards.
        let post = dataset_info(&store, th, window, NOW_NS, None, 2)
            .await
            .expect("resolve at shard_count 2");
        assert_eq!(
            post.object_count, 5,
            "shard_count=2 counts shard 0's 3 plus shard 1's 2"
        );

        // End to end: run_tenant resolves the count from the record, so it too
        // reports 5.
        let cfg = tenant_cfg(&store, "shard-span-tenant", None, 0);
        let report = run_tenant(&cfg).await.expect("tenant lane runs");
        assert_eq!(
            report.dataset.object_count, 5,
            "run_tenant resolves both shards from the provisioning record"
        );
    }

    /// A resharded tenant with generation 0 at 2 shards and generation 1 active
    /// at or before `now_hour` with 4 shards resolves `shard_ceiling` (4), not
    /// `gens[0].shard_count` (2), so objects on shards only the ceiling scans
    /// are included in `object_count` (issue #685).
    #[tokio::test]
    async fn tenant_lane_resharded_tenant_scans_shard_ceiling() {
        let store = empty_store();
        let tenant = TenantId::new("resharded-tenant");
        let th = tenant.hash();
        write_shard_objects(&store, &tenant, 0, 2).await;
        write_shard_objects(&store, &tenant, 1, 1).await;

        validate_or_adopt(
            store.as_ref(),
            &th,
            Signal::Logs,
            2,
            0,
            AbsentPolicy::CreateFromConfig,
        )
        .await
        .expect("write generation 0 provisioning record");
        // `append_generation` requires `activation_hour > now_hour`; pass
        // `now_ns = 0` and `activation_hour = 2` so generation 1 is active
        // when `run_tenant` measures at `NOW_NS` (`now_hour == 4`).
        append_generation(store.as_ref(), &th, Signal::Logs, 4, 2, 0)
            .await
            .expect("append generation 1 provisioning record");

        // Write shard 3 after generation 0 adoption: `validate_or_adopt` refuses
        // `shard_count: 2` with `AdoptionWouldHideData` if shard 3 already has
        // objects.
        write_shard_objects(&store, &tenant, 3, 3).await;

        let cfg = tenant_cfg(&store, "resharded-tenant", None, 0);
        let report = run_tenant(&cfg).await.expect("tenant lane runs");
        assert_eq!(
            report.dataset.object_count, 6,
            "run_tenant scans the shard ceiling (4), not generation 0 (2)"
        );

        let override_ok = run_tenant(&tenant_cfg(&store, "resharded-tenant", Some(4), 0))
            .await
            .expect("matching --shards 4 ceiling succeeds");
        assert_eq!(
            override_ok.dataset.object_count, 6,
            "matching --shards override scans all 6 objects across 4 shards"
        );

        let err = run_tenant(&tenant_cfg(&store, "resharded-tenant", Some(2), 0))
            .await
            .expect_err("--shards 2 disagrees with ceiling 4");
        match err.downcast_ref::<TenantLaneError>() {
            Some(TenantLaneError::ShardCountDisagreement {
                requested, ceiling, ..
            }) => {
                assert_eq!((*requested, *ceiling), (2, 4));
            }
            other => panic!("expected ShardCountDisagreement, got {other:?}"),
        }
    }

    /// A resharded tenant whose shard count later decreases (generation 0 at
    /// 4, generation 1 at 2 with `activation_hour = 1`) keeps a monotonic
    /// `shard_ceiling` of 4 at `NOW_NS` (`now_hour == 4`, past the 3-hour
    /// `DEFAULT_SCAN_SLACK_HOURS` window where `scan_count` drops to 2), so
    /// earlier objects on shard 3 remain scanned.
    #[tokio::test]
    async fn tenant_lane_resharded_decrease_keeps_monotonic_shard_ceiling() {
        let store = empty_store();
        let tenant = TenantId::new("resharded-down-tenant");
        let th = tenant.hash();
        write_shard_objects(&store, &tenant, 0, 2).await;
        write_shard_objects(&store, &tenant, 3, 3).await;

        validate_or_adopt(
            store.as_ref(),
            &th,
            Signal::Logs,
            4,
            0,
            AbsentPolicy::CreateFromConfig,
        )
        .await
        .expect("write generation 0 provisioning record");
        // `activation_hour = 1` retires generation 0 past the 3-hour slack
        // window at `NOW_NS` (`now_hour == 4`), distinguishing `shard_ceiling`
        // (4) from both `scan_count` and the newest active generation (2).
        append_generation(store.as_ref(), &th, Signal::Logs, 2, 1, 0)
            .await
            .expect("append generation 1 provisioning record");

        let report = run_tenant(&tenant_cfg(&store, "resharded-down-tenant", None, 0))
            .await
            .expect("tenant lane runs");
        assert_eq!(
            report.dataset.object_count, 5,
            "monotonic shard_ceiling (4) still scans shard 3 after decrease to 2"
        );

        let override_ok = run_tenant(&tenant_cfg(&store, "resharded-down-tenant", Some(4), 0))
            .await
            .expect("matching --shards 4 ceiling succeeds");
        assert_eq!(override_ok.dataset.object_count, 5);

        let err = run_tenant(&tenant_cfg(&store, "resharded-down-tenant", Some(2), 0))
            .await
            .expect_err("--shards 2 disagrees with monotonic ceiling 4");
        match err.downcast_ref::<TenantLaneError>() {
            Some(TenantLaneError::ShardCountDisagreement {
                requested, ceiling, ..
            }) => {
                assert_eq!((*requested, *ceiling), (2, 4));
            }
            other => panic!("expected ShardCountDisagreement, got {other:?}"),
        }
    }

    /// A resolve that finds zero objects is a fail-closed error naming what it
    /// resolved, never an `Ok` report over an empty dataset (the pre-#677
    /// behaviour, which returned `object_count == 0` silently).
    #[tokio::test]
    async fn tenant_lane_empty_dataset_is_error() {
        let store = empty_store();
        let tenant = TenantId::new("empty-tenant");
        let th = tenant.hash();
        validate_or_adopt(
            store.as_ref(),
            &th,
            Signal::Logs,
            2,
            10,
            AbsentPolicy::CreateFromConfig,
        )
        .await
        .expect("write provisioning record");
        // No objects written.
        let cfg = tenant_cfg(&store, "empty-tenant", None, 0);
        let err = run_tenant(&cfg)
            .await
            .expect_err("a 0-object resolve must be an error");
        match err.downcast_ref::<TenantLaneError>() {
            Some(TenantLaneError::EmptyDataset {
                tenant,
                shard_count,
                ..
            }) => {
                assert_eq!(tenant, "empty-tenant");
                assert_eq!(*shard_count, 2);
            }
            other => panic!("expected EmptyDataset, got {other:?}"),
        }
    }

    /// A tenant with no provisioning record and no `--shards` is refused: its
    /// shard count is unknowable, so measuring it would silently fall back to
    /// shard 0.
    #[tokio::test]
    async fn tenant_lane_missing_record_without_shards_is_error() {
        let store = empty_store();
        let cfg = tenant_cfg(&store, "no-record-tenant", None, 0);
        let err = run_tenant(&cfg)
            .await
            .expect_err("a missing record with no --shards must be an error");
        assert!(
            matches!(
                err.downcast_ref::<TenantLaneError>(),
                Some(TenantLaneError::NoProvisioningRecord { .. })
            ),
            "expected NoProvisioningRecord, got {err}"
        );
    }

    /// `--shards` that contradicts the record's shard ceiling is refused rather
    /// than silently preferring one over the other.
    #[tokio::test]
    async fn tenant_lane_shards_disagreeing_with_record_is_error() {
        let store = empty_store();
        let tenant = TenantId::new("disagree-tenant");
        let th = tenant.hash();
        write_shard_objects(&store, &tenant, 0, 1).await;
        write_shard_objects(&store, &tenant, 1, 1).await;
        validate_or_adopt(
            store.as_ref(),
            &th,
            Signal::Logs,
            2,
            10,
            AbsentPolicy::CreateFromConfig,
        )
        .await
        .expect("write provisioning record");
        let cfg = tenant_cfg(&store, "disagree-tenant", Some(3), 0);
        let err = run_tenant(&cfg)
            .await
            .expect_err("a --shards that disagrees with the record must error");
        match err.downcast_ref::<TenantLaneError>() {
            Some(TenantLaneError::ShardCountDisagreement {
                requested, ceiling, ..
            }) => {
                assert_eq!((*requested, *ceiling), (3, 2));
            }
            other => panic!("expected ShardCountDisagreement, got {other:?}"),
        }
    }

    /// The cold run 0 GET count of every entry, in entry order. Index 0 of
    /// `per_run_accounting` is the cold run; the pooled `QueryAccounting` the
    /// executor surfaces is all the phase attribution `SqlExecutor::execute`
    /// exposes (issue #857 report), and the catalog resolve's GETs are a
    /// component of it.
    fn cold_gets(entries: &[EntryReport]) -> Vec<u64> {
        entries
            .iter()
            .map(|e| {
                e.per_run_accounting
                    .as_ref()
                    .expect("in-process lane records per-run accounting")[0]
                    .object_store_get_requests
            })
            .collect()
    }

    #[allow(clippy::too_many_arguments)]
    async fn measure_same_statement(
        store: &Arc<dyn ObjectStoreBackend>,
        tenant_hash: TenantHash,
        statements: usize,
        warm_catalog: bool,
    ) -> Vec<EntryReport> {
        let entries: Vec<CorpusEntry> = (0..statements)
            .map(|i| entry(&format!("q{i}"), "SELECT body FROM logs"))
            .collect();
        let window = TimeRange {
            start_ns: 0,
            end_ns: NOW_NS,
        };
        let (measured, _skipped, failed) = measure_corpus(
            store,
            tenant_hash,
            &entries,
            &[],
            1,
            window,
            NOW_NS,
            0,
            Duration::from_secs(30),
            false,
            None,
            ExecutorSettings::default(),
            warm_catalog,
            None,
        )
        .await
        .expect("measure_corpus runs");
        assert!(failed.is_empty(), "no statement fails: {failed:?}");
        assert_eq!(measured.len(), statements, "every statement is measured");
        measured
    }

    /// `--warm-catalog` reuses one executor across statements, so the catalog
    /// resolve of every statement after the first is served from the warm
    /// in-process `RecordCache`/`HeadCache` instead of re-listing and re-GETting
    /// the commit records. The resolve GETs are a component of the pooled
    /// `object_store_get_requests` the executor surfaces, so with the flag on
    /// they stop recurring: later statements cost strictly fewer GETs than the
    /// first and plateau. With the flag off (a fresh cold executor per
    /// statement, the default) every statement re-pays the same resolve GETs,
    /// so the per-statement GET count is flat and higher. This is the divergence
    /// from server behaviour issue #857 names (a server holds one process-level
    /// catalog for a tenant's whole query stream).
    ///
    /// Reverting `measure_corpus` to build a cold executor per statement under
    /// `warm_catalog` (dropping the `shared_executor` branch) makes the warm
    /// arm behave like the cold one, so the `warm[later] < warm[0]` assertion
    /// flips red.
    #[tokio::test]
    async fn warm_catalog_reuses_resolve_across_statements() {
        let store = empty_store();
        let tenant = TenantId::new("warm-catalog-tenant");
        // Several small objects, each its own commit record, so the resolve's
        // per-commit-record GETs are a visible share of every statement's cost
        // and the warm/cold difference is unambiguous.
        write_shard_objects(&store, &tenant, 0, 8).await;
        let th = tenant.hash();
        const STATEMENTS: usize = 4;

        let cold = measure_same_statement(&store, th, STATEMENTS, false).await;
        let warm = measure_same_statement(&store, th, STATEMENTS, true).await;

        let cold_g = cold_gets(&cold);
        let warm_g = cold_gets(&warm);

        // Cold: a fresh executor per statement re-pays the same GETs every time.
        for i in 1..STATEMENTS {
            assert_eq!(
                cold_g[i], cold_g[0],
                "cold executor re-pays the same GETs on every statement: {cold_g:?}"
            );
        }
        // Warm: the first statement warms the catalog; every statement after it
        // pays strictly fewer GETs (the resolve component no longer recurs) and
        // the count plateaus.
        assert!(
            warm_g[1] < warm_g[0],
            "the warm catalog serves the resolve of later statements: {warm_g:?}"
        );
        for i in 2..STATEMENTS {
            // Real monotonic clock: holds only while the warm statements finish
            // within `head_cache_ttl` (30 s) of the first's cached l/HEAD NotFound.
            assert_eq!(
                warm_g[i], warm_g[1],
                "warm per-statement GETs plateau once the catalog is warm: {warm_g:?}"
            );
        }
        // The whole point of the flag: a later warm statement costs fewer GETs
        // than the same statement on the cold path.
        assert!(
            warm_g[STATEMENTS - 1] < cold_g[STATEMENTS - 1],
            "a warm later statement costs fewer GETs than the cold path's: warm {warm_g:?} \
             vs cold {cold_g:?}"
        );
    }

    /// Provenance records which regime the run measured, so a report states
    /// whether its resolve-phase figures are server-like (warm) or
    /// cold-per-statement.
    #[tokio::test]
    async fn warm_catalog_is_recorded_in_provenance() {
        let store = empty_store();
        provisioned_tenant(&store, "warm-prov-tenant").await;

        let mut cfg = tenant_cfg(&store, "warm-prov-tenant", None, 0);
        cfg.entries = vec![entry("q", "SELECT body FROM logs")];
        cfg.warm_catalog = true;
        let report = run_tenant(&cfg).await.expect("tenant lane runs");
        assert_eq!(
            report.provenance.warm_catalog,
            Some(true),
            "warm-catalog on is recorded on the in-process tenant lane"
        );

        cfg.warm_catalog = false;
        let report = run_tenant(&cfg).await.expect("tenant lane runs");
        assert_eq!(
            report.provenance.warm_catalog,
            Some(false),
            "warm-catalog off is recorded on the in-process tenant lane"
        );
    }

    /// Item 2 (issue #857 review): the Flight lane builds no in-process
    /// executor, so `--warm-catalog` governs nothing there. A `--flight
    /// --warm-catalog` run must therefore not report `warm_catalog: true`; it
    /// records the regime as not-applicable, exactly as the effective-ceiling
    /// fields do. The Flight lane cannot run without a live server, so this
    /// tests the recording rule and its serialisation directly.
    ///
    /// Prove-the-test: reverting `recorded_warm_catalog` to `Some(warm_catalog)`
    /// unconditionally makes the flight case serialise `true`, failing both the
    /// `None` assertion and the "not true" serialisation assertion below.
    #[test]
    fn flight_lane_never_records_warm_catalog_as_true() {
        // The recording rule: in-process lanes carry the flag; the Flight lane
        // is not-applicable regardless of the flag.
        assert_eq!(recorded_warm_catalog(true, true), None);
        assert_eq!(recorded_warm_catalog(true, false), None);
        assert_eq!(recorded_warm_catalog(false, true), Some(true));
        assert_eq!(recorded_warm_catalog(false, false), Some(false));

        // The serialised report of a `--flight --warm-catalog` run must not
        // claim `true`.
        let flight_warm = serde_json::json!({
            "warm_catalog": recorded_warm_catalog(true, true),
        });
        assert_ne!(
            flight_warm["warm_catalog"],
            serde_json::json!(true),
            "a Flight run must not serialise warm_catalog: true"
        );
        assert_eq!(
            flight_warm["warm_catalog"],
            serde_json::Value::Null,
            "a Flight run serialises warm_catalog as not-applicable (null)"
        );
    }

    /// The `--cache-bytes` cache is not inert: attaching it to the log fetcher
    /// cuts object-store GETs and adds fetch-cache hits.
    ///
    /// Within a run the cache saves a GET only where the run reads the same
    /// bytes twice. A segment at or under
    /// `LogSegmentFetcher::plan_whole_object_bound` no longer does here
    /// (ADR-2677 decision 2, partition-count amendment): a scan holding at
    /// least as many such segments, relevant to the window, as partitions opens
    /// each one once, unplanned (`sub_break_even_segments_are_read_once` in
    /// ravel-sql's `logs_selective_scan_amplification` tests). Without a cache
    /// a scan declares at most one
    /// partition per segment, so a scan made only of sub-bound segments always
    /// takes that route there, and at this fixture's one partition the cached
    /// arm takes it too: neither arm re-reads, so the cache has nothing to
    /// absorb. The fixture therefore routes its objects ABOVE the bound, where
    /// the planned route still re-reads: `logs_block_range_threshold: 0` with
    /// no projection break-even makes the bound 0, which every object exceeds
    /// (asserted below), so every segment is planned
    /// (`LogSegmentFetcher::plans_segment`).
    ///
    /// On that route, with the derived suffix probe (`derive_suffix_len`, which
    /// these small objects cap to their own length, so a probe reads the whole
    /// object; asserted below), the uncached arm's store GETs per phase are:
    ///
    /// - plan: two per object, the probe and then `plan_segment`'s
    ///   whole-object fallback, since the statement's `Contains` arm is one no
    ///   tail section decides (asserted below).
    /// - probe and scan: one each per segment the carry budget does not cover
    ///   (issue #835). The first [`CARRY_BUDGET`] segments to finish planning
    ///   hand their plan bytes to the scan; each of the `SURPLUS_SEGMENTS`
    ///   others re-opens its object with a probe and a whole-object data read.
    ///
    /// Every one of those reads covers the same byte range of its object, so
    /// with the cache wired the first plan read of each object admits it and
    /// every later read of it is a hit: the cached arm pays one plan-phase GET
    /// per object and nothing in the probe or scan phase. The fetcher cache
    /// alone therefore saves `OBJECTS + 2 * SURPLUS_SEGMENTS` store GETs,
    /// 3 + 2 * 2 = 7 for this fixture.
    ///
    /// The catalog's own byte cache is on under `CatalogConfig::default()` in
    /// both arms, so an isolated, attributable comparison holds the catalog
    /// state identical (two FRESH executors, one cold run each) and reads off
    /// the delta the fetcher cache alone makes. This is why the literal "warm
    /// hits == cold misses" identity is not asserted: the cold run already
    /// hits, and the catalog cache contributes hits of its own. Building the
    /// cached arm without `with_cache` collapses the delta to zero
    /// (`get_on=14 get_off=14`). Making `plans_segment` answer false sends all
    /// three segments down the read-once route in both arms
    /// (`get_on=7 get_off=7`). Dropping the `carried_seen < budget` bound from
    /// `compute_plan_counts` in `ravel_sql::logs_scan` carries every segment,
    /// so no scan re-open is left (`get_on=7 get_off=10`): the uncached phase
    /// split fails first, and of the three totals checks only the exact
    /// difference would, since the cache still cuts GETs and adds hits.
    /// Replacing the `LIKE` arm with a tail-decided one, such as
    /// `attrs['service.name'] = 'api'` or `duration_ms >= 0`, sends the
    /// statement down the tail-section plan (uncached `[3, 0, 3]`), and the
    /// uncached phase split fails first.
    ///
    /// The predicate is [`PROBE_MISS_SQL`]'s, `has_word(body, 'timeout') AND
    /// "service.name" LIKE '%api%'` with `service.name` declared `Str`
    /// ([`probe_miss_declared`]). The `has_word` arm keeps the query off
    /// `LogsScanExec`'s predicate-free whole-segment fast path (issue #739),
    /// which reads each segment exactly once. A `has_word` statement whose
    /// other arms the tail sections decide takes neither that path nor the one
    /// derived above: above the bound it plans each segment from its tail
    /// sections and reads no whole object (ADR-5009 decision 1 and its
    /// 2026-12-13 amendment, `LogQuery::plan_from_tail_sections`). The `LIKE`
    /// pushes as a `Contains` content arm, which no tail section decides, so
    /// the statement keeps the whole-object plan fallback (docs/query-engine.md
    /// lists the shapes that still take it), the route this derivation is for.
    /// Every object holds the same `request 0 timeout after 30s` body under the
    /// resource `service.name = api`, so both arms match every row and every
    /// segment reaches the scan.
    #[tokio::test]
    async fn cache_flag_cuts_store_gets_within_a_run() {
        use ravel_types::accounting::AccountedOp;

        // Segments beyond the carry budget. Each one's scan re-opens its object
        // with a probe and a data read: two store GETs with the cache off, two
        // cache hits with it on.
        const SURPLUS_SEGMENTS: usize = 2;
        const OBJECTS: usize = CARRY_BUDGET + SURPLUS_SEGMENTS;
        let objects_n = OBJECTS as u64;
        let surplus = SURPLUS_SEGMENTS as u64;

        let store = empty_store();
        let tenant = TenantId::new("cache-tenant");
        let th = tenant.hash();
        let objects = write_matching_objects(&store, &tenant, 0, OBJECTS).await;
        let object_len = objects[0].len() as u64;
        assert!(
            ravel_query::derive_suffix_len(object_len) >= object_len,
            "fixture: the derived probe must cover the whole {object_len}-byte object, \
             so every read of it shares one cache key"
        );
        let settings = ExecutorSettings {
            logs_block_range_threshold: 0,
            logs_projection_break_even_bytes: None,
            fetch_concurrency: CARRY_BUDGET,
            ..ExecutorSettings::default()
        };
        let bound = LogSegmentFetcher::new(Arc::clone(&store))
            .with_block_range_threshold(settings.logs_block_range_threshold)
            .with_request_cost_bytes(settings.logs_request_cost_bytes)
            .with_projection_break_even_bytes(settings.logs_projection_break_even_bytes)
            .plan_whole_object_bound();
        assert!(
            object_len > bound,
            "fixture: every object must sit above plan_whole_object_bound ({bound}) so \
             the scan plans it; got {object_len} bytes"
        );
        let req = SqlRequest {
            sql: PROBE_MISS_SQL.to_string(),
            window: TimeRange {
                start_ns: 0,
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
        assert_probe_miss_sql_takes_the_whole_object_plan_fallback();

        // Fetcher cache ON: a fresh executor (cold catalog byte cache, cold
        // fetcher cache), one run.
        let cache = build_read_cache(64 << 20);
        let cached = cold_executor(&store, &probe_miss_declared(), Some(cache), settings)
            .expect("build cached executor");
        let on_wire = cached.wire_bytes.clone();
        let cached = cached.executor;
        let on = cached.execute(th, &req).await.expect("cached run");

        // Fetcher cache OFF: a fresh executor (identical cold catalog byte cache,
        // no fetcher cache), one run. The catalog contribution is the same in
        // both, so any delta is the fetcher cache alone.
        let uncached = cold_executor(&store, &probe_miss_declared(), None, settings)
            .expect("build uncached executor");
        let off_wire = uncached.wire_bytes.clone();
        let uncached = uncached.executor;
        let off = uncached.execute(th, &req).await.expect("uncached run");

        // The per-phase GET split the doc comment derives, for both arms.
        let phase_gets = |w: &PhaseWireByteCounter| {
            let s = w.snapshot();
            [QueryPhase::Plan, QueryPhase::Probe, QueryPhase::Scan].map(|p| s.phase_requests(p))
        };
        assert_eq!(
            phase_gets(&off_wire),
            [2 * objects_n, surplus, surplus],
            "uncached [plan, probe, scan] GETs: a probe and a whole-object fallback per \
             object, then a probe and a data read per uncarried segment"
        );
        assert_eq!(
            phase_gets(&on_wire),
            [objects_n, 0, 0],
            "cached [plan, probe, scan] GETs: one plan read per object, every later \
             read a hit"
        );

        let get_on = on.accounting.s3_requests(AccountedOp::Get);
        let get_off = off.accounting.s3_requests(AccountedOp::Get);

        assert!(
            get_on < get_off,
            "the fetcher cache must cut store GETs within a run; got get_on={get_on} \
             get_off={get_off}"
        );
        assert_eq!(
            get_off - get_on,
            objects_n + 2 * surplus,
            "the cache absorbs the plan fallback of every object and the probe and \
             data read of every uncarried segment; got get_on={get_on} get_off={get_off}"
        );
        assert!(
            on.accounting.cache_hits > off.accounting.cache_hits,
            "the fetcher cache must add cache hits over the catalog-only baseline; got \
             on={} off={}",
            on.accounting.cache_hits,
            off.accounting.cache_hits
        );
    }

    /// The `--sql-max-query-bytes` value threaded through `GenerateConfig`/
    /// `TenantConfigInput` into `measure_corpus` must land on
    /// `SqlConfig::max_query_bytes`, not stop at a parsed field. A value distinct
    /// from the compiled-in default proves the override is wired end to end;
    /// reverting `cold_executor` to `SqlConfig::default()` makes this fail rather
    /// than pass on a coincidental default (its companion test covers the
    /// default itself).
    /// `--fetch-concurrency` must land on `EngineConfig::fetch_concurrency`
    /// (the logs scan's partition count and in-flight fetch bound), not stop at
    /// a parsed field; reverting `cold_executor` to `EngineConfig::default()`
    /// fails this on the distinct value.
    #[test]
    fn cold_executor_threads_fetch_concurrency_override() {
        let store = empty_store();
        let custom = DEFAULT_FETCH_CONCURRENCY * 4;
        assert_ne!(custom, DEFAULT_FETCH_CONCURRENCY);
        let executor = cold_executor(
            &store,
            &[],
            None,
            ExecutorSettings {
                fetch_concurrency: custom,
                ..ExecutorSettings::default()
            },
        )
        .expect("build executor")
        .executor;
        assert_eq!(executor.config().engine.fetch_concurrency, custom);
        let executor = cold_executor(
            &store,
            &[],
            None,
            ExecutorSettings {
                fetch_concurrency: 0,
                ..ExecutorSettings::default()
            },
        )
        .expect("build executor")
        .executor;
        assert_eq!(
            executor.config().engine.fetch_concurrency,
            1,
            "a zero is clamped to one partition, never a zero-partition plan"
        );
    }

    /// The byte-minimal policy with no explicit request cost must reach
    /// `EngineConfig::logs_request_cost_bytes` as the engine's own compiled-in
    /// default, not some literal the bench keeps in sync by hand. Asserting the
    /// constant, not a number, means a change to
    /// `DEFAULT_LOG_REQUEST_COST_BYTES` cannot silently desynchronise the bench
    /// from the engine. (`ExecutorSettings::default()` is cost-based and
    /// resolves to the reference profile's time term instead; see
    /// `default_executor_settings_route_the_way_their_policy_says`.)
    #[test]
    fn cold_executor_byte_minimal_uses_the_engine_default_request_cost() {
        let store = empty_store();
        let executor = cold_executor(&store, &[], None, byte_minimal_settings())
            .expect("build executor")
            .executor;
        assert_eq!(
            executor.config().engine.logs_request_cost_bytes,
            DEFAULT_LOG_REQUEST_COST_BYTES
        );
    }

    /// Executor settings pinned to the byte-leaning routing the bench had
    /// before the fetch policy was reachable: every object above 512 KiB is
    /// range-read per block, at the engine's compiled-in request cost.
    fn byte_minimal_settings() -> ExecutorSettings {
        ExecutorSettings {
            logs_fetch_policy: LogsFetchPolicy::ByteMinimal,
            logs_request_cost_bytes: DEFAULT_LOG_REQUEST_COST_BYTES,
            logs_block_range_threshold: DEFAULT_LOG_WHOLE_OBJECT_THRESHOLD,
            logs_projection_break_even_bytes: None,
            ..ExecutorSettings::default()
        }
    }

    /// `--logs-request-cost-bytes` must land on
    /// `EngineConfig::logs_request_cost_bytes`, not stop at a parsed field.
    /// Dropping the `logs_request_cost_bytes` line from `cold_executor`'s
    /// `EngineConfig` (leaving it at `EngineConfig::default()`) makes the config
    /// read back `DEFAULT_LOG_REQUEST_COST_BYTES` and fail this exact-value
    /// assertion.
    #[test]
    fn cold_executor_threads_logs_request_cost_override() {
        let store = empty_store();
        let custom = DEFAULT_LOG_REQUEST_COST_BYTES * 3 + 7;
        assert_ne!(custom, DEFAULT_LOG_REQUEST_COST_BYTES);
        let executor = cold_executor(
            &store,
            &[],
            None,
            ExecutorSettings {
                logs_request_cost_bytes: custom,
                ..ExecutorSettings::default()
            },
        )
        .expect("build executor")
        .executor;
        assert_eq!(executor.config().engine.logs_request_cost_bytes, custom);
    }

    /// A one-object, cache-wired fixture measured twice. Accounting is recorded
    /// for BOTH runs, not only the cold one (issue #767): the array is length 2,
    /// the cold run pays the object-store traffic, and the warm run serves from
    /// cache instead of refetching -- the "does the second execution drop to
    /// plan reads only" answer the warm run exists to give.
    ///
    /// The exact figures the fixture produces (pinned below, never `> 0`): the
    /// single RLOG object plus the catalog resolve are 3 store GETs on the cold
    /// run (`l/HEAD` pointer, the commit record, the data object). This
    /// fixture's one segment is inside the carry budget (issue #835), so the
    /// plan phase's whole-object read is handed to the scan rather than
    /// re-read, and the cache has no within-run second read of the data object
    /// to absorb: the cold run's hit is the catalog's, not the scan's. On the
    /// warm run the data object and the resolve are cache-served, the `l/HEAD`
    /// NotFound included (ADR-2509 decision 3), so store GETs fall to 0 and
    /// cache hits rise from 1 to 4 (that HEAD lookup counts as a hit), with no
    /// store bytes transferred. What the cache does absorb within a run is a segment
    /// the carry budget does not cover, which needs more segments than this
    /// fixture has (see `cache_flag_cuts_store_gets_within_a_run`).
    ///
    /// Red against the `run == 0` guard: moving the `per_run_accounting.push`
    /// back under `if run == 0` leaves the array length 1 with the warm entry
    /// absent, so the `acc.len() == 2` and every `acc[1]` assertion fail.
    #[tokio::test]
    async fn per_run_accounting_records_warm_run_not_only_cold() {
        let store = empty_store();
        let tenant = TenantId::new("perrun-tenant");
        write_shard_objects(&store, &tenant, 0, 1).await;
        let window = TimeRange {
            start_ns: 0,
            end_ns: NOW_NS,
        };
        let (measured, skipped, failed) = measure_corpus(
            &store,
            tenant.hash(),
            &[entry(
                "q",
                "SELECT body FROM logs WHERE has_word(body, 'timeout')",
            )],
            &[],
            2,
            window,
            NOW_NS,
            64 << 20,
            Duration::from_secs(30),
            false,
            None,
            ExecutorSettings::default(),
            false,
            None,
        )
        .await
        .expect("run");
        assert!(skipped.is_empty() && failed.is_empty());
        let acc = measured[0]
            .per_run_accounting
            .as_ref()
            .expect("an in-process lane records per-run accounting");
        assert_eq!(
            acc.len(),
            2,
            "one accounting entry per run; the run==0 guard leaves length 1"
        );

        // Cold run: the one object plus the catalog resolve.
        assert_eq!(
            acc[0].object_store_get_requests, 3,
            "cold run's store GETs: l/HEAD + commit record + the data object"
        );
        assert_eq!(
            acc[0].cache_hits, 0,
            "cold run's cache hits: none. The one pooled hit this fixture used \
             to count was the resolve's include walk re-reading the commit \
             record the same resolve had just fetched (#2752 reads each \
             record once); the carried plan read leaves the scan nothing to \
             look up"
        );
        assert_eq!(acc[0].cache_misses, 3, "cold run's fetcher-cache misses");
        // 846 = the 836 of RLOG v4 plus the v5 BLOOM covered-column list: a
        // 4-byte count, one 1-byte id per covered column and the 4-byte crc32c
        // over them. This object covers exactly the two fixed string columns
        // (severity_text and body, which the writer always lists); a fixture
        // with dynamic string columns carries one more id per such column.
        // 851 = that 846 plus 5 from the observed_ts column reference
        // (#2140): BLOCKS loses 1 byte (a 1-byte tag-11 page in place of a
        // 2-byte constant page) and the zstd-compressed PAGE_DIR goes from 86
        // to 92 bytes at the same 100 uncompressed: its ts and observed_ts
        // page entries, identical down to their crc32c before, now differ.
        // 852 = that 851 plus 1 from the section order of the ADR-0699
        // amendment of 2026-10-24: every section's bytes are unchanged and
        // only the footer's offsets move, which encode one byte longer.
        assert_eq!(acc[0].object_store_bytes, 852, "cold run's store bytes");

        // Warm run: served from cache, and the never-folded tenant's NotFound
        // l/HEAD stays cached too (ADR-2509 decision 3), so no store GET.
        // Real monotonic clock: these two hold only while the warm run starts
        // within `head_cache_ttl` (30 s) of the cold run's HEAD read.
        assert_eq!(
            acc[1].object_store_get_requests, 0,
            "warm run's store GETs fall from 3 to 0 (all cache-served)"
        );
        assert_eq!(
            acc[1].cache_hits, 3,
            "warm run's cache hits rise from 0 to 3: the commit record (read \
             once per resolve), the cached l/HEAD NotFound and the data object"
        );
        assert_eq!(
            acc[1].object_store_bytes, 0,
            "warm run transfers no store bytes"
        );

        // The cold figures still live in `scan`, equal to index 0, so a
        // report reader that only knows `scan` is unaffected.
        let scan = measured[0].scan.as_ref().expect("cold scan diagnostics");
        assert_eq!(
            scan.object_store_get_requests,
            acc[0].object_store_get_requests
        );
        assert_eq!(scan.cache_hits, acc[0].cache_hits);
    }

    /// The report carries the logs scan's `segments_pruned_by_stats` for each
    /// statement (ADR-2121 D1). Five one-record objects hold `duration_ms`
    /// 0, 400, 800, 1200 and 1600, each commit record stamped with its exact
    /// statistics, so `duration_ms = 1600` skips the other four before any
    /// fetch and a predicate-free statement skips none. A report written
    /// before the field existed still parses, with the figure `0`.
    ///
    /// Flipped assertion: filling the cold run's `segments_pruned_by_stats`
    /// with `0` instead of `outcome.stats.segments_pruned_by_stats` fails the
    /// first entry's `4`.
    #[tokio::test]
    async fn scan_diagnostics_report_segments_pruned_by_stats() {
        let store = empty_store();
        let tenant = TenantId::new("stats-prune-tenant");
        let records = build_records(5, 0);
        write_records_as_objects_with(&store, &tenant, 0, &records, true).await;
        let (measured, skipped, failed) = measure_corpus(
            &store,
            tenant.hash(),
            &[
                entry(
                    "selective",
                    "SELECT body FROM logs WHERE duration_ms = 1600",
                ),
                entry("all", "SELECT body FROM logs"),
            ],
            &[DeclaredColumn::new("duration_ms", DeclaredType::I64)],
            1,
            TimeRange {
                start_ns: 0,
                end_ns: NOW_NS,
            },
            NOW_NS,
            0,
            Duration::from_secs(30),
            false,
            None,
            ExecutorSettings::default(),
            false,
            None,
        )
        .await
        .expect("run");
        assert!(skipped.is_empty() && failed.is_empty());
        let scan = |i: usize| {
            measured[i]
                .scan
                .as_ref()
                .expect("in-process scan diagnostics")
        };
        assert_eq!(measured[0].rows_returned, 1, "one record has duration 1600");
        assert_eq!(scan(0).segments, 5);
        assert_eq!(
            scan(0).segments_pruned_by_stats,
            4,
            "the four objects whose stamps exclude 1600 are skipped"
        );
        assert_eq!(measured[1].rows_returned, 5);
        assert_eq!(
            scan(1).segments_pruned_by_stats,
            0,
            "a statement with no declared-column predicate skips nothing"
        );

        let mut legacy = serde_json::to_value(scan(0)).expect("serialize");
        assert_eq!(legacy["segments_pruned_by_stats"], 4);
        legacy
            .as_object_mut()
            .expect("object")
            .remove("segments_pruned_by_stats");
        let old: ScanDiagnostics = serde_json::from_value(legacy).expect("legacy report parses");
        assert_eq!(old.segments_pruned_by_stats, 0);
    }

    /// The report carries the logs scan's `contains_cells_tested` and
    /// `str_cells_validated` for each statement. Five one-record objects hold
    /// a declared `Str` column `attr_0` with `v0` through `v4`, one plain cell
    /// per block, so the pushed `Contains` arm tests five cells and keeps one
    /// row, and the columnar build reads only that row's cell as text. A
    /// predicate-free statement tests and validates none. A report written
    /// before the fields existed still parses, with both figures `0`.
    ///
    /// Flipped assertion: filling the cold run's `contains_cells_tested` or
    /// `str_cells_validated` with `0` fails the first entry's `5` or `1`.
    #[tokio::test]
    async fn scan_diagnostics_report_contains_counters() {
        let store = empty_store();
        let tenant = TenantId::new("contains-counter-tenant");
        let records = build_records(5, 1);
        write_records_as_objects_with(&store, &tenant, 0, &records, true).await;
        let (measured, skipped, failed) = measure_corpus(
            &store,
            tenant.hash(),
            &[
                entry("like", "SELECT body FROM logs WHERE attr_0 LIKE '%v3%'"),
                entry("all", "SELECT body FROM logs"),
            ],
            &[DeclaredColumn::new("attr_0", DeclaredType::Str)],
            1,
            TimeRange {
                start_ns: 0,
                end_ns: NOW_NS,
            },
            NOW_NS,
            0,
            Duration::from_secs(30),
            false,
            None,
            ExecutorSettings::default(),
            false,
            None,
        )
        .await
        .expect("run");
        assert!(skipped.is_empty() && failed.is_empty());
        let scan = |i: usize| {
            measured[i]
                .scan
                .as_ref()
                .expect("in-process scan diagnostics")
        };
        assert_eq!(measured[0].rows_returned, 1, "only record 3 holds v3");
        assert_eq!(
            scan(0).contains_cells_tested,
            5,
            "one attr_0 cell per object, each tested once"
        );
        assert_eq!(
            scan(0).str_cells_validated,
            1,
            "only the surviving row's attr_0 cell is read as text"
        );
        assert_eq!(measured[1].rows_returned, 5);
        assert_eq!(scan(1).contains_cells_tested, 0);
        assert_eq!(scan(1).str_cells_validated, 0);

        let mut legacy = serde_json::to_value(scan(0)).expect("serialize");
        assert_eq!(legacy["contains_cells_tested"], 5);
        assert_eq!(legacy["str_cells_validated"], 1);
        let fields = legacy.as_object_mut().expect("object");
        fields.remove("contains_cells_tested");
        fields.remove("str_cells_validated");
        let old: ScanDiagnostics = serde_json::from_value(legacy).expect("legacy report parses");
        assert_eq!(old.contains_cells_tested, 0);
        assert_eq!(old.str_cells_validated, 0);
    }

    // ---- Probe misses in the per-run accounting (#883) ---------------------

    /// The suffix-probe length that just fails to reach SKIP_IDX in `object`: it
    /// starts exactly at SKIP_IDX's end, so it covers the footer (no footer
    /// chase) and every tail section the writer emits after SKIP_IDX (PAGE_DIR
    /// on a version-4 object), leaving SKIP_IDX -- the one section a read has to
    /// locate blocks through -- as the only thing outside the window. Stands in
    /// for an under-sized probe derivation on an object whose trailer exceeds it.
    fn suffix_just_past_skip_idx(object: &[u8]) -> u64 {
        let total = object.len() as u64;
        let footer = ravel_logseg::footer::open(object).expect("footer");
        let skip = *footer
            .section(ravel_logseg::footer::kind::SKIP_IDX)
            .expect("SKIP_IDX");
        let suffix = total - (skip.offset + skip.len);
        assert!(
            suffix < total - skip.offset,
            "the probe must not reach SKIP_IDX's start"
        );
        suffix
    }

    /// The `has_word` statement the probe-miss tests and
    /// `cache_flag_cuts_store_gets_within_a_run` measure. Its `LIKE` arm on the
    /// declared `Str` column `service.name` ([`probe_miss_declared`]) pushes as
    /// a `Contains` content arm, which no tail section decides, so
    /// `plan_segment` falls back to a whole-object plan read and hands no
    /// footer forward, and a scan open that is not served by the plan phase's
    /// carried whole object (issue #835) probes the object a second time on
    /// its own. That is what makes both phases counted, which is the split the
    /// two `probe_misses_*` fields exist to show. A `has_word` statement whose
    /// other arms are tail-decided (an attribute equality, a numeric range)
    /// would instead plan from tail sections above the bound (ADR-5009
    /// decision 1 and its 2026-12-13 amendment;
    /// `probe_miss_sql_takes_the_whole_object_plan_fallback`). Every fixture
    /// object carries the resource `service.name = api`, so the arm matches
    /// every row.
    const PROBE_MISS_SQL: &str = "SELECT body FROM logs WHERE has_word(body, 'timeout') \
                                  AND \"service.name\" LIKE '%api%'";

    /// The declared columns every [`PROBE_MISS_SQL`] run uses: `LIKE` pushes
    /// as a `Contains` arm only on a declared `Str` column.
    fn probe_miss_declared() -> Vec<DeclaredColumn> {
        vec![DeclaredColumn::new("service.name", DeclaredType::Str)]
    }

    /// [`PROBE_MISS_SQL`]'s predicate run through the logs pushdown and the
    /// plan's route decision (`LogQuery::plan_from_tail_sections`): the
    /// `Contains` arm keeps it on the whole-object plan fallback, where
    /// `has_word` beside an attribute equality or a numeric range plans from
    /// tail sections.
    fn assert_probe_miss_sql_takes_the_whole_object_plan_fallback() {
        use datafusion::prelude::{Expr, col, ident, lit};
        let mut declared = probe_miss_declared();
        declared.push(DeclaredColumn::new("duration_ms", DeclaredType::I64));
        let fetch_query = |filters: &[Expr]| {
            let pushdown = ravel_sql::extract_logs(filters, &declared);
            let mut query = ravel_query::LogQuery::new(0, NOW_NS);
            for c in pushdown.content {
                query = query.with_content(c);
            }
            for p in pushdown.prune {
                query = query.with_prune(p);
            }
            query
        };
        let has_word_arm = ravel_sql::has_word_udf().call(vec![col("body"), lit("timeout")]);
        let like_arm = ident("service.name").like(lit("%api%"));
        let attrs_arm =
            datafusion::functions::core::expr_fn::get_field(col("attrs"), "service.name")
                .eq(lit("api"));
        let range_arm = ident("duration_ms").gt_eq(lit(0_i64));
        for (other, name) in [
            (attrs_arm, "attribute equality"),
            (range_arm, "numeric range"),
        ] {
            assert!(
                fetch_query(&[has_word_arm.clone(), other]).plan_from_tail_sections(),
                "has_word beside a {name} plans from tail sections, so it cannot \
                 carry the whole-object fallback"
            );
        }
        let pushdown = ravel_sql::extract_logs(std::slice::from_ref(&like_arm), &declared);
        assert!(
            matches!(
                pushdown.content.as_slice(),
                [ravel_logseg::Predicate::Contains { .. }]
            ),
            "the LIKE arm must push as one Contains arm; got {:?}",
            pushdown.content
        );
        assert!(
            !fetch_query(&[has_word_arm, like_arm]).plan_from_tail_sections(),
            "the Contains arm must keep the statement on the whole-object plan fallback"
        );
    }

    #[test]
    fn probe_miss_sql_takes_the_whole_object_plan_fallback() {
        assert!(
            PROBE_MISS_SQL.contains("has_word(body, 'timeout')")
                && PROBE_MISS_SQL.contains("AND \"service.name\" LIKE '%api%'"),
            "the route check below is stated for this predicate"
        );
        assert_probe_miss_sql_takes_the_whole_object_plan_fallback();
    }

    /// The segment count the probe-miss and phase-split fixtures write: one more
    /// than the carry budget, so exactly one segment's scan open is served from
    /// the plan phase's carried whole object and exactly one pays its own probe
    /// and its own data read. A one-object fixture would have its only segment
    /// carried and report a scan phase of all zeros.
    const PROBE_MISS_OBJECTS: usize = CARRY_BUDGET + 1;

    /// Every scan-side expectation in those fixtures is
    /// `PROBE_MISS_OBJECTS - CARRY_BUDGET`, so a fixture shrunk to the budget
    /// would expect zero, never reach the scan phase, and pass while measuring
    /// nothing. Refused at compile time rather than at review time.
    const _: () = assert!(PROBE_MISS_OBJECTS > CARRY_BUDGET);

    /// The executor settings the probe-miss and phase-split fixtures measure
    /// under. `logs_block_range_threshold: 0` disables the whole-object
    /// crossover so the reads go through the ranged probe-then-fetch path, the
    /// only path that probes at all; `fetch_concurrency` pins both the partition
    /// count and the carry budget to [`CARRY_BUDGET`].
    fn probe_miss_settings(suffix: u64) -> ExecutorSettings {
        ExecutorSettings {
            logs_block_range_threshold: 0,
            logs_projection_break_even_bytes: None,
            logs_suffix_len: Some(suffix),
            fetch_concurrency: CARRY_BUDGET,
            ..ExecutorSettings::default()
        }
    }

    /// A trailer that EXCEEDS the probe is reported in the per-run accounting,
    /// per phase, on every run.
    ///
    /// The fixture is [`PROBE_MISS_OBJECTS`] equal-size RLOG objects read
    /// through the ranged path (`logs_block_range_threshold: 0`, the
    /// whole-object crossover disabled -- at the default threshold these
    /// objects are read whole in one GET each and never probe at all, so none
    /// of the miss-counting sites is reached and the test would be vacuous).
    /// The probe is pinned to start at SKIP_IDX's end, so each read that has to
    /// locate blocks through SKIP_IDX misses exactly one tail section.
    ///
    /// The two phases are counted separately, and the counts differ, which is
    /// the point of splitting them. Every segment pays a plan-phase read
    /// (`plan_segment`'s whole-object fallback), so the plan phase misses once
    /// per object. Only the segments the carry budget does not cover pay a
    /// scan-phase read: since issue #835 the plan phase hands its bytes to the
    /// scan for the first [`CARRY_BUDGET`] segments whose plan completes, and
    /// that open short-circuits before any probe. So the scan phase misses once
    /// for the one surplus segment, not once per object.
    ///
    /// Both runs report the same figures even though the warm run's store GETs
    /// fall: a miss is measured against the probe WINDOW, not against what the
    /// read cache happened to hold.
    ///
    /// Prove-the-test: pinned exact values, never `> 0`. Demonstrated failing
    /// during development by deleting the
    /// `self.probe_misses.record(phase, stats.probe_misses)` line from
    /// `LogSegmentFetcher::record_probe_misses` in `ravel-query` (reads 0
    /// against the expected count), and by deleting `stats.probe_misses += 1`
    /// from `fetch_object_v4`'s tail-section loop, the counting site this
    /// version-4 fixture actually reaches (same result, from the other end of
    /// the plumbing). Deleting the version-3 site in `fetch_object_with_footer`
    /// instead leaves it green, which is what says the fixture is version 4.
    /// Dropping the `carried_seen < budget` bound from `compute_plan_counts` in
    /// `ravel_sql::logs_scan` carries every segment, so the scan-phase count
    /// reads 0 against the expected 1: that is what says the surplus segment,
    /// not the fixture's size alone, is what reaches the scan-phase site.
    #[tokio::test]
    async fn probe_misses_reach_per_run_accounting_when_the_trailer_exceeds_the_probe() {
        let store = empty_store();
        let tenant = TenantId::new("probe-miss-tenant");
        let objects = write_matching_objects(&store, &tenant, 0, PROBE_MISS_OBJECTS).await;
        let suffix = suffix_just_past_skip_idx(&objects[0]);
        let window = TimeRange {
            start_ns: 0,
            end_ns: NOW_NS,
        };
        let (measured, skipped, failed) = measure_corpus(
            &store,
            tenant.hash(),
            &[entry("q", PROBE_MISS_SQL)],
            &probe_miss_declared(),
            2,
            window,
            NOW_NS,
            64 << 20,
            Duration::from_secs(30),
            false,
            None,
            probe_miss_settings(suffix),
            false,
            None,
        )
        .await
        .expect("run");
        assert!(skipped.is_empty() && failed.is_empty());
        let acc = measured[0]
            .per_run_accounting
            .as_ref()
            .expect("an in-process lane records per-run accounting");
        assert_eq!(acc.len(), 2, "one accounting entry per run");

        // One plan-phase read per object; one scan-phase read for the segment
        // the carry budget does not cover.
        let plan_misses = PROBE_MISS_OBJECTS as u64;
        let scan_misses = (PROBE_MISS_OBJECTS - CARRY_BUDGET) as u64;
        assert_eq!(
            acc[0].probe_misses_plan, plan_misses,
            "cold run: every object's plan-phase read missed SKIP_IDX exactly once"
        );
        assert_eq!(
            acc[0].probe_misses_scan, scan_misses,
            "cold run: only the uncarried segment took a scan-phase read, and it \
             missed SKIP_IDX exactly once"
        );
        assert_eq!(
            acc[1].probe_misses_plan, plan_misses,
            "warm run: the same window misses the same section"
        );
        assert_eq!(
            acc[1].probe_misses_scan, scan_misses,
            "warm run: a miss is a property of the probe window, not of the cache"
        );
        assert_ne!(
            plan_misses, scan_misses,
            "the fixture must separate the phases: equal counts would pass a \
             plumbing that reported one figure under both names"
        );

        // What a measurement pass actually reads: the figure has to be in the
        // report JSON, per statement per run, not only in the in-memory struct.
        let v: serde_json::Value = serde_json::to_value(&measured[0]).expect("serialize entry");
        let per_run = v["per_run_accounting"]
            .as_array()
            .expect("per_run_accounting is a JSON array");
        assert_eq!(per_run[0]["probe_misses_plan"], plan_misses);
        assert_eq!(per_run[0]["probe_misses_scan"], scan_misses);
        assert_eq!(per_run[1]["probe_misses_plan"], plan_misses);
        assert_eq!(per_run[1]["probe_misses_scan"], scan_misses);
        // No late materialization on this statement: the fetch phase probed
        // nothing (issue #797).
        assert_eq!(per_run[0]["probe_misses_fetch"], 0);
        assert_eq!(per_run[1]["probe_misses_fetch"], 0);
    }

    /// A trailer that FITS inside the derived probe reports exactly zero, on
    /// both phases and both runs.
    ///
    /// Same fixture and same ranged path as the exceeding case,
    /// [`PROBE_MISS_OBJECTS`] equal-size objects at a carry budget of
    /// [`CARRY_BUDGET`], with the probe left at the per-object derivation:
    /// these objects are far below `LOG_SUFFIX_FLOOR_BYTES`, so the derived
    /// window is the whole object and covers every tail section. Paired with
    /// the exceeding case so a plumbing change that reported a constant zero
    /// could not pass both.
    ///
    /// The fixture has to exceed the carry budget for the SCAN half of this
    /// test to mean anything. With one object the plan's bytes are carried
    /// into the scan, the scan opens nothing, and `probe_misses_scan` is zero
    /// for want of a read rather than because the probe covered the trailer:
    /// no production change could falsify it. The surplus segment restores a
    /// real scan-phase read.
    ///
    /// Prove-the-test: pinned to 0, never `>= 0`. Making `probe_window_covers`
    /// in `ravel-query` return `false` unconditionally fails the plan
    /// assertion at 2 (SKIP_IDX and PAGE_DIR) against the expected 0; suppress
    /// that assertion and the scan assertion fails the same way, which is what
    /// the one-object fixture could not do.
    #[tokio::test]
    async fn probe_misses_are_zero_when_the_derived_probe_covers_the_trailer() {
        let store = empty_store();
        let tenant = TenantId::new("probe-fit-tenant");
        let objects = write_matching_objects(&store, &tenant, 0, PROBE_MISS_OBJECTS).await;
        let total = objects[0].len() as u64;
        assert!(
            ravel_query::derive_suffix_len(total) >= total,
            "fixture precondition: the derived probe ({} B) must cover the whole \
             object ({total} B), or this test would be measuring a miss",
            ravel_query::derive_suffix_len(total)
        );
        let window = TimeRange {
            start_ns: 0,
            end_ns: NOW_NS,
        };
        let (measured, skipped, failed) = measure_corpus(
            &store,
            tenant.hash(),
            &[entry("q", PROBE_MISS_SQL)],
            &probe_miss_declared(),
            2,
            window,
            NOW_NS,
            64 << 20,
            Duration::from_secs(30),
            false,
            None,
            ExecutorSettings {
                logs_block_range_threshold: 0,
                logs_projection_break_even_bytes: None,
                logs_suffix_len: None,
                fetch_concurrency: CARRY_BUDGET,
                ..ExecutorSettings::default()
            },
            false,
            None,
        )
        .await
        .expect("run");
        assert!(skipped.is_empty() && failed.is_empty());
        let acc = measured[0]
            .per_run_accounting
            .as_ref()
            .expect("an in-process lane records per-run accounting");
        assert_eq!(acc.len(), 2, "one accounting entry per run");
        for (run, entry) in acc.iter().enumerate() {
            assert_eq!(
                entry.probe_misses_plan, 0,
                "run {run}: the derived probe covered every plan-phase tail section"
            );
            assert_eq!(
                entry.probe_misses_scan, 0,
                "run {run}: the derived probe covered every scan-phase tail section"
            );
        }
    }

    // ---- Fetch amplification (#913) ---------------------------------------

    /// The per-phase WIRE bytes, the STORED decoded page bytes, and the
    /// amplification they form reach `per_run_accounting` and the report JSON,
    /// on every run.
    ///
    /// Same fixture and same ranged path as the probe-miss tests above (at the
    /// default threshold each object is read whole in one GET, which is a real
    /// but uninteresting amplification shape and would exercise none of the
    /// per-phase split), and with the read cache OFF. With a cache, this
    /// statement's plan-phase whole-object fallback admits `(0, object_size)`
    /// and the scan that follows is served entirely from it, so the scan phase
    /// correctly reports zero wire bytes and the numerator this test is about
    /// is never exercised.
    ///
    /// The fixture needs [`PROBE_MISS_OBJECTS`] objects against a carry budget
    /// of [`CARRY_BUDGET`] for the same reason (issue #835): the carried
    /// segments' scan opens are served from the plan phase's bytes and are
    /// charged to `bytes_reused`, so a fixture with no surplus segment reports
    /// a zero scan phase and a zero numerator, cache or no cache.
    ///
    /// What is pinned exactly:
    ///
    /// - Every `QueryPhase` appears exactly once, in `QueryPhase::ALL` order,
    ///   in the struct AND in the serialized report.
    /// - The phases plus `wire_bytes_unattributed` equal `object_store_bytes`
    ///   exactly, and the attributed part never exceeds it. A call site that
    ///   recorded a GET into two phases would push the attributed sum above the
    ///   pooled total and clamp the unattributed residual to zero, which the
    ///   second assertion catches.
    /// - `fetch_amplification` is exactly the scan-phase wire bytes over the
    ///   stored decoded page bytes, from the two fields beside it; with no
    ///   late materialization the phase-2 share of the decode is zero.
    ///
    /// The byte totals themselves are not pinned to literals here: they are a
    /// property of the generated corpus, not of this plumbing, and
    /// `tests/log_page_dir_fetch.rs` pins the exact numerator, denominator and
    /// ratio on a fixture whose page geometry is known.
    ///
    /// Prove-the-test: demonstrated failing during development by charging the
    /// version-4 chunk ranges to `phases.metadata` instead of `phases.blocks`
    /// in `fetch_object_v4` (the scan phase reads 0 and the amplification with
    /// it), and by dropping the `self.wire_bytes.record(...)` line from
    /// `BlockRangeFetcher::store_get` (the phase sum falls below
    /// `object_store_bytes` and the residual absorbs it).
    #[tokio::test]
    async fn wire_bytes_and_amplification_reach_per_run_accounting() {
        let store = empty_store();
        let tenant = TenantId::new("amplification-tenant");
        let objects = write_matching_objects(&store, &tenant, 0, PROBE_MISS_OBJECTS).await;
        let suffix = suffix_just_past_skip_idx(&objects[0]);
        let window = TimeRange {
            start_ns: 0,
            end_ns: NOW_NS,
        };
        let (measured, skipped, failed) = measure_corpus(
            &store,
            tenant.hash(),
            &[entry("q", PROBE_MISS_SQL)],
            &probe_miss_declared(),
            2,
            window,
            NOW_NS,
            0,
            Duration::from_secs(30),
            false,
            None,
            probe_miss_settings(suffix),
            false,
            None,
        )
        .await
        .expect("run");
        assert!(skipped.is_empty() && failed.is_empty());
        let acc = measured[0]
            .per_run_accounting
            .as_ref()
            .expect("an in-process lane records per-run accounting");
        assert_eq!(acc.len(), 2, "one accounting entry per run");

        let names: Vec<&str> = QueryPhase::ALL.iter().map(|p| p.name()).collect();
        for (run, entry) in acc.iter().enumerate() {
            let phases: Vec<&str> = entry
                .wire_bytes_by_phase
                .iter()
                .map(|p| p.phase.as_str())
                .collect();
            assert_eq!(
                phases, names,
                "run {run}: every phase exactly once, in QueryPhase::ALL order"
            );

            let attributed: u64 = entry.wire_bytes_by_phase.iter().map(|p| p.wire_bytes).sum();
            assert!(
                attributed <= entry.object_store_bytes,
                "run {run}: attributed wire bytes {attributed} exceed the pooled \
                 {}, so a GET was charged twice",
                entry.object_store_bytes
            );
            assert_eq!(
                attributed + entry.wire_bytes_unattributed,
                entry.object_store_bytes,
                "run {run}: the phases plus the residual are the pooled total"
            );
            assert_eq!(
                entry.page_stored_bytes_decoded_fetch, 0,
                "run {run}: a one-column projection does not late materialize"
            );
            assert_eq!(
                entry.fetch_amplification,
                amplification(
                    entry.wire_bytes_by_phase[QueryPhase::Scan.index()].wire_bytes,
                    entry.page_stored_bytes_decoded,
                ),
                "run {run}: the ratio is the two fields beside it, not a third figure"
            );
        }

        // Cold run: this statement reads pages, and the split is not degenerate.
        let cold = &acc[0];
        assert!(
            cold.page_stored_bytes_decoded > 0,
            "the statement projects `body` and decodes its pages"
        );
        assert_eq!(
            cold.wire_bytes_by_phase[QueryPhase::Resolve.index()].wire_bytes,
            0,
            "the RLOG read path issues no resolve request"
        );
        assert!(
            cold.wire_bytes_by_phase[QueryPhase::Scan.index()].wire_bytes > 0,
            "a data read moved BLOCKS-section bytes"
        );
        assert!(
            cold.wire_bytes_by_phase[QueryPhase::Plan.index()].wire_bytes > 0,
            "this statement is not skip-decidable, so it pays a planning read"
        );
        assert!(
            cold.fetch_amplification > 0.0,
            "a run that decoded pages has a ratio"
        );

        // What a measurement pass actually reads: the figures have to be in the
        // report JSON, once per phase per run.
        let v: serde_json::Value = serde_json::to_value(&measured[0]).expect("serialize entry");
        let per_run = v["per_run_accounting"]
            .as_array()
            .expect("per_run_accounting is a JSON array");
        for run in 0..2 {
            let by_phase = per_run[run]["wire_bytes_by_phase"]
                .as_array()
                .expect("wire_bytes_by_phase is a JSON array");
            assert_eq!(
                by_phase.len(),
                QueryPhase::ALL.len(),
                "run {run}: every phase, no phase twice"
            );
            let serialized: Vec<&str> = by_phase
                .iter()
                .map(|p| p["phase"].as_str().expect("phase name"))
                .collect();
            assert_eq!(serialized, names, "run {run}: JSON phase names and order");
            assert_eq!(
                per_run[run]["page_stored_bytes_decoded"], acc[run].page_stored_bytes_decoded,
                "run {run}: the denominator is in the JSON"
            );
        }
    }

    /// A late-materialized statement's `fetch_amplification` is its phase-1
    /// scan's figure alone, bit for bit the figure of the same scan run without
    /// late materialization, and phase 2's bytes are reported as
    /// `fetch_amplification_phase2` over their own denominator.
    ///
    /// Six one-record objects carry twelve declared `Str` attributes, so
    /// `SELECT *` projects 20 columns and `ORDER BY ts LIMIT 2` installs
    /// late materialization (more than 8 columns beyond the sort's `ts`).
    /// Phase 1 decodes `ts` from all six objects; phase 2 fetches the two
    /// winners' rows. `SELECT ts ... ORDER BY ts LIMIT 2` is the same scan with
    /// nothing to fetch, so its ratio is the LM-off figure over the pages both
    /// statements decode. The ranged read path is forced
    /// (`logs_block_range_threshold: 0`) so the scan's wire bytes are its `ts`
    /// ranges, not whole objects.
    ///
    /// Fails against the formula that divided scan wire bytes by every page
    /// both phases decoded: phase 2's pages then dilute the ratio below the
    /// narrow statement's.
    #[tokio::test]
    async fn late_materialized_fetch_amplification_is_the_scan_figure() {
        let store = empty_store();
        let tenant = TenantId::new("late-materialized-amplification");
        let records = build_records(6, 12);
        let objects = write_records_as_objects(&store, &tenant, 0, &records).await;
        let declared: Vec<DeclaredColumn> = (0..12)
            .map(|k| DeclaredColumn::new(format!("attr_{k}"), DeclaredType::Str))
            .collect();
        let (measured, skipped, failed) = measure_corpus(
            &store,
            tenant.hash(),
            &[
                entry("lm", "SELECT * FROM logs ORDER BY ts LIMIT 2"),
                entry("narrow", "SELECT ts FROM logs ORDER BY ts LIMIT 2"),
            ],
            &declared,
            1,
            TimeRange {
                start_ns: 0,
                end_ns: NOW_NS,
            },
            NOW_NS,
            0,
            Duration::from_secs(30),
            false,
            None,
            ExecutorSettings {
                logs_block_range_threshold: 0,
                logs_projection_break_even_bytes: None,
                logs_suffix_len: Some(suffix_just_past_skip_idx(&objects[0])),
                fetch_concurrency: 1,
                ..ExecutorSettings::default()
            },
            false,
            None,
        )
        .await
        .expect("run");
        assert!(skipped.is_empty() && failed.is_empty());
        let cold = |i: usize| {
            measured[i]
                .per_run_accounting
                .as_ref()
                .expect("in-process accounting")[0]
                .clone()
        };
        let (lm, narrow) = (cold(0), cold(1));
        let wire = |acc: &RunAccounting, phase: QueryPhase| {
            acc.wire_bytes_by_phase[phase.index()].wire_bytes
        };

        // The fixture is what the doc says: phase 2 ran and decoded pages, the
        // narrow statement fetched nothing, and both scans moved the same
        // nonzero scan-phase bytes for the same decoded `ts` pages.
        assert!(wire(&lm, QueryPhase::Fetch) > 0, "phase 2 issued GETs");
        assert!(
            lm.page_stored_bytes_decoded_fetch > 0,
            "phase 2 decoded pages"
        );
        assert_eq!(wire(&narrow, QueryPhase::Fetch), 0);
        assert_eq!(narrow.page_stored_bytes_decoded_fetch, 0);
        assert!(
            wire(&lm, QueryPhase::Scan) > 0,
            "the scan moved BLOCKS bytes"
        );
        assert_eq!(wire(&lm, QueryPhase::Scan), wire(&narrow, QueryPhase::Scan));
        assert_eq!(
            lm.page_stored_bytes_decoded - lm.page_stored_bytes_decoded_fetch,
            narrow.page_stored_bytes_decoded,
            "phase 1 decodes exactly the narrow statement's pages"
        );

        assert_eq!(
            lm.fetch_amplification.to_bits(),
            narrow.fetch_amplification.to_bits(),
            "late materialization does not move the scan's ratio: lm {} narrow {}",
            lm.fetch_amplification,
            narrow.fetch_amplification
        );
        assert_ne!(
            lm.fetch_amplification.to_bits(),
            amplification(wire(&lm, QueryPhase::Scan), lm.page_stored_bytes_decoded).to_bits(),
            "phase 2's pages are not in the scan ratio's denominator"
        );
        assert_eq!(
            lm.fetch_amplification_phase2.to_bits(),
            amplification(
                wire(&lm, QueryPhase::Fetch),
                lm.page_stored_bytes_decoded_fetch
            )
            .to_bits()
        );
        assert_eq!(narrow.fetch_amplification_phase2, 0.0);
    }

    /// An older report, written before #913 added these fields, still
    /// deserializes: every new field carries `#[serde(default)]`, as the
    /// `probe_misses_*` pair does.
    #[test]
    fn a_pre_913_run_accounting_still_deserializes() {
        let older = serde_json::json!({
            "object_store_get_requests": 3,
            "object_store_list_requests": 1,
            "object_store_bytes": 836,
            "cache_hits": 0,
            "cache_misses": 2,
            "cache_bytes": 0,
            "probe_misses_plan": 1,
            "probe_misses_scan": 1,
        });
        let acc: RunAccounting = serde_json::from_value(older).expect("older report deserializes");
        assert_eq!(acc.object_store_bytes, 836);
        assert!(acc.wire_bytes_by_phase.is_empty());
        assert_eq!(acc.wire_bytes_unattributed, 0);
        assert_eq!(acc.page_stored_bytes_decoded, 0);
        assert_eq!(acc.fetch_amplification, 0.0);
    }

    // ---- Whole-object scan reads in wire_bytes_by_phase (#2130) ------------

    /// GETs and bytes the store served, split by whether the key is a data
    /// object (it parses as one) or anything else.
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    struct DataSplit {
        data_gets: u64,
        data_bytes: u64,
        other_gets: u64,
        other_bytes: u64,
    }

    /// A pass-through store that tallies every GET into [`DataSplit`], so the
    /// expected per-phase figures come from what the store served rather than
    /// from the accounting the report is built on. A failed GET (a catalog
    /// probe for a pointer that does not exist) still counts as a request, as
    /// it does in `QueryAccounting`.
    struct DataSplitStore {
        inner: Arc<dyn ObjectStoreBackend>,
        split: std::sync::Mutex<DataSplit>,
    }

    impl DataSplitStore {
        fn new(inner: Arc<dyn ObjectStoreBackend>) -> Arc<Self> {
            Arc::new(DataSplitStore {
                inner,
                split: std::sync::Mutex::new(DataSplit::default()),
            })
        }

        fn snapshot(&self) -> DataSplit {
            *self.split.lock().expect("split lock")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStoreBackend for DataSplitStore {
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
            let got = self.inner.get(key, range).await;
            let bytes = got.as_ref().map_or(0, |g| g.data.len() as u64);
            let mut split = self.split.lock().expect("split lock");
            if keys::parse_data_key(key).is_ok() {
                split.data_gets += 1;
                split.data_bytes += bytes;
            } else {
                split.other_gets += 1;
                split.other_bytes += bytes;
            }
            got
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

    /// Objects in the #2130 fixture: twice the partition count its settings
    /// pin, so the whole-segment fast path is taken.
    const WHOLE_OBJECTS: usize = 4;

    /// The q02 shape from #2121 Stage 0: a count over a declared-column
    /// predicate, which the whole-segment fast path serves.
    const WHOLE_OBJECT_SQL: &str = "SELECT count(*) FROM logs WHERE duration_ms <> 0";

    /// Measure [`WHOLE_OBJECT_SQL`] over [`WHOLE_OBJECTS`] one-record objects
    /// through [`measure_corpus`], the core both the tenant and the generated
    /// lanes drive, for two runs. Returns the per-run accounting, the object
    /// bytes written, and the store's GET split across the whole measurement.
    async fn whole_object_fixture_run(cache_bytes: u64) -> (Vec<RunAccounting>, u64, DataSplit) {
        whole_object_fixture_run_with(cache_bytes, None).await
    }

    /// [`whole_object_fixture_run`] with `--cache-bulk-scan-min-bytes` set to
    /// `cache_bulk_scan_min_bytes`.
    async fn whole_object_fixture_run_with(
        cache_bytes: u64,
        cache_bulk_scan_min_bytes: Option<u64>,
    ) -> (Vec<RunAccounting>, u64, DataSplit) {
        let store = DataSplitStore::new(empty_store());
        let dyn_store: Arc<dyn ObjectStoreBackend> = store.clone();
        let tenant = TenantId::new("whole-object-wire-tenant");
        let objects = write_shard_objects(&dyn_store, &tenant, 0, WHOLE_OBJECTS).await;
        let object_bytes: u64 = objects.iter().map(|o| o.len() as u64).sum();
        let before = store.snapshot();
        let (measured, skipped, failed) = measure_corpus(
            &dyn_store,
            tenant.hash(),
            &[entry("q02", WHOLE_OBJECT_SQL)],
            &[DeclaredColumn::new("duration_ms", DeclaredType::I64)],
            2,
            TimeRange {
                start_ns: 0,
                end_ns: NOW_NS,
            },
            NOW_NS,
            cache_bytes,
            Duration::from_secs(30),
            false,
            None,
            ExecutorSettings {
                fetch_concurrency: WHOLE_OBJECTS / 2,
                cache_bulk_scan_min_bytes,
                ..ExecutorSettings::default()
            },
            false,
            None,
        )
        .await
        .expect("run");
        assert!(skipped.is_empty() && failed.is_empty());
        assert_eq!(
            measured[0].rows_returned, 1,
            "one count row, so the statement really executed"
        );
        let after = store.snapshot();
        let split = DataSplit {
            data_gets: after.data_gets - before.data_gets,
            data_bytes: after.data_bytes - before.data_bytes,
            other_gets: after.other_gets - before.other_gets,
            other_bytes: after.other_bytes - before.other_bytes,
        };
        let acc = measured[0]
            .per_run_accounting
            .clone()
            .expect("an in-process lane records per-run accounting");
        (acc, object_bytes, split)
    }

    fn phase_bytes(acc: &RunAccounting, phase: QueryPhase) -> u64 {
        acc.wire_bytes_by_phase[phase.index()].wire_bytes
    }

    fn phase_gets(acc: &RunAccounting, phase: QueryPhase) -> u64 {
        acc.wire_bytes_by_phase[phase.index()].get_requests
    }

    /// Issue #2130: a statement that reads every object whole reports those
    /// reads under `scan` in `wire_bytes_by_phase`, and
    /// `wire_bytes_unattributed` holds only the bytes that are not log-object
    /// reads.
    ///
    /// The cold run's split is exact: scan wire bytes are the bytes of the
    /// objects written, scan GETs are one per object, resolve/plan/probe are
    /// zero, and the residual is every byte and GET the store served for a
    /// non-data key (the catalog's commit records and pointers). No cache is
    /// attached, so the second run reads every object again and gets the same
    /// scan figures; the store split covers both runs.
    ///
    /// Fails if the `self.wire_bytes.record(phase, ..)` line in
    /// `LogSegmentFetcher::whole_object_bytes`'s no-cache branch is removed:
    /// scan reads 0, the object bytes move into `wire_bytes_unattributed`, and
    /// the residual no longer equals the non-data bytes. That is the shape
    /// #2121's Stage 0 reported.
    #[tokio::test]
    async fn whole_object_scan_reads_reach_the_scan_phase_in_the_report() {
        let (acc, object_bytes, split) = whole_object_fixture_run(0).await;
        assert_eq!(acc.len(), 2);
        assert_eq!(
            split.data_bytes,
            2 * object_bytes,
            "no cache: each run reads every object once, whole"
        );
        assert_eq!(split.data_gets, 2 * WHOLE_OBJECTS as u64);

        for (run, entry) in acc.iter().enumerate() {
            assert_eq!(
                entry.logs_whole_object_opens, WHOLE_OBJECTS as u64,
                "run {run}: every object took the whole-object route"
            );
            assert_eq!(entry.logs_ranged_opens, 0);
            assert_eq!(
                phase_bytes(entry, QueryPhase::Scan),
                object_bytes,
                "run {run}"
            );
            assert_eq!(
                phase_gets(entry, QueryPhase::Scan),
                WHOLE_OBJECTS as u64,
                "run {run}: one GET per object"
            );
            for phase in [QueryPhase::Resolve, QueryPhase::Plan, QueryPhase::Probe] {
                assert_eq!(phase_bytes(entry, phase), 0, "run {run}: {}", phase.name());
                assert_eq!(phase_gets(entry, phase), 0, "run {run}: {}", phase.name());
            }
            reconcile_run_accounting("q02", run, entry).expect("the run reconciles");
        }

        let unattributed_bytes: u64 = acc.iter().map(|a| a.wire_bytes_unattributed).sum();
        let unattributed_gets: u64 = acc
            .iter()
            .map(|a| a.get_requests_unattributed.expect("a fresh run records it"))
            .sum();
        assert_eq!(
            unattributed_bytes, split.other_bytes,
            "the residual is exactly the non-data bytes"
        );
        assert_eq!(
            unattributed_gets, split.other_gets,
            "the residual GETs are exactly the non-data GETs"
        );
        assert!(
            acc[0].wire_bytes_unattributed > 0,
            "the cold catalog resolve reads commit records, which no phase claims"
        );
    }

    /// With a read cache, the cold run's whole-object misses are scan-phase
    /// wire bytes and the warm run, served from the cache, records zero scan
    /// wire bytes and zero scan GETs. A hit's bytes are `cache_bytes`, never
    /// wire bytes, and are not counted twice.
    ///
    /// Fails if the `self.wire_bytes.record(phase, ..)` line inside
    /// `whole_object_bytes`'s cache fetch closure is removed (the cold scan
    /// reads 0), or if its `ReadOutcome::Hit` arm also charges the served bytes
    /// to the wire counter: the warm run's attributed bytes then exceed its
    /// pooled GET bytes (0) and `reconcile_run_accounting` fails the
    /// measurement before the report is built.
    #[tokio::test]
    async fn warm_cache_run_records_no_scan_wire_bytes() {
        let (acc, object_bytes, split) = whole_object_fixture_run(64 << 20).await;
        assert_eq!(acc.len(), 2);
        assert_eq!(
            split.data_bytes, object_bytes,
            "the store served each object once, to the cold run"
        );
        assert_eq!(split.data_gets, WHOLE_OBJECTS as u64);

        let (cold, warm) = (&acc[0], &acc[1]);
        for (run, entry) in acc.iter().enumerate() {
            assert_eq!(
                entry.logs_whole_object_opens, WHOLE_OBJECTS as u64,
                "run {run}: every object took the whole-object route"
            );
            reconcile_run_accounting("q02", run, entry).expect("the run reconciles");
        }
        assert_eq!(phase_bytes(cold, QueryPhase::Scan), object_bytes);
        assert_eq!(phase_gets(cold, QueryPhase::Scan), WHOLE_OBJECTS as u64);

        assert_eq!(
            phase_bytes(warm, QueryPhase::Scan),
            0,
            "a cache hit moves no wire bytes"
        );
        assert_eq!(phase_gets(warm, QueryPhase::Scan), 0);
        assert!(
            warm.cache_bytes >= object_bytes,
            "the warm run's objects came from the cache"
        );
        let unattributed_bytes = cold.wire_bytes_unattributed + warm.wire_bytes_unattributed;
        assert_eq!(
            unattributed_bytes, split.other_bytes,
            "the residual is exactly the non-data bytes on both runs"
        );
    }

    /// The samples fetcher carries the read cache whenever the run has one,
    /// as `ravel-server` attaches its cache to every fetcher, so with a cache
    /// and `--cache-bulk-scan-min-bytes` unset every run still reports
    /// `read_cache`, under `interactive`, and the provenance stamp is true.
    /// Without a cache no run reports it and the stamp is false.
    ///
    /// FLIP: gating the attachment on the flag as well (a cache and
    /// `cache_bulk_scan_min_bytes.is_some()`) fails the cached half.
    #[tokio::test]
    async fn the_samples_fetcher_takes_the_cache_whenever_one_exists() {
        let (cached, _, _) = whole_object_fixture_run_with(64 << 20, None).await;
        assert_eq!(cached.len(), 2);
        for (run, entry) in cached.iter().enumerate() {
            let cache = entry
                .read_cache
                .as_ref()
                .expect("a cache exists, so the samples fetcher carries it");
            assert_eq!(cache["intent"], "interactive", "run {run}");
        }
        assert!(samples_fetcher_takes_cache(64 << 20));

        let (uncached, _, _) = whole_object_fixture_run_with(0, None).await;
        assert_eq!(uncached.len(), 2);
        for (run, entry) in uncached.iter().enumerate() {
            assert_eq!(
                entry.read_cache, None,
                "run {run}: no cache, the samples fetcher reads uncached"
            );
        }
        assert!(!samples_fetcher_takes_cache(0));
    }

    // ---- Phase reconciliation in the bench itself (#857) -------------------

    /// Measure the #913 fixture and pin the cold run's per-phase WIRE bytes to
    /// EXACT literals, every one of them derived from the section table of the
    /// object the fixture wrote rather than transcribed from a passing run.
    ///
    /// The geometry is known by construction. `logs_block_range_threshold: 0`
    /// disables the whole-object crossover, so the reads go through the ranged
    /// path; `logs_suffix_len: Some(suffix)` pins the probe window to start
    /// exactly at SKIP_IDX's end, so every probe misses SKIP_IDX and chases it;
    /// and `PROBE_MISS_SQL` carries a `Contains` arm no tail section decides,
    /// so `plan_segment` gives up and reads the whole object, handing no footer forward, which is why a
    /// data read that is not served by the plan phase's carried bytes probes
    /// the object again on its own account.
    ///
    /// The fixture is [`PROBE_MISS_OBJECTS`] equal-size objects against a carry
    /// budget of [`CARRY_BUDGET`] (issue #835), so the counts per phase differ:
    /// every segment pays a plan read, and the one surplus segment pays the
    /// scan-side probe and data read that the carried segments do not. That is
    /// what makes each phase a named list of GETs whose lengths the section
    /// table gives:
    ///
    /// - `resolve`: nothing. The RLOG read path issues no resolve request at
    ///   all; the catalog's commit-record GETs are the unattributed residual.
    /// - `plan`: per object, the pinned suffix probe, the SKIP_IDX chase it
    ///   forces, and the whole-object fallback.
    ///   `PROBE_MISS_OBJECTS * (suffix + skip_idx_len + object_len)`.
    /// - `probe`: the uncarried segment's data read pays its own suffix probe
    ///   and nothing else: the plan phase decoded the segment's directories and
    ///   carries them to the open (ADR-2414 decision A1), so the open neither
    ///   chases SKIP_IDX nor reads the STREAM_DIR plus FIELD_DIR front span.
    ///   `surplus * suffix`.
    /// - `scan`: one whole-object GET for that segment's block data.
    ///   `surplus * object_len`.
    ///
    /// The carried segments contribute nothing to `probe` or `scan`: their
    /// subset open short-circuits on the carried bytes and is charged to
    /// `bytes_reused`, never to a phase's wire bytes.
    ///
    /// Prove-the-test: the four `reconcile_rejects_*` tests below perturb one
    /// field of this same measured run and show the reconciler failing on each.
    /// For the carry-dependent half of the split, dropping the
    /// `carried_seen < budget` bound from `compute_plan_counts` in
    /// `ravel_sql::logs_scan` carries every segment: the probe figure then
    /// reads 0 against the expected suffix bytes, and
    /// the scan figure 0 against the expected object length.
    #[tokio::test]
    async fn reconcile_accepts_a_measured_run_with_an_exact_phase_split() {
        let (measured, object_len, suffix, object) = probe_miss_fixture_run().await;
        // Segments whose scan open the carry does not cover: they, and only
        // they, pay the scan-side probe and data read.
        let surplus = (PROBE_MISS_OBJECTS - CARRY_BUDGET) as u64;
        let planned = PROBE_MISS_OBJECTS as u64;
        let footer = ravel_logseg::footer::open(&object).expect("footer");
        let section = |kind: u32| {
            *footer
                .section(kind)
                .unwrap_or_else(|| panic!("section {kind}"))
        };
        let skip_idx_len = section(ravel_logseg::footer::kind::SKIP_IDX).len;

        let acc = measured
            .per_run_accounting
            .as_ref()
            .expect("an in-process lane records per-run accounting");
        let cold = &acc[0];

        // The reconciler passes on a real run, which is the claim the bench
        // wiring makes for every statement of every run of every pass.
        reconcile_run_accounting("q", 0, cold).expect("a measured cold run reconciles");

        let phase = |p: QueryPhase| cold.wire_bytes_by_phase[p.index()].wire_bytes;
        assert_eq!(
            phase(QueryPhase::Resolve),
            0,
            "the RLOG read path issues no resolve request"
        );
        assert_eq!(
            phase(QueryPhase::Plan),
            planned * (suffix + skip_idx_len + object_len),
            "plan: per object, the {suffix}-byte suffix probe, the \
             {skip_idx_len}-byte SKIP_IDX chase, and the {object_len}-byte \
             whole-object fallback, over {planned} objects"
        );
        assert_eq!(
            phase(QueryPhase::Probe),
            surplus * suffix,
            "probe: the {surplus} uncarried segment's data read pays its own \
             {suffix}-byte suffix probe and reads no directory section, \
             since the plan phase's decode is carried to it"
        );
        assert_eq!(
            phase(QueryPhase::Scan),
            surplus * object_len,
            "scan: one whole-object GET for the {surplus} uncarried segment's \
             block data"
        );

        // The residual is the catalog's, and it is the whole of the difference:
        // nothing else in this statement's read path goes unattributed.
        let attributed = planned * (suffix + skip_idx_len + object_len)
            + surplus * suffix
            + surplus * object_len;
        assert_eq!(
            attributed + cold.wire_bytes_unattributed,
            cold.object_store_bytes,
            "the six phases plus the catalog residual are the pooled total"
        );
        assert_eq!(
            cold.object_store_get_bytes, cold.object_store_bytes,
            "this statement issues no LIST that moves bytes, so the GET-only \
             basis and the all-kinds total coincide here"
        );
        assert!(
            cold.wire_bytes_unattributed > 0,
            "the catalog resolve's commit-record GETs are never phase-attributed"
        );

        // The new basis is in the report JSON, per run, not aggregated over
        // runs: a diff pass reads the artifact, not this struct.
        let v = serde_json::to_value(&measured).expect("serialize entry");
        let per_run = v["per_run_accounting"]
            .as_array()
            .expect("per_run_accounting is a JSON array");
        assert_eq!(per_run.len(), 2, "one entry per run");
        for (run, entry) in acc.iter().enumerate() {
            assert_eq!(
                per_run[run]["object_store_get_bytes"], entry.object_store_get_bytes,
                "run {run}: the GET-only basis round-trips"
            );
            reconcile_run_accounting("q", run, entry).expect("every run reconciles");
        }
        assert_ne!(
            acc[0].object_store_get_bytes, acc[1].object_store_get_bytes,
            "the warm run reads less, so the per-run figures are not one \
             aggregate repeated"
        );
    }

    /// The flip that shows the reconciler is not vacuous: drop one phase from
    /// the vector of a run that just passed, and it fails.
    #[tokio::test]
    async fn reconcile_rejects_a_dropped_phase() {
        let (measured, _, _, _) = probe_miss_fixture_run().await;
        let mut cold = measured
            .per_run_accounting
            .as_ref()
            .expect("per-run accounting")[0]
            .clone();
        reconcile_run_accounting("q", 0, &cold).expect("green before the flip");

        cold.wire_bytes_by_phase.remove(QueryPhase::Scan.index());
        let err = reconcile_run_accounting("q", 0, &cold)
            .expect_err("a report missing the scan phase must not reconcile");
        assert!(
            err.contains("every phase exactly once"),
            "the failure names the phase-coverage rule, got: {err}"
        );
    }

    /// The same flip in the other direction: keep all six phases but charge a
    /// phase's GET bytes to a second phase as well, which is what a call site
    /// that recorded into the wrong handle alongside the right one would
    /// produce. The pooled GET total does not move, so the attributed sum rises
    /// above it.
    ///
    /// The bytes double-charged are the PLAN phase's, not the scan's, and the
    /// choice is the point rather than a detail: the detector this test is
    /// about fires on `attributed > pooled`, so a double-charge smaller than
    /// the unattributed residual stays inside the pooled total and is caught by
    /// the residual rule instead, under a different message. The plan phase
    /// reads every object whole and the residual is only the catalog's
    /// commit-record GETs, so the plan phase is larger by construction; the
    /// assertion below states that as a precondition rather than trusting it.
    #[tokio::test]
    async fn reconcile_rejects_a_get_charged_to_two_phases() {
        let (measured, _, _, _) = probe_miss_fixture_run().await;
        let mut cold = measured
            .per_run_accounting
            .as_ref()
            .expect("per-run accounting")[0]
            .clone();
        let plan = cold.wire_bytes_by_phase[QueryPhase::Plan.index()].wire_bytes;
        assert!(
            plan > cold.wire_bytes_unattributed,
            "the double-charged bytes must exceed the unattributed residual, or \
             the attributed sum stays inside the pooled total and the residual \
             rule fires instead; plan={plan} residual={}",
            cold.wire_bytes_unattributed
        );
        cold.wire_bytes_by_phase[QueryPhase::Probe.index()].wire_bytes += plan;

        let err = reconcile_run_accounting("q", 0, &cold)
            .expect_err("a doubly-charged GET must not reconcile");
        assert!(
            err.contains("charged to more than one phase"),
            "the failure names the double-charge, got: {err}"
        );
    }

    /// A ratio the two fields printed beside it do not produce is caught, so
    /// the amplification column cannot drift from its own numerator.
    #[test]
    fn reconcile_rejects_a_ratio_its_own_fields_do_not_produce() {
        let mut acc = synthetic_run_accounting();
        reconcile_run_accounting("q", 0, &acc).expect("the synthetic run reconciles");

        acc.fetch_amplification += 1.0;
        let err = reconcile_run_accounting("q", 0, &acc)
            .expect_err("a ratio that is not scan over decoded must not reconcile");
        assert!(
            err.contains("fetch_amplification"),
            "the failure names the ratio, got: {err}"
        );
    }

    /// The phase-2 ratio is held to its own two fields the same way, and a
    /// phase-2 decoded figure above the statement's is refused rather than
    /// saturated into a scan denominator of zero.
    #[test]
    fn reconcile_rejects_a_phase2_ratio_its_own_fields_do_not_produce() {
        let mut acc = synthetic_run_accounting();
        acc.fetch_amplification_phase2 = 1.0;
        let err = reconcile_run_accounting("q", 0, &acc).expect_err(
            "a phase-2 ratio that is not fetch over phase-2 decoded must not reconcile",
        );
        assert!(
            err.contains("fetch_amplification_phase2"),
            "the failure names the phase-2 ratio, got: {err}"
        );

        let mut acc = synthetic_run_accounting();
        acc.page_stored_bytes_decoded_fetch = acc.page_stored_bytes_decoded + 1;
        let err = reconcile_run_accounting("q", 0, &acc)
            .expect_err("phase-2 decoded bytes above the statement's must not reconcile");
        assert!(
            err.contains("exceed the statement's"),
            "the failure names the overshoot, got: {err}"
        );
    }

    /// The residual is checked, not merely derived: a report whose phases plus
    /// residual do not add up to the pooled total fails, which is how a
    /// hand-edited or truncated artifact is caught on the way back in.
    #[test]
    fn reconcile_rejects_a_residual_that_does_not_close_the_pooled_total() {
        let mut acc = synthetic_run_accounting();
        acc.wire_bytes_unattributed += 1;
        let err = reconcile_run_accounting("s", 3, &acc)
            .expect_err("a residual that overshoots must not reconcile");
        assert!(
            err.contains("not the pooled"),
            "the failure names the pooled total, got: {err}"
        );
        assert!(
            err.contains("entry `s` run 3"),
            "the failure names the statement and run, got: {err}"
        );
    }

    /// A report written before #857 added the GET-only basis still
    /// deserializes: the new field carries `#[serde(default)]`, as every field
    /// added since #883 does.
    #[test]
    fn a_pre_857_run_accounting_still_deserializes() {
        let older = serde_json::json!({
            "object_store_get_requests": 4,
            "object_store_list_requests": 1,
            "object_store_bytes": 900,
            "cache_hits": 0,
            "cache_misses": 3,
            "cache_bytes": 0,
            "probe_misses_plan": 0,
            "probe_misses_scan": 0,
            "wire_bytes_by_phase": [],
            "wire_bytes_unattributed": 0,
            "page_stored_bytes_decoded": 0,
            "fetch_amplification": 0.0,
            "logs_whole_object_opens": 1,
            "logs_ranged_opens": 0,
        });
        let acc: RunAccounting =
            serde_json::from_value(older).expect("pre-#857 report deserializes");
        assert_eq!(
            acc.object_store_get_bytes, 0,
            "an absent GET-only basis defaults to 0"
        );
    }

    /// A legacy report whose phase entries predate `get_requests` still
    /// deserializes: the field defaults to zero per entry, and the exact-sum
    /// reconciliation still holds because the residual then equals the pooled
    /// figure. Demonstrated failing by removing the serde default.
    #[test]
    fn legacy_phase_entry_without_get_requests_deserializes() {
        let legacy = r#"{"phase":"scan","wire_bytes":123}"#;
        let entry: PhaseWireBytes =
            serde_json::from_str(legacy).expect("legacy phase entry must deserialize");
        assert_eq!(entry.wire_bytes, 123);
        assert_eq!(entry.get_requests, 0, "absent field defaults, not fails");
    }

    /// A legacy `RunAccounting` -- phase entries without `get_requests`, no
    /// residual field -- deserializes AND reconciles: the residual reads
    /// `None`, which skips the request checks instead of failing them against
    /// the nonzero pooled figure. Demonstrated failing by defaulting the
    /// residual to zero instead of `None`.
    #[test]
    fn legacy_run_accounting_reconciles_without_request_fields() {
        let mut acc = synthetic_run_accounting();
        // What a pre-field report deserializes to: counts defaulted, residual
        // absent.
        for p in &mut acc.wire_bytes_by_phase {
            p.get_requests = 0;
        }
        acc.get_requests_unattributed = None;
        reconcile_run_accounting("legacy", 0, &acc)
            .expect("legacy report must reconcile with request checks skipped");
    }

    /// A `RunAccounting` whose figures are chosen, not measured, so a check can
    /// be perturbed one field at a time without a fixture run. Reconciles as
    /// written: three phases summing to 300 wire bytes, a 40-byte residual
    /// against a 400-byte all-kinds total whose GET share is 360, and the ratio
    /// its own scan and decode figures produce.
    fn synthetic_run_accounting() -> RunAccounting {
        let by_phase = [0u64, 100, 50, 150, 0, 0];
        RunAccounting {
            object_store_get_requests: 4,
            object_store_list_requests: 1,
            object_store_bytes: 400,
            object_store_get_bytes: 360,
            cache_hits: 0,
            cache_misses: 4,
            cache_bytes: 0,
            probe_misses_plan: 0,
            probe_misses_scan: 0,
            probe_misses_fetch: 0,
            wire_bytes_by_phase: QueryPhase::ALL
                .iter()
                .map(|p| PhaseWireBytes {
                    phase: p.name().to_string(),
                    wire_bytes: by_phase[p.index()],
                    // One request per 100 wire bytes in the fixture: exact and
                    // derivable, so the JSON schema test pins a real figure.
                    get_requests: by_phase[p.index()] / 100,
                })
                .collect(),
            wire_bytes_unattributed: 400 - by_phase.iter().sum::<u64>(),
            // Pooled 4 GETs minus the phase-attributed sum: the resolve-path
            // residual the exact-sum reconciliation audits.
            get_requests_unattributed: Some(4 - by_phase.iter().map(|b| b / 100).sum::<u64>()),
            page_stored_bytes_decoded: 75,
            page_stored_bytes_decoded_fetch: 0,
            fetch_amplification: amplification(by_phase[QueryPhase::Scan.index()], 75),
            fetch_amplification_phase2: 0.0,
            logs_whole_object_opens: 0,
            logs_ranged_opens: 1,
            scan_timing: None,
            cpu_ms: None,
            peak_rss_kb: None,
            read_cache: None,
        }
    }

    /// One cold-plus-warm measurement over the #913 probe-miss fixture, with the
    /// object length and pinned suffix the exact per-phase literals derive from.
    ///
    /// [`PROBE_MISS_OBJECTS`] equal-size objects, not one: with a single
    /// segment the carry (issue #835) serves the whole scan and the probe and
    /// scan phases both report zero, which would make the exact-split test
    /// state nothing about them and leave the double-charge flip with no bytes
    /// to double-charge.
    async fn probe_miss_fixture_run() -> (EntryReport, u64, u64, Vec<u8>) {
        let store = empty_store();
        let tenant = TenantId::new("reconcile-tenant");
        let objects = write_matching_objects(&store, &tenant, 0, PROBE_MISS_OBJECTS).await;
        let object_len = objects[0].len() as u64;
        let suffix = suffix_just_past_skip_idx(&objects[0]);
        let window = TimeRange {
            start_ns: 0,
            end_ns: NOW_NS,
        };
        let (measured, skipped, failed) = measure_corpus(
            &store,
            tenant.hash(),
            &[entry("q", PROBE_MISS_SQL)],
            &probe_miss_declared(),
            2,
            window,
            NOW_NS,
            0,
            Duration::from_secs(30),
            false,
            None,
            probe_miss_settings(suffix),
            false,
            None,
        )
        .await
        .expect("run");
        assert!(skipped.is_empty() && failed.is_empty());
        (
            measured.into_iter().next().expect("one entry"),
            object_len,
            suffix,
            objects[0].clone(),
        )
    }

    // ---- Lane-aware modeled cost (PR #1008 review) -------------------------

    /// The Flight lane models NOTHING: it has no effective profile and no
    /// wire-byte accounting in this process, so pricing zero recorded bytes at
    /// a nonzero byte price would emit `Some(0)` byte terms -- an unknown cost
    /// dressed as a known zero. The in-process lane over the SAME entries and
    /// the SAME priced profile emits both byte terms at exactly
    /// `price x wire_bytes / GiB` (floor), proving the suppression is the lane,
    /// not an accident of empty accounting.
    ///
    /// Non-vacuity (prove-the-test): make `model_pass_cost` ignore `is_flight`
    /// and the Flight assertion fails with `Some(0)` transfer/retrieval terms.
    #[tokio::test]
    async fn flight_lane_models_no_cost_even_at_nonzero_byte_prices() {
        let (entry_report, _, _, _) = probe_miss_fixture_run().await;
        let entries = vec![entry_report];
        let wire = total_get_wire_bytes(&entries);
        assert!(
            wire > 0,
            "fixture precondition: the fixture run must record wire bytes"
        );
        let profile = ravel_types::cost_profile::StoreCostProfile {
            name: "egress-and-retrieval".to_string(),
            put_class_nanodollars: 5_000,
            get_class_nanodollars: 400,
            delete_class_nanodollars: 0,
            transfer_nanodollars_per_gib: 90_000_000,
            retrieval_nanodollars_per_gib: 10_000_000,
            request_latency_micros: None,
            per_connection_throughput_bytes_per_s: None,
            timings_measured: None,
        };

        let flight = model_pass_cost(true, &profile, &entries);
        assert_eq!(
            flight,
            crate::report::ModeledCost::default(),
            "every Flight term is absent, never Some(0)"
        );

        let in_process = model_pass_cost(false, &profile, &entries);
        const GIB: u128 = 1024 * 1024 * 1024;
        let expect_transfer = u64::try_from(90_000_000u128 * wire as u128 / GIB).expect("fits");
        let expect_retrieval = u64::try_from(10_000_000u128 * wire as u128 / GIB).expect("fits");
        assert_eq!(
            in_process.modeled_transfer_cost_nanodollars,
            Some(expect_transfer),
            "in-process transfer term prices the recorded wire bytes exactly"
        );
        assert_eq!(
            in_process.modeled_retrieval_cost_nanodollars,
            Some(expect_retrieval),
            "in-process retrieval term prices the recorded wire bytes exactly"
        );
        assert_eq!(
            in_process.modeled_request_cost_nanodollars, None,
            "no attempt source on this harness, so the request term stays absent"
        );
    }

    // ---- Logs-scan opens by read shape (#904) ------------------------------

    /// A report written before #904 added the opens fields still deserializes:
    /// both new fields carry `#[serde(default)]`, so they read 0 when absent,
    /// exactly as `probe_misses_*` and the #913 fields do.
    #[test]
    fn a_pre_904_run_accounting_still_deserializes() {
        let older = serde_json::json!({
            "object_store_get_requests": 4,
            "object_store_list_requests": 1,
            "object_store_bytes": 900,
            "cache_hits": 0,
            "cache_misses": 3,
            "cache_bytes": 0,
            "probe_misses_plan": 0,
            "probe_misses_scan": 0,
            "wire_bytes_by_phase": [],
            "wire_bytes_unattributed": 0,
            "page_stored_bytes_decoded": 0,
            "fetch_amplification": 0.0,
        });
        let acc: RunAccounting =
            serde_json::from_value(older).expect("pre-#904 report deserializes");
        assert_eq!(
            acc.logs_whole_object_opens, 0,
            "absent whole-object opens default to 0"
        );
        assert_eq!(acc.logs_ranged_opens, 0, "absent ranged opens default to 0");
    }

    /// One small single-segment object read WHOLE yields exactly one
    /// whole-object open and no ranged open. Routing is controlled, not
    /// observed: the query is `SELECT body FROM logs` (predicate-free, so the
    /// whole-segment fast path that records opens actually runs) and the object
    /// sits below the default 512 KiB block-range threshold, so it is read whole
    /// in one GET whatever the projection width.
    ///
    /// Not `> 0`: an open miscounted, doubled, or attributed to the wrong shape
    /// all fail this. Both figures are also asserted present in the report JSON
    /// exactly once per run.
    ///
    /// Prove-the-test: swapping the two reported fields in the `RunAccounting`
    /// construction (recording `acc.logs_ranged_opens` into
    /// `logs_whole_object_opens` and vice versa) reads whole-object 0, ranged 1
    /// here and fails both `assert_eq!`s.
    #[tokio::test]
    async fn whole_object_route_opens_reach_per_run_accounting_exactly() {
        let store = empty_store();
        let tenant = TenantId::new("whole-opens-tenant");
        // A single small object, below the 512 KiB threshold, so the fast path
        // opens it whole.
        write_shard_objects(&store, &tenant, 0, 1).await;
        let window = TimeRange {
            start_ns: 0,
            end_ns: NOW_NS,
        };
        let (measured, skipped, failed) = measure_corpus(
            &store,
            tenant.hash(),
            &[entry("q", "SELECT body FROM logs")],
            &[],
            2,
            window,
            NOW_NS,
            0,
            Duration::from_secs(30),
            false,
            None,
            ExecutorSettings::default(),
            false,
            None,
        )
        .await
        .expect("run");
        assert!(skipped.is_empty() && failed.is_empty());
        let acc = measured[0]
            .per_run_accounting
            .as_ref()
            .expect("an in-process lane records per-run accounting");
        assert_eq!(acc.len(), 2, "one accounting entry per run");
        for (run, entry) in acc.iter().enumerate() {
            assert_eq!(
                entry.logs_whole_object_opens, 1,
                "run {run}: the one segment is opened whole, once"
            );
            assert_eq!(
                entry.logs_ranged_opens, 0,
                "run {run}: the whole-object route took no ranged open"
            );
        }

        // Both figures are in the report JSON, exactly once per run.
        let v: serde_json::Value = serde_json::to_value(&measured[0]).expect("serialize entry");
        let per_run = v["per_run_accounting"]
            .as_array()
            .expect("per_run_accounting is a JSON array");
        for (run, entry) in per_run.iter().enumerate() {
            let obj = serde_json::to_string(entry).expect("serialize run entry");
            assert_eq!(
                obj.matches("\"logs_whole_object_opens\"").count(),
                1,
                "run {run}: whole-object opens appears exactly once"
            );
            assert_eq!(
                obj.matches("\"logs_ranged_opens\"").count(),
                1,
                "run {run}: ranged opens appears exactly once"
            );
            assert_eq!(
                entry["logs_whole_object_opens"], 1,
                "run {run}: the whole-object open is in the JSON"
            );
            assert_eq!(
                entry["logs_ranged_opens"], 0,
                "run {run}: the ranged figure is in the JSON"
            );
        }
    }

    /// The complementary route: one big (2 MiB), poorly-compressible object read
    /// on the RANGED path, so the exact split flips to whole-object 0, ranged 1.
    /// Routing is again controlled, this time by object SIZE: the object clears
    /// the default 512 KiB block-range threshold and `SELECT body` projects a
    /// narrow slice, so the whole-segment fast path opens it by column chunk.
    /// Together with the whole-object test this pins both routes on fixtures
    /// whose routing the test controls, and proves the ranged field is wired to
    /// the ranged counter rather than pinned at zero.
    #[tokio::test]
    async fn ranged_route_opens_reach_per_run_accounting_exactly() {
        let store = empty_store();
        let tenant = TenantId::new("ranged-opens-tenant");
        // One object with a 2 MiB poorly-compressible body (same construction as
        // `fetch_concurrency_bounds_in_flight_gets`), so it clears the 512 KiB
        // threshold and the narrow `body` projection routes it ranged.
        let mut records = build_records(1, 0);
        let mut seed = 0x2545_f491_4f6c_dd1du64;
        for rec in &mut records {
            let mut body = String::with_capacity(2 << 20);
            while body.len() < (2 << 20) {
                seed = seed
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                let sym = ((seed >> 58) as u8) % 62;
                body.push(char::from(match sym {
                    0..=25 => b'a' + sym,
                    26..=51 => b'A' + (sym - 26),
                    _ => b'0' + (sym - 52),
                }));
            }
            rec.body = body;
        }
        write_records_as_objects(&store, &tenant, 0, &records).await;
        let window = TimeRange {
            start_ns: 0,
            end_ns: NOW_NS,
        };
        let (measured, skipped, failed) = measure_corpus(
            &store,
            tenant.hash(),
            &[entry("q", "SELECT body FROM logs")],
            &[],
            2,
            window,
            NOW_NS,
            0,
            Duration::from_secs(30),
            false,
            None,
            // Byte-minimal routing: the default policy reads this 2 MiB object
            // whole (it is under the 18,900,000-byte projection break-even),
            // and this test is about the ranged path.
            byte_minimal_settings(),
            false,
            None,
        )
        .await
        .expect("run");
        assert!(skipped.is_empty() && failed.is_empty());
        let acc = measured[0]
            .per_run_accounting
            .as_ref()
            .expect("an in-process lane records per-run accounting");
        assert_eq!(acc.len(), 2, "one accounting entry per run");
        for (run, entry) in acc.iter().enumerate() {
            assert_eq!(
                entry.logs_ranged_opens, 1,
                "run {run}: the one big segment is opened on the ranged path, once"
            );
            assert_eq!(
                entry.logs_whole_object_opens, 0,
                "run {run}: the ranged route took no whole-object open"
            );
        }
    }

    // ---- The `--logs-suffix-len` seam (#883) -------------------------------

    /// A `logs_suffix_len` set on the loaded-tenant config reaches the fetcher.
    /// Asserted at the point of reliance, not the parse site: the exact pinned
    /// window flows through the config-to-settings seam
    /// ([`tenant_executor_settings`]) and, at the fetcher, misses exactly the
    /// SKIP_IDX section it cannot cover -- once per plan-phase read and once for
    /// the one segment the carry budget does not cover in the scan phase, the
    /// same fixture and reasoning as
    /// [`probe_misses_reach_per_run_accounting_when_the_trailer_exceeds_the_probe`].
    ///
    /// The whole-object crossover is dropped for this tiny fixture
    /// (`logs_block_range_threshold: 0`) only so the ranged probe path runs at
    /// all, and the config's `fetch_concurrency` is pinned to [`CARRY_BUDGET`]
    /// only so a scan-phase read exists to probe at all (issue #835); the value
    /// under test is `logs_suffix_len`, which the settings step carries verbatim
    /// (first assertion) and the fetcher then applies (the probe-miss
    /// assertions).
    ///
    /// Prove-the-test: pinned exact values, never `> 0`. Demonstrated failing
    /// against the pre-change code by removing `logs_suffix_len: cfg.logs_suffix_len`
    /// from [`tenant_executor_settings`] (the field then falls back to
    /// `ExecutorSettings::default()`'s `None`): the settings assertion reads
    /// `None` against `Some(suffix)`, and the derived probe covers the whole
    /// tiny object so both probe-miss assertions read 0 against the expected
    /// counts.
    #[tokio::test]
    async fn tenant_config_logs_suffix_len_reaches_the_fetcher() {
        let store = empty_store();
        let tenant = TenantId::new("suffix-flag-tenant");
        let objects = write_matching_objects(&store, &tenant, 0, PROBE_MISS_OBJECTS).await;
        let suffix = suffix_just_past_skip_idx(&objects[0]);

        let mut cfg = tenant_cfg(&store, "suffix-flag-tenant", None, 0);
        cfg.logs_suffix_len = Some(suffix);
        cfg.fetch_concurrency = CARRY_BUDGET;
        // The seam the loaded-tenant lane builds carries the pinned window
        // verbatim; run_tenant feeds this same value to measure_corpus.
        let settings = tenant_settings_for(&cfg, 1);
        assert_eq!(
            settings.logs_suffix_len,
            Some(suffix),
            "the config's pinned window must survive into the executor settings"
        );

        let window = TimeRange {
            start_ns: 0,
            end_ns: NOW_NS,
        };
        let (measured, skipped, failed) = measure_corpus(
            &store,
            tenant.hash(),
            &[entry("q", PROBE_MISS_SQL)],
            &probe_miss_declared(),
            1,
            window,
            NOW_NS,
            64 << 20,
            Duration::from_secs(30),
            false,
            None,
            ExecutorSettings {
                logs_block_range_threshold: 0,
                logs_projection_break_even_bytes: None,
                ..settings
            },
            false,
            None,
        )
        .await
        .expect("run");
        assert!(skipped.is_empty() && failed.is_empty());
        let acc = measured[0]
            .per_run_accounting
            .as_ref()
            .expect("an in-process lane records per-run accounting");
        assert_eq!(
            acc[0].probe_misses_plan, PROBE_MISS_OBJECTS as u64,
            "the pinned window misses SKIP_IDX once per plan-phase read"
        );
        assert_eq!(
            acc[0].probe_misses_scan,
            (PROBE_MISS_OBJECTS - CARRY_BUDGET) as u64,
            "the pinned window misses SKIP_IDX once in the scan phase, for the \
             one segment the carry budget does not cover"
        );
    }

    /// An unset `logs_suffix_len` leaves the per-object derivation in place, so
    /// the run behaves exactly as it does today: the settings carry `None`, and
    /// the derived probe covers this tiny object's whole trailer, reporting zero
    /// misses on both phases.
    ///
    /// Prove-the-test: pinned to 0 and to `None`, never `>= 0`. Changing
    /// [`tenant_executor_settings`] to hardcode `logs_suffix_len: Some(1)` makes
    /// the settings assertion read `Some(1)` against `None`, and that 1-byte
    /// probe misses every tail section, so the probe-miss assertions read nonzero
    /// against the expected 0.
    #[tokio::test]
    async fn tenant_config_unset_logs_suffix_len_keeps_the_derivation() {
        let store = empty_store();
        let tenant = TenantId::new("suffix-unset-tenant");
        let objects = write_shard_objects(&store, &tenant, 0, 1).await;
        let total = objects[0].len() as u64;
        assert!(
            ravel_query::derive_suffix_len(total) >= total,
            "fixture precondition: the derived probe ({} B) must cover the whole \
             object ({total} B), or an unset run would already show a miss",
            ravel_query::derive_suffix_len(total)
        );

        let cfg = tenant_cfg(&store, "suffix-unset-tenant", None, 0);
        assert_eq!(
            cfg.logs_suffix_len, None,
            "the default config leaves the probe length unset"
        );
        let settings = tenant_settings_for(&cfg, 1);
        assert_eq!(
            settings.logs_suffix_len, None,
            "an unset config leaves the derivation in place"
        );

        let window = TimeRange {
            start_ns: 0,
            end_ns: NOW_NS,
        };
        let (measured, skipped, failed) = measure_corpus(
            &store,
            tenant.hash(),
            &[entry("q", PROBE_MISS_SQL)],
            &probe_miss_declared(),
            1,
            window,
            NOW_NS,
            64 << 20,
            Duration::from_secs(30),
            false,
            None,
            ExecutorSettings {
                logs_block_range_threshold: 0,
                logs_projection_break_even_bytes: None,
                ..settings
            },
            false,
            None,
        )
        .await
        .expect("run");
        assert!(skipped.is_empty() && failed.is_empty());
        let acc = measured[0]
            .per_run_accounting
            .as_ref()
            .expect("an in-process lane records per-run accounting");
        assert_eq!(
            acc[0].probe_misses_plan, 0,
            "the derived probe covers every plan-phase tail section, as today"
        );
        assert_eq!(
            acc[0].probe_misses_scan, 0,
            "the derived probe covers every scan-phase tail section, as today"
        );
    }

    /// The provenance records the exact pinned window when the flag is set and
    /// `None` when it is unset. The fixture tenant's objects sit below the
    /// whole-object crossover, so a pinned window changes nothing the fetcher
    /// does here; this test pins the recording, not the effect (which the two
    /// tests above pin).
    ///
    /// Prove-the-test: pinned to `Some(4096)` and `None`, never merely present.
    /// Replacing the tenant lane's `logs_suffix_len: match &cfg.flight { ... }`
    /// provenance line with a hardcoded `None` makes the set arm read `None`
    /// against `Some(4096)`.
    #[tokio::test]
    async fn provenance_records_logs_suffix_len() {
        let store = empty_store();
        provisioned_tenant(&store, "suffix-prov-tenant").await;

        let mut cfg = tenant_cfg(&store, "suffix-prov-tenant", None, 0);
        cfg.entries = vec![entry("scan", "SELECT body FROM logs")];
        cfg.logs_suffix_len = Some(4096);
        let report = run_tenant(&cfg).await.expect("tenant lane runs");
        assert_eq!(
            report.provenance.logs_suffix_len,
            Some(4096),
            "a set --logs-suffix-len is recorded verbatim in provenance"
        );
        let json = serde_json::to_value(&report.provenance).expect("provenance serializes");
        assert_eq!(json["logs_suffix_len"], 4096);

        let mut cfg = tenant_cfg(&store, "suffix-prov-tenant", None, 0);
        cfg.entries = vec![entry("scan", "SELECT body FROM logs")];
        let report = run_tenant(&cfg).await.expect("tenant lane runs");
        assert_eq!(
            report.provenance.logs_suffix_len, None,
            "an unset flag records null (the per-object derivation governs)"
        );
        let json = serde_json::to_value(&report.provenance).expect("provenance serializes");
        assert!(
            json["logs_suffix_len"].is_null(),
            "an unset flag serializes as null, not a figure: {json}"
        );
    }

    /// The report JSON keeps its existing shape and gains the per-run array.
    /// A cold accounting field under `scan` is unchanged (pinned), and
    /// `per_run_accounting` is an array whose length equals `runs`.
    #[tokio::test]
    async fn report_json_keeps_cold_fields_and_adds_per_run_array() {
        let store = empty_store();
        let tenant = TenantId::new("json-tenant");
        write_shard_objects(&store, &tenant, 0, 1).await;
        let window = TimeRange {
            start_ns: 0,
            end_ns: NOW_NS,
        };
        let (measured, _skipped, _failed) = measure_corpus(
            &store,
            tenant.hash(),
            &[entry(
                "q",
                "SELECT body FROM logs WHERE has_word(body, 'timeout')",
            )],
            &[],
            2,
            window,
            NOW_NS,
            64 << 20,
            Duration::from_secs(30),
            false,
            None,
            ExecutorSettings::default(),
            false,
            None,
        )
        .await
        .expect("run");

        let v: serde_json::Value = serde_json::to_value(&measured[0]).expect("serialize entry");
        // The existing cold field under `scan` is unchanged.
        assert_eq!(
            v["scan"]["object_store_get_requests"], 3,
            "the cold run's store GETs are still carried under `scan`"
        );
        // The new array is present and one entry long per run.
        let per_run = v["per_run_accounting"]
            .as_array()
            .expect("per_run_accounting is a JSON array");
        assert_eq!(per_run.len(), 2, "per_run_accounting has one entry per run");
        assert_eq!(per_run[0]["object_store_get_requests"], 3);
        // The warm run's l/HEAD NotFound is cached (ADR-2509 decision 3), on the
        // real monotonic clock, so only within `head_cache_ttl` (30 s) of the cold run.
        assert_eq!(per_run[1]["object_store_get_requests"], 0);
    }

    #[test]
    fn cold_executor_threads_max_query_bytes_override() {
        let store = empty_store();
        let custom = DEFAULT_MAX_QUERY_BYTES * 4;
        assert_ne!(custom, DEFAULT_MAX_QUERY_BYTES);
        let executor = cold_executor(
            &store,
            &[],
            None,
            ExecutorSettings {
                max_query_bytes: custom,
                ..ExecutorSettings::default()
            },
        )
        .expect("build executor")
        .executor;
        assert_eq!(executor.config().max_query_bytes, custom);
    }

    /// Passing the default (an omitted flag) leaves the measured budget
    /// byte-for-byte unchanged. Paired with the override test so a regression
    /// that silently drops the override cannot pass by leaving the default
    /// coincidentally correct.
    #[test]
    fn cold_executor_defaults_to_compiled_in_budget() {
        let store = empty_store();
        let executor = cold_executor(&store, &[], None, ExecutorSettings::default())
            .expect("build executor")
            .executor;
        assert_eq!(executor.config().max_query_bytes, DEFAULT_MAX_QUERY_BYTES);
    }

    /// The per-query pool ceiling is recorded in the run's provenance block
    /// (issue #615): a run with a raised `--sql-max-query-bytes` records exactly
    /// that value, and an unset flag records the compiled-in default. The
    /// in-process lane applies what it asks for, so `effective` is `Some` of the
    /// same figure. Before the field existed the block carried no per-query
    /// budget at all, so this assertion has nothing to read and fails to compile
    /// against the old provenance; with the field present but unpopulated it
    /// would read the serde default and the raised-value arm goes red.
    #[tokio::test]
    async fn provenance_records_effective_max_query_bytes() {
        let store = empty_store();
        provisioned_tenant(&store, "maxquerybytes-tenant").await;

        let custom = DEFAULT_MAX_QUERY_BYTES * 4;
        assert_ne!(custom, DEFAULT_MAX_QUERY_BYTES);
        let mut cfg = tenant_cfg(&store, "maxquerybytes-tenant", None, 0);
        cfg.entries = vec![entry("scan", "SELECT body FROM logs")];
        cfg.max_query_bytes = custom;
        let report = run_tenant(&cfg).await.expect("tenant lane runs");
        assert_eq!(
            report.provenance.sql_max_query_bytes_requested, custom,
            "the raised per-query pool ceiling is recorded in provenance"
        );
        assert_eq!(
            report.provenance.sql_max_query_bytes_effective,
            Some(custom),
            "the in-process lane applies the requested ceiling, so it is effective"
        );

        // Unset flag (the config default): the block records the compiled-in
        // budget byte-for-byte.
        let cfg = tenant_cfg(&store, "maxquerybytes-tenant", None, 0);
        let report = run_tenant(&cfg).await.expect("tenant lane runs");
        assert_eq!(
            report.provenance.sql_max_query_bytes_requested, DEFAULT_MAX_QUERY_BYTES,
            "an unset flag records the compiled-in per-query budget"
        );
        assert_eq!(
            report.provenance.sql_max_query_bytes_effective,
            Some(DEFAULT_MAX_QUERY_BYTES),
            "an unset flag is still effective on the in-process lane"
        );
    }

    /// The recorded ceiling must be the one that GOVERNED, not the one that was
    /// asked for. Echoing `cfg.max_query_bytes` into provenance passes an
    /// equality check even when the value never reaches the executor, so this
    /// pins the wiring instead: a ceiling small enough to refuse the statement
    /// must actually refuse it. Replace `max_query_bytes: cfg.max_query_bytes`
    /// in the `ExecutorSettings` built by `run_tenant` with the compiled-in
    /// default and this goes red while the provenance assertions above stay
    /// green, which is exactly the gap it exists to close.
    #[tokio::test]
    async fn a_tiny_max_query_bytes_actually_refuses_the_statement() {
        let store = empty_store();
        provisioned_tenant(&store, "maxquerybytes-wired").await;

        let mut cfg = tenant_cfg(&store, "maxquerybytes-wired", None, 0);
        cfg.entries = vec![entry(
            "agg",
            "SELECT body, count(*) FROM logs GROUP BY body",
        )];
        cfg.continue_on_error = true;
        cfg.max_query_bytes = 1024;
        let report = run_tenant(&cfg).await.expect("tenant lane runs");
        assert_eq!(
            report.provenance.sql_max_query_bytes_effective,
            Some(1024),
            "the tiny ceiling is recorded as effective on the in-process lane"
        );
        assert!(
            !report.failed.is_empty(),
            "a 1 KiB per-query pool must refuse the statement; if the ceiling never \
             reached the executor the statement succeeds and `failed` is empty. \
             failed={:?} entries={}",
            report.failed,
            report.entries.len()
        );
    }

    /// A 1-shard tenant with `objects` hour-0 RLOG objects, a provisioning
    /// record, and a real compaction over that bucket (issue #834): unlike
    /// [`folded_tenant`], which only seals the hour for `max_segments`
    /// accounting, this drives `ravel_maintain::compact_bucket` so the
    /// resolved snapshot's segments are genuinely `SegmentLevel::L1`, the
    /// ground truth `dataset_info`'s derived `layout` reads. `objects` must be
    /// at least `DEFAULT_MIN_COMPACTION_INPUTS` (2) or the bucket has too few
    /// inputs to compact.
    async fn compacted_tenant(store: &Arc<dyn ObjectStoreBackend>, name: &str, objects: usize) {
        let tenant = TenantId::new(name);
        let tenant_hash = tenant.hash();
        write_shard_objects(store, &tenant, 0, objects).await;
        validate_or_adopt(
            store.as_ref(),
            &tenant_hash,
            Signal::Logs,
            1,
            10,
            AbsentPolicy::CreateFromConfig,
        )
        .await
        .expect("write provisioning record");

        let clock = ravel_maintain::FixedClock::new(NOW_NS);
        let config = ravel_maintain::CompactorConfig::default();
        let bucket = ravel_maintain::Bucket::new(tenant_hash, Signal::Logs, 0, 0);
        let outcome = ravel_maintain::compact_bucket(store.as_ref(), &clock, &config, &bucket)
            .await
            .expect("compact hour-0 bucket");
        assert!(
            matches!(outcome, ravel_maintain::CompactionOutcome::Compacted { .. }),
            "fixture must actually compact, got {outcome:?}"
        );
    }

    /// `dataset_info` must report BOTH layout directions from the same
    /// derivation, not a hardcoded string: an all-L0 tenant is
    /// `"pre-compaction"` and a tenant with a real compaction over its bucket
    /// is `"post-compaction"` (issue #834). A one-directional fix -- for
    /// instance one that always returns `Compaction::Pre.label()` -- passes
    /// only the first of these two assertions.
    ///
    /// Prove-the-test: reverting `dataset_info`'s `layout` to echo a
    /// `Compaction` parameter fixed at `Compaction::Pre` (the pre-#834
    /// behavior) makes the `post` assertion below fail with
    /// `left: "post-compaction", right: "pre-compaction"` -- exactly the
    /// mislabel this ticket reports (a compacted tenant printed
    /// `layout=pre-compaction`).
    #[tokio::test]
    async fn dataset_info_layout_reports_both_directions_from_observed_state() {
        let window = TimeRange {
            start_ns: 0,
            end_ns: NOW_NS,
        };

        let pre_store = empty_store();
        provisioned_tenant(&pre_store, "layout-pre-tenant").await;
        let pre = dataset_info(
            &pre_store,
            TenantId::new("layout-pre-tenant").hash(),
            window,
            NOW_NS,
            None,
            1,
        )
        .await
        .expect("resolve pre-compaction tenant");
        assert_eq!(pre.layout, "pre-compaction");

        let post_store = empty_store();
        compacted_tenant(&post_store, "layout-post-tenant", 2).await;
        let post = dataset_info(
            &post_store,
            TenantId::new("layout-post-tenant").hash(),
            window,
            NOW_NS,
            None,
            1,
        )
        .await
        .expect("resolve post-compaction tenant");
        assert_eq!(
            post.layout, "post-compaction",
            "a tenant with a real compaction over its bucket must report \
             post-compaction, derived from the resolved snapshot's L1 segments, \
             not echoed from an operator flag"
        );
    }

    /// The Flight lane cannot observe what the remote server resolved, so its
    /// `*_effective` provenance must be absent rather than this process's own
    /// fallback. The PR advertising that behaviour is what makes it a claim,
    /// and a claim needs an assertion.
    ///
    /// The clamp arm is the second claim: `cold_executor` stores
    /// `fetch_concurrency` as `.max(1)`, so a report saying `effective = 0`
    /// beside a `fetch_concurrency` of 1 would describe a run that did not
    /// happen. Dropping `.max(1)` from `knob_effective` fails the last case.
    #[test]
    fn knob_effective_is_absent_off_process_and_clamped_on_it() {
        assert_eq!(
            knob_effective(false, Some(5), 8),
            None,
            "the Flight lane never learns what the server resolved"
        );
        assert_eq!(
            knob_effective(false, None, 8),
            None,
            "absent off-process even when this process has a fallback to offer"
        );
        assert_eq!(
            knob_effective(true, Some(5), 8),
            Some(5),
            "an explicit override resolves independently of fetch_concurrency"
        );
        assert_eq!(
            knob_effective(true, None, 6),
            Some(6),
            "an omitted override falls back to fetch_concurrency"
        );
        assert_eq!(
            knob_effective(true, None, 0),
            Some(1),
            "the fallback clamps the way cold_executor and EngineConfig do"
        );
    }

    /// `run_tenant`'s end-to-end report agrees with `dataset_info` on both
    /// directions, and JSON serializes the same value the struct holds (one
    /// code path, not two that could drift apart).
    #[tokio::test]
    async fn run_tenant_reports_observed_layout_not_the_compaction_flag() {
        let store = empty_store();
        compacted_tenant(&store, "run-tenant-post-layout", 2).await;
        let mut cfg = tenant_cfg(&store, "run-tenant-post-layout", None, 0);
        // The operator's belief is wrong (stale `--compaction pre`), but the
        // flag is unset here so no CompactionMismatch refusal fires; the
        // report must still say what the snapshot actually is.
        cfg.compaction = None;
        let report = run_tenant(&cfg).await.expect("tenant lane runs");
        assert_eq!(report.dataset.layout, "post-compaction");
        let json = serde_json::to_value(&report.dataset).expect("DatasetInfo serializes");
        assert_eq!(json["layout"], "post-compaction");
    }

    /// An operator's stated `--compaction` belief is checked against the
    /// observed snapshot, in both mismatch directions, and refuses rather
    /// than letting a report print next to a silently wrong assertion (issue
    /// #834 deliverable 3). Agreement in either direction runs cleanly.
    #[tokio::test]
    async fn compaction_flag_mismatch_refuses_in_both_directions() {
        let post_store = empty_store();
        compacted_tenant(&post_store, "mismatch-post-tenant", 2).await;
        let mut cfg = tenant_cfg(&post_store, "mismatch-post-tenant", None, 0);
        cfg.compaction = Some(Compaction::Pre);
        let err = run_tenant(&cfg)
            .await
            .expect_err("asserting pre-compaction on a compacted tenant must refuse");
        assert!(
            err.to_string().contains("disagrees with"),
            "error must name the disagreement: {err}"
        );

        let pre_store = empty_store();
        provisioned_tenant(&pre_store, "mismatch-pre-tenant").await;
        let mut cfg = tenant_cfg(&pre_store, "mismatch-pre-tenant", None, 0);
        cfg.compaction = Some(Compaction::Post);
        let err = run_tenant(&cfg)
            .await
            .expect_err("asserting post-compaction on an uncompacted tenant must refuse");
        assert!(
            err.to_string().contains("disagrees with"),
            "error must name the disagreement: {err}"
        );

        // Agreement in either direction runs cleanly (this is a check, not a
        // ban on stating the flag at all).
        let agree_store = empty_store();
        compacted_tenant(&agree_store, "mismatch-agree-tenant", 2).await;
        let mut cfg = tenant_cfg(&agree_store, "mismatch-agree-tenant", None, 0);
        cfg.compaction = Some(Compaction::Post);
        run_tenant(&cfg)
            .await
            .expect("a --compaction flag that agrees with the observed layout must not refuse");
    }

    /// A run that performed no load must report `load_wall_ms` as `None`, not
    /// a measured-looking `0.0`, and JSON must OMIT the key entirely rather
    /// than serialize a `null` (issue #834 deliverable 2): a reader scanning
    /// for the key's presence, not its value, is how this is meant to be
    /// checked at the wire level.
    #[tokio::test]
    async fn tenant_lane_omits_load_wall_ms_generated_lane_reports_it() {
        let store = empty_store();
        provisioned_tenant(&store, "no-load-tenant").await;
        let cfg = tenant_cfg(&store, "no-load-tenant", None, 0);
        let report = run_tenant(&cfg).await.expect("tenant lane runs");
        assert_eq!(
            report.dataset.load_wall_ms, None,
            "the tenant lane performed no load in this invocation"
        );
        let json = serde_json::to_value(&report.dataset).expect("DatasetInfo serializes");
        assert!(
            json.get("load_wall_ms").is_none(),
            "load_wall_ms must be absent from JSON, not null, when no load ran: {json}"
        );

        let gen_store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let gen_cfg = GenerateConfig {
            store: gen_store,
            store_backend: "memory".to_string(),
            region: "n/a".to_string(),
            endpoint: "n/a".to_string(),
            entries: Vec::new(),
            runs: 1,
            records: 4,
            records_per_object: 4,
            extra_attrs: 0,
            max_query_bytes: DEFAULT_MAX_QUERY_BYTES,
            cache_bytes: 0,
            deadline: Duration::from_secs(30),
            continue_on_error: false,
            fetch_concurrency: DEFAULT_FETCH_CONCURRENCY,
            sql_partition_count: None,
            store_get_concurrency: None,
            progress_jsonl: None,
            tenant_max_bytes: DEFAULT_TENANT_MAX_BYTES,
            parallel_final_aggregation: false,
            max_segments: DEFAULT_MAX_SEGMENTS,
            explain_dir: None,
            warm_catalog: false,
            logs_suffix_len: None,
            // The byte-leaning policy, so these tests keep the routing they
            // were written against: the compiled-in request cost and the
            // 512 KiB threshold. A lane at default flags resolves both to
            // whole-object instead, which is what the CLI tests cover.
            logs_request_cost_bytes: None,
            logs_fetch_policy: LogsFetchPolicy::ByteMinimal,
            logs_block_range_threshold: None,
            store_cost_profile: StoreCostProfile::reference(),
        };
        let gen_report = run_generated(&gen_cfg).await.expect("generated lane runs");
        let load_ms = gen_report
            .dataset
            .load_wall_ms
            .expect("the generated lane builds and times its own load");
        assert!(load_ms >= 0.0, "load wall time must be a real duration");
        let json = serde_json::to_value(&gen_report.dataset).expect("DatasetInfo serializes");
        assert!(
            json.get("load_wall_ms").is_some(),
            "load_wall_ms must be present in JSON when the lane actually loaded: {json}"
        );
    }

    /// Every object `generate_dataset` writes carries the BLAKE3 of its own
    /// bytes as its commit record's `content_hash`, and no two share one: the
    /// read cache keys on that hash plus offset and size, so a shared hash
    /// serves one equal-size object's bytes for another. Stamping `[0u8; 32]`
    /// back in the generator fails the first assertion on the first segment.
    #[tokio::test]
    async fn generated_objects_carry_their_own_content_hash() {
        let store = empty_store();
        let tenant = TenantId::new("content-hash-gen-tenant");
        let cfg = GenerateConfig {
            store: Arc::clone(&store),
            store_backend: "memory".to_string(),
            region: "n/a".to_string(),
            endpoint: "n/a".to_string(),
            entries: Vec::new(),
            runs: 1,
            records: 12,
            records_per_object: 3,
            extra_attrs: 0,
            max_query_bytes: DEFAULT_MAX_QUERY_BYTES,
            cache_bytes: 0,
            deadline: Duration::from_secs(30),
            continue_on_error: false,
            fetch_concurrency: DEFAULT_FETCH_CONCURRENCY,
            sql_partition_count: None,
            store_get_concurrency: None,
            progress_jsonl: None,
            tenant_max_bytes: DEFAULT_TENANT_MAX_BYTES,
            parallel_final_aggregation: false,
            max_segments: DEFAULT_MAX_SEGMENTS,
            explain_dir: None,
            warm_catalog: false,
            logs_suffix_len: None,
            logs_request_cost_bytes: None,
            logs_fetch_policy: LogsFetchPolicy::ByteMinimal,
            logs_block_range_threshold: None,
            store_cost_profile: StoreCostProfile::reference(),
        };
        generate_dataset(&store, &tenant, &cfg)
            .await
            .expect("generate dataset");

        let catalog = Catalog::new(
            Arc::clone(&store),
            CatalogConfig {
                shard_count: 1,
                ..CatalogConfig::default()
            },
        )
        .expect("catalog");
        let window = TimeRange {
            start_ns: 0,
            end_ns: NOW_NS,
        };
        let snapshot = catalog
            .resolve(&tenant.hash(), Signal::Logs, window, &[], NOW_NS)
            .await
            .expect("resolve generated tenant");
        assert_eq!(snapshot.segments.len(), 4, "12 records at 3 per object");

        let mut seen = std::collections::HashSet::new();
        for seg in &snapshot.segments {
            let got = store
                .get(&seg.data_object_key, ravel_object_store::GetRange::Full)
                .await
                .expect("read generated object");
            assert_eq!(
                seg.content_hash,
                *blake3::hash(&got.data).as_bytes(),
                "content_hash of {} is not the BLAKE3 of its bytes",
                seg.data_object_key
            );
            assert!(
                seen.insert(seg.content_hash),
                "{} shares its content_hash with another segment",
                seg.data_object_key
            );
        }
    }

    /// `--inject-get-delay-ms` exists to prove where the scan's timing
    /// intervals begin and end: a stall added to every `get` must land in the
    /// open interval and nowhere else. That claim is what every figure read off
    /// `scan_timing` rests on, so it is asserted here rather than checked by
    /// hand once.
    ///
    /// Both bounds matter and they fail differently. Moving the stall's
    /// `Instant` inside the decode interval flips the second assertion red;
    /// dropping the open interval's start back to after the GET completes
    /// flips the first.
    ///
    /// The margin is wide on purpose: the fixture decodes a handful of tiny
    /// objects, microseconds of work against a 200 ms stall, so the assertions
    /// hold on a loaded host without pinning a wall-clock band that would flake.
    #[tokio::test]
    async fn injected_get_delay_lands_in_the_open_interval() {
        const DELAY: Duration = Duration::from_millis(200);
        let inner = empty_store();
        let tenant = TenantId::new("delay-boundary-tenant");
        write_shard_objects(&inner, &tenant, 0, 4).await;
        let store: Arc<dyn ObjectStoreBackend> = Arc::new(DelayedGetStore::new(inner, DELAY));
        let entries = vec![entry("delayed", "SELECT body FROM logs")];
        let window = TimeRange {
            start_ns: 0,
            end_ns: NOW_NS,
        };
        let (measured, _skipped, failed) = measure_corpus(
            &store,
            tenant.hash(),
            &entries,
            &[],
            1,
            window,
            NOW_NS,
            0,
            Duration::from_secs(60),
            false,
            None,
            ExecutorSettings::default(),
            false,
            None,
        )
        .await
        .expect("measure_corpus runs");
        assert!(failed.is_empty(), "no statement fails: {failed:?}");
        let timing = measured
            .first()
            .and_then(|e| e.per_run_accounting.as_ref())
            .and_then(|runs| runs.first())
            .and_then(|r| r.scan_timing.as_ref())
            .expect("the logs scan reports timing");
        let delay_ns = u64::try_from(DELAY.as_nanos()).expect("200 ms fits u64");
        assert!(
            timing.open_elapsed_max_ns >= delay_ns,
            "a partition's open interval must contain at least one injected \
             {DELAY:?} stall, got {} ns",
            timing.open_elapsed_max_ns
        );
        assert!(
            timing.decode_build_elapsed_max_ns < delay_ns,
            "the injected stall must not land in the decode interval: decode \
             {} ns against a {DELAY:?} stall",
            timing.decode_build_elapsed_max_ns
        );
    }

    /// `--sql-partition-count` and `--store-get-concurrency` (ADR-1195) must
    /// land on their own `EngineConfig` fields, not stop at a parsed
    /// `ExecutorSettings` field. Values distinct from `fetch_concurrency`
    /// prove each knob is threaded independently; the omitted-flag arm
    /// guards against a silent-drop regression passing on a coincidental
    /// default. Dropping `sql_partition_count,` or `store_get_concurrency,`
    /// from the `EngineConfig` literal in `cold_executor` fails this test.
    #[test]
    fn cold_executor_threads_sql_partition_count_and_store_get_concurrency_overrides() {
        let store = empty_store();
        let executor = cold_executor(
            &store,
            &[],
            None,
            ExecutorSettings {
                fetch_concurrency: 3,
                sql_partition_count: Some(5),
                store_get_concurrency: Some(7),
                ..ExecutorSettings::default()
            },
        )
        .expect("build executor")
        .executor;
        assert_eq!(executor.config().engine.sql_partition_count(), 5);
        assert_eq!(executor.config().engine.store_get_concurrency(), 7);
        assert_eq!(
            executor.config().engine.fetch_concurrency,
            3,
            "fetch_concurrency itself is untouched by the two new overrides"
        );

        let executor = cold_executor(
            &store,
            &[],
            None,
            ExecutorSettings {
                fetch_concurrency: 3,
                ..ExecutorSettings::default()
            },
        )
        .expect("build executor")
        .executor;
        assert_eq!(
            executor.config().engine.sql_partition_count(),
            3,
            "an omitted override falls back to fetch_concurrency"
        );
        assert_eq!(
            executor.config().engine.store_get_concurrency(),
            3,
            "an omitted override falls back to fetch_concurrency"
        );
    }

    /// `--store-get-concurrency` has to reach the fetcher's `GetLimiter`, not
    /// just the `EngineConfig` the report stamps. It did not: `cold_executor`
    /// sized the limiter from `fetch_concurrency` alone, so the flag was inert
    /// in this lane while the report still printed an `effective` value for it.
    /// A sweep of the flag then measured one configuration repeatedly and
    /// looked stamped while doing it, which is worse than an unstamped run.
    ///
    /// Asserted at the point of reliance -- the permits the fetcher was built
    /// with -- because every weaker assertion (the settings field, the
    /// `EngineConfig` value, the provenance) was already true while the bug was
    /// live. Restoring `.with_max_concurrent_gets(fetch_concurrency.max(1))`
    /// fails this with 8 against 64.
    #[test]
    fn store_get_concurrency_reaches_the_fetchers_limiter() {
        let store = empty_store();
        let built = cold_executor(
            &store,
            &[],
            None,
            ExecutorSettings {
                fetch_concurrency: 8,
                store_get_concurrency: Some(64),
                ..ExecutorSettings::default()
            },
        )
        .expect("build cold executor");
        assert_eq!(
            built.get_limiter_permits, 64,
            "the limiter must be sized by --store-get-concurrency, not by fetch_concurrency"
        );

        let fallback = cold_executor(
            &store,
            &[],
            None,
            ExecutorSettings {
                fetch_concurrency: 8,
                store_get_concurrency: None,
                ..ExecutorSettings::default()
            },
        )
        .expect("build cold executor");
        assert_eq!(
            fallback.get_limiter_permits, 8,
            "with the knob unset the limiter falls back to fetch_concurrency, unchanged"
        );
    }

    /// `--sql-partition-count 5` resolves to exactly 5, independent of
    /// `fetch_concurrency`, and the report's provenance carries both the
    /// requested and resolved value for each knob (ADR-1195). Pins exact
    /// numbers, not just non-zero-ness.
    #[tokio::test]
    async fn explicit_sql_partition_count_resolves_independent_of_fetch_concurrency() {
        let gen_store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let cfg = GenerateConfig {
            store: gen_store,
            store_backend: "memory".to_string(),
            region: "n/a".to_string(),
            endpoint: "n/a".to_string(),
            entries: Vec::new(),
            runs: 1,
            records: 4,
            records_per_object: 4,
            extra_attrs: 0,
            max_query_bytes: DEFAULT_MAX_QUERY_BYTES,
            cache_bytes: 0,
            deadline: Duration::from_secs(30),
            continue_on_error: false,
            fetch_concurrency: 8,
            sql_partition_count: Some(5),
            store_get_concurrency: None,
            progress_jsonl: None,
            tenant_max_bytes: DEFAULT_TENANT_MAX_BYTES,
            parallel_final_aggregation: false,
            max_segments: DEFAULT_MAX_SEGMENTS,
            explain_dir: None,
            warm_catalog: false,
            logs_suffix_len: None,
            logs_request_cost_bytes: None,
            logs_fetch_policy: LogsFetchPolicy::ByteMinimal,
            logs_block_range_threshold: None,
            store_cost_profile: StoreCostProfile::reference(),
        };
        let report = run_generated(&cfg).await.expect("generated lane runs");
        let p = &report.provenance;
        assert_eq!(
            p.fetch_concurrency, 8,
            "fetch_concurrency stays at its own configured value"
        );
        assert_eq!(p.sql_partition_count_requested, Some(5));
        assert_eq!(
            p.sql_partition_count_effective,
            Some(5),
            "an explicit override resolves to itself, not to fetch_concurrency"
        );
        assert_eq!(p.store_get_concurrency_requested, None);
        assert_eq!(
            p.store_get_concurrency_effective,
            Some(8),
            "the unset knob still falls back to fetch_concurrency"
        );

        let json = serde_json::to_value(p).expect("Provenance serializes");
        assert_eq!(json["fetch_concurrency"], 8);
        assert_eq!(json["sql_partition_count_requested"], 5);
        assert_eq!(json["sql_partition_count_effective"], 5);
        assert_eq!(
            json["store_get_concurrency_requested"],
            serde_json::Value::Null
        );
        assert_eq!(json["store_get_concurrency_effective"], 8);
    }

    /// With both `--sql-partition-count` and `--store-get-concurrency`
    /// absent, the resolved values equal `fetch_concurrency` exactly: the
    /// default path this task must leave byte-for-byte unchanged.
    #[tokio::test]
    async fn absent_sql_partition_count_and_store_get_concurrency_fall_back_to_fetch_concurrency() {
        let gen_store: Arc<dyn ObjectStoreBackend> = Arc::new(MemoryStore::new());
        let cfg = GenerateConfig {
            store: gen_store,
            store_backend: "memory".to_string(),
            region: "n/a".to_string(),
            endpoint: "n/a".to_string(),
            entries: Vec::new(),
            runs: 1,
            records: 4,
            records_per_object: 4,
            extra_attrs: 0,
            max_query_bytes: DEFAULT_MAX_QUERY_BYTES,
            cache_bytes: 0,
            deadline: Duration::from_secs(30),
            continue_on_error: false,
            fetch_concurrency: 6,
            sql_partition_count: None,
            store_get_concurrency: None,
            progress_jsonl: None,
            tenant_max_bytes: DEFAULT_TENANT_MAX_BYTES,
            parallel_final_aggregation: false,
            max_segments: DEFAULT_MAX_SEGMENTS,
            explain_dir: None,
            warm_catalog: false,
            logs_suffix_len: None,
            logs_request_cost_bytes: None,
            logs_fetch_policy: LogsFetchPolicy::ByteMinimal,
            logs_block_range_threshold: None,
            store_cost_profile: StoreCostProfile::reference(),
        };
        let report = run_generated(&cfg).await.expect("generated lane runs");
        let p = &report.provenance;
        assert_eq!(p.sql_partition_count_requested, None);
        assert_eq!(
            p.sql_partition_count_effective,
            Some(6),
            "an omitted override falls back to fetch_concurrency"
        );
        assert_eq!(p.store_get_concurrency_requested, None);
        assert_eq!(
            p.store_get_concurrency_effective,
            Some(6),
            "an omitted override falls back to fetch_concurrency"
        );
    }
}
